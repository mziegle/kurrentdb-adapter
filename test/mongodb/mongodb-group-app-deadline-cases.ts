import {
  ANY,
  NO_STREAM,
  jsonEvent,
  UnknownError,
} from '@kurrent/kurrentdb-client';
import { ClientSession, MongoClient } from 'mongodb';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';

import type { StartGroupApp } from './mongodb-group-app-concurrency-cases';

export function registerGroupAppDeadlineCases(start: StartGroupApp): void {
  it('retains ordinary batch ownership through cleanup after a deadline and eventual commit', async () => {
    const { app, client, mongo } = await start(false, 'ordinary_late_cleanup');
    const backend = app.get<MongoEventStoreService>(EVENT_STORE_BACKEND);
    let releaseCommit!: () => void;
    let releaseCleanup!: () => void;
    let enteredCommit!: () => void;
    let enteredCleanup!: () => void;
    const commitGate = new Promise<void>(
      (resolve) => (releaseCommit = resolve),
    );
    const cleanupGate = new Promise<void>(
      (resolve) => (releaseCleanup = resolve),
    );
    const atCommit = new Promise<void>((resolve) => (enteredCommit = resolve));
    const atCleanup = new Promise<void>(
      (resolve) => (enteredCleanup = resolve),
    );
    let ownershipSettled = false;
    let ownership: Promise<void> | undefined;
    const append = backend.append.bind(
      backend,
    ) as MongoEventStoreService['append'];
    const appendSpy = jest
      .spyOn(backend, 'append')
      .mockImplementation((messages, context, cleanup) => {
        if (context?.retainUntil) {
          const retain = context.retainUntil;

          context.retainUntil = (completion) => {
            ownership = completion.then(() => {
              ownershipSettled = true;
            });
            retain(completion);
          };
        }

        return append(messages, context, cleanup);
      });
    const original = mongo.startSession.bind(
      mongo,
    ) as MongoClient['startSession'];
    const sessions = jest
      .spyOn(mongo, 'startSession')
      .mockImplementation((options) => {
        const session = original(options);

        sessions.mockRestore();
        const commit = session.commitTransaction.bind(
          session,
        ) as () => Promise<void>;
        const end = session.endSession.bind(session) as () => Promise<void>;

        jest
          .spyOn(session, 'commitTransaction')
          .mockImplementation(async () => {
            enteredCommit();
            await commitGate;
            await commit();
          });
        jest.spyOn(session, 'endSession').mockImplementation(async () => {
          enteredCleanup();
          await cleanupGate;
          await end();
        });

        return session;
      });
    const event = jsonEvent({ type: 'late-ordinary', data: { value: 42 } });

    try {
      const result = client
        .appendToStream('ordinary-late', event, {
          streamState: NO_STREAM,
          deadline: 1000,
        })
        .then(
          () => null,
          (error: unknown) => error,
        );

      await atCommit;
      expect(await result).toBeInstanceOf(Error);
      expect(ownership).toBeDefined();
      expect(ownershipSettled).toBe(false);
      releaseCommit();
      await atCleanup;
      const ids: string[] = [];

      for await (const { event: read } of client.readStream('ordinary-late')) {
        if (read) {
          ids.push(read.id);
        }
      }

      expect(ids).toEqual([event.id]);
      expect(ownershipSettled).toBe(false);
      releaseCleanup();
      await ownership;
      expect(ownershipSettled).toBe(true);
    } finally {
      releaseCommit();
      releaseCleanup();
      sessions.mockRestore();
      appendSpy.mockRestore();
      await client.dispose();
      await app.close();
    }
  });

  it('returns unknown on a sealed deadline even if the write later commits', async () => {
    const { app, client, mongo } = await start(true);
    let release!: () => void;
    let entered!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const atCommit = new Promise<void>((resolve) => (entered = resolve));
    // eslint-disable-next-line @typescript-eslint/unbound-method
    const original = ClientSession.prototype.commitTransaction;
    const spy = jest
      .spyOn(ClientSession.prototype, 'commitTransaction')
      .mockImplementation(async function (this: ClientSession) {
        if ((this as unknown as { client: MongoClient }).client === mongo) {
          entered();
          await gate;
        }

        await original.call(this);
      });

    try {
      const expired = client
        .appendToStream('actual-late', jsonEvent({ type: 'late', data: {} }), {
          streamState: ANY,
          deadline: 600,
        })
        .then(
          () => null,
          (error: unknown) => error,
        );
      const peer = client.appendToStream(
        'actual-late-peer',
        jsonEvent({ type: 'peer', data: {} }),
        { streamState: ANY, deadline: 5000 },
      );

      await atCommit;
      expect(await expired).toBeInstanceOf(UnknownError);
      release();
      expect((await peer).success).toBe(true);
      spy.mockRestore();
      const types: string[] = [];

      for await (const { event } of client.readStream('actual-late')) {
        if (event) {
          types.push(event.type);
        }
      }

      expect(types).toEqual(['late']);
    } finally {
      release();
      spy.mockRestore();
      await client.dispose();
      await app.close();
    }
  });
}
