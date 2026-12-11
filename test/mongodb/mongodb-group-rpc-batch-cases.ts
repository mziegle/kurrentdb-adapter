import type { AppendReq } from '../../src/interfaces/streams';
import type { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import type { GroupDispatcher } from '../../src/mongodb/group-dispatcher';
import {
  ANY,
  KurrentDBClient,
  jsonEvent,
  UnknownError,
  DeadlineExceededError,
} from '@kurrent/kurrentdb-client';
import { ClientSession, MongoClient } from 'mongodb';

export type Request = {
  stream: string;
  options: NonNullable<AppendReq['options']>;
  events: NonNullable<AppendReq['proposedMessage']>[];
};
export type Result = Awaited<
  ReturnType<MongoEventStoreService['appendGroupMember']>
>;

type GroupRpcFixture = {
  client: KurrentDBClient;
  mongo: MongoClient;
  observedOutcomes: string[];
  dispatcher: GroupDispatcher<Request, Result>;
};

export function runGroupRpcBatchCases(getFixture: () => GroupRpcFixture): void {
  let client: KurrentDBClient;
  let mongo: MongoClient;
  let observedOutcomes: string[];
  let dispatcher: GroupDispatcher<Request, Result>;

  beforeAll(() => {
    ({ client, mongo, observedOutcomes, dispatcher } = getFixture());
  });

  it('coalesces two official-client ANY appends into one majority journal commit', async () => {
    const commits: Record<string, unknown>[] = [];

    const listener = (event: {
      commandName: string;
      command: Record<string, unknown>;
    }) => {
      if (event.commandName === 'commitTransaction') {
        commits.push(event.command);
      }
    };

    mongo.on('commandStarted', listener);

    try {
      const results = await Promise.all(
        ['rpc-a', 'rpc-b'].map((stream) =>
          client.appendToStream(
            stream,
            jsonEvent({ type: 'event', data: { stream } }),
            { streamState: ANY },
          ),
        ),
      );

      expect(results.every((result) => result.success)).toBe(true);
      expect(commits).toHaveLength(1);
      expect(commits[0].writeConcern).toMatchObject({ w: 'majority', j: true });
    } finally {
      mongo.off('commandStarted', listener);
    }
  });

  it('isolates capacity rejection from a concurrent append on the same client', async () => {
    let timeout: ReturnType<typeof setTimeout> | undefined;
    const results = await Promise.race([
      Promise.allSettled([
        client.appendToStream(
          'rpc-capacity',
          jsonEvent({ type: 'large', data: { payload: 'x'.repeat(1100000) } }),
          { streamState: ANY, deadline: 3000 },
        ),
        client.appendToStream(
          'rpc-capacity-peer',
          jsonEvent({ type: 'peer', data: {} }),
          { streamState: ANY, deadline: 3000 },
        ),
      ]),
      new Promise<never>(
        (_, reject) =>
          (timeout = setTimeout(
            () => reject(new Error('appends did not settle')),
            5000,
          )),
      ),
    ]).finally(() => clearTimeout(timeout));

    expect(results[0].status).toBe('rejected');

    if (results[0].status !== 'rejected') {
      throw new Error('expected rejection');
    }

    expect(results[0].reason).toBeInstanceOf(UnknownError);
    expect(results[1]).toMatchObject({
      status: 'fulfilled',
      value: { success: true },
    });
    const types: string[] = [];

    for await (const { event } of client.readAll()) {
      if (event?.type === 'large') {
        types.push(event.type);
      }
    }

    expect(types).toEqual([]);
  });

  it('isolates a queued deadline from a concurrent append on the same client', async () => {
    let release!: () => void;
    let entered!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const atCommit = new Promise<void>((resolve) => (entered = resolve));
    // eslint-disable-next-line @typescript-eslint/unbound-method
    const originalCommit = ClientSession.prototype.commitTransaction;
    const commit = jest
      .spyOn(ClientSession.prototype, 'commitTransaction')
      .mockImplementation(async function (this: ClientSession) {
        commit.mockRestore();
        entered();
        await gate;
        await originalCommit.call(this);
      });

    try {
      const active = Promise.all(
        ['rpc-active-a', 'rpc-active-b'].map((stream) =>
          client.appendToStream(
            stream,
            jsonEvent({ type: 'active', data: {} }),
            { streamState: ANY, deadline: 5000 },
          ),
        ),
      );

      await atCommit;
      const expired = client.appendToStream(
        'rpc-queued-deadline',
        jsonEvent({ type: 'expired', data: {} }),
        { streamState: ANY, deadline: 100 },
      );
      const result = expired.then(
        () => null,
        (error: unknown) => error,
      );
      const peer = client.appendToStream(
        'rpc-queued-peer',
        jsonEvent({ type: 'peer', data: {} }),
        { streamState: ANY, deadline: 5000 },
      );
      let timeout: ReturnType<typeof setTimeout> | undefined;
      const error = await Promise.race([
        result,
        new Promise<never>(
          (_, reject) =>
            (timeout = setTimeout(
              () => reject(new Error('deadline did not settle')),
              2000,
            )),
        ),
      ]).finally(() => clearTimeout(timeout));

      expect(error).toBeInstanceOf(DeadlineExceededError);
      release();
      expect((await active).every((value) => value.success)).toBe(true);
      expect(await peer).toMatchObject({ success: true });
      const events: string[] = [];

      for await (const { event } of client.readAll()) {
        if (event?.type === 'expired') {
          events.push(event.type);
        }
      }

      expect(events).toEqual([]);
    } finally {
      release();
      commit.mockRestore();
    }
  });

  it('settles a sealed expired caller unknown while its peer and late write commit', async () => {
    let release!: () => void;
    let entered!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const atCommit = new Promise<void>((resolve) => (entered = resolve));
    // eslint-disable-next-line @typescript-eslint/unbound-method
    const originalCommit = ClientSession.prototype.commitTransaction;
    const commit = jest
      .spyOn(ClientSession.prototype, 'commitTransaction')
      .mockImplementation(async function (this: ClientSession) {
        entered();
        await gate;
        await originalCommit.call(this);
      });
    const enqueue = jest.spyOn(dispatcher, 'enqueue');
    let settlements = 0;

    try {
      const started = Date.now();
      const expired = client
        .appendToStream('rpc-deadline', jsonEvent({ type: 'late', data: {} }), {
          streamState: ANY,
          deadline: 600,
        })
        .then(
          (value) => {
            settlements++;

            return value;
          },
          (error: unknown) => {
            settlements++;
            throw error;
          },
        );
      const result = expired.then(
        () => null,
        (error: unknown) => error,
      );
      const peer = client.appendToStream(
        'rpc-deadline-peer',
        jsonEvent({ type: 'peer', data: {} }),
        { streamState: ANY, deadline: 5000 },
      );

      await atCommit;
      expect(enqueue.mock.calls[0][3]?.deadline).toEqual(expect.any(Number));
      const error = await Promise.race([
        result,
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error('deadline did not settle')), 2000),
        ),
      ]);

      expect(error).toBeInstanceOf(UnknownError);
      expect(Date.now() - started).toBeLessThan(2000);
      release();
      expect(await peer).toMatchObject({ success: true });
      commit.mockRestore();
      const types: string[] = [];

      for await (const { event } of client.readStream('rpc-deadline')) {
        if (event) {
          types.push(event.type);
        }
      }

      expect(types).toEqual(['late']);
      expect(settlements).toBe(1);
    } finally {
      release();
      commit.mockRestore();
      enqueue.mockRestore();
    }
  });

  it('rejects each uncertain correlation without retrying committed writes', async () => {
    observedOutcomes.length = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method
    const originalCommit = ClientSession.prototype.commitTransaction;
    const spy = jest
      .spyOn(ClientSession.prototype, 'commitTransaction')
      .mockImplementation(async function (this: ClientSession) {
        await originalCommit.call(this);
        throw new Error('injected lost commit acknowledgement');
      });
    const commits: string[] = [];

    const listener = (event: { commandName: string }) => {
      if (event.commandName === 'commitTransaction') {
        commits.push(event.commandName);
      }
    };

    mongo.on('commandStarted', listener);

    try {
      const appends = ['rpc-unknown-a', 'rpc-unknown-b'].map((stream) =>
        client.appendToStream(
          stream,
          jsonEvent({ type: 'unknown', data: {} }),
          {
            streamState: ANY,
            deadline: 500,
          },
        ),
      );
      let timeout: ReturnType<typeof setTimeout> | undefined;
      const results = await Promise.race([
        Promise.allSettled(appends),
        new Promise<never>((_, reject) => {
          timeout = setTimeout(
            () => reject(new Error('append promises remained pending')),
            2000,
          );
        }),
      ]).finally(() => clearTimeout(timeout));

      expect(observedOutcomes).toEqual(['unknown', 'unknown']);

      for (const result of results) {
        expect(result.status).toBe('rejected');

        if (result.status !== 'rejected') {
          throw new Error('expected uncertainty');
        }

        expect(result.reason).toBeInstanceOf(UnknownError);
      }

      expect(commits).toHaveLength(1);
      // Reads can use transactions too; inject only into the target commit.
      spy.mockRestore();
      expect(
        await client.appendToStream(
          'rpc-after-unknown',
          jsonEvent({ type: 'after', data: {} }),
          { streamState: ANY, deadline: 2000 },
        ),
      ).toMatchObject({ success: true });

      for (const stream of ['rpc-unknown-a', 'rpc-unknown-b']) {
        const types: string[] = [];

        for await (const { event } of client.readStream(stream)) {
          if (event) {
            types.push(event.type);
          }
        }

        expect(types).toEqual(['unknown']);
      }
    } finally {
      spy.mockRestore();
      mongo.off('commandStarted', listener);
    }
  });
}
