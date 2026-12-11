import { registerGroupAppDeadlineCases } from './mongodb-group-app-deadline-cases';
import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  ANY,
  NO_STREAM,
  KurrentDBClient,
  jsonEvent,
  StreamDeletedError,
  UnknownError,
  WrongExpectedVersionError,
} from '@kurrent/kurrentdb-client';
import { ClientSession, MongoClient } from 'mongodb';
import { GenericContainer, StartedTestContainer, Wait } from 'testcontainers';
import { join } from 'node:path';
import { AppModule } from '../../src/app.module';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { getFreePort } from '../util/get-free-port';

import { runGroupAppConcurrencyCases } from './mongodb-group-app-concurrency-cases';

describe('Mongo group commit through AppModule', () => {
  jest.setTimeout(120000);
  let container: StartedTestContainer;
  let uri: string;
  const previous = { ...process.env };
  let savedExitCode: typeof process.exitCode;

  beforeEach(() => {
    savedExitCode = process.exitCode;
  });
  afterEach(() => {
    process.exitCode = savedExitCode;
  });
  beforeAll(async () => {
    container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    const init = await container.exec([
      'mongosh',
      '--quiet',
      '--eval',
      "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
    ]);

    if (init.exitCode !== 0) {
      throw new Error(init.output);
    }

    uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;
  });
  afterAll(async () => {
    process.env = previous;
    await container?.stop();
  });

  async function start(
    enabled: boolean,
    database?: string,
    shared = false,
  ): Promise<{
    app: INestMicroservice;
    client: KurrentDBClient;
    mongo: MongoClient;
    shutdownShared: () => Promise<void>;
    port: number;
  }> {
    process.env.EVENT_STORE_BACKEND = 'mongodb';
    process.env.MONGODB_URI = uri;
    process.env.MONGODB_DATABASE =
      database ?? (enabled ? 'group_app_on' : 'group_app_off');

    if (enabled) {
      process.env.MONGODB_EXPERIMENTAL_GROUP_COMMIT = 'true';
      // Deliberate test-only exception: some cases exercise unsafe mixed instances.
      process.env.MONGODB_GROUP_COMMIT_ACKNOWLEDGE_SINGLE_ADAPTER = 'true';
    } else {
      delete process.env.MONGODB_EXPERIMENTAL_GROUP_COMMIT;
      delete process.env.MONGODB_GROUP_COMMIT_ACKNOWLEDGE_SINGLE_ADAPTER;
    }

    const fixture = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();
    const backend = fixture.get<MongoEventStoreService>(EVENT_STORE_BACKEND);

    const shutdownShared = async () => {
      if (!shared) {
        return;
      }

      let timer: ReturnType<typeof setTimeout> | undefined;

      try {
        await Promise.race([
          backend['admission']!.shutdown(),
          new Promise<never>((_, reject) => {
            timer = setTimeout(
              () => reject(new Error('admission did not drain')),
              2000,
            );
          }),
        ]);
      } finally {
        if (timer) {
          clearTimeout(timer);
        }
      }
    };

    const mongo = backend['infrastructure'].getClient();

    Object.assign(mongo.options, { monitorCommands: true });
    const port = await getFreePort();
    const app = fixture.createNestMicroservice({
      transport: Transport.GRPC,
      options: {
        package: [
          'event_store.client.streams',
          'event_store.client.server_features',
        ],
        protoPath: [
          join(__dirname, '../../proto/Grpc/streams.proto'),
          join(__dirname, '../../proto/Grpc/serverfeatures.proto'),
        ],
        loader: { includeDirs: [join(__dirname, '../../proto/Grpc')] },
        url: `127.0.0.1:${port}`,
      },
    });

    await app.listen();
    const client = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;

    return { app, client, mongo, shutdownShared, port };
  }

  it('keeps Mongo open for an ordinary write past its deadline and bounded shutdown', async () => {
    const { app, client, mongo } = await start(false, 'ordinary_shutdown_live');
    const backend = app.get<MongoEventStoreService>(EVENT_STORE_BACKEND);
    const original = mongo.startSession.bind(
      mongo,
    ) as MongoClient['startSession'];
    let releaseCleanup!: () => void;
    const gate = new Promise<void>((resolve) => (releaseCleanup = resolve));
    let enteredCleanup!: () => void;
    const atCleanup = new Promise<void>(
      (resolve) => (enteredCleanup = resolve),
    );
    let finishedCleanup!: () => void;
    const cleanupDone = new Promise<void>(
      (resolve) => (finishedCleanup = resolve),
    );
    const startSession = jest
      .spyOn(mongo, 'startSession')
      .mockImplementation((options) => {
        const session = original(options);

        startSession.mockRestore();
        const end = session.endSession.bind(session) as () => Promise<void>;

        jest.spyOn(session, 'endSession').mockImplementation(async () => {
          enteredCleanup();
          await gate;
          await end();
          finishedCleanup();
        });

        return session;
      });
    const close = jest.spyOn(mongo, 'close');

    const bounded = async <T>(
      promise: Promise<T>,
      label: string,
    ): Promise<T> => {
      let timer: ReturnType<typeof setTimeout> | undefined;

      try {
        return await Promise.race([
          promise,
          new Promise<never>((_, reject) => {
            timer = setTimeout(
              () => reject(new Error(`${label} timed out`)),
              5000,
            );
          }),
        ]);
      } finally {
        if (timer) {
          clearTimeout(timer);
        }
      }
    };

    let appClosed = false;
    let reader: Awaited<ReturnType<typeof start>> | undefined;
    let live: Promise<void>[] = [];

    try {
      const event = jsonEvent({ type: 'late-cleanup', data: { value: 1 } });
      const result = client
        .appendToStream('ordinary-shutdown', event, {
          streamState: NO_STREAM,
          deadline: 1000,
        })
        .then(
          () => 'success',
          () => 'error',
        );

      await bounded(atCleanup, 'entering cleanup');
      live = [...backend['liveOrdinary']];
      expect(live).toHaveLength(1);
      expect(await bounded(result, 'write deadline')).toBe('error');
      await bounded(app.close(), 'app shutdown');
      expect(process.exitCode).toBe(1);
      appClosed = true;
      expect(close).not.toHaveBeenCalled();
      await bounded(mongo.db('admin').command({ ping: 1 }), 'Mongo ping');
      releaseCleanup();
      await bounded(cleanupDone, 'driver session cleanup');
      await bounded(Promise.all(live), 'ordinary work drain');
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(backend['closingClient']).toBeDefined();
      await bounded(backend['closingClient']!, 'late Mongo close');
      expect(close).toHaveBeenCalledTimes(1);
      reader = await start(false, 'ordinary_shutdown_live');
      const ids: string[] = [];

      for await (const { event: read } of reader.client.readStream(
        'ordinary-shutdown',
      )) {
        if (read) {
          ids.push(read.id);
        }
      }

      expect(ids).toEqual([event.id]);
    } finally {
      releaseCleanup();
      startSession.mockRestore();

      if (live.length) {
        await bounded(Promise.all(live), 'fixture work drain');
      }

      await client.dispose();

      if (!appClosed) {
        await bounded(app.close(), 'fixture app shutdown');
      }

      await reader?.client.dispose();
      await reader?.app.close();

      if (backend['closingClient']) {
        await backend['closingClient'];
      } else {
        await mongo.close();
      }

      close.mockRestore();
    }
  });

  it('keeps ordinary tombstone cleanup unconfirmed after a committed session cleanup failure', async () => {
    const { app, client, mongo } = await start(
      false,
      'ordinary_cleanup_failure',
    );
    const backend = app.get<MongoEventStoreService>(EVENT_STORE_BACKEND);
    const original: MongoClient['startSession'] = mongo.startSession.bind(
      mongo,
    ) as MongoClient['startSession'];
    const cleanupError = new Error('injected cleanup failure');
    let driverCleaned = false;
    const startSession = jest
      .spyOn(mongo, 'startSession')
      .mockImplementation((options) => {
        const session = original(options);
        const end: () => Promise<void> = session.endSession.bind(
          session,
        ) as () => Promise<void>;

        jest.spyOn(session, 'endSession').mockImplementation(async () => {
          await end();
          driverCleaned = true;
          throw cleanupError;
        });

        return session;
      });
    const cleanup: { cleanup: 'complete' | 'unconfirmed' } = {
      cleanup: 'unconfirmed',
    };

    try {
      await expect(
        backend.tombstone(
          {
            options: {
              streamIdentifier: { streamName: Buffer.from('cleanup-failed') },
              any: {},
            },
          },
          undefined,
          cleanup,
        ),
      ).rejects.toMatchObject({ code: 'unknown', cause: cleanupError });
      expect(cleanup.cleanup).toBe('unconfirmed');
      startSession.mockRestore();
      await expect(
        client.appendToStream(
          'cleanup-failed',
          jsonEvent({ type: 'test', data: {} }),
        ),
      ).rejects.toBeInstanceOf(StreamDeletedError);
    } finally {
      startSession.mockRestore();
      await client.dispose();
      await app.close();

      if (driverCleaned) {
        await mongo.close();
      }
    }
  });

  it.each(
    (['append', 'delete', 'tombstone'] as const).flatMap((kind) =>
      (['fails', 'hangs'] as const).map((fault) => ({ kind, fault })),
    ),
  )(
    'retains shared admission after committed ordinary $kind cleanup $fault',
    async ({ kind, fault }) => {
      const { app, client, mongo, shutdownShared } = await start(
        true,
        `cleanup_${fault}_${kind}`,
        true,
      );
      const backend = app.get<MongoEventStoreService>(EVENT_STORE_BACKEND);
      let releaseCleanup!: () => void;
      const cleanupGate = new Promise<void>(
        (resolve) => (releaseCleanup = resolve),
      );
      const target = `target-${kind}`;

      if (kind !== 'append') {
        await client.appendToStream(
          target,
          jsonEvent({ type: 'seed', data: {} }),
          {
            streamState: NO_STREAM,
          },
        );
      }

      const original = mongo.startSession.bind(
        mongo,
      ) as MongoClient['startSession'];
      let entered!: () => void;
      const atCleanup = new Promise<void>((resolve) => (entered = resolve));
      const spy = jest
        .spyOn(mongo, 'startSession')
        .mockImplementation((options) => {
          const session = original(options);

          spy.mockRestore();
          const end = session.endSession.bind(session) as () => Promise<void>;

          jest.spyOn(session, 'endSession').mockImplementation(async () => {
            await end();
            entered();

            if (fault === 'hangs') {
              await cleanupGate;
            } else {
              throw new Error('injected cleanup failure');
            }
          });

          return session;
        });
      // Only the fixture can observe that the real driver cleanup succeeded
      // before the injected error. Production must retain the uncertain permit.
      let safeToCloseFixtureClient = false;
      let commands = 0;

      const listener = (event: { commandName: string }) => {
        if (event.commandName === 'commitTransaction') {
          commands++;
        }
      };

      mongo.on('commandStarted', listener);
      const writeSpy =
        kind === 'append'
          ? jest.spyOn(backend, 'append')
          : kind === 'delete'
            ? jest.spyOn(backend, 'delete')
            : jest.spyOn(backend, 'tombstone');

      try {
        const write =
          kind === 'append'
            ? client.appendToStream(
                target,
                jsonEvent({ type: 'committed', data: {} }),
                { streamState: NO_STREAM, deadline: 1000 },
              )
            : kind === 'delete'
              ? client.deleteStream(target, { deadline: 1000 })
              : client.tombstoneStream(target, { deadline: 1000 });
        const result = write.then(
          () => ({ kind: 'success' as const }),
          (error: unknown) => ({ kind: 'error' as const, error }),
        );

        await atCleanup;
        const backendWrite = writeSpy.mock.results[0].value as Promise<unknown>;
        const outcome = await Promise.race([
          result,
          new Promise<{ kind: 'pending' }>((resolve) =>
            setTimeout(() => resolve({ kind: 'pending' }), 1500),
          ),
        ]);

        expect(outcome.kind).not.toBe('success');

        if (outcome.kind === 'error') {
          expect(outcome.error).toBeInstanceOf(Error);
          expect(outcome.error).not.toBeInstanceOf(WrongExpectedVersionError);
          expect(outcome.error).not.toBeInstanceOf(StreamDeletedError);
        }

        const before = commands;
        const deleteSpy = jest.spyOn(backend, 'delete');
        const sessions = jest.spyOn(mongo, 'startSession');
        const queuedResult = client.deleteStream('blocked').then(
          () => 'success',
          () => 'error',
        );

        for (let i = 0; i < 100 && !deleteSpy.mock.calls.length; i++) {
          await new Promise((resolve) => setTimeout(resolve, 10));
        }

        expect(deleteSpy).toHaveBeenCalledTimes(1);
        await new Promise((resolve) => setTimeout(resolve, 200));
        expect(sessions).not.toHaveBeenCalled();
        expect(commands).toBe(before);
        sessions.mockRestore();
        deleteSpy.mockRestore();

        if (kind === 'append') {
          const types: string[] = [];

          for await (const { event } of client.readStream(target)) {
            if (event) {
              types.push(event.type);
            }
          }

          expect(types).toEqual(['committed']);
        } else if (kind === 'delete') {
          const events: string[] = [];

          for await (const { event } of client.readAll()) {
            if (event?.streamId === target) {
              events.push(event.type);
            }
          }

          expect(events).toContain('seed');
          await expect(async () => {
            for await (const _ of client.readStream(target)) {
              void _;
            }
          }).rejects.toThrow();
        } else {
          await expect(async () => {
            for await (const _ of client.readStream(target)) {
              void _;
            }
          }).rejects.toBeInstanceOf(StreamDeletedError);
        }

        await expect(shutdownShared()).rejects.toThrow(
          'admission did not drain',
        );
        expect(await queuedResult).toBe('error');

        if (fault === 'fails') {
          const failure: unknown = await backendWrite.catch(
            (error: unknown) => error,
          );

          expect(failure).toMatchObject({ code: 'unknown' });
          expect((failure as Error).cause).toBeInstanceOf(Error);
          expect(((failure as Error).cause as Error).message).toBe(
            'injected cleanup failure',
          );
          safeToCloseFixtureClient = true;
        }

        if (fault === 'hangs') {
          releaseCleanup();
          await shutdownShared();
        }
      } finally {
        releaseCleanup();
        spy.mockRestore();
        writeSpy.mockRestore();
        mongo.off('commandStarted', listener);
        await client.dispose();
        await app.close();

        if (safeToCloseFixtureClient) {
          await mongo.close();
        }
      }
    },
  );

  it.each([true, false])(
    'coalescing is enabled only with flag=%s',
    async (enabled) => {
      const { app, client, mongo } = await start(enabled);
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
          ['a', 'b'].map((stream) =>
            client.appendToStream(
              stream,
              jsonEvent({ type: 'test', data: {} }),
              { streamState: ANY, deadline: 5000 },
            ),
          ),
        );

        expect(results.every((result) => result.success)).toBe(true);
        expect(commits).toHaveLength(enabled ? 1 : 2);

        for (const command of commits) {
          expect(command.writeConcern).toMatchObject({
            w: 'majority',
            j: true,
          });
        }
      } finally {
        mongo.off('commandStarted', listener);
        await client.dispose();
        await app.close();
      }
    },
  );

  it('keeps ineligible requests on the ordinary path', async () => {
    const { app, client, mongo } = await start(true);
    const commits: string[] = [];

    const listener = (event: { commandName: string }) => {
      if (event.commandName === 'commitTransaction') {
        commits.push(event.commandName);
      }
    };

    mongo.on('commandStarted', listener);

    try {
      await client.appendToStream(
        'eligible-control',
        jsonEvent({ type: 'control', data: {} }),
        { streamState: ANY },
      );
      await Promise.all([
        client.appendToStream(
          'ineligible-expected',
          jsonEvent({ type: 'expected', data: {} }),
          { streamState: NO_STREAM },
        ),
        client.appendToStream(
          'ineligible-multi',
          [
            jsonEvent({ type: 'first', data: {} }),
            jsonEvent({ type: 'second', data: {} }),
          ],
          { streamState: ANY },
        ),
      ]);
      expect(commits).toHaveLength(3);
    } finally {
      mongo.off('commandStarted', listener);
      await client.dispose();
      await app.close();
    }
  });

  it('maps a tombstone without consuming the healthy peer position', async () => {
    const { app, client } = await start(true);

    try {
      const deleted = await client.tombstoneStream('actual-deleted');
      const results = await Promise.allSettled([
        client.appendToStream(
          'actual-deleted',
          jsonEvent({ type: 'bad', data: {} }),
          { streamState: ANY },
        ),
        client.appendToStream(
          'actual-live',
          jsonEvent({ type: 'live', data: {} }),
          { streamState: ANY },
        ),
      ]);

      expect(results[0].status).toBe('rejected');

      if (results[0].status !== 'rejected') {
        throw new Error('expected tombstone');
      }

      expect(results[0].reason).toBeInstanceOf(StreamDeletedError);

      if (results[1].status !== 'fulfilled') {
        throw new Error('expected success');
      }

      expect(results[1].value.position!.commit).toBe(
        deleted.position!.commit + 1n,
      );
    } finally {
      await client.dispose();
      await app.close();
    }
  });

  it('reports a lost grouped commit acknowledgement as unknown without replay', async () => {
    const { app, client, mongo } = await start(true);
    // eslint-disable-next-line @typescript-eslint/unbound-method
    const original = ClientSession.prototype.commitTransaction;
    const spy = jest
      .spyOn(ClientSession.prototype, 'commitTransaction')
      .mockImplementation(async function (this: ClientSession) {
        await original.call(this);

        if ((this as unknown as { client: MongoClient }).client === mongo) {
          throw new Error('lost acknowledgement');
        }
      });

    try {
      const results = await Promise.allSettled(
        ['actual-unknown-a', 'actual-unknown-b'].map((stream) =>
          client.appendToStream(
            stream,
            jsonEvent({ type: 'uncertain', data: {} }),
            { streamState: ANY, deadline: 3000 },
          ),
        ),
      );

      for (const result of results) {
        expect(result.status).toBe('rejected');

        if (result.status !== 'rejected') {
          throw new Error('expected unknown');
        }

        expect(result.reason).toBeInstanceOf(UnknownError);
      }

      spy.mockRestore();

      for (const stream of ['actual-unknown-a', 'actual-unknown-b']) {
        const types: string[] = [];

        for await (const { event } of client.readStream(stream)) {
          if (event) {
            types.push(event.type);
          }
        }

        expect(types).toEqual(['uncertain']);
      }
    } finally {
      spy.mockRestore();
      await client.dispose();
      await app.close();
    }
  });

  runGroupAppConcurrencyCases(start);
  registerGroupAppDeadlineCases(start);
});
