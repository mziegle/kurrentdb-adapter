import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  KurrentDBClient,
  ANY,
  jsonEvent,
  NO_STREAM,
  WrongExpectedVersionError,
  UnknownError,
} from '@kurrent/kurrentdb-client';
import {
  ClientSession,
  CommandStartedEvent,
  CommandSucceededEvent,
  MongoClient,
} from 'mongodb';
import { join } from 'node:path';
import { AppModule } from '../../src/app.module';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { getFreePort } from '../util/get-free-port';
import { startMongoElectionFixture } from './mongodb-election-fixture';

describe('MongoDB replica-set election through the official client', () => {
  jest.setTimeout(180_000);
  let replicaSet: Awaited<ReturnType<typeof startMongoElectionFixture>>;
  const previous = { ...process.env };
  let app: INestMicroservice;
  let client: KurrentDBClient;
  let backend: MongoEventStoreService;
  let mongo: MongoClient;

  beforeAll(async () => {
    replicaSet = await startMongoElectionFixture();
    process.env.EVENT_STORE_BACKEND = 'mongodb';
    process.env.MONGODB_EXPERIMENTAL_GROUP_COMMIT = 'true';
    process.env.MONGODB_GROUP_COMMIT_ACKNOWLEDGE_SINGLE_ADAPTER = 'true';
    process.env.MONGODB_URI = replicaSet.uri;
    process.env.MONGODB_DATABASE = 'adapter_failover_test';
    const fixture = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();

    backend = fixture.get<MongoEventStoreService>(EVENT_STORE_BACKEND);

    mongo = backend['infrastructure'].getClient();
    Object.assign(mongo.options, { monitorCommands: true });
    const port = await getFreePort();

    app = fixture.createNestMicroservice({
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
    client = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;
  });

  afterAll(async () => {
    await client?.dispose();
    await app?.close();
    await replicaSet?.stop();
    process.env = previous;
  });

  it('preserves acknowledged grouped writes across election and continues positions', async () => {
    const started = new Map<number, Record<string, unknown>>();
    const committed = new Map<string, Record<string, unknown>>();
    const unmatched: number[] = [];

    const onStarted = (event: CommandStartedEvent) => {
      if (event.commandName === 'commitTransaction') {
        const command: Record<string, unknown> = event.command;

        started.set(event.requestId, command);
      }
    };

    const onSucceeded = (event: CommandSucceededEvent) => {
      if (event.commandName !== 'commitTransaction') {
        return;
      }

      const command = started.get(event.requestId);

      if (!command) {
        unmatched.push(event.requestId);

        return;
      }

      committed.set(JSON.stringify([command.lsid, command.txnNumber]), command);
    };

    const verifyCommits = () => {
      expect(unmatched).toEqual([]);

      for (const command of started.values()) {
        expect(command.writeConcern).toMatchObject({ w: 'majority', j: true });
        expect(command.lsid).toBeDefined();
        expect(command.txnNumber).toBeDefined();
      }
    };

    mongo.on('commandStarted', onStarted);
    mongo.on('commandSucceeded', onSucceeded);
    const before = ['group-election-a', 'group-election-b'].map((stream) => ({
      stream,
      event: jsonEvent({ type: 'group-before', data: { stream } }),
    }));

    try {
      const acknowledged: Awaited<ReturnType<typeof client.appendToStream>>[] =
        [];

      for (const { stream, event } of before) {
        acknowledged.push(
          await client.appendToStream(stream, event, {
            streamState: ANY,
            deadline: 10000,
          }),
        );
      }

      // Waiting for the first acknowledgement forces two independent groups.
      expect(committed.size).toBe(2);
      verifyCommits();
      const oldPrimary = await replicaSet.primary();

      await replicaSet.pause(oldPrimary);

      try {
        expect(await replicaSet.primary(oldPrimary)).not.toBe(oldPrimary);

        for (const { stream, event } of before) {
          const found: string[] = [];

          for await (const item of client.readStream(stream)) {
            if (item.event) {
              found.push(item.event.id);
            }
          }

          expect(found).toEqual([event.id]);
        }

        committed.clear();
        started.clear();
        const after = ['group-election-c', 'group-election-d'].map(
          (stream) => ({
            stream,
            event: jsonEvent({ type: 'group-after', data: { stream } }),
          }),
        );
        const later = await Promise.all(
          after.map(({ stream, event }) =>
            client.appendToStream(stream, event, {
              streamState: ANY,
              deadline: 30000,
            }),
          ),
        );

        expect(committed.size).toBeGreaterThanOrEqual(1);
        expect(committed.size).toBeLessThanOrEqual(2);
        verifyCommits();
        const positions = [...acknowledged, ...later]
          .map((result) => result.position!.commit)
          .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));

        expect(positions).toEqual(
          positions.map((_, i) => positions[0] + BigInt(i)),
        );
        const records: Array<{ id: string; position: bigint }> = [];

        for await (const { event } of client.readAll()) {
          if (
            event &&
            [...before, ...after].some((item) => item.event.id === event.id)
          ) {
            records.push({ id: event.id, position: event.position.commit });
          }
        }

        expect(records.map((record) => record.id).sort()).toEqual(
          [...before, ...after].map((item) => item.event.id).sort(),
        );
        expect(
          records
            .map((record) => record.position)
            .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0)),
        ).toEqual(positions);

        for (const [index, item] of [...before, ...after].entries()) {
          expect(
            records.find((record) => record.id === item.event.id)?.position,
          ).toBe([...acknowledged, ...later][index].position!.commit);
        }
      } finally {
        await replicaSet.unpause(oldPrimary);
      }
    } finally {
      mongo.off('commandStarted', onStarted);
      mongo.off('commandSucceeded', onSucceeded);
    }
  });

  it('reports a simulated lost grouped acknowledgement after election as unknown without replay', async () => {
    const oldPrimary = await replicaSet.primary();
    const items = ['group-uncertain-a', 'group-uncertain-b'].map((stream) => ({
      stream,
      event: jsonEvent({ type: 'uncertain-election', data: { stream } }),
    }));
    const streamsToQueue = new Set(items.map(({ stream }) => stream));
    const dispatcher = backend['groupDispatcher']!;
    const enqueue = dispatcher.enqueue.bind(
      dispatcher,
    ) as typeof dispatcher.enqueue;
    let markQueued!: () => void;
    const queued = new Promise<void>((resolve) => {
      markQueued = resolve;
    });
    let release!: () => void;
    let entered!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const committed = new Promise<void>((resolve) => {
      entered = resolve;
    });
    // eslint-disable-next-line @typescript-eslint/unbound-method
    const original = ClientSession.prototype.commitTransaction;
    const spy = jest
      .spyOn(ClientSession.prototype, 'commitTransaction')
      .mockImplementation(async function (this: ClientSession) {
        await original.call(this);

        if ((this as unknown as { client: MongoClient }).client === mongo) {
          entered();
          await gate;
          throw new Error('simulated lost acknowledgement');
        }
      });
    const enqueueSpy = jest
      .spyOn(dispatcher, 'enqueue')
      .mockImplementation((...args) => {
        const result = enqueue(...args);

        streamsToQueue.delete(args[0].stream);

        if (streamsToQueue.size === 0) {
          markQueued();
        }

        return result;
      });
    let releaseAdmission: (() => void) | undefined;
    let setupTimer: ReturnType<typeof setTimeout> | undefined;
    let paused = false;

    try {
      // Hold admission until both RPCs reach the dispatcher. It seals the group
      // after acquiring admission, so transport timing cannot split this batch.
      releaseAdmission = await backend['admission']!.acquire(1);
      const results = Promise.allSettled(
        items.map(({ stream, event }) =>
          client.appendToStream(stream, event, {
            streamState: ANY,
            deadline: 90000,
          }),
        ),
      );

      const setupDeadline = new Promise<never>((_, reject) => {
        setupTimer = setTimeout(
          () => reject(new Error('both appends did not reach a shared commit')),
          20_000,
        );
      });

      await Promise.race([queued, setupDeadline]);
      releaseAdmission();
      await Promise.race([committed, setupDeadline]);
      clearTimeout(setupTimer);
      await replicaSet.pause(oldPrimary);
      paused = true;
      expect(await replicaSet.primary(oldPrimary)).not.toBe(oldPrimary);
      release();

      for (const result of await results) {
        expect(result.status).toBe('rejected');

        if (result.status !== 'rejected') {
          throw new Error('expected unknown');
        }

        expect(result.reason).toBeInstanceOf(UnknownError);
      }

      expect(spy).toHaveBeenCalledTimes(1);
      spy.mockRestore();

      for (const { stream, event } of items) {
        const ids: string[] = [];

        for await (const item of client.readStream(stream)) {
          if (item.event) {
            ids.push(item.event.id);
          }
        }

        expect(ids).toEqual([event.id]);
      }
    } finally {
      clearTimeout(setupTimer);
      releaseAdmission?.();
      release();
      enqueueSpy.mockRestore();
      spy.mockRestore();

      if (paused) {
        await replicaSet.unpause(oldPrimary);
      }
    }
  });

  it('preserves acknowledged events and reconnects to the elected primary', async () => {
    const stream = 'election-survival';
    const first = jsonEvent({ type: 'before-election', data: { value: 1 } });
    const second = jsonEvent({ type: 'after-election', data: { value: 2 } });
    const ack = await client.appendToStream(stream, first, {
      streamState: NO_STREAM,
    });

    expect(ack.nextExpectedRevision).toBe(0n);
    const oldPrimary = await replicaSet.primary();

    await replicaSet.pause(oldPrimary);

    try {
      const newPrimary = await replicaSet.primary(oldPrimary);

      expect(newPrimary).not.toBe(oldPrimary);
      const events: unknown[] = [];

      for await (const { event } of client.readStream(stream)) {
        events.push(event);
      }

      expect(events).toHaveLength(1);
      expect(events[0]).toMatchObject({
        id: first.id,
        type: first.type,
        revision: 0,
        data: { value: 1 },
      });
      const next = await client.appendToStream(stream, second, {
        streamState: 0n,
      });

      expect(next.nextExpectedRevision).toBe(1n);
      await expect(
        client.appendToStream(stream, jsonEvent({ type: 'stale', data: {} }), {
          streamState: 0n,
        }),
      ).rejects.toBeInstanceOf(WrongExpectedVersionError);
      const after: Array<{ id: string; revision: bigint } | undefined> = [];

      for await (const { event } of client.readStream(stream)) {
        after.push(event);
      }

      expect(after.map((event) => event?.id)).toEqual([first.id, second.id]);
      expect(after.map((event) => Number(event?.revision))).toEqual([0, 1]);
    } finally {
      await replicaSet.unpause(oldPrimary);
    }
  });
});
