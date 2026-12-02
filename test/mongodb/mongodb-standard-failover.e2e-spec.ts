import { INestMicroservice } from '@nestjs/common';
import { Transport } from '@nestjs/microservices';
import { Test } from '@nestjs/testing';
import {
  AllStreamResolvedEvent,
  jsonEvent,
  KurrentDBClient,
  NO_STREAM,
  Position,
  START,
  streamNameFilter,
  UnknownError,
} from '@kurrent/kurrentdb-client';
import { ClientSession, MongoClient } from 'mongodb';
import { join } from 'node:path';
import { AppModule } from '../../src/app.module';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { getFreePort } from '../util/get-free-port';
import { startMongoElectionFixture } from './mongodb-election-fixture';

const writeDeadline = 90_000;
const appendCredentials = { username: 'test', password: 'test' };

async function within<T>(
  operation: Promise<T>,
  label: string,
  milliseconds = 20_000,
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;

  try {
    return await Promise.race([
      operation,
      new Promise<never>((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(`Timed out waiting for ${label}`)),
          milliseconds,
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

function eventFor(revision: number) {
  return jsonEvent({ type: 'standard-failover', data: { revision } });
}

describe('MongoDB standard write path across replica-set elections', () => {
  jest.setTimeout(180_000);

  const previous = { ...process.env };
  let replicaSet: Awaited<ReturnType<typeof startMongoElectionFixture>>;
  let app: INestMicroservice | undefined;
  let client: KurrentDBClient;
  let mongo: MongoClient;

  async function startAdapter() {
    const port = await getFreePort();
    const fixture = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();
    const backend = fixture.get<MongoEventStoreService>(EVENT_STORE_BACKEND);

    mongo = backend['infrastructure'].getClient();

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
  }

  async function stopAdapter() {
    try {
      await client?.dispose();
    } finally {
      await app?.close();
      app = undefined;
    }
  }

  beforeAll(async () => {
    replicaSet = await startMongoElectionFixture();
    Object.assign(process.env, {
      EVENT_STORE_BACKEND: 'mongodb',
      MONGODB_URI: `${replicaSet.uri}&connectTimeoutMS=5000&socketTimeoutMS=5000`,
      MONGODB_DATABASE: 'standard_failover',
      MONGODB_EXPERIMENTAL_GROUP_COMMIT: 'false',
      MONGODB_UNSAFE_ENABLE_SCAVENGE: 'false',
    });
    await startAdapter();
  });

  afterAll(async () => {
    try {
      await stopAdapter();
    } finally {
      try {
        await replicaSet?.stop();
      } finally {
        process.env = previous;
      }
    }
  });

  it.each([
    { rpc: 'Append', committed: true, count: 1 },
    { rpc: 'BatchAppend', committed: true, count: 2 },
    { rpc: 'Append', committed: false, count: 1 },
  ])(
    'reconciles an unacknowledged $rpc across election (committed=$committed)',
    async ({ rpc, committed, count }) => {
      const stream = `standard-${rpc}-${committed}`;
      const seed = eventFor(0);
      const events = Array.from({ length: count }, (_, index) =>
        eventFor(index + 1),
      );
      const options = {
        deadline: writeDeadline,
        // Per-call credentials select legacy Append in the official client.
        credentials: rpc === 'Append' ? appendCredentials : undefined,
      };

      await client.appendToStream(stream, seed, {
        ...options,
        credentials: appendCredentials,
        streamState: NO_STREAM,
      });

      async function readStream() {
        const observed: { id: string; revision: bigint }[] = [];

        for await (const { event } of client.readStream(stream, {
          deadline: 20_000,
        })) {
          if (!event) {
            throw new Error(`Missing event in ${stream}`);
          }

          observed.push({ id: event.id, revision: BigInt(event.revision) });
        }

        return observed;
      }

      const oldPrimary = await replicaSet.primary();
      let primaryPaused = false;
      let reachedBoundary!: () => void;
      let releaseResponse!: () => void;
      const atBoundary = new Promise<void>((resolve) => {
        reachedBoundary = resolve;
      });
      const responseGate = new Promise<void>((resolve) => {
        releaseResponse = resolve;
      });

      const session = mongo.startSession();
      // eslint-disable-next-line @typescript-eslint/unbound-method
      const commit = ClientSession.prototype.commitTransaction;

      jest
        .spyOn(session, 'commitTransaction')
        .mockImplementationOnce(async () => {
          if (committed) {
            await commit.call(session);
          } else {
            await session.abortTransaction();
          }

          reachedBoundary();
          await responseGate;
          throw new Error('simulated lost transaction response');
        });
      const sessionSpy = jest
        .spyOn(mongo, 'startSession')
        .mockReturnValueOnce(session);

      const write = client.appendToStream(stream, events, {
        ...options,
        streamState: 0n,
      });
      const outcome = write.then(
        () => ({ acknowledged: true as const }),
        (error: unknown) => ({ acknowledged: false as const, error }),
      );

      try {
        await within(
          Promise.race([
            atBoundary,
            outcome.then((result) => {
              throw new Error('Write settled before the transaction hook', {
                cause: result.acknowledged ? undefined : result.error,
              });
            }),
          ]),
          'the transaction hook',
        );
        await replicaSet.pause(oldPrimary);
        primaryPaused = true;
        await replicaSet.primary(oldPrimary);
        releaseResponse();

        const result = await within(outcome, 'the client write error');

        if (result.acknowledged) {
          throw new Error('Expected the write outcome to be unknown');
        }

        expect(result.error).toBeInstanceOf(UnknownError);

        const expected = [seed, ...(committed ? events : [])].map(
          ({ id }, index) => ({ id, revision: BigInt(index) }),
        );
        const observed = await readStream();

        expect(observed).toEqual(expected);

        const nextEvents =
          observed.length === 1 ? events : [eventFor(count + 1)];

        await expect(
          within(
            client.appendToStream(stream, nextEvents, {
              ...options,
              streamState: observed[observed.length - 1].revision,
            }),
            'the reconciled write',
          ),
        ).resolves.toMatchObject({
          nextExpectedRevision: BigInt(expected.length + nextEvents.length - 1),
        });
        expect(await readStream()).toEqual([
          ...expected,
          ...nextEvents.map(({ id }, index) => ({
            id,
            revision: BigInt(expected.length + index),
          })),
        ]);
      } finally {
        releaseResponse();
        sessionSpy.mockRestore();

        if (primaryPaused) {
          await replicaSet.unpause(oldPrimary);
        }

        await session.endSession();
      }
    },
  );

  it('resumes $all from a saved checkpoint after election and adapter restart', async () => {
    const stream = 'standard-subscription';
    const filter = streamNameFilter({ prefixes: [stream] });
    const events = Array.from({ length: 4 }, (_, index) => eventFor(index));
    const processed = new Set<string>();
    const effects: string[] = [];
    let checkpoint: Position | undefined;

    function subscribe() {
      return client.subscribeToAll({
        fromPosition: checkpoint ?? START,
        filter,
      });
    }

    async function consume(
      iterator: AsyncIterator<AllStreamResolvedEvent, void>,
      revision: number,
      saveCheckpoint = true,
    ) {
      const result = await within(
        iterator.next(),
        `subscription revision ${revision}`,
      );
      const event = result.value?.event;

      if (!event?.position) {
        throw new Error(`Missing event position for revision ${revision}`);
      }

      expect(event).toMatchObject({
        streamId: stream,
        id: events[revision].id,
      });
      expect(BigInt(event.revision)).toBe(BigInt(revision));

      if (checkpoint) {
        expect(event.position.commit).toBeGreaterThan(checkpoint.commit);
        expect(event.position.prepare).toBeGreaterThan(checkpoint.prepare);
      }

      if (!processed.has(event.id)) {
        effects.push(event.id);
        processed.add(event.id);
      }

      if (saveCheckpoint) {
        checkpoint = event.position;
      }
    }

    async function append(revision: number) {
      return client.appendToStream(stream, events[revision], {
        credentials: appendCredentials,
        deadline: writeDeadline,
        streamState: revision === 0 ? NO_STREAM : BigInt(revision - 1),
      });
    }

    const initial = subscribe();
    const oldPrimary = await replicaSet.primary();
    let primaryPaused = false;

    try {
      const iterator = initial[Symbol.asyncIterator]() as AsyncIterator<
        AllStreamResolvedEvent,
        void
      >;

      await append(0);
      await consume(iterator, 0);
      await append(1);
      // Model processing that completed before its checkpoint was persisted.
      await consume(iterator, 1, false);

      await replicaSet.pause(oldPrimary);
      primaryPaused = true;
      const duringElection = append(2);

      // Observe election and the write together so neither rejection is orphaned.
      await Promise.all([replicaSet.primary(oldPrimary), duringElection]);
    } finally {
      try {
        await initial.unsubscribe();
      } finally {
        if (primaryPaused) {
          await replicaSet.unpause(oldPrimary);
        }
      }
    }

    await stopAdapter();
    await startAdapter();

    const resumed = subscribe();

    try {
      const iterator = resumed[Symbol.asyncIterator]() as AsyncIterator<
        AllStreamResolvedEvent,
        void
      >;

      await consume(iterator, 1);
      await consume(iterator, 2);
      await append(3);
      await consume(iterator, 3);

      expect(effects).toEqual(events.map(({ id }) => id));
    } finally {
      await resumed.unsubscribe();
    }
  });
});
