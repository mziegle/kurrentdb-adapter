import { INestMicroservice } from '@nestjs/common';
import { Transport } from '@nestjs/microservices';
import { Test } from '@nestjs/testing';
import {
  AllStreamResolvedEvent,
  END,
  jsonEvent,
  KurrentDBClient,
  NO_STREAM,
  Position,
  START,
  streamNameFilter,
  UnknownError,
} from '@kurrent/kurrentdb-client';
import {
  ClientSession,
  MongoClient,
  MongoNetworkError,
  MongoServerSelectionError,
} from 'mongodb';
import { once } from 'node:events';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { AppModule } from '../../src/app.module';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { getFreePort } from '../util/get-free-port';
import { reconcileElectionAppend } from './election-append-reconciliation';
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
    replicaSet = await startMongoElectionFixture({ enableTestCommands: true });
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
      // oxlint-disable-next-line typescript/unbound-method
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

  it('withholds rollback candidates from $all and does not checkpoint past their replacement', async () => {
    const stream = 'standard-all-rollback';
    const filter = streamNameFilter({ prefixes: [stream] });
    const [seed, rolledBack, replacement, sentinel] = [0, 1, 1, 2].map(
      eventFor,
    );
    const pausedFollowers = new Set<number>();

    async function append(
      event: ReturnType<typeof eventFor>,
      streamState: typeof NO_STREAM | bigint,
      acknowledgements?: number,
    ) {
      if (acknowledgements === undefined) {
        return client.appendToStream(stream, event, {
          credentials: appendCredentials,
          streamState,
          deadline: 20_000,
        });
      }

      // Override one real transaction to set up the otherwise unreachable
      // rollback candidate. The adapter's ordinary write concern stays intact.
      const session = mongo.startSession();
      // oxlint-disable-next-line typescript/unbound-method
      const start = ClientSession.prototype.startTransaction;

      jest
        .spyOn(session, 'startTransaction')
        .mockImplementationOnce((options) => {
          start.call(session, {
            ...options,
            writeConcern: { w: acknowledgements, j: true },
          });
        });
      const spy = jest
        .spyOn(mongo, 'startSession')
        .mockReturnValueOnce(session);

      try {
        return await append(event, streamState);
      } finally {
        spy.mockRestore();
        await session.endSession();
      }
    }

    async function readAllIds() {
      const ids: string[] = [];

      for await (const { event } of client.readAll({
        fromPosition: START,
        filter,
        deadline: 20_000,
      })) {
        if (event) {
          ids.push(event.id);
        }
      }

      return ids;
    }

    const anchor = (await append(seed, NO_STREAM, 3)).position;

    if (!anchor) {
      throw new Error('Initial append did not return a checkpoint');
    }

    const oldPrimary = await replicaSet.primary();
    const rollbackId = await replicaSet.rollbackId(oldPrimary);
    let primaryPaused = false;
    const followers = [0, 1, 2].filter((index) => index !== oldPrimary);
    const subscriptions: ReturnType<KurrentDBClient['subscribeToAll']>[] = [];

    try {
      await Promise.all(
        followers.map(async (index) => {
          pausedFollowers.add(index);
          await replicaSet.setReplicationPaused(index, true);
        }),
      );

      const candidate = await append(rolledBack, 0n, 1);

      expect(candidate.nextExpectedRevision).toBe(1n);

      const fromAnchor = client.subscribeToAll({
        fromPosition: anchor,
        filter,
      });

      subscriptions.push(fromAnchor);
      const fromEnd = client.subscribeToAll({ fromPosition: END, filter });

      subscriptions.push(fromEnd);
      const anchorIterator = fromAnchor[
        Symbol.asyncIterator
      ]() as AsyncIterator<AllStreamResolvedEvent, void>;
      const endIterator = fromEnd[Symbol.asyncIterator]() as AsyncIterator<
        AllStreamResolvedEvent,
        void
      >;

      await Promise.all([
        within(once(fromAnchor, 'caughtUp'), '$all from the saved checkpoint'),
        within(once(fromEnd, 'caughtUp'), '$all from END'),
        expect(readAllIds()).resolves.toEqual([seed.id]),
      ]);

      await replicaSet.pause(oldPrimary);
      primaryPaused = true;

      for (const index of followers) {
        await replicaSet.setReplicationPaused(index, false);
        pausedFollowers.delete(index);
      }

      await replicaSet.primary(oldPrimary);

      await replicaSet.unpause(oldPrimary);
      primaryPaused = false;
      const deadline = Date.now() + 30_000;

      let lastProbeError: unknown;

      for (;;) {
        try {
          if ((await replicaSet.rollbackId(oldPrimary)) !== rollbackId) {
            break;
          }

          lastProbeError = undefined;
        } catch (error) {
          if (!(
            error instanceof MongoNetworkError ||
            error instanceof MongoServerSelectionError
          )) {
            throw error;
          }

          lastProbeError = error;
        }

        if (Date.now() >= deadline) {
          throw new Error('The previous primary did not roll back', {
            cause: lastProbeError,
          });
        }

        await delay(250);
      }

      const final = await append(replacement, 0n);

      // A stale END cursor would skip the replacement at this reused position.
      expect(final.position).toEqual(candidate.position);
      await append(sentinel, 1n);
      const next = await Promise.all([
        within(
          anchorIterator.next(),
          'the replacement from the saved checkpoint',
        ),
        within(endIterator.next(), 'the replacement from END'),
      ]);

      for (const result of next) {
        expect(result.value?.event?.id).toBe(replacement.id);
        expect(result.value?.event?.position).toEqual(final.position);
      }

      await expect(readAllIds()).resolves.toEqual([
        seed.id,
        replacement.id,
        sentinel.id,
      ]);
    } finally {
      try {
        await Promise.all([
          ...(primaryPaused ? [replicaSet.unpause(oldPrimary)] : []),
          ...[...pausedFollowers].map((index) =>
            replicaSet.setReplicationPaused(index, false),
          ),
        ]);
      } finally {
        await Promise.all(subscriptions.map((sub) => sub.unsubscribe()));
      }
    }
  });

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
      // Attach both handlers immediately: election may outlast the append.
      const outcome = append(2).then(
        () => ({ acknowledged: true as const }),
        (error: unknown) => ({ acknowledged: false as const, error }),
      );

      await reconcileElectionAppend({
        outcome: within(
          outcome,
          'election append outcome',
          writeDeadline + 5_000,
        ),
        waitForPrimary: () => replicaSet.primary(oldPrimary),
        read: async () => {
          const observed: { id: string; revision: bigint }[] = [];

          for await (const { event } of client.readStream(stream, {
            deadline: 20_000,
          })) {
            if (!event) {
              throw new Error('Missing stream event during reconciliation');
            }

            observed.push({ id: event.id, revision: BigInt(event.revision) });
          }

          return observed;
        },
        retry: () =>
          within(
            append(2),
            'reconciled election append',
            writeDeadline + 5_000,
          ),
        expectedPrefix: events.slice(0, 2).map(({ id }, revision) => ({
          id,
          revision: BigInt(revision),
        })),
        target: { id: events[2].id, revision: 2n },
      });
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
