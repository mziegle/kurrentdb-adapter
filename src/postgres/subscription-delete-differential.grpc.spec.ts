import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  PostgreSqlContainer,
  StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import { GenericContainer, StartedTestContainer, Wait } from 'testcontainers';
import { KurrentDBClient, jsonEvent, START } from '@kurrent/kurrentdb-client';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { join } from 'node:path';
import { AppModule } from '../app.module';
import { getFreePort } from '../../test/util/get-free-port';

const timeout = <T>(p: Promise<T>, ms = 5000): Promise<T | 'timeout'> =>
  new Promise((resolve, reject) => {
    const t = setTimeout(() => resolve('timeout'), ms);

    p.then(
      (v) => {
        clearTimeout(t);
        resolve(v);
      },
      (e: unknown) => {
        clearTimeout(t);
        reject(e instanceof Error ? e : new Error(String(e)));
      },
    );
  });

type ObservedEvent = { event?: { type: string; revision: bigint } };
type Observation =
  | 'timeout'
  | 'done'
  | { type: string | undefined; revision: string }
  | { error: string };

const result = async (
  p: Promise<IteratorResult<ObservedEvent>>,
  ms = 3000,
): Promise<Observation> => {
  try {
    const r = await timeout(p, ms);

    if (r === 'timeout') {
      return 'timeout';
    }

    if (r.done) {
      return 'done';
    }

    return {
      type: r.value.event?.type,
      revision: String(r.value.event?.revision),
    };
  } catch (e: unknown) {
    return { error: e instanceof Error ? e.constructor.name : String(e) };
  }
};

describe('real Kurrent vs PostgreSQL subscription deletion differential', () => {
  let db: StartedPostgreSqlContainer,
    ref: StartedTestContainer,
    app: INestMicroservice;
  let reference: KurrentDBClient, postgres: KurrentDBClient;
  const previous = { ...process.env };

  beforeAll(async () => {
    db = await new PostgreSqlContainer('postgres:16-alpine').start();
    ref = await new GenericContainer(
      'docker.kurrent.io/kurrent-latest/kurrentdb@sha256:e5c9d59716174a4a47f9d54d6ce45aaaca48114b7ee668135aeb9f16934d74c8',
    )
      .withEnvironment({
        KURRENTDB_INSECURE: 'true',
        KURRENTDB_RUN_PROJECTIONS: 'None',
        KURRENTDB_ENABLE_ATOM_PUB_OVER_HTTP: 'true',
      })
      .withExposedPorts(2113)
      .withWaitStrategy(Wait.forHttp('/health/live', 2113).forStatusCode(204))
      .withStartupTimeout(120000)
      .start();
    process.env.POSTGRES_URL = db.getConnectionUri();
    process.env.EVENT_STORE_BACKEND = 'postgres';
    delete process.env.EXPERIMENTAL_READ_AUTH;
    const module = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();
    const port = await getFreePort();
    const dir = join(__dirname, '../../proto/Grpc');

    app = module.createNestMicroservice({
      transport: Transport.GRPC,
      options: {
        package: [
          'event_store.client.streams',
          'event_store.client.server_features',
        ],
        protoPath: [
          join(dir, 'streams.proto'),
          join(dir, 'serverfeatures.proto'),
        ],
        loader: { includeDirs: [dir] },
        url: `127.0.0.1:${port}`,
      },
    });
    await app.listen();
    postgres = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;
    reference = KurrentDBClient.connectionString`kurrentdb://${ref.getHost()}:${ref.getMappedPort(2113)}?tls=false`;
  }, 180000);
  afterAll(async () => {
    await reference?.dispose();
    await postgres?.dispose();
    await app?.close();
    await ref?.stop();
    await db?.stop();
    process.env = previous;
  }, 120000);

  async function scenario(
    client: KurrentDBClient,
    mode: 'active' | 'deleted' | 'tombstone',
  ) {
    const stream = `subscription-delete-${randomUUID()}`;

    await client.appendToStream(stream, jsonEvent({ type: 'old', data: {} }), {
      deadline: 5000,
    });

    if (mode === 'deleted') {
      await client.deleteStream(stream, { deadline: 5000 });
    }

    const sub = client.subscribeToStream(stream, { fromRevision: START });
    const caught = once(sub, 'caughtUp');
    const it = sub[Symbol.asyncIterator]();
    let first: Observation | undefined;

    try {
      if (mode !== 'deleted') {
        first = await result(it.next());
      }

      const caughtResult = await timeout(caught, 5000);

      if (caughtResult === 'timeout') {
        throw Error('caughtUp timeout');
      }

      const next = it.next();

      if (mode === 'tombstone') {
        await client.tombstoneStream(stream, { deadline: 5000 });
      } else {
        if (mode === 'active') {
          await client.deleteStream(stream, { deadline: 5000 });
        }

        await client.appendToStream(
          stream,
          jsonEvent({ type: 'new', data: {} }),
          { deadline: 5000 },
        );
      }

      const after = await result(next);
      const termination =
        mode === 'tombstone' ? await result(it.next(), 3000) : undefined;
      let read: Array<
        { type: string | undefined; revision: string } | { error: string }
      > = [];

      try {
        for await (const x of client.readStream(stream, {
          fromRevision: START,
          deadline: 5000,
        })) {
          read.push({
            type: x.event?.type,
            revision: String(x.event?.revision),
          });
        }
      } catch (e: unknown) {
        read = [{ error: e instanceof Error ? e.constructor.name : String(e) }];
      }

      return { first, after, termination, read };
    } finally {
      await sub.unsubscribe();
    }
  }

  it('rejects a subscription to an already tombstoned stream', async () => {
    async function observe(client: KurrentDBClient) {
      const stream = `subscription-tombstoned-${randomUUID()}`;

      await client.appendToStream(stream, jsonEvent({ type: 'old', data: {} }));
      await client.tombstoneStream(stream);
      const sub = client.subscribeToStream(stream, { fromRevision: START });

      try {
        return await result(sub[Symbol.asyncIterator]().next());
      } finally {
        await sub.unsubscribe();
      }
    }

    const expected = await observe(reference);

    expect(expected).toEqual({ error: 'StreamDeletedError' });
    expect(await observe(postgres)).toEqual(expected);
  }, 30000);

  it.each(['active', 'deleted', 'tombstone'] as const)(
    'matches reference for %s',
    async (mode) => {
      const expected = await scenario(reference, mode);
      const actual = await scenario(postgres, mode);

      console.log(JSON.stringify({ mode, expected, actual }));

      if (mode === 'deleted') {
        // The reference finite read has returned both not-found and the
        // recreated event in this sequence. Keep these observations separate
        // from the strict subscription comparison below.
        expect(actual.read).toEqual([{ type: 'new', revision: '1' }]);
        expect([
          [{ error: 'StreamNotFoundError' }],
          [{ type: 'new', revision: '1' }],
        ]).toContainEqual(expected.read);
        expect({ ...actual, read: undefined }).toEqual({
          ...expected,
          read: undefined,
        });
      } else {
        expect(actual).toEqual(expected);
      }
    },
    45000,
  );
});
