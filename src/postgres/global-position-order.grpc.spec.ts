import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  PostgreSqlContainer,
  StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import {
  KurrentDBClient,
  jsonEvent,
  START,
  streamNameFilter,
} from '@kurrent/kurrentdb-client';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { join } from 'node:path';
import { Pool } from 'pg';
import { AppModule } from '../app.module';
import { EVENT_STORE_BACKEND } from '../event-store/event-store-backend';
import { PostgresEventStoreService } from './postgres-event-store.service';
import { getFreePort } from '../../test/util/get-free-port';
import { POSTGRES_GLOBAL_POSITION_LOCK_KEY } from './postgres.constants';

function bounded<T>(promise: Promise<T>, label: string): Promise<T> {
  let timer: NodeJS.Timeout;

  return Promise.race([
    promise,
    new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`Timeout: ${label}`)), 8000);
    }),
  ]).finally(() => clearTimeout(timer));
}

describe('PostgreSQL global position commit ordering', () => {
  let db: StartedPostgreSqlContainer;
  let app: INestMicroservice;
  let client: KurrentDBClient;
  let backend: PostgresEventStoreService;
  let observer: Pool;
  const previous = { ...process.env };

  beforeAll(async () => {
    db = await new PostgreSqlContainer('postgres:16-alpine').start();
    process.env.POSTGRES_URL = db.getConnectionUri();
    observer = new Pool({ connectionString: db.getConnectionUri() });
    process.env.EVENT_STORE_BACKEND = 'postgres';
    delete process.env.EXPERIMENTAL_READ_AUTH;
    delete process.env.EXPERIMENTAL_WRITE_AUTH;
    const module = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();

    backend = module.get(EVENT_STORE_BACKEND);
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
    client = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;
  }, 120000);
  afterAll(async () => {
    await client?.dispose();
    await app?.close();
    await observer?.end();
    await db?.stop();
    process.env = previous;
  }, 120000);

  it('never advances $all past an uncommitted lower position', async () => {
    const prefix = `global-order-${randomUUID()}`;
    const a = `${prefix}-a`,
      b = `${prefix}-b`,
      c = `${prefix}-c`;
    const sub = client.subscribeToAll({
      fromPosition: START,
      filter: streamNameFilter({ prefixes: [prefix] }),
    });
    const iter = sub[Symbol.asyncIterator]();
    const caughtUp = once(sub, 'caughtUp');
    // Start the iterator so the subscription is active before the writes.
    const first = iter.next();

    await bounded(caughtUp, 'caught up');
    const target = backend as unknown as {
      insertAppendEvents: (
        ...args: unknown[]
      ) => Promise<{ lastPosition: number; nextRevision: number }>;
    };
    const original = target.insertAppendEvents;
    let release!: () => void, reached!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const inserted = new Promise<void>((resolve) => {
      reached = resolve;
    });

    target.insertAppendEvents = async function (...args) {
      // Reflect.apply preserves the receiver of the private method under test.
      // oxlint-disable-next-line typescript/no-unnecessary-type-assertion
      const result = (await Reflect.apply(original, target, args)) as {
        lastPosition: number;
        nextRevision: number;
      };

      if (args[1] === a) {
        reached();
        await gate;
      }

      return result;
    };

    const appendA = client.appendToStream(
      a,
      jsonEvent({ type: 'step', data: { n: 'A' } }),
    );
    let appendB: ReturnType<typeof client.appendToStream> | undefined;

    try {
      await bounded(inserted, 'A inserted before commit');
      appendB = client.appendToStream(
        b,
        jsonEvent({ type: 'step', data: { n: 'B' } }),
      );
      let committed = false;

      void appendB.then(
        () => {
          committed = true;
        },
        () => {},
      );
      const bCommitted = await bounded(
        (async () => {
          const deadline = Date.now() + 7000;

          while (Date.now() < deadline) {
            if (committed) {
              return true;
            }

            const locks = await observer.query(
              'SELECT 1 FROM pg_locks WHERE locktype = $1 AND classid = 0 AND objid = $2 AND NOT granted',
              ['advisory', POSTGRES_GLOBAL_POSITION_LOCK_KEY],
            );

            if (locks.rowCount) {
              return false;
            }

            await new Promise((resolve) => setTimeout(resolve, 10));
          }

          throw new Error('B neither committed nor waited for the global lock');
        })(),
        'B committed or blocked on the global transaction lock',
      );

      if (bCommitted) {
        const seen = await bounded(first, 'B delivered while A uncommitted');

        release();
        await bounded(appendA, 'A commit');
        await client.appendToStream(
          c,
          jsonEvent({ type: 'step', data: { n: 'C' } }),
        );
        const next = await bounded(iter.next(), 'next after A commit');

        expect(next).toMatchObject({ value: { event: { data: { n: 'C' } } } });
        expect(seen).toMatchObject({ value: { event: { data: { n: 'A' } } } });
      } else {
        release();
        await bounded(Promise.all([appendA, appendB]), 'both commits');
        expect(await bounded(first, 'first event')).toMatchObject({
          value: { event: { data: { n: 'A' } } },
        });
        expect(await bounded(iter.next(), 'second event')).toMatchObject({
          value: { event: { data: { n: 'B' } } },
        });
      }
    } finally {
      release();
      target.insertAppendEvents = original;
      await Promise.allSettled([appendA, ...(appendB ? [appendB] : [])]);
      await sub.unsubscribe();
    }
  }, 30000);
});
