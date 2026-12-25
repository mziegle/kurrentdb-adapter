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
  UnknownError,
} from '@kurrent/kurrentdb-client';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { Pool, PoolClient } from 'pg';
import { AppModule } from '../app.module';
import { EVENT_STORE_BACKEND } from '../event-store/event-store-backend';
import { PostgresEventStoreService } from './postgres-event-store.service';
import { getFreePort } from '../../test/util/get-free-port';

function bounded<T>(promise: Promise<T>, label: string): Promise<T> {
  let timer: NodeJS.Timeout;

  return Promise.race([
    promise,
    new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`Timeout: ${label}`)), 8000);
    }),
  ]).finally(() => clearTimeout(timer));
}

describe('BatchAppend unexpected database failures', () => {
  let db: StartedPostgreSqlContainer;
  let app: INestMicroservice;
  let client: KurrentDBClient;
  let peerClient: KurrentDBClient;
  let backend: PostgresEventStoreService;
  let observer: Pool;
  let portForCancel: number;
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

    portForCancel = port;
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
    peerClient = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;
  }, 120000);
  afterAll(async () => {
    await peerClient?.dispose();
    await client?.dispose();
    await app?.close();
    await observer?.end();
    await db?.stop();
    process.env = previous;
  }, 120000);

  it.each([false, true])(
    'settles failed and healthy groups (separate client: %s)',
    async (separate) => {
      const id = randomUUID();
      const target = backend as unknown as {
        insertAppendEvents: (...args: unknown[]) => Promise<unknown>;
      };
      const original = target.insertAppendEvents;
      const originalBatch = backend.batchAppend.bind(
        backend,
      ) as PostgresEventStoreService['batchAppend'];
      let peerEntered!: () => void,
        releasePeer!: () => void,
        peerFinished!: () => void;
      const peerSeen = new Promise<void>((resolve) => {
        peerEntered = resolve;
      });
      const peerDone = new Promise<void>((resolve) => {
        peerFinished = resolve;
      });
      const peerGate = new Promise<void>((resolve) => {
        releasePeer = resolve;
      });

      backend.batchAppend = async function (...args) {
        const name = Buffer.from(
          args[0][0].options?.streamIdentifier?.streamName ?? [],
        ).toString();

        if (name === `${id}-peer`) {
          peerEntered();
          await peerGate;

          try {
            return await Reflect.apply(originalBatch, backend, args);
          } finally {
            peerFinished();
          }
        }

        return Reflect.apply(originalBatch, backend, args);
      };

      let release!: () => void, entered!: () => void;
      const gate = new Promise<void>((r) => {
        release = r;
      });
      const seen = new Promise<void>((r) => {
        entered = r;
      });

      target.insertAppendEvents = async function (...args: unknown[]) {
        if (args[1] === `${id}-fail`) {
          entered();
          await gate;
          await (args[0] as PoolClient).query(
            'INSERT INTO deliberately_missing_batch_test_table VALUES (1)',
          );
        }

        return Reflect.apply(original, target, args);
      };

      const append = (name: string) =>
        client.appendToStream(
          `${id}-${name}`,
          jsonEvent({ type: 't', data: { name } }),
        );
      const observe = (p: Promise<unknown>) =>
        p.then(
          () => ({ status: 'fulfilled' as const }),
          (error: Error) => ({ status: 'rejected' as const, error }),
        );
      const first = observe(append('fail'));

      try {
        await bounded(seen, 'failure gate');
        const second = observe(
          (separate ? peerClient : client).appendToStream(
            `${id}-peer`,
            jsonEvent({ type: 't', data: { name: 'peer' } }),
          ),
        );
        const ordinary = observe(
          peerClient.appendToStream(
            `${id}-ordinary`,
            jsonEvent({ type: 't', data: { name: 'ordinary' } }),
            { credentials: { username: 'test', password: 'test' } },
          ),
        );

        await bounded(peerSeen, 'peer arrived at backend');
        release();
        const failed = await bounded(first, 'failed batch');

        releasePeer();
        const outcomes = [
          failed,
          await bounded(second, 'peer batch'),
          await bounded(ordinary, 'ordinary append'),
        ];

        await bounded(peerDone, 'peer backend completion');

        target.insertAppendEvents = original;
        const after = await bounded(
          observe(append('after')),
          'subsequent batch',
        );
        const persisted = await observer.query<{ stream_name: string }>(
          'SELECT stream_name FROM stream_events WHERE stream_name LIKE $1 ORDER BY stream_name',
          [`${id}-%`],
        );

        expect(persisted.rows.map((row) => row.stream_name)).toEqual([
          `${id}-after`,
          `${id}-ordinary`,
          `${id}-peer`,
        ]);
        expect(outcomes[0].status).toBe('rejected');

        if (outcomes[0].status === 'rejected') {
          expect(outcomes[0].error).toBeInstanceOf(UnknownError);
        }

        expect(outcomes[1].status).toBe('fulfilled');
        const peerEvents = await bounded(
          (async () => {
            const events: unknown[] = [];

            for await (const event of peerClient.readStream(`${id}-peer`)) {
              events.push(event.event?.data);
            }

            return events;
          })(),
          'peer readback',
        );

        expect(peerEvents).toHaveLength(1);
        expect(peerEvents[0]).toEqual({ name: 'peer' });
        expect(outcomes[2].status).toBe('fulfilled');
        expect(after.status).toBe('fulfilled');
      } finally {
        release();
        releasePeer();
        backend.batchAppend = originalBatch;
        target.insertAppendEvents = original;
      }
    },
    20000,
  );

  it('cancels a client after commit without claiming rollback', async () => {
    const stream = `${randomUUID()}-cancelled`;
    const cancelledClient = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${portForCancel}?tls=false`;
    const original = backend.batchAppend.bind(
      backend,
    ) as PostgresEventStoreService['batchAppend'];
    let entered!: () => void, release!: () => void;
    const seen = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });

    backend.batchAppend = async function (...args) {
      const response = await Reflect.apply(original, backend, args);

      if (
        Buffer.from(
          args[0][0].options?.streamIdentifier?.streamName ?? [],
        ).toString() === stream
      ) {
        entered();
        await gate;
      }

      return response;
    };

    const outcome = cancelledClient
      .appendToStream(stream, jsonEvent({ type: 't', data: {} }))
      .then(
        () => ({ status: 'fulfilled' as const }),
        (error: Error) => ({ status: 'rejected' as const, error }),
      );

    try {
      await bounded(seen, 'committed before cancellation');
      await bounded(cancelledClient.dispose(), 'cancel client');
      const result = await bounded(outcome, 'cancelled append');

      expect(result.status).toBe('rejected');

      if (result.status === 'rejected') {
        expect(result.error).toBeInstanceOf(UnknownError);
        expect(result.error).toMatchObject({ code: 1 });
        expect(result.error.message).toMatch(/CANCELLED/);
      }

      const rows = await observer.query(
        'SELECT stream_name FROM stream_events WHERE stream_name = $1',
        [stream],
      );

      expect(rows.rows).toHaveLength(1);
    } finally {
      release();
      backend.batchAppend = original;
      await cancelledClient.dispose();
    }
  }, 20000);

  it('reports an unknown outcome after a committed append and keeps the stream usable', async () => {
    const stream = `${randomUUID()}-committed`;
    const original = backend.batchAppend.bind(
      backend,
    ) as PostgresEventStoreService['batchAppend'];
    const injected = jest.spyOn(backend, 'batchAppend');

    injected.mockImplementation(async (...args) => {
      const response = await original(...args);

      if (
        Buffer.from(
          args[0][0].options?.streamIdentifier?.streamName ?? [],
        ).toString() === stream
      ) {
        throw new Error('injected after acknowledged database commit');
      }

      return response;
    });

    try {
      await expect(
        bounded(
          client.appendToStream(stream, jsonEvent({ type: 't', data: {} })),
          'unknown',
        ),
      ).rejects.toBeInstanceOf(UnknownError);
      await bounded(
        client.appendToStream(
          `${stream}-after`,
          jsonEvent({ type: 't', data: {} }),
        ),
        'after unknown',
      );
      const rows = await observer.query<{ stream_name: string }>(
        'SELECT stream_name FROM stream_events WHERE stream_name = ANY($1) ORDER BY stream_name',
        [[stream, `${stream}-after`]],
      );

      expect(rows.rows.map((row) => row.stream_name)).toEqual([
        stream,
        `${stream}-after`,
      ]);
    } finally {
      injected.mockRestore();
    }
  }, 20000);
});
