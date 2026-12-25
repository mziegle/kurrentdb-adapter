import {
  Client,
  ClientDuplexStream,
  ClientReadableStream,
  ClientWritableStream,
  credentials,
  loadPackageDefinition,
  Metadata,
  ServiceError,
  status,
} from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { jsonEvent, KurrentDBClient } from '@kurrent/kurrentdb-client';
import { INestMicroservice } from '@nestjs/common';
import { Transport } from '@nestjs/microservices';
import { Test } from '@nestjs/testing';
import {
  PostgreSqlContainer,
  StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import { randomUUID, scryptSync } from 'node:crypto';
import { join } from 'node:path';
import { Pool } from 'pg';
import { getFreePort } from '../../test/util/get-free-port';
import { AppModule } from '../app.module';
import { EVENT_STORE_BACKEND } from '../event-store/event-store-backend';
import { PostgresEventStoreService } from '../postgres/postgres-event-store.service';

type BatchResponse = {
  correlationId: { string: string };
  error?: { code: number; details: { type_url: string } };
  success?: object;
};

type Streams = Client & {
  batchAppend(
    metadata: Metadata,
    options: object,
  ): ClientDuplexStream<object, BatchResponse>;
  delete(
    request: object,
    metadata: Metadata,
    options: object,
    callback: (error: ServiceError | null, response: unknown) => void,
  ): void;
  tombstone(
    request: object,
    metadata: Metadata,
    options: object,
    callback: (error: ServiceError | null, response: unknown) => void,
  ): void;
  append(
    metadata: Metadata,
    options: object,
    callback: (error: ServiceError | null, response: unknown) => void,
  ): ClientWritableStream<object>;
  read(
    request: object,
    metadata: Metadata,
    options: object,
  ): ClientReadableStream<unknown>;
};
type Packages = {
  event_store: {
    client: {
      streams: {
        Streams: new (
          address: string,
          creds: ReturnType<typeof credentials.createInsecure>,
        ) => Streams;
      };
    };
  };
};

describe('experimental PostgreSQL Read authentication', () => {
  let container: StartedPostgreSqlContainer;
  let app: INestMicroservice;
  let client: Streams;
  let pool: Pool;
  let port: number;
  const previous = { ...process.env };

  beforeAll(async () => {
    container = await new PostgreSqlContainer('postgres:16-alpine').start();
    process.env.POSTGRES_URL = container.getConnectionUri();
    process.env.EVENT_STORE_BACKEND = 'postgres';
    process.env.EXPERIMENTAL_READ_AUTH = 'true';
    pool = new Pool({ connectionString: process.env.POSTGRES_URL });
    await pool.query(
      "CREATE TABLE adapter_auth_users (login_name TEXT PRIMARY KEY, password_salt BYTEA NOT NULL, password_hash BYTEA NOT NULL, disabled BOOLEAN NOT NULL DEFAULT FALSE, groups TEXT[] NOT NULL DEFAULT '{}')",
    );
    const salt = Buffer.from('0123456789abcdef');

    await pool.query(
      'INSERT INTO adapter_auth_users(login_name, password_salt, password_hash) VALUES ($1, $2, $3)',
      ['alice', salt, scryptSync('correct-password', salt, 64)],
    );
  }, 120000);

  async function start() {
    const module = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();

    port = await getFreePort();
    const dir = join(__dirname, '../../proto/Grpc');
    const proto = join(dir, 'streams.proto');

    app = module.createNestMicroservice({
      transport: Transport.GRPC,
      options: {
        package: 'event_store.client.streams',
        protoPath: proto,
        loader: { includeDirs: [dir] },
        url: `127.0.0.1:${port}`,
      },
    });
    await app.listen();
    const root = loadPackageDefinition(
      loadSync(proto, { includeDirs: [dir] }),
    ) as unknown as Packages;

    client = new root.event_store.client.streams.Streams(
      `127.0.0.1:${port}`,
      credentials.createInsecure(),
    );
  }

  const basic = (value: string) =>
    `Basic ${Buffer.from(value).toString('base64')}`;

  it.each(['delete', 'tombstone'] as const)(
    'authorizes %s using the delete ACL',
    async (operation) => {
      await start();
      const sdk = KurrentDBClient.connectionString(
        `kurrentdb://localhost:${port}?tls=false`,
      );
      const stream = `secured-${operation}`;

      try {
        await pool.query(
          "UPDATE adapter_auth_users SET groups = ARRAY['deleters'] WHERE login_name = 'alice'",
        );
        await sdk.appendToStream(stream, jsonEvent({ type: 'test', data: {} }));
        await sdk.setStreamMetadata(stream, {
          acl: {
            deleteRoles: ['deleters'],
            writeRoles: ['other'],
            metaWriteRoles: ['deleters'],
          },
        });
        process.env.EXPERIMENTAL_WRITE_AUTH = 'true';
        const metadata = new Metadata();

        metadata.set('authorization', basic('alice:correct-password'));
        const invoke = () =>
          new Promise<number>((resolve) =>
            client[operation](
              {
                options: {
                  streamIdentifier: { streamName: Buffer.from(stream) },
                  any: {},
                },
              },
              metadata,
              { deadline: Date.now() + 5000 },
              (error) => resolve(error?.code ?? status.OK),
            ),
          );

        await pool.query(
          "UPDATE adapter_auth_users SET groups = '{}' WHERE login_name = 'alice'",
        );
        expect(await invoke()).toBe(status.PERMISSION_DENIED);
        const before = await pool.query<{ deleted_at: Date | null }>(
          'SELECT * FROM stream_retention_policies WHERE stream_name = $1',
          [stream],
        );
        const tombstones = await pool.query(
          'SELECT * FROM tombstoned_streams WHERE stream_name = $1',
          [stream],
        );

        expect(before.rows[0].deleted_at).toBeNull();
        expect(tombstones.rowCount).toBe(0);
        await pool.query(
          "UPDATE adapter_auth_users SET groups = ARRAY['deleters'] WHERE login_name = 'alice'",
        );
        // Pause a real metadata append while it owns the canonical stream lock.
        const backend = app.get<PostgresEventStoreService>(EVENT_STORE_BACKEND);
        const internal = backend as unknown as {
          lockStreamTransaction(
            client: import('pg').PoolClient,
            name: string,
          ): Promise<void>;
        };
        const original = internal.lockStreamTransaction.bind(backend) as (
          db: import('pg').PoolClient,
          name: string,
        ) => Promise<void>;
        let release!: () => void;
        let entered!: () => void;
        const gate = new Promise<void>((resolve) => {
          release = resolve;
        });
        const locked = new Promise<void>((resolve) => {
          entered = resolve;
        });
        const spy = jest
          .spyOn(internal, 'lockStreamTransaction')
          .mockImplementation(async (db, name) => {
            await original(db, name);

            if (name === `$$${stream}`) {
              entered();
              await gate;
            }
          });

        try {
          const change = new Promise<void>((resolve, reject) => {
            const call = client.append(
              metadata,
              { deadline: Date.now() + 5000 },
              (error) => (error ? reject(error) : resolve()),
            );

            call.write({
              options: {
                streamIdentifier: { streamName: Buffer.from(`$$${stream}`) },
                any: {},
              },
            });
            call.write({
              proposedMessage: {
                id: { string: randomUUID() },
                metadata: {
                  type: '$metadata',
                  'content-type': 'application/json',
                },
                data: Buffer.from(JSON.stringify({ $acl: { $d: ['other'] } })),
              },
            });
            call.end();
          });

          await locked;
          const pending = invoke();
          let waiting = false;

          for (let i = 0; i < 100; i++) {
            const result = await pool.query(
              "SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND wait_event = 'advisory'",
            );

            if (result.rowCount) {
              waiting = true;
              break;
            }

            await new Promise((resolve) => setTimeout(resolve, 20));
          }

          expect(waiting).toBe(true);
          release();
          await change;
          expect(await pending).toBe(status.PERMISSION_DENIED);
        } finally {
          release();
          spy.mockRestore();
        }

        delete process.env.EXPERIMENTAL_WRITE_AUTH;
        await sdk.setStreamMetadata(stream, {
          acl: { deleteRoles: ['deleters'] },
        });
        process.env.EXPERIMENTAL_WRITE_AUTH = 'true';
        expect(await invoke()).toBe(status.OK);
      } finally {
        delete process.env.EXPERIMENTAL_WRITE_AUTH;
        await sdk.dispose();
        client.close();
        await app.close();
      }
    },
    120000,
  );

  it('returns correlated batch ACL denials without affecting allowed groups', async () => {
    await start();
    const sdk = KurrentDBClient.connectionString(
      `kurrentdb://localhost:${port}?tls=false`,
    );
    const denied = `batch-denied-${randomUUID()}`;
    const allowed = `batch-allowed-${randomUUID()}`;

    try {
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['writers'] WHERE login_name = 'alice'",
      );
      await sdk.setStreamMetadata(denied, { acl: { writeRoles: ['other'] } });
      await sdk.setStreamMetadata(allowed, {
        acl: { writeRoles: ['writers'] },
      });
      process.env.EXPERIMENTAL_WRITE_AUTH = 'true';
      const metadata = new Metadata();

      metadata.set('authorization', basic('alice:correct-password'));
      const ids = [randomUUID(), randomUUID(), randomUUID()];
      const responses = await new Promise<BatchResponse[]>(
        (resolve, reject) => {
          const call = client.batchAppend(metadata, {
            deadline: Date.now() + 10000,
          });
          const received: BatchResponse[] = [];

          call.on('data', (response: BatchResponse) => {
            received.push(response);

            if (received.length === ids.length) {
              resolve(received);
              call.cancel();
            }
          });
          call.on('error', reject);

          for (const [index, stream] of [denied, allowed, denied].entries()) {
            call.write({
              correlationId: { string: ids[index] },
              options: {
                streamIdentifier: { streamName: Buffer.from(stream) },
                any: {},
              },
              proposedMessages: [
                {
                  id: { string: randomUUID() },
                  metadata: {
                    type: 'batch-test',
                    'content-type': 'application/json',
                  },
                  data: Buffer.from('{"value":1}'),
                },
              ],
              isFinal: true,
            });
          }

          call.end();
        },
      );

      expect(responses).toHaveLength(3);
      const byId = new Map(
        responses.map((response) => [response.correlationId.string, response]),
      );

      for (const id of [ids[0], ids[2]]) {
        expect(byId.get(id)?.error?.code).toBe(7);
        expect(byId.get(id)?.error?.details.type_url).toBe(
          'type.googleapis.com/event_store.client.AccessDenied',
        );
      }

      expect(byId.get(ids[1])?.success).toBeDefined();
      const result = await pool.query(
        'SELECT stream_name, count(*)::int AS count FROM stream_events WHERE stream_name = ANY($1) GROUP BY stream_name',
        [[denied, allowed]],
      );

      expect(result.rows).toEqual([{ stream_name: allowed, count: 1 }]);
    } finally {
      delete process.env.EXPERIMENTAL_WRITE_AUTH;
      await sdk.dispose();
      client.close();
      await app.close();
    }
  }, 120000);

  it('authorizes writes and metadata atomically for persisted groups', async () => {
    await start();
    const sdk = KurrentDBClient.connectionString(
      `kurrentdb://localhost:${port}?tls=false`,
    );
    const event = () => jsonEvent({ type: 'write-test', data: {} });
    const append = (stream: string, data: object, type: string) =>
      new Promise<number>((resolve, reject) => {
        const metadata = new Metadata();

        metadata.set('authorization', basic('alice:correct-password'));
        const call = client.append(
          metadata,
          { deadline: Date.now() + 5000 },
          (error, response) => {
            if (error) {
              return resolve(error.code);
            }

            if (!response || !(response as { success?: unknown }).success) {
              return reject(new Error('Append did not succeed'));
            }

            resolve(status.OK);
          },
        );

        call.write({
          options: {
            streamIdentifier: { streamName: Buffer.from(stream) },
            any: {},
          },
        });
        call.write({
          proposedMessage: {
            id: { string: randomUUID() },
            metadata: { type, 'content-type': 'application/json' },
            data: Buffer.from(JSON.stringify(data)),
          },
        });
        call.end();
      });

    try {
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['writers'] WHERE login_name = 'alice'",
      );
      await sdk.appendToStream('write-acl', event());
      await sdk.setStreamMetadata('write-acl', {
        acl: { writeRoles: ['writers'], metaWriteRoles: ['writers'] },
      });
      const before = await pool.query<{ stream_name: string; count: number }>(
        'SELECT stream_name, count(*)::int AS count FROM stream_events WHERE stream_name = ANY($1) GROUP BY stream_name ORDER BY stream_name',
        [['write-acl', '$$write-acl']],
      );

      process.env.EXPERIMENTAL_WRITE_AUTH = 'true';
      await pool.query(
        "UPDATE adapter_auth_users SET groups = '{}' WHERE login_name = 'alice'",
      );
      expect(await append('write-acl', {}, 'write-test')).toBe(
        status.PERMISSION_DENIED,
      );
      expect(await append('$$write-acl', { $maxCount: 9 }, '$metadata')).toBe(
        status.PERMISSION_DENIED,
      );
      const after = await pool.query(
        'SELECT stream_name, count(*)::int AS count FROM stream_events WHERE stream_name = ANY($1) GROUP BY stream_name ORDER BY stream_name',
        [['write-acl', '$$write-acl']],
      );

      expect(after.rows).toEqual(before.rows);
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['writers'] WHERE login_name = 'alice'",
      );
      expect(await append('write-acl', {}, 'write-test')).toBe(status.OK);
      expect(
        await append(
          '$$write-acl',
          { $acl: { $w: ['writers'], $mw: ['writers'] } },
          '$metadata',
        ),
      ).toBe(status.OK);
      const final = await pool.query(
        'SELECT stream_name, count(*)::int AS count FROM stream_events WHERE stream_name = ANY($1) GROUP BY stream_name ORDER BY stream_name',
        [['write-acl', '$$write-acl']],
      );

      expect(final.rows).toEqual(
        before.rows.map((row) => ({ ...row, count: row.count + 1 })),
      );
    } finally {
      delete process.env.EXPERIMENTAL_WRITE_AUTH;
      await sdk.dispose();
      client.close();
      await app.close();
    }
  }, 120000);

  afterAll(async () => {
    client?.close();
    await app?.close();
    await pool?.end();
    await container?.stop();
    process.env = previous;
  }, 120000);
});
