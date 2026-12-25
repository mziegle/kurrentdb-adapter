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
import { KurrentDBClient } from '@kurrent/kurrentdb-client';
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

  it.each(['settings', 'metadata'])(
    'serializes an append behind a concurrent %s revocation over gRPC',
    async (kind) => {
      await start();
      const stream = `settings-race-${randomUUID()}`;
      const changeStream = kind === 'settings' ? '$settings' : `$$${stream}`;
      const salt = Buffer.from('0123456789abcdef');

      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['writers'], disabled = false WHERE login_name = 'alice'",
      );
      await pool.query(
        "INSERT INTO adapter_auth_users(login_name, password_salt, password_hash, groups) VALUES ($1, $2, $3, ARRAY['$admins']) ON CONFLICT (login_name) DO UPDATE SET password_salt = EXCLUDED.password_salt, password_hash = EXCLUDED.password_hash, groups = EXCLUDED.groups, disabled = false",
        ['race-admin', salt, scryptSync('admin-password', salt, 64)],
      );
      process.env.EXPERIMENTAL_WRITE_AUTH = 'true';
      const backend = app.get<PostgresEventStoreService>(EVENT_STORE_BACKEND);
      const internal = backend as unknown as {
        lockStreamTransaction(
          db: import('pg').PoolClient,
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

          if (name === changeStream) {
            entered();
            await gate;
          }
        });
      const append = (name: string, credential: string, data: object) =>
        new Promise<number>((resolve) => {
          const metadata = new Metadata();

          metadata.set('authorization', basic(credential));
          const call = client.append(
            metadata,
            { deadline: Date.now() + 10000 },
            (error, response) => {
              resolve(
                error?.code ??
                  ((response as { success?: unknown })?.success
                    ? status.OK
                    : status.UNKNOWN),
              );
            },
          );

          call.write({
            options: {
              streamIdentifier: { streamName: Buffer.from(name) },
              any: {},
            },
          });
          call.write({
            proposedMessage: {
              id: { string: randomUUID() },
              metadata: { type: 'race', 'content-type': 'application/json' },
              data: Buffer.from(JSON.stringify(data)),
            },
          });
          call.end();
        });

      try {
        const change = append(
          changeStream,
          'race-admin:admin-password',
          kind === 'settings'
            ? { $userStreamAcl: { $w: ['other'] } }
            : { $acl: { $w: ['other'] } },
        );

        await locked;
        const pending = append(stream, 'alice:correct-password', {});
        let waiting = false;

        for (let i = 0; i < 200; i++) {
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
        expect(await change).toBe(status.OK);
        expect(await pending).toBe(status.PERMISSION_DENIED);
        const events = await pool.query<{ count: number }>(
          'SELECT count(*)::int AS count FROM stream_events WHERE stream_name = $1',
          [stream],
        );

        expect(events.rows[0].count).toBe(0);
      } finally {
        release();
        spy.mockRestore();
        delete process.env.EXPERIMENTAL_WRITE_AUTH;

        if (kind === 'settings') {
          expect(
            await append('$settings', 'race-admin:admin-password', {}),
          ).toBe(status.OK);
        }

        client.close();
        await app.close();
      }
    },
    120000,
  );

  it.each([
    ['group revocation', "groups = '{}'", status.PERMISSION_DENIED],
    ['user disable', 'disabled = true', status.UNAUTHENTICATED],
  ])(
    'serializes a real append behind uncommitted %s',
    async (_label, update, expected) => {
      await start();
      const sdk = KurrentDBClient.connectionString(
        `kurrentdb://localhost:${port}?tls=false`,
      );
      const stream = `principal-race-${randomUUID()}`;
      const db = await pool.connect();

      try {
        await pool.query(
          "UPDATE adapter_auth_users SET groups = ARRAY['writers'], disabled = false WHERE login_name = 'alice'",
        );
        await sdk.setStreamMetadata(stream, {
          acl: { writeRoles: ['writers'] },
        });
        process.env.EXPERIMENTAL_WRITE_AUTH = 'true';
        await db.query('BEGIN');
        await db.query(
          `UPDATE adapter_auth_users SET ${update} WHERE login_name = 'alice'`,
        );
        const metadata = new Metadata();

        metadata.set('authorization', basic('alice:correct-password'));
        const pending = new Promise<number>((resolve) => {
          const call = client.append(
            metadata,
            { deadline: Date.now() + 10000 },
            (error, response) => {
              resolve(
                error?.code ??
                  ((response as { success?: unknown })?.success
                    ? status.OK
                    : status.UNKNOWN),
              );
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
              metadata: { type: 'race', 'content-type': 'application/json' },
              data: Buffer.from('{}'),
            },
          });
          call.end();
        });
        let waiting = false;

        for (let i = 0; i < 200; i++) {
          const result = await pool.query(
            "SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%FOR SHARE%'",
          );

          if (result.rowCount) {
            waiting = true;
            break;
          }

          await new Promise((resolve) => setTimeout(resolve, 20));
        }

        expect(waiting).toBe(true);
        await db.query('COMMIT');
        expect(await pending).toBe(expected);
        const events = await pool.query<{ count: number }>(
          'SELECT count(*)::int AS count FROM stream_events WHERE stream_name = $1',
          [stream],
        );

        expect(events.rows[0].count).toBe(0);
      } finally {
        await db.query('ROLLBACK');
        db.release();
        delete process.env.EXPERIMENTAL_WRITE_AUTH;
        await pool.query(
          "UPDATE adapter_auth_users SET groups = '{}', disabled = false WHERE login_name = 'alice'",
        );
        await sdk.dispose();
        client.close();
        await app.close();
      }
    },
    120000,
  );

  afterAll(async () => {
    client?.close();
    await app?.close();
    await pool?.end();
    await container?.stop();
    process.env = previous;
  }, 120000);
});
