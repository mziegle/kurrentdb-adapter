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
import { scryptSync } from 'node:crypto';
import { join } from 'node:path';
import { Pool } from 'pg';
import { getFreePort } from '../../test/util/get-free-port';
import { AppModule } from '../app.module';
import { EVENT_STORE_BACKEND } from '../event-store/event-store-backend';
import { PostgresEventStoreService } from '../postgres/postgres-event-store.service';
import { PostgresPrincipalService } from './principal.service';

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

  async function read(authorization?: string): Promise<number> {
    const metadata = new Metadata();

    if (authorization) {
      metadata.set('authorization', authorization);
    }

    return new Promise((resolve) => {
      const call = client.read(
        {
          options: {
            all: { start: {} },
            count: 1,
            noFilter: {},
            uuidOption: { string: {} },
          },
        },
        metadata,
        { deadline: Date.now() + 5000 },
      );

      call.on('data', () => undefined);
      call.on('error', (error: ServiceError) => resolve(error.code));
      call.on('end', () => resolve(status.OK));
    });
  }

  const basic = (value: string) =>
    `Basic ${Buffer.from(value).toString('base64')}`;

  it('reads identity, ACL and events from one snapshot during concurrent changes', async () => {
    await start();
    const sdk = KurrentDBClient.connectionString(
      `kurrentdb://localhost:${port}?tls=false`,
    );
    const service = app.get(PostgresPrincipalService);
    let release!: () => void;
    let entered!: () => void;
    const paused = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const original = service.authenticate.bind(
      service,
    ) as typeof service.authenticate;
    const spy = jest
      .spyOn(service, 'authenticate')
      .mockImplementation(async (...args) => {
        const principal = await original(...args);

        entered();
        await gate;

        return principal;
      });

    try {
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['readers'] WHERE login_name = 'alice'",
      );
      await sdk.appendToStream(
        'snapshot-race',
        jsonEvent({ type: 'old', data: {} }),
      );
      await sdk.setStreamMetadata('snapshot-race', {
        acl: { readRoles: ['readers'] },
      });
      const metadata = new Metadata();

      metadata.set('authorization', basic('alice:correct-password'));
      const result = new Promise<{ code: number; count: number }>((resolve) => {
        let count = 0;
        const call = client.read(
          {
            options: {
              stream: {
                streamIdentifier: { streamName: Buffer.from('snapshot-race') },
                start: {},
              },
              count: 10,
              uuidOption: { string: {} },
            },
          },
          metadata,
          { deadline: Date.now() + 10000 },
        );

        call.on('data', () => count++);
        call.on('error', (error: ServiceError) =>
          resolve({ code: error.code, count }),
        );
        call.on('end', () => resolve({ code: status.OK, count }));
      });

      await paused;
      await sdk.setStreamMetadata('snapshot-race', {
        acl: { readRoles: ['other'] },
      });
      await sdk.appendToStream(
        'snapshot-race',
        jsonEvent({ type: 'new', data: {} }),
      );
      release();
      expect(await result).toEqual({ code: status.OK, count: 1 });
      const idleTransactions = await pool.query<{ count: string }>(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'",
      );

      expect(Number(idleTransactions.rows[0].count)).toBe(0);
    } finally {
      release();
      spy.mockRestore();
      await sdk.dispose();
      client.close();
      await app.close();
    }
  }, 120000);

  it.each(['cancel', 'deadline'] as const)(
    'cleans up a %s read only after active authentication settles',
    async (kind) => {
      await start();
      const service = app.get(PostgresPrincipalService);
      const backend = app.get<PostgresEventStoreService>(EVENT_STORE_BACKEND);
      const readSpy = jest.spyOn(backend, 'readWithClient');
      let release!: () => void;
      let entered!: () => void;
      const paused = new Promise<void>((resolve) => {
        entered = resolve;
      });
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const original = service.authenticate.bind(
        service,
      ) as typeof service.authenticate;
      const spy = jest
        .spyOn(service, 'authenticate')
        .mockImplementation(async (...args) => {
          const principal = await original(...args);

          entered();
          await gate;

          return principal;
        });
      const metadata = new Metadata();

      metadata.set('authorization', basic('alice:correct-password'));
      let call: ClientReadableStream<unknown> | undefined;

      try {
        const outcome = new Promise<number>((resolve) => {
          call = client.read(
            {
              options: {
                stream: {
                  streamIdentifier: { streamName: Buffer.from('cancel-test') },
                  start: {},
                },
                count: 1,
                uuidOption: { string: {} },
              },
            },
            metadata,
            { deadline: Date.now() + (kind === 'deadline' ? 1000 : 10000) },
          );
          call.on('data', () => undefined);
          call.on('error', (error: ServiceError) => resolve(error.code));
          call.on('end', () => resolve(status.OK));
        });

        await paused;

        if (kind === 'cancel') {
          call!.cancel();
        }

        expect(await outcome).toBe(
          kind === 'cancel' ? status.CANCELLED : status.DEADLINE_EXCEEDED,
        );
        const active = await pool.query<{ count: string }>(
          "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'",
        );

        expect(Number(active.rows[0].count)).toBeGreaterThan(0);
        release();
        await new Promise((resolve) => setTimeout(resolve, 300));
        const remaining = await pool.query<{ count: string }>(
          "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'",
        );

        expect(Number(remaining.rows[0].count)).toBe(0);
        expect(readSpy).not.toHaveBeenCalled();
        expect(await read(basic('alice:correct-password'))).not.toBe(
          status.UNAVAILABLE,
        );
      } finally {
        release();
        spy.mockRestore();
        readSpy.mockRestore();
        call?.cancel();
        client.close();
        await app.close();
      }
    },
    120000,
  );

  it('rejects oversized ACL metadata before returning events', async () => {
    await start();
    const sdk = KurrentDBClient.connectionString(
      `kurrentdb://localhost:${port}?tls=false`,
    );

    try {
      await sdk.appendToStream(
        'oversized-acl',
        jsonEvent({ type: 'event', data: {} }),
      );
      await sdk.appendToStream(
        '$$oversized-acl',
        jsonEvent({
          type: '$metadata',
          data: { padding: 'x'.repeat(1024 * 1024) },
        }),
      );
      const metadata = new Metadata();

      metadata.set('authorization', basic('alice:correct-password'));
      const result = await new Promise<{ code: number; count: number }>(
        (resolve) => {
          let count = 0;
          const call = client.read(
            {
              options: {
                stream: {
                  streamIdentifier: {
                    streamName: Buffer.from('oversized-acl'),
                  },
                  start: {},
                },
                count: 1,
                uuidOption: { string: {} },
              },
            },
            metadata,
            { deadline: Date.now() + 5000 },
          );

          call.on('data', () => count++);
          call.on('error', (error: ServiceError) =>
            resolve({ code: error.code, count }),
          );
          call.on('end', () => resolve({ code: status.OK, count }));
        },
      );

      expect(result).toEqual({ code: status.UNAVAILABLE, count: 0 });
    } finally {
      await sdk.dispose();
      client.close();
      await app.close();
    }
  }, 120000);

  it('rejects subscriptions, link resolution, and excessive counts without leaving transactions', async () => {
    await start();
    const metadata = new Metadata();

    metadata.set('authorization', basic('alice:correct-password'));

    try {
      for (const extra of [
        { subscription: {} },
        { count: 1, resolveLinks: true },
        { count: 1001 },
      ]) {
        const code = await new Promise<number>((resolve) => {
          const call = client.read(
            {
              options: {
                stream: {
                  streamIdentifier: {
                    streamName: Buffer.from('snapshot-race'),
                  },
                  start: {},
                },
                ...extra,
                uuidOption: { string: {} },
              },
            },
            metadata,
            { deadline: Date.now() + 5000 },
          );

          call.on('data', () => undefined);
          call.on('error', (error: ServiceError) => resolve(error.code));
          call.on('end', () => resolve(status.OK));
        });

        expect(code).toBe(status.PERMISSION_DENIED);
      }

      const result = await pool.query<{ count: string }>(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'",
      );

      expect(Number(result.rows[0].count)).toBe(0);
    } finally {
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
