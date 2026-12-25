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
import { PostgresPrincipalService } from './principal.service';
import { principalScryptPool } from './scrypt-pool';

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

  it.each([
    [
      'disabled',
      "UPDATE adapter_auth_users SET disabled = TRUE WHERE login_name = 'alice'",
    ],
    [
      'groups',
      "UPDATE adapter_auth_users SET groups = ARRAY['$admins'] WHERE login_name = 'alice'",
    ],
    [
      'password',
      "UPDATE adapter_auth_users SET password_hash = decode(repeat('00', 64), 'hex') WHERE login_name = 'alice'",
    ],
    ['deleted', "DELETE FROM adapter_auth_users WHERE login_name = 'alice'"],
  ])(
    'rejects credentials if %s changes during verification',
    async (_change, sql) => {
      const service = new PostgresPrincipalService();
      const authPool = new Pool({ connectionString: process.env.POSTGRES_URL });

      const query = (text: string, values: unknown[]) =>
        authPool.query(text, values);
      let changed = false;

      const intercept = async (text: string, values: unknown[]) => {
        const result = await query(text, values);

        if (!changed) {
          changed = true;
          await pool.query(sql);
        }

        return result;
      };

      Object.defineProperty(service, 'pool', {
        value: { query: intercept, end: () => authPool.end() },
        configurable: true,
      });
      const metadata = new Metadata();

      metadata.set('authorization', basic('alice:correct-password'));

      try {
        await expect(service.authenticate(metadata)).rejects.toBeDefined();
      } finally {
        const salt = Buffer.from('0123456789abcdef');

        await pool.query(
          `INSERT INTO adapter_auth_users(login_name, password_salt, password_hash, disabled, groups)
         VALUES ('alice', $1, $2, FALSE, '{}') ON CONFLICT (login_name) DO UPDATE
         SET password_salt = EXCLUDED.password_salt, password_hash = EXCLUDED.password_hash,
             disabled = FALSE, groups = '{}'`,
          [salt, scryptSync('correct-password', salt, 64)],
        );
        await service.onModuleDestroy();
      }
    },
  );

  it('returns an immutable principal with current persisted groups', async () => {
    const service = new PostgresPrincipalService();
    const metadata = new Metadata();

    metadata.set('authorization', basic('alice:correct-password'));
    await pool.query(
      "UPDATE adapter_auth_users SET groups = ARRAY['readers'] WHERE login_name = 'alice'",
    );
    const principal = await service.authenticate(metadata);

    expect(principal).toEqual({ login: 'alice', groups: ['readers'] });
    expect(Object.isFrozen(principal)).toBe(true);
    expect(Object.isFrozen(principal.groups)).toBe(true);
    await pool.query(
      "UPDATE adapter_auth_users SET groups = ARRAY['operators'] WHERE login_name = 'alice'",
    );
    expect((await service.authenticate(metadata)).groups).toEqual([
      'operators',
    ]);
    expect(principal.groups).toEqual(['readers']);
    await service.onModuleDestroy();
  });

  it('rejects real authenticated reads when scrypt admission is full and recovers', async () => {
    await start();
    await pool.query(
      "UPDATE adapter_auth_users SET groups = ARRAY['$admins'] WHERE login_name = 'alice'",
    );
    let release!: () => void;
    const gate = new Promise<Buffer>((resolve) => {
      release = () => resolve(Buffer.alloc(64));
    });
    const occupied = Array.from({ length: 18 }, () =>
      principalScryptPool.run(() => gate),
    );

    try {
      const results = await Promise.all(
        Array.from({ length: 24 }, () => read(basic('alice:correct-password'))),
      );

      expect(results).toEqual(Array(24).fill(status.UNAVAILABLE));
      release();
      await Promise.all(occupied);
      expect(await read(basic('alice:correct-password'))).toBe(status.OK);
    } finally {
      release();
      await Promise.allSettled(occupied);
      await pool.query(
        "UPDATE adapter_auth_users SET groups = '{}' WHERE login_name = 'alice'",
      );
      client.close();
      await app.close();
    }
  }, 120000);

  it.each(['cancel', 'deadline'] as const)(
    'removes a %s real read from the scrypt queue before it can start',
    async (kind) => {
      await start();
      let release!: () => void;
      const gate = new Promise<Buffer>((resolve) => {
        release = () => resolve(Buffer.alloc(64));
      });
      const occupied = [
        principalScryptPool.run(() => gate),
        principalScryptPool.run(() => gate),
      ];
      const state = principalScryptPool as unknown as { queue: unknown[] };
      const metadata = new Metadata();

      metadata.set('authorization', basic('alice:correct-password'));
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
        { deadline: Date.now() + (kind === 'deadline' ? 1000 : 10000) },
      );
      const result = new Promise<number>((resolve) => {
        call.on('data', () => undefined);
        call.on('error', (error: ServiceError) => resolve(error.code));
        call.on('end', () => resolve(status.OK));
      });

      async function waitFor(condition: () => boolean) {
        const limit = Date.now() + 5000;

        while (!condition()) {
          if (Date.now() > limit) {
            throw new Error('Timed out waiting for scrypt admission');
          }

          await new Promise((resolve) => setTimeout(resolve, 10));
        }
      }

      try {
        await waitFor(() => state.queue.length === 1);

        if (kind === 'cancel') {
          call.cancel();
        }

        expect(await result).toBe(
          kind === 'cancel' ? status.CANCELLED : status.DEADLINE_EXCEEDED,
        );
        await waitFor(() => state.queue.length === 0);
        const refill = Array.from({ length: 16 }, () =>
          principalScryptPool.run(() => gate),
        );

        await expect(principalScryptPool.run(() => gate)).rejects.toThrow();
        release();
        await Promise.all([...occupied, ...refill]);
      } finally {
        call.cancel();
        release();
        await Promise.allSettled(occupied);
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
