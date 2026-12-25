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

  it('enforces persisted stream ACL before returning any event', async () => {
    await start();
    const sdk = KurrentDBClient.connectionString(
      `kurrentdb://localhost:${port}?tls=false`,
    );

    try {
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['readers'] WHERE login_name = 'alice'",
      );
      await sdk.appendToStream(
        'guarded',
        jsonEvent({ type: 'secret', data: { secret: true } }),
      );
      await sdk.setStreamMetadata('guarded', {
        acl: { readRoles: ['readers'], metaReadRoles: ['alice'] },
      });
      const metadata = new Metadata();

      metadata.set('authorization', basic('alice:correct-password'));
      const readStream = async (name: string, authorization = metadata) =>
        new Promise<{ code: number; count: number }>((resolve) => {
          let count = 0;
          const call = client.read(
            {
              options: {
                stream: {
                  streamIdentifier: { streamName: Buffer.from(name) },
                  start: {},
                },
                count: 10,
                uuidOption: { string: {} },
              },
            },
            authorization,
            { deadline: Date.now() + 5000 },
          );

          call.on('data', () => count++);
          call.on('error', (error: ServiceError) =>
            resolve({ code: error.code, count }),
          );
          call.on('end', () => resolve({ code: status.OK, count }));
        });

      expect(await readStream('guarded')).toEqual({
        code: status.OK,
        count: 1,
      });
      expect(await readStream('$$guarded')).toEqual({
        code: status.OK,
        count: 1,
      });
      expect(await read(basic('alice:correct-password'))).toBe(
        status.PERMISSION_DENIED,
      );
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['$admins'] WHERE login_name = 'alice'",
      );
      expect(await read(basic('alice:correct-password'))).toBe(status.OK);
      await sdk.setStreamMetadata('guarded', {
        acl: { readRoles: ['other'], metaReadRoles: ['other'] },
      });
      expect(await readStream('guarded')).toEqual({
        code: status.OK,
        count: 1,
      });
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['readers'] WHERE login_name = 'alice'",
      );
      expect(await readStream('guarded')).toEqual({
        code: status.PERMISSION_DENIED,
        count: 0,
      });
      expect(await readStream('$$guarded')).toEqual({
        code: status.PERMISSION_DENIED,
        count: 0,
      });
      await sdk.appendToStream(
        'unguarded',
        jsonEvent({ type: 'secret', data: {} }),
      );
      expect(await readStream('unguarded')).toEqual({
        code: status.OK,
        count: 1,
      });
      await sdk.appendToStream(
        '$settings',
        jsonEvent({
          type: '$settings',
          data: { $userStreamAcl: { $r: ['other'] } },
        }),
      );
      expect(await readStream('unguarded')).toEqual({
        code: status.PERMISSION_DENIED,
        count: 0,
      });
      await sdk.appendToStream(
        '$settings',
        jsonEvent({
          type: '$settings',
          data: { $systemStreamAcl: null },
        }),
      );
      expect(await readStream('unguarded')).toEqual({
        code: status.PERMISSION_DENIED,
        count: 0,
      });
      await sdk.appendToStream(
        '$settings',
        jsonEvent({ type: '$settings', data: 'invalid' }),
      );
      expect(await readStream('unguarded')).toEqual({
        code: status.UNAVAILABLE,
        count: 0,
      });
      await pool.query(
        'ALTER TABLE stream_events RENAME TO stream_events_unavailable',
      );

      try {
        expect(await readStream('unguarded')).toEqual({
          code: status.UNAVAILABLE,
          count: 0,
        });
      } finally {
        await pool.query(
          'ALTER TABLE stream_events_unavailable RENAME TO stream_events',
        );
      }

      await sdk.appendToStream(
        '$settings',
        jsonEvent({ type: '$settings', data: {} }),
      );
    } finally {
      await sdk.dispose();
      client.close();
      await app.close();
    }
  }, 120000);

  it('authenticates persistent users and rejects wrong or missing credentials after restart', async () => {
    await start();
    await pool.query(
      "UPDATE adapter_auth_users SET groups = ARRAY['$admins'] WHERE login_name = 'alice'",
    );
    expect(await read(basic('alice:correct-password'))).toBe(status.OK);
    expect(await read(basic('alice:wrong-password'))).toBe(
      status.UNAUTHENTICATED,
    );
    expect(await read()).toBe(status.PERMISSION_DENIED);
    expect(await read('Basic !!!')).toBe(status.UNAUTHENTICATED);
    expect(await read(basic('nobody:correct-password'))).toBe(
      status.UNAUTHENTICATED,
    );
    await pool.query('ALTER TABLE adapter_auth_users DROP COLUMN groups');
    expect(await read(basic('alice:correct-password'))).toBe(
      status.PERMISSION_DENIED,
    );
    client.close();
    await app.close();
    await start();
    expect(await read(basic('alice:correct-password'))).toBe(
      status.PERMISSION_DENIED,
    );
    await pool.query(
      'UPDATE adapter_auth_users SET disabled = TRUE WHERE login_name = $1',
      ['alice'],
    );
    expect(await read(basic('alice:correct-password'))).toBe(
      status.UNAUTHENTICATED,
    );
    await pool.query('DROP TABLE adapter_auth_users');
    expect(await read(basic('alice:correct-password'))).toBe(
      status.UNAVAILABLE,
    );
  }, 120000);

  afterAll(async () => {
    client?.close();
    await app?.close();
    await pool?.end();
    await container?.stop();
    process.env = previous;
  }, 120000);
});
