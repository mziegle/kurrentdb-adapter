import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  credentials,
  loadPackageDefinition,
  Metadata,
  status,
  Client,
  ClientReadableStream,
  ServiceError,
  ClientWritableStream,
  ClientDuplexStream,
} from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import {
  PostgreSqlContainer,
  StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import { Pool } from 'pg';
import { randomUUID, scryptSync } from 'node:crypto';
import { join } from 'node:path';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { execFileSync } from 'node:child_process';
import { createServer } from 'node:tls';
import { connect } from 'node:net';
import { KurrentDBClient, jsonEvent, START } from '@kurrent/kurrentdb-client';
import { AppModule } from '../app.module';
import { PostgresPrincipalService } from './principal.service';
import { principalScryptPool } from './scrypt-pool';
import { ReadAuthGuard } from './read-auth.guard';
import { ExecutionContext } from '@nestjs/common';
import { ReadReq } from '../interfaces/streams';
import { PostgresEventStoreService } from '../postgres/postgres-event-store.service';
import { EVENT_STORE_BACKEND } from '../event-store/event-store-backend';
import { getFreePort } from '../../test/util/get-free-port';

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

  it('streams authenticated history and live events and ends on revoked access', async () => {
    await start();
    const sdk = KurrentDBClient.connectionString(
      `kurrentdb://localhost:${port}?tls=false`,
    );
    const stream = `secured-sub-${randomUUID()}`;
    const metadata = new Metadata();
    const authSpy = jest.spyOn(
      app.get(PostgresPrincipalService),
      'authenticate',
    );

    metadata.set('authorization', basic('alice:correct-password'));
    let call: ClientReadableStream<unknown> | undefined;

    try {
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['readers'] WHERE login_name = 'alice'",
      );
      await sdk.appendToStream(
        stream,
        jsonEvent({ type: 'history', data: {} }),
      );
      await sdk.setStreamMetadata(stream, { acl: { readRoles: ['readers'] } });
      const messages: Array<{
        event?: { event?: { streamRevision?: string | number } };
        caughtUp?: object;
      }> = [];
      let failure: ServiceError | undefined;

      call = client.read(
        {
          options: {
            stream: {
              streamIdentifier: { streamName: Buffer.from(stream) },
              start: {},
            },
            subscription: {},
            uuidOption: { string: {} },
          },
        },
        metadata,
        { deadline: Date.now() + 15000 },
      );
      call.on('data', (message: (typeof messages)[number]) =>
        messages.push(message),
      );
      call.on('error', (error: ServiceError) => {
        failure = error;
      });

      const wait = async (condition: () => boolean) => {
        const deadline = Date.now() + 7000;

        while (!condition()) {
          if (failure) {
            throw failure;
          }

          if (Date.now() > deadline) {
            throw new Error('subscription wait timed out');
          }

          await new Promise((resolve) => setTimeout(resolve, 20));
        }
      };

      await wait(() => messages.some((message) => message.event !== undefined));
      await wait(() =>
        messages.some((message) => message.caughtUp !== undefined),
      );
      await sdk.appendToStream(stream, jsonEvent({ type: 'live', data: {} }));
      await wait(
        () => messages.filter((message) => message.event).length === 2,
      );
      await sdk.setStreamMetadata(stream, { acl: { readRoles: ['other'] } });
      await sdk.appendToStream(
        stream,
        jsonEvent({ type: 'after-revoke', data: {} }),
      );
      await wait(() => failure !== undefined);
      expect(failure?.code).toBe(status.PERMISSION_DENIED);
      expect(
        messages
          .filter((message) => message.event)
          .map((message) => Number(message.event?.event?.streamRevision)),
      ).toEqual([0, 1]);
      const authCount = authSpy.mock.calls.length;

      await new Promise((resolve) => setTimeout(resolve, 600));
      expect(authSpy.mock.calls.length).toBe(authCount);
      const idle = await pool.query<{ count: string }>(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'",
      );

      expect(Number(idle.rows[0].count)).toBe(0);
      const denied = await new Promise<{ code: number; count: number }>(
        (resolve) => {
          let count = 0;
          const deniedCall = client.read(
            {
              options: {
                stream: {
                  streamIdentifier: { streamName: Buffer.from(stream) },
                  start: {},
                },
                subscription: {},
                uuidOption: { string: {} },
              },
            },
            metadata,
            { deadline: Date.now() + 5000 },
          );

          deniedCall.on('data', () => count++);
          deniedCall.on('error', (error: ServiceError) =>
            resolve({ code: error.code, count }),
          );
          deniedCall.on('end', () => resolve({ code: status.OK, count }));
        },
      );

      expect(denied).toEqual({ code: status.PERMISSION_DENIED, count: 0 });
    } finally {
      authSpy.mockRestore();
      call?.cancel();
      await sdk.dispose();
      client.close();
      await app.close();
    }
  }, 120000);

  it('delivers history and live through an authenticated official SDK subscription', async () => {
    await start();
    const sdk = KurrentDBClient.connectionString(
      `kurrentdb://localhost:${port}?tls=false`,
    );
    const directory = mkdtempSync(join(tmpdir(), 'subscription-tls-'));
    const cert = join(directory, 'cert.pem');
    const key = join(directory, 'key.pem');

    execFileSync(
      'openssl',
      [
        'req',
        '-x509',
        '-newkey',
        'ec',
        '-pkeyopt',
        'ec_paramgen_curve:prime256v1',
        '-nodes',
        '-keyout',
        key,
        '-out',
        cert,
        '-days',
        '1',
        '-subj',
        '/CN=localhost',
        '-addext',
        'subjectAltName=DNS:localhost',
      ],
      { stdio: 'ignore' },
    );
    const sockets = new Set<import('node:net').Socket>();
    const proxy = createServer(
      {
        key: readFileSync(key),
        cert: readFileSync(cert),
        ALPNProtocols: ['h2'],
      },
      (incoming) => {
        const outgoing = connect(port, '127.0.0.1');

        sockets.add(incoming);
        sockets.add(outgoing);
        incoming.on('close', () => sockets.delete(incoming));
        outgoing.on('close', () => sockets.delete(outgoing));
        incoming.pipe(outgoing).pipe(incoming);
        incoming.on('error', () => outgoing.destroy());
        outgoing.on('error', () => incoming.destroy());
      },
    );
    const proxyPort = await getFreePort();

    await new Promise<void>((resolve) =>
      proxy.listen(proxyPort, '127.0.0.1', resolve),
    );
    const secureSdk = KurrentDBClient.connectionString(
      `kurrentdb://localhost:${proxyPort}?tls=true&tlsCAFile=${cert}`,
    );
    const stream = `secured-sdk-${randomUUID()}`;
    const authSpy = jest.spyOn(
      app.get(PostgresPrincipalService),
      'authenticate',
    );

    try {
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['readers'] WHERE login_name = 'alice'",
      );
      await sdk.appendToStream(
        stream,
        Array.from({ length: 101 }, (_, index) =>
          jsonEvent({ type: 'history', data: { index } }),
        ),
      );
      await sdk.setStreamMetadata(stream, { acl: { readRoles: ['readers'] } });
      const subscription = secureSdk.subscribeToStream(stream, {
        fromRevision: START,
        credentials: { username: 'alice', password: 'correct-password' },
      });
      const iterator = subscription[Symbol.asyncIterator]() as AsyncIterator<
        { event?: { type: string; revision: bigint } },
        undefined
      >;

      const bounded = async <T>(promise: Promise<T>) => {
        let timer: NodeJS.Timeout;

        return Promise.race([
          promise,
          new Promise<never>((_, reject) => {
            timer = setTimeout(
              () => reject(new Error('SDK subscription timed out')),
              5000,
            );
          }),
        ]).finally(() => clearTimeout(timer));
      };

      try {
        for (let index = 0; index < 101; index++) {
          const history = await bounded(iterator.next());

          expect(history.value?.event?.type).toBe('history');
          expect(history.value?.event?.revision).toBe(BigInt(index));
        }

        await sdk.appendToStream(stream, jsonEvent({ type: 'live', data: {} }));
        const live = await bounded(iterator.next());

        expect(live.value?.event?.type).toBe('live');
      } finally {
        await subscription.unsubscribe();
      }

      await new Promise((resolve) => setTimeout(resolve, 450));
      const stoppedAt = authSpy.mock.calls.length;

      await new Promise((resolve) => setTimeout(resolve, 600));
      expect(authSpy.mock.calls.length).toBe(stoppedAt);
    } finally {
      authSpy.mockRestore();
      await secureSdk.dispose();

      for (const socket of sockets) {
        socket.destroy();
      }

      await new Promise<void>((resolve) => proxy.close(() => resolve()));
      rmSync(directory, { recursive: true, force: true });
      await sdk.dispose();
      client.close();
      await app.close();
    }
  }, 120000);

  it('fails closed without emitting a gapped subscription page', async () => {
    await start();
    const sdk = KurrentDBClient.connectionString(
      `kurrentdb://localhost:${port}?tls=false`,
    );
    const stream = `secured-gap-${randomUUID()}`;
    const metadata = new Metadata();

    metadata.set('authorization', basic('alice:correct-password'));

    try {
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['readers'] WHERE login_name = 'alice'",
      );
      await sdk.appendToStream(stream, [
        jsonEvent({ type: 'first', data: {} }),
        jsonEvent({ type: 'second', data: {} }),
      ]);
      await sdk.setStreamMetadata(stream, { acl: { readRoles: ['readers'] } });
      await pool.query(
        'DELETE FROM stream_events WHERE stream_name = $1 AND stream_revision = 0',
        [stream],
      );
      const result = await new Promise<{ code: number; events: number }>(
        (resolve) => {
          let events = 0;
          const call = client.read(
            {
              options: {
                stream: {
                  streamIdentifier: { streamName: Buffer.from(stream) },
                  start: {},
                },
                subscription: {},
                uuidOption: { string: {} },
              },
            },
            metadata,
            { deadline: Date.now() + 1500 },
          );

          call.on('data', (value: { event?: object }) => {
            if (value.event) {
              events++;
            }
          });
          call.on('error', (error: ServiceError) =>
            resolve({ code: error.code, events }),
          );
          call.on('end', () => resolve({ code: status.OK, events }));
        },
      );

      expect(result).toEqual({ code: status.FAILED_PRECONDITION, events: 0 });
    } finally {
      await sdk.dispose();
      client.close();
      await app.close();
    }
  }, 120000);

  it('fails closed after a stream is deleted and recreated', async () => {
    await start();
    const sdk = KurrentDBClient.connectionString(
      `kurrentdb://localhost:${port}?tls=false`,
    );
    const stream = `secured-delete-${randomUUID()}`;
    const metadata = new Metadata();

    metadata.set('authorization', basic('alice:correct-password'));
    let call: ClientReadableStream<unknown> | undefined;

    try {
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['readers'] WHERE login_name = 'alice'",
      );
      await sdk.appendToStream(stream, jsonEvent({ type: 'old', data: {} }));
      await sdk.setStreamMetadata(stream, { acl: { readRoles: ['readers'] } });
      let events = 0;
      let caughtUp = false;
      let failure: ServiceError | undefined;

      call = client.read(
        {
          options: {
            stream: {
              streamIdentifier: { streamName: Buffer.from(stream) },
              start: {},
            },
            subscription: {},
            uuidOption: { string: {} },
          },
        },
        metadata,
        { deadline: Date.now() + 10000 },
      );
      call.on('data', (message: { event?: object; caughtUp?: object }) => {
        if (message.event) {
          events++;
        }

        if (message.caughtUp) {
          caughtUp = true;
        }
      });
      call.on('error', (error: ServiceError) => {
        failure = error;
      });

      const wait = async (condition: () => boolean) => {
        const deadline = Date.now() + 5000;

        while (!condition()) {
          if (failure) {
            throw failure;
          }

          if (Date.now() > deadline) {
            throw new Error('subscription wait timed out');
          }

          await new Promise((resolve) => setTimeout(resolve, 20));
        }
      };

      await wait(() => caughtUp);
      await sdk.deleteStream(stream);
      await sdk.appendToStream(
        stream,
        jsonEvent({ type: 'recreated', data: {} }),
      );
      await wait(() => failure !== undefined);
      expect(failure?.code).toBe(status.FAILED_PRECONDITION);
      expect(events).toBe(1);
    } finally {
      call?.cancel();
      await sdk.dispose();
      client.close();
      await app.close();
    }
  }, 120000);

  it('reauthorizes each isolated subscription page before reading new events', async () => {
    await start();
    const sdk = KurrentDBClient.connectionString(
      `kurrentdb://localhost:${port}?tls=false`,
    );
    const guard = app.get(ReadAuthGuard);
    const stream = `page-${randomUUID()}`;
    const metadata = new Metadata();

    metadata.set('authorization', basic('alice:correct-password'));
    const request = {
      options: {
        stream: {
          streamIdentifier: { streamName: Buffer.from(stream) },
          start: {},
        },
        subscription: {},
      },
    } as unknown as ReadReq;
    const context = {
      switchToRpc: () => ({
        getData: () => request,
        getContext: () => metadata,
      }),
      getArgByIndex: () => undefined,
    } as unknown as ExecutionContext;

    try {
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['readers'] WHERE login_name = 'alice'",
      );
      await sdk.appendToStream(stream, jsonEvent({ type: 'old', data: {} }));
      await sdk.setStreamMetadata(stream, { acl: { readRoles: ['readers'] } });
      const first = await guard.readSubscriptionPage(context, -1);

      expect(first.filter((value) => value.event)).toHaveLength(1);
      await sdk.appendToStream(stream, jsonEvent({ type: 'new', data: {} }));
      const second = await guard.readSubscriptionPage(context, 0);

      expect(second.filter((value) => value.event)).toHaveLength(1);
      expect(
        second.find((value) => value.event)?.event?.event?.streamRevision,
      ).toBe(1);
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY['other'] WHERE login_name = 'alice'",
      );
      await expect(
        guard.readSubscriptionPage(context, 0),
      ).rejects.toMatchObject({
        error: { code: status.PERMISSION_DENIED },
      });
    } finally {
      await sdk.dispose();
      client.close();
      await app.close();
    }
  }, 120000);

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
