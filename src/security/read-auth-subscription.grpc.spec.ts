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
import { jsonEvent, KurrentDBClient, START } from '@kurrent/kurrentdb-client';
import { ExecutionContext, INestMicroservice } from '@nestjs/common';
import { Transport } from '@nestjs/microservices';
import { Test } from '@nestjs/testing';
import {
  PostgreSqlContainer,
  StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import { execFileSync } from 'node:child_process';
import { randomUUID, scryptSync } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { connect } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer } from 'node:tls';
import { Pool } from 'pg';
import { getFreePort } from '../../test/util/get-free-port';
import { AppModule } from '../app.module';
import { ReadReq } from '../interfaces/streams';
import { PostgresPrincipalService } from './principal.service';
import { ReadAuthGuard } from './read-auth.guard';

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

  afterAll(async () => {
    client?.close();
    await app?.close();
    await pool?.end();
    await container?.stop();
    process.env = previous;
  }, 120000);
});
