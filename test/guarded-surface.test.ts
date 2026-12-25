// Loopback-only test fixture; this is not the public bootstrap or a secure mode.
import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { NestFactory } from '@nestjs/core';
import { Transport } from '@nestjs/microservices';
import * as grpc from '@grpc/grpc-js';
import * as loader from '@grpc/proto-loader';
import {
  PostgreSqlContainer,
  type StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import * as path from 'node:path';
import * as net from 'node:net';
import { AppModule } from '../src/app.module';
import { internalGrpcChannelOptions } from '../src/security-bootstrap';

async function freePort(): Promise<number> {
  const server = net.createServer();

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();

  assert.ok(address && typeof address !== 'string');
  await new Promise<void>((resolve, reject) =>
    server.close((error) => (error ? reject(error) : resolve())),
  );

  return address.port;
}

const dir = path.join(__dirname, '../proto/Grpc');
const names = [
  'gossip',
  'monitoring',
  'operations',
  'persistent',
  'streams',
  'serverfeatures',
  'users',
];
const packages = [
  'gossip',
  'monitoring',
  'operations',
  'persistent_subscriptions',
  'streams',
  'server_features',
  'users',
].map((x) => `event_store.client.${x}`);
const expected = {
  'event_store.client.gossip.Gossip': ['Read'],
  'event_store.client.monitoring.Monitoring': ['Stats'],
  'event_store.client.operations.Operations': [
    'StartScavenge',
    'StopScavenge',
    'Shutdown',
    'MergeIndexes',
    'ResignNode',
    'SetNodePriority',
    'RestartPersistentSubscriptions',
  ],
  'event_store.client.persistent_subscriptions.PersistentSubscriptions': [
    'Create',
    'Update',
    'Delete',
    'Read',
    'GetInfo',
    'ReplayParked',
    'List',
    'RestartSubsystem',
  ],
  'event_store.client.server_features.ServerFeatures': ['GetSupportedMethods'],
  'event_store.client.streams.Streams': [
    'Read',
    'Append',
    'Delete',
    'Tombstone',
    'BatchAppend',
  ],
  'event_store.client.users.Users': [
    'Create',
    'Update',
    'Delete',
    'Disable',
    'Enable',
    'Details',
    'ChangePassword',
    'ResetPassword',
  ],
};

type Method = Pick<
  grpc.MethodDefinition<object, unknown>,
  | 'path'
  | 'requestSerialize'
  | 'responseDeserialize'
  | 'requestStream'
  | 'responseStream'
>;
type Result = { code: number; value?: unknown };

function invoke(client: grpc.Client, method: Method): Promise<Result> {
  return new Promise((resolve) => {
    const options = { deadline: Date.now() + 5000 };

    if (!method.requestStream && !method.responseStream) {
      client.makeUnaryRequest(
        method.path,
        method.requestSerialize,
        method.responseDeserialize,
        {},
        options,
        (e, value) => resolve({ code: e?.code ?? 0, value }),
      );

      return;
    }

    let stream:
      | grpc.ClientDuplexStream<object, unknown>
      | grpc.ClientReadableStream<unknown>
      | grpc.ClientWritableStream<object>;

    if (method.requestStream && method.responseStream) {
      const duplex = client.makeBidiStreamRequest(
        method.path,
        method.requestSerialize,
        method.responseDeserialize,
        options,
      );

      duplex.write({});
      duplex.end();
      stream = duplex;
    } else if (method.responseStream) {
      stream = client.makeServerStreamRequest(
        method.path,
        method.requestSerialize,
        method.responseDeserialize,
        {},
        options,
      );
    } else {
      const writable = client.makeClientStreamRequest(
        method.path,
        method.requestSerialize,
        method.responseDeserialize,
        options,
        (e, value) => resolve({ code: e?.code ?? 0, value }),
      );

      writable.write({});
      writable.end();
      stream = writable;
    }

    stream.on('data', () => {});
    stream.on('error', () => {});
    stream.on('status', (s) => resolve({ code: s.code }));
    stream.on('end', () => {});
  });
}

void test(
  'guarded real AppModule inventory, denials, discovery, and unknown paths',
  { timeout: 120000 },
  async () => {
    const old = { ...process.env };
    let db: StartedPostgreSqlContainer | undefined;
    let app:
      | Awaited<ReturnType<typeof NestFactory.createMicroservice>>
      | undefined;
    let client: grpc.Client | undefined;

    try {
      db = await new PostgreSqlContainer('postgres:16-alpine').start();
      process.env.POSTGRES_URL = db.getConnectionUri();
      process.env.EVENT_STORE_BACKEND = 'postgres';

      for (const flag of [
        'EXPERIMENTAL_READ_AUTH',
        'EXPERIMENTAL_WRITE_AUTH',
        'EXPERIMENTAL_USER_MANAGEMENT',
      ]) {
        process.env[flag] = 'true';
      }

      const files = names.map((n) => path.join(dir, `${n}.proto`));
      const definition = loader.loadSync(files, { includeDirs: [dir] });
      const actual = Object.fromEntries(
        Object.entries(definition)
          .filter(
            ([key, value]) =>
              key.startsWith('event_store.client.') &&
              (Object.values(value) as unknown[]).some(
                (v) =>
                  v &&
                  typeof v === 'object' &&
                  'path' in v &&
                  typeof v.path === 'string',
              ),
          )
          .map(([key, value]) => [
            key,
            Object.values(value as grpc.ServiceDefinition)
              .map((v) => v.path.split('/').pop())
              .sort(),
          ]),
      );

      assert.deepEqual(
        actual,
        Object.fromEntries(
          Object.entries(expected).map(([k, v]) => [k, [...v].sort()]),
        ),
      );
      const port = await freePort();

      app = await NestFactory.createMicroservice(AppModule, {
        logger: false,
        transport: Transport.GRPC,
        options: {
          url: `127.0.0.1:${port}`,
          package: packages,
          protoPath: files,
          loader: { includeDirs: [dir] },
          channelOptions: internalGrpcChannelOptions(true),
        },
      });
      await app.listen();
      client = new grpc.Client(
        `127.0.0.1:${port}`,
        grpc.credentials.createInsecure(),
      );

      for (const [service, methods] of Object.entries(expected)) {
        for (const name of methods) {
          const method = Object.values(
            definition[service] as grpc.ServiceDefinition,
          ).find((m) => m.path.endsWith('/' + name)) as Method | undefined;

          assert.ok(method);
          const result = await invoke(client, method);

          if (service.endsWith('.ServerFeatures')) {
            assert.equal(result.code, grpc.status.OK, method.path);
            assert.ok(
              result.value &&
                typeof result.value === 'object' &&
                'methods' in result.value &&
                Array.isArray(result.value.methods) &&
                result.value.methods.length > 0,
              method.path,
            );
          } else if (service.endsWith('.Users')) {
            assert.equal(
              result.code,
              name === 'Details'
                ? grpc.status.PERMISSION_DENIED
                : grpc.status.UNAUTHENTICATED,
              method.path,
            );
          } else if (service.endsWith('.Streams')) {
            // These deliberately empty requests probe dispatch, not usable ACL semantics.
            const codes: Record<string, number> = {
              Read: grpc.status.PERMISSION_DENIED,
              Append: grpc.status.UNKNOWN,
              Delete: grpc.status.UNKNOWN,
              Tombstone: grpc.status.UNKNOWN,
              BatchAppend: grpc.status.DEADLINE_EXCEEDED,
            };

            assert.equal(result.code, codes[name], method.path);
          } else {
            assert.equal(
              result.code,
              grpc.status.PERMISSION_DENIED,
              method.path,
            );
          }
        }
      }

      for (const unknown of [
        '/event_store.client.operations.Operations/DefinitelyUnknown',
        '/event_store.client.unknown.Unknown/DefinitelyUnknown',
      ]) {
        const result = await invoke(client, {
          path: unknown,
          requestSerialize: () => Buffer.alloc(0),
          responseDeserialize: (b) => b,
          requestStream: false,
          responseStream: false,
        });

        assert.equal(result.code, grpc.status.UNIMPLEMENTED, unknown);
      }
    } finally {
      client?.close();

      if (app) {
        await app.close();
      }

      if (db) {
        await db.stop();
      }

      process.env = old;
    }
  },
);
