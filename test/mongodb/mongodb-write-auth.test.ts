import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { randomUUID, scryptSync } from 'node:crypto';
import * as net from 'node:net';
import * as grpc from '@grpc/grpc-js';
import * as loader from '@grpc/proto-loader';
import { GenericContainer, Wait } from 'testcontainers';
import { NestFactory } from '@nestjs/core';
import { INestMicroservice } from '@nestjs/common';
import { Transport } from '@nestjs/microservices';
import { KurrentDBClient, jsonEvent } from '@kurrent/kurrentdb-client';
import { AppModule } from '../../src/app.module';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { MongoPrincipalService } from '../../src/mongodb/mongodb-principal.service';
import { MongoSecurityState } from '../../src/mongodb/mongodb-security-state';
import { MongoUsersService } from '../../src/mongodb/mongodb-users.service';

type Request = Record<string, unknown>;
type StreamsClient = grpc.Client & {
  append(
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: (error: grpc.ServiceError | null, response: unknown) => void,
  ): grpc.ClientWritableStream<Request>;
  delete(
    request: Request,
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: (error: grpc.ServiceError | null) => void,
  ): grpc.ClientUnaryCall;
  tombstone(
    request: Request,
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: (error: grpc.ServiceError | null) => void,
  ): grpc.ClientUnaryCall;
  batchAppend(
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
  ): grpc.ClientDuplexStream<Request, unknown>;
};
type StreamsPackage = {
  event_store: {
    client: {
      streams: {
        Streams: new (
          address: string,
          credentials: grpc.ChannelCredentials,
        ) => StreamsClient;
      };
    };
  };
};

void test('rejects unsafe experimental configuration before connecting', async () => {
  const old = { ...process.env };

  try {
    Object.assign(process.env, {
      NODE_ENV: 'test',
      MONGODB_TEST_WRITE_AUTH: 'true',
      MONGODB_TEST_WRITE_FENCE: 'false',
      EXPERIMENTAL_WRITE_AUTH: 'true',
    });
    const backend = new MongoEventStoreService();

    await assert.rejects(
      backend.onModuleInit(),
      /Unsafe MongoDB test write authorization configuration/,
    );
    await backend.onModuleDestroy();
  } finally {
    process.env = old;
  }
});

void test(
  'experimental Mongo append authorizes real gRPC writes and metadata',
  { timeout: 120000 },
  async () => {
    const container = await new GenericContainer(
      'mongo@sha256:8bb4442761a63a8dda452744082cdac9644b429807eb977b42324a63cef59ca4',
    )
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    const old = { ...process.env };
    let app: INestMicroservice | undefined;
    let sdk: KurrentDBClient | undefined;
    let client: StreamsClient | undefined;

    try {
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0, init.output);
      Object.assign(process.env, {
        EVENT_STORE_BACKEND: 'mongodb',
        MONGODB_URI: `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`,
        MONGODB_DATABASE: 'write_auth',
        NODE_ENV: 'test',
        MONGODB_TEST_WRITE_FENCE: 'true',
      });
      const port = await new Promise<number>((resolve, reject) => {
        const s = net.createServer();

        s.on('error', reject);
        s.listen(0, '127.0.0.1', () => {
          const address = s.address();

          assert.ok(address && typeof address !== 'string');
          const p = address.port;

          s.close(() => resolve(p));
        });
      });

      app = await NestFactory.createMicroservice(AppModule, {
        logger: false,
        transport: Transport.GRPC,
        options: {
          url: `127.0.0.1:${port}`,
          package: [
            'event_store.client.streams',
            'event_store.client.server_features',
          ],
          protoPath: [
            'proto/Grpc/streams.proto',
            'proto/Grpc/serverfeatures.proto',
          ],
          loader: { includeDirs: ['proto/Grpc'] },
        },
      });
      await app.listen();
      sdk = KurrentDBClient.connectionString(
        `kurrentdb://127.0.0.1:${port}?tls=false`,
      );
      const db = app
        .get<MongoEventStoreService>(EVENT_STORE_BACKEND)
        ['infrastructure'].getClient()
        .db('write_auth');
      const salt = Buffer.alloc(16, 5);

      await db
        .collection<{
          _id: string;
          password_salt: Buffer;
          password_hash: Buffer;
          disabled: boolean;
          groups: string[];
        }>('adapter_auth_users')
        .insertMany(
          ['alice', 'bob'].map((login) => ({
            _id: login,
            password_salt: salt,
            password_hash: scryptSync('secret', salt, 64),
            disabled: false,
            groups: login === 'alice' ? ['writers'] : [],
          })),
        );
      await sdk.appendToStream('victim', jsonEvent({ type: 'seed', data: {} }));
      await sdk.setStreamMetadata('victim', {
        acl: {
          writeRoles: ['writers'],
          metaWriteRoles: ['writers'],
          deleteRoles: ['writers'],
        },
      });
      const definition = grpc.loadPackageDefinition(
        loader.loadSync('proto/Grpc/streams.proto', {
          includeDirs: ['proto/Grpc'],
          keepCase: false,
          longs: String,
          enums: String,
          defaults: true,
          oneofs: true,
        }),
      ) as unknown as StreamsPackage;

      client = new definition.event_store.client.streams.Streams(
        `127.0.0.1:${port}`,
        grpc.credentials.createInsecure(),
      );
      const activeClient = client;
      const append = (
        name: string,
        login: string | undefined,
        data: unknown,
        type = 'test',
      ) =>
        new Promise<{
          code: grpc.status;
          trailer: grpc.MetadataValue | undefined;
          response: unknown;
        }>((resolve) => {
          const metadata = new grpc.Metadata();

          if (login !== undefined) {
            metadata.set(
              'authorization',
              `Basic ${Buffer.from(`${login}:secret`).toString('base64')}`,
            );
          }

          const call = activeClient.append(
            metadata,
            { deadline: Date.now() + 10000 },
            (error, response) =>
              resolve({
                code: error?.code ?? 0,
                trailer: error?.metadata?.get('exception')[0],
                response,
              }),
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
              metadata: { type, 'content-type': 'application/json' },
              data: Buffer.from(JSON.stringify(data)),
            },
          });
          call.end();
        });

      process.env.EXPERIMENTAL_WRITE_AUTH = 'true';
      process.env.MONGODB_TEST_WRITE_AUTH = 'true';

      for (const name of ['victim', '$$victim']) {
        const before = await db
          .collection('stream_events')
          .countDocuments({ streamName: name });

        for (const login of [undefined, 'bob']) {
          const denied = await append(name, login, {});

          assert.equal(denied.code, grpc.status.PERMISSION_DENIED);
          assert.equal(denied.trailer, 'access-denied');
        }

        assert.equal(
          (await append(name, 'invalid', {})).code,
          grpc.status.UNAUTHENTICATED,
        );
        assert.equal(
          await db
            .collection('stream_events')
            .countDocuments({ streamName: name }),
          before,
        );
      }

      assert.equal((await append('victim', 'alice', {})).code, grpc.status.OK);
      assert.equal(
        (await append('victim', 'bob', {})).code,
        grpc.status.PERMISSION_DENIED,
      );
      const unary = (
        method: 'delete' | 'tombstone',
        stream = 'victim',
        login = 'bob',
      ) =>
        new Promise<grpc.status>((resolve) => {
          const metadata = new grpc.Metadata();

          metadata.set(
            'authorization',
            `Basic ${Buffer.from(`${login}:secret`).toString('base64')}`,
          );
          activeClient[method](
            {
              options: {
                streamIdentifier: { streamName: Buffer.from(stream) },
                any: {},
              },
            },
            metadata,
            { deadline: Date.now() + 5000 },
            (error) => resolve(error?.code ?? 0),
          );
        });

      assert.equal(await unary('delete'), grpc.status.PERMISSION_DENIED);
      assert.equal(await unary('tombstone'), grpc.status.PERMISSION_DENIED);
      const allowedId = randomUUID();
      const allowedEvent = randomUUID();
      const allowedMetadata = new grpc.Metadata();

      allowedMetadata.set(
        'authorization',
        `Basic ${Buffer.from('alice:secret').toString('base64')}`,
      );
      const allowed = await new Promise<{
        correlationId: { string: string };
        success?: unknown;
        error?: unknown;
      }>((resolve, reject) => {
        const call = activeClient.batchAppend(allowedMetadata, {
          deadline: Date.now() + 5000,
        });

        call.on('data', resolve);
        call.on('error', reject);
        call.write({
          correlationId: { string: allowedId },
          options: {
            streamIdentifier: { streamName: Buffer.from('victim') },
            any: {},
          },
          proposedMessages: [
            {
              id: { string: allowedEvent },
              metadata: { type: 'allowed', 'content-type': 'application/json' },
              data: Buffer.from('{}'),
            },
          ],
          isFinal: true,
        });
        call.end();
      });

      assert.equal(allowed.correlationId.string, allowedId);
      assert.ok(allowed.success, JSON.stringify(allowed.error));
      assert.equal(
        await db
          .collection('stream_events')
          .countDocuments({ streamName: 'victim', eventId: allowedEvent }),
        1,
      );
      const beforeBatch = await Promise.all(
        [
          'stream_events',
          'streams',
          'counters',
          'authorization_fences',
          'authorization_global_fence',
        ].map((name) => db.collection(name).find().toArray()),
      );
      const ids = [randomUUID(), randomUUID()];

      type Denial = {
        correlationId: { string: string };
        error: {
          code: string;
          details: { typeUrl?: string; type_url?: string };
        };
      };
      const batchResponses = await new Promise<Denial[]>((resolve, reject) => {
        const responses: Denial[] = [];
        const call = activeClient.batchAppend(new grpc.Metadata(), {
          deadline: Date.now() + 5000,
        });

        call.on('data', (response: Denial) => responses.push(response));
        call.on('error', reject);
        call.on('end', () => resolve(responses));

        for (const [i, id] of ids.entries()) {
          call.write({
            correlationId: { string: id },
            options: {
              streamIdentifier: {
                streamName: Buffer.from(i ? '$$victim' : 'victim'),
              },
              any: {},
            },
            proposedMessages: [
              {
                id: { string: randomUUID() },
                metadata: { type: 'test', 'content-type': 'application/json' },
                data: Buffer.from('{}'),
              },
            ],
            isFinal: true,
          });
        }

        call.end();
      });

      assert.equal(batchResponses.length, 2);
      assert.deepEqual(
        batchResponses.map((r) => r.correlationId.string).sort(),
        ids.sort(),
      );

      for (const response of batchResponses) {
        assert.equal(response.error.code, 'PERMISSION_DENIED');
        assert.match(
          response.error.details.typeUrl ??
            response.error.details.type_url ??
            '',
          /AccessDenied$/,
        );
      }

      assert.deepEqual(
        await Promise.all(
          [
            'stream_events',
            'streams',
            'counters',
            'authorization_fences',
            'authorization_global_fence',
          ].map((name) => db.collection(name).find().toArray()),
        ),
        beforeBatch,
      );
      assert.ok(
        await db
          .collection<{ _id: string }>('authorization_global_fence')
          .findOne({ _id: 'security' }),
      );
      assert.ok(
        await db
          .collection<{ _id: string }>('authorization_fences')
          .findOne({ _id: 'victim' }),
      );
      assert.equal(
        await db
          .collection('stream_events')
          .countDocuments({ streamName: 'victim' }),
        3,
      );
      assert.equal(
        (
          await append(
            '$$victim',
            'alice',
            { $acl: { $w: ['writers'], $mw: ['writers'] } },
            '$metadata',
          )
        ).code,
        grpc.status.OK,
      );
      assert.equal(
        (await append('$$victim', 'bob', {}, '$metadata')).code,
        grpc.status.PERMISSION_DENIED,
      );
      assert.equal(
        await db
          .collection('stream_events')
          .countDocuments({ streamName: '$$victim' }),
        2,
      );
      // Freeze after the first snapshot's identity read; a supported group update
      // commits before the append can touch its authorization fence.
      const original = Object.getOwnPropertyDescriptor(
        MongoPrincipalService.prototype,
        'authenticateWithSession',
      )?.value as MongoPrincipalService['authenticateWithSession'];
      let release!: () => void, reached!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const entered = new Promise<void>((resolve) => {
        reached = resolve;
      });
      let attempts = 0;

      MongoPrincipalService.prototype.authenticateWithSession = async function (
        ...args
      ) {
        const principal = await Reflect.apply<
          MongoPrincipalService,
          Parameters<typeof original>,
          ReturnType<typeof original>
        >(original, this, args);

        if (++attempts === 1) {
          reached();
          await gate;
        }

        return principal;
      };

      try {
        const raceId = randomUUID();
        const pending = new Promise<Denial>((resolve, reject) => {
          const call = activeClient.batchAppend(allowedMetadata, {
            deadline: Date.now() + 10000,
          });

          call.on('data', resolve);
          call.on('error', reject);
          call.write({
            correlationId: { string: raceId },
            options: {
              streamIdentifier: { streamName: Buffer.from('victim') },
              any: {},
            },
            proposedMessages: [
              {
                id: { string: randomUUID() },
                metadata: { type: 'race', 'content-type': 'application/json' },
                data: Buffer.from('{"race":true}'),
              },
            ],
            isFinal: true,
          });
          call.end();
        });

        await entered;
        await new MongoSecurityState(
          app
            .get<MongoEventStoreService>(EVENT_STORE_BACKEND)
            ['infrastructure'].getClient(),
          'write_auth',
        ).setGroups('alice', []);
        release();
        const raceResponse = await pending;

        assert.equal(raceResponse.correlationId.string, raceId);
        assert.equal(raceResponse.error.code, 'PERMISSION_DENIED');
        assert.ok(
          attempts >= 2,
          'whole authentication must run again after conflict',
        );
        assert.equal(
          await db
            .collection('stream_events')
            .countDocuments({ streamName: 'victim' }),
          3,
        );
      } finally {
        release();
        MongoPrincipalService.prototype.authenticateWithSession = original;
      }

      await new MongoSecurityState(
        app
          .get<MongoEventStoreService>(EVENT_STORE_BACKEND)
          ['infrastructure'].getClient(),
        'write_auth',
      ).setGroups('alice', ['writers']);
      const adminSalt = Buffer.alloc(16, 8);

      await db
        .collection<{
          _id: string;
          password_salt: Buffer;
          password_hash: Buffer;
          disabled: boolean;
          groups: string[];
        }>('adapter_auth_users')
        .insertOne({
          _id: 'admin',
          password_salt: adminSalt,
          password_hash: scryptSync('secret', adminSalt, 64),
          disabled: false,
          groups: ['$admins'],
        });

      // The writer's snapshot predates Disable, but its append must retry and fail.
      process.env.MONGODB_TEST_USER_MANAGEMENT = 'true';
      const usersService = new MongoUsersService(
        process.env.MONGODB_URI!,
        'write_auth',
      );
      const adminMetadata = new grpc.Metadata();

      adminMetadata.set(
        'authorization',
        `Basic ${Buffer.from('admin:secret').toString('base64')}`,
      );
      await usersService.create(adminMetadata, {
        loginName: 'race-writer',
        fullName: 'Race Writer',
        password: 'secret',
        groups: ['writers'],
      });
      let raceRelease!: () => void, raceReached!: () => void;
      const raceGate = new Promise<void>((resolve) => {
        raceRelease = resolve;
      });
      const raceEntered = new Promise<void>((resolve) => {
        raceReached = resolve;
      });
      let reads = 0;

      MongoPrincipalService.prototype.authenticateWithSession = async function (
        ...args
      ) {
        const principal = await Reflect.apply(original, this, args);

        if (principal.login === 'race-writer' && ++reads === 1) {
          raceReached();
          await raceGate;
        }

        return principal;
      };

      try {
        const before = await db
          .collection('stream_events')
          .countDocuments({ streamName: 'victim' });
        const pending = append('victim', 'race-writer', { disabledRace: true });

        await raceEntered;
        await usersService.disable(adminMetadata, 'race-writer');
        raceRelease();
        assert.equal((await pending).code, grpc.status.UNAUTHENTICATED);
        assert.equal(
          await db
            .collection('stream_events')
            .countDocuments({ streamName: 'victim' }),
          before,
        );
      } finally {
        raceRelease();
        MongoPrincipalService.prototype.authenticateWithSession = original;
        await usersService.close();
      }

      for (const method of ['delete', 'tombstone'] as const) {
        for (const revocation of ['membership', 'acl'] as const) {
          const stream = `disposable-race-${randomUUID()}`;

          assert.equal(
            (await append(stream, 'admin', { seed: stream })).code,
            grpc.status.OK,
          );
          assert.equal(
            (
              await append(
                `$$${stream}`,
                'admin',
                { $acl: { $d: ['writers'] } },
                '$metadata',
              )
            ).code,
            grpc.status.OK,
          );
          const beforeState = await db
            .collection('streams')
            .findOne({ _id: stream } as never);
          const beforeEvents = await db
            .collection('stream_events')
            .find({ streamName: stream })
            .toArray();
          let releaseRace!: () => void, reachedRace!: () => void;
          const raceGate = new Promise<void>((resolve) => {
            releaseRace = resolve;
          });
          const raceEntered = new Promise<void>((resolve) => {
            reachedRace = resolve;
          });
          let raceAttempts = 0;

          MongoPrincipalService.prototype.authenticateWithSession =
            async function (...args) {
              const principal = await Reflect.apply<
                MongoPrincipalService,
                Parameters<typeof original>,
                ReturnType<typeof original>
              >(original, this, args);

              if (principal.login === 'alice' && ++raceAttempts === 1) {
                reachedRace();
                await raceGate;
              }

              return principal;
            };

          try {
            const pending = unary(method, stream, 'alice');

            await Promise.race([
              raceEntered,
              new Promise<never>((_, reject) =>
                setTimeout(
                  () => reject(new Error('race gate not reached')),
                  8000,
                ),
              ),
            ]);

            if (revocation === 'membership') {
              await new MongoSecurityState(
                app
                  .get<MongoEventStoreService>(EVENT_STORE_BACKEND)
                  ['infrastructure'].getClient(),
                'write_auth',
              ).setGroups('alice', []);
            } else {
              assert.equal(
                (
                  await append(
                    `$$${stream}`,
                    'admin',
                    { $acl: { $d: ['other'] } },
                    '$metadata',
                  )
                ).code,
                grpc.status.OK,
              );
            }

            releaseRace();
            assert.equal(
              await pending,
              grpc.status.PERMISSION_DENIED,
              `${method} ${revocation} must be denied after retry`,
            );
            assert.ok(
              raceAttempts >= 2,
              `${method} ${revocation} must reauthenticate`,
            );
            assert.deepEqual(
              await db.collection('streams').findOne({ _id: stream } as never),
              beforeState,
            );
            assert.deepEqual(
              await db
                .collection('stream_events')
                .find({ streamName: stream })
                .toArray(),
              beforeEvents,
            );
          } finally {
            releaseRace();
            MongoPrincipalService.prototype.authenticateWithSession = original;

            if (revocation === 'membership') {
              await new MongoSecurityState(
                app
                  .get<MongoEventStoreService>(EVENT_STORE_BACKEND)
                  ['infrastructure'].getClient(),
                'write_auth',
              ).setGroups('alice', ['writers']);
            }
          }
        }
      }

      let releaseAcl!: () => void, reachedAcl!: () => void;
      const aclGate = new Promise<void>((resolve) => {
        releaseAcl = resolve;
      });
      const aclEntered = new Promise<void>((resolve) => {
        reachedAcl = resolve;
      });
      let aliceAttempts = 0;

      MongoPrincipalService.prototype.authenticateWithSession = async function (
        ...args
      ) {
        const principal = await Reflect.apply<
          MongoPrincipalService,
          Parameters<typeof original>,
          ReturnType<typeof original>
        >(original, this, args);

        if (principal.login === 'alice' && ++aliceAttempts === 1) {
          reachedAcl();
          await aclGate;
        }

        return principal;
      };

      try {
        const pending = append('victim', 'alice', { aclRace: true });

        await aclEntered;
        assert.equal(
          (
            await append(
              '$$victim',
              'admin',
              { $acl: { $w: ['other'], $mw: ['writers'] } },
              '$metadata',
            )
          ).code,
          grpc.status.OK,
        );
        releaseAcl();
        assert.equal((await pending).code, grpc.status.PERMISSION_DENIED);
        assert.ok(aliceAttempts >= 2);
        assert.equal(
          await db
            .collection('stream_events')
            .countDocuments({ streamName: 'victim' }),
          3,
        );
      } finally {
        releaseAcl();
        MongoPrincipalService.prototype.authenticateWithSession = original;
      }

      let releaseSettings!: () => void, reachedSettings!: () => void;
      const settingsGate = new Promise<void>((resolve) => {
        releaseSettings = resolve;
      });
      const settingsEntered = new Promise<void>((resolve) => {
        reachedSettings = resolve;
      });
      let settingsAttempts = 0;

      MongoPrincipalService.prototype.authenticateWithSession = async function (
        ...args
      ) {
        const principal = await Reflect.apply<
          MongoPrincipalService,
          Parameters<typeof original>,
          ReturnType<typeof original>
        >(original, this, args);

        if (principal.login === 'alice' && ++settingsAttempts === 1) {
          reachedSettings();
          await settingsGate;
        }

        return principal;
      };

      try {
        const pending = append('fallback', 'alice', { settingsRace: true });

        await settingsEntered;
        assert.equal(
          (
            await append('$settings', 'admin', {
              $userStreamAcl: { $w: ['other'] },
            })
          ).code,
          grpc.status.OK,
        );
        releaseSettings();
        assert.equal((await pending).code, grpc.status.PERMISSION_DENIED);
        assert.ok(settingsAttempts >= 2);
        assert.equal(
          await db
            .collection('stream_events')
            .countDocuments({ streamName: 'fallback' }),
          0,
        );
      } finally {
        releaseSettings();
        MongoPrincipalService.prototype.authenticateWithSession = original;
      }

      process.env.MONGODB_TEST_WRITE_FENCE = 'false';
      const disabledBatch = await new Promise<grpc.status>((resolve) => {
        const call = activeClient.batchAppend(allowedMetadata, {
          deadline: Date.now() + 5000,
        });

        call.on('error', () => {});
        call.on('status', (result) => resolve(result.code));
        call.write({
          correlationId: { string: randomUUID() },
          options: {
            streamIdentifier: { streamName: Buffer.from('victim') },
            any: {},
          },
          proposedMessages: [
            {
              id: { string: randomUUID() },
              metadata: { type: 'blocked', 'content-type': 'application/json' },
              data: Buffer.from('{}'),
            },
          ],
          isFinal: true,
        });
        call.end();
      });

      assert.equal(disabledBatch, grpc.status.PERMISSION_DENIED);
      assert.equal(
        (await append('victim', 'alice', {})).code,
        grpc.status.PERMISSION_DENIED,
      );
      assert.equal(
        await db
          .collection('stream_events')
          .countDocuments({ streamName: 'victim' }),
        3,
      );
    } finally {
      client?.close();
      await sdk?.dispose();
      await app?.close();
      await container.stop();
      process.env = old;
    }
  },
);
