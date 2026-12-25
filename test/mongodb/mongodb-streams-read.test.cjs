/* oxlint-disable typescript/no-require-imports -- These executable .cjs tests require CommonJS loading. */
'use strict';
require('reflect-metadata');
require('ts-node/register');
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { scryptSync } = require('node:crypto');
const net = require('node:net');
const grpc = require('@grpc/grpc-js');
const loader = require('@grpc/proto-loader');
const { GenericContainer, Wait } = require('testcontainers');
const { NestFactory } = require('@nestjs/core');
const { Transport } = require('@nestjs/microservices');
const { KurrentDBClient, START } = require('@kurrent/kurrentdb-client');
const { AppModule } = require('../../src/app.module');
const {
  EVENT_STORE_BACKEND,
} = require('../../src/event-store/event-store-backend');
const {
  MongoPrincipalService,
} = require('../../src/mongodb/mongodb-principal.service');
const { experimentalRpcGateway } = require('../../src/security/rpc-gateway');

/** @typedef {import('@grpc/grpc-js').Client & {read: (request: object, metadata: import('@grpc/grpc-js').Metadata, options: import('@grpc/grpc-js').CallOptions) => import('@grpc/grpc-js').ClientReadableStream<unknown>}} RawClient */
/** @returns {Promise<number>} */
const freePort = () =>
  new Promise((resolve, reject) => {
    const s = net.createServer();

    s.on('error', reject);
    s.listen(0, '127.0.0.1', () => {
      const address = s.address();

      assert.ok(address && typeof address !== 'string');

      const p = address.port;

      s.close(() => resolve(p));
    });
  });

void test(
  'experimental actual Streams.Read uses Mongo snapshot for SDK and raw clients',
  { timeout: 120000 },
  async () => {
    const container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    const old = { ...process.env };
    /** @type {import('@nestjs/common').INestMicroservice | undefined} */
    let app;
    /** @type {import('@kurrent/kurrentdb-client').KurrentDBClient | undefined} */
    let sdk;
    /** @type {RawClient | undefined} */
    let raw;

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
        EXPERIMENTAL_READ_AUTH: 'true',
        MONGODB_URI: `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`,
        MONGODB_DATABASE: 'actual_read',
      });
      const port = await freePort();

      Object.assign(process.env, {
        SECURITY_DISPOSABLE: 'yes',
        GRPC_URL: `127.0.0.1:${port}`,
      });

      const start = async () => {
        const a = await NestFactory.createMicroservice(AppModule, {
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
            channelOptions: { interceptors: [experimentalRpcGateway] },
          },
        });

        await a.listen();

        return a;
      };

      app = await start();
      /** @type {import('../../src/mongodb/mongodb-event-store.service').MongoEventStoreService} */
      const backend = app.get(EVENT_STORE_BACKEND);
      const db = backend.infrastructure.getClient().db('actual_read');
      const salt = Buffer.alloc(16, 5);

      for (const [login, groups] of [
        ['alice', ['readers']],
        ['bob', []],
        ['admin', ['$admins']],
      ]) {
        await db.collection('adapter_auth_users').insertOne({
          _id: login,
          password_salt: salt,
          password_hash: scryptSync('secret', salt, 64),
          disabled: false,
          groups,
        });
      }

      await db.collection('streams').insertMany([
        { _id: 'victim', revision: 0 },
        { _id: '$$victim', revision: 0 },
      ]);
      await db.collection('stream_events').insertMany([
        {
          streamName: 'victim',
          generation: 0,
          revision: 0,
          position: 0,
          eventId: '00000000-0000-4000-8000-000000000001',
          createdAt: new Date(),
          metadata: { type: 'test', 'content-type': 'application/json' },
          data: Buffer.from('{"secret":true}'),
          customMetadata: Buffer.alloc(0),
        },
        {
          streamName: '$$victim',
          generation: 0,
          revision: 0,
          position: 1,
          data: Buffer.from('{"$acl":{"$r":"readers"}}'),
        },
      ]);
      sdk = KurrentDBClient.connectionString(
        `kurrentdb://127.0.0.1:${port}?tls=false`,
      );
      const loaded = /** @type {unknown} */ (grpc.loadPackageDefinition(
        loader.loadSync('streams.proto', {
          keepCase: true,
          includeDirs: ['proto/Grpc'],
        }),
      ));
      const Streams = /** @type {{event_store: {client: {streams: {Streams: new (address: string, credentials: import('@grpc/grpc-js').ChannelCredentials) => RawClient}}}}} */ (loaded).event_store.client.streams.Streams;

      raw = new Streams(`127.0.0.1:${port}`, grpc.credentials.createInsecure());
      /** @param {string} username */
      const credentials = (username) => ({ username, password: 'secret' });

      /** @param {string} username */
      const sdkRead = async (username) => {
        const events = [];

        try {
          for await (const r of sdk.readStream('victim', {
            credentials: credentials(username),
            fromRevision: START,
            maxCount: 10,
            deadline: new Date(Date.now() + 5000),
          })) {
            events.push(r.event);
          }

          return { events };
        } catch (error) {
          return { events, error };
        }
      };

      /** @param {string} username @param {Record<string, unknown>} extra @returns {Promise<{code: number, events: unknown[]}>} */
      const rawRead = (username, extra = {}) =>
        new Promise((resolve) => {
          const metadata = new grpc.Metadata();

          metadata.set(
            'authorization',
            `Basic ${Buffer.from(`${username}:secret`).toString('base64')}`,
          );
          const call = raw.read(
            {
              options: {
                stream: {
                  stream_identifier: { stream_name: Buffer.from('victim') },
                  start: {},
                },
                count: '10',
                ...extra,
              },
            },
            metadata,
            { deadline: Date.now() + 5000 },
          );
          const events = [];
          let code = 0;

          call.on('data', (x) => events.push(x));
          call.on('error', (/** @type {import('@grpc/grpc-js').ServiceError} */ e) => {
            code = e.code;
          });
          call.on('status', (s) => resolve({ code: s.code || code, events }));
        });
      const allowed = await sdkRead('alice');

      assert.ifError(allowed.error);
      assert.equal(allowed.events.length, 1);
      assert.deepEqual(allowed.events[0].data, { secret: true });
      const denied = await sdkRead('bob');

      assert.ok(denied.error);
      assert.equal(denied.error.type, 'access-denied');
      assert.equal(denied.events.length, 0);
      const rawAllowed = await rawRead('alice');

      assert.equal(rawAllowed.code, 0);
      assert.equal(rawAllowed.events.length, 1);
      const rawDenied = await rawRead('bob');

      assert.equal(rawDenied.code, grpc.status.PERMISSION_DENIED);
      assert.equal(rawDenied.events.length, 0);
      const unsupported = await rawRead('alice', { resolve_links: true });

      assert.equal(unsupported.code, grpc.status.PERMISSION_DENIED);
      assert.equal(unsupported.events.length, 0);

      const subscription = await rawRead('alice', {
        count: undefined,
        subscription: {},
      });

      assert.equal(subscription.code, grpc.status.PERMISSION_DENIED);
      assert.equal(subscription.events.length, 0);

      /** @param {string} username */
      const allRead = async (username) => {
        const events = [];

        try {
          for await (const r of sdk.readAll({
            credentials: credentials(username),
            fromPosition: START,
            maxCount: 1,
            deadline: new Date(Date.now() + 5000),
          })) {
            events.push(r.event);
          }

          return { events };
        } catch (error) {
          return { events, error };
        }
      };

      const allAdmin = await allRead('admin');

      assert.ifError(allAdmin.error);
      assert.equal(allAdmin.events.length, 1);
      const allBob = await allRead('bob');

      assert.ok(allBob.error);
      assert.equal(allBob.events.length, 0);
      const rawAllAdmin = await rawRead('admin', {
        stream: undefined,
        all: { start: {} },
        count: '1',
      });

      assert.equal(rawAllAdmin.code, 0);
      assert.equal(rawAllAdmin.events.length, 1);
      const rawAllBob = await rawRead('bob', {
        stream: undefined,
        all: { start: {} },
        count: '1',
      });

      assert.equal(rawAllBob.code, grpc.status.PERMISSION_DENIED);
      assert.equal(rawAllBob.events.length, 0);

      const original = /** @type {typeof MongoPrincipalService.prototype.authenticateWithSession} */ (/** @type {unknown} */ (Object.getOwnPropertyDescriptor(MongoPrincipalService.prototype, 'authenticateWithSession')?.value));

      /** @type {() => void} */
      let release = () => {};

      /** @type {() => void} */
      let reached = () => {};

      const gate = new Promise((r) => {
        release = r;
      });
      const entered = new Promise((r) => {
        reached = r;
      });

      MongoPrincipalService.prototype.authenticateWithSession = async function (
        ...args
      ) {
        const result = await original.apply(this, args);

        reached();
        await gate;

        return result;
      };

      try {
        const pending = rawRead('alice');

        await entered;
        await db
          .collection('stream_events')
          .updateOne(
            { streamName: '$$victim' },
            { $set: { data: Buffer.from('{"$acl":{"$r":"other"}}') } },
          );
        await db.collection('stream_events').insertOne({
          streamName: 'victim',
          generation: 0,
          revision: 1,
          position: 2,
          eventId: '00000000-0000-4000-8000-000000000002',
          createdAt: new Date(),
          metadata: { type: 'test', 'content-type': 'application/json' },
          data: Buffer.from('{"new":true}'),
          customMetadata: Buffer.alloc(0),
        });
        release();
        const before = await pending;

        assert.equal(before.code, 0);
        assert.equal(before.events.length, 1);
      } finally {
        release();
        MongoPrincipalService.prototype.authenticateWithSession = original;
      }

      const after = await rawRead('alice');

      assert.equal(after.code, grpc.status.PERMISSION_DENIED);
      assert.equal(after.events.length, 0);
      await sdk.dispose();
      sdk = undefined;
      raw.close();
      raw = undefined;
      await app.close();
      app = undefined;
      app = await start();
      sdk = KurrentDBClient.connectionString(
        `kurrentdb://127.0.0.1:${port}?tls=false`,
      );
      const restarted = await sdkRead('alice');

      assert.ok(restarted.error);
      assert.equal(restarted.events.length, 0);
    } finally {
      await sdk?.dispose();
      raw?.close();
      await app?.close();

      for (const key of [
        'EVENT_STORE_BACKEND',
        'EXPERIMENTAL_READ_AUTH',
        'MONGODB_URI',
        'MONGODB_DATABASE',
        'SECURITY_DISPOSABLE',
        'GRPC_URL',
      ]) {
        if (old[key] === undefined) {
          delete process.env[key];
        } else {
          process.env[key] = old[key];
        }
      }

      await container.stop();
    }
  },
);
