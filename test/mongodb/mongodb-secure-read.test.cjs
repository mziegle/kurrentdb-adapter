/* oxlint-disable typescript/no-require-imports -- These executable .cjs tests require CommonJS loading. */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { scryptSync } = require('node:crypto');
const grpc = require('@grpc/grpc-js');
const { RpcException } = require('@nestjs/microservices');

/** @typedef {{ ambiguous: boolean }} ReadRequest */
/** @typedef {{ count: number, data: string }} ReadResponse */
/** @typedef {import('@grpc/grpc-js').Client & { read: (request: ReadRequest, metadata: import('@grpc/grpc-js').Metadata, options: import('@grpc/grpc-js').CallOptions, callback: (error: import('@grpc/grpc-js').ServiceError | null, value?: ReadResponse) => void) => import('@grpc/grpc-js').ClientUnaryCall }} ReadClient */
const { GenericContainer, Wait } = require('testcontainers');

require('ts-node/register');
const {
  MongoEventStoreService,
} = require('../../src/mongodb/mongodb-event-store.service');
const {
  MongoPrincipalService,
} = require('../../src/mongodb/mongodb-principal.service');

// A real gRPC transport around the isolated experimental backend entry point.
const definition = {
  read: {
    path: '/isolated.Read/Read',
    requestStream: false,
    responseStream: false,
    requestSerialize: (value) => Buffer.from(JSON.stringify(value)),
    requestDeserialize: (/** @type {Buffer} */ value) => /** @type {ReadRequest} */ (JSON.parse(value.toString())),
    responseSerialize: (value) => Buffer.from(JSON.stringify(value)),
    responseDeserialize: (/** @type {Buffer} */ value) => /** @type {ReadResponse} */ (JSON.parse(value.toString())),
  },
};
const Client = grpc.makeGenericClientConstructor(definition, 'Read');

void test(
  'isolated authenticated read returns actual events only to ACL members',
  { timeout: 120000 },
  async () => {
    const container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    const previous = {
      uri: process.env.MONGODB_URI,
      db: process.env.MONGODB_DATABASE,
    };
    /** @type {import('../../src/mongodb/mongodb-event-store.service').MongoEventStoreService | undefined} */
    let backend;
    /** @type {import('@grpc/grpc-js').Server | undefined} */
    let server;
    /** @type {ReadClient | undefined} */
    let client;

    try {
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0, init.output);
      process.env.MONGODB_URI = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;
      process.env.MONGODB_DATABASE = 'secure_read';
      backend = new MongoEventStoreService();
      await backend.onModuleInit();
      const db = backend.infrastructure.getClient().db('secure_read');
      const salt = Buffer.alloc(16, 5);

      for (const [login, groups] of [
        ['alice', ['readers']],
        ['bob', []],
      ]) {
        await db
          .collection('adapter_auth_users')
          .insertOne({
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
      server = new grpc.Server();
      server.addService(definition, {
        /** @param {import('@grpc/grpc-js').ServerUnaryCall<ReadRequest, ReadResponse>} call
         * @param {import('@grpc/grpc-js').sendUnaryData<ReadResponse>} callback */
        read(call, callback) {
          Promise.resolve()
            .then(() =>
              backend.readAuthenticated(
                {
                  options: {
                    stream: {
                      streamIdentifier: { streamName: Buffer.from('victim') },
                    },
                    ...(call.request.ambiguous ? { all: { start: {} } } : {}),
                    count: 10,
                  },
                },
                call.metadata,
              ),
            )
            .then(
              (rows) =>
                callback(null, {
                  count: rows.length,
                  data: Buffer.from(rows[0].event.event.data).toString(),
                }),
              (/** @type {unknown} */ error) => {
                const detail = error instanceof RpcException ? error.getError() : null;

                callback({
                  code: typeof detail === 'object' && detail && 'code' in detail && typeof detail.code === 'number' ? detail.code : grpc.status.UNAVAILABLE,
                  message: 'read failed',
                });
              },
            );
        },
      });
      const port = await new Promise((/** @type {(value: number) => void} */ resolve, reject) =>
        server.bindAsync(
          '127.0.0.1:0',
          grpc.ServerCredentials.createInsecure(),
          (error, port) => (error ? reject(error) : resolve(port)),
        ),
      );

      client = /** @type {ReadClient} */ (new Client(
        `127.0.0.1:${port}`,
        grpc.credentials.createInsecure(),
      ));
      const read = (login, ambiguous = false) =>
        new Promise((resolve) => {
          const metadata = new grpc.Metadata();

          metadata.set(
            'authorization',
            `Basic ${Buffer.from(`${login}:secret`).toString('base64')}`,
          );
          client.read(
            { ambiguous },
            metadata,
            { deadline: Date.now() + 5000 },
            (error, value) => resolve({ code: error?.code ?? 0, value }),
          );
        });

      assert.deepEqual(await read('alice'), {
        code: 0,
        value: { count: 1, data: '{"secret":true}' },
      });
      assert.deepEqual(await read('bob'), {
        code: grpc.status.PERMISSION_DENIED,
        value: undefined,
      });
      assert.deepEqual(await read('alice', true), {
        code: grpc.status.PERMISSION_DENIED,
        value: undefined,
      });
      await db.collection('stream_events').updateOne(
        { streamName: '$$victim' },
        { $set: { data: Buffer.from('{invalid-json') } },
      );
      assert.deepEqual(await read('alice'), {
        code: grpc.status.UNAVAILABLE,
        value: undefined,
      });
      await db.collection('stream_events').updateOne(
        { streamName: '$$victim' },
        { $set: { data: Buffer.from('{"$acl":{"$r":"readers"}}') } },
      );
      const original = /** @type {typeof MongoPrincipalService.prototype.authenticateWithSession} */ (/** @type {unknown} */ (Object.getOwnPropertyDescriptor(MongoPrincipalService.prototype, 'authenticateWithSession')?.value));

      /** @type {() => void} */
      let release = () => {};

      /** @type {() => void} */
      let reached = () => {};

      const gate = new Promise((resolve) => {
        release = resolve;
      });
      const entered = new Promise((resolve) => {
        reached = resolve;
      });

      MongoPrincipalService.prototype.authenticateWithSession = async function (
        ...args
      ) {
        const principal = await original.apply(this, args);

        reached();
        await gate;

        return principal;
      };

      try {
        const pending = read('alice');

        await entered;
        await db
          .collection('stream_events')
          .updateOne(
            { streamName: '$$victim' },
            { $set: { data: Buffer.from('{"$acl":{"$r":"other"}}') } },
          );
        await db
          .collection('stream_events')
          .insertOne({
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
        assert.deepEqual(await pending, {
          code: 0,
          value: { count: 1, data: '{"secret":true}' },
        });
      } finally {
        release();
        MongoPrincipalService.prototype.authenticateWithSession = original;
      }

      assert.deepEqual(await read('alice'), {
        code: grpc.status.PERMISSION_DENIED,
        value: undefined,
      });
    } finally {
      client?.close();

      if (server) {
        await new Promise((resolve) => server.tryShutdown(resolve));
      }

      await backend?.onModuleDestroy();

      if (previous.uri === undefined) {
        delete process.env.MONGODB_URI;
      } else {
        process.env.MONGODB_URI = previous.uri;
      }

      if (previous.db === undefined) {
        delete process.env.MONGODB_DATABASE;
      } else {
        process.env.MONGODB_DATABASE = previous.db;
      }

      await container.stop();
    }
  },
);
