/* oxlint-disable typescript/no-require-imports -- These executable .cjs tests require CommonJS loading. */
// Isolated authentication contract, not a production server or ACL test.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { fork } = require('node:child_process');
const { randomBytes, scryptSync } = require('node:crypto');
const grpc = require('@grpc/grpc-js');
const { loadSync } = require('@grpc/proto-loader');
const { MongoClient } = require('mongodb');
const { GenericContainer, Wait } = require('testcontainers');
const path = require('node:path');

const proto = path.join(__dirname, 'mongodb-auth-grpc.proto');
/** @typedef {{login: string, groups: string[]}} Principal */
/** @typedef {grpc.Client & {check: (request: object, metadata: grpc.Metadata, options: grpc.CallOptions, callback: (error: grpc.ServiceError | null, response: Principal | undefined) => void) => grpc.ClientUnaryCall}} AuthClient */
/** @typedef {{child: import('node:child_process').ChildProcess, client: AuthClient}} RunningServer */
const loaded = /** @type {unknown} */ (grpc.loadPackageDefinition(loadSync(proto)));
const Client = /** @type {{mongoauth: {Authentication: new (address: string, credentials: grpc.ChannelCredentials) => AuthClient}}} */ (loaded).mongoauth.Authentication;

/** @param {string} uri @returns {Promise<RunningServer>} */
function start(uri) {
  const child = fork(
    path.join(__dirname, 'mongodb-auth-grpc-server.cjs'),
    [uri],
    { silent: true },
  );
  let errors = '';

  child.stderr.on('data', (data) => {
    errors += data;
  });

  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      reject(new Error('server startup timeout: ' + errors));
    }, 15000);

    child.once('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`server exited ${code}: ${errors}`));
    });
    child.once('message', (address) => {
      clearTimeout(timer);

      if (typeof address !== 'string') {
        child.kill('SIGKILL');
        reject(new Error('server sent invalid address'));

        return;
      }

      resolve({
        child,
        client: new Client(address, grpc.credentials.createInsecure()),
      });
    });
  });
}

/** @param {RunningServer} server */
async function stop(server) {
  server.client.close();
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      server.child.kill('SIGKILL');
      reject(new Error('server shutdown timeout'));
    }, 5000);

    server.child.once('exit', () => {
      clearTimeout(timer);
      resolve();
    });
    server.child.send('stop');
  });
}

/** @param {AuthClient} client @param {string} [credential] @returns {Promise<{code: number, response: Principal | undefined}>} */
function call(client, credential) {
  const metadata = new grpc.Metadata();

  if (credential !== undefined) {
    metadata.set(
      'authorization',
      `Basic ${Buffer.from(credential).toString('base64')}`,
    );
  }

  return new Promise((resolve) =>
    client.check(
      {},
      metadata,
      { deadline: Date.now() + 5000 },
      (error, response) =>
        resolve({ code: error?.code ?? grpc.status.OK, response }),
    ),
  );
}

test(
  'Mongo authentication over gRPC persists across server processes',
  { timeout: 120000 },
  async () => {
    const container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    let mongo, server;

    try {
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0, init.output);
      const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;

      mongo = new MongoClient(uri);
      await mongo.connect();
      const users = mongo
        .db('principal_grpc_test')
        .collection('adapter_auth_users');
      const salt = randomBytes(16);

      await users.insertOne({
        _id: 'alice',
        password_salt: salt,
        password_hash: scryptSync('secret', salt, 64),
        disabled: false,
        groups: ['readers'],
      });
      server = await start(uri);
      assert.deepEqual(await call(server.client, 'alice:secret'), {
        code: grpc.status.OK,
        response: { login: 'alice', groups: ['readers'] },
      });
      assert.equal(
        (await call(server.client, 'alice:wrong')).code,
        grpc.status.UNAUTHENTICATED,
      );
      assert.equal(
        (await call(server.client, 'unknown:secret')).code,
        grpc.status.UNAUTHENTICATED,
      );
      assert.equal(
        (await call(server.client)).code,
        grpc.status.UNAUTHENTICATED,
      );
      const firstPid = server.child.pid;

      await stop(server);
      server = undefined;
      server = await start(uri);
      assert.notEqual(server.child.pid, firstPid);
      assert.equal(
        (await call(server.client, 'alice:secret')).code,
        grpc.status.OK,
      );
      await users.updateOne({ _id: 'alice' }, { $set: { disabled: true } });
      assert.equal(
        (await call(server.client, 'alice:secret')).code,
        grpc.status.UNAUTHENTICATED,
      );
      await stop(server);
      server = undefined;
      server = await start(uri);
      assert.equal(
        (await call(server.client, 'alice:secret')).code,
        grpc.status.UNAUTHENTICATED,
      );
    } finally {
      if (server) {
        await stop(server);
      }

      if (mongo) {
        await mongo.close();
      }

      await container.stop();
    }
  },
);
