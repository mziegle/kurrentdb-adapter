/* oxlint-disable typescript/no-require-imports -- executable CommonJS test */
/* oxlint-disable typescript/no-unsafe-assignment, typescript/no-unsafe-return, typescript/no-unsafe-member-access, typescript/no-unsafe-call, typescript/no-unsafe-argument, typescript/prefer-promise-reject-errors -- dynamically loaded gRPC fixture */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const net = require('node:net');
const path = require('node:path');
const grpc = require('@grpc/grpc-js');
const loader = require('@grpc/proto-loader');
const { GenericContainer, Wait } = require('testcontainers');
const { KurrentDBClient, jsonEvent } = require('@kurrent/kurrentdb-client');

const root = path.join(__dirname, '../..');
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function port() {
  const server = net.createServer();

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();

  await new Promise((resolve) => server.close(resolve));

  return address.port;
}

async function waitReady(child, target, output) {
  for (let i = 0; i < 300; i++) {
    if (child.exitCode !== null || child.signalCode !== null) {
      throw new Error('bootstrap exited: ' + output());
    }

    const open = await new Promise((resolve) => {
      const socket = net.connect(target, '127.0.0.1');

      socket.once('connect', () => {
        socket.destroy();
        resolve(true);
      });
      socket.once('error', () => resolve(false));
    });

    if (open) {
      return;
    }

    await sleep(100);
  }

  throw new Error('bootstrap readiness timeout: ' + output());
}

async function stop(child) {
  if (child.exitCode !== null || child.signalCode !== null) {
    return;
  }

  const exited = new Promise((resolve) => child.once('exit', resolve));

  child.kill('SIGTERM');
  const timer = setTimeout(() => child.kill('SIGKILL'), 5000);

  await exited;
  clearTimeout(timer);
}

void test(
  'public Mongo bootstrap preserves unauthenticated ordinary writes when test auth is unset or false and rejects unsafe values',
  { timeout: 180000 },
  async (t) => {
    const container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();

    try {
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0, init.output);
      const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;

      for (const value of [undefined, 'false', 'TRUE', 'true']) {
        await t.test(`MONGODB_TEST_WRITE_AUTH=${String(value)}`, async () => {
          const pub = await port();
          const internal = await port();
          const env = { ...process.env };

          for (const key of [
            'MONGODB_TEST_WRITE_AUTH',
            'MONGODB_TEST_WRITE_FENCE',
            'MONGODB_EXPERIMENTAL_GROUP_COMMIT',
            'MONGODB_UNSAFE_ENABLE_SCAVENGE',
            'EXPERIMENTAL_READ_AUTH',
            'EXPERIMENTAL_WRITE_AUTH',
            'EXPERIMENTAL_USER_MANAGEMENT',
            'GRPC_TLS_CERT_FILE',
            'GRPC_TLS_KEY_FILE',
          ]) {
            delete env[key];
          }

          Object.assign(env, {
            NODE_ENV: 'production',
            EVENT_STORE_BACKEND: 'mongodb',
            MONGODB_URI: uri,
            MONGODB_DATABASE: 'public_' + randomUUID().replaceAll('-', ''),
            GRPC_URL: `127.0.0.1:${pub}`,
            INTERNAL_GRPC_URL: `127.0.0.1:${internal}`,
          });

          if (value !== undefined) {
            env.MONGODB_TEST_WRITE_AUTH = value;
          }

          const child = spawn(
            process.execPath,
            ['-r', 'ts-node/register', 'src/main.ts'],
            { cwd: root, env, stdio: ['ignore', 'pipe', 'pipe'] },
          );
          let logs = '';

          child.stdout.on('data', (data) => {
            logs += data;
          });
          child.stderr.on('data', (data) => {
            logs += data;
          });

          try {
            if (value === 'true' || value === 'TRUE') {
              const code = await new Promise((resolve, reject) => {
                const timer = setTimeout(
                  () => reject(new Error('exit timeout: ' + logs)),
                  30000,
                );

                child.once('exit', (result) => {
                  clearTimeout(timer);
                  resolve(result);
                });
              });

              assert.equal(code, 1, logs);
              assert.match(logs, /cannot be enabled on the public server/);

              return;
            }

            await waitReady(child, pub, () => logs);
            const definition = grpc.loadPackageDefinition(
              loader.loadSync(path.join(root, 'proto/Grpc/streams.proto'), {
                includeDirs: [path.join(root, 'proto/Grpc')],
              }),
            );
            const client = new definition.event_store.client.streams.Streams(
              `127.0.0.1:${internal}`,
              grpc.credentials.createInsecure(),
            );
            const stream = 'ordinary-' + randomUUID();
            const id = randomUUID();

            try {
              await new Promise((resolve, reject) => {
                const call = client.append(
                  new grpc.Metadata(),
                  { deadline: Date.now() + 10000 },
                  (error, response) =>
                    error ? reject(error) : resolve(response),
                );

                call.write({
                  options: {
                    streamIdentifier: { streamName: Buffer.from(stream) },
                    any: {},
                  },
                });
                call.write({
                  proposedMessage: {
                    id: { string: id },
                    metadata: {
                      type: 'test',
                      'content-type': 'application/json',
                    },
                    data: Buffer.from('{"ok":true}'),
                  },
                });
                call.end();
              });
            } finally {
              client.close();
            }

            const reader = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${pub}?tls=false`;

            try {
              const found = [];

              for await (const item of reader.readStream(stream, {
                maxCount: 1,
              })) {
                found.push(item.event.id);
              }

              assert.deepEqual(found, [id]);
              const sdkStream = 'sdk-' + randomUUID();

              await reader.appendToStream(
                sdkStream,
                jsonEvent({ type: 'test', data: { ok: true } }),
              );
              await reader.deleteStream(sdkStream);
            } finally {
              await reader.dispose();
            }
          } finally {
            await stop(child);
          }
        });
      }
    } finally {
      await container.stop();
    }
  },
);
