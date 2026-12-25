// Real public bootstrap regression. Requires Docker and postgres:16-alpine.
// This intentionally documents insecure legacy exposure; it does not enable security.
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import * as net from 'node:net';
import * as http from 'node:http';
import * as grpc from '@grpc/grpc-js';
import * as loader from '@grpc/proto-loader';
import * as path from 'node:path';
import { randomUUID } from 'node:crypto';
import { KurrentDBClient, jsonEvent } from '@kurrent/kurrentdb-client';

const root = path.join(__dirname, '..');
const flags = [
  'EXPERIMENTAL_READ_AUTH',
  'EXPERIMENTAL_WRITE_AUTH',
  'EXPERIMENTAL_USER_MANAGEMENT',
  'MONGODB_TEST_WRITE_AUTH',
];
const sleep = (ms: number) =>
  new Promise<void>((resolve) => setTimeout(resolve, ms));

type TestChild = ReturnType<typeof spawn> & { output: () => string };

async function freePort(): Promise<number> {
  const server = net.createServer();

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();

  assert.ok(address && typeof address !== 'string');
  const port = address.port;

  await new Promise<void>((resolve, reject) =>
    server.close((error) => (error ? reject(error) : resolve())),
  );

  return port;
}

function start(env: NodeJS.ProcessEnv): TestChild {
  const clean = { ...process.env };

  for (const key of [
    ...flags,
    'GRPC_TLS_CERT_FILE',
    'GRPC_TLS_KEY_FILE',
    'EVENT_STORE_BACKEND',
  ]) {
    delete clean[key];
  }

  const child = spawn(
    process.execPath,
    ['-r', 'ts-node/register', 'src/main.ts'],
    {
      cwd: root,
      env: { ...clean, ...env },
      stdio: ['ignore', 'pipe', 'pipe'],
    },
  );
  let output = '';

  for (const stream of [child.stdout, child.stderr]) {
    stream.on('data', (buffer: Buffer) => {
      output += buffer.toString();
    });
  }

  return Object.assign(child, { output: () => output });
}

async function exited(
  child: TestChild,
  timeout = 25000,
): Promise<{ code: number | null; signal: NodeJS.Signals | null }> {
  if (child.exitCode !== null || child.signalCode !== null) {
    return { code: child.exitCode, signal: child.signalCode };
  }

  return await new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error('child exit timeout: ' + child.output())),
      timeout,
    );

    child.once('exit', (code, signal) => {
      clearTimeout(timer);
      resolve({ code, signal });
    });
  });
}

async function isOpen(port: number): Promise<boolean> {
  return await new Promise((resolve) => {
    const socket = net.connect(port, '127.0.0.1');

    socket.setTimeout(500);
    socket.once('connect', () => {
      socket.destroy();
      resolve(true);
    });
    socket.once('error', () => resolve(false));
    socket.once('timeout', () => {
      socket.destroy();
      resolve(false);
    });
  });
}

async function waitOpen(port: number, child: TestChild): Promise<void> {
  const end = Date.now() + 30000;

  while (Date.now() < end) {
    if (await isOpen(port)) {
      return;
    }

    if (child.exitCode !== null) {
      throw new Error('bootstrap exited: ' + child.output());
    }

    await sleep(100);
  }

  throw new Error('bootstrap readiness timeout: ' + child.output());
}

function request(
  port: number,
  route: string,
  method = 'GET',
): Promise<number | undefined> {
  return new Promise((resolve, reject) => {
    const req = http.request(
      {
        host: '127.0.0.1',
        port,
        path: route,
        method,
        timeout: 3000,
        agent: false,
      },
      (res) => {
        res.resume();
        res.on('end', () => resolve(res.statusCode));
      },
    );

    req.on('timeout', () => req.destroy(new Error('HTTP timeout')));
    req.on('error', reject);
    req.end();
  });
}

void test(
  'public bootstrap fails closed for experimental flags before binding either listener',
  { timeout: 160000 },
  async () => {
    for (const config of [
      ...flags.map((flag) => ({ [flag]: 'true' })),
      ...flags.map((flag) => ({ [flag]: 'TRUE' })),
      Object.fromEntries(flags.map((flag) => [flag, 'true'])),
    ]) {
      const pub = await freePort(),
        internal = await freePort();
      const child = start({
        GRPC_URL: `127.0.0.1:${pub}`,
        INTERNAL_GRPC_URL: `127.0.0.1:${internal}`,
        ...config,
      });

      try {
        const result = await exited(child);

        assert.equal(result.code, 1, JSON.stringify(config) + child.output());
        assert.match(child.output(), /cannot be enabled on the public server/);
        assert.equal(await isOpen(pub), false);
        assert.equal(await isOpen(internal), false);
      } finally {
        if (child.exitCode === null && child.signalCode === null) {
          child.kill('SIGKILL');
        }
      }
    }
  },
);

void test(
  'legacy public bootstrap exposes unauthenticated HTTP and direct internal gRPC',
  { timeout: 120000 },
  async () => {
    const name = 'public-security-test-' + randomUUID();
    const pub = await freePort(),
      internal = await freePort(),
      pg = await freePort();
    let child: TestChild | undefined;

    try {
      execFileSync(
        'docker',
        [
          'run',
          '-d',
          '--rm',
          '--name',
          name,
          '-e',
          'POSTGRES_PASSWORD=disposable-test-only',
          '-p',
          `127.0.0.1:${pg}:5432`,
          'postgres:16-alpine',
        ],
        { stdio: 'ignore' },
      );
      const end = Date.now() + 30000;

      while (true) {
        try {
          execFileSync(
            'docker',
            ['exec', name, 'pg_isready', '-U', 'postgres'],
            { stdio: 'ignore' },
          );
          break;
        } catch (error) {
          if (Date.now() > end) {
            throw error;
          }

          await sleep(300);
        }
      }

      child = start({
        GRPC_URL: `127.0.0.1:${pub}`,
        INTERNAL_GRPC_URL: `127.0.0.1:${internal}`,
        POSTGRES_URL: `postgres://postgres:disposable-test-only@127.0.0.1:${pg}/postgres`,
      });
      await waitOpen(pub, child);

      for (const route of [
        '/health/live',
        '/info',
        '/info/options',
        '/gossip',
        '/stats',
        '/metrics',
        '/ping',
      ]) {
        assert.equal(
          await request(pub, route),
          route === '/health/live' ? 204 : 200,
          route,
        );
      }

      assert.equal(await request(pub, '/health/live', 'HEAD'), 204);

      // Unhandled HTTP/1 requests are forwarded to the HTTP/2 gRPC listener.
      for (const [method, route] of [
        ['GET', '/not-registered'],
        ['GET', '/info/unknown'],
        ...[
          '/health/live',
          '/info',
          '/info/options',
          '/gossip',
          '/stats',
          '/metrics',
          '/ping',
        ].map((route) => ['POST', route]),
      ]) {
        let outcome: number | string | undefined;

        try {
          outcome = await request(pub, route, method);
        } catch (error) {
          if (!(error instanceof Error)) {
            throw error;
          }

          outcome = (error as NodeJS.ErrnoException).code;
        }

        assert.ok(
          typeof outcome === 'string' &&
            ['HPE_INVALID_CONSTANT', 'ECONNRESET'].includes(outcome),
          `${method} ${route}: ${String(outcome)}`,
        );
      }

      const protoDir = path.join(root, 'proto/Grpc');
      const definition = loader.loadSync(
        path.join(protoDir, 'serverfeatures.proto'),
        { includeDirs: [protoDir] },
      );
      const service = definition[
        'event_store.client.server_features.ServerFeatures'
      ] as grpc.ServiceDefinition;
      const method = Object.values(service).find((entry) =>
        entry.path.endsWith('/GetSupportedMethods'),
      );

      assert.ok(method);
      const client = new grpc.Client(
        `127.0.0.1:${internal}`,
        grpc.credentials.createInsecure(),
      );

      try {
        const result = await new Promise<{ methods: unknown[] }>(
          (resolve, reject) =>
            client.makeUnaryRequest(
              method.path,
              method.requestSerialize,
              method.responseDeserialize as (buffer: Buffer) => {
                methods: unknown[];
              },
              {},
              { deadline: Date.now() + 3000 },
              (err, response) =>
                err
                  ? reject(err)
                  : response
                    ? resolve(response)
                    : reject(new Error('missing discovery response')),
            ),
        );

        assert.ok(
          result.methods.length > 0,
          'direct internal call must return actual discovery data',
        );
      } finally {
        client.close();
      }

      // Demonstrate a real database mutation, not just unauthenticated discovery.
      const writer = KurrentDBClient.connectionString(
        `kurrentdb://127.0.0.1:${pub}?tls=false`,
      );
      const reader = KurrentDBClient.connectionString(
        `kurrentdb://127.0.0.1:${internal}?tls=false`,
      );
      const stream = `public-security-${randomUUID()}`;

      try {
        await writer.appendToStream(
          stream,
          jsonEvent({
            type: 'public-security-probe',
            data: { marker: stream },
          }),
        );
        const events: Array<{ type: string; data: unknown } | undefined> = [];

        for await (const resolved of reader.readStream(stream, {
          maxCount: 1,
        })) {
          events.push(resolved.event);
        }

        assert.equal(events.length, 1);
        assert.equal(events[0]?.type, 'public-security-probe');
        assert.deepEqual(events[0]?.data, { marker: stream });
      } finally {
        await writer.dispose();
        await reader.dispose();
      }
    } finally {
      if (child && child.exitCode === null && child.signalCode === null) {
        child.kill('SIGTERM');

        try {
          await exited(child, 15000);
        } catch {
          child.kill('SIGKILL');
          await exited(child);
        }
      }

      try {
        execFileSync('docker', ['rm', '-f', name], { stdio: 'ignore' });
      } catch {
        /* container may not have started */
      }
    }
  },
);
