/* oxlint-disable typescript/no-require-imports, typescript/no-unsafe-assignment, typescript/no-unsafe-return, typescript/no-unsafe-call, typescript/no-unsafe-member-access -- CommonJS node:test process harness is runtime-checked. */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { spawn, execFileSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const net = require('node:net');
const path = require('node:path');

const root = path.join(__dirname, '..');

async function port() {
  const server = net.createServer();

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const value = server.address().port;

  await new Promise((resolve) => server.close(resolve));

  return value;
}

async function startup(config, expected) {
  const publicPort = await port();
  let internalPort = await port();

  while (internalPort === publicPort) {
    internalPort = await port();
  }

  const env = { ...process.env };

  for (const key of [
    'SECURITY_MODE',
    'EVENT_STORE_BACKEND',
    'POSTGRES_URL',
    'GRPC_TLS_CERT_FILE',
    'GRPC_TLS_KEY_FILE',
    'EXPERIMENTAL_READ_AUTH',
    'EXPERIMENTAL_WRITE_AUTH',
    'EXPERIMENTAL_USER_MANAGEMENT',
    'MONGODB_TEST_WRITE_AUTH',
  ]) {
    delete env[key];
  }

  const child = spawn(
    process.execPath,
    ['-r', 'ts-node/register/transpile-only', 'src/main.ts'],
    {
      cwd: root,
      env: {
        ...env,
        GRPC_URL: `127.0.0.1:${publicPort}`,
        INTERNAL_GRPC_URL: `127.0.0.1:${internalPort}`,
        ...config,
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    },
  );
  let output = '';

  child.stdout.on('data', (data) => (output += data));
  child.stderr.on('data', (data) => (output += data));
  let seen = false;
  const probe = (p) =>
    new Promise((resolve) => {
      const socket = net.connect(p, '127.0.0.1');

      socket.on('connect', () => {
        seen = true;
        socket.destroy();
        resolve();
      });
      socket.on('error', () => resolve());
      socket.setTimeout(100, () => {
        socket.destroy();
        resolve();
      });
    });
  let done = false;
  const monitor = (async () => {
    while (!done) {
      await Promise.all([probe(publicPort), probe(internalPort)]);
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  })();
  const timer = setTimeout(() => child.kill('SIGKILL'), 15000);
  const result = await new Promise((resolve, reject) => {
    child.on('error', reject);
    child.on('close', (code, signal) => resolve({ code, signal }));
  });

  clearTimeout(timer);
  done = true;
  await monitor;
  await Promise.all([probe(publicPort), probe(internalPort)]);
  assert.deepEqual(result, { code: 1, signal: null }, output);
  assert.match(output, expected);
  assert.equal(seen, false, 'a listener was observed');
}

test(
  'secure mode requires both TLS files before starting listeners',
  { timeout: 20000 },
  async () => {
    await startup(
      { SECURITY_MODE: 'postgres-secure' },
      /requires GRPC_TLS_CERT_FILE and GRPC_TLS_KEY_FILE/,
    );
  },
);

test(
  'secure mode validates backend, explicit URL, TLS contents, and mode spelling',
  { timeout: 90000 },
  async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'secure-config-'));

    try {
      const key = path.join(dir, 'key.pem');
      const cert = path.join(dir, 'cert.pem');

      execFileSync(
        'openssl',
        [
          'req',
          '-x509',
          '-newkey',
          'rsa:2048',
          '-nodes',
          '-keyout',
          key,
          '-out',
          cert,
          '-subj',
          '/CN=localhost',
          '-days',
          '1',
        ],
        { stdio: 'ignore' },
      );
      const base = {
        SECURITY_MODE: 'postgres-secure',
        EVENT_STORE_BACKEND: 'postgres',
        POSTGRES_URL: 'postgres://localhost:1/test',
        GRPC_TLS_CERT_FILE: cert,
        GRPC_TLS_KEY_FILE: key,
      };

      for (const [change, expected] of [
        [{ SECURITY_MODE: 'postgres-secur' }, /Invalid SECURITY_MODE/],
        [{ SECURITY_MODE: '' }, /Invalid SECURITY_MODE/],
        [
          { GRPC_TLS_KEY_FILE: '' },
          /requires GRPC_TLS_CERT_FILE and GRPC_TLS_KEY_FILE/,
        ],
        [
          { GRPC_TLS_CERT_FILE: '' },
          /requires GRPC_TLS_CERT_FILE and GRPC_TLS_KEY_FILE/,
        ],
        [{ GRPC_TLS_KEY_FILE: '/missing-key' }, /Cannot load the gRPC TLS/],
        [
          { EVENT_STORE_BACKEND: 'mongodb' },
          /requires EVENT_STORE_BACKEND=postgres/,
        ],
        [{ EVENT_STORE_BACKEND: '' }, /requires EVENT_STORE_BACKEND=postgres/],
        [{ POSTGRES_URL: '' }, /requires an explicit POSTGRES_URL/],
        [{ POSTGRES_URL: 'mysql://localhost/db' }, /Invalid POSTGRES_URL/],
        [{ POSTGRES_URL: 'postgres://' }, /Invalid POSTGRES_URL/],
      ]) {
        await startup({ ...base, ...change }, expected);
      }
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  },
);

test(
  'all nonempty experimental flag subsets remain refused even with complete secure prerequisites',
  { timeout: 120000 },
  async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'secure-config-'));

    try {
      const key = path.join(dir, 'key.pem');
      const cert = path.join(dir, 'cert.pem');

      execFileSync(
        'openssl',
        [
          'req',
          '-x509',
          '-newkey',
          'rsa:2048',
          '-nodes',
          '-keyout',
          key,
          '-out',
          cert,
          '-subj',
          '/CN=localhost',
          '-days',
          '1',
        ],
        { stdio: 'ignore' },
      );
      const flags = [
        'EXPERIMENTAL_READ_AUTH',
        'EXPERIMENTAL_WRITE_AUTH',
        'EXPERIMENTAL_USER_MANAGEMENT',
        'MONGODB_TEST_WRITE_AUTH',
      ];
      const base = {
        SECURITY_MODE: 'postgres-secure',
        EVENT_STORE_BACKEND: 'postgres',
        POSTGRES_URL: 'postgres://localhost:1/test',
        GRPC_TLS_CERT_FILE: cert,
        GRPC_TLS_KEY_FILE: key,
      };

      for (let mask = 1; mask < 16; mask++) {
        const values = Object.fromEntries(
          flags.map((flag, index) => [
            flag,
            mask & (1 << index) ? 'true' : 'false',
          ]),
        );

        await startup(
          { ...base, ...values },
          /secure mode is not available|cannot be enabled on the public server/,
        );
      }
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  },
);

test(
  'complete secure configuration remains unavailable until actual bundle and all surfaces are installed and verified',
  { timeout: 20000 },
  async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'secure-config-'));

    try {
      const key = path.join(dir, 'key.pem');
      const cert = path.join(dir, 'cert.pem');

      execFileSync(
        'openssl',
        [
          'req',
          '-x509',
          '-newkey',
          'rsa:2048',
          '-nodes',
          '-keyout',
          key,
          '-out',
          cert,
          '-subj',
          '/CN=localhost',
          '-days',
          '1',
        ],
        { stdio: 'ignore' },
      );
      await startup(
        {
          SECURITY_MODE: 'postgres-secure',
          EVENT_STORE_BACKEND: 'postgres',
          POSTGRES_URL: 'postgres://localhost:1/test',
          GRPC_TLS_CERT_FILE: cert,
          GRPC_TLS_KEY_FILE: key,
        },
        /secure mode is not available/,
      );
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  },
);
