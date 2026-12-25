import { spawn } from 'node:child_process';
import { createServer, connect } from 'node:net';
import { join } from 'node:path';

const flags = [
  'EXPERIMENTAL_READ_AUTH',
  'EXPERIMENTAL_WRITE_AUTH',
  'EXPERIMENTAL_USER_MANAGEMENT',
] as const;

async function unusedPort(): Promise<number> {
  const server = createServer();

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();

  if (!address || typeof address === 'string') {
    throw new Error('No TCP address');
  }

  await new Promise<void>((resolve, reject) =>
    server.close((e) => (e ? reject(e) : resolve())),
  );

  return address.port;
}

async function isListening(port: number): Promise<boolean> {
  return new Promise((resolve) => {
    const socket = connect({ host: '127.0.0.1', port });

    socket.setTimeout(1000);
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

describe('experimental authentication startup safety', () => {
  const cases = Array.from({ length: 7 }, (_, index) => index + 1).flatMap(
    (mask) => [false, true].map((tls) => ({ mask, tls })),
  );

  it.each(cases)(
    'rejects flag mask $mask with TLS configured=$tls and exits with no listener',
    async ({ mask, tls }) => {
      const publicPort = await unusedPort();
      let internalPort = await unusedPort();

      while (internalPort === publicPort) {
        internalPort = await unusedPort();
      }

      const flagEnv = Object.fromEntries(
        flags.map((flag, index) => [
          flag,
          mask & (1 << index) ? 'true' : 'false',
        ]),
      );
      const child = spawn(
        process.execPath,
        [
          '-r',
          'ts-node/register/transpile-only',
          join(__dirname, '../main.ts'),
        ],
        {
          env: {
            ...process.env,
            ...flagEnv,
            GRPC_URL: `127.0.0.1:${publicPort}`,
            INTERNAL_GRPC_URL: `127.0.0.1:${internalPort}`,
            POSTGRES_URL: 'postgres://localhost:1/unavailable',
            GRPC_TLS_KEY_FILE: tls ? '/nonexistent-test-key' : '',
            GRPC_TLS_CERT_FILE: tls ? '/nonexistent-test-cert' : '',
          },
          stdio: ['ignore', 'pipe', 'pipe'],
        },
      );
      let output = '';

      child.stdout.on('data', (data: Buffer) => {
        output += data.toString();
      });
      child.stderr.on('data', (data: Buffer) => {
        output += data.toString();
      });
      const exit = await new Promise<{
        code: number | null;
        signal: NodeJS.Signals | null;
      }>((resolve, reject) => {
        const timer = setTimeout(() => child.kill('SIGKILL'), 15000);

        child.once('error', reject);
        child.once('close', (code, signal) => {
          clearTimeout(timer);
          resolve({ code, signal });
        });
      });
      const firstEnabled = flags.find((_, index) =>
        Boolean(mask & (1 << index)),
      );

      expect(exit).toEqual({ code: 1, signal: null });
      expect(output).toContain(
        `${firstEnabled} cannot be enabled on the public server`,
      );
      expect(await isListening(publicPort)).toBe(false);
      expect(await isListening(internalPort)).toBe(false);
    },
    20000,
  );
});
