import { AddressInfo, connect, createServer } from 'node:net';
import { once } from 'node:events';
import { startProbeProxy, shutdownProbeProxy } from './main';
import { AdapterStatsService } from './operations/adapter-stats.service';

jest.mock('@nestjs/core', () => ({
  NestFactory: { createMicroservice: () => new Promise(() => {}) },
}));

it('only forwards a complete HTTP/2 preface and permits exact health requests', async () => {
  const received: Buffer[] = [];
  const upstream = createServer((socket) =>
    socket.on('data', (data) => {
      received.push(Buffer.from(data));
      socket.end('upstream');
    }),
  );

  upstream.listen(0, '127.0.0.1');
  await once(upstream, 'listening');
  const proxy = await startProbeProxy(
    '127.0.0.1:0',
    `127.0.0.1:${(upstream.address() as AddressInfo).port}`,
    {} as AdapterStatsService,
    undefined,
    'experimental-fail-closed',
  );
  const port = (proxy.address() as AddressInfo).port;

  async function request(parts: string[]): Promise<string> {
    const socket = connect(port, '127.0.0.1');
    const chunks: Buffer[] = [];

    socket.on('data', (data) => chunks.push(Buffer.from(data)));
    const ended = once(socket, 'end');

    await once(socket, 'connect');

    for (const part of parts) {
      socket.write(part);
      await new Promise((resolve) => setTimeout(resolve, 5));
    }

    await ended;
    socket.destroy();

    return Buffer.concat(chunks).toString();
  }

  try {
    for (const route of [
      '/info',
      '/info/options',
      '/gossip',
      '/stats',
      '/metrics',
      '/ping',
      '/other',
    ]) {
      expect(
        await request([`GET ${route} HTTP/1.1\r\nHost: localhost\r\n\r\n`]),
      ).toMatch(/^HTTP\/1.1 403 /);
    }

    expect(
      await request([
        'GET /hea',
        'lth/live HTTP/1.1\r\nHost: localhost\r\n\r\n',
      ]),
    ).toMatch(/^HTTP\/1.1 204 /);
    expect(
      await request(['HEAD /health/live HTTP/1.1\r\nHost: localhost\r\n\r\n']),
    ).toMatch(/^HTTP\/1.1 204 /);
    expect(await request(['GET /health/live HTTP/1.1evil\r\n\r\n'])).toMatch(
      /^HTTP\/1.1 403 /,
    );
    expect(await request(['PRI * HTTP/2.0\r\n', '\r\nSM\r\n\r\n'])).toBe(
      'upstream',
    );
    expect(Buffer.concat(received).toString()).toBe(
      'PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n',
    );
  } finally {
    await shutdownProbeProxy(proxy, 50);
    upstream.close();
  }
});
