import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer, connect } from 'node:net';
import { once } from 'node:events';
import { createTracer } from '../dist/application/trace.js';

test('trace proxy forwards requests without logging credentials or wire payloads', async () => {
  const secret = 'credential-unique-8282';
  const request = `POST /other?token=${secret} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer ${secret}\r\nContent-Length: ${secret.length}\r\n\r\n${secret}`;
  const upstream = createServer((socket) => socket.on('data', (data) => {
    assert.equal(data.toString(), request);
    socket.end('HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n');
  }));

  upstream.listen(0, '127.0.0.1');
  await once(upstream, 'listening');
  const logs = [];
  const old = console.info;

  console.info = (...args) => logs.push(args.join(' '));
  const tracer = createTracer({ proxyHost: '127.0.0.1', proxyPort: '0', upstreamHost: '127.0.0.1', upstreamPort: String(upstream.address().port), verbosity: 'debug' });

  try {
    await tracer.listen();
    const client = connect(tracer.server.address().port, '127.0.0.1');

    client.on('data', () => {});
    await once(client, 'connect');
    client.write(request);
    await once(client, 'close');
    const output = logs.join('\n');

    assert.match(output, /HTTP\/1\.1/);
    assert.equal(output.includes(secret), false, 'trace logged the plaintext secret');
    assert.equal(output.includes(Buffer.from(secret).toString('hex')), false, 'trace logged the hex secret');
  } finally {
    await tracer.close();
    await new Promise((resolve) => upstream.close(resolve));
    console.info = old;
  }
});
