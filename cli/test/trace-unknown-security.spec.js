import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer, connect } from 'node:net';
import { once } from 'node:events';
import { createTracer } from '../dist/application/trace.js';

test('unknown wire payload is not printed', async () => {
  const secret = 'unknown-secret-129';
  const upstream = createServer((socket) => socket.on('data', () => socket.end()));

  upstream.listen(0, '127.0.0.1');
  await once(upstream, 'listening');
  const logs = [];
  const old = console.info;

  console.info = (...args) => logs.push(args.join(' '));
  const tracer = createTracer({ proxyPort: '0', upstreamPort: String(upstream.address().port), verbosity: 'debug' });

  try {
    await tracer.listen();
    const client = connect(tracer.server.address().port, '127.0.0.1');

    await once(client, 'connect');
    client.write(secret);
    await once(client, 'close');
    const output = logs.join('\n');

    assert.match(output, /unknown/);
    assert.equal(output.includes(secret), false, 'trace logged the plaintext secret');
    assert.equal(output.includes(Buffer.from(secret).toString('hex')), false, 'trace logged the hex secret');
  } finally {
    await tracer.close();
    await new Promise((resolve) => upstream.close(resolve));
    console.info = old;
  }
});
