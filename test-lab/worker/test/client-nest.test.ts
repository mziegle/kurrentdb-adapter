import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createServer } from 'node:net';
import { once } from 'node:events';
import { setTimeout as sleep } from 'node:timers/promises';

test('Nest client exposes the existing API and validates requests', async () => {
  const socket = createServer();

  socket.listen(0, '127.0.0.1');
  await once(socket, 'listening');
  const port = socket.address().port;

  await new Promise((resolve) => socket.close(resolve));
  const child = spawn(process.execPath, ['test-lab/worker/dist/main.js'], {
    env: { ...process.env, CLIENT_ID: 'client-1', LAB_PORT: String(port) },
    stdio: 'ignore',
  });
  const url = `http://127.0.0.1:${port}`;
  const post = (path, body) =>
    fetch(url + path, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
    });

  try {
    let ready = false;

    for (let attempt = 0; attempt < 100; attempt++) {
      try {
        ready = (await fetch(url + '/status')).ok;

        if (ready) {
          break;
        }
      } catch {
        await sleep(50);
      }
    }

    assert.equal(ready, true);
    assert.equal((await (await fetch(url + '/status')).json()).state, 'idle');
    assert.equal((await post('/profile', { name: 'bogus' })).status, 400);
    assert.equal(
      (await post('/start', { runId: 'invalid', durationSeconds: -1 })).status,
      400,
    );
    assert.equal(
      (
        await fetch(url + '/start', {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            origin: 'http://example.test',
          },
          body: '{}',
        })
      ).status,
      415,
    );
    assert.equal((await post('/stop', {})).status, 200);
    assert.match(
      await (await fetch(url + '/metrics')).text(),
      /process_resident_memory_bytes/,
    );
  } finally {
    child.kill('SIGTERM');
    await once(child, 'close');
  }
});
