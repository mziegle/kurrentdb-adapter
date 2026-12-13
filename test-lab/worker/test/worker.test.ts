import test from 'node:test';
import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';

test('Nest worker accepts an immediate start and reports an invalid job', async () => {
  const child = fork(new URL('../dist/job.js', import.meta.url), [], {
    stdio: ['ignore', 'ignore', 'inherit', 'ipc'],
  });
  const result = once(child, 'message');
  const closed = once(child, 'close');

  child.send({ type: 'start', role: 'chaos', options: { clientId: 'chaos' } });
  const [message] = await result;

  assert.equal(message.type, 'result');
  assert.equal(message.result.verdict, 'INCOMPLETE');
  const [code] = await closed;

  assert.equal(code, 1);
});
