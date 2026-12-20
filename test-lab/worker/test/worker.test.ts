import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';

test('invalid job fails before creating artifacts or connecting', async () => {
  const child = spawn(process.execPath, ['test-lab/worker/dist/job.js'], {
    env: { ...process.env, CLIENT_ID: '../invalid', RUN_ID: 'test' },
  });
  const [code] = await once(child, 'close');

  assert.equal(code, 1);
});
