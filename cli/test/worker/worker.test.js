import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const cli = fileURLToPath(new URL('../../dist/index.js', import.meta.url));

for (const [role, client] of [
  ['worker', 'client-1'],
  ['chaos', 'chaos'],
]) {
  test(`lab ${role} validates its identity before entering the barrier`, () => {
    const invoke = (id) =>
      spawnSync(process.execPath, [cli, 'lab', role], {
        encoding: 'utf8',
        timeout: 10000,
        env: {
          ...process.env,
          CLIENT_ID: id,
          RUN_ID: 'r-0123456789abcdef',
          PROFILE: 'mixed',
          LAB_CONFIG: 'smoke',
          DURATION_SECONDS: '45',
          SEED: '0',
          PARTICIPANTS: '0',
        },
      });

    const invalid = invoke(role === 'worker' ? 'chaos' : 'client-1');

    assert.equal(invalid.status, 4);
    assert.match(invalid.stderr, /Invalid job identity/);
    assert.match(invoke('../invalid').stderr, /Invalid job identity/);
    assert.match(invoke(client).stderr, /Invalid participant count/);
  });
}
