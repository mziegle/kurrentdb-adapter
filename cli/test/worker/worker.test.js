import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { StreamNotFoundError } from '@kurrent/kurrentdb-client';
import { waitForAdapter } from '../../dist/lab/worker/job.js';

test('startup retries an unavailable proxy before accepting a missing probe stream', async () => {
  let attempts = 0;
  const disposed = [];
  const create = () => ({
    id: ++attempts,
    async dispose() {
      disposed.push(this.id);
    },
    readStream(stream, options) {
      assert.equal(options.maxCount, 1);

      if (this.id === 1) {
        throw Object.assign(new Error('Unavailable'), { code: 14 });
      }

      throw new StreamNotFoundError(undefined, stream);
    },
  });

  const ready = await waitForAdapter(create, AbortSignal.timeout(2000));

  assert.equal(ready.id, 2);
  assert.deepEqual(disposed, [1]);
  assert.equal(attempts, 2);
  await assert.rejects(waitForAdapter(create, AbortSignal.abort()), {
    name: 'AbortError',
  });
  assert.equal(attempts, 2);
});

test('a failed readiness probe closes the last client and reports a safe SDK code', async () => {
  let closed = false;
  const create = () => ({
    readStream() {
      throw Object.assign(new Error('private endpoint'), {
        name: 'UnavailableError',
        code: 14,
      });
    },
    async dispose() {
      closed = true;
    },
  });

  await assert.rejects(
    waitForAdapter(create, new AbortController().signal, 0),
    (error) => {
      assert.match(
        error.message,
        /Readiness through toxiproxy.*UnavailableError gRPC 14/,
      );
      assert.doesNotMatch(error.message, /private endpoint/);

      return true;
    },
  );
  assert.equal(closed, true);
});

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
