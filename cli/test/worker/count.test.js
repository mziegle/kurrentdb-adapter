import test from 'node:test';
import assert from 'node:assert/strict';
import { verifyCount } from '../../dist/lab/worker/invariants.js';

test('unknown write is either absent or complete, never a partial atomic batch', () => {
  assert.equal(verifyCount(3, { ackEnd: 2, attemptedEnd: 5 }), true);
  assert.equal(verifyCount(6, { ackEnd: 2, attemptedEnd: 5 }), true);

  for (const n of [0, 2, 4, 5, 7]) {
    assert.equal(verifyCount(n, { ackEnd: 2, attemptedEnd: 5 }), false);
  }
});
