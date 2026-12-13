import test from 'node:test';
import assert from 'node:assert/strict';
import { aggregate } from './dist/aggregate.js';

test('aggregate cannot turn missing, foreign, unknown or incomplete workers into success', () => {
  const good = ['client-1', 'client-2'].map((clientId) => ({
    clientId,
    runId: 'run',
    state: 'idle',
    result: { verdict: 'PASS', verified: true, unknown: 0 },
  }));

  assert.equal(
    aggregate(good, 'run', ['client-1', 'client-2']).verdict,
    'PASS',
  );
  assert.equal(
    aggregate(good.slice(1), 'run', ['client-1', 'client-2']).verdict,
    'INCOMPLETE',
  );
  assert.equal(aggregate(good, 'other', ['client-1']).verdict, 'INCOMPLETE');
  assert.equal(
    aggregate(
      [{ ...good[0], result: { ...good[0].result, unknown: 1 } }],
      'run',
      ['client-1'],
    ).verdict,
    'DEGRADED',
  );
  assert.equal(
    aggregate([{ ...good[0], result: { verdict: 'INCOMPLETE' } }], 'run', [
      'client-1',
    ]).verdict,
    'INCOMPLETE',
  );
});
