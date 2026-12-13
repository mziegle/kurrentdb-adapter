import test from 'node:test';
import assert from 'node:assert/strict';
import { validate, schedule } from '../dist/config.js';
const base = {
  version: 1,
  durationSeconds: 30,
  baselineSeconds: 5,
  recoverySeconds: 10,
  seed: 42,
  timeoutMs: 2000,
  maxBatches: 2000,
  logBudgetBytes: 16777216,
  profiles: {
    'read-heavy': {
      readPercent: 90,
      batchEvents: 1,
      payloadBytes: 1024,
      streams: 2,
      concurrency: 1,
      pauseMs: 20,
      burstEvents: 0,
      burstEveryMs: 10000,
    },
  },
};

test('validates finite bounded workload and rejects unknown fields', () => {
  assert.equal(validate(base).version, 1);

  for (const patch of [
    { durationSeconds: Infinity },
    { seed: -1 },
    { timeoutMs: 0 },
    { surprise: true },
    { recoverySeconds: 29 },
  ]) {
    assert.throws(() => validate({ ...base, ...patch }));
  }

  for (const patch of [
    { concurrency: 0 },
    { payloadBytes: -1 },
    { batchEvents: 1024, payloadBytes: 2048 },
    { burstEvents: Infinity },
    { readPercent: 100 },
  ]) {
    assert.throws(() =>
      validate({
        ...base,
        profiles: {
          'read-heavy': { ...base.profiles['read-heavy'], ...patch },
        },
      }),
    );
  }
});

test('seeded schedule stays inside chaos window and reserves recovery', () => {
  const a = schedule(validate(base));

  assert.deepEqual(a, schedule(validate(base)));
  assert.equal(a.length, 3);

  for (const f of a) {
    assert.ok(f.startMs >= 5000);
    assert.ok(f.endMs <= 20000);
    assert.ok(f.endMs > f.startMs);
  }
});
