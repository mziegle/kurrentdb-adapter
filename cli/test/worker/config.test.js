import test from 'node:test';
import assert from 'node:assert/strict';
import { validate, loadConfig } from '../../dist/lab/worker/config.js';

test('soak has a single-stream representative 100k burst', () => {
  const previous = process.env.LAB_CONFIG;

  try {
    process.env.LAB_CONFIG = 'soak';
    const p = loadConfig().profiles.burst;

    assert.equal(p.streams, 1);
    assert.equal(p.concurrency, 1);
    assert.equal(p.burstEvents, 100000);
    assert.ok(p.batchEvents * p.payloadBytes >= 900000);
    assert.equal(p.readPercent, 99);
  } finally {
    if (previous === undefined) {
      delete process.env.LAB_CONFIG;
    } else {
      process.env.LAB_CONFIG = previous;
    }
  }
});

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

test('day-long profile fits the bounded batch count', () => {
  const saved = process.env.LAB_CONFIG;

  try {
    process.env.LAB_CONFIG = 'soak';
    const config = loadConfig();

    for (const profile of Object.values(config.profiles)) {
      assert.ok(
        ((config.durationSeconds * 1000) / profile.pauseMs) *
          profile.concurrency <
          config.maxBatches,
      );
    }
  } finally {
    if (saved === undefined) {
      delete process.env.LAB_CONFIG;
    } else {
      process.env.LAB_CONFIG = saved;
    }
  }
});
