'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { parseOptions, makeBatches } = require('./config.cjs');

test('requires an endpoint and validates finite bounded inputs before connecting', () => {
  assert.throws(() => parseOptions([], {}));
  for (const value of ['0', '-1', 'Infinity', 'NaN', '1.5', '9007199254740992']) {
    assert.throws(() => parseOptions(['--count', value], { BURST_URL: 'kurrentdb://localhost?tls=false' }));
  }
  assert.throws(() => parseOptions(['--wat', '1'], {}));
  assert.throws(() => parseOptions(['--global-read', 'yes'], {}));
  assert.throws(() => parseOptions(['--url', 'https://localhost'], {}));
  for (const name of ['byte-budget', 'batch', 'payload-bytes', 'deadline-ms', 'max-read-events']) {
    assert.throws(() => parseOptions(['--url', 'kurrentdb://localhost', `--${name}`, 'NaN'], {}));
  }
  assert.throws(() => parseOptions([], { BURST_URL: 'kurrentdb://localhost', BURST_GLOBAL_READ: 'maybe' }));
});
test('CLI overrides environment; credentials and query never appear in endpoint label', () => {
  const o = parseOptions(['--count', '3', '--batch', '2'], {
    BURST_URL: 'kurrentdb://admin:secret@localhost:2113?tls=false&password=hidden', BURST_COUNT: '9',
  });
  assert.equal(o.count, 3);
  assert.equal(o.batch, 2);
  assert.equal(o.endpoint, 'kurrentdb://localhost:2113');
  assert.equal(o.globalRead, false);
});
test('batch boundaries use actual UTF-8 data bytes, including final partial batch', () => {
  const events = [{ data: 'ä' }, { data: 'ab' }, { data: 'x' }];
  assert.deepEqual(makeBatches(events, 99, 8).map(b => b.length), [2, 1]);
  assert.deepEqual(makeBatches(events, 1, 8).map(b => b.length), [1, 1, 1]);
  assert.throws(() => makeBatches(events, 99, 3), /budget/);
});
