'use strict';
const assert = require('node:assert/strict');
const { test } = require('node:test');
const {
  check,
  jestCases,
  nodeCases,
  reports,
} = require('./check-test-matrix.cjs');
const key = 'read > visible';
const file = 'test/streams.e2e-spec.ts';
const row = { ancestorTitles: ['read'], title: 'visible', status: 'passed' };
const report = (...rows) => ({
  success: true,
  testResults: [{ name: file, assertionResults: rows }],
});

test('requires exact case paths, not just totals', () => {
  const expected = { [file]: [key] };

  check(expected, jestCases(report(row)));
  assert.throws(() => check(expected, {}), /missing/);
  assert.throws(
    () =>
      check(expected, jestCases(report({ ...row, ancestorTitles: ['wrong'] }))),
    /missing/,
  );
  assert.throws(
    () => check(expected, jestCases(report(row, row))),
    /duplicate/,
  );
  assert.throws(
    () =>
      check(expected, jestCases(report(row, { ...row, title: 'unexpected' }))),
    /extra/,
  );
  assert.throws(
    () => jestCases(report({ ...row, status: 'pending' })),
    /pending/,
  );
  assert.throws(() => jestCases({ success: false }), /failed/);
});

test('node skips require a specific exception; unexpected passes also change the inventory', () => {
  const expected = { cli: ['passed: read', 'skipped: live'] };

  check(expected, { cli: nodeCases('✔ read (1.2ms)\n﹣ live (0.1ms) # SKIP') });
  assert.throws(
    () =>
      check(expected, { cli: nodeCases('﹣ read (1ms) # SKIP\n✔ live (1ms)') }),
    /missing/,
  );
});

test('reports checks each Node run, including suites and truncated summaries', () => {
  const run =
    '✔ read (1ms)\nℹ tests 1\nℹ suites 0\nℹ pass 1\nℹ fail 0\nℹ cancelled 0\nℹ skipped 0\nℹ todo 0\nℹ duration_ms 2\n';
  const suite =
    '✔ group (2ms)\n' +
    run.replace('suites 0', 'suites 1').replace('✔ read', '✔ write');
  const parse = (last) =>
    reports('.', (file) => {
      if (file.endsWith('.json')) return JSON.stringify(report(row));
      return file === 'posttest.log' ? run + last : run + suite;
    });
  assert.deepEqual(parse(suite).node.posttest, [
    'passed: read',
    'passed: group',
    'passed: write',
  ]);
  for (const invalid of [
    suite.split('ℹ fail')[0],
    suite.replace('ℹ todo 0', 'ℹ todo 1'),
    suite.replace('ℹ suites 1', 'ℹ suites 0'),
  ]) {
    assert.throws(() => parse(invalid), /incomplete Node report: posttest/);
  }
});
