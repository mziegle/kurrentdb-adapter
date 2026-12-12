'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { GlobalReadGuard } = require('./global-read-guard.cjs');
const e = (id, n) => ({ id, position: { commit: BigInt(n), prepare: BigInt(n) } });
const cases = [
  ['inclusive overlap', [[e('a',1),e('b',2)],[e('b',2),e('c',3)]], [3,1,0,0]],
  ['same-page duplicate', [[e('a',1),e('a',1)]], [2,0,1,1]],
  ['different IDs same position', [[e('a',1),e('b',1)]], [2,0,1,0]],
  ['different ID boundary', [[e('a',1)],[e('b',1)]], [2,0,1,0]],
  ['duplicate after overlap', [[e('a',1),e('b',2)],[e('b',2),e('b',2),e('c',3)]], [4,1,1,1]],
  ['backwards position', [[e('a',2),e('b',1)]], [2,0,1,0]],
  ['duplicate ID new position', [[e('a',1),e('a',2)]], [2,0,0,1]],
];
for (const [name, pages, expected] of cases) test(name, () => {
  const guard = new GlobalReadGuard();
  let accepted = 0;
  for (const page of pages) {
    guard.beginPage();
    for (const event of page) if (guard.accept(event, true)) accepted++;
  }
  assert.deepEqual([accepted, guard.overlaps, guard.positionViolations, guard.targetDuplicateIds], expected);
});
