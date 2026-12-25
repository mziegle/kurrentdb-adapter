/// <reference types="node" />
/* eslint-disable typescript/no-require-imports -- This is a standalone CommonJS test. */
'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { classify, matrix, NAMES } = require('./security-matrix.cjs');

void test('only explicit authorization outcomes count as denial', () => {
  assert.equal(classify({ code: 12 }), 'error');
  assert.equal(classify({ code: 14, type: 'access-denied' }), 'error');
  assert.equal(classify({ code: 7 }), 'denied');
  assert.equal(classify({ code: 16 }), 'denied');
  assert.equal(classify({ code: 7, causeCode: 14 }), 'error');
  assert.equal(classify({ type: 'access-denied' }), 'denied');
  assert.equal(classify('ok'), 'ok');
  assert.equal(classify({}), 'error');
});

void test('missing or duplicate cases never pass', () => {
  const row = { name: NAMES[0], expected: 'ok', actual: 'ok', pass: true };
  const result = matrix([row, row], [], 0, 0);

  assert.equal(result.rows.length, 25);
  assert.equal(result.exit, 2);
  assert.ok(result.rows.every((r) => !r.pass));
});

void test('different denial codes remain an exact mismatch', () => {
  const reference = NAMES.map((name) => ({ name, expected: 'ok', actual: 'ok', pass: true }));
  const adapter = reference.map((row) => ({ ...row }));
  const index = NAMES.indexOf('raw anonymous all');

  reference[index] = { ...reference[index], actual: { code: 7 }, expected: 'denied' };
  adapter[index] = { ...adapter[index], actual: { code: 16 }, expected: 'denied' };
  const result = matrix(reference, adapter, 0, 0);

  assert.equal(result.exit, 1);
  assert.equal(result.rows[index].pass, false);
});
