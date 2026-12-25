/// <reference types="node" />
/* eslint-disable typescript/no-require-imports -- Standalone CommonJS harness. */
'use strict';
const { isDeepStrictEqual } = require('node:util');
const { spawnSync } = require('node:child_process');
const NAMES = [
  'group read',
  'nonmember read',
  'user write',
  'nonmember write',
  'group metadata read',
  'nonmember metadata read',
  'nonmember metadata write',
  'admin all',
  'user all',
  'anonymous all',
  'wrong password all',
  'nonadmin create user',
  'user metadata write',
  'raw group read',
  'raw nonmember read',
  'raw nonmember metadata read',
  'raw user all',
  'raw anonymous all',
  'raw wrong password all',
  'delete outsider',
  'delete group',
  'delete admin',
  'tombstone outsider',
  'tombstone group',
  'tombstone admin',
];

/** @typedef {{name: string, expected: unknown, actual: unknown, pass: boolean}} MatrixRow */

/** @param {unknown} actual */
function classify(actual) {
  if (actual === 'ok') {
    return 'ok';
  }

  if (!actual || typeof actual !== 'object') {
    return 'error';
  }

  const outcome =
    /** @type {{code?: unknown, causeCode?: unknown, type?: unknown}} */ (
      actual
    );

  if (
    (outcome.code !== undefined && outcome.code !== 7 && outcome.code !== 16) ||
    (outcome.causeCode !== undefined &&
      outcome.causeCode !== 7 &&
      outcome.causeCode !== 16)
  ) {
    return 'error';
  }

  if (
    outcome.code === 7 ||
    outcome.code === 16 ||
    outcome.type === 'access-denied'
  ) {
    return 'denied';
  }

  return 'error';
}

/** @param {MatrixRow[]} reference @param {MatrixRow[]} adapter @param {number|null} refExit @param {number|null} adapterExit */
function matrix(reference, adapter, refExit, adapterExit) {
  /** @param {MatrixRow[]} rows */
  const valid = (rows) =>
    rows.length === NAMES.length &&
    NAMES.every((n) => rows.filter((r) => r.name === n).length === 1);
  const goodRef = valid(reference),
    goodAdapter = valid(adapter);
  const rows = NAMES.map((name) => {
    const r = goodRef ? reference.find((x) => x.name === name) : undefined;
    const a = goodAdapter ? adapter.find((x) => x.name === name) : undefined;
    const ref = r ? classify(r.actual) : 'blocked';
    const got = a ? classify(a.actual) : 'blocked';

    return {
      name,
      reference: r?.actual ?? 'blocked',
      adapter: a?.actual ?? 'blocked',
      pass: Boolean(
        r &&
        a &&
        r.pass === true &&
        a.pass === true &&
        ref !== 'error' &&
        got !== 'error' &&
        isDeepStrictEqual(r.expected, a.expected) &&
        isDeepStrictEqual(r.actual, a.actual),
      ),
    };
  });
  const inconsistent =
    (refExit === 1 && goodRef && reference.every((r) => r.pass === true)) ||
    (adapterExit === 1 && goodAdapter && adapter.every((r) => r.pass === true));
  const inconclusive =
    inconsistent ||
    !goodRef ||
    !goodAdapter ||
    (refExit !== 0 && refExit !== 1) ||
    (adapterExit !== 0 && adapterExit !== 1) ||
    rows.some(
      (r) =>
        classify(r.reference) === 'error' || classify(r.adapter) === 'error',
    );

  return { rows, exit: inconclusive ? 2 : rows.every((r) => r.pass) ? 0 : 1 };
}

/** @param {string} url */
function run(url) {
  const p = spawnSync(process.execPath, ['test/security-matrix-contract.cjs'], {
    encoding: 'utf8',
    env: { ...process.env, SECURITY_REFERENCE_URL: url },
    timeout: 120000,
  });
  /** @type {MatrixRow[]} */
  const rows = [];

  for (const line of (p.stdout || '').split('\n')) {
    try {
      /** @type {unknown} */
      const x = JSON.parse(line);

      if (
        x &&
        typeof x === 'object' &&
        'name' in x &&
        typeof x.name === 'string' &&
        NAMES.includes(x.name) &&
        'expected' in x &&
        'actual' in x &&
        'pass' in x &&
        typeof x.pass === 'boolean'
      ) {
        rows.push({
          name: x.name,
          expected: x.expected,
          actual: x.actual,
          pass: x.pass,
        });
      }
    } catch {
      /* non-JSON status */
    }
  }

  if (p.status === null || p.status === 2) {
    // Do not echo stderr: it can contain credentials or connection details.
    console.error('Contract setup/transport failure; rows may be blocked.');
  }

  return { rows, status: p.status };
}

if (require.main === module) {
  const r = run(process.env.SECURITY_REFERENCE_URL || '');
  const a = run(process.env.SECURITY_ADAPTER_URL || '');
  const result = matrix(r.rows, a.rows, r.status, a.status);

  for (const row of result.rows) {
    console.log(JSON.stringify(row));
  }

  console.log(
    result.exit === 0
      ? 'MATRIX PASS'
      : result.exit === 1
        ? 'MATRIX MISMATCH'
        : 'MATRIX INCONCLUSIVE',
  );
  process.exitCode = result.exit;
}

module.exports = { classify, matrix, NAMES };
