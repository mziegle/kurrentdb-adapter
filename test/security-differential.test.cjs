/* eslint-disable typescript/no-require-imports -- This is a standalone CommonJS test. */
'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const {
  verdict,
  classify,
  checkedUrl,
} = require('./security-differential.cjs');
const {
  parseConnectionString,
} = require('@kurrent/kurrentdb-client/dist/Client/parseConnectionString');
const { spawnSync } = require('node:child_process');

test('rejects duplicate TLS options which the SDK applies last', () => {
  const url =
    'kurrentdb://localhost:2113?tls=true&tlsCaFile=/etc/ssl/certs/ca-certificates.crt&TLS=false';

  assert.equal(parseConnectionString(url).tls, false);
  const result = spawnSync(
    process.execPath,
    ['test/security-differential.cjs'],
    {
      env: {
        ...process.env,
        SECURITY_DISPOSABLE: 'yes',
        SECURITY_REFERENCE_URL: url,
        SECURITY_ADAPTER_URL: url,
        SECURITY_USER: 'admin',
        SECURITY_PASSWORD: 'secret',
        SECURITY_INVALID_PASSWORD: 'wrong',
      },
      encoding: 'utf8',
      timeout: 15000,
    },
  );

  assert.equal(result.status, 2);
  assert.doesNotMatch(result.stdout + result.stderr, /secret|wrong/);
});

test('SDK-parsed TLS configuration is constrained and duplicates rejected', () => {
  const base = 'kurrentdb://localhost:2113?tls=true&tlsCaFile=/tmp/a';
  const safe =
    'kurrentdb://localhost:2113?T-L_S=true&TLS_CA_FILE=/tmp/a&TLS_VERIFY_CERT=true';

  assert.equal(checkedUrl(safe), safe);
  assert.equal(parseConnectionString(safe).tls, true);
  assert.equal(parseConnectionString(safe).tlsCAFile, '/tmp/a');

  for (const suffix of [
    '&t_l-s=false',
    '&TLS_CA_FILE=/tmp/b',
    '&tlsVerifyCert=true&TLS_VERIFY_CERT=false',
    '&userCertFile=/tmp/cert',
    '&unknown=secret',
  ]) {
    assert.throws(() => checkedUrl(base + suffix));
  }

  assert.throws(() =>
    checkedUrl('kurrentdb://user:secret@localhost?tls=true&tlsCaFile=/tmp/a'),
  );
  assert.throws(() =>
    checkedUrl(
      'kurrentdb://localhost?tls=true&tlsCaFile=/tmp/a&tlsVerifyCert=false',
    ),
  );
});

test('only authentication failures count as rejection', () => {
  assert.equal(classify({ code: 16 }), 'denied');
  assert.equal(classify({ code: 7 }), 'denied');
  assert.equal(classify({ code: 14 }), 'error');
});

test('a discrepancy fails rather than declaring adapter secure', () => {
  assert.equal(
    verdict(
      { valid: 'ok', invalid: 'denied', anonymous: 'denied' },
      { valid: 'ok', invalid: 'ok', anonymous: 'ok' },
    ),
    false,
  );
  assert.equal(
    verdict(
      { valid: 'ok', invalid: 'denied', anonymous: 'denied' },
      { valid: 'ok', invalid: 'denied', anonymous: 'denied' },
    ),
    true,
  );
  assert.equal(
    verdict(
      { valid: 'ok', invalid: 'error', anonymous: 'denied' },
      { valid: 'ok', invalid: 'error', anonymous: 'denied' },
    ),
    false,
  );
});
