'use strict';
const { test } = process.getBuiltinModule('node:test');
const assert = process.getBuiltinModule('node:assert/strict');
const { createFixtureNames, validateAdapterEndpoint } = /** @type {typeof import('./security-matrix-fixtures.cjs')} */ (module.require('./security-matrix-fixtures.cjs'));

void test('every run gets unique high-entropy stream and user names', () => {
  const a = createFixtureNames();
  const b = createFixtureNames();

  assert.match(a.prefix, /^security-matrix-[0-9a-f]{32}$/);
  assert.notEqual(a.prefix, b.prefix);

  for (const key of /** @type {const} */ (['secured', 'delete', 'deleteAdmin', 'tombstone', 'tombstoneAdmin', 'alice', 'bob', 'forbidden', 'readers'])) {
    assert.ok(a[key].startsWith(a.prefix + '-'), key);
    assert.notEqual(a[key], b[key]);
  }

  assert.equal(new Set(Object.values(a)).size, Object.values(a).length);

  for (const old of ['contract-secured', 'contract-delete', 'contract-delete-admin', 'contract-tombstone', 'contract-tombstone-admin']) {
    assert.ok(!Object.values(a).includes(old));
  }
});

void test('contract uses generated targets for destructive operations', () => {
  const source = process.getBuiltinModule('node:fs').readFileSync(process.getBuiltinModule('node:path').join(__dirname, 'security-matrix-contract.cjs'), 'utf8');

  assert.doesNotMatch(source, /contract-(?:secured|delete|tombstone)/);
  assert.match(source, /const target = names\[operation\]/);
  assert.match(source, /const adminTarget = names\[`\$\{operation\}Admin`\]/);
});

void test('untrusted supplied prefixes cannot select existing fixtures', () => {
  for (const prefix of ['', 'contract', 'security-matrix-00000000000000000000000000000000', '$all', '../bad']) {
    assert.throws(() => createFixtureNames(prefix));
  }
});

void test('adapter fixture endpoint must match loopback TLS listener and CA', () => {
  const good = 'kurrentdb://localhost:12345?tls=true&tlsCaFile=%2Ftmp%2Fca.crt';

  assert.doesNotThrow(() => validateAdapterEndpoint(good, '127.0.0.1:12345', '/tmp/ca.crt'));

  for (const bad of [good.replace('localhost', 'example.com'), good.replace('12345', '12346'), good.replace('tls=true', 'tls=false'), good + '&tls=false', good.replace('ca.crt', 'other.crt'), good + '&foo=bar']) {
    assert.throws(() => validateAdapterEndpoint(bad, '127.0.0.1:12345', '/tmp/ca.crt'));
  }
});
