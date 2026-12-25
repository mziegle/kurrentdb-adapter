import * as assert from 'node:assert/strict';
import {
  referenceClient,
  metadata as md,
  call as invoke,
} from './users-reference-client';

(async () => {
  const client = referenceClient();
  const admin = md('admin', process.env.SECURITY_PASSWORD);
  const call = (
    method: Parameters<typeof invoke>[1],
    options: Parameters<typeof invoke>[2],
    meta = admin,
  ) => invoke(client, method, options, meta);
  const create = {
    loginName: 'mongo-slice-probe',
    fullName: 'Probe',
    password: 'secret',
    groups: ['writers'],
  };

  try {
    const result: Record<string, number> = {};

    result.create = await call('create', create, admin);
    result.duplicate = await call(
      'create',
      { ...create, fullName: 'Changed', password: 'other', groups: [] },
      admin,
    );
    result.nonadmin = await call(
      'create',
      { ...create, loginName: 'second' },
      md('mongo-slice-probe', 'secret'),
    );
    result.disable = await call(
      'disable',
      { loginName: create.loginName },
      admin,
    );
    result.disableAgain = await call(
      'disable',
      { loginName: create.loginName },
      admin,
    );
    result.missing = await call(
      'disable',
      { loginName: 'missing-user' },
      admin,
    );
    result.disabledActor = await call(
      'create',
      { ...create, loginName: 'third' },
      md('mongo-slice-probe', 'secret'),
    );
    result.disabledDisable = await call(
      'disable',
      { loginName: create.loginName },
      md('mongo-slice-probe', 'secret'),
    );
    result.wrongPassword = await call(
      'create',
      { ...create, loginName: 'fourth' },
      md('admin', 'wrong'),
    );
    result.missingCredential = await call(
      'create',
      { ...create, loginName: 'fifth' },
      md(),
    );
    result.enable = await call(
      'enable',
      { loginName: create.loginName },
      admin,
    );
    result.enableAgain = await call(
      'enable',
      { loginName: create.loginName },
      admin,
    );
    result.enableMissing = await call(
      'enable',
      { loginName: 'missing-user' },
      admin,
    );
    console.log(JSON.stringify(result));
    assert.equal(result.create, 0);
    assert.equal(result.disable, 0);
    assert.equal(result.disabledActor, 7);
    assert.equal(result.disabledDisable, 7);
    assert.equal(result.wrongPassword, 16);
    assert.equal(result.missingCredential, 7);
    assert.equal(result.enable, 0);
    assert.equal(result.enableAgain, 0);
    assert.equal(result.enableMissing, 5);
  } finally {
    client.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
