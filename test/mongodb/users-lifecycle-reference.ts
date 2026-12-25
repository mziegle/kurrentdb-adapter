import * as assert from 'node:assert/strict';
import * as grpc from '@grpc/grpc-js';
import {
  referenceClient,
  metadata as md,
  call as invoke,
  details as fetchDetails,
} from './users-reference-client';

(async () => {
  const client = referenceClient();
  const admin = md('admin', process.env.SECURITY_PASSWORD);
  const call = (
    method: Parameters<typeof invoke>[1],
    options: Parameters<typeof invoke>[2],
    meta = admin,
  ) => invoke(client, method, options, meta);
  const details = (name: string) => fetchDetails(client, name, admin);
  const result: Record<string, number> = {};

  try {
    result.create = await call('create', {
      loginName: 'lifecycle',
      fullName: 'Original',
      password: 'pass1',
      groups: ['writers'],
    });
    result.update = await call('update', {
      loginName: 'lifecycle',
      fullName: 'Updated',
      groups: ['readers'],
    });
    const updated = await details('lifecycle');

    assert.equal(updated.length, 1);
    assert.equal(updated[0].fullName, 'Updated');
    assert.deepEqual(updated[0].groups, ['readers']);
    result.updateMissing = await call('update', {
      loginName: 'missing',
      fullName: 'Updated',
      groups: [],
    });
    result.updateNonadmin = await call(
      'update',
      { loginName: 'lifecycle', fullName: 'Other', groups: [] },
      md('lifecycle', 'pass1'),
    );
    result.reset = await call('resetPassword', {
      loginName: 'lifecycle',
      newPassword: 'pass2',
    });
    result.resetMissing = await call('resetPassword', {
      loginName: 'missing',
      newPassword: 'pass2',
    });
    result.createChange = await call('create', {
      loginName: 'change-user',
      fullName: 'Change',
      password: 'pass1',
      groups: [],
    });
    result.changeBad = await call(
      'changePassword',
      {
        loginName: 'change-user',
        currentPassword: 'wrong',
        newPassword: 'pass3',
      },
      md('change-user', 'pass1'),
    );
    result.change = await call(
      'changePassword',
      {
        loginName: 'change-user',
        currentPassword: 'pass1',
        newPassword: 'pass3',
      },
      md('change-user', 'pass1'),
    );
    result.changeByNonadmin = await call(
      'changePassword',
      {
        loginName: 'change-user',
        currentPassword: 'pass3',
        newPassword: 'pass4',
      },
      md('lifecycle', 'pass1'),
    );
    result.changeOther = await call(
      'changePassword',
      {
        loginName: 'change-user',
        currentPassword: result.changeByNonadmin === 0 ? 'pass4' : 'pass3',
        newPassword: 'pass5',
      },
      admin,
    );
    result.delete = await call('delete', { loginName: 'lifecycle' });
    await assert.rejects(
      details('lifecycle'),
      (error) =>
        error instanceof Error &&
        'code' in error &&
        error.code === grpc.status.NOT_FOUND,
    );
    result.deleteAgain = await call('delete', { loginName: 'lifecycle' });
    console.log(JSON.stringify(result));
    assert.deepEqual(result, {
      create: 0,
      update: 0,
      updateMissing: 5,
      updateNonadmin: 7,
      reset: 0,
      resetMissing: 5,
      createChange: 0,
      changeBad: 7,
      change: 0,
      changeByNonadmin: 0,
      changeOther: 0,
      delete: 0,
      deleteAgain: 5,
    });
  } finally {
    client.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
