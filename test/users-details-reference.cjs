/* eslint-disable typescript/no-require-imports, typescript/no-unsafe-member-access, typescript/no-unsafe-assignment, typescript/no-unsafe-call, typescript/no-unsafe-return -- grpc-js dynamically loads protobuf service definitions. */
'use strict';
// Probe a disposable secured 26.1.1 reference, using its real streaming RPC.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const grpc = require('@grpc/grpc-js');
const loader = require('@grpc/proto-loader');

async function main() {
  assert.equal(process.env.SECURITY_DISPOSABLE, 'yes');
  const url = new URL(process.env.SECURITY_REFERENCE_URL);

  assert.equal(url.hostname, 'localhost');
  const Users = grpc.loadPackageDefinition(
    loader.loadSync('users.proto', { includeDirs: ['proto/Grpc'] }),
  ).event_store.client.users.Users;
  // The CA path is provided by the disposable local runner.
  // eslint-disable-next-line security/detect-non-literal-fs-filename
  const ca = fs.readFileSync(url.searchParams.get('tlsCaFile'));
  const client = new Users(url.host, grpc.credentials.createSsl(ca), {
    'grpc.ssl_target_name_override': 'localhost',
  });

  const metadata = (user, password) => {
    const m = new grpc.Metadata();

    if (user) {
      m.set(
        'authorization',
        `Basic ${Buffer.from(`${user}:${password}`).toString('base64')}`,
      );
    }

    return m;
  };

  const password = process.env.SECURITY_PASSWORD;
  const admin = metadata('admin', password);
  const unary = (method, options, md) =>
    new Promise((resolve, reject) =>
      client[method]({ options }, md, { deadline: Date.now() + 5000 }, (e, r) =>
        e
          ? reject(e instanceof Error ? e : new Error('Invalid gRPC error'))
          : resolve(r),
      ),
    );
  const details = (loginName, md) =>
    new Promise((resolve) => {
      const items = [];
      const s = client.details({ options: { loginName } }, md, {
        deadline: Date.now() + 5000,
      });

      s.on('data', (x) => items.push(x));
      s.on('error', (e) => resolve({ code: e.code, items }));
      s.on('end', () => resolve({ code: 0, items }));
    });

  try {
    await unary(
      'create',
      {
        loginName: 'detail-probe',
        fullName: 'Probe',
        password,
        groups: ['readers'],
      },
      admin,
    );

    await unary('create', { loginName: 'empty-groups-probe', fullName: 'Empty', password, groups: [] }, admin);
    await unary('update', { loginName: 'empty-groups-probe', fullName: 'Updated', groups: [] }, admin);
    const emptyGroups = await details('empty-groups-probe', admin);

    assert.equal(emptyGroups.code, 0);
    assert.equal(emptyGroups.items[0].userDetails.fullName, 'Updated');
    assert.deepEqual(emptyGroups.items[0].userDetails.groups || [], []);

    const observed = {};

    for (const [label, name, md] of [
      ['admin', 'detail-probe', admin],
      ['self', 'detail-probe', metadata('detail-probe', password)],
      ['other', 'admin', metadata('detail-probe', password)],
      ['self-all', '', metadata('detail-probe', password)],
      ['all', '', admin],
      ['missing', 'no-such-user', admin],
      ['anonymous', 'detail-probe', metadata()],
    ]) {
      const result = await details(name, md);

      observed[label] = result;
      console.log(JSON.stringify({ label, ...result, now: Date.now() }));
    }

    for (const label of ['admin', 'self', 'other', 'self-all', 'all']) {
      assert.equal(observed[label].code, 0);
    }

    assert.equal(observed.missing.code, 5);
    assert.equal(observed.anonymous.code, 7);
    assert.equal(observed.admin.items.length, 1);
    assert.ok(observed.all.items.length >= 3);
    const ticks = BigInt(
      String(observed.admin.items[0].userDetails.lastUpdated.ticksSinceEpoch),
    );

    assert.ok(ticks / 10000n > BigInt(Date.now() - 60000));
    assert.ok(ticks / 10000n <= BigInt(Date.now()));

    await unary(
      'update',
      { loginName: 'detail-probe', fullName: 'Changed', groups: [] },
      admin,
    );
    const updated = await details('detail-probe', admin);

    assert.equal(updated.code, 0);
    assert.equal(updated.items[0].userDetails.fullName, 'Changed');
    assert.ok(
      BigInt(String(updated.items[0].userDetails.lastUpdated.ticksSinceEpoch)) >
        ticks,
    );
    console.log(
      JSON.stringify({ label: 'updated', ...updated, now: Date.now() }),
    );
  } finally {
    client.close();
  }
}

main().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
