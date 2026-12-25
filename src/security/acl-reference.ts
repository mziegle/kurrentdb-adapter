// Only execute against the disposable localhost reference started by acl-reference.py.
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as grpc from '@grpc/grpc-js';
import * as loader from '@grpc/proto-loader';
import { KurrentDBClient, jsonEvent, START } from '@kurrent/kurrentdb-client';
import { evaluateAcl, type AclAction, type AclPrincipal } from './acl';

type Credentials = { username: string; password: string };
type Case = [string, Credentials | undefined, AclPrincipal | null];

function isAccessDenied(error: unknown): boolean {
  return (
    typeof error === 'object' &&
    error !== null &&
    (('code' in error && error.code === 7) ||
      ('type' in error && error.type === 'access-denied'))
  );
}

async function main() {
  assert.equal(process.env.SECURITY_DISPOSABLE, 'yes');
  const url = new URL(process.env.SECURITY_REFERENCE_URL ?? '');

  assert.equal(url.hostname, 'localhost');
  assert.equal(url.searchParams.get('tls'), 'true');
  const password = process.env.SECURITY_PASSWORD;

  assert.ok(password);
  const definition = loader.loadSync('proto/Grpc/users.proto', {
    keepCase: true,
  });
  const service = definition['event_store.client.users.Users'];

  assert.ok(service && 'Create' in service);

  const Users = grpc.makeGenericClientConstructor(service, 'Users');
  const users = new Users(
    url.host,
    grpc.credentials.createSsl(
      fs.readFileSync(url.searchParams.get('tlsCaFile') ?? ''),
    ),
    { 'grpc.ssl_target_name_override': 'localhost' },
  );
  const client = KurrentDBClient.connectionString(url.toString());
  const admin = { username: 'admin', password };
  const alice = { username: 'acl-alice', password };
  const bob = { username: 'acl-bob', password };
  const options = (credentials: Credentials | undefined) => ({
    credentials,
    deadline: 5000,
  });
  const auth = new grpc.Metadata();

  auth.set(
    'authorization',
    'Basic ' + Buffer.from(`admin:${password}`).toString('base64'),
  );
  const create = (username: string, groups: string[]) =>
    new Promise<void>((resolve, reject) =>
      users.makeUnaryRequest(
        '/event_store.client.users.Users/Create',
        service.Create.requestSerialize,
        service.Create.responseDeserialize,
        {
          options: {
            login_name: username,
            password,
            full_name: username,
            groups,
          },
        },
        auth,
        { deadline: Date.now() + 5000 },
        (e) => (e ? reject(e) : resolve()),
      ),
    );
  const event = () => jsonEvent({ type: 'acl-contract', data: {} });

  const read = async (s: string, cred: Credentials | undefined) => {
    let found = false;

    for await (const item of client.readStream(s, {
      ...options(cred),
      fromRevision: START,
      maxCount: 1,
    })) {
      if (item.event) {
        found = true;
      }
    }

    assert.ok(found);
  };

  const check = async (
    label: string,
    stream: string,
    action: AclAction,
    _cred: Credentials | undefined,
    principal: AclPrincipal | null,
    metadata: unknown,
    fn: () => Promise<unknown>,
  ) => {
    let actual: boolean;

    try {
      await fn();
      actual = true;
    } catch (e) {
      if (!isAccessDenied(e)) {
        throw e;
      }

      actual = false;
    }

    const policy = evaluateAcl({
      stream,
      action,
      principal,
      metadata,
      defaultsKnown: true,
    });

    console.log(JSON.stringify({ label, actual, policy }));
    assert.equal(policy, actual, label);
  };

  const pa = { username: alice.username, groups: ['acl-readers'] },
    pb = { username: bob.username, groups: [] },
    pad = { username: 'admin', groups: ['$admins'] };

  try {
    await create(alice.username, ['acl-readers']);
    await create(bob.username, []);
    const secured = 'acl-secured';

    await client.appendToStream(secured, event(), options(admin));
    const raw = {
      $acl: {
        $r: 'acl-readers',
        $w: 'acl-alice',
        $mr: 'acl-readers',
        $mw: 'acl-alice',
        $d: 'acl-alice',
      },
    };

    await client.setStreamMetadata(
      secured,
      {
        acl: {
          readRoles: ['acl-readers'],
          writeRoles: ['acl-alice'],
          metaReadRoles: ['acl-readers'],
          metaWriteRoles: ['acl-alice'],
          deleteRoles: ['acl-alice'],
        },
      },
      options(admin),
    );

    for (const [label, cred, principal] of [
      ['group', alice, pa],
      ['nonmember', bob, pb],
      ['admin', admin, pad],
    ] satisfies Case[]) {
      await check(label + ' read', secured, 'read', cred, principal, raw, () =>
        read(secured, cred),
      );
      await check(
        label + ' write',
        secured,
        'write',
        cred,
        principal,
        raw,
        () => client.appendToStream(secured, event(), options(cred)),
      );
      await check(
        label + ' metaread',
        secured,
        'metaread',
        cred,
        principal,
        raw,
        () => client.getStreamMetadata(secured, options(cred)),
      );
      await check(
        label + ' metawrite',
        secured,
        'metawrite',
        cred,
        principal,
        raw,
        () =>
          client.setStreamMetadata(
            secured,
            {
              acl: {
                readRoles: ['acl-readers'],
                writeRoles: ['acl-alice'],
                metaReadRoles: ['acl-readers'],
                metaWriteRoles: ['acl-alice'],
                deleteRoles: ['acl-alice'],
              },
            },
            options(cred),
          ),
      );
    }

    const ordinary = 'acl-default';

    await client.appendToStream(ordinary, event(), options(admin));

    for (const [label, cred, principal] of [
      ['user', bob, pb],
      ['anonymous', undefined, null],
    ] satisfies Case[]) {
      await check(
        label + ' default read',
        ordinary,
        'read',
        cred,
        principal,
        {},
        () => read(ordinary, cred),
      );
      await check(
        label + ' default write',
        ordinary,
        'write',
        cred,
        principal,
        {},
        () => client.appendToStream(ordinary, event(), options(cred)),
      );
      await check(
        label + ' default metaread',
        ordinary,
        'metaread',
        cred,
        principal,
        {},
        () => client.getStreamMetadata(ordinary, options(cred)),
      );
      await check(
        label + ' default metawrite',
        ordinary,
        'metawrite',
        cred,
        principal,
        {},
        () =>
          client.setStreamMetadata(ordinary, { maxCount: 100 }, options(cred)),
      );
    }

    await client.appendToStream('$acl-system', event(), options(admin));

    for (const [label, cred, principal] of [
      ['user', bob, pb],
      ['anonymous', undefined, null],
      ['admin', admin, pad],
    ] satisfies Case[]) {
      await check(
        label + ' system read',
        '$acl-system',
        'read',
        cred,
        principal,
        {},
        () => read('$acl-system', cred),
      );
      await check(
        label + ' system write',
        '$acl-system',
        'write',
        cred,
        principal,
        {},
        () => client.appendToStream('$acl-system', event(), options(cred)),
      );
      await check(
        label + ' system metaread',
        '$acl-system',
        'metaread',
        cred,
        principal,
        {},
        () => client.getStreamMetadata('$acl-system', options(cred)),
      );
      await check(
        label + ' system metawrite',
        '$acl-system',
        'metawrite',
        cred,
        principal,
        {},
        () =>
          client.setStreamMetadata(
            '$acl-system',
            { maxCount: 100 },
            options(cred),
          ),
      );
    }

    for (const [label, cred, principal] of [
      ['alice', alice, pa],
      ['bob', bob, pb],
      ['admin', admin, pad],
    ] satisfies Case[]) {
      const stream = 'acl-delete-' + label;

      await client.appendToStream(stream, event(), options(admin));
      await client.setStreamMetadata(
        stream,
        { acl: { deleteRoles: ['acl-alice'] } },
        options(admin),
      );
      await check(
        label + ' delete',
        stream,
        'delete',
        cred,
        principal,
        { $acl: { $d: 'acl-alice' } },
        () => client.deleteStream(stream, options(cred)),
      );
    }

    for (const [label, cred, principal] of [
      ['user', bob, pb],
      ['anonymous', undefined, null],
    ] satisfies Case[]) {
      const stream = 'acl-default-delete-' + label;

      await client.appendToStream(stream, event(), options(admin));
      await check(
        label + ' default delete',
        stream,
        'delete',
        cred,
        principal,
        {},
        () => client.deleteStream(stream, options(cred)),
      );
    }

    const publicStream = 'acl-public';

    await client.appendToStream(publicStream, event(), options(admin));
    await client.setStreamMetadata(
      publicStream,
      { acl: { readRoles: ['$all'] } },
      options(admin),
    );
    await check(
      'anonymous explicit $all',
      publicStream,
      'read',
      undefined,
      null,
      { $acl: { $r: '$all' } },
      () => read(publicStream, undefined),
    );
    const configured = 'acl-configured-default';

    await client.appendToStream(configured, event(), options(admin));
    await client.appendToStream(
      '$settings',
      jsonEvent({
        type: '$settings',
        data: { $userStreamAcl: { $r: ['acl-readers'], $w: ['$admins'] } },
      }),
      options(admin),
    );
    const userDefault = { $r: ['acl-readers'], $w: ['$admins'] };

    for (const [label, cred, principal] of [
      ['group', alice, pa],
      ['nonmember', bob, pb],
    ] satisfies Case[]) {
      for (const action of ['read', 'write'] as const) {
        let actual: boolean;

        try {
          if (action === 'read') {
            await read(configured, cred);
          } else {
            await client.appendToStream(configured, event(), options(cred));
          }

          actual = true;
        } catch (e) {
          if (!isAccessDenied(e)) {
            throw e;
          }

          actual = false;
        }

        const policy = evaluateAcl({
          stream: configured,
          action,
          principal,
          metadata: {},
          defaultsKnown: true,
          userDefault,
        });

        console.log(
          JSON.stringify({
            label: `${label} configured ${action}`,
            actual,
            policy,
          }),
        );
        assert.equal(policy, actual);
      }
    }
  } finally {
    users.close();
    await client.dispose();
  }
}

main().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
