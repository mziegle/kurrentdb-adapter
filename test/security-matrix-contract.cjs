/// <reference types="node" />
/* eslint-disable typescript/no-require-imports, typescript/no-unsafe-member-access, typescript/no-unsafe-assignment, typescript/no-unsafe-call, typescript/no-unsafe-return -- Standalone CommonJS harness; grpc-js loads service types dynamically from protobuf. */
'use strict';

// Executable contract for a fresh, disposable secured reference only.
for (const n of ['DEBUG', 'NODE_DEBUG', 'GRPC_TRACE', 'GRPC_VERBOSITY']) {
  delete process.env[n];
}

const assert = require('node:assert/strict');
const fs = require('node:fs');
const grpc = require('@grpc/grpc-js');
const loader = require('@grpc/proto-loader');
const {
  KurrentDBClient,
  jsonEvent,
  START,
} = require('@kurrent/kurrentdb-client');
const { checkedUrl } = require('./security-differential.cjs');
const { createFixtureNames } = require('./security-matrix-fixtures.cjs');

let fixtureStage = 'initialization';

async function main() {
  assert.equal(process.env.SECURITY_DISPOSABLE, 'yes');
  const url = checkedUrl(process.env.SECURITY_REFERENCE_URL || '');

  if (typeof url !== 'string') {
    throw new TypeError('Expected TLS URL string');
  }

  const parsed = new URL(url);

  assert.equal(
    parsed.hostname,
    'localhost',
    'reference contract requires localhost',
  );
  const password = process.env.SECURITY_PASSWORD;

  assert.ok(password);
  const users = grpc.loadPackageDefinition(
    loader.loadSync('proto/Grpc/users.proto', { keepCase: true }),
  ).event_store.client.users.Users;
  const caFile = parsed.searchParams.get('tlsCaFile');

  assert.ok(caFile);
  // The trusted operator explicitly supplies the CA path for this disposable test.
  // eslint-disable-next-line security/detect-non-literal-fs-filename
  const tlsCredentials = grpc.credentials.createSsl(fs.readFileSync(caFile));
  const rpc = new users(parsed.host, tlsCredentials, {
    'grpc.ssl_target_name_override': 'localhost',
  });
  const Streams = grpc.loadPackageDefinition(
    loader.loadSync('streams.proto', {
      keepCase: true,
      includeDirs: ['proto/Grpc'],
    }),
  ).event_store.client.streams.Streams;
  const streams = new Streams(parsed.host, tlsCredentials, {
    'grpc.ssl_target_name_override': 'localhost',
  });
  const sdk = KurrentDBClient.connectionString([url]);
  const names = createFixtureNames();
  const admin = { username: 'admin', password };
  const alice = { username: names.alice, password };
  const bob = { username: names.bob, password };
  const options = (credentials) => ({
    credentials,
    deadline: new Date(Date.now() + 5000),
  });

  const auth = (c) => {
    const m = new grpc.Metadata();

    if (c) {
      m.set(
        'authorization',
        'Basic ' +
          Buffer.from(`${c.username}:${c.password}`).toString('base64'),
      );
    }

    return m;
  };

  const call = (method, body, cred) =>
    new Promise((resolve, reject) =>
      rpc[method](body, auth(cred), { deadline: Date.now() + 5000 }, (e, r) => {
        if (e) {
          reject(e instanceof Error ? e : new Error('Invalid gRPC error'));
        } else {
          resolve(r);
        }
      }),
    );
  const create = (username, groups) =>
    call(
      'create',
      {
        options: {
          login_name: username,
          password,
          full_name: username,
          groups,
        },
      },
      admin,
    );

  const read = async (client, stream, cred) => {
    let found = false;

    for await (const event of client.readStream(stream, {
      ...options(cred),
      fromRevision: START,
      maxCount: 1,
    })) {
      assert.ok(event.event);
      found = true;
    }

    assert.ok(found, 'fixture event missing');
  };

  const all = async (cred) => {
    for await (const event of sdk.readAll({
      ...options(cred),
      fromPosition: START,
      maxCount: 1,
    })) {
      assert.ok(event.event);
    }
  };

  const allWithFixture = async () => {
    let found = false;

    for await (const resolved of sdk.readAll({
      ...options(admin),
      fromPosition: START,
      maxCount: 1000,
    })) {
      if (
        resolved.event?.streamId === names.secured &&
        resolved.event.type === 'security-contract'
      ) {
        found = true;
        break;
      }
    }

    assert.ok(found, 'seeded event missing from $all');
  };

  const event = () =>
    jsonEvent({ type: 'security-contract', data: { fixture: true } });
  const rawRead = (name, cred) =>
    new Promise((resolve, reject) => {
      const target = name
        ? {
            stream: {
              stream_identifier: { stream_name: Buffer.from(name) },
              start: {},
            },
          }
        : { all: { start: {} } };
      const stream = streams.read(
        {
          options: {
            ...target,
            count: 1,
            no_filter: {},
            uuid_option: { string: {} },
          },
        },
        auth(cred),
        { deadline: Date.now() + 5000 },
      );
      let received = false;

      stream.on('data', (data) => {
        if (data.event) {
          received = true;
        }
      });
      stream.on('error', reject);
      stream.on('end', () =>
        received ? resolve() : reject(new Error('No event returned')),
      );
    });
  /** @type {Array<{name: string, expected: string, actual: 'ok' | {code?: number, causeCode?: number, type?: string}}>} */
  const cases = [];

  async function check(name, expected, fn) {
    let actual = 'ok';

    try {
      await fn();
    } catch (e) {
      actual = {
        code: e.code,
        type: e.type,
        causeCode: e.cause?.code,
        message: e.message,
      };
    }

    cases.push({ name, expected, actual });
  }

  try {
    fixtureStage = 'create-alice';
    await create(alice.username, [names.readers]);
    fixtureStage = 'create-bob';
    await create(bob.username, []);
    fixtureStage = 'append-fixture';
    await sdk.appendToStream(names.secured, event(), options(admin));
    fixtureStage = 'set-acl';
    await sdk.setStreamMetadata(
      names.secured,
      {
        acl: {
          readRoles: [names.readers],
          writeRoles: [names.alice],
          metaReadRoles: [names.readers],
          metaWriteRoles: [names.alice],
        },
      },
      options(admin),
    );
    await check('group read', 'ok', () => read(sdk, names.secured, alice));
    await check('nonmember read', 'denied', () =>
      read(sdk, names.secured, bob),
    );
    await check('user write', 'ok', () =>
      sdk.appendToStream(names.secured, event(), options(alice)),
    );
    await check('nonmember write', 'denied', () =>
      sdk.appendToStream(names.secured, event(), options(bob)),
    );
    await check('group metadata read', 'ok', async () => {
      const result = await sdk.getStreamMetadata(
        names.secured,
        options(alice),
      );

      assert.deepEqual(result.metadata.acl.readRoles, [names.readers]);
    });
    await check('nonmember metadata read', 'denied', () =>
      sdk.getStreamMetadata(names.secured, options(bob)),
    );
    await check('nonmember metadata write', 'denied', () =>
      sdk.setStreamMetadata(names.secured, { maxCount: 99 }, options(bob)),
    );
    await check('admin all', 'ok', allWithFixture);
    await check('user all', 'denied', () => all(alice));
    await check('anonymous all', 'denied', () => all(undefined));
    await check('wrong password all', 'denied', () =>
      all({ username: 'admin', password: 'invalid-contract-password' }),
    );
    await check('nonadmin create user', 'denied', () =>
      call(
        'create',
        {
          options: {
            login_name: names.forbidden,
            password,
            full_name: 'forbidden',
            groups: [],
          },
        },
        bob,
      ),
    );
    await check('user metadata write', 'ok', () =>
      sdk.setStreamMetadata(
        names.secured,
        {
          acl: {
            readRoles: [names.readers],
            writeRoles: [names.alice],
            metaReadRoles: [names.readers],
            metaWriteRoles: [names.alice],
          },
        },
        options(alice),
      ),
    );
    await check('raw group read', 'ok', () =>
      rawRead(names.secured, alice),
    );
    await check('raw nonmember read', 'denied', () =>
      rawRead(names.secured, bob),
    );
    await check('raw nonmember metadata read', 'denied', () =>
      rawRead(`$$${names.secured}`, bob),
    );
    await check('raw user all', 'denied', () => rawRead(null, alice));
    await check('raw anonymous all', 'denied', () => rawRead(null, undefined));
    await check('raw wrong password all', 'denied', () =>
      rawRead(null, {
        username: 'admin',
        password: 'invalid-contract-password',
      }),
    );

    for (const operation of /** @type {const} */ (['delete', 'tombstone'])) {
      const target = names[operation];
      const adminTarget = names[`${operation}Admin`];
      /** @param {string} name @param {{username: string, password: string}} cred */
      const mutate = (name, cred) =>
        operation === 'delete'
          ? sdk.deleteStream(name, options(cred))
          : sdk.tombstoneStream(name, options(cred));

      for (const name of [target, adminTarget]) {
        await sdk.appendToStream(name, event(), options(admin));
        await sdk.setStreamMetadata(
          name,
          { acl: { deleteRoles: [names.readers] } },
          options(admin),
        );
      }

      await check(`${operation} outsider`, 'denied', () => mutate(target, bob));
      await read(sdk, target, admin);
      await check(`${operation} group`, 'ok', () => mutate(target, alice));
      await check(`${operation} admin`, 'ok', () => mutate(adminTarget, admin));
    }

    const withCode = new Map([
      ['delete outsider', 7],
      ['tombstone outsider', 7],
      ['nonmember write', 7],
      ['nonmember metadata write', 7],
      ['nonadmin create user', 7],
      ['raw nonmember read', 7],
      ['raw nonmember metadata read', 7],
      ['raw user all', 7],
      ['raw anonymous all', 7],
      ['raw wrong password all', 16],
    ]);
    let failed = false;

    for (const c of cases) {
      const want =
        c.expected === 'ok'
          ? 'ok'
          : withCode.has(c.name)
            ? {
                code: withCode.get(c.name),
                ...((c.name.startsWith('nonmember ') &&
                  c.name.endsWith('write')) ||
                c.name.endsWith(' outsider')
                  ? { type: 'access-denied' }
                  : {}),
              }
            : { type: 'access-denied' };
      const got =
        c.actual === 'ok'
          ? 'ok'
          : Object.fromEntries(
              Object.entries(c.actual).filter(
                ([k, v]) =>
                  (k === 'code' ||
                    k === 'type' ||
                    (k === 'causeCode' && ![7, 16].includes(v))) &&
                  v !== undefined,
              ),
            );

      try {
        assert.deepEqual(got, want);
      } catch {
        failed = true;
      }

      console.log(
        JSON.stringify({
          name: c.name,
          expected: want,
          actual: got,
          pass: require('node:util').isDeepStrictEqual(got, want),
        }),
      );
    }

    console.log(failed ? 'REFERENCE FAIL' : 'REFERENCE PASS');

    if (failed) {
      process.exitCode = cases.some(
        (c) =>
          c.actual !== 'ok' &&
          ((c.actual.code !== undefined && ![7, 16].includes(c.actual.code)) ||
            (c.actual.causeCode !== undefined &&
              ![7, 16].includes(c.actual.causeCode)) ||
            (c.actual.code === undefined && c.actual.type !== 'access-denied')),
      )
        ? 2
        : 1;
    }
  } finally {
    streams.close();
    rpc.close();
    await sdk.dispose();
  }
}

main().catch((e) => {
  console.error(
    `Reference setup failed (${fixtureStage}):`,
    typeof e.code === 'number' ? e.code : 'setup-error',
    e.type || '',
  );
  process.exitCode = 2;
});
