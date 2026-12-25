// Disposable test-only fixture. Reference is seeded over official APIs; Mongo
// fixture is inserted directly because secured Mongo writes are not implemented.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { scryptSync, randomBytes } from 'node:crypto';
import * as grpc from '@grpc/grpc-js';
import * as loader from '@grpc/proto-loader';
import { MongoClient } from 'mongodb';
import {
  KurrentDBClient,
  jsonEvent,
  START,
  END,
} from '@kurrent/kurrentdb-client';
type Credential = { username: string; password: string };
type Result = { type?: string; code?: number; events: number; fixture: number };
type Row = { name: string; result: Result };
type RawEvent = {
  event?: {
    event?: {
      stream_identifier?: { stream_name?: Buffer };
      data?: Buffer;
      stream_revision?: string | number | { toString(): string };
    };
  };
};
type StreamsClient = grpc.Client & {
  read(
    request: object,
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
  ): grpc.ClientReadableStream<RawEvent>;
};
type UsersClient = grpc.Client & {
  create(
    request: object,
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: (error: grpc.ServiceError | null) => void,
  ): void;
};
type Constructors = {
  streams: {
    Streams: new (
      address: string,
      credentials: grpc.ChannelCredentials,
      options: grpc.ChannelOptions,
    ) => StreamsClient;
  };
  users: {
    Users: new (
      address: string,
      credentials: grpc.ChannelCredentials,
      options: grpc.ChannelOptions,
    ) => UsersClient;
  };
};
const password = process.env.SECURITY_PASSWORD ?? '';
const admin = { username: 'admin', password };
const alice = { username: 'read-alice', password };
const bob = { username: 'read-bob', password };
const creds = [
  admin,
  alice,
  bob,
  undefined,
  { username: 'admin', password: 'incorrect' },
];
const opts = (credentials: Credential | undefined) => ({
  credentials,
  deadline: Date.now() + 7000,
});

const auth = (c: Credential | undefined) => {
  const m = new grpc.Metadata();

  if (c) {
    m.set(
      'authorization',
      'Basic ' + Buffer.from(`${c.username}:${c.password}`).toString('base64'),
    );
  }

  return m;
};

const pkg = (name: string): Constructors =>
  (
    grpc.loadPackageDefinition(
      loader.loadSync(`${name}.proto`, {
        keepCase: true,
        includeDirs: ['proto/Grpc'],
      }),
    ).event_store as unknown as { client: Constructors }
  ).client;

async function seedReference(sdk: KurrentDBClient, users: UsersClient) {
  for (const [login, groups] of [
    ['read-alice', ['readers']],
    ['read-bob', []],
  ] as [string, string[]][]) {
    await new Promise<void>((resolve, reject) => {
      users.create(
        { options: { login_name: login, full_name: login, password, groups } },
        auth(admin),
        { deadline: Date.now() + 7000 },
        (e) => (e ? reject(e) : resolve()),
      );
    });
  }

  await sdk.appendToStream(
    'secured-read',
    jsonEvent({ type: 'read-fixture', data: { secret: 'fixture' } }),
    opts(admin),
  );
  await sdk.setStreamMetadata(
    'secured-read',
    { acl: { readRoles: ['readers'], metaReadRoles: ['readers'] } },
    opts(admin),
  );
}

async function seedMongo() {
  const client = new MongoClient(process.env.MONGODB_URI ?? '');

  try {
    await client.connect();
    const db = client.db(process.env.MONGODB_DATABASE);

    for (const [c, groups] of [
      [admin, ['$admins']],
      [alice, ['readers']],
      [bob, []],
    ] as [Credential, string[]][]) {
      const salt = randomBytes(16);

      await db
        .collection<{
          _id: string;
          password_salt: Buffer;
          password_hash: Buffer;
          disabled: boolean;
          groups: string[];
        }>('adapter_auth_users')
        .insertOne({
          _id: c.username,
          password_salt: salt,
          password_hash: scryptSync(password, salt, 64),
          disabled: false,
          groups,
        });
    }

    await db
      .collection<{ _id: string; revision: number }>('streams')
      .insertMany([
        { _id: 'secured-read', revision: 0 },
        { _id: '$$secured-read', revision: 0 },
      ]);
    const base = {
      generation: 0,
      revision: 0,
      createdAt: new Date(),
      customMetadata: Buffer.alloc(0),
    };

    await db.collection('stream_events').insertMany([
      {
        ...base,
        streamName: 'secured-read',
        position: 0,
        eventId: '00000000-0000-4000-8000-000000000001',
        metadata: { type: 'read-fixture', 'content-type': 'application/json' },
        data: Buffer.from('{"secret":"fixture"}'),
      },
      {
        ...base,
        streamName: '$$secured-read',
        position: 1,
        eventId: '00000000-0000-4000-8000-000000000002',
        metadata: { type: '$metadata', 'content-type': 'application/json' },
        data: Buffer.from('{"$acl":{"$r":["readers"],"$mr":["readers"]}}'),
      },
    ]);
  } finally {
    await client.close();
  }
}

async function collect(url: string, reference: boolean) {
  const parsed = new URL(url);

  assert.equal(parsed.protocol, 'kurrentdb:');
  assert.equal(parsed.hostname, 'localhost');
  assert.ok(!parsed.username && !parsed.password);
  assert.equal(parsed.searchParams.get('tls'), 'true');
  const keys = [...parsed.searchParams.keys()];

  assert.deepEqual(keys.sort(), ['tls', 'tlsCaFile'].sort());
  const caFile = parsed.searchParams.get('tlsCaFile');

  assert.ok(caFile);
  const ssl = grpc.credentials.createSsl(fs.readFileSync(caFile));
  const Streams = pkg('streams').streams.Streams,
    Users = pkg('users').users.Users;
  const address = `127.0.0.1:${parsed.port}`;
  const channelOptions = { 'grpc.ssl_target_name_override': 'localhost' };
  const streams = new Streams(address, ssl, channelOptions),
    users = new Users(address, ssl, channelOptions);
  const sdk = KurrentDBClient.connectionString(url);

  try {
    if (reference) {
      await seedReference(sdk, users);
    } else {
      await seedMongo();
    }

    // A second metadata write must not erase the first stored event. Stream
    // visibility is compared below independently of authorization counts.
    if (reference) {
      await sdk.setStreamMetadata(
        'secured-read',
        {
          acl: { readRoles: ['readers'], metaReadRoles: ['readers'] },
          maxCount: 17,
        },
        opts(admin),
      );
    } else {
      const client = new MongoClient(process.env.MONGODB_URI ?? '');

      try {
        await client.connect();
        const db = client.db(process.env.MONGODB_DATABASE);

        await db
          .collection('streams')
          .updateOne({ _id: '$$secured-read' } as never, {
            $set: { revision: 1 },
          });
        await db.collection('stream_events').insertOne({
          streamName: '$$secured-read',
          generation: 0,
          revision: 1,
          position: 2,
          createdAt: new Date(),
          customMetadata: Buffer.alloc(0),
          eventId: '00000000-0000-4000-8000-000000000003',
          metadata: { type: '$metadata', 'content-type': 'application/json' },
          data: Buffer.from(
            '{"$maxCount":17,"$acl":{"$r":["readers"],"$mr":["readers"]}}',
          ),
        });
      } finally {
        await client.close();
      }
    }

    // A normal stream with two events guards against applying metastream
    // visibility to ordinary streams.
    if (reference) {
      await sdk.appendToStream(
        'secured-read',
        jsonEvent({ type: 'read-second', data: { second: true } }),
        opts(admin),
      );
    } else {
      const client = new MongoClient(process.env.MONGODB_URI ?? '');

      try {
        await client.connect();
        const db = client.db(process.env.MONGODB_DATABASE);

        await db
          .collection('streams')
          .updateOne({ _id: 'secured-read' } as never, {
            $set: { revision: 1 },
          });
        await db.collection('stream_events').insertOne({
          streamName: 'secured-read',
          generation: 0,
          revision: 1,
          position: 3,
          createdAt: new Date(),
          customMetadata: Buffer.alloc(0),
          eventId: '00000000-0000-4000-8000-000000000004',
          metadata: {
            type: 'read-second',
            'content-type': 'application/json',
          },
          data: Buffer.from('{"second":true}'),
        });
      } finally {
        await client.close();
      }
    }

    const visibility: Record<string, string[]> = {};

    for (const direction of ['forwards', 'backwards'] as const) {
      const key = `ordinary:${direction}`;

      visibility[key] = [];

      for await (const event of sdk.readStream('secured-read', {
        ...opts(admin),
        direction,
        fromRevision: direction === 'backwards' ? END : START,
        maxCount: 20,
      })) {
        if (event.event) {
          visibility[key].push(String(event.event.revision));
        }
      }
    }

    for (const direction of ['forwards', 'backwards'] as const) {
      for (const boundary of [START, END, 0n, 1n, 2n] as const) {
        const key = `${direction}:${String(boundary)}`;

        visibility[key] = [];

        try {
          for await (const event of sdk.readStream('$$secured-read', {
            ...opts(admin),
            direction,
            fromRevision: boundary,
            maxCount: 20,
          })) {
            if (event.event) {
              visibility[key].push(String(event.event.revision));
            }
          }
        } catch (e) {
          visibility[key].push(
            `error:${(e as { type?: string }).type ?? 'unknown'}`,
          );
        }
      }
    }

    for (const direction of ['forwards', 'backwards'] as const) {
      for (const boundary of ['start', 'end', '0', '1', '2'] as const) {
        for (const target of direction === 'forwards' && boundary === 'end'
          ? ['$$secured-read', 'secured-read']
          : ['$$secured-read']) {
          const key =
            target === 'secured-read'
              ? 'ordinary:grpc:forwards:end'
              : `grpc:${direction}:${boundary}`;

          visibility[key] = await new Promise<string[]>((resolve) => {
            const revisions: string[] = [];
            const call = streams.read(
              {
                options: {
                  stream: {
                    stream_identifier: {
                      stream_name: Buffer.from(target),
                    },
                    ...(boundary === 'start'
                      ? { start: {} }
                      : boundary === 'end'
                        ? { end: {} }
                        : { revision: boundary }),
                  },
                  read_direction: direction === 'backwards' ? 1 : 0,
                  count: 20,
                  no_filter: {},
                  uuid_option: { string: {} },
                },
              },
              auth(admin),
              { deadline: Date.now() + 7000 },
            );

            call.on('data', (row: RawEvent) => {
              if (row.event?.event) {
                const revision = row.event.event.stream_revision ?? 0;

                revisions.push(revision.toString());
              }
            });
            call.on('error', () => {});
            call.on('status', (status) => {
              if (status.code !== grpc.status.OK) {
                revisions.push(`error:${status.code}`);
              }

              resolve(revisions);
            });
          });
        }
      }
    }

    console.log(
      JSON.stringify({
        visibilitySide: reference ? 'reference' : 'adapter',
        visibility,
      }),
    );
    const rows: Row[] = [];

    function matchesFixture(
      target: string,
      stream: string | undefined,
      data: unknown,
    ) {
      try {
        const value: unknown =
          Buffer.isBuffer(data) || typeof data === 'string'
            ? JSON.parse(data.toString())
            : data;

        if (typeof value !== 'object' || value === null) {
          return false;
        }

        const object = value as {
          $acl?: { $r?: string[]; $mr?: string[] };
          secret?: string;
        };

        if (target === '$$secured-read') {
          return (
            stream === target &&
            object.$acl?.$r?.includes('readers') &&
            object.$acl?.$mr?.includes('readers')
          );
        }

        return stream === 'secured-read' && object.secret === 'fixture';
      } catch {
        return false;
      }
    }

    async function sdkRead(target: string, cred: Credential | undefined) {
      let events = 0,
        fixture = 0,
        type = 'ok',
        code: number | undefined;

      try {
        const iter =
          target === '$all'
            ? sdk.readAll({
                ...opts(cred),
                fromPosition: START,
                maxCount: 1000,
              })
            : sdk.readStream(target, {
                ...opts(cred),
                fromRevision: START,
                maxCount: 1,
              });

        for await (const x of iter) {
          if (x.event) {
            events++;

            if (matchesFixture(target, x.event.streamId, x.event.data)) {
              fixture++;
            }
          }
        }
      } catch (e: unknown) {
        const error = e as {
          type?: string;
          cause?: { code?: number };
          code?: number;
        };

        type = error.type || 'error';
        code = error.cause?.code ?? error.code;
      }

      return { type, events, fixture, ...(code === undefined ? {} : { code }) };
    }

    function rawRead(target: string, cred: Credential | undefined) {
      return new Promise<Result>((resolve) => {
        const targetOpts =
          target === '$all'
            ? { all: { start: {} } }
            : {
                stream: {
                  stream_identifier: { stream_name: Buffer.from(target) },
                  start: {},
                },
              };
        const call = streams.read(
          {
            options: {
              ...targetOpts,
              count: target === '$all' ? 1000 : 1,
              no_filter: {},
              uuid_option: { string: {} },
            },
          },
          auth(cred),
          { deadline: Date.now() + 7000 },
        );
        let events = 0,
          fixture = 0;

        call.on('data', (x: RawEvent) => {
          if (x.event?.event) {
            events++;
            const e = x.event.event;

            if (
              matchesFixture(
                target,
                e.stream_identifier?.stream_name?.toString(),
                e.data,
              )
            ) {
              fixture++;
            }
          }
        });
        call.on('error', () => {});
        call.on('status', (s) => resolve({ code: s.code, events, fixture }));
      });
    }

    for (const target of ['secured-read', '$$secured-read', '$all']) {
      for (let i = 0; i < creds.length; i++) {
        const name = [
          'admin',
          'group',
          'nonmember',
          'anonymous',
          'bad-password',
        ][i];

        rows.push({
          name: `sdk ${target} ${name}`,
          result: await sdkRead(target, creds[i]),
        });
        rows.push({
          name: `raw ${target} ${name}`,
          result: await rawRead(target, creds[i]),
        });
      }
    }

    return { rows, visibility };
  } finally {
    streams.close();
    users.close();
    await sdk.dispose();
  }
}

async function main() {
  assert.equal(process.env.SECURITY_DISPOSABLE, 'yes');
  assert.ok(password);
  assert.match(
    process.env.MONGODB_URI || '',
    /^mongodb:\/\/127\.0\.0\.1:\d+\/\?directConnection=true$/,
  );
  assert.match(process.env.MONGODB_DATABASE || '', /^read_tls_[a-f0-9]{16}$/);
  const reference = await collect(
    process.env.SECURITY_REFERENCE_URL ?? '',
    true,
  );
  const adapter = await collect(process.env.SECURITY_ADAPTER_URL ?? '', false);
  let failures = 0,
    inconclusive = false;

  // Guard against two empty or identically wrong responses passing the diff.
  const expectedVisibility: Record<string, string[]> = {
    'ordinary:forwards': ['0', '1'],
    'ordinary:backwards': ['1', '0'],
    'ordinary:grpc:forwards:end': ['error:2'],
    'forwards:start': ['1'],
    'forwards:end': ['1'],
    'forwards:0': ['1'],
    'forwards:1': ['1'],
    'forwards:2': [],
    'backwards:start': ['1'],
    'backwards:end': ['1'],
    'backwards:0': [],
    'backwards:1': ['1'],
    'backwards:2': ['1'],
    'grpc:forwards:start': ['1'],
    'grpc:forwards:end': ['error:2'],
    'grpc:forwards:0': ['1'],
    'grpc:forwards:1': ['1'],
    'grpc:forwards:2': [],
    'grpc:backwards:start': [],
    'grpc:backwards:end': ['1'],
    'grpc:backwards:0': [],
    'grpc:backwards:1': ['1'],
    'grpc:backwards:2': ['1'],
  };

  for (const key of Object.keys(expectedVisibility)) {
    const r = reference.visibility[key],
      a = adapter.visibility[key];
    const pass =
      JSON.stringify(r) === JSON.stringify(expectedVisibility[key]) &&
      JSON.stringify(r) === JSON.stringify(a);

    if (!pass) {
      failures++;
    }

    if (
      r.some(
        (x) => x.startsWith('error:') && !expectedVisibility[key].includes(x),
      ) ||
      a.some(
        (x) => x.startsWith('error:') && !expectedVisibility[key].includes(x),
      )
    ) {
      inconclusive = true;
    }

    console.log(
      JSON.stringify({
        name: `metadata visibility ${key}`,
        reference: r,
        adapter: a,
        pass,
      }),
    );
  }

  const visibilityFailures = failures;

  for (let i = 0; i < reference.rows.length; i++) {
    const r = reference.rows[i],
      a = adapter.rows[i];
    const raw = r.name.startsWith('raw ');
    const allowed =
      r.name.endsWith(' admin') ||
      (!r.name.includes(' $all ') && r.name.endsWith(' group'));
    const badPassword = r.name.endsWith(' bad-password');
    const expected = raw
      ? allowed
        ? 0
        : badPassword
          ? 16
          : 7
      : allowed
        ? 'ok'
        : 'access-denied';
    const valid = (x: Result) =>
      (raw ? x.code === expected : x.type === expected) &&
      (allowed ? x.fixture === 1 : x.events === 0 && x.fixture === 0);
    const unexpected = (x: Result) =>
      raw
        ? ![0, 7, 16].some((code) => code === x.code)
        : !['ok', 'access-denied'].some((type) => type === x.type) ||
          (x.code !== undefined && ![7, 16].includes(x.code));

    if (unexpected(r.result) || unexpected(a.result)) {
      inconclusive = true;
    }

    const pass = valid(r.result) && valid(a.result);

    if (!pass) {
      failures++;
    }

    console.log(
      JSON.stringify({
        name: r.name,
        expected,
        reference: r.result,
        adapter: a.result,
        pass,
      }),
    );
  }

  console.log(
    `READ TLS DIFFERENTIAL ${inconclusive ? 'INCONCLUSIVE' : failures ? 'MISMATCH' : 'PASS'} (${reference.rows.length + Object.keys(reference.visibility).length - failures}/${reference.rows.length + Object.keys(reference.visibility).length}; visibility failures ${visibilityFailures})`,
  );
  process.exitCode = inconclusive ? 2 : failures ? 1 : 0;
}

main().catch(() => {
  console.error('Read differential setup failed; see fixture prerequisites.');
  process.exitCode = 2;
});
