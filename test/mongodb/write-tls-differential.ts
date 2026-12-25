// Destructive disposable fixture: never use on existing services.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { randomUUID, randomBytes, scryptSync } from 'node:crypto';
import * as grpc from '@grpc/grpc-js';
import * as loader from '@grpc/proto-loader';
import { MongoClient } from 'mongodb';
import { KurrentDBClient, jsonEvent, START } from '@kurrent/kurrentdb-client';
import { StreamsService } from '@kurrent/kurrentdb-client/generated/kurrentdb/protocols/v1/streams_grpc_pb.js';
type Credential = { username: string; password: string };
type Result = { type?: string; code?: number; success?: boolean };
type Row = {
  name: string;
  expected: number;
  result: Result;
  before: number;
  after: number;
  unchanged: boolean;
  otherUnchanged: boolean;
  added: boolean;
  content: boolean;
};
type BatchResponse = {
  correlationId?: { string?: string };
  success?: object;
  error?: { code?: string };
};
type Request = {
  options?: { streamIdentifier: { streamName: Buffer }; any: object };
  proposedMessage?: object;
  correlationId?: { string: string };
  proposedMessages?: object[];
  isFinal?: boolean;
};
type StreamsClient = grpc.Client & {
  read(
    request: object,
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
  ): grpc.ClientReadableStream<object>;
  append(
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: (
      error: grpc.ServiceError | null,
      response?: { success?: object },
    ) => void,
  ): grpc.ClientWritableStream<Request>;
  batchAppend(
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
  ): grpc.ClientDuplexStream<Request, BatchResponse>;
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
type EventData = { marker?: string; $acl?: { $w?: string[] } };

const password = process.env.SECURITY_PASSWORD ?? '';
const admin = { username: 'admin', password };
const principals: [string, Credential | undefined, number][] = [
  ['admin', admin, 0],
  ['group', { username: 'write-alice', password }, 0],
  ['nonmember', { username: 'write-bob', password }, 7],
  ['anonymous', undefined, 7],
  ['bad-password', { username: 'admin', password: 'wrong-password' }, 16],
];
const acl = { writeRoles: ['writers'], metaWriteRoles: ['writers'] };
const wireAcl = { $acl: { $w: ['writers'], $mw: ['writers'] } };
const options = (credentials: Credential | undefined) => ({
  credentials,
  deadline: Date.now() + 10000,
});

function auth(c: Credential | undefined) {
  const m = new grpc.Metadata();

  if (c) {
    m.set(
      'authorization',
      'Basic ' + Buffer.from(`${c.username}:${c.password}`).toString('base64'),
    );
  }

  return m;
}

function packageFor(name: string): Constructors {
  return (
    grpc.loadPackageDefinition(
      loader.loadSync(`${name}.proto`, {
        includeDirs: ['proto/Grpc'],
        keepCase: false,
        longs: String,
        enums: String,
        defaults: true,
        oneofs: true,
      }),
    ).event_store as unknown as { client: Constructors }
  ).client;
}

async function seedMongo() {
  const client = new MongoClient(process.env.MONGODB_URI ?? '');

  try {
    await client.connect();
    const db = client.db(process.env.MONGODB_DATABASE);

    for (const [user, groups] of [
      [admin, ['$admins']],
      [{ username: 'write-alice', password }, ['writers']],
      [{ username: 'write-bob', password }, []],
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
          _id: user.username,
          password_salt: salt,
          password_hash: scryptSync(password, salt, 64),
          disabled: false,
          groups,
        });
    }
  } finally {
    await client.close();
  }
}

async function collect(url: string, reference: boolean): Promise<Row[]> {
  const parsed = new URL(url);

  assert.equal(parsed.protocol, 'kurrentdb:');
  assert.equal(parsed.hostname, 'localhost');
  assert.ok(!parsed.username && !parsed.password);
  assert.deepEqual(
    [...parsed.searchParams.keys()].sort(),
    ['tls', 'tlsCaFile'].sort(),
  );
  assert.equal(parsed.searchParams.get('tls'), 'true');
  const caFile = parsed.searchParams.get('tlsCaFile');

  assert.ok(caFile);
  const ssl = grpc.credentials.createSsl(fs.readFileSync(caFile));
  const channel = { 'grpc.ssl_target_name_override': 'localhost' };
  const address = `127.0.0.1:${parsed.port}`;
  const streams = new (packageFor('streams').streams.Streams)(
    address,
    ssl,
    channel,
  );
  const users = new (packageFor('users').users.Users)(address, ssl, channel);
  const sdk = KurrentDBClient.connectionString(url);

  try {
    if (reference) {
      for (const [login, groups] of [
        ['write-alice', ['writers']],
        ['write-bob', []],
      ] as [string, string[]][]) {
        await new Promise<void>((resolve, reject) =>
          users.create(
            {
              options: { loginName: login, fullName: login, password, groups },
            },
            auth(admin),
            { deadline: Date.now() + 10000 },
            (e) => (e ? reject(e) : resolve()),
          ),
        );
      }
    } else {
      await seedMongo();
    }

    for (const operation of ['delete', 'tombstone'] as const) {
      for (const [who, credential, expected] of principals) {
        const stream = `disposable-${randomUUID()}`;

        await sdk.appendToStream(
          stream,
          jsonEvent({ type: 'seed', data: { marker: stream } }),
          options(admin),
        );
        await sdk.setStreamMetadata(
          stream,
          { acl: { deleteRoles: ['writers'] } },
          options(admin),
        );
        let error: unknown;

        try {
          if (operation === 'delete') {
            await sdk.deleteStream(stream, options(credential));
          } else {
            await sdk.tombstoneStream(stream, options(credential));
          }
        } catch (e) {
          error = e;
        }

        if (expected === 0) {
          assert.equal(
            error,
            undefined,
            `${reference ? 'reference' : 'Mongo'} ${operation} ${who} must succeed`,
          );

          if (operation === 'delete') {
            await assert.rejects(
              async () => {
                for await (const _event of sdk.readStream(stream, {
                  ...options(admin),
                  maxCount: 100,
                })) {
                  /* drain */
                }
              },
              (error: unknown) =>
                (error as { type?: string })?.type === 'stream-not-found',
            );
          } else {
            let sdkEvents = 0;

            await assert.rejects(
              async () => {
                for await (const _event of sdk.readStream(stream, {
                  ...options(admin),
                  maxCount: 100,
                })) {
                  sdkEvents++;
                }
              },
              (error: unknown) =>
                (error as { type?: string })?.type === 'stream-deleted',
              `${reference ? 'reference' : 'Mongo'} SDK tombstone read`,
            );
            assert.equal(sdkEvents, 0, 'SDK must not leak events');
            const raw = await new Promise<{
              code: number;
              exception: grpc.MetadataValue[];
              streamName: grpc.MetadataValue[];
              events: number;
            }>((resolve) => {
              let events = 0;
              const call = streams.read(
                {
                  options: {
                    stream: {
                      streamIdentifier: { streamName: Buffer.from(stream) },
                      start: {},
                    },
                    readDirection: 'Forwards',
                    count: 100,
                    noFilter: {},
                    uuidOption: { string: {} },
                  },
                },
                auth(admin),
                { deadline: Date.now() + 10000 },
              );

              call.on('data', () => events++);
              call.on('error', () => {});
              call.on('status', (s) =>
                resolve({
                  code: s.code,
                  exception: s.metadata.get('exception'),
                  streamName: s.metadata.get('stream-name'),
                  events,
                }),
              );
            });

            console.log(
              'TOMBSTONE RAW',
              reference ? 'REFERENCE' : 'MONGO',
              JSON.stringify(raw),
            );
            assert.deepEqual(
              raw,
              {
                code: grpc.status.FAILED_PRECONDITION,
                exception: ['stream-deleted'],
                streamName: [stream],
                events: 0,
              },
              `${reference ? 'reference' : 'Mongo'} raw tombstone read`,
            );
            await assert.rejects(
              sdk.appendToStream(
                stream,
                jsonEvent({ type: 'after-tombstone', data: {} }),
                options(admin),
              ),
              (error: unknown) =>
                (error as { type?: string })?.type === 'stream-deleted',
            );
          }
        } else {
          assert.equal(
            (error as { type?: string })?.type,
            'access-denied',
            `${operation} ${who} must be denied`,
          );
          let count = 0;

          for await (const event of sdk.readStream(stream, {
            ...options(admin),
            maxCount: 100,
          })) {
            count++;
            assert.equal((event.event?.data as EventData)?.marker, stream);
          }

          assert.equal(count, 1, `${operation} denial must preserve the seed`);
        }

        console.log(
          `${reference ? 'REFERENCE' : 'MONGO'} ${operation} ${who} PASS`,
        );
      }
    }

    const rows: Row[] = [];

    for (const target of ['stream', 'metadata']) {
      for (const clientType of ['sdk', 'raw']) {
        for (const [who, credential, expected] of principals) {
          const stream = `write-contract-${target}-${clientType}-${who}`;

          await sdk.appendToStream(
            stream,
            jsonEvent({ type: 'seed', data: { seed: true } }),
            options(admin),
          );
          await sdk.setStreamMetadata(stream, { acl }, options(admin));
          const actualStream = target === 'metadata' ? `$$${stream}` : stream;

          async function snapshot(readTarget: string) {
            const events: { id: string; type: string; data: EventData }[] = [];

            for await (const x of sdk.readStream(readTarget, {
              ...options(admin),
              fromRevision: START,
              maxCount: 100,
            })) {
              if (x.event) {
                events.push({
                  id: x.event.id,
                  type: x.event.type,
                  data: x.event.data as EventData,
                });
              }
            }

            return events;
          }

          const before = await snapshot(actualStream);
          const otherStream = target === 'metadata' ? stream : `$$${stream}`;
          const otherBefore = await snapshot(otherStream);
          const id = randomUUID();
          const data =
            target === 'metadata' ? { ...wireAcl, marker: id } : { marker: id };
          const type = target === 'metadata' ? '$metadata' : 'contract';
          let result: Result;

          if (clientType === 'sdk') {
            try {
              if (target === 'metadata') {
                await sdk.setStreamMetadata(
                  stream,
                  { acl, marker: id },
                  options(credential),
                );
              } else {
                await sdk.appendToStream(
                  stream,
                  jsonEvent({ id, type, data }),
                  options(credential),
                );
              }

              result = { type: 'ok' };
            } catch (e: unknown) {
              const error = e as {
                type?: string;
                cause?: { code?: number };
                code?: number;
              };

              result = {
                type: error.type || 'error',
                code: error.cause?.code ?? error.code,
              };
            }
          } else {
            result = await new Promise<Result>((resolve) => {
              const call = streams.append(
                auth(credential),
                { deadline: Date.now() + 10000 },
                (e, response) =>
                  resolve({
                    code: e?.code ?? 0,
                    success: !e && !!response?.success,
                  }),
              );

              call.write({
                options: {
                  streamIdentifier: { streamName: Buffer.from(actualStream) },
                  any: {},
                },
              });
              call.write({
                proposedMessage: {
                  id: { string: id },
                  metadata: { type, 'content-type': 'application/json' },
                  data: Buffer.from(JSON.stringify(data)),
                },
              });
              call.end();
            });
          }

          const after = await snapshot(actualStream);
          const otherAfter = await snapshot(otherStream);
          const otherUnchanged =
            JSON.stringify(otherBefore) === JSON.stringify(otherAfter);
          const unchanged =
            JSON.stringify(before) === JSON.stringify(after) && otherUnchanged;
          const added =
            after.length === before.length + 1 &&
            JSON.stringify(after.slice(0, -1)) === JSON.stringify(before);
          const newEvent = after.at(-1);
          const content =
            target === 'stream'
              ? newEvent?.type === type && newEvent?.data?.marker === id
              : newEvent?.type === '$metadata' &&
                (newEvent?.data?.$acl?.$w?.includes('writers') ?? false) &&
                newEvent?.data?.marker === id;

          rows.push({
            name: `${target} ${clientType} ${who}`,
            expected,
            result,
            before: before.length,
            after: after.length,
            unchanged,
            otherUnchanged,
            added,
            content,
          });
        }
      }
    }

    const allowed = 'mongo-batch-allowed',
      denied = 'mongo-batch-denied';

    await sdk.appendToStream(
      allowed,
      jsonEvent({ type: 'seed', data: {} }),
      options(admin),
    );
    await sdk.appendToStream(
      denied,
      jsonEvent({ type: 'seed', data: {} }),
      options(admin),
    );
    await sdk.setStreamMetadata(
      allowed,
      { acl: { writeRoles: ['writers'] } },
      options(admin),
    );
    await sdk.setStreamMetadata(
      denied,
      { acl: { writeRoles: ['other'] } },
      options(admin),
    );
    const aliceUrl = url.replace(
      'kurrentdb://',
      `kurrentdb://${encodeURIComponent('write-alice')}:${encodeURIComponent(password)}@`,
    );
    const alice = KurrentDBClient.connectionString(aliceUrl);

    try {
      assert.equal(
        await (
          alice as unknown as {
            supports: (
              method: typeof StreamsService.batchAppend,
            ) => Promise<boolean>;
          }
        ).supports(StreamsService.batchAppend),
        true,
        'SDK must negotiate BatchAppend',
      );
      const bounded = <T>(p: Promise<T>): Promise<T> =>
        Promise.race([
          p,
          new Promise<never>((_, reject) => {
            const t = setTimeout(
              () => reject(Error('SDK batch deadline')),
              12000,
            );

            t.unref();
          }),
        ]);
      let deniedType;

      try {
        await bounded(
          alice.appendToStream(
            denied,
            jsonEvent({ type: 'batch', data: { marker: 'sdk-denied' } }),
          ),
        );
      } catch (e: unknown) {
        deniedType = (e as { type?: string }).type;
      }

      assert.equal(deniedType, 'access-denied');
      const success = await bounded(
        alice.appendToStream(
          allowed,
          jsonEvent({ type: 'batch', data: { marker: 'sdk-allowed' } }),
        ),
      );

      assert.equal(success.success, true);
      const ids = [randomUUID(), randomUUID(), randomUUID()];
      const raw = await new Promise<{
        responses: BatchResponse[];
        code: grpc.status;
      }>((resolve, reject) => {
        const responses: BatchResponse[] = [];
        const call = streams.batchAppend(auth(principals[1][1]), {
          deadline: Date.now() + 3000,
        });

        call.on('data', (r: BatchResponse) => responses.push(r));
        call.on('error', (e: grpc.ServiceError) => {
          if (e.code !== grpc.status.DEADLINE_EXCEEDED) {
            reject(e);
          }
        });
        call.on('status', (status) =>
          resolve({ responses, code: status.code }),
        );
        [denied, allowed, denied].forEach((name, i) =>
          call.write({
            correlationId: { string: ids[i] },
            options: {
              streamIdentifier: { streamName: Buffer.from(name) },
              any: {},
            },
            proposedMessages: [
              {
                id: { string: randomUUID() },
                metadata: { type: 'batch', 'content-type': 'application/json' },
                data: Buffer.from(JSON.stringify({ marker: `raw-${i}` })),
              },
            ],
            isFinal: true,
          }),
        );
        call.end();
      });

      assert.ok(
        [grpc.status.OK, grpc.status.DEADLINE_EXCEEDED].includes(raw.code),
      );
      assert.equal(raw.responses.length, 3);
      ids.forEach((id, i) => {
        const response = raw.responses.find(
          (r) => r.correlationId?.string === id,
        );

        assert.ok(response, 'missing correlated response');

        if (i === 1) {
          assert.ok(response.success);
        } else {
          assert.equal(response.error?.code, 'PERMISSION_DENIED');
        }
      });
      const badId = randomUUID();
      const bad = await new Promise<{
        responses: BatchResponse[];
        code: grpc.status;
      }>((resolve) => {
        const responses: BatchResponse[] = [];
        const call = streams.batchAppend(
          auth({ username: 'write-alice', password: 'wrong-password' }),
          { deadline: Date.now() + 3000 },
        );

        call.on('data', (r: BatchResponse) => responses.push(r));
        call.on('error', () => {});
        call.on('status', (status) =>
          resolve({ responses, code: status.code }),
        );
        call.write({
          correlationId: { string: badId },
          options: {
            streamIdentifier: { streamName: Buffer.from(allowed) },
            any: {},
          },
          proposedMessages: [
            {
              id: { string: randomUUID() },
              metadata: { type: 'batch', 'content-type': 'application/json' },
              data: Buffer.from('{"marker":"bad-password"}'),
            },
          ],
          isFinal: true,
        });
        call.end();
      });

      assert.equal(
        bad.code,
        grpc.status.UNAUTHENTICATED,
        'bad credentials must terminate with UNAUTHENTICATED',
      );
      assert.equal(bad.responses.length, 0);

      const markers = async (name: string) => {
        const values: string[] = [];

        for await (const x of sdk.readStream(name, {
          ...options(admin),
          fromRevision: START,
          maxCount: 100,
        })) {
          const marker = (x.event?.data as EventData | undefined)?.marker;

          if (marker) {
            values.push(marker);
          }
        }

        return values.filter(Boolean).sort();
      };

      assert.deepEqual(await markers(allowed), ['raw-1', 'sdk-allowed']);
      assert.deepEqual(await markers(denied), []);
      console.log(
        `BATCH AUTH ${reference ? 'REFERENCE' : 'MONGO'} PASS: SDK allowed/denied; 3 correlated mixed ACL groups; readback`,
      );
    } finally {
      await alice.dispose();
    }

    return rows;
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

  assert.equal(reference.length, 20);
  assert.equal(adapter.length, 20);
  let failures = 0,
    inconclusive = false;

  for (let i = 0; i < reference.length; i++) {
    const r = reference[i],
      a = adapter[i];

    assert.equal(r.name, a.name);
    const raw = r.name.includes(' raw '),
      allowed = r.expected === 0;
    const valid = (x: Row) =>
      (raw
        ? x.result.code === x.expected && (!allowed || x.result.success)
        : x.result.type === (allowed ? 'ok' : 'access-denied')) &&
      x.otherUnchanged &&
      (allowed
        ? x.content && (x.name.startsWith('metadata ') ? !x.unchanged : x.added)
        : x.unchanged);
    const unexpected = (x: Row) =>
      raw
        ? ![0, 7, 16].some((code) => code === x.result.code)
        : !['ok', 'access-denied', 'unknown'].some(
            (type) => type === x.result.type,
          ) ||
          (x.result.type === 'unknown' &&
            ![7, 16].some((code) => code === x.result.code)) ||
          (x.result.code !== undefined &&
            ![7, 16].some((code) => code === x.result.code));

    if (unexpected(r) || unexpected(a)) {
      inconclusive = true;
    }

    const pass =
      valid(r) &&
      valid(a) &&
      r.before === a.before &&
      r.after === a.after &&
      (raw
        ? r.result.code === a.result.code
        : r.result.type === a.result.type && r.result.code === a.result.code);

    if (!pass) {
      failures++;
    }

    console.log(
      JSON.stringify({
        name: r.name,
        expected: r.expected,
        reference: r,
        adapter: a,
        pass,
      }),
    );
  }

  console.log(
    `WRITE TLS DIFFERENTIAL ${inconclusive ? 'INCONCLUSIVE' : failures ? 'MISMATCH' : 'PASS'} (${20 - failures}/20)`,
  );
  process.exitCode = inconclusive ? 2 : failures ? 1 : 0;
}

void main().catch((error: unknown) => {
  if (error instanceof assert.AssertionError) {
    console.error(
      `Write differential assertion failed: ${error.message.split('\n')[0]}`,
    );
  }

  console.error(
    `Write differential setup/read failed (${error instanceof Error ? error.name : 'unknown'}); inspect fixture prerequisites.`,
  );
  process.exitCode = 2;
});
