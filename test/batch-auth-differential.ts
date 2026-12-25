// Disposable TLS-only real-client differential. Never run on production databases.
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import { randomUUID } from 'node:crypto';
import { spawnSync } from 'node:child_process';
import * as grpc from '@grpc/grpc-js';
import * as loader from '@grpc/proto-loader';
import { KurrentDBClient, jsonEvent, START } from '@kurrent/kurrentdb-client';
import * as securityDifferential from './security-differential.cjs';
import { StreamsService } from '@kurrent/kurrentdb-client/generated/kurrentdb/protocols/v1/streams_grpc_pb';

const { checkedUrl } = securityDifferential as {
  checkedUrl: (url: string) => string;
};

type Credential = { username: string; password: string };
type RawResponse = {
  correlation_id?: { string?: string };
  error?: {
    code: number;
    message: string;
    details: { type_url: string; value?: Buffer };
  };
  success?: object;
};
type BatchRequest = {
  correlation_id: { string: string };
  options: { stream_identifier: { stream_name: Buffer }; any: object };
  proposed_messages: {
    id: { string: string };
    metadata: Record<string, string>;
    data: Buffer;
  }[];
  is_final: boolean;
};
type StreamsClient = grpc.Client & {
  batchAppend: (
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
  ) => grpc.ClientDuplexStream<BatchRequest, RawResponse>;
};
type UsersClient = grpc.Client & {
  create: (
    request: {
      options: {
        login_name: string;
        password: string;
        full_name: string;
        groups: string[];
      };
    },
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: (error: grpc.ServiceError | null, response: unknown) => void,
  ) => grpc.ClientUnaryCall;
};
type Normalized = {
  code?: number;
  message?: string;
  details?: { type_url: string; value?: Buffer };
  success?: boolean;
};
type Result = { terminalStatus: { code: number }; raw: Normalized[] };

function errorInfo(e: unknown): {
  type?: string;
  code?: number;
  causeCode?: number;
  message?: string;
} {
  if (!(e instanceof Error)) {
    throw e;
  }

  const detail = e as Error & {
    type?: string;
    code?: number;
    cause?: { code?: number };
  };

  return {
    type: detail.type,
    code: detail.code,
    causeCode: detail.cause?.code,
    message: detail.message,
  };
}

async function run(urlString: string) {
  assert.equal(process.env.SECURITY_DISPOSABLE, 'yes');
  const url = new URL(checkedUrl(urlString));

  assert.equal(url.hostname, 'localhost');
  const ca = url.searchParams.get('tlsCaFile');

  assert.ok(ca);
  // The runner supplies a private disposable CA path after strict URL validation.
  // eslint-disable-next-line security/detect-non-literal-fs-filename
  const credentials = grpc.credentials.createSsl(fs.readFileSync(ca));
  const loaded = grpc.loadPackageDefinition(
    loader.loadSync('streams.proto', {
      keepCase: true,
      includeDirs: ['proto/Grpc'],
    }),
  ) as unknown as {
    event_store: {
      client: {
        streams: {
          Streams: new (
            address: string,
            credentials: grpc.ChannelCredentials,
          ) => StreamsClient;
        };
      };
    };
  };
  const userPackage = grpc.loadPackageDefinition(
    loader.loadSync('proto/Grpc/users.proto', { keepCase: true }),
  ) as unknown as {
    event_store: {
      client: {
        users: {
          Users: new (
            address: string,
            credentials: grpc.ChannelCredentials,
          ) => UsersClient;
        };
      };
    };
  };
  const streams = new loaded.event_store.client.streams.Streams(
    url.host,
    credentials,
  );
  const users = new userPackage.event_store.client.users.Users(
    url.host,
    credentials,
  );
  const sdk = KurrentDBClient.connectionString([
    urlString,
  ] as unknown as TemplateStringsArray);
  const password = process.env.SECURITY_PASSWORD;

  assert.ok(password);
  const admin = { username: 'admin', password };
  const alice = { username: 'batch-alice', password };
  const aliceSdk = KurrentDBClient.connectionString([
    urlString.replace(
      'kurrentdb://',
      `kurrentdb://${encodeURIComponent(alice.username)}:${encodeURIComponent(password)}@`,
    ),
  ] as unknown as TemplateStringsArray);

  const auth = (c: Credential) => {
    const m = new grpc.Metadata();

    m.set(
      'authorization',
      'Basic ' + Buffer.from(`${c.username}:${c.password}`).toString('base64'),
    );

    return m;
  };

  const opts = (c: Credential) => ({
    credentials: c,
    deadline: new Date(Date.now() + 7000) as unknown as number,
  });
  const event = (value: string) =>
    jsonEvent({
      type: 'batch-auth',
      data: { value, payload: 'x'.repeat(800) },
    });
  const bounded = <T>(p: Promise<T>): Promise<T> =>
    Promise.race([
      p,
      new Promise<never>((_, reject) => {
        const t = setTimeout(() => reject(new Error('SDK timeout')), 12000);

        t.unref();
      }),
    ]);
  const create = () =>
    new Promise<void>((resolve, reject) => {
      users.create(
        {
          options: {
            login_name: alice.username,
            password,
            full_name: 'batch-alice',
            groups: ['batch-writers'],
          },
        },
        auth(admin),
        { deadline: Date.now() + 7000 },
        (e) => (e ? reject(e) : resolve()),
      );
    });

  const read = async (name: string) => {
    const values: string[] = [];

    try {
      for await (const r of sdk.readStream(name, {
        ...opts(admin),
        fromRevision: START,
        maxCount: 100,
      })) {
        const data: unknown = r.event?.data;

        assert.ok(
          data &&
            typeof data === 'object' &&
            'value' in data &&
            typeof data.value === 'string',
        );
        values.push(data.value);
      }
    } catch (e) {
      if (errorInfo(e).type !== 'stream-not-found') {
        console.error(
          'read failed',
          name,
          errorInfo(e).type,
          errorInfo(e).code,
        );
        throw e;
      }
    }

    return values;
  };

  try {
    await create();
    assert.equal(
      await (
        aliceSdk as unknown as {
          supports: (
            method: typeof StreamsService.batchAppend,
          ) => Promise<boolean>;
        }
      ).supports(StreamsService.batchAppend),
      true,
      'SDK must select BatchAppend',
    );
    const allowed = 'batch-auth-allowed';
    const denied = 'batch-auth-denied';

    await sdk.setStreamMetadata(
      allowed,
      { acl: { writeRoles: ['batch-writers'] } },
      opts(admin),
    );
    await sdk.setStreamMetadata(
      denied,
      { acl: { writeRoles: ['other'] } },
      opts(admin),
    );

    const sdkResult = async (name: string, value: string) => {
      try {
        const result = await bounded(
          aliceSdk.appendToStream(
            name,
            [event(value), event(value + '-second')],
            {
              deadline: new Date(Date.now() + 7000) as unknown as number,
              batchAppendSize: 1200,
            },
          ),
        );

        return {
          success: result.success,
          revision: String(result.nextExpectedRevision),
        };
      } catch (e) {
        return errorInfo(e);
      }
    };

    const sdkDenied = await sdkResult(denied, 'sdk-denied');
    const sdkAllowed = await sdkResult(allowed, 'sdk-allowed');

    assert.ok('type' in sdkDenied);
    assert.equal(sdkDenied.type, 'access-denied');
    assert.deepEqual(sdkAllowed, { success: true, revision: '1' });
    const ids = [randomUUID(), randomUUID(), randomUUID()];
    const raw = await new Promise<{
      responses: RawResponse[];
      status: { code: number };
    }>((resolve) => {
      const call = streams.batchAppend(auth(alice), {
        deadline: Date.now() + 3000,
      });
      const responses: RawResponse[] = [];

      call.on('data', (r: RawResponse) => responses.push(r));
      call.on('status', (s) =>
        resolve({ responses, status: { code: s.code } }),
      );
      call.on('error', () => {});
      [denied, allowed, denied].forEach((name, i) =>
        call.write({
          correlation_id: { string: ids[i] },
          options: {
            stream_identifier: { stream_name: Buffer.from(name) },
            any: {},
          },
          proposed_messages: [
            {
              id: { string: randomUUID() },
              metadata: {
                type: 'batch-auth',
                'content-type': 'application/json',
              },
              data: Buffer.from(JSON.stringify({ value: `raw-${i}` })),
            },
          ],
          is_final: true,
        }),
      );
      call.end();
    });

    assert.equal(raw.responses.length, 3);
    const normalized: Normalized[] = ids.map((id) => {
      const r = raw.responses.find((x) => x.correlation_id?.string === id);

      assert.ok(r, 'missing correlation');

      return r.error
        ? {
            code: r.error.code,
            message: r.error.message,
            details: r.error.details,
          }
        : { success: !!r.success };
    });

    assert.deepEqual(
      normalized.map((r) => r.code ?? (r.success ? 'ok' : 'missing')),
      [7, 'ok', 7],
    );

    for (const r of [normalized[0], normalized[2]]) {
      assert.ok(r.details);
      assert.equal(r.message, 'AccessDenied');
      assert.equal(
        r.details.type_url,
        'type.googleapis.com/event_store.client.AccessDenied',
      );
    }

    const allowedEvents = await read(allowed),
      deniedEvents = await read(denied);

    assert.deepEqual(allowedEvents, [
      'sdk-allowed',
      'sdk-allowed-second',
      'raw-1',
    ]);
    assert.deepEqual(deniedEvents, []);

    return {
      sdkDenied,
      sdkAllowed,
      raw: normalized,
      terminalStatus: raw.status,
      allowedEvents,
      deniedEvents,
    };
  } finally {
    streams.close();
    users.close();
    await aliceSdk.dispose();
    await sdk.dispose();
  }
}

if (process.argv[2] === '--child') {
  assert.ok(process.env.BATCH_TARGET);
  run(process.env.BATCH_TARGET)
    .then((r) => console.log(JSON.stringify(r)))
    .catch((e) => {
      console.error(
        'Batch differential failed:',
        e instanceof Error ? e.stack : e,
      );
      process.exitCode = 2;
    });
} else {
  const results: Result[] = [];

  for (const [label, url] of [
    ['reference', process.env.SECURITY_REFERENCE_URL],
    ['adapter', process.env.SECURITY_ADAPTER_URL],
  ]) {
    const child = spawnSync(
      process.execPath,
      ['-r', 'ts-node/register', __filename, '--child'],
      {
        env: { ...process.env, BATCH_TARGET: url },
        encoding: 'utf8',
        timeout: 90000,
      },
    );

    if (child.status !== 0) {
      console.error(`${label} failed`, child.stderr);
      process.exit(2);
    }

    const line = child.stdout.trim().split('\n').at(-1);

    assert.ok(line);
    const result = JSON.parse(line) as Result;

    console.log(JSON.stringify({ label, result }));
    results.push(result);
  }

  // Check the independently observed reference behavior explicitly, before
  // comparing results, so a change in both servers cannot silently pass.
  const lifecycleAndPresence = (result: Result) => ({
    terminalCode: result.terminalStatus.code,
    deniedValuePresence: [result.raw[0], result.raw[2]].map(
      (r) => r.details !== undefined && Object.hasOwn(r.details, 'value'),
    ),
  });
  const expected = {
    terminalCode: grpc.status.DEADLINE_EXCEEDED,
    deniedValuePresence: [false, false],
  };

  try {
    assert.deepEqual(lifecycleAndPresence(results[0]), expected);
  } catch (error) {
    console.error(
      'REFERENCE CONTRACT CHANGED',
      error instanceof Error ? error.message : error,
    );
    process.exit(2);
  }

  try {
    assert.deepEqual(lifecycleAndPresence(results[1]), {
      ...expected,
      terminalCode: grpc.status.OK,
    });
  } catch (error) {
    console.error(
      'BATCH LIFECYCLE/PRESENCE MISMATCH',
      error instanceof Error ? error.message : error,
    );
    process.exitCode = 1;
  }

  // Half-close is an intentional compatibility difference: the adapter drains
  // and finishes while the reference waits until the client deadline.
  const comparable = (result: Result) => ({
    ...result,
    terminalStatus: undefined,
  });

  if (
    JSON.stringify(comparable(results[0])) !==
    JSON.stringify(comparable(results[1]))
  ) {
    console.error('BATCH DIFFERENTIAL MISMATCH');
    process.exitCode = 1;
  } else {
    console.log('BATCH DIFFERENTIAL PASS');
  }
}
