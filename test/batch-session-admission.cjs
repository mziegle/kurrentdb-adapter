/* oxlint-disable typescript/no-require-imports -- These executable .cjs tests require CommonJS loading. */
'use strict';
// Real TLS gRPC against the disposable PostgreSQL-backed test server.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { randomUUID } = require('node:crypto');
const grpc = require('@grpc/grpc-js');
const loader = require('@grpc/proto-loader');

/** @typedef {{ error?: { code: number } }} AppendResponse */
/** @typedef {import('@grpc/grpc-js').ClientDuplexStream<object, AppendResponse>} AppendCall */
/** @typedef {import('@grpc/grpc-js').Client & { batchAppend: (metadata: import('@grpc/grpc-js').Metadata, options: import('@grpc/grpc-js').CallOptions) => AppendCall }} StreamsClient */
/** @typedef {{ event_store: { client: { streams: { Streams: new (address: string, credentials: import('@grpc/grpc-js').ChannelCredentials) => StreamsClient } } } }} StreamsPackage */

async function main() {
  assert.equal(process.env.SECURITY_DISPOSABLE, 'yes');
  assert.ok(process.env.SECURITY_ADAPTER_URL);
  const url = new URL(process.env.SECURITY_ADAPTER_URL);

  assert.equal(url.hostname, 'localhost');
  const definition = grpc.loadPackageDefinition(
    loader.loadSync('streams.proto', {
      keepCase: true,
      includeDirs: ['proto/Grpc'],
    }),
  );
  // The shape follows the dynamically loaded streams.proto service.
  const pkg = /** @type {StreamsPackage} */ (/** @type {unknown} */ (definition)).event_store.client.streams;
  const ca = url.searchParams.get('tlsCaFile');

  assert.ok(ca);
  const client = new pkg.Streams(
    url.host,
    // The disposable runner supplies the CA path.
    // eslint-disable-next-line security/detect-non-literal-fs-filename
    grpc.credentials.createSsl(fs.readFileSync(ca)),
  );
  const meta = new grpc.Metadata();

  meta.set(
    'authorization',
    'Basic ' +
      Buffer.from(`admin:${process.env.SECURITY_PASSWORD}`).toString('base64'),
  );
  /** @type {AppendCall[]} */
  const calls = [];

  function open(deadline = 45000) {
    const call = client.batchAppend(meta, { deadline: Date.now() + deadline });

    calls.push(call);
    /** @type {Promise<number>} */
    const terminal = new Promise((resolve) =>
      call.on('status', (s) => resolve(s.code)),
    );

    call.on('error', () => {});

    return { call, terminal };
  }

  /** @param {AppendCall} call */
  function request(call) {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error('response timeout')),
        15000,
      );

      call.once('data', /** @param {AppendResponse} r */ (r) => {
        clearTimeout(timer);

        if (r.error) {
          reject(new Error('append rejected'));
        } else {
          resolve();
        }
      });
      call.once('status', (s) => {
        clearTimeout(timer);
        reject(new Error(`status before response: ${s.code}`));
      });
      call.write({
        correlation_id: { string: randomUUID() },
        options: {
          stream_identifier: {
            stream_name: Buffer.from('admission-' + randomUUID()),
          },
          any: {},
        },
        proposed_messages: [
          {
            id: { string: randomUUID() },
            metadata: { type: 'test', 'content-type': 'application/json' },
            data: Buffer.from('{}'),
          },
        ],
        is_final: true,
      });
    });
  }

  try {
    if (process.argv[2] === '--shutdown') {
      const active = open();

      await request(active.call);
      const pid = Number(process.env.SECURITY_ADAPTER_PID);

      assert.ok(Number.isInteger(pid) && pid > 1);
      process.kill(pid, 'SIGTERM');
      const outcome = await Promise.race([
        active.terminal,
        new Promise(/** @param {(value: string) => void} resolve */ (resolve) => setTimeout(() => resolve('timeout'), 8000)),
      ]);

      assert.notEqual(
        outcome,
        'timeout',
        'shutdown must close active session',
      );
      assert.notEqual(outcome, grpc.status.OK);
      console.log('real gRPC active session shutdown PASS', outcome);

      return;
    }

    // Each response is a server-side admission barrier; no group remains pending.
    const admitted = Array.from({ length: 64 }, () => open());

    await Promise.all(admitted.map((x) => request(x.call)));
    const extra = open();
    const code = await Promise.race([
      extra.terminal,
      new Promise(/** @param {(value: string) => void} resolve */ (resolve) => setTimeout(() => resolve('timeout'), 3000)),
    ]);

    assert.equal(
      code,
      grpc.status.RESOURCE_EXHAUSTED,
      '65th active session must be rejected',
    );
    admitted[0].call.cancel();
    await admitted[0].terminal;
    await new Promise((resolve) => setTimeout(resolve, 300));
    const replacement = open();

    await request(replacement.call);
    replacement.call.end();
    assert.equal(await replacement.terminal, grpc.status.OK, 'half-closed session must finish');
    await new Promise((resolve) => setTimeout(resolve, 300));
    const expiring = open(2000);

    await request(expiring.call);
    assert.equal(await expiring.terminal, grpc.status.DEADLINE_EXCEEDED);
    await new Promise((resolve) => setTimeout(resolve, 300));
    const afterDeadline = open();

    await request(afterDeadline.call);

    for (const x of admitted) {x.call.cancel();}

    afterDeadline.call.cancel();
    await Promise.all([
      ...admitted.map((x) => x.terminal),
      afterDeadline.terminal,
    ]);
    await new Promise((resolve) => setTimeout(resolve, 300));
    const refilled = Array.from({ length: 64 }, () => open());

    await Promise.all(refilled.map((x) => request(x.call)));
    const finalExtra = open();

    assert.equal(
      await finalExtra.terminal,
      grpc.status.RESOURCE_EXHAUSTED,
      'cleanup must neither leak nor double-release permits',
    );
    console.log(
      'real gRPC session admission, half-close, cancellation and deadline recovery PASS',
    );
  } finally {
    for (const call of calls) {call.cancel();}

    client.close();
  }
}

main().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
