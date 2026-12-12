'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { NO_STREAM, WrongExpectedVersionError } = require('@kurrent/kurrentdb-client');
const { run, bounded } = require('./run.cjs');
const { parseOptions } = require('./config.cjs');

function fixture(fail = false) {
  const streams = new Map(), calls = [];
  let disposed = false, writes = 0;
  const client = {
    async appendToStream(stream, events, options) {
      calls.push({ stream, events, options });
      const existing = streams.get(stream) ?? [];
      if ((options.streamState === NO_STREAM && existing.length) ||
          (options.streamState !== NO_STREAM && options.streamState !== BigInt(existing.length - 1))) {
        throw new WrongExpectedVersionError(undefined, { streamName: stream, expected: options.streamState, current: BigInt(existing.length - 1) });
      }
      streams.set(stream, [...existing, ...events]);
      if (!stream.endsWith('-warmup') && fail && ++writes === 2) throw new Error('secret connection text');
      return { success: true, nextExpectedRevision: BigInt(existing.length + events.length - 1) };
    },
    readStream(stream, { fromRevision = 0n, maxCount }) {
      if (fromRevision === 'start') fromRevision = 0n;
      const events = (streams.get(stream) ?? []).slice(Number(fromRevision), Number(fromRevision) + maxCount);
      async function* read() {
        for (let i = 0; i < events.length; i++) yield { event: {
          ...events[i], streamId: stream, revision: BigInt(fromRevision) + BigInt(i),
          position: { commit: BigInt(fromRevision) + BigInt(i), prepare: BigInt(fromRevision) + BigInt(i) },
        } };
      }
      return read();
    },
    async dispose() { disposed = true; },
  };
  return { client, calls, disposed: () => disposed };
}
const options = () => parseOptions(['--url', 'kurrentdb://localhost?tls=false', '--count', '5', '--batch', '2']);
test('chains NO_STREAM and numeric streamState, verifies data and awaits disposal', async () => {
  const f = fixture();
  const result = await run(options(), f.client);
  assert.equal(result.ok, true);
  assert.equal(f.disposed(), true);
  const writes = f.calls.filter(c => !c.stream.endsWith('-warmup'));
  assert.deepEqual(writes.map(c => c.options.streamState), [NO_STREAM, 1n, 3n]);
  assert.equal(result.readback.events, 5);
  assert.equal(result.expectedRevisionNegativeControl.noStreamRejected, true);
  assert.equal(result.expectedRevisionNegativeControl.staleRejected, true);
  assert.equal(JSON.stringify(result).includes('secret'), false);
});
test('uncertain append stops writes, reconciles observed IDs without retry or claiming rollback', async () => {
  const f = fixture(true);
  const result = await run(options(), f.client);
  assert.equal(result.ok, false);
  assert.equal(result.ackedEvents, 2);
  assert.equal(result.unknownEvents, 2);
  assert.equal(result.reconciliation.unknownObserved, 2);
  assert.equal(result.attemptedAppendCalls, 2);
  assert.equal(result.readback.events, 4);
  assert.equal(f.disposed(), true);
  assert.equal(JSON.stringify(result).includes('secret'), false);
});
test('local deadline rejects a non-settling operation without retrying it', async () => {
  await assert.rejects(bounded(new Promise(() => {}), 5), /deadline/);
});
test('cleanup rejection remains a failed result', async () => {
  const f = fixture();
  f.client.dispose = async () => { throw new Error('secret cleanup'); };
  const result = await run(options(), f.client);
  assert.equal(result.ok, false);
  assert.equal(result.disposed, false);
  assert.equal(JSON.stringify(result).includes('secret'), false);
});
