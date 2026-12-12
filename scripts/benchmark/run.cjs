'use strict';
const { performance } = require('node:perf_hooks');
const { randomUUID, createHash } = require('node:crypto');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { KurrentDBClient, jsonEvent, NO_STREAM, START, FORWARDS,
  WrongExpectedVersionError, StreamNotFoundError } = require('@kurrent/kurrentdb-client');
const { makeBatches } = require('./config.cjs');
const { GlobalReadGuard } = require('./global-read-guard.cjs');

async function bounded(promise, ms) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error('Operation deadline exceeded')), ms);
    })]);
  } finally { clearTimeout(timer); }
}
function fingerprint() {
  const hash = createHash('sha256');
  for (const name of ['burst.cjs', 'run.cjs', 'config.cjs', 'global-read-guard.cjs']) {
    hash.update(name);
    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Fixed companion source files, not user input.
    hash.update(readFileSync(join(__dirname, name)));
  }
  return hash.digest('hex');
}
async function consume(read, deadlineMs, visit) {
  const start = performance.now(), iterator = read[Symbol.asyncIterator]();
  try {
    while (true) {
      const remaining = deadlineMs - (performance.now() - start);
      if (remaining <= 0) throw new Error('Read deadline exceeded');
      const item = await bounded(iterator.next(), remaining);
      if (item.done) break;
      if (item.value.event) visit(item.value.event);
    }
  } finally {
    // Cancel the official SDK read, including on limit/deadline failure.
    if (read.cancel) await bounded(read.cancel(), deadlineMs);
  }
}
async function run(o, suppliedClient) {
  const stream = `${o.prefix}-${randomUUID()}`, payload = 'x'.repeat(o.payloadBytes);
  const r = {
    schemaVersion: 1, startedAt: new Date().toISOString(), node: process.version,
    sdkVersion: require('@kurrent/kurrentdb-client/package.json').version,
    harnessSha256: fingerprint(), target: o.target, endpoint: o.endpoint, stream,
    configuration: { count: o.count, byteBudget: o.byteBudget, batchLimit: o.batch,
      payloadStringBytes: o.payloadBytes, deadlineMs: o.deadlineMs, maxReadEvents: o.maxReadEvents,
      concurrency: 1, streams: 1, preGenerated: true, globalRead: o.globalRead,
      expectedRevisionOption: 'streamState', batchBytes: 'UTF-8 JSON data only; no envelope/wire overhead' },
    attemptedAppendCalls: 0, ackedAppendCalls: 0, attemptedEvents: 0, ackedEvents: 0,
    unknownEvents: 0, ackRevisionMismatches: 0, errors: [], ok: false,
  };
  const client = suppliedClient ?? KurrentDBClient.connectionString(o.url);
  let events = [], attempted = 0;
  try {
    const warmStart = performance.now(), warmStream = `${stream}-warmup`;
    const warm = [0, 1].map(step => jsonEvent({ type: 'burst-warmup', data: { step } }));
    await bounded(client.appendToStream(warmStream, [warm[0]], { streamState: NO_STREAM, deadline: o.deadlineMs }), o.deadlineMs);
    await bounded(client.appendToStream(warmStream, [warm[1]], { streamState: 0n, deadline: o.deadlineMs }), o.deadlineMs);
    const rejectedIds = [];
    r.expectedRevisionNegativeControl = {};
    for (const [name, state] of [['noStreamRejected', NO_STREAM], ['staleRejected', 0n]]) {
      const sentinel = jsonEvent({ type: 'must-not-persist', data: {} });
      rejectedIds.push(sentinel.id);
      let rejected = false;
      try { await bounded(client.appendToStream(warmStream, [sentinel], { streamState: state, deadline: o.deadlineMs }), o.deadlineMs); }
      catch (error) { if (!(error instanceof WrongExpectedVersionError)) throw error; rejected = true; }
      r.expectedRevisionNegativeControl[name] = rejected;
      if (!rejected) throw new Error('Expected revision was not enforced');
    }
    let warmCount = 0;
    await consume(client.readStream(warmStream, { fromRevision: START, maxCount: 4, deadline: o.deadlineMs }), o.deadlineMs, event => {
      if (event.id !== warm[warmCount]?.id || rejectedIds.includes(event.id)) throw new Error('Warmup readback mismatch');
      warmCount++;
    });
    if (warmCount !== 2) throw new Error('Warmup readback incomplete');
    r.warmupMs = performance.now() - warmStart;
    const gen = performance.now();
    events = Array.from({ length: o.count }, (_, step) => jsonEvent({ id: randomUUID(), type: 'burst-call', data: { step, payload } }));
    const batches = makeBatches(events, o.batch, o.byteBudget);
    const byteSizes = batches.map(chunk => chunk.reduce((sum, e) => sum + Buffer.byteLength(JSON.stringify(e.data)), 0));
    r.batchSummary = { count: batches.length, dataBytes: byteSizes.reduce((a,b) => a+b, 0),
      maxDataBytes: byteSizes.reduce((a,b) => Math.max(a,b), 0), lastDataBytes: byteSizes.at(-1),
      firstEvents: batches[0].length, lastEvents: batches.at(-1).length };
    r.preGenerationMs = performance.now() - gen;
    const latencies = [], start = performance.now();
    let revision = NO_STREAM;
    for (const chunk of batches) {
      r.attemptedAppendCalls++; r.attemptedEvents += chunk.length; attempted += chunk.length;
      const t = performance.now();
      try {
        const ack = await bounded(client.appendToStream(stream, chunk, { streamState: revision, deadline: o.deadlineMs }), o.deadlineMs);
        if (!ack.success) throw new Error('Unsuccessful append');
        latencies.push(performance.now() - t);
        r.ackedAppendCalls++; r.ackedEvents += chunk.length;
        if (BigInt(ack.nextExpectedRevision) !== BigInt(r.ackedEvents - 1)) {
          r.ackRevisionMismatches++;
          throw new Error('ACK revision mismatch');
        }
        revision = ack.nextExpectedRevision;
      } catch {
        // No retry: a deadline/error is not proof of rollback. Reconcile only an observed snapshot.
        r.unknownEvents = attempted - r.ackedEvents;
        r.errors.push('Append failed or outcome uncertain; no retry attempted');
        break;
      }
    }
    r.ackWallMs = performance.now() - start;
    r.ackedEventsPerSecond = r.ackedEvents / (r.ackWallMs / 1000);
    latencies.sort((a,b) => a-b);
    const q = p => latencies[Math.floor((latencies.length - 1) * p)] ?? null;
    r.appendAckLatency = { samples: latencies.length, p50Ms: q(.5), p95Ms: q(.95), p99Ms: q(.99) };
    const readStart = performance.now(), seen = new Set(), guard = new GlobalReadGuard();
    r.readback = { events: 0, mismatches: 0, positionViolations: 0, duplicateIds: 0, ok: false };
    let next = 0;
    try {
      while (true) {
        let n = 0;
        await consume(client.readStream(stream, { fromRevision: BigInt(next), direction: FORWARDS,
          maxCount: Math.min(1000, o.maxReadEvents - next), deadline: o.deadlineMs }),
        o.deadlineMs - (performance.now() - readStart), event => {
          if (++n + next >= o.maxReadEvents) throw new Error('Stream read limit exceeded');
          const i = r.readback.events++, expected = events[i];
          if (event.id !== expected?.id || event.streamId !== stream || BigInt(event.revision) !== BigInt(i) ||
              event.type !== 'burst-call' || event.data?.step !== i || event.data?.payload !== payload) r.readback.mismatches++;
          guard.accept(event, true); seen.add(event.id);
        });
        next += n;
        if (n < 1000) break;
      }
    } catch (error) { if (!(error instanceof StreamNotFoundError) || r.ackedEvents) throw error; }
    r.readback.positionViolations = guard.positionViolations;
    r.readback.duplicateIds = guard.targetDuplicateIds;
    r.readback.ok = next === o.count && !r.readback.mismatches && !guard.positionViolations && !guard.targetDuplicateIds;
    r.streamReadbackMs = performance.now() - readStart;
    r.reconciliation = { ackedObserved: 0, unknownObserved: 0, unknownNotObserved: 0, snapshotOnly: true };
    for (let i = 0; i < attempted; i++) {
      const present = seen.has(events[i].id);
      if (i < r.ackedEvents) r.reconciliation.ackedObserved += Number(present);
      else if (present) r.reconciliation.unknownObserved++;
      else r.reconciliation.unknownNotObserved++;
    }
    if (o.globalRead) r.globalReadback = await readGlobal(client, o, stream, events);
    r.ok = r.ackedEvents === o.count && !r.errors.length && !r.unknownEvents &&
      !r.ackRevisionMismatches && r.readback.ok && (!o.globalRead || r.globalReadback.ok);
  } catch {
    // Never persist SDK messages/stacks: they may contain connection credentials or payloads.
    r.errors.push('Setup, readback or validation failed'); r.ok = false;
  } finally {
    try { await bounded(client.dispose(), o.deadlineMs); r.disposed = true; }
    catch { r.disposed = false; r.ok = false; r.errors.push('Client cleanup unconfirmed'); }
    r.finishedAt = new Date().toISOString();
  }
  return r;
}
async function readGlobal(client, o, stream, events) {
  const start = performance.now(), guard = new GlobalReadGuard();
  let from = START, scanned = 0, targets = 0, mismatches = 0;
  while (true) {
    guard.beginPage();
    let n = 0, accepted = 0;
    await consume(client.readAll({ fromPosition: from, direction: FORWARDS,
      maxCount: 1000, deadline: o.deadlineMs }), o.deadlineMs - (performance.now() - start), event => {
      n++;
      if (++scanned > o.maxReadEvents) throw new Error('Global read limit exceeded');
      if (!guard.accept(event, event.streamId === stream)) return;
      accepted++; from = { commit: BigInt(event.position.commit), prepare: BigInt(event.position.prepare) };
      if (event.streamId === stream) {
        const i = targets++, expected = events[i];
        if (event.id !== expected?.id || BigInt(event.revision) !== BigInt(i) ||
            event.type !== 'burst-call' || event.data?.step !== i || event.data?.payload !== expected?.data.payload) mismatches++;
      }
    });
    if (n < 1000 || accepted === 0) break;
  }
  return { scanned, events: targets, mismatches, positionViolations: guard.positionViolations,
    targetDuplicateIds: guard.targetDuplicateIds, pageOverlaps: guard.overlaps, durationMs: performance.now() - start,
    ok: targets === events.length && !mismatches && !guard.positionViolations && !guard.targetDuplicateIds };
}
module.exports = { run, bounded };
