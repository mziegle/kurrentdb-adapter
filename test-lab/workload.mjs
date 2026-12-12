import { KurrentDBClient, jsonEvent, START, NO_STREAM, WrongExpectedVersionError, StreamNotFoundError, DeadlineExceededError, TimeoutError } from '@kurrent/kurrentdb-client';
import { setTimeout as sleep } from 'node:timers/promises';
import { body, eventId, checkEvent, verdict, revision, verifyCount } from './invariants.mjs';
import { random } from './config.mjs';
import { artifacts } from './artifacts.mjs';

export async function bounded(promise, ms) {
 let timer;
 try { return await Promise.race([promise, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('Operation deadline')), ms); })]); }
 finally { clearTimeout(timer); }
}
export async function workload(o, signal, metrics) {
 const journal = artifacts(o);
 const start = Date.now(); const end = start + o.durationSeconds * 1000;
 const client = KurrentDBClient.connectionString('esdb://toxiproxy:2113?tls=false&keepAliveInterval=1000&keepAliveTimeout=1000');
 const streams = Array.from({ length: o.parameters.streams }, (_, index) => ({ index, name: `lab-${o.clientId}-${o.runId}-${index}`, ackEnd: -1, attemptedEnd: -1, fenced: false }));
 const m = { complete: false, verified: false, anomalies: 0, unknown: 0, rejected: 0, reads: 0, ackEvents: 0, batches: 0, readErrors: 0, errorsOutsideChaos: 0, subscriptionEvents: 0, subscriptionDuplicates: 0, subscriptionReconnects: 0, burstRequestedEvents: 0, burstAcknowledgedEvents: 0 };
 let halted = false; let budgetHit = false; let sub; let observerStop = false; let checkpoint = -1n;
 const report = () => ({ ...m, elapsedSeconds: (Date.now() - start) / 1000 });
 let progressPending = false; let lastProgress = 0;
 const progress = () => {
  if (!process.connected || progressPending || Date.now() - lastProgress < 250) return;
  progressPending = true; lastProgress = Date.now();
  process.send({ type: 'progress', metrics: report() }, () => { progressPending = false; });
 };
 const log = r => { journal.log(r); progress(); };
 async function append(stream, count) {
  if (m.batches >= o.maxBatches) { budgetHit = true; return; }
  const from = stream.ackEnd + 1; const to = from + count - 1;
  m.batches++; stream.attemptedEnd = to;
  const events = Array.from({ length: count }, (_, n) => jsonEvent({ id: eventId(o, stream.index, from + n), type: 'SoakEvent', data: body(o, stream.index, from + n) }));
  const bytes = Buffer.byteLength(JSON.stringify(events));
  if (bytes > 1048576) throw new Error('Serialized append exceeds 1 MiB');
  log({ kind: 'attempt', batch: m.batches, streamIndex: stream.index, from, to, bytes });
  const before = Date.now();
  try {
   const ack = await bounded(client.appendToStream(stream.name, events, { streamState: from === 0 ? NO_STREAM : BigInt(from - 1), deadline: o.timeoutMs }), o.timeoutMs + 500);
   if (revision(ack.nextExpectedRevision) !== BigInt(to)) { m.anomalies++; metrics.mismatches++; }
   stream.ackEnd = to; m.ackEvents += count;
   metrics.add('events', 'confirmed', count); metrics.add('appends', 'confirmed'); metrics.bytes += bytes;
   log({ kind: 'ack', streamIndex: stream.index, from, to, revision: String(ack.nextExpectedRevision) });
  } catch (error) {
   const rejected = error instanceof WrongExpectedVersionError;
   stream.fenced = true; halted = true;
   if (rejected) { m.rejected++; m.anomalies++; metrics.add('events', 'rejected', count); metrics.add('appends', 'rejected'); }
   else { m.unknown++; metrics.add('events', 'unknown', count); metrics.add('appends', 'unknown'); }
   // Never retry an append after an uncertain result, and never call it rollback.
   log({ kind: rejected ? 'rejected' : 'unknown', streamIndex: stream.index, from, to });
  } finally { metrics.observe((Date.now() - before) / 1000); }
 }
 async function read(stream, final = false) {
  let ordinal = 0;
  for await (const resolved of client.readStream(stream.name, { fromRevision: START, maxCount: final ? stream.attemptedEnd + 2 : 32, deadline: o.timeoutMs })) {
   const valid = checkEvent(resolved.event, o, stream, ordinal);
   if (!valid) { m.anomalies++; metrics.mismatches++; log({ kind: 'mismatch', streamIndex: stream.index, ordinal }); }
   ordinal++;
   if (final && valid) metrics.add('events', 'verified');
  }
  if (final && ordinal < stream.ackEnd + 1) { m.anomalies++; metrics.mismatches++; log({ kind: 'missing-ack', streamIndex: stream.index, ackEnd: stream.ackEnd, readCount: ordinal }); }
  if (final && !verifyCount(ordinal, stream)) { m.anomalies++; metrics.mismatches++; }
  m.reads++; return ordinal;
 }
 async function observe() {
  while (!observerStop) {
   try {
    sub = client.subscribeToStream(streams[0].name, { fromRevision: checkpoint < 0n ? START : checkpoint });
    // Periodic reconnect proves the exclusive numeric subscription cursor path.
    const reconnect = setTimeout(() => sub.unsubscribe(), 3000);
    try {
     for await (const resolved of sub) {
      const event = resolved.event; const rev = revision(event.revision);
      if (rev <= checkpoint) { m.subscriptionDuplicates++; continue; }
      if (rev !== checkpoint + 1n || !checkEvent(event, o, streams[0], Number(rev))) { m.anomalies++; metrics.mismatches++; }
      checkpoint = rev; m.subscriptionEvents++;
      if (event.created instanceof Date) metrics.lag = Math.max(0, (Date.now() - event.created.getTime()) / 1000);
      log({ kind: 'checkpoint', streamIndex: 0, revision: String(checkpoint) });
     }
    } finally { clearTimeout(reconnect); await sub.unsubscribe(); }
   } catch { log({ kind: 'subscription-disconnected', checkpoint: String(checkpoint) }); }
   m.subscriptionReconnects++;
   if (!observerStop) await sleep(250);
  }
 }
 let observer;
 try {
  log({ kind: 'metadata', profileVersion: 1, runtime: process.version, sdk: '1.1.1', build: process.env.LAB_BUILD_REVISION ?? 'unrecorded', options: o, startedAt: new Date(start).toISOString(), limitations: ['single-node MongoDB; not HA', 'synthetic JSON payload', 'no adapter restart/election/disk faults'] });
  for (const stream of streams) { if (signal.aborted || halted) break; await append(stream, 1); }
  if (o.name === 'subscriptions' && !halted) observer = observe();
  await Promise.all(Array.from({ length: o.parameters.concurrency }, async (_, lane) => {
   const rng = random(o.seed + lane); const owned = streams.filter(s => s.index % o.parameters.concurrency === lane); let cursor = 0; let burstRemaining = 0; let nextBurst = 0;
   while (!signal.aborted && !halted && !budgetHit && Date.now() < end) {
    const stream = owned[cursor++ % owned.length];
    if (o.name === 'burst' && Date.now() >= nextBurst && !burstRemaining) { burstRemaining = Math.floor(o.parameters.burstEvents / o.parameters.concurrency) + Number(lane < o.parameters.burstEvents % o.parameters.concurrency); nextBurst = Date.now() + o.parameters.burstEveryMs; m.burstRequestedEvents += burstRemaining; log({ kind: 'burst-start', lane, events: burstRemaining }); }
    if (burstRemaining || rng() * 100 >= o.parameters.readPercent) {
     const count = burstRemaining ? Math.min(burstRemaining, o.parameters.batchEvents) : o.parameters.batchEvents;
     const beforeAck = stream.ackEnd; await append(stream, count);
     if (burstRemaining && stream.ackEnd === beforeAck + count) { burstRemaining = Math.max(0, burstRemaining - count); m.burstAcknowledgedEvents += count; }
    } else {
     try { await read(stream); }
     catch { m.readErrors++; m.errorsOutsideChaos++; metrics.readErrors++; log({ kind: 'read-error', streamIndex: stream.index }); }
    }
    await sleep(o.parameters.pauseMs);
   }
  }));
  // Network faults can outlive a worker's first unknown; allow a finite recovery
  // window before final readback. Explicit stop skips the idle wait, not draining.
  while (!signal.aborted && Date.now() < end) await sleep(100);
  // Producers have settled: keep the observer alive until the final ACK prefix
  // arrives or the finite catch-up window expires. Lag alone is not corruption.
  let subscriptionCaughtUp = true;
  if (observer) {
   const catchupEnd = Date.now() + o.timeoutMs + 2000;
   const target = BigInt(streams[0].ackEnd);
   while (checkpoint < target && Date.now() < catchupEnd) await sleep(20);
   subscriptionCaughtUp = checkpoint >= target;
   if (!subscriptionCaughtUp) log({ kind: 'subscription-catchup-unconfirmed', phase: 'subscription-catchup', streamIndex: 0, errorClass: 'Deadline' });
  }
  observerStop = true; if (sub) await bounded(sub.unsubscribe(), o.timeoutMs + 2000); if (observer) await bounded(observer, o.timeoutMs + 2000);
  let readbackConfirmed = true;
  for (const stream of streams) {
   if (stream.attemptedEnd < 0) continue;
   try { await read(stream, true); }
   catch (error) {
    readbackConfirmed = false; m.readErrors++; metrics.readErrors++;
    const missingAck = error instanceof StreamNotFoundError && stream.ackEnd >= 0;
    if (missingAck) { m.anomalies++; metrics.mismatches++; }
    const errorClass = error instanceof StreamNotFoundError ? 'StreamNotFoundError' : error instanceof DeadlineExceededError || error instanceof TimeoutError ? 'Deadline' : 'ReadError';
    log({ kind: missingAck ? 'missing-ack-stream' : 'readback-unconfirmed', phase: 'final-readback', streamIndex: stream.index, errorClass });
   }
  }
  m.verified = readbackConfirmed;
  m.complete = subscriptionCaughtUp && !signal.aborted && !budgetHit && streams.every(s => s.ackEnd >= 0) && m.burstRequestedEvents === m.burstAcknowledgedEvents;
  if (o.name === 'subscriptions') {
   log({ kind: 'subscription-final', checkpoint: String(checkpoint), acknowledged: streams[0].ackEnd });
  }
 } catch { log({ kind: 'harness-or-verification-error' }); }
 finally {
  observerStop = true;
  try { if (sub) await bounded(sub.unsubscribe(), 2000); await bounded(client.dispose(), 5000); }
  catch { m.complete = false; log({ kind: 'client-cleanup-unconfirmed' }); }
 }
 const result = { ...report(), verdict: verdict(m), stopped: signal.aborted, streams, checkpoint: String(checkpoint), artifacts: `${o.clientId}/${o.runId}`, finishedAt: new Date().toISOString() };
 journal.finish(result); return result;
}
