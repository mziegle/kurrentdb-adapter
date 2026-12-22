import {
  KurrentDBClient,
  jsonEvent,
  START,
  NO_STREAM,
  WrongExpectedVersionError,
  StreamNotFoundError,
  DeadlineExceededError,
  TimeoutError,
} from '@kurrent/kurrentdb-client';
import * as sdk from '@kurrent/kurrentdb-client';
import { setTimeout as sleep } from 'node:timers/promises';
import {
  body,
  eventId,
  checkEvent,
  verdict,
  revision,
  verifyCount,
} from './invariants.js';
import { random } from './config.js';
import { artifacts } from './artifacts.js';

import type { Metrics } from './metrics.js';
import type { ProfileParameters } from './config.js';

export type WorkloadOptions = {
  clientId: string;
  runId: string;
  name: string;
  durationSeconds: number;
  timeoutMs: number;
  seed: number;
  maxBatches: number;
  logBudgetBytes: number;
  parameters: ProfileParameters;
};
type Burst = { lane: number; remaining: number; pending: number; startedAt: number };
type Stream = {
  index: number;
  name: string;
  ackEnd: number;
  observedEnd: number;
  attemptedEnd: number;
  fenced: boolean;
  pending: {
    from: number;
    to: number;
    batch: number;
    burst: Burst | null;
  } | null;
  inFlight: number;
  retryAt: number;
  backoffMs: number;
};
const diagnosticNames = new Set([
  'Error',
  'TypeError',
  'RangeError',
  ...Object.keys(sdk).filter((name) => name.endsWith('Error')),
]);

// No messages, event data, arbitrary error properties or remote targets.
export function errorDiagnostic(error: unknown) {
  const value: {
    constructor?: { name?: string };
    name?: string;
    code?: number;
  } = error && typeof error === 'object' ? error : {};
  const name = value.constructor?.name;
  const errorType =
    typeof name === 'string' && /^[A-Za-z][A-Za-z0-9]{0,63}$/.test(name)
      ? name
      : 'Error';

  return {
    errorType,
    ...(typeof value.name === 'string' && diagnosticNames.has(value.name)
      ? { errorName: value.name }
      : {}),
    ...(typeof value.code === 'number' &&
    Number.isInteger(value.code) &&
    value.code >= 0 &&
    value.code <= 16
      ? { errorCode: value.code }
      : {}),
  };
}

export async function bounded<T>(promise: Promise<T>, ms: number) {
  let timer;

  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error('Operation deadline')), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

export function createWorkerClient() {
  return KurrentDBClient.connectionString(
    'kurrentdb://toxiproxy:2113?tls=false&keepAliveInterval=1000&keepAliveTimeout=1000',
  );
}

export async function workload(
  o: WorkloadOptions,
  signal: AbortSignal,
  metrics: Metrics,
  connect: () =>
    | Promise<KurrentDBClient>
    | KurrentDBClient = createWorkerClient,
) {
  const client = await connect();
  const journal = artifacts(o);
  const start = Date.now();
  const end = start + o.durationSeconds * 1000;
  const streams: Stream[] = Array.from(
    { length: o.parameters.streams },
    (_, index) => ({
      index,
      name: `lab-${o.clientId}-${o.runId}-${index}`,
      ackEnd: -1,
      observedEnd: -1,
      attemptedEnd: -1,
      fenced: false,
      pending: null,
      inFlight: 0,
      retryAt: 0,
      backoffMs: 100,
    }),
  );
  const m = {
    complete: false,
    verified: false,
    anomalies: 0,
    unknown: 0,
    resolvedPresent: 0,
    resolvedAbsent: 0,
    recoveryConflicts: 0,
    reconciliationReads: 0,
    rejected: 0,
    reads: 0,
    ackEvents: 0,
    batches: 0,
    readErrors: 0,
    unclassifiedReadErrors: 0,
    subscriptionEvents: 0,
    subscriptionDuplicates: 0,
    subscriptionReconnects: 0,
    burstRequestedEvents: 0,
    burstAcknowledgedEvents: 0,
    burstResolvedEvents: 0,
    burstsCompleted: 0,
  };
  let halted = false;
  let budgetHit = false;
  let sub: ReturnType<KurrentDBClient['subscribeToStream']> | undefined;
  let observerStop = false;
  let checkpoint = -1n;
  const report = () => ({ ...m, elapsedSeconds: (Date.now() - start) / 1000 });
  const log = (record: Record<string, unknown>) => journal.log(record);

  // Credit a reserved logical range exactly once, independently of ACK revisions.
  function fulfillBurst(burst: Burst | null, count: number, resolved = false) {
    if (!burst) {
      return;
    }

    burst.remaining -= count;
    burst.pending -= count;

    if (resolved) {
      m.burstResolvedEvents += count;
    } else {
      m.burstAcknowledgedEvents += count;
    }

    if (burst.remaining === 0) {
      m.burstsCompleted++;
      log({ kind: 'burst-complete', lane: burst.lane, elapsedMs: Date.now() - burst.startedAt });
    }
  }

  function canAppend(stream: Stream) {
    if (signal.aborted || halted || Date.now() >= end || stream.inFlight >= 2) {
      return false;
    }

    if (m.batches >= o.maxBatches) {
      budgetHit = true;

      return false;
    }

    return true;
  }

  async function append(
    stream: Stream,
    count: number,
    recovery = false,
    burst: Burst | null = null,
  ) {
    if (!canAppend(stream)) {
      return;
    }

    const from = stream.observedEnd + 1;
    const to = from + count - 1;
    const batch = ++m.batches;
    const recoveryOf = recovery ? stream.pending!.batch : undefined;

    stream.attemptedEnd = to;
    const events = Array.from({ length: count }, (_, n) =>
      jsonEvent({
        id: eventId(o, stream.index, from + n),
        type: 'SoakEvent',
        data: body(o, stream.index, from + n),
      }),
    );
    const bytes = Buffer.byteLength(JSON.stringify(events));

    if (bytes > 1048576) {
      throw new Error('Serialized append exceeds 1 MiB');
    }

    if (recovery) {
      burst = stream.pending!.burst;
    } else if (burst) {
      burst.pending += count;
    }

    log({
      kind: 'attempt',
      batch,
      recoveryOf,
      burstLane: burst?.lane,
      streamIndex: stream.index,
      from,
      to,
      bytes,
    });
    const before = Date.now();

    try {
      stream.inFlight++;
      const operation = Promise.resolve().then(() =>
        client.appendToStream(stream.name, events, {
          streamState: from === 0 ? NO_STREAM : BigInt(from - 1),
          deadline: o.timeoutMs,
        }),
      );

      operation.then(
        () => {
          stream.inFlight--;
        },
        () => {
          stream.inFlight--;
        },
      );
      const ack = await bounded(operation, o.timeoutMs + 500);

      if (revision(ack.nextExpectedRevision) !== BigInt(to)) {
        m.anomalies++;
        metrics.mismatches++;
        halted = true;

        return;
      }

      stream.ackEnd = to;
      stream.observedEnd = to;

      if (recovery) {
        metrics.add('appends', 'resolved_absent');
        metrics.add('events', 'resolved_absent', count);
        m.resolvedAbsent++;
        stream.pending = null;
        stream.fenced = false;
        stream.backoffMs = 100;
      }

      fulfillBurst(burst, count);
      m.ackEvents += count;
      metrics.add('events', 'confirmed', count);
      metrics.add('appends', 'confirmed');
      metrics.bytes += bytes;
      log({
        kind: 'ack',
        batch,
        recoveryOf,
        streamIndex: stream.index,
        from,
        to,
        revision: String(ack.nextExpectedRevision),
      });
    } catch (error) {
      const rejected = error instanceof WrongExpectedVersionError;

      stream.fenced = true;

      if (rejected && !recovery) {
        halted = true;
      } else if (!recovery) {
        stream.pending = { from, to, batch, burst };
      }

      if (rejected) {
        if (recovery) {
          m.recoveryConflicts++;
          metrics.add('appends', 'recovery_conflict');
        } else {
          m.rejected++;
          m.anomalies++;
        }

        metrics.add('events', 'rejected', count);
        metrics.add('appends', 'rejected');
      } else {
        m.unknown++;
        metrics.add('events', 'unknown', count);
        metrics.add('appends', 'unknown');
      }

      // Quarantine this stream only. Reconcile before any further admission.
      log({
        kind: rejected
          ? recovery
            ? 'recovery-conflict'
            : 'rejected'
          : 'unknown',
        batch,
        recoveryOf,
        streamIndex: stream.index,
        from,
        to,
        phase: recovery ? 'recovery-append' : 'append',
        ...errorDiagnostic(error),
      });
    } finally {
      metrics.observe((Date.now() - before) / 1000);
    }
  }

  async function reconcile(stream: Stream) {
    const pending = stream.pending;

    if (!pending || Date.now() < stream.retryAt) {
      return;
    }

    stream.retryAt = Date.now() + stream.backoffMs;
    stream.backoffMs = Math.min(2000, stream.backoffMs * 2);
    let count = 0;
    const from = Math.max(0, pending.from - 1);

    try {
      m.reconciliationReads++;

      try {
        for await (const resolved of client.readStream(stream.name, {
          fromRevision: BigInt(from),
          maxCount: pending.to - from + 2,
          deadline: o.timeoutMs,
        })) {
          let valid = false;

          try {
            valid = checkEvent(resolved.event, o, stream, from + count);
          } catch {
            /* Invalid revision is contradictory data, not transport failure. */
          }

          if (!valid) {
            throw new Error('Reconciliation identity mismatch');
          }

          count++;
        }
      } catch (error) {
        if (!(error instanceof StreamNotFoundError) || pending.from !== 0) {
          throw error;
        }
      }

      const anchor = pending.from - from;

      if (count === pending.to - from + 1) {
        stream.observedEnd = pending.to;
        stream.pending = null;
        stream.fenced = false;
        stream.backoffMs = 100;
        fulfillBurst(pending.burst, pending.to - pending.from + 1, true);
        m.resolvedPresent++;
        metrics.add('appends', 'resolved_present');
        metrics.add(
          'events',
          'resolved_present',
          pending.to - pending.from + 1,
        );
        log({
          kind: 'resolved-present',
          batch: pending.batch,
          streamIndex: stream.index,
          from: pending.from,
          to: pending.to,
        });
      } else if (count === anchor) {
        // Absence is a snapshot, NOT rollback evidence. The exact same range and
        // expected revision compete atomically with a possibly delayed original.
        log({
          kind: 'absent-observed',
          batch: pending.batch,
          streamIndex: stream.index,
          from: pending.from,
          to: pending.to,
        });
        await append(stream, pending.to - pending.from + 1, true);
      } else {
        m.anomalies++;
        metrics.mismatches++;
        halted = true;
        log({
          kind: 'reconciliation-contradiction',
          batch: pending.batch,
          streamIndex: stream.index,
          count,
        });
      }
    } catch (error) {
      if (
        error instanceof Error &&
        error.message === 'Reconciliation identity mismatch'
      ) {
        m.anomalies++;
        metrics.mismatches++;
        halted = true;
      } else {
        m.readErrors++;
        m.unclassifiedReadErrors++;
        metrics.readErrors++;
      }

      log({
        kind: halted
          ? 'reconciliation-contradiction'
          : 'reconciliation-unavailable',
        batch: pending.batch,
        streamIndex: stream.index,
        phase: 'reconciliation',
        from,
        maxCount: pending.to - from + 2,
        readCount: count,
        ...errorDiagnostic(error),
      });
    }
  }

  async function read(stream: Stream, final = false) {
    let ordinal = 0;

    for await (const resolved of client.readStream(stream.name, {
      fromRevision: START,
      maxCount: final ? stream.attemptedEnd + 2 : 32,
      deadline: final && o.name === 'burst' ? 300000 : o.timeoutMs,
    })) {
      const valid = checkEvent(resolved.event, o, stream, ordinal);

      if (!valid) {
        m.anomalies++;
        metrics.mismatches++;
        log({ kind: 'mismatch', streamIndex: stream.index, ordinal });
      }

      ordinal++;

      if (final && valid) {
        metrics.add('events', 'verified');
      }
    }

    if (final && ordinal < stream.ackEnd + 1) {
      m.anomalies++;
      metrics.mismatches++;
      log({
        kind: 'missing-ack',
        streamIndex: stream.index,
        ackEnd: stream.ackEnd,
        readCount: ordinal,
      });
    }

    if (final && !verifyCount(ordinal, stream)) {
      m.anomalies++;
      metrics.mismatches++;
    }

    m.reads++;

    return ordinal;
  }

  async function observe() {
    while (!observerStop) {
      try {
        sub = client.subscribeToStream(streams[0].name, {
          fromRevision: checkpoint < 0n ? START : checkpoint,
        });
        // Periodic reconnect proves the exclusive numeric subscription cursor path.
        const subscription = sub;
        const reconnect = setTimeout(() => {
          void subscription.unsubscribe().catch(() => {
            m.unclassifiedReadErrors++;
            metrics.readErrors++;
          });
        }, 3000);

        try {
          for await (const resolved of sub) {
            const event = resolved.event;

            if (!event) {
              throw new Error('Missing subscription event');
            }

            const rev = revision(event.revision);

            if (rev <= checkpoint) {
              m.subscriptionDuplicates++;
              continue;
            }

            if (
              rev !== checkpoint + 1n ||
              !checkEvent(event, o, streams[0], Number(rev))
            ) {
              m.anomalies++;
              metrics.mismatches++;
            }

            checkpoint = rev;
            m.subscriptionEvents++;

            if (event.created instanceof Date) {
              metrics.lag = Math.max(
                0,
                (Date.now() - event.created.getTime()) / 1000,
              );
            }

            log({
              kind: 'checkpoint',
              streamIndex: 0,
              revision: String(checkpoint),
            });
          }
        } finally {
          clearTimeout(reconnect);
          await sub.unsubscribe();
        }
      } catch {
        log({
          kind: 'subscription-disconnected',
          checkpoint: String(checkpoint),
        });
      }

      m.subscriptionReconnects++;

      if (!observerStop) {
        await sleep(250);
      }
    }
  }

  async function drainAppends() {
    // A local timeout does not settle the SDK operation. Keep its ownership
    // tracked, and never describe disposal as a confirmed drain.
    const drainEnd = Date.now() + o.timeoutMs + 500;

    while (streams.some((s) => s.inFlight > 0) && Date.now() < drainEnd) {
      await sleep(20);
    }

    const appendDrained = streams.every((s) => s.inFlight === 0);

    if (!appendDrained) {
      log({ kind: 'append-drain-unconfirmed' });
    }

    return appendDrained;
  }

  async function finishObserver(observer: Promise<void> | undefined) {
    // Producers have settled: keep the observer alive until the final ACK prefix
    // arrives or the finite catch-up window expires. Lag alone is not corruption.
    let subscriptionCaughtUp = true;

    if (observer) {
      const catchupEnd = Date.now() + o.timeoutMs + 2000;
      const target = BigInt(streams[0].ackEnd);

      while (checkpoint < target && Date.now() < catchupEnd) {
        await sleep(20);
      }

      subscriptionCaughtUp = checkpoint >= target;

      if (!subscriptionCaughtUp) {
        log({
          kind: 'subscription-catchup-unconfirmed',
          phase: 'subscription-catchup',
          streamIndex: 0,
          errorClass: 'Deadline',
        });
      }
    }

    observerStop = true;

    if (sub) {
      await bounded(sub.unsubscribe(), o.timeoutMs + 2000);
    }

    if (observer) {
      await bounded(observer, o.timeoutMs + 2000);
    }

    return subscriptionCaughtUp;
  }

  async function verifyReadback() {
    let readbackConfirmed = true;

    for (const stream of streams) {
      if (stream.attemptedEnd < 0) {
        continue;
      }

      try {
        await read(stream, true);
      } catch (error) {
        readbackConfirmed = false;
        m.readErrors++;
        m.unclassifiedReadErrors++;
        metrics.readErrors++;
        const missingAck =
          error instanceof StreamNotFoundError && stream.ackEnd >= 0;

        if (missingAck) {
          m.anomalies++;
          metrics.mismatches++;
        }

        const errorClass =
          error instanceof StreamNotFoundError
            ? 'StreamNotFoundError'
            : error instanceof DeadlineExceededError ||
                error instanceof TimeoutError
              ? 'Deadline'
              : 'ReadError';

        log({
          kind: missingAck ? 'missing-ack-stream' : 'readback-unconfirmed',
          phase: 'final-readback',
          streamIndex: stream.index,
          errorClass,
          ...errorDiagnostic(error),
        });
      }
    }

    return readbackConfirmed;
  }

  let observer;

  try {
    log({
      kind: 'metadata',
      profileVersion: 1,
      runtime: process.version,
      sdk: '1.1.1',
      build: process.env.LAB_BUILD_REVISION ?? 'unrecorded',
      options: o,
      startedAt: new Date(start).toISOString(),
      limitations: [
        'topology and host failure isolation depend on deployment',
        'synthetic JSON payload',
        'no adapter restart/election/disk faults',
      ],
    });

    for (const stream of streams) {
      if (signal.aborted || halted) {
        break;
      }

      await append(stream, 1);
    }

    if (o.name === 'subscriptions' && !halted) {
      observer = observe();
    }

    await Promise.all(
      Array.from({ length: o.parameters.concurrency }, async (_, lane) => {
        const rng = random(o.seed + lane);
        const owned = streams.filter(
          (s) => s.index % o.parameters.concurrency === lane,
        );
        let cursor = 0;
        let burst: Burst | null = null;
        let nextBurst = 0;

        while (!signal.aborted && !halted && !budgetHit && Date.now() < end) {
          const stream = owned[cursor++ % owned.length];

          if (stream.pending) {
            await reconcile(stream);
            await sleep(o.parameters.pauseMs);
            continue;
          }

          if (
            o.name === 'burst' &&
            Date.now() >= nextBurst &&
            !burst?.remaining
          ) {
            burst = {
              lane,
              remaining:
                Math.floor(
                  o.parameters.burstEvents / o.parameters.concurrency,
                ) +
                Number(
                  lane < o.parameters.burstEvents % o.parameters.concurrency,
                ),
              pending: 0,
              startedAt: Date.now(),
            };
            nextBurst = Date.now() + o.parameters.burstEveryMs;
            m.burstRequestedEvents += burst.remaining;
            log({ kind: 'burst-start', lane, events: burst.remaining });
          }

          const available = burst ? burst.remaining - burst.pending : 0;

          if (available || rng() * 100 >= o.parameters.readPercent) {
            const count = available
              ? Math.min(available, o.parameters.batchEvents)
              : o.parameters.batchEvents;

            await append(stream, count, false, available ? burst : null);
          } else {
            try {
              await read(stream);
            } catch (error) {
              m.readErrors++;
              m.unclassifiedReadErrors++;
              metrics.readErrors++;
              log({
                kind: 'read-error',
                streamIndex: stream.index,
                phase: 'background-read',
                ...errorDiagnostic(error),
              });
            }
          }

          if (!available) {
            await sleep(o.parameters.pauseMs);
          }
        }
      }),
    );

    // Network faults can outlive a worker's first unknown; allow a finite recovery
    // window before final readback. Explicit stop skips the idle wait, not draining.
    while (!signal.aborted && Date.now() < end) {
      await sleep(100);
    }

    const appendDrained = await drainAppends();
    const subscriptionCaughtUp = await finishObserver(observer);

    const readbackConfirmed = await verifyReadback();

    m.verified = readbackConfirmed;
    m.complete =
      appendDrained &&
      subscriptionCaughtUp &&
      !signal.aborted &&
      !budgetHit &&
      streams.every((s) => s.ackEnd >= 0 && !s.pending) &&
      (o.name !== 'burst' || m.burstsCompleted > 0) &&
      m.burstRequestedEvents ===
        m.burstAcknowledgedEvents + m.burstResolvedEvents;

    if (o.name === 'subscriptions') {
      log({
        kind: 'subscription-final',
        checkpoint: String(checkpoint),
        acknowledged: streams[0].ackEnd,
      });
    }
  } catch {
    log({ kind: 'harness-or-verification-error' });
  } finally {
    observerStop = true;

    try {
      if (sub) {
        await bounded(sub.unsubscribe(), 2000);
      }

      await bounded(client.dispose(), 5000);
    } catch {
      m.complete = false;
      log({ kind: 'client-cleanup-unconfirmed' });
    }
  }

  const result = {
    ...report(),
    verdict: verdict(m),
    stopped: signal.aborted,
    streams,
    checkpoint: String(checkpoint),
    artifacts: `${o.clientId}/${o.runId}`,
    finishedAt: new Date().toISOString(),
  };

  journal.finish(result);

  return result;
}
