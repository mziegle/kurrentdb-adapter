import test, { mock } from 'node:test';
import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import {
  KurrentDBClient,
  StreamNotFoundError,
  DeadlineExceededError,
  WrongExpectedVersionError,
  NO_STREAM,
  START,
} from '@kurrent/kurrentdb-client';
import { Metrics } from '../../dist/lab/worker/metrics.js';

// Only the fixed-volume journal is replaced; execute the actual workload and
// official SDK event/error types against a disposable in-memory SDK interface.
const journals = [];

globalThis.__labTestJournals = journals;
const hooks = registerHooks({
  resolve(specifier, context, next) {
    if (
      specifier === './artifacts.js' &&
      context.parentURL ===
        new URL('../../dist/lab/worker/workload.js', import.meta.url).href
    ) {
      return { url: 'lab-test:artifacts', shortCircuit: true };
    }

    return next(specifier, context);
  },
  load(url, context, next) {
    if (url === 'lab-test:artifacts') {
      return {
        format: 'module',
        source: `export function artifacts() {
   const records = []; globalThis.__labTestJournals.push(records);
   return { log(record) { records.push(record); }, finish() {} };
  }`,
        shortCircuit: true,
      };
    }

    return next(url, context);
  },
});
const { workload } = await import('../../dist/lab/worker/workload.js');

hooks.deregister();

test('burst workload cannot pass when no burst starts', async () => {
  const { result } = await runFixture({ name: 'burst' });

  assert.equal(result.verdict, 'INCOMPLETE');
});

async function runFixture({ mode = 'delayed', name = 'subscriptions' } = {}) {
  const stored = [];
  const pending = [];
  let closed = false;
  let disposed = false;
  let timer;
  // Advance only the workload clock at the last append; real timers still run.
  // This avoids a timing race to enter production and a 20-second fixture run.
  const realNow = Date.now.bind(Date);
  let clockOffset = 0;
  const clock = mock.method(Date, 'now', () => realNow() + clockOffset);
  let wake;
  const subscription = {
    [Symbol.asyncIterator]() {
      return this;
    },
    async next() {
      while (!pending.length && !closed) {
        await new Promise((resolve) => {
          wake = resolve;
        });
      }

      return pending.length
        ? { value: pending.shift(), done: false }
        : { done: true };
    },
    async unsubscribe() {
      closed = true;
      clearTimeout(timer);
      wake?.();
    },
  };

  const deliver = (event) => {
    if (!closed) {
      pending.push({ event });
      wake?.();
    }
  };

  const client = {
    async appendToStream(streamId, events) {
      for (const event of events) {
        stored.push({
          ...event,
          streamId,
          revision: BigInt(stored.length),
          created: new Date(),
        });
      }

      if (name !== 'subscriptions') {
        clockOffset = 20000;
      }

      if (stored.length === 2) {
        // The final ACK resolves after production's deadline, before live delivery.
        clockOffset = 20000;
        await new Promise((resolve) => setTimeout(resolve, 30));

        if (mode !== 'undelivered') {
          timer = setTimeout(
            () =>
              deliver(
                mode === 'identity'
                  ? { ...stored[1], id: 'wrong-id' }
                  : mode === 'gap'
                    ? { ...stored[1], revision: 2n }
                    : stored[1],
              ),
            40,
          );
        }
      }

      return { nextExpectedRevision: BigInt(stored.length - 1) };
    },
    subscribeToStream() {
      deliver(stored[0]);

      return subscription;
    },
    async *readStream(streamId) {
      if (mode === 'missing') {
        throw new StreamNotFoundError(undefined, streamId);
      }

      if (mode === 'deadline') {
        throw new DeadlineExceededError();
      }

      for (const event of stored) {
        yield { event };
      }
    },
    async dispose() {
      disposed = true;
      await subscription.unsubscribe();
    },
  };
  const replacement = mock.method(
    KurrentDBClient,
    'connectionString',
    () => client,
  );

  try {
    const options = {
      clientId: 'client-1',
      runId: 'offline-regression',
      name,
      durationSeconds: 20,
      timeoutMs: 20,
      maxBatches: 100,
      seed: 1,
      parameters: {
        streams: 1,
        concurrency: 1,
        batchEvents: 1,
        payloadBytes: 256,
        readPercent: 0,
        pauseMs: 0,
      },
    };
    const result = await workload(
      options,
      new AbortController().signal,
      new Metrics('client-1'),
    );

    assert.equal(disposed, true, 'fixture client must be cleaned up');

    return { result, stored, records: journals.at(-1), closed };
  } finally {
    replacement.mock.restore();
    clock.mock.restore();
    clearTimeout(timer);
    await subscription.unsubscribe();
  }
}

test('final ACK is caught up before subscription shutdown, not false corruption', async () => {
  const { result, stored, closed } = await runFixture();

  assert.equal(stored.length, 2);
  assert.equal(result.ackEvents, 2);
  assert.equal(result.checkpoint, '1');
  assert.equal(result.anomalies, 0);
  assert.equal(result.verdict, 'PASS');
  assert.equal(closed, true);
});

test('missing stream contradicts an ACKed prefix with bounded diagnostic metadata', async () => {
  const { result, records } = await runFixture({
    mode: 'missing',
    name: 'write-heavy',
  });

  assert.equal(result.ackEvents, 1);
  assert.equal(result.verdict, 'FAIL');
  assert.equal(result.anomalies, 1);
  assert.deepEqual(
    records.find((r) => r.kind === 'missing-ack-stream'),
    {
      kind: 'missing-ack-stream',
      phase: 'final-readback',
      streamIndex: 0,
      errorClass: 'StreamNotFoundError',
      errorType: 'StreamNotFoundError',
      errorName: 'Error',
    },
  );
});

test('transport deadline leaves final readback INCOMPLETE, not corruption', async () => {
  const { result, records } = await runFixture({
    mode: 'deadline',
    name: 'write-heavy',
  });

  assert.equal(result.ackEvents, 1);
  assert.equal(result.verdict, 'INCOMPLETE');
  assert.equal(result.verified, false);
  assert.equal(result.anomalies, 0);
  assert.deepEqual(
    records.find((r) => r.kind === 'readback-unconfirmed'),
    {
      kind: 'readback-unconfirmed',
      phase: 'final-readback',
      streamIndex: 0,
      errorClass: 'Deadline',
      errorType: 'DeadlineExceededError',
      errorName: 'Error',
    },
  );
});

test('catch-up deadline without contradictory delivery is INCOMPLETE', async () => {
  const { result, records } = await runFixture({ mode: 'undelivered' });

  assert.equal(result.ackEvents, 2);
  assert.equal(result.checkpoint, '0');
  assert.equal(result.verified, true, 'stored prefix still verifies');
  assert.equal(result.verdict, 'INCOMPLETE');
  assert.equal(result.anomalies, 0);
  assert.ok(records.some((r) => r.kind === 'subscription-catchup-unconfirmed'));
});

async function recoveryFixture(mode, streamCount = 1) {
  const stored = new Map();
  const controller = new AbortController();
  let calls = 0;
  let disposed = false;
  let original;
  let reads = 0;
  const realNow = Date.now.bind(Date);
  let offset = 0;
  const clock = mock.method(Date, 'now', () => realNow() + offset);

  const save = (name, events) => {
    const rows = stored.get(name) ?? [];

    for (const event of events) {
      rows.push({ ...event, streamId: name, revision: BigInt(rows.length) });
    }

    stored.set(name, rows);

    return { nextExpectedRevision: BigInt(rows.length - 1) };
  };

  const client = {
    async appendToStream(name, events, options) {
      calls++;

      if (calls === 2) {
        if (mode === 'hanging') {
          return await new Promise(() => {});
        }

        if (mode === 'malformed') {
          save(name, events);
          stored.get(name)[1].revision = -1n;
        }

        if (mode === 'committed' || mode === 'vanished') {
          save(name, events);
        }

        if (mode === 'partial') {
          save(name, events.slice(0, 1));
        }

        if (mode === 'late') {
          original = () => save(name, events);
        }

        throw new Error('lost reply');
      }

      if (calls > 2 && original) {
        original();
        original = undefined;
      }

      const current = (stored.get(name) ?? []).length - 1;

      if (
        (options.streamState === NO_STREAM
          ? -1
          : Number(options.streamState)) !== current
      ) {
        throw new WrongExpectedVersionError(undefined, {
          current: BigInt(current),
          expected: options.streamState,
          streamName: name,
        });
      }

      const ack = save(name, events);

      if (calls >= (streamCount === 1 ? 5 : 8)) {
        offset = 20000;
      }

      return ack;
    },
    async *readStream(name, options) {
      reads++;

      if (mode === 'stop') {
        controller.abort();
      }

      if (mode === 'readfault' && reads === 1) {
        throw new DeadlineExceededError();
      }

      if (mode === 'readfault' && reads === 2) {
        offset = 20000;
      }

      if (
        (mode === 'peer' && name.endsWith('-1')) ||
        (mode === 'unavailable' && reads < 4)
      ) {
        throw new DeadlineExceededError();
      }

      const rows = stored.get(name) ?? [];

      for (const event of rows.slice(
        Number(options.fromRevision === START ? 0 : options.fromRevision),
        Number(options.fromRevision === START ? 0 : options.fromRevision) +
          options.maxCount,
      )) {
        yield { event };
      }

      if (mode === 'vanished' && reads === 1) {
        rows.splice(1);
        offset = 20000;
      }
    },
    async dispose() {
      disposed = true;
    },
  };
  const replacement = mock.method(
    KurrentDBClient,
    'connectionString',
    () => client,
  );

  try {
    const options = {
      clientId: 'client-1',
      runId: 'recovery-regression',
      name: 'write-heavy',
      durationSeconds: 2,
      timeoutMs: 20,
      maxBatches: mode === 'budget' ? 2 : 100,
      seed: 1,
      parameters: {
        streams: streamCount,
        concurrency: 1,
        batchEvents: 2,
        payloadBytes: 256,
        readPercent: mode === 'readfault' ? 100 : 0,
        pauseMs: 1,
      },
    };
    const result = await workload(
      options,
      controller.signal,
      new Metrics('client-1'),
    );

    assert.equal(disposed, true);

    return { result, stored, calls, records: journals.at(-1), reads };
  } finally {
    replacement.mock.restore();
    clock.mock.restore();
  }
}

test('unknown committed append is reconciled and same single stream continues without counting discovered events as ACK', async () => {
  const { result, stored, records } = await recoveryFixture('committed');

  assert.ok(
    records.some((r) => r.kind === 'ack' && r.from > 2),
    'must write after unknown on same stream',
  );
  assert.equal(result.unknown, 1);
  assert.equal(result.resolvedPresent, 1);
  assert.equal(result.ackEvents, [...stored.values()][0].length - 2);
  assert.equal(result.anomalies, 0);
  assert.equal(result.verdict, 'DEGRADED');
});

test('absent unknown resumes the same logical range using exact CAS, not skipping ordinals', async () => {
  const { result, stored, records } = await recoveryFixture('absent');

  assert.ok(records.some((r) => r.kind === 'ack' && r.from > 2));
  assert.equal(result.resolvedAbsent, 1);
  assert.equal(result.anomalies, 0);
  const events = [...stored.values()][0];

  assert.deepEqual(
    events.map((e) => e.data.ordinal),
    events.map((_, n) => n),
  );
  assert.equal(new Set(events.map((e) => e.id)).size, events.length);
  assert.equal(result.ackEvents, events.length);
});

test('late original winning the exact revision CAS is re-reconciled, not corruption or duplicate ACK', async () => {
  const { result, stored, records } = await recoveryFixture('late');

  assert.ok(records.some((r) => r.kind === 'ack' && r.from > 2));
  assert.equal(result.recoveryConflicts, 1);
  assert.equal(result.anomalies, 0);
  assert.equal(result.resolvedPresent, 1);
  const events = [...stored.values()][0];

  assert.deepEqual(
    events.map((e) => e.data.ordinal),
    events.map((_, n) => n),
  );
  assert.equal(result.ackEvents, events.length - 2);
});

test('partial uncertain batch is a corruption FAIL and never advances the stream', async () => {
  const { result, calls } = await recoveryFixture('partial');

  assert.equal(result.verdict, 'FAIL');
  assert.ok(result.anomalies > 0);
  assert.equal(calls, 2);
});

test('unavailable reconciliation uses finite backoff and eventually resumes', async () => {
  const { result, records, reads } = await recoveryFixture('unavailable');

  assert.ok(records.some((r) => r.kind === 'ack' && r.from > 2));
  assert.equal(result.anomalies, 0);
  assert.ok(reads >= 4 && reads < 10);
  assert.equal(result.resolvedAbsent, 1);
});

test('quarantining an unavailable stream leaves its healthy peer writing in the same lane', async () => {
  const { result, records } = await recoveryFixture('peer', 2);
  const unknown = records.findIndex((r) => r.kind === 'unknown');

  assert.ok(
    records
      .slice(unknown + 1)
      .some((r) => r.kind === 'ack' && r.streamIndex === 0),
  );
  assert.equal(result.anomalies, 0);
  assert.equal(result.verdict, 'INCOMPLETE');
  assert.ok(result.streams[1].pending);
});

test('unsettled original is bounded and drained explicitly without falsely claiming completion', async () => {
  const { result, records, calls } = await recoveryFixture('hanging');

  assert.ok(records.some((r) => r.kind === 'ack' && r.from > 2));
  assert.equal(result.verdict, 'INCOMPLETE');
  assert.equal(result.complete, false);
  assert.ok(calls < 10);
  assert.ok(records.some((r) => r.kind === 'append-drain-unconfirmed'));
});

test('read failures remain unclassified without falsely asserting outside-chaos attribution', async () => {
  const { result } = await recoveryFixture('readfault');

  assert.equal(result.unclassifiedReadErrors, 1);
  assert.equal(result.errorsOutsideChaos, undefined);
  assert.equal(result.verdict, 'DEGRADED');
});

test('malformed reconciliation revisions are corruption, not a transient network classification', async () => {
  const { result, calls } = await recoveryFixture('malformed');

  assert.equal(result.verdict, 'FAIL');
  assert.equal(calls, 2);
});

for (const mode of ['stop', 'budget']) {
  test(`${mode} prevents recovery replay admission while retaining uncertainty`, async () => {
    const { result, calls } = await recoveryFixture(mode);

    assert.equal(calls, 2);
    assert.equal(result.verdict, 'INCOMPLETE');
    assert.ok(result.streams[0].pending);
    assert.equal(result.stopped, mode === 'stop');
  });
}

test('read-observed uncertain events may not vanish silently at final verification', async () => {
  const { result, calls } = await recoveryFixture('vanished');

  assert.equal(result.verdict, 'FAIL');
  assert.equal(calls, 2);
  assert.equal(result.ackEvents, 1);
  assert.equal(result.resolvedPresent, 1);
});

async function burstRecoveryFixture(mode, pauseMs = 1) {
  const stored = [];
  const attempts = [];
  const controller = new AbortController();
  const realNow = Date.now.bind(Date);
  let offset = 0;
  let delayed;
  let disposed = false;
  const clock = mock.method(Date, 'now', () => realNow() + offset);

  const save = (name, events) => {
    for (const event of events) {
      stored.push({
        ...event,
        streamId: name,
        revision: BigInt(stored.length),
      });
    }

    return { nextExpectedRevision: BigInt(stored.length - 1) };
  };

  let readbackDeadline;
  const client = {
    async appendToStream(name, events, options) {
      const records = journals.at(-1);
      const requested = records
        .filter((r) => r.kind === 'burst-start')
        .reduce((n, r) => n + r.events, 0);
      const settled = records
        .filter((r) => r.kind === 'ack' || r.kind === 'resolved-present')
        .filter((r) => r.from > 0)
        .reduce((n, r) => n + r.to - r.from + 1, 0);
      const activeBurst = requested > settled;

      attempts.push({
        ids: events.map((e) => e.id),
        ordinals: events.map((e) => e.data.ordinal),
        state: options.streamState,
        activeBurst,
        time: realNow(),
      });

      if (attempts.length === 2 && mode !== 'normal') {
        if (mode === 'committed') {
          save(name, events);
        }

        if (mode === 'late') {
          delayed = () => save(name, events);
        }

        throw new Error('lost burst reply');
      }

      if (delayed) {
        delayed();
        delayed = undefined;
      }

      assert.equal(
        options.streamState === NO_STREAM ? -1 : Number(options.streamState),
        stored.length - 1,
        'exact revision CAS',
      );
      const ack = save(name, events);

      // End after one declared background append following the fulfilled range.
      if (requested && !activeBurst) {
        offset = 20000;
      }

      return ack;
    },
    async *readStream(name, options) {
      if (options.fromRevision === START) {
        readbackDeadline = options.deadline;
      }

      if (mode === 'stop') {
        controller.abort();
      }

      const from =
        options.fromRevision === START ? 0 : Number(options.fromRevision);

      for (const event of stored.slice(from, from + options.maxCount)) {
        yield { event };
      }
    },
    async dispose() {
      disposed = true;
    },
  };
  // A delayed original beats the retry CAS: report the official conflict type.
  const append = client.appendToStream;

  client.appendToStream = async (...args) => {
    if (delayed) {
      const original = delayed;

      delayed = undefined;
      original();
      attempts.push({
        ids: args[1].map((e) => e.id),
        ordinals: args[1].map((e) => e.data.ordinal),
        state: args[2].streamState,
        activeBurst: true,
      });
      throw new WrongExpectedVersionError(undefined, {
        current: BigInt(stored.length - 1),
        expected: args[2].streamState,
        streamName: args[0],
      });
    }

    return append(...args);
  };

  const replacement = mock.method(
    KurrentDBClient,
    'connectionString',
    () => client,
  );

  try {
    const options = {
      clientId: 'client-1',
      runId: 'burst-recovery',
      name: 'burst',
      durationSeconds: 20,
      timeoutMs: 20,
      maxBatches: 30,
      seed: 1,
      parameters: {
        streams: 1,
        concurrency: 1,
        batchEvents: 2,
        burstEvents: 5,
        burstEveryMs: 60000,
        payloadBytes: 256,
        readPercent: 0,
        pauseMs,
      },
    };
    const result = await workload(
      options,
      controller.signal,
      new Metrics('client-1'),
    );

    assert.equal(disposed, true);

    return { result, stored, attempts, records: journals.at(-1), readbackDeadline };
  } finally {
    replacement.mock.restore();
    clock.mock.restore();
  }
}

test('burst final readback has a bounded large-stream deadline', async () => {
  const { readbackDeadline } = await burstRecoveryFixture('normal');

  assert.equal(readbackDeadline, 300000);
});

test('burst appends do not sleep between batches', async () => {
  const { attempts, result } = await burstRecoveryFixture('normal', 200);
  const burst = attempts.filter((a) => a.activeBurst);

  assert.equal(result.burstAcknowledgedEvents, 5);
  assert.equal(result.burstsCompleted, 1);
  assert.ok(journals.at(-1).find((record) => record.kind === 'metadata').limitations.every((item) => !item.includes('single-node')));
  assert.ok(burst.at(-1).time - burst[0].time < 150);
});

for (const mode of ['committed', 'absent', 'late']) {
  test(`unfinished burst ${mode} recovery fulfills exactly its logical members, then resumes background`, async () => {
    const { result, stored, attempts, records } =
      await burstRecoveryFixture(mode);
    // The final append is declared background, independent of burst ACK counting.
    const background = attempts.filter((a) => !a.activeBurst).slice(1);

    assert.equal(background.length, 1, 'one post-burst background append');
    const logical = new Set(
      attempts.filter((a) => a.activeBurst).flatMap((a) => a.ordinals),
    );

    assert.deepEqual(
      [...logical],
      [1, 2, 3, 4, 5],
      'exact requested logical burst range',
    );
    const burstAttempts = records.filter(
      (r) => r.kind === 'attempt' && r.burstLane === 0,
    );
    const members = new Set(
      burstAttempts.flatMap((r) =>
        Array.from({ length: r.to - r.from + 1 }, (_, n) => r.from + n),
      ),
    );

    assert.deepEqual(
      [...members],
      [1, 2, 3, 4, 5],
      'journal explicitly distinguishes logical burst membership',
    );
    assert.equal(
      records.filter((r) => r.kind === 'attempt' && r.burstLane === undefined)
        .length,
      2,
      'only seed and background are not burst',
    );
    assert.equal(stored.length, 1 + 5 + 2, 'seed + exact burst + background');
    assert.deepEqual(
      stored.map((e) => e.data.ordinal),
      stored.map((_, n) => n),
    );
    assert.equal(new Set(stored.map((e) => e.id)).size, stored.length);
    assert.equal(result.burstRequestedEvents, 5);
    assert.equal(result.burstAcknowledgedEvents, mode === 'absent' ? 5 : 3);
    assert.equal(result.burstResolvedEvents, mode === 'absent' ? 0 : 2);
    assert.equal(result.ackEvents, mode === 'absent' ? 8 : 6);
    assert.equal(result.unknown, 1, 'historical unknown remains');
    assert.equal(result.anomalies, 0);
    assert.equal(result.complete, true);
    assert.equal(result.verdict, 'DEGRADED');
    assert.ok(
      records.some((r) => r.kind === 'ack' && r.from === 3),
      'same stream writes after recovery',
    );

    if (mode !== 'committed') {
      assert.deepEqual(attempts[2].ids, attempts[1].ids);
      assert.equal(attempts[2].state, attempts[1].state, 'identical CAS retry');
    }
  });
}

test('stop retains an unresolved logical burst without converting it into ACKs', async () => {
  const { result, attempts } = await burstRecoveryFixture('stop');

  assert.equal(attempts.length, 2);
  assert.ok(result.streams[0].pending);
  assert.equal(result.burstRequestedEvents, 5);
  assert.equal(result.burstAcknowledgedEvents, 0);
  assert.equal(result.burstResolvedEvents, 0);
  assert.equal(result.complete, false);
  assert.equal(result.verdict, 'INCOMPLETE');
});

for (const mode of ['identity', 'gap']) {
  test(`actual subscription ${mode} contradiction remains FAIL`, async () => {
    const { result } = await runFixture({ mode });

    assert.equal(result.ackEvents, 2);
    assert.equal(result.verdict, 'FAIL');
    assert.equal(result.anomalies, 1);
  });
}
