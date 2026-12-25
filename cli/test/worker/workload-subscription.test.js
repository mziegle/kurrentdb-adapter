import test, { mock } from 'node:test';
import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import {
  KurrentDBClient,
  StreamNotFoundError,
  DeadlineExceededError,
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

for (const mode of ['identity', 'gap']) {
  test(`actual subscription ${mode} contradiction remains FAIL`, async () => {
    const { result } = await runFixture({ mode });

    assert.equal(result.ackEvents, 2);
    assert.equal(result.verdict, 'FAIL');
    assert.equal(result.anomalies, 1);
  });
}
