import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Coordinator } from './dist/control.js';

test('deadline finalization retries admission while an explicit chaos command is busy', async () => {
  let release;
  const gate = new Promise((resolve) => {
    release = resolve;
  });
  let runId;
  const c = await Coordinator.open(
    await mkdtemp(join(tmpdir(), 'orchestrator-finish-')),
    async (id, path, body) => {
      if (id === 'chaos' && path === '/start') {
        await gate;

        return { state: 'running', runId: body.runId };
      }

      if (path === '/start') {
        runId = body.runId;

        return { state: 'running', runId };
      }

      return {
        state: 'idle',
        runId,
        result: runId ? { verdict: 'PASS' } : null,
      };
    },
  );
  const run = await c.start(['client-1'], {});
  const chaos = c.chaosStart({});
  const finishing = c.finish(run.id, { graceMs: 100, pollMs: 1 });

  release();
  await chaos;
  assert.equal((await finishing).phase, 'finished');
  c.dispose();
});

test('simultaneous explicit stops admit one cleanup only', async () => {
  let release;
  const gate = new Promise((resolve) => {
    release = resolve;
  });
  let calls = 0;
  const c = await Coordinator.open(
    await mkdtemp(join(tmpdir(), 'orchestrator-finish-')),
    async (_, path, body) => {
      if (path === '/stop') {
        calls++;
        await gate;
      }

      return {
        state: path === '/start' ? 'running' : 'idle',
        runId: body?.runId,
      };
    },
  );
  const run = await c.start(['client-1'], {});
  const first = c.stop(run.id);

  await assert.rejects(c.stop(run.id), /beschäftigt/);
  release();
  assert.equal((await first).phase, 'stopped');
  assert.equal(calls, 1);
  c.dispose();
});

test('manual stop cancels in-flight natural observation and cannot be overwritten by late PASS', async () => {
  let runId;
  let release;
  let entered;
  let stopped = false;
  const ready = new Promise((r) => {
    entered = r;
  });
  const gate = new Promise((r) => {
    release = r;
  });
  const c = await Coordinator.open(
    await mkdtemp(join(tmpdir(), 'orchestrator-finish-')),
    async (_, path, body) => {
      if (path === '/start') {
        runId = body.runId;

        return { state: 'running', runId };
      }

      if (path === '/stop') {
        stopped = true;

        return {
          state: 'idle',
          result: { verdict: 'INCOMPLETE', stopped: true },
        };
      }

      if (!runId) {
        return { state: 'idle' };
      }

      if (!stopped) {
        entered();
        await gate;

        return { state: 'idle', runId, result: { verdict: 'PASS' } };
      }

      return {
        state: 'idle',
        runId,
        result: { verdict: 'INCOMPLETE', stopped: true },
      };
    },
  );
  const run = await c.start(['client-1'], {});
  const finishing = c.finish(run.id, { graceMs: 100, pollMs: 1 });

  await ready;
  const result = await c.stop(run.id);

  release();
  await finishing;
  assert.equal(result.phase, 'stopped');
  assert.equal((await c.get(run.id)).phase, 'stopped');
  assert.equal(result.results['client-1'].status.result.verdict, 'INCOMPLETE');
  c.dispose();
});

test('natural completion waits for matching idle results without aborting final readback', async () => {
  let runId;
  let reads = 0;
  let stops = 0;
  const c = await Coordinator.open(
    await mkdtemp(join(tmpdir(), 'orchestrator-finish-')),
    async (_, path, body) => {
      if (path === '/start') {
        runId = body.runId;

        return { state: 'running', runId };
      }

      if (path === '/stop') {
        stops++;

        return { state: 'idle' };
      }

      if (!runId) {
        return { state: 'idle' };
      }

      reads++;

      return reads < 3
        ? { state: 'running', runId }
        : { state: 'idle', runId, result: { verdict: 'PASS', stopped: false } };
    },
  );
  const run = await c.start(['client-1'], {});
  const result = await c.finish(run.id, { graceMs: 100, pollMs: 1 });

  assert.equal(stops, 0);
  assert.equal(result.phase, 'finished');
  assert.equal(result.results['client-1'].status.result.verdict, 'PASS');
  c.dispose();
});

test('unconfirmed natural completion force-stops after bounded grace and records incomplete', async () => {
  let runId;
  let stops = 0;
  const c = await Coordinator.open(
    await mkdtemp(join(tmpdir(), 'orchestrator-finish-')),
    async (_, path, body) => {
      if (path === '/start') {
        runId = body.runId;

        return { state: 'running', runId };
      }

      if (path === '/stop') {
        stops++;

        return { state: 'idle' };
      }

      return { state: stops ? 'idle' : runId ? 'running' : 'idle', runId };
    },
  );
  const run = await c.start(['client-1'], {});
  const result = await c.finish(run.id, { graceMs: 5, pollMs: 1 });

  assert.equal(stops, 1);
  assert.equal(result.phase, 'incomplete');
  assert.equal(result.forcedStop, true);
  c.dispose();
});
