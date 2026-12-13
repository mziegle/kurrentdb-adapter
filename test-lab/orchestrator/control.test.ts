import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { validateStart, clientUrl, Coordinator } from './dist/control.js';

test('finite profiles and fixed internal destinations only', () => {
  assert.equal(clientUrl('client-6'), 'http://client-6:8080');

  for (const id of ['http://evil', 'client-7', '../chaos', '__proto__']) {
    assert.throws(() => clientUrl(id));
  }

  assert.equal(
    validateStart({ name: 'mixed', durationSeconds: 120 }).parameters
      .batchEvents,
    15,
  );
  assert.throws(() => validateStart({ durationSeconds: 20 }), /Dauer/);

  for (const value of [
    { durationSeconds: 0 },
    { durationSeconds: 9999999 },
    { name: 'evil' },
    { target: 'http://evil' },
    { parameters: { payloadBytes: 1 } },
  ]) {
    assert.throws(() => validateStart(value));
  }
});

test('partial start rolls back every attempted client including ambiguous failure', async () => {
  const calls = [];

  /** @type {import('./contracts').ClientRequest} */
  const request = async (id, path, body) => {
    calls.push(`${id}${path}`);

    if (path === '/status') {
      return { state: 'idle' };
    }

    if (id === 'client-2' && path === '/start') {
      throw new Error('lost acknowledgement');
    }

    return { state: path === '/stop' ? 'idle' : 'running', runId: body?.runId };
  };

  const dir = await mkdtemp(join(tmpdir(), 'orchestrator-'));
  const c = await Coordinator.open(dir, request);
  const run = await c.start(['client-1', 'client-2'], {});

  assert.equal(run.runId, run.id);
  assert.equal(run.phase, 'failed');
  assert.ok(calls.includes('client-1/stop'));
  assert.ok(calls.includes('client-2/stop'));
  assert.equal((await c.get(run.id)).phase, 'failed');
});

test('start without the exact run acknowledgement is rolled back', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'orchestrator-'));
  const c = await Coordinator.open(dir, async (_, path) => ({
    state: path === '/start' ? 'running' : 'idle',
  }));
  const run = await c.start(['client-1'], {});

  assert.equal(run.phase, 'failed');
  assert.match(run.error, /bestätigt/);
  c.dispose();
});

test('restart stops incomplete work, never resumes, and blocks unknown cleanup', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'orchestrator-'));
  const c = await Coordinator.open(dir, async (_, path, body) => ({
    state: path === '/start' ? 'running' : 'idle',
    runId: body?.runId,
  }));
  const run = await c.start(['client-1'], { durationSeconds: 60 });

  c.dispose();
  const calls = [];
  const restarted = await Coordinator.open(dir, async (id, path) => {
    calls.push(path);

    if (path === '/stop') {
      throw new Error('offline');
    }

    return { state: 'running' };
  });

  assert.equal((await restarted.get(run.id)).phase, 'unknown');
  assert.ok(!calls.includes('/start'));
  await assert.rejects(restarted.start(['client-2'], {}), /aktiv|ungeklärt/);
  restarted.dispose();
});
