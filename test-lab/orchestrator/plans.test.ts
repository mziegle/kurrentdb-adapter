import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Coordinator } from './dist/control.js';
import { createApp } from './dist/server.js';

test('HTTP selected-start accepts per-client map without shared-profile broadcast', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'orchestrator-plan-'));
  const c = await Coordinator.open(dir, async (_, path, body) => ({
    state: path === '/start' ? 'running' : 'idle',
    runId: body?.runId,
  }));
  const app = createApp(c);

  await new Promise((resolve) => app.listen(0, '127.0.0.1', resolve));
  t.after(async () => {
    for (const r of c.runs) {
      await c.stop(r.id);
    }

    c.dispose();
    app.close();
    app.closeAllConnections();
  });
  const base = `http://127.0.0.1:${app.address().port}`;
  const r = await fetch(base + '/api/tests', {
    method: 'POST',
    headers: { origin: base, 'content-type': 'application/json' },
    body: JSON.stringify({
      clients: ['client-1', 'client-2'],
      profiles: {
        'client-1': { name: 'read-heavy' },
        'client-2': { name: 'burst' },
      },
    }),
  });

  assert.equal(r.status, 202);
  const run = await r.json();

  assert.equal(run.profiles['client-2'].name, 'burst');
});

test('one coordinated run forwards and persists distinct per-client profiles', async () => {
  const calls = [];
  const dir = await mkdtemp(join(tmpdir(), 'orchestrator-plan-'));

  const request = async (id, path, body) => {
    calls.push({ id, path, body });

    return {
      state: path === '/start' ? 'running' : 'idle',
      runId: body?.runId,
    };
  };

  const c = await Coordinator.open(dir, request);
  const profiles = {
    'client-1': { name: 'read-heavy', durationSeconds: 60 },
    'client-2': { name: 'subscriptions', durationSeconds: 120 },
  };
  const run = await c.start(['client-1', 'client-2'], undefined, profiles);

  assert.deepEqual(
    calls.filter((c) => c.path === '/start').map((c) => c.body.name),
    ['read-heavy', 'subscriptions'],
  );
  assert.equal(run.profiles['client-1'].durationSeconds, 60);
  assert.equal(run.durationSeconds, 120);
  assert.equal(run.profile, undefined);
  await assert.rejects(c.start(['client-3'], {}), /aktiv|ungeklärt/);
  await c.stopClient('client-1');
  const restored = await Coordinator.open(dir, request);

  assert.equal(
    (await restored.get(run.id)).profiles['client-2'].name,
    'subscriptions',
  );
  assert.equal((await restored.get(run.id)).phase, 'stopped');
  c.dispose();
  restored.dispose();
});

test('mixed-profile partial start compensates every attempt with plan retained', async () => {
  const calls = [];
  const dir = await mkdtemp(join(tmpdir(), 'orchestrator-plan-'));
  const c = await Coordinator.open(dir, async (id, path, body) => {
    calls.push(id + path);

    if (id === 'client-2' && path === '/start') {
      throw new Error('lost ACK');
    }

    return {
      state: path === '/start' ? 'running' : 'idle',
      runId: body?.runId,
    };
  });
  const run = await c.start(['client-1', 'client-2'], undefined, {
    'client-1': { name: 'burst' },
    'client-2': { name: 'write-heavy' },
  });

  assert.equal(run.phase, 'failed');
  assert.equal(run.profiles['client-2'].name, 'write-heavy');
  assert.ok(calls.includes('client-1/stop'));
  assert.ok(calls.includes('client-2/stop'));
  c.dispose();
});

test('profile maps fail closed before network calls on unknown, missing, duplicate or ambiguous input', async () => {
  let requests = 0;
  const dir = await mkdtemp(join(tmpdir(), 'orchestrator-plan-'));
  const c = await Coordinator.open(dir, async () => {
    requests++;

    return { state: 'idle' };
  });

  for (const [ids, shared, map] of [
    [['client-1'], undefined, { 'client-7': {} }],
    [['client-1'], undefined, {}],
    [['client-1', 'client-1'], undefined, { 'client-1': {} }],
    [['client-1'], {}, { 'client-1': {} }],
    [['client-1'], undefined, { 'client-1': { name: 'evil' } }],
    [['client-1'], undefined, { 'client-1': { target: 'http://evil' } }],
  ]) {
    await assert.rejects(c.start(ids, shared, map));
  }

  assert.equal(requests, 0);
  c.dispose();
});
