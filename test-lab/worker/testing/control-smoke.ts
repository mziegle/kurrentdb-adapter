// Small explicit control-path test, not a long soak.
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';

const post = async (port, path, body) => {
  const r = await fetch(`http://127.0.0.1:${port}${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });

  return { status: r.status, body: await r.json() };
};

const id = `control-${Date.now()}`;

assert.equal(
  (
    await post(2316, '/start', {
      runId: id,
      name: 'write-heavy',
      durationSeconds: 30,
      parameters: {
        readPercent: 20,
        batchEvents: 900,
        payloadBytes: 1024,
        streams: 3,
        concurrency: 2,
        pauseMs: 10,
        burstEvents: 0,
        burstEveryMs: 10000,
      },
    })
  ).status,
  202,
);
await sleep(1500);
const stopped = await post(2316, '/stop', {});

assert.equal(stopped.status, 200);
assert.equal(stopped.body.result.stopped, true);
assert.equal(stopped.body.result.anomalies, 0);
assert.equal(stopped.body.result.verified, true);
assert.notEqual(stopped.body.result.verdict, 'PASS');
assert.equal(
  (await post(2317, '/start', { runId: id, durationSeconds: 30 })).status,
  202,
);
let active = false;

for (let i = 0; i < 80; i++) {
  const text = await (await fetch('http://127.0.0.1:2317/metrics')).text();

  if (/chaos_active\{[^}]*fault="latency"} 1/.test(text)) {
    active = true;
    break;
  }

  await sleep(100);
}

assert.ok(active, 'real latency fault became active');
const restored = await post(2317, '/stop', {});

assert.equal(restored.body.result.restored, true);
assert.equal(restored.body.result.stopped, true);
console.log(
  JSON.stringify(
    { stopped: stopped.body.result, restored: restored.body.result },
    null,
    2,
  ),
);
