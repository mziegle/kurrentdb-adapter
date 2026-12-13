// Explicitly invoked integration test; never runs from Compose startup.
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { mkdirSync, writeFileSync } from 'node:fs';
const base = (i) => `http://127.0.0.1:${2310 + i}`;
const id = `smoke-${Date.now()}`;

async function request(i, path, body) {
  const r = await fetch(
    base(i) + path,
    body === undefined
      ? {}
      : {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify(body),
        },
  );

  return { status: r.status, body: await r.json() };
}

async function finish(i) {
  const deadline = Date.now() + 70000;

  while (Date.now() < deadline) {
    const { body } = await request(i, '/status');

    if (body.state === 'idle') {
      assert.ok(body.result);

      return body.result;
    }

    await sleep(250);
  }

  throw new Error(`client ${i} did not finish`);
}

const evidence = { id, idle: [], baseline: [], chaos: [] };

for (let i = 1; i <= 7; i++) {
  const { body } = await request(i, '/status');

  assert.equal(body.state, 'idle');
  assert.equal(body.result, null);
  evidence.idle.push(body.clientId);
  const text = await (await fetch(base(i) + '/metrics')).text();

  assert.match(text, /state="idle"} 1/);
}

const names = [
  'read-heavy',
  'write-heavy',
  'burst',
  'mixed',
  'subscriptions',
  'mixed',
];

for (let i = 1; i <= 6; i++) {
  assert.equal(
    (
      await request(i, '/start', {
        runId: `${id}-baseline`,
        name: names[i - 1],
        durationSeconds: 30,
      })
    ).status,
    202,
  );
}

assert.equal((await request(1, '/start', { runId: `${id}-busy` })).status, 409);
await sleep(1000);
const stopped = await request(6, '/stop', {});

assert.equal(stopped.status, 200);
assert.equal(stopped.body.result.stopped, true);
assert.notEqual(stopped.body.result.verdict, 'PASS');
evidence.stopped = stopped.body.result;

for (let i = 1; i <= 5; i++) {
  const result = await finish(i);

  evidence.baseline.push({ client: i, ...result });
  console.log(
    'baseline',
    i,
    result.verdict,
    result.ackEvents,
    result.reads,
    result.anomalies,
  );
}

assert.ok(evidence.baseline.every((r) => r.verdict === 'PASS'));
assert.equal(
  evidence.baseline[2].burstAcknowledgedEvents,
  evidence.baseline[2].burstRequestedEvents,
);
assert.ok(evidence.baseline[2].burstAcknowledgedEvents > 0);

for (const i of [4, 5, 7]) {
  assert.equal(
    (
      await request(i, '/start', {
        runId: `${id}-faults`,
        name: i === 5 ? 'subscriptions' : 'mixed',
        durationSeconds: 30,
      })
    ).status,
    202,
  );
}

for (const i of [4, 5, 7]) {
  const result = await finish(i);

  evidence.chaos.push({ client: i, ...result });
  console.log(
    'chaos',
    i,
    result.verdict,
    result.unknown,
    result.anomalies,
    result.restored,
  );
}

assert.equal(evidence.chaos.at(-1).restored, true);
assert.ok(
  evidence.chaos
    .filter((r) => r.client !== 7)
    .every((r) => r.verified && r.anomalies === 0),
);

if (process.env.LAB_EVIDENCE) {
  // oxlint-disable-next-line security/detect-non-literal-fs-filename -- The operator selects the local evidence directory through LAB_EVIDENCE.
  mkdirSync(process.env.LAB_EVIDENCE, { recursive: true });
  // oxlint-disable-next-line security/detect-non-literal-fs-filename -- The operator selects the local evidence directory through LAB_EVIDENCE.
  writeFileSync(
    `${process.env.LAB_EVIDENCE}/smoke.json`,
    JSON.stringify(evidence, null, 2),
  );
}

console.log(JSON.stringify(evidence, null, 2));
