// Real UI gateway/Prometheus integration smoke. Requires the monitoring fragment.
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
const origin = `http://127.0.0.1:${process.env.LAB_UI_PORT ?? 3000}`;

const get = async (path) => {
  const r = await fetch(origin + path);

  assert.equal(r.status, 200);

  return r.json();
};

const post = async (path, body) => {
  const r = await fetch(origin + path, {
    method: 'POST',
    headers: { origin, 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });

  return { status: r.status, body: await r.json() };
};

assert.deepEqual(await get('/healthz'), { ui: true, grafana: true });
const before = await get('/api/clients');

assert.equal(before.clients.length, 7);
const dashboards = await get('/grafana/api/search');

assert.ok(dashboards.some((d) => d.type === 'dash-db'));
const started = await post('/api/clients/client-1/start', {
  name: 'mixed',
  durationSeconds: 60,
  parameters: {
    readPercent: 50,
    batchEvents: 8,
    payloadBytes: 1024,
    streams: 2,
    concurrency: 1,
    pauseMs: 100,
    burstEvents: 0,
    burstEveryMs: 10000,
  },
});

assert.equal(started.status, 202);
await sleep(6000);
const stopped = await post('/api/clients/client-1/stop', {});

assert.equal(stopped.status, 200);
const direct = await (await fetch('http://127.0.0.1:2311/status')).json();

assert.equal(direct.state, 'idle');
assert.equal(direct.result.verified, true);
assert.equal(direct.result.anomalies, 0);
assert.notEqual(direct.result.verdict, 'PASS');
console.log(
  JSON.stringify(
    {
      health: await get('/healthz'),
      dashboardCount: dashboards.filter((d) => d.type === 'dash-db').length,
      gatewayStart: started.status,
      gatewayStop: stopped.status,
      result: direct.result,
    },
    null,
    2,
  ),
);
