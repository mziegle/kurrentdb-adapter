import test from 'node:test';
import assert from 'node:assert/strict';
import { createApp, validGrafanaQuery, validOrigin } from './dist/server.js';

test('Grafana accepts only bounded Prometheus datasource read queries', () => {
  assert.equal(
    validGrafanaQuery({
      queries: [
        {
          datasource: { uid: 'lab-prometheus', type: 'prometheus' },
          expr: 'up',
        },
      ],
    }),
    true,
  );

  for (const value of [
    {},
    { queries: [] },
    { queries: [{ datasource: { uid: 'evil' }, expr: 'up' }] },
    {
      queries: [
        { datasource: { uid: 'lab-prometheus' }, expr: 'x'.repeat(10000) },
      ],
    },
  ]) {
    assert.equal(validGrafanaQuery(value), false);
  }
});

test('explicit HTTPS origin accepts public or loopback proxy Host only', () => {
  const origin = 'https://minipc.tailee65a1.ts.net:8445';

  process.env.ORCHESTRATOR_PUBLIC_ORIGIN = origin;

  try {
    assert.equal(
      validOrigin({
        headers: { origin, host: 'minipc.tailee65a1.ts.net:8445' },
      }),
      true,
    );
    assert.equal(
      validOrigin({ headers: { origin, host: '127.0.0.1:3000' } }),
      true,
    );

    for (const headers of [
      { origin, host: 'evil.example' },
      { origin: 'https://evil.example', host: 'localhost:3000' },
      {
        host: 'localhost:3000',
        'x-forwarded-host': 'minipc.tailee65a1.ts.net:8445',
        'x-forwarded-proto': 'https',
      },
      { origin, host: 'localhost:3000', 'sec-fetch-site': 'cross-site' },
    ]) {
      assert.equal(validOrigin({ headers }), false);
    }
  } finally {
    delete process.env.ORCHESTRATOR_PUBLIC_ORIGIN;
  }
});

test('HTTP enforces JSON same-origin writes, reports errors and both-process health', async (t) => {
  const coordinator = {
    list: () => [],
    statuses: async () => [
      { id: 'client-1', state: 'unknown', error: 'offline' },
    ],
    start: async () => {
      throw new Error('Client offline');
    },
  };
  const app = createApp(coordinator, { grafanaHealth: async () => false });

  await new Promise((resolve) => app.listen(0, '127.0.0.1', resolve));
  t.after(() => app.close());
  const base = `http://127.0.0.1:${app.address().port}`;
  const post = (headers, body = '{}') =>
    fetch(base + '/api/tests', { method: 'POST', headers, body });

  assert.equal(
    (
      await post({
        'content-type': 'application/json',
        origin: 'https://evil.example',
      })
    ).status,
    403,
  );
  assert.equal(
    (await post({ 'content-type': 'text/plain', origin: base })).status,
    415,
  );
  assert.equal(
    (await post({ 'content-type': 'application/json' })).status,
    403,
  );
  const response = await post(
    { 'content-type': 'application/json', origin: base },
    JSON.stringify({ clients: ['client-1'], profile: {} }),
  );

  assert.equal(response.status, 409);
  assert.match((await response.json()).error, /offline/);
  process.env.ORCHESTRATOR_PUBLIC_ORIGIN = 'https://minipc:8445';

  try {
    assert.equal(
      (
        await post(
          { 'content-type': 'application/json', origin: 'https://minipc:8445' },
          JSON.stringify({ clients: ['client-1'], profile: {} }),
        )
      ).status,
      409,
    );
  } finally {
    delete process.env.ORCHESTRATOR_PUBLIC_ORIGIN;
  }

  assert.equal((await fetch(base + '/healthz')).status, 503);
  assert.equal((await fetch(base + '/api/clients')).status, 200);
  assert.equal((await fetch(base + '/')).status, 200);
});
