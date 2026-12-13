import test from 'node:test';
import assert from 'node:assert/strict';
import { Test } from '@nestjs/testing';
import { ClientModule } from '../dist/main.js';
import { RunnerService } from '../dist/runner.js';

test('idle startup, validated profiles, busy409 and graceful stop', async () => {
  let starts = 0;
  let drain;
  const runner = {
    clientId: 'client-1',
    progress: {},
    metrics: { text: () => '' },
    execute: async (_options, signal) => {
      starts++;
      await new Promise((resolve) =>
        signal.addEventListener('abort', resolve, { once: true }),
      );
      await new Promise((resolve) => {
        drain = resolve;
      });

      return { verdict: 'DEGRADED', unknown: 1 };
    },
  };
  const module = await Test.createTestingModule({ imports: [ClientModule] })
    .overrideProvider(RunnerService)
    .useValue(runner)
    .compile();
  const app = module.createNestApplication({
    bodyParser: false,
    logger: false,
  });

  await app.listen(0, '127.0.0.1');
  const api = app.getHttpServer();
  const url = `http://127.0.0.1:${api.address().port}`;
  const request = (path, body) =>
    fetch(
      url + path,
      body === undefined
        ? {}
        : {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify(body),
          },
    );

  try {
    assert.equal((await (await request('/status')).json()).state, 'idle');
    assert.equal(starts, 0);
    assert.equal((await request('/profile', { name: 'bogus' })).status, 400);
    assert.equal(
      (await request('/start', { runId: 'test', durationSeconds: -1 })).status,
      400,
    );
    assert.equal((await request('/start', { runId: 'test' })).status, 202);
    assert.equal((await request('/start', { runId: 'other' })).status, 409);
    assert.equal((await request('/profile', { name: 'mixed' })).status, 409);
    const stopping = request('/stop', {});

    await new Promise((r) => setTimeout(r, 30));
    assert.equal((await (await request('/status')).json()).state, 'stopping');
    drain();
    assert.equal((await stopping).status, 200);
    const status = await (await request('/status')).json();

    assert.equal(status.state, 'idle');
    assert.equal(status.result.unknown, 1);
  } finally {
    api.closeAllConnections();
    await app.close();
  }
});
