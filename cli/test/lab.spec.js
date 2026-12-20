import test from 'node:test';
import assert from 'node:assert/strict';
import { list, load, plan } from '../dist/lab/scenario.js';
import {
  aggregate,
  exitCodes,
  imageIssues,
  render,
} from '../dist/lab/report.js';
import { namespace } from '../dist/lab/cluster.js';

test('reports blocked init and app images without flagging ordinary startup', () => {
  const waiting = (image, reason) => ({
    image,
    state: { waiting: { reason } },
  });
  const status = {
    initContainerStatuses: [waiting('adapter:local', 'ImagePullBackOff')],
    containerStatuses: [waiting('kcli:local', 'ErrImagePull')],
  };
  const message = imageIssues([{ status }, { status }]);

  assert.match(message, /ImagePullBackOff \(adapter:local\)/);
  assert.match(message, /ErrImagePull \(kcli:local\)/);
  assert.equal(message.match(/kcli:local/g).length, 1);
  assert.equal(
    imageIssues([
      {
        status: {
          containerStatuses: [waiting('kcli:local', 'ContainerCreating')],
        },
      },
    ]),
    undefined,
  );
});

test('all bundled plans resolve and overrides preserve profile order', () => {
  for (const name of list()) {
    assert.ok(load(name).lab.workers.length);
  }

  const result = load('smoke', {
    backend: 'postgres',
    clients: '7',
    replicas: '3',
    duration: '1m',
    seed: '0',
  });

  assert.equal(result.lab.duration, 60);
  assert.equal(result.lab.seed, 0);
  assert.equal(result.backend, 'postgres');
  assert.equal(result.replicas, 3);
  assert.equal(result.lab.workers.length, 7);
  assert.equal(result.lab.workers[5].profile, result.lab.workers[0].profile);
  assert.throws(() => load('../smoke'));
  assert.throws(() => load('smoke', { clients: '0' }));
  assert.throws(() => load('mixed', { duration: '1s' }));
  assert.throws(() => namespace('default'));
  assert.throws(() => plan({ name: 'x', typo: true }));
});

test('faults are opt-in and allow sufficient recovery', () => {
  assert.equal(load('mixed').lab.windows.length, 0);
  const plan = load('mongodb-chaos');

  assert.equal(plan.lab.workers.at(-1).id, 'chaos');
  assert.equal(plan.lab.windows.at(-1).type, 'disable');
  assert.throws(() => load('mongodb-chaos', { duration: '80s' }));
});

const runId = 'r-1234567890abcdef';
const id = 'client-1';
const job = {
  metadata: { name: id },
  status: { conditions: [{ type: 'Complete', status: 'True' }] },
};
const pod = (changes = {}) => ({
  metadata: { labels: { 'batch.kubernetes.io/job-name': id } },
  status: {
    phase: 'Succeeded',
    containerStatuses: [
      {
        name: 'worker',
        state: {
          terminated: {
            exitCode: 0,
            message: JSON.stringify({
              clientId: id,
              runId,
              verdict: 'PASS',
              complete: true,
              verified: true,
              anomalies: 0,
              unknown: 0,
              stopped: false,
              ackEvents: 4,
              reads: 3,
              ...changes,
            }),
          },
        },
      },
    ],
  },
});

test('only unique verified results belonging to this exact run pass', () => {
  const result = (...pods) => aggregate(runId, [id], [job], pods).verdict;

  assert.equal(result(pod()), 'PASS');
  assert.equal(result(), 'INCOMPLETE');
  assert.equal(result(pod(), pod()), 'INCOMPLETE');
  assert.equal(result(pod({ runId: 'other' })), 'INCOMPLETE');
  assert.equal(result(pod({ verified: false })), 'INCOMPLETE');
  assert.equal(result(pod({ stopped: true })), 'INCOMPLETE');
  assert.equal(result(pod({ anomalies: 1 })), 'FAIL');
  assert.equal(result(pod({ unknown: 1 })), 'DEGRADED');
  assert.equal(aggregate(runId, [id], [], [pod()]).verdict, 'INCOMPLETE');
  assert.equal(
    aggregate(runId, [id], [{ metadata: { name: id } }], [pod()]).done,
    false,
  );
});

test('failed readiness is visible in all report formats', () => {
  const error = 'Readiness through toxiproxy failed (Error gRPC 14)';
  const failed = pod({ error, verdict: 'INCOMPLETE' });

  failed.status.phase = 'Failed';
  failed.status.containerStatuses[0].state.terminated.exitCode = 4;
  const report = aggregate(
    runId,
    [id],
    [
      {
        ...job,
        status: { conditions: [{ type: 'Failed', status: 'True' }] },
      },
    ],
    [failed],
  );

  assert.equal(report.verdict, 'INCOMPLETE');

  for (const format of ['json', 'junit', 'markdown']) {
    assert.ok(render(report, format).includes(error));
  }
});

test('a completed chaos job must confirm proxy restoration', () => {
  const chaosJob = { ...job, metadata: { name: 'chaos' } };

  const evaluate = (restored) => {
    const worker = pod({ clientId: 'chaos', restored });

    worker.metadata.labels['batch.kubernetes.io/job-name'] = 'chaos';

    return aggregate(runId, [id, 'chaos'], [job, chaosJob], [pod(), worker]);
  };

  assert.equal(evaluate(true).verdict, 'PASS');
  assert.equal(evaluate(false).verdict, 'INCOMPLETE');
  assert.equal(evaluate(undefined).verdict, 'INCOMPLETE');
});

test('failed pods, truncated output and missing evidence never pass', () => {
  const worker = pod();
  const termination = worker.status.containerStatuses[0].state.terminated;
  const evaluate = () => aggregate(runId, [id], [job], [worker]).verdict;

  termination.exitCode = 1;
  assert.equal(evaluate(), 'INCOMPLETE');
  termination.exitCode = 0;
  termination.message = '{"runId":';
  assert.equal(evaluate(), 'INCOMPLETE');
  assert.equal(aggregate(runId, [], [], []).verdict, 'INCOMPLETE');
});

test('CI emits parseable outcomes and escapes error text', () => {
  const report = aggregate(runId, [id], [job], [pod()]);

  assert.match(render(report, 'junit'), /failures="0"/);
  assert.match(render(report, 'markdown'), /client-1/);
  assert.equal(JSON.parse(render(report, 'json')).runId, runId);
  assert.match(
    render({ ...report, verdict: 'ERROR', error: '<failed>' }, 'junit'),
    /&lt;failed&gt;/,
  );
  assert.deepEqual(exitCodes, {
    PASS: 0,
    FAIL: 1,
    INCOMPLETE: 2,
    DEGRADED: 3,
    ERROR: 4,
  });
});
