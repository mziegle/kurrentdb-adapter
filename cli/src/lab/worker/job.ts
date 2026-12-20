import { createServer } from 'node:http';
import { writeFileSync, readdirSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { loadConfig, validate, roles } from './config.js';
import { Metrics } from './metrics.js';
import { chaos } from './chaos.js';
import { workload } from './workload.js';

const {
  CLIENT_ID: clientId = '',
  RUN_ID: runId = '',
  PROFILE: name = '',
} = process.env;

function settings(role: 'worker' | 'chaos') {
  const validClient =
    role === 'chaos'
      ? clientId === 'chaos'
      : /^client-([1-9]|[12]\d|3[0-2])$/.test(clientId);

  if (!validClient || !/^r-[a-f0-9]{16}$/.test(runId)) {
    throw new Error('Invalid job identity');
  }

  if (![...roles, 'subscriptions'].includes(name)) {
    throw new Error('Unknown profile');
  }

  const config = loadConfig();
  const parameters = config.profiles[name === 'subscriptions' ? 'mixed' : name];

  if (process.env.CONCURRENCY) {
    parameters.concurrency = Number(process.env.CONCURRENCY);
    parameters.streams = Math.max(parameters.streams, parameters.concurrency);
  }

  const { durationSeconds, seed, timeoutMs, maxBatches, logBudgetBytes } =
    validate({
      ...config,
      durationSeconds: Number(process.env.DURATION_SECONDS),
      seed: Number(process.env.SEED),
    });

  return {
    clientId,
    runId,
    name,
    parameters,
    durationSeconds,
    seed,
    timeoutMs,
    maxBatches,
    logBudgetBytes,
  };
}

async function barrier(signal: AbortSignal) {
  const count = Number(process.env.PARTICIPANTS);

  if (!Number.isInteger(count) || count < 1 || count > 33) {
    throw new Error('Invalid participant count');
  }

  // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Both identifiers are validated in settings.
  writeFileSync('/artifacts/' + runId + '.ready.' + clientId, '', {
    flag: 'wx',
  });

  while (!signal.aborted) {
    const files = readdirSync('/artifacts').filter((file) =>
      file.startsWith(runId + '.ready.'),
    );

    if (files.length === count) {
      return;
    }

    await sleep(100);
  }

  throw new Error('Stopped before start');
}

export async function runJob(role: 'worker' | 'chaos') {
  const options = settings(role);
  const controller = new AbortController();
  const signal = controller.signal;
  const cancel = () => controller.abort();

  process.once('SIGTERM', cancel);
  process.once('SIGINT', cancel);
  const metrics = new Metrics(clientId);
  const server = createServer((req, res) => {
    if (req.url !== '/metrics') {
      res.writeHead(404).end();

      return;
    }

    res
      .writeHead(200, { 'content-type': 'text/plain; version=0.0.4' })
      .end(metrics.text(signal.aborted ? 'stopping' : 'running'));
  });

  server.listen(8080);

  try {
    await barrier(signal);
    const result =
      role === 'chaos'
        ? await chaos(options, signal, metrics)
        : await workload(options, signal, metrics);
    const summary = {
      ...result,
      clientId,
      runId,
      streams: undefined,
      windows: undefined,
    };
    const message = JSON.stringify(summary);

    if (Buffer.byteLength(message) > 4096) {
      throw new Error('Oversized termination summary');
    }

    writeFileSync('/dev/termination-log', message);
    console.log(message);
    process.exitCode = ['PASS', 'DEGRADED'].includes(result.verdict) ? 0 : 1;
  } finally {
    server.close();
    process.off('SIGTERM', cancel);
    process.off('SIGINT', cancel);
  }
}
