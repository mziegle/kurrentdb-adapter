import { createServer } from 'node:http';
import { writeFileSync, readdirSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import {
  type KurrentDBClient,
  StreamNotFoundError,
} from '@kurrent/kurrentdb-client';
import { loadConfig, validate, roles } from './config.js';
import { Metrics } from './metrics.js';
import { chaos } from './chaos.js';
import {
  bounded,
  createWorkerClient,
  errorDiagnostic,
  workload,
} from './workload.js';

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

function participantCount() {
  const count = Number(process.env.PARTICIPANTS);

  if (!Number.isInteger(count) || count < 1 || count > 33) {
    throw new Error('Invalid participant count');
  }

  return count;
}

async function barrier(signal: AbortSignal, count: number) {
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

async function probe(client: KurrentDBClient) {
  try {
    const read = client.readStream('lab-readiness-' + runId, {
      maxCount: 1,
      deadline: 2000,
    });

    for await (const event of read) {
      void event;
      break;
    }
  } catch (error) {
    if (!(error instanceof StreamNotFoundError)) {
      throw error;
    }
  }
}

class StartupError extends Error {}

// A channel that failed during initial discovery can stay unavailable. Only
// hand the client that completed the read to the workload.
export async function waitForAdapter(
  create: () => KurrentDBClient,
  signal: AbortSignal,
  timeoutMs = 30_000,
) {
  const deadline = Date.now() + timeoutMs;
  let attempts = 0;

  for (;;) {
    signal.throwIfAborted();
    const client = create();

    attempts++;

    try {
      await bounded(probe(client), 2500);
      signal.throwIfAborted();

      return client;
    } catch (error) {
      const details = errorDiagnostic(error);

      console.error(
        JSON.stringify({ phase: 'readiness', attempts, ...details }),
      );
      await bounded(client.dispose(), 5000);
      signal.throwIfAborted();

      if (Date.now() + 250 >= deadline) {
        const code =
          details.errorCode === undefined ? '' : ' gRPC ' + details.errorCode;

        throw new StartupError(
          'Readiness through toxiproxy failed after ' +
            attempts +
            ' attempts (' +
            (details.errorName ?? details.errorType) +
            code +
            ')',
          { cause: error },
        );
      }

      await sleep(250, undefined, { signal });
    }
  }
}

async function prepareWorker(signal: AbortSignal, count: number) {
  const client = await waitForAdapter(createWorkerClient, signal);

  try {
    await barrier(signal, count);

    return client;
  } catch (error) {
    await bounded(client.dispose(), 5000);
    throw error;
  }
}

export async function runJob(role: 'worker' | 'chaos') {
  const options = settings(role);
  const count = participantCount();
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
    if (role === 'chaos') {
      await barrier(signal, count);
    }

    const result =
      role === 'chaos'
        ? await chaos(options, signal, metrics)
        : await workload(options, signal, metrics, () =>
            prepareWorker(signal, count),
          );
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
  } catch (error) {
    const failure = {
      clientId,
      runId,
      verdict: 'INCOMPLETE',
      stopped: signal.aborted,
      error:
        error instanceof StartupError
          ? error.message
          : 'Job failed (' + errorDiagnostic(error).errorType + ')',
    };

    writeFileSync('/dev/termination-log', JSON.stringify(failure));
    throw error;
  } finally {
    server.close();
    process.off('SIGTERM', cancel);
    process.off('SIGINT', cancel);
  }
}
