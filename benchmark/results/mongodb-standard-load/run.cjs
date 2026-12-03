const path = require('node:path');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const { connect } = require('node:net');
const { writeFileSync } = require('node:fs');
const { setTimeout: delay } = require('node:timers/promises');
const { performance } = require('node:perf_hooks');
const root = path.resolve(__dirname, '../../..');
const requireRepo = require('node:module').createRequire(
  path.join(root, 'package.json'),
);
requireRepo('ts-node/register/transpile-only');
const { startMongoElectionFixture } = requireRepo(
  './test/mongodb/mongodb-election-fixture',
);
const { getFreePort } = requireRepo('./test/util/get-free-port');
const { KurrentDBClient, jsonEvent, streamNameFilter, START } = requireRepo(
  '@kurrent/kurrentdb-client',
);

const rates = (process.argv[3] ?? '100,200,400,800,1600,3200')
  .split(',')
  .map(Number);
const secondsPerStage = Number(process.argv[4] ?? 10);
if (
  !rates.every((rate) => Number.isSafeInteger(rate) && rate > 0) ||
  !Number.isSafeInteger(secondsPerStage) ||
  secondsPerStage <= 0
) {
  throw new Error(
    'Provide positive integer rates and a positive stage duration',
  );
}
const workers = 8;
const batchSize = 10;
const payload = 'x'.repeat(1024);
const prefix = 'mongo-standard-load-';

function percentile(values, p) {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return Number(sorted[Math.ceil(sorted.length * p) - 1].toFixed(2));
}

async function within(promise, milliseconds, description) {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(description)), milliseconds);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function main() {
  const topology = await startMongoElectionFixture();
  const issued = new Map();
  let child;
  let reader;
  let subscription;
  const clients = [];
  let consumerError;
  let sentinelSeen;
  const finished = new Promise((resolve) => {
    sentinelSeen = resolve;
  });
  let duplicates = 0;
  let unexpected = 0;
  let orderViolations = 0;
  const revisions = new Map();
  let lastPosition = -1n;
  const results = [];
  const output = process.argv[2] ?? path.join(__dirname, 'result.json');
  try {
    const port = await getFreePort();
    let stderr = '';
    child = spawn(process.execPath, ['dist/src/main.js'], {
      cwd: root,
      stdio: ['ignore', 'ignore', 'pipe'],
      env: {
        ...process.env,
        GRPC_URL: `127.0.0.1:${port}`,
        INTERNAL_GRPC_URL: `127.0.0.1:${await getFreePort()}`,
        EVENT_STORE_BACKEND: 'mongodb',
        MONGODB_URI: topology.uri,
        MONGODB_DATABASE: 'standard_load',
        MONGODB_EXPERIMENTAL_GROUP_COMMIT: 'false',
        MONGODB_UNSAFE_ENABLE_SCAVENGE: 'false',
        LOG_LEVEL: 'warn',
        LOG_PRETTY: 'false',
      },
    });
    child.stderr.on('data', (data) => {
      stderr = (stderr + data).slice(-2000);
    });
    const connection = `kurrentdb://127.0.0.1:${port}?tls=false`;
    for (let attempt = 0; ; attempt++) {
      if (child.exitCode !== null || attempt >= 60)
        throw new Error(stderr || 'Adapter did not start');
      const socket = connect({ host: '127.0.0.1', port });
      try {
        await within(once(socket, 'connect'), 1000, 'TCP probe timed out');
        break;
      } catch {
        await delay(250);
      } finally {
        socket.destroy();
      }
    }
    const smoke = spawn(process.execPath, ['cli/dist/index.js', 'ping'], {
      cwd: root,
      env: { ...process.env, KDB_CONNECTION: connection },
      stdio: 'inherit',
    });
    const [smokeCode] = await within(
      once(smoke, 'exit'),
      20_000,
      'kcli ping did not settle',
    );
    if (smokeCode !== 0)
      throw new Error(`kcli ping failed with code ${smokeCode}`);
    reader = KurrentDBClient.connectionString(connection);
    for (let index = 0; index < workers; index++)
      clients.push(KurrentDBClient.connectionString(connection));
    subscription = reader.subscribeToAll({
      fromPosition: START,
      filter: streamNameFilter({ prefixes: [prefix] }),
    });
    subscription.on('error', (error) => {
      consumerError = error;
      sentinelSeen();
    });
    subscription.on('data', ({ event }) => {
      if (!event) return;
      if (event.type === 'load-sentinel') {
        sentinelSeen();
        return;
      }
      const record = issued.get(event.id);
      if (!record) {
        unexpected++;
        return;
      }
      if (record.seen !== undefined) duplicates++;
      record.seen = performance.now();
      const position = event.position?.commit;
      const previousRevision = revisions.get(event.streamId) ?? -1n;
      const revision = BigInt(event.revision);
      if (
        position === undefined ||
        position <= lastPosition ||
        revision !== previousRevision + 1n
      )
        orderViolations++;
      if (position !== undefined) lastPosition = position;
      revisions.set(event.streamId, revision);
    });
    await within(
      once(subscription, 'caughtUp'),
      20_000,
      'Subscription did not catch up',
    );

    async function stage(rate, seconds, stageId) {
      const interval = (workers * batchSize * 1000) / rate;
      const start = performance.now() + 100;
      const batches = [];
      const end = start + seconds * 1000;
      const planned = Math.floor((seconds * rate) / batchSize);
      await Promise.all(
        clients.map(async (client, worker) => {
          for (let index = worker; index < planned; index += workers) {
            const due = start + (index / workers) * interval;
            if (due > performance.now()) await delay(due - performance.now());
            if (performance.now() >= end || consumerError) break;
            const sent = performance.now();
            const events = Array.from({ length: batchSize }, () =>
              jsonEvent({ type: 'load-event', data: { payload } }),
            );
            const batch = { stageId, sent, scheduled: due, records: [] };
            batches.push(batch);
            for (const event of events) {
              const record = { batch };
              issued.set(event.id, record);
              batch.records.push(record);
            }
            try {
              const ack = await within(
                client.appendToStream(`${prefix}${worker}`, events, {
                  deadline: 3000,
                }),
                5000,
                'client did not settle',
              );
              batch.ok = ack.success;
            } catch (error) {
              batch.error = error.type ?? error.name;
            } finally {
              batch.ack = performance.now();
            }
          }
        }),
      );
      const summary = { rate, planned, start, end, batches };
      console.log(
        JSON.stringify({
          stage: stageId,
          rate,
          batches: batches.length,
          failed: batches.filter((b) => !b.ok).length,
        }),
      );
      return summary;
    }

    await stage(100, 5, 'warmup');
    for (const rate of rates)
      results.push(await stage(rate, secondsPerStage, rate));

    await within(
      clients[0].appendToStream(
        `${prefix}sentinel`,
        jsonEvent({ type: 'load-sentinel', data: {} }),
        { deadline: 5000 },
      ),
      8000,
      'Sentinel append did not settle',
    );
    await within(finished, 20_000, 'Consumer did not reach the sentinel');
    if (consumerError) throw consumerError;
    const stages = results.map(({ rate, planned, start, end, batches }) => {
      const accepted = batches.filter((batch) => batch.ok);
      const ackMs = accepted.map((batch) => batch.ack - batch.sent);
      const seen = batches.flatMap((batch) =>
        batch.records.filter((record) => record.seen !== undefined),
      );
      const deliveryMs = seen.map((record) => record.seen - record.batch.sent);
      const finalDelivery = Math.max(end, ...seen.map((record) => record.seen));
      const missing = accepted
        .flatMap((batch) => batch.records)
        .filter((record) => record.seen === undefined).length;
      return {
        targetEventsPerSecond: rate,
        plannedBatches: planned,
        attemptedBatches: batches.length,
        acknowledgedBatches: accepted.length,
        acknowledgedDuringStagePerSecond:
          (accepted.filter((batch) => batch.ack <= end).length * batchSize) /
          secondsPerStage,
        eventsSeenDuringStagePerSecond:
          seen.filter((record) => record.seen <= end).length / secondsPerStage,
        failedOrUnknown: batches
          .filter((batch) => !batch.ok)
          .map((batch) => ({
            error: batch.error ?? 'unsuccessful append',
            eventsObserved: batch.records.filter(
              (record) => record.seen !== undefined,
            ).length,
          })),
        missingAcknowledgedEvents: missing,
        writeMs: { p95: percentile(ackMs, 0.95), p99: percentile(ackMs, 0.99) },
        deliveryMs: {
          p95: percentile(deliveryMs, 0.95),
          p99: percentile(deliveryMs, 0.99),
        },
        dispatchDelayP95Ms: percentile(
          batches.map((batch) => Math.max(0, batch.sent - batch.scheduled)),
          0.95,
        ),
        drainMs: Math.round(finalDelivery - end),
        elapsedMs: Math.round(end - start),
      };
    });
    const report = {
      node: process.version,
      workers,
      batchSize,
      payloadBytes: payload.length,
      secondsPerStage,
      duplicates,
      unexpected,
      orderViolations,
      stages,
    };
    writeFileSync(output, JSON.stringify(report, null, 2) + '\n');
    console.log(JSON.stringify(report, null, 2));
  } finally {
    try {
      await subscription?.unsubscribe();
      await Promise.allSettled(
        [...clients, ...(reader ? [reader] : [])].map((client) =>
          client.dispose(),
        ),
      );
      if (child && child.exitCode === null) {
        const exiting = once(child, 'exit');
        child.kill('SIGTERM');
        try {
          await within(exiting, 15_000, 'Adapter shutdown timed out');
        } catch {
          child.kill('SIGKILL');
          await exiting;
        }
      }
    } finally {
      await topology.stop();
    }
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
