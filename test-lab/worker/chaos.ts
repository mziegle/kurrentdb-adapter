import { setTimeout as sleep } from 'node:timers/promises';
import { cleanup, apply } from './proxy.js';
import { loadConfig } from './config.js';
import { artifacts } from './artifacts.js';

import type { Metrics } from './metrics.js';
import type { WorkloadOptions } from './workload.js';

export async function chaos(
  o: WorkloadOptions,
  signal: AbortSignal,
  metrics: Metrics,
) {
  const journal = artifacts(o);
  const start = Date.now();
  const config = {
    ...loadConfig(),
    durationSeconds: o.durationSeconds,
    seed: o.seed,
  };
  const windows = JSON.parse(process.env.FAULT_WINDOWS ?? '[]') as {
    type: string;
    startMs: number;
    endMs: number;
    latency: number;
  }[];

  if (!windows.length) {
    throw new Error('Empty chaos plan');
  }

  let restored = false;
  let failed = false;

  const waitUntil = async (time: number) => {
    while (!signal.aborted && Date.now() < time) {
      await sleep(Math.min(100, time - Date.now()));
    }
  };

  const log = (r: Record<string, unknown>) => journal.log(r);

  try {
    await cleanup();
    restored = true;
    log({
      kind: 'schedule',
      windows,
      startedAt: new Date(start).toISOString(),
      phases: {
        baselineEndMs: config.baselineSeconds * 1000,
        recoveryStartMs:
          (config.durationSeconds - config.recoverySeconds) * 1000,
        finishMs: config.durationSeconds * 1000,
      },
    });

    for (const window of windows) {
      await waitUntil(start + window.startMs);

      if (signal.aborted) {
        break;
      }

      restored = false;

      try {
        if (Date.now() >= start + window.endMs) {
          throw new Error('Missed fault window');
        }

        await apply(window.type, undefined, window.latency);
        metrics.active = window.type;
        metrics.action(window.type, 'applied');
        log({ kind: 'fault-applied', fault: window.type });
        await waitUntil(start + window.endMs);
      } finally {
        await cleanup();
        metrics.active = null;
        metrics.action(window.type, 'restored');
        restored = true;
        log({ kind: 'fault-restored', fault: window.type });
      }
    }

    await waitUntil(start + config.durationSeconds * 1000);
  } catch {
    failed = true;

    if (metrics.active) {
      metrics.action(metrics.active, 'failed');
    }

    log({ kind: 'fault-operation-failed' });
  } finally {
    try {
      await cleanup();
      metrics.active = null;
      restored = true;
      log({ kind: 'cleanup-verified' });
    } catch {
      restored = false;
      failed = true;
      log({ kind: 'cleanup-unconfirmed' });
    }
  }

  const result = {
    verdict:
      failed || !restored ? 'INCOMPLETE' : signal.aborted ? 'STOPPED' : 'PASS',
    restored,
    stopped: signal.aborted,
    windows,
    artifacts: `${o.clientId}/${o.runId}`,
  };

  journal.finish(result);

  return result;
}
