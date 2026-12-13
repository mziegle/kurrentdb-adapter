import { Injectable } from '@nestjs/common';
import { fork } from 'node:child_process';
import { Metrics } from './metrics.js';
import { cleanup } from './proxy.js';

export type RunOptions = Record<string, unknown> & {
  clientId: string;
  durationSeconds: number;
  runId: string;
};
type Result = Record<string, unknown>;
type Snapshot = {
  counts: [string, number][];
  sum: number;
  count: number;
  bytes: number;
  readErrors: number;
  mismatches: number;
  latencies: number[];
  lag: number | null;
  progress: number;
  active: string | null;
};
type Message =
  | { type: 'snapshot'; metrics: Snapshot }
  | { type: 'progress'; metrics: Record<string, unknown> }
  | { type: 'result'; result: Result };

@Injectable()
export class RunnerService {
  readonly clientId: string;
  readonly metrics: InstanceType<typeof Metrics>;
  progress: Record<string, unknown> = {};

  constructor() {
    const id = process.env.CLIENT_ID ?? '';

    if (!/^(client-[1-6]|chaos)$/.test(id)) {
      throw new Error('Invalid CLIENT_ID');
    }

    this.clientId = id;
    this.metrics = new Metrics(id);
  }

  execute(options: RunOptions, signal: AbortSignal): Promise<Result> {
    return new Promise((resolve) => {
      const child = fork(new URL('./job.js', import.meta.url), [], {
        stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
      });
      let result: Result | undefined;
      let previous: Snapshot | undefined;
      let stopTimer: NodeJS.Timeout | undefined;
      const deadline = setTimeout(
        () => {
          result = {
            verdict: 'INCOMPLETE',
            error: 'Worker deadline; pending attempts may be unknown',
          };
          child.kill('SIGKILL');
        },
        (options.durationSeconds + 60) * 1000,
      );

      const stop = () => {
        if (child.connected) {
          child.send({ type: 'stop' });
        }

        stopTimer = setTimeout(() => {
          result = {
            verdict: 'INCOMPLETE',
            error: 'Drain unconfirmed; pending attempts may be unknown',
          };
          child.kill('SIGKILL');
        }, 20000);
      };

      signal.addEventListener('abort', stop, { once: true });
      child.on('message', (message: Message) => {
        if (message.type === 'result') {
          result = message.result;
        }

        if (message.type === 'progress') {
          this.progress = message.metrics;
        }

        if (message.type !== 'snapshot') {
          return;
        }

        const next = message.metrics;

        for (const [key, count] of next.counts) {
          const before = new Map(previous?.counts ?? []).get(key) ?? 0;

          this.metrics.counts.set(
            key,
            (this.metrics.counts.get(key) ?? 0) + count - before,
          );
        }

        for (const key of [
          'sum',
          'count',
          'bytes',
          'readErrors',
          'mismatches',
        ] as const) {
          this.metrics[key] += next[key] - (previous?.[key] ?? 0);
        }

        next.latencies.forEach((value, i) => {
          this.metrics.latencies[i] += value - (previous?.latencies[i] ?? 0);
        });
        this.metrics.lag = next.lag;
        this.metrics.progress = next.progress;
        this.metrics.active = next.active;
        previous = next;
      });
      child.on('error', () => {
        result = { verdict: 'INCOMPLETE', error: 'Worker launch failed' };
      });
      child.on('close', async (code, sig) => {
        clearTimeout(deadline);
        clearTimeout(stopTimer);
        signal.removeEventListener('abort', stop);

        if (this.clientId === 'chaos') {
          try {
            await cleanup();
            this.metrics.active = null;
          } catch {
            result = {
              ...result,
              verdict: 'INCOMPLETE',
              restored: false,
              error: 'Parent proxy cleanup unconfirmed',
            };
          }
        }

        resolve(
          code === 0 && !sig && result
            ? result
            : {
                ...result,
                verdict: 'INCOMPLETE',
                error: 'Worker exited abnormally; inspect ledger',
              },
        );
      });
      child.send({
        type: 'start',
        options,
        role: this.clientId === 'chaos' ? 'chaos' : 'client',
      });

      if (signal.aborted) {
        stop();
      }
    });
  }
}
