import 'reflect-metadata';
import { Injectable, Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { Metrics } from './metrics.js';
import { workload, type WorkloadOptions } from './workload.js';
import { chaos } from './chaos.js';

type StartMessage = {
  type: 'start';
  options: WorkloadOptions;
  role: 'client' | 'chaos';
};

@Injectable()
class WorkerService {
  private readonly controller = new AbortController();

  stop(): void {
    this.controller.abort();
  }

  async run(message: StartMessage): Promise<void> {
    const metrics = new Metrics(message.options.clientId);
    let snapshotPending = false;

    const snapshot = () => {
      if (!process.connected || snapshotPending || !process.send) {
        return;
      }

      snapshotPending = true;
      process.send(
        {
          type: 'snapshot',
          metrics: { ...metrics, counts: [...metrics.counts] },
        },
        () => {
          snapshotPending = false;
        },
      );
    };

    const timer = setInterval(snapshot, 250);
    let code = 0;

    try {
      const result = await (message.role === 'chaos' ? chaos : workload)(
        message.options,
        this.controller.signal,
        metrics,
      );

      snapshot();

      if (process.connected && process.send) {
        process.send({ type: 'result', result });
      }
    } catch {
      code = 1;

      if (process.connected && process.send) {
        process.send({
          type: 'result',
          result: {
            verdict: 'INCOMPLETE',
            error: 'Worker failed; consult ledger',
          },
        });
      }
    } finally {
      clearInterval(timer);

      if (process.connected) {
        process.disconnect();
      }
    }

    process.exit(code);
  }
}

@Module({ providers: [WorkerService] })
class WorkerModule {}

const appPromise = NestFactory.createApplicationContext(WorkerModule, {
  logger: false,
});
let stopped = false;
let started = false;

function stop(): void {
  stopped = true;
  void appPromise.then((app) => app.get(WorkerService).stop());
}

process.on('message', (message: StartMessage | { type: 'stop' }) => {
  if (message.type === 'stop') {
    stop();

    return;
  }

  if (message.type !== 'start' || started) {
    return;
  }

  started = true;
  void appPromise
    .then((app) => {
      const worker = app.get(WorkerService);

      if (stopped) {
        worker.stop();
      }

      return worker.run(message);
    })
    .catch(() => {
      if (process.connected && process.send) {
        process.send({
          type: 'result',
          result: {
            verdict: 'INCOMPLETE',
            error: 'Worker initialization failed',
          },
        });
        process.disconnect();
      }

      process.exitCode = 1;
    });
});
process.on('SIGTERM', stop);
process.on('SIGINT', stop);
