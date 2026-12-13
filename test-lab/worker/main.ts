import 'reflect-metadata';
import {
  All,
  Controller,
  Injectable,
  Module,
  OnApplicationShutdown,
  Req,
  Res,
} from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { Request, Response } from 'express';
import { pathToFileURL } from 'node:url';
import { loadConfig } from './config.js';
import { options, type WorkerSettings } from './options.js';
import { RunnerService, type RunOptions } from './runner.js';

@Injectable()
class ClientService implements OnApplicationShutdown {
  private selected: WorkerSettings;
  private state = 'idle';
  private result: Record<string, unknown> | null = null;
  private controller?: AbortController;
  private pending?: Promise<void>;
  private current?: string;
  private readonly used = new Set<string>();

  constructor(readonly runner: RunnerService) {
    const config = loadConfig();

    this.selected = {
      name: 'mixed',
      parameters: config.profiles.mixed,
      durationSeconds: config.durationSeconds,
      seed: config.seed,
      timeoutMs: config.timeoutMs,
      maxBatches: config.maxBatches,
      logBudgetBytes: config.logBudgetBytes,
    };
  }

  status() {
    return {
      clientId: this.runner.clientId,
      state: this.state,
      runId: this.current,
      profile: this.selected,
      metrics: this.runner.progress,
      result: this.result,
    };
  }

  profile() {
    return this.selected;
  }

  async stop() {
    if (this.state !== 'idle') {
      this.state = 'stopping';
      this.controller?.abort();
      await this.pending;
    }

    return { state: this.state, result: this.result };
  }

  async onApplicationShutdown() {
    this.controller?.abort();
    await this.pending;
  }

  update(
    body: Record<string, unknown>,
    start: boolean,
  ): { status: number; body: unknown } {
    if (this.state !== 'idle') {
      return {
        status: 409,
        body: { error: 'Run active; stop and drain first' },
      };
    }

    try {
      const next = options(
        body as Partial<WorkerSettings> & { runId?: unknown },
        this.selected,
      );

      if (!start) {
        this.selected = next;

        return { status: 200, body: next };
      }

      const id = body.runId;

      if (
        typeof id !== 'string' ||
        !/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$/.test(id)
      ) {
        throw new Error('Invalid runId');
      }

      if (this.used.has(id)) {
        return { status: 409, body: { error: 'runId already used' } };
      }

      if (this.used.size >= 10000) {
        return {
          status: 409,
          body: { error: 'Session run limit; restart client' },
        };
      }

      this.used.add(id);
      this.selected = next;
      this.current = id;
      this.result = null;
      this.state = 'running';
      const controller = new AbortController();

      this.controller = controller;
      const runOptions: RunOptions = {
        ...next,
        runId: id,
        clientId: this.runner.clientId,
      };

      this.pending = Promise.resolve()
        .then(() => this.runner.execute(runOptions, controller.signal))
        .then(
          (value) => {
            this.result = value;
          },
          () => {
            this.result = {
              verdict: 'INCOMPLETE',
              error: 'Run failed; inspect persisted artifacts',
            };
          },
        )
        .finally(() => {
          this.state = 'idle';
        });

      return {
        status: 202,
        body: { clientId: this.runner.clientId, runId: id, state: this.state },
      };
    } catch {
      return {
        status: 400,
        body: {
          error:
            'Invalid request/profile; finite bounds and known fields required',
        },
      };
    }
  }
}

@Controller()
class ClientController {
  constructor(private readonly client: ClientService) {}

  @All(['status', 'profile', 'start', 'stop', 'metrics'])
  async request(@Req() req: Request, @Res() res: Response): Promise<void> {
    res.setHeader('cache-control', 'no-store');

    if (req.method === 'GET') {
      if (req.path === '/metrics') {
        res
          .type('text/plain; version=0.0.4')
          .send(this.client.runner.metrics.text(this.client.status().state));

        return;
      }

      if (req.path === '/status' || req.path === '/profile') {
        res.json(
          req.path === '/status' ? this.client.status() : this.client.profile(),
        );

        return;
      }
    }

    if (
      req.method !== 'POST' ||
      !['/start', '/stop', '/profile'].includes(req.path)
    ) {
      res.status(404).json({ error: 'Not found' });

      return;
    }

    if (
      req.headers.origin ||
      req.headers['content-type']?.split(';')[0] !== 'application/json'
    ) {
      res.status(415).json({ error: 'JSON without Origin required' });

      return;
    }

    try {
      let text = '';

      for await (const chunk of req) {
        text += chunk;

        if (Buffer.byteLength(text) > 16384) {
          res.status(413).json({ error: 'Body limit' });

          return;
        }
      }

      const body: unknown = JSON.parse(text || '{}');

      if (req.path === '/stop') {
        res.json(await this.client.stop());

        return;
      }

      if (!body || typeof body !== 'object' || Array.isArray(body)) {
        throw new Error('Invalid body');
      }

      const result = this.client.update(
        body as Record<string, unknown>,
        req.path === '/start',
      );

      res.status(result.status).json(result.body);
    } catch {
      res.status(400).json({
        error:
          'Invalid request/profile; finite bounds and known fields required',
      });
    }
  }
}

@Module({
  controllers: [ClientController],
  providers: [ClientService, RunnerService],
})
export class ClientModule {}

if (
  process.argv[1] &&
  import.meta.url === pathToFileURL(process.argv[1]).href
) {
  const app = await NestFactory.create(ClientModule, { bodyParser: false });

  app.enableShutdownHooks();
  const server = app.getHttpServer();

  server.requestTimeout = 10000;
  server.headersTimeout = 10000;
  await app.listen(Number(process.env.LAB_PORT ?? 8080), '0.0.0.0');
}
