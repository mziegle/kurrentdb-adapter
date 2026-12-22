import { execFile } from 'node:child_process';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import {
  aggregate,
  imageIssues,
  type Job,
  type Pod,
  type Report,
} from './report.js';
import { root, type Plan } from './scenario.js';

const local = join(root, '.tmp/helm/windows-amd64/helm.exe');
// oxlint-disable-next-line security/detect-non-literal-fs-filename -- Fixed repo-local Helm path.
const helm = process.env.HELM ?? (existsSync(local) ? local : 'helm');
const label = 'lab.kurrentdb/run';

export type Run = { runId: string; scenario: string; plan: Plan };

function execute(
  cmd: string,
  args: string[],
  input?: string,
  signal?: AbortSignal,
  timeout = 30000,
) {
  return new Promise<string>((resolve, reject) => {
    const child = execFile(
      cmd,
      args,
      {
        cwd: root,
        signal,
        timeout,
        maxBuffer: 16 * 1024 * 1024,
        encoding: 'utf8',
      },
      (error, out, err) => {
        if (error) {
          reject(new Error(err.trim() || error.message));
        } else {
          resolve(out);
        }
      },
    );

    child.stdin?.on('error', () => {
      /* exit status carries the command error */
    });
    child.stdin?.end(input);
  });
}

async function kubectl<T>(args: string[], signal?: AbortSignal) {
  // Only retry reads. Repeating a partially submitted run could duplicate load.
  for (let attempt = 0; ; attempt++) {
    try {
      return JSON.parse(
        await execute('kubectl', [...args, '-o', 'json'], undefined, signal),
      ) as T;
    } catch (error) {
      if (attempt === 2 || signal?.aborted) {
        throw error;
      }

      await delay(2000, undefined, { signal });
    }
  }
}

export function namespace(id: string) {
  if (!/^r-[a-f0-9]{16}$/.test(id)) {
    throw new Error('Invalid run ID');
  }

  return 'kcli-' + id;
}

type Namespace = { metadata: { name: string; labels: Record<string, string> } };
const cancelled = 'lab.kurrentdb/stopped';

export async function locate(id?: string) {
  const { items } = await kubectl<{ items: Namespace[] }>([
    'get',
    'namespaces',
    '-l',
    id ? label + '=' + id : label,
  ]);
  const ids = items
    .filter((ns) => ns.metadata.name === namespace(ns.metadata.labels[label]))
    .map((ns) => ns.metadata.labels[label]);

  if (ids.length !== 1) {
    throw new Error(
      'Specify one managed run ID. Available runs: ' + ids.join(', '),
    );
  }

  return new Cluster(ids[0]);
}

export function labVolumeSize(scenario: string, override?: string) {
  return override ?? (scenario === 'mongodb-cluster-8h' ? '10Gi' : '2Gi');
}

export class Cluster {
  readonly ns: string;
  readonly args: string[];
  constructor(readonly id: string) {
    this.ns = namespace(id);
    this.args = ['-n', this.ns];
  }

  async create(signal: AbortSignal) {
    const resource = {
      apiVersion: 'v1',
      kind: 'Namespace',
      metadata: { name: this.ns, labels: { [label]: this.id } },
    };

    await execute(
      'kubectl',
      ['create', '-f', '-'],
      JSON.stringify(resource),
      signal,
    );
  }

  async launch(run: Run, signal: AbortSignal) {
    const { plan } = run;
    const values = {
      backend: plan.backend,
      mongodb: plan.mongodb,
      adapter: { replicas: plan.replicas, env: { LOG_LEVEL: 'warn' } },
      lab: plan.lab,
      images: {
        adapter: process.env.LAB_ADAPTER_IMAGE ?? 'kurrentdb-adapter:local',
        worker: process.env.LAB_WORKER_IMAGE ?? 'kcli:local',
      },
      storage: {
        artifactsAccessMode:
          process.env.LAB_ARTIFACTS_ACCESS_MODE ?? 'ReadWriteOnce',
        size: labVolumeSize(run.scenario, process.env.LAB_VOLUME_SIZE),
      },
    };
    const config = {
      apiVersion: 'v1',
      kind: 'ConfigMap',
      metadata: { name: 'lab-plan' },
      immutable: true,
      data: { run: JSON.stringify(run) },
    };

    await execute(
      'kubectl',
      [...this.args, 'create', '-f', '-'],
      JSON.stringify(config),
      signal,
    );
    const args = ['adapter', 'deploy', ...this.args, '-f', '-'];

    const monitor = new AbortController();
    const diagnostics = this.monitorImages(monitor.signal);

    try {
      await execute(
        helm,
        ['install', ...args, '--wait', '--timeout', '8m'],
        JSON.stringify(values),
        signal,
        500000,
      );
    } finally {
      monitor.abort();
      await diagnostics;
    }

    const manifests = await execute(
      helm,
      [
        'template',
        ...args,
        '--set-string',
        'lab.runId=' + this.id,
        '--show-only',
        'templates/jobs.yaml',
      ],
      JSON.stringify(values),
      signal,
    );

    if (await this.checkCancellation()) {
      throw new Error('Stopped before job creation');
    }

    await execute(
      'kubectl',
      [...this.args, 'create', '-f', '-'],
      manifests,
      signal,
    );

    if (await this.checkCancellation()) {
      throw new Error('Stopped during job creation');
    }
  }

  private pods(signal?: AbortSignal) {
    return kubectl<{ items: Pod[] }>(
      [...this.args, 'get', 'pods', '-l', 'app.kubernetes.io/instance=adapter'],
      signal,
    );
  }

  private async monitorImages(signal: AbortSignal) {
    let previous: string | undefined;

    try {
      while (!signal.aborted) {
        await delay(5000, undefined, { signal });
        const issues = imageIssues((await this.pods(signal)).items);

        if (issues && issues !== previous) {
          console.error(issues);
        }

        previous = issues;
      }
    } catch (error) {
      if (!signal.aborted) {
        console.error('Cannot inspect startup pods', error);
      }
    }
  }

  async checkCancellation() {
    const ns = await kubectl<Namespace>(['get', 'namespace', this.ns]);

    if (ns.metadata.labels[label] !== this.id) {
      throw new Error('Namespace ownership changed');
    }

    return ns.metadata.labels[cancelled] === 'true';
  }

  async read(): Promise<Run> {
    const config = await kubectl<{ data: { run: string } }>([
      ...this.args,
      'get',
      'configmap',
      'lab-plan',
    ]);
    const run = JSON.parse(config.data.run) as Run;

    if (run.runId !== this.id) {
      throw new Error('Plan identity mismatch');
    }

    return run;
  }

  async status(run: Run, signal?: AbortSignal): Promise<Report> {
    const filter = ['-l', label + '=' + this.id];
    const [jobs, pods] = await Promise.all([
      kubectl<{ items: Job[] }>(
        [...this.args, 'get', 'jobs', ...filter],
        signal,
      ),
      this.pods(signal),
    ]);
    const expected = run.plan.lab.workers.map((w) => w.id);

    const workers = pods.items.filter(
      (pod) => pod.metadata.labels[label] === this.id,
    );
    const report: Report = {
      ...run,
      ...aggregate(this.id, expected, jobs.items, workers),
      error: imageIssues(pods.items),
    };

    if (!jobs.items.length && !(await this.checkCancellation())) {
      report.done = false;

      for (const worker of report.workers) {
        worker.done = false;
        worker.state = 'Preparing';
      }
    }

    return report;
  }

  async watch(run: Run, signal?: AbortSignal) {
    let last = '';

    const deadline = Date.now() + (run.plan.lab.duration + 1200) * 1000;

    while (Date.now() < deadline) {
      const report = await this.status(run, signal);
      const state =
        report.error ??
        report.workers.map((w) => w.id + '=' + w.state).join(' ');

      if (last !== state) {
        console.error(state);
      }

      last = state;

      if (report.done) {
        return report;
      }

      await delay(2000, undefined, { signal });
    }

    throw new Error('Watch deadline exceeded');
  }

  async stop() {
    const jobs = await kubectl<{ items: Job[] }>([
      ...this.args,
      'get',
      'jobs',
      '-l',
      label + '=' + this.id,
    ]);

    if (jobs.items.length && jobs.items.every(isFinished)) {
      return;
    }

    await execute('kubectl', [
      'label',
      'namespace',
      this.ns,
      cancelled + '=true',
      '--overwrite',
    ]);
    await execute(
      'kubectl',
      [
        ...this.args,
        'delete',
        'jobs',
        '-l',
        label + '=' + this.id,
        '--cascade=foreground',
        '--wait=true',
        '--timeout=90s',
      ],
      undefined,
      undefined,
      100000,
    );
    await this.resetProxy();
  }

  async resetProxy() {
    await execute('kubectl', [
      ...this.args,
      'rollout',
      'restart',
      'deployment/toxiproxy',
    ]);
    await execute(
      'kubectl',
      [
        ...this.args,
        'rollout',
        'status',
        'deployment/toxiproxy',
        '--timeout=90s',
      ],
      undefined,
      undefined,
      100000,
    );
  }

  async clean() {
    await this.checkCancellation();
    await execute('kubectl', ['delete', 'namespace', this.ns, '--wait=false']);
  }

  async logs() {
    return execute('kubectl', [
      ...this.args,
      'logs',
      '-l',
      label + '=' + this.id,
      '--prefix',
      '--tail=-1',
    ]);
  }
}

function isFinished(job: Job) {
  return job.status?.conditions?.some(
    (condition) =>
      condition.status === 'True' &&
      ['Complete', 'Failed'].includes(condition.type),
  );
}
