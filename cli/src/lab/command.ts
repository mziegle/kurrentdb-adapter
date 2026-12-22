import { randomBytes } from 'node:crypto';
import { parseArgs } from 'node:util';
import { Cluster, locate, namespace, type Run } from './cluster.js';
import { publish, type Report } from './report.js';
import { list, load, seconds } from './scenario.js';

const help = `kcli lab list
kcli lab describe NAME
kcli lab run NAME [--backend postgres|mongodb] [--clients N] [--replicas N]
  [--duration 2m] [--seed N] [--monitoring] [--timeout 10m] [--cleanup]
  [--output DIRECTORY] [--format json|junit|markdown]
kcli lab status|watch|logs|report|stop|clean [RUN_ID]
kcli lab worker|chaos  (Kubernetes Job entry points configured via environment)
clean permanently deletes the run namespace and its volumes.`;

type Output = { format: string; output?: string };
const diagnostic = (error: unknown) =>
  error instanceof Error ? error.message : String(error);

async function start(
  run: Run,
  options: Output & { timeout: number; cleanup: boolean },
) {
  const cluster = new Cluster(run.runId);
  let created = false;
  let launching = false;
  const controller = new AbortController();
  const cancel = () => controller.abort(new Error('Interrupted'));
  const timer = setTimeout(
    () => controller.abort(new Error('Timeout')),
    options.timeout * 1000,
  );

  process.once('SIGINT', cancel);
  process.once('SIGTERM', cancel);
  let report: Report = { ...run, verdict: 'ERROR', done: false, workers: [] };

  console.error('Run ' + run.runId + ' in ' + cluster.ns);

  try {
    await cluster.create(controller.signal);
    created = true;
    launching = true;
    await cluster.launch(run, controller.signal);
    report = await cluster.watch(run, controller.signal);
    launching = false;

    if (
      run.plan.lab.windows.length &&
      report.workers.find((w) => w.id === 'chaos')?.result?.restored !== true
    ) {
      await cluster.resetProxy();
    }
  } catch (error) {
    const interrupted = controller.signal.aborted;

    report.verdict = interrupted ? 'INCOMPLETE' : 'ERROR';
    report.error = diagnostic(interrupted ? controller.signal.reason : error);

    if (launching && !options.cleanup) {
      try {
        await cluster.stop();
      } catch (failure) {
        report.error += '; cleanup: ' + diagnostic(failure);
      }
    }
  } finally {
    clearTimeout(timer);
    process.off('SIGINT', cancel);
    process.off('SIGTERM', cancel);

    if (created && options.cleanup) {
      try {
        await cluster.clean();
      } catch (error) {
        report.verdict = 'ERROR';
        report.error = 'Cleanup failed: ' + diagnostic(error);
      }
    }
  }

  publish(report, options.format, options.output);
}

export async function lab(args: string[]) {
  if (!args.length || args.includes('--help') || args.includes('-h')) {
    console.log(help);

    return;
  }

  const { values, positionals } = parseArgs({
    args,
    allowPositionals: true,
    options: {
      backend: { type: 'string' },
      replicas: { type: 'string' },
      clients: { type: 'string' },
      duration: { type: 'string' },
      seed: { type: 'string' },
      monitoring: { type: 'boolean' },
      cleanup: { type: 'boolean' },
      timeout: { type: 'string' },
      output: { type: 'string' },
      format: { type: 'string' },
      json: { type: 'boolean' },
    },
  });
  const [action, name] = positionals;

  if (action === 'worker' || action === 'chaos') {
    if (args.length !== 1) {
      throw new Error(help);
    }

    const { runJob } = await import('./worker/job.js');

    return runJob(action);
  }

  if (positionals.length > 2) {
    throw new Error(help);
  }

  const format = values.format ?? 'json';

  if (!['json', 'junit', 'markdown'].includes(format)) {
    throw new Error('Invalid format');
  }

  if (action === 'list') {
    console.log(values.json ? JSON.stringify(list()) : list().join('\n'));

    return;
  }

  if (action === 'run' || action === 'describe') {
    if (!name) {
      throw new Error(help);
    }

    const plan = load(name, values);

    if (action === 'describe') {
      console.log(JSON.stringify(plan, null, 2));

      return;
    }

    const runId = 'r-' + randomBytes(8).toString('hex');

    await start(
      { runId, scenario: name, plan },
      {
        format,
        output: values.output,
        timeout: values.timeout
          ? seconds(values.timeout)
          : plan.lab.duration + 1200,
        cleanup: !!values.cleanup,
      },
    );

    return;
  }

  return manage(action, name, { format, output: values.output });
}

async function manage(
  action: string,
  name: string | undefined,
  options: Output,
) {
  if (
    !['watch', 'report', 'status', 'stop', 'clean', 'logs'].includes(action)
  ) {
    throw new Error(help);
  }

  if (name) {
    namespace(name);
  }

  if (action === 'clean' && !name) {
    throw new Error('clean requires an explicit run ID');
  }

  const cluster = await locate(name);

  if (action === 'clean') {
    return cluster.clean();
  }

  if (action === 'stop') {
    return cluster.stop();
  }

  if (action === 'logs') {
    console.log(await cluster.logs());

    return;
  }

  const run = await cluster.read();
  const report =
    action === 'watch' ? await cluster.watch(run) : await cluster.status(run);

  if (action === 'status') {
    console.log(JSON.stringify(report, null, 2));

    return;
  }

  publish(report, options.format, options.output);
}
