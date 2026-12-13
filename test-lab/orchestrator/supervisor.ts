import { spawn as spawnProcess, type ChildProcess } from 'node:child_process';
type SupervisedChild = ChildProcess & { ended?: boolean };
type SupervisorOptions = {
  spawn?: (
    command: string,
    args: string[],
    options: { stdio: 'inherit'; detached: true },
  ) => ChildProcess;
  kill?: (pid: number, signal: NodeJS.Signals) => unknown;
  exit?: (code: number) => unknown;
  timeoutMs?: number;
};
import { pathToFileURL } from 'node:url';

export function supervise({
  spawn = spawnProcess,
  kill = (pid, signal) => process.kill(pid, signal),
  exit = (code) => process.exit(code),
  timeoutMs = 320000,
}: SupervisorOptions = {}) {
  const children: SupervisedChild[] = [];
  let stopping = false;
  let code = 0;
  let timer: NodeJS.Timeout | undefined;

  function signal(child: SupervisedChild, value: NodeJS.Signals) {
    if (child.ended || !child.pid) {
      return;
    }

    try {
      kill(-child.pid, value);
    } catch (e) {
      if (!(e instanceof Error) || !('code' in e) || e.code !== 'ESRCH') {
        console.error(
          'Child signal failed',
          e instanceof Error ? e.message : String(e),
        );
      }
    }
  }

  function stop(fatal = false) {
    if (fatal) {
      code = 1;
    }

    if (stopping) {
      return;
    }

    stopping = true;

    for (const child of children) {
      signal(child, 'SIGTERM');
    }

    timer = setTimeout(() => {
      code = 1;

      for (const child of children) {
        signal(child, 'SIGKILL');
      }
    }, timeoutMs);
    timer.unref();
  }

  const commands: [string, string[]][] = [
    [
      '/usr/share/grafana/bin/grafana',
      [
        'server',
        '--homepath=/usr/share/grafana',
        '--config=/etc/grafana/grafana.ini',
      ],
    ],
    ['/usr/local/bin/node', ['/app/orchestrator/dist/main.js']],
  ];

  for (const [command, args] of commands) {
    const child = spawn(command, args, {
      stdio: 'inherit',
      detached: true,
    }) as SupervisedChild;

    children.push(child);
    child.on('error', () => {
      child.ended = true;
      stop(true);

      if (children.every((c) => c.ended)) {
        exit(1);
      }
    });
    child.on('exit', () => {
      child.ended = true;

      if (!stopping) {
        stop(true);
      }

      if (children.every((c) => c.ended)) {
        clearTimeout(timer);
        exit(code);
      }
    });
  }

  const onSignal = () => stop();

  process.on('SIGTERM', onSignal);
  process.on('SIGINT', onSignal);

  return {
    stop,
    dispose: () => {
      clearTimeout(timer);
      process.off('SIGTERM', onSignal);
      process.off('SIGINT', onSignal);
    },
  };
}

if (
  process.argv[1] &&
  import.meta.url === pathToFileURL(process.argv[1]).href
) {
  supervise();
}
