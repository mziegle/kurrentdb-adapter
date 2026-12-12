import { spawn as spawnProcess } from 'node:child_process';
import { pathToFileURL } from 'node:url';
export function supervise({
  spawn = spawnProcess,
  kill = (pid, signal) => process.kill(pid, signal),
  exit = (code) => process.exit(code),
  timeoutMs = 320000,
} = {}) {
  const children = [];
  let stopping = false;
  let code = 0;
  let timer;
  function signal(child, value) {
    if (child.ended || !child.pid) {
      return;
    }
    try {
      kill(-child.pid, value);
    } catch (e) {
      if (e.code !== 'ESRCH') {
        console.error('Child signal failed', e.message);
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
  for (const [command, args] of [
    [
      '/usr/share/grafana/bin/grafana',
      [
        'server',
        '--homepath=/usr/share/grafana',
        '--config=/etc/grafana/grafana.ini',
      ],
    ],
    ['/usr/local/bin/node', ['/app/orchestrator/main.mjs']],
  ]) {
    // oxlint-disable-next-line security/detect-child-process -- Two constant executables and argument lists; no user input is executable.
    const child = spawn(command, args, { stdio: 'inherit', detached: true });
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
