const { spawn, spawnSync, execFileSync } = require('node:child_process');
const { existsSync } = require('node:fs');

const [mode, ...options] = process.argv.slice(2);
const scenario = mode === 'stop' ? options.shift() || 'postgres' : mode;
const profiles = {
  dev: ['dev'],
  postgres: [],
  mongodb: ['mongodb'],
};
if (!Object.hasOwn(profiles, scenario)) throw new Error('Unknown scenario');
const namespace = process.env.KUBE_NAMESPACE || 'adapter-' + scenario;
const localHelm = '.tmp/helm/windows-amd64/helm.exe';
const helm = process.env.HELM || (existsSync(localHelm) ? localHelm : 'helm');
const flags = ['-n', namespace, '--wait', '--timeout', '8m'];
if (mode === 'stop') {
  execFileSync(
    helm,
    [
      'upgrade',
      'adapter',
      'deploy',
      ...flags,
      '--reuse-values',
      '--set',
      'paused=true',
    ],
    { stdio: 'inherit' },
  );
  process.exit(0);
}

const values = profiles[scenario].flatMap((name) => [
  '-f',
  'deploy/scenarios/' + name + '.yaml',
]);
execFileSync(
  helm,
  [
    'upgrade',
    '--install',
    'adapter',
    'deploy',
    '--create-namespace',
    ...flags,
    '--reset-values',
    ...values,
    ...options,
  ],
  { stdio: 'inherit' },
);

const children = [];
function stop(code) {
  for (const child of children) {
    if (!child.pid || child.exitCode !== null || child.signalCode) continue;
    // Windows package managers may wrap kubectl in a launcher.
    if (process.platform === 'win32') {
      spawnSync('taskkill', ['/pid', String(child.pid), '/t', '/f'], {
        stdio: 'ignore',
      });
    } else {
      child.kill();
    }
  }
  process.exit(code);
}
process.on('SIGINT', () => stop(130));
process.on('SIGTERM', () => stop(143));

function run(command, args, output) {
  const child = spawn(command, args, {
    stdio: ['inherit', output ? 'pipe' : 'inherit', 'inherit'],
  });
  children.push(child);
  child.on('error', (error) => {
    console.error(error);
    stop(1);
  });
  child.on('exit', (code) => stop(code ?? 1));
  if (output) child.stdout.on('data', output);
}

function forward(name, ports) {
  return new Promise((resolve) => {
    run(
      'kubectl',
      [
        '-n',
        namespace,
        'port-forward',
        '--address',
        '127.0.0.1',
        'svc/' + name,
        ports,
      ],
      (data) => {
        process.stdout.write(data);
        if (data.toString().includes('Forwarding from')) resolve();
      },
    );
  });
}

if (scenario === 'dev') {
  Promise.all([
    forward('postgres', '5432'),
    forward('mongodb', '27017'),
    forward('kurrentdb', '2114:2113'),
  ]).then(() =>
    run(process.execPath, [
      require.resolve('@nestjs/cli/bin/nest.js'),
      'start',
      '--watch',
    ]),
  );
} else {
  forward('adapter', '2113');
}
