const { spawn } = require('node:child_process');

const auditOptions = ['audit', '--fetch-retries=0', '--fetch-timeout=10000'];
const checks = [
  ['Code file size', 'scripts/check-file-size.mjs'],
  [
    'Adapter ESLint',
    'node_modules/eslint/bin/eslint.js',
    'src/**/*.ts',
    'test/**/*.ts',
  ],
  ['CLI ESLint', process.env.npm_execpath, '--prefix', 'cli', 'run', 'lint'],
  ['Adapter npm audit', process.env.npm_execpath, ...auditOptions],
  [
    'CLI npm audit',
    process.env.npm_execpath,
    '--prefix',
    'cli',
    ...auditOptions,
  ],
];

for (const [label, ...args] of checks) {
  const check = spawn(process.execPath, args, {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const output = [];

  check.stdout.on('data', (chunk) => output.push(chunk));
  check.stderr.on('data', (chunk) => output.push(chunk));
  check.on('error', (error) => output.push(Buffer.from(String(error))));
  check.on('close', (code) => {
    const status = code === 0 ? 'passed' : 'failed';
    console.log(`\n${label} (${status})`);
    process.stdout.write(Buffer.concat(output));
    if (code !== 0) process.exitCode = 1;
  });
}
