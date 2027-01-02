const { spawnSync } = require('node:child_process');

const inProcess = process.env.E2E_BACKEND === 'dev';
const image = process.env.ADAPTER_TEST_IMAGE ?? 'factena:local';

if (!inProcess && !process.env.ADAPTER_TEST_IMAGE) {
  const build = spawnSync('docker', ['build', '--tag', image, '.'], {
    stdio: 'inherit',
  });

  if (build.error) console.error(build.error);
  if (build.status !== 0) process.exit(build.status ?? 1);
}

const jestArgs = process.argv.slice(2);
const backends = inProcess ? ['dev'] : ['container', 'kurrentdb'];
let exitCode = 0;

for (const backend of backends) {
  // Scavenging affects the whole database, so use only a disposable reference.
  const referenceSuites = process.env.KURRENTDB_TEST_CONNECTION_STRING
    ? 'streams'
    : '(streams|scavenge)';
  const suiteArgs =
    backend === 'kurrentdb'
      ? [
          '--testRegex',
          `/${referenceSuites}\\.e2e-spec\\.ts$`,
          '--passWithNoTests',
        ]
      : [];
  const result = spawnSync(
    process.execPath,
    [
      // The MongoDB driver imports Node built-ins inside Jest's VM.
      '--experimental-vm-modules',
      'node_modules/jest/bin/jest.js',
      '--config',
      './test/jest-e2e.json',
      '--runInBand',
      ...(process.env.FACTENA_JEST_REPORT_DIR
        ? [
            '--json',
            `--outputFile=${process.env.FACTENA_JEST_REPORT_DIR}/${backend}.json`,
          ]
        : []),
      ...jestArgs,
      ...suiteArgs,
    ],
    {
      stdio: 'inherit',
      env: { ...process.env, ADAPTER_TEST_IMAGE: image, E2E_BACKEND: backend },
    },
  );

  if (result.error) console.error(result.error);
  exitCode ||= result.status ?? 1;
}

process.exitCode = exitCode;
