import { spawnSync } from 'node:child_process';
import {
  cpSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const root = resolve(import.meta.dirname, '..');
const suites = {
  append: ['test/mongodb/mongodb-contract.e2e-spec.ts'],
  batch: [
    'src/streams/batch-append-session.spec.ts',
    'src/streams/batch-append-rejections.spec.ts',
  ],
  group: [
    'src/mongodb/group-commit.spec.ts',
    'src/mongodb/group-runner.spec.ts',
  ],
  scavenge: ['src/mongodb/mongodb-scavenge-safety.spec.ts'],
  postgres: ['test/streams.e2e-spec.ts'],
};

const mutations = [
  {
    suite: 'append',
    name: 'reject-any',
    file: 'src/mongodb/mongodb-append-expectation.ts',
    original: 'if (options.any !== undefined)',
    replacement: 'if (options.any === undefined)',
  },
  {
    suite: 'append',
    name: 'accept-stale-revision',
    file: 'src/mongodb/mongodb-append-expectation.ts',
    original: 'expected === current',
    replacement: 'expected !== current',
  },
  {
    suite: 'append',
    name: 'reject-revision-zero',
    file: 'src/mongodb/mongodb-append-expectation.ts',
    original: 'expected === current',
    replacement: '(expected !== 0 && expected === current)',
  },
  {
    suite: 'append',
    name: 'allow-no-stream-on-existing',
    file: 'src/mongodb/mongodb-append-expectation.ts',
    original:
      'return options.streamExists !== undefined || expected === current;',
    replacement:
      'return options.noStream !== undefined || options.streamExists !== undefined || expected === current;',
  },
  {
    suite: 'append',
    name: 'allow-stream-exists-on-missing',
    file: 'src/mongodb/mongodb-append-expectation.ts',
    original: 'return options.noStream !== undefined;',
    replacement:
      'return options.noStream !== undefined || options.streamExists !== undefined;',
  },
  {
    suite: 'batch',
    name: 'dispatch-incomplete-batch',
    file: 'src/streams/batch-append-session.ts',
    original: 'if (!message.isFinal)',
    replacement: 'if (false && !message.isFinal)',
  },
  {
    suite: 'batch',
    name: 'ignore-event-capacity',
    file: 'src/streams/batch-append-session.ts',
    original: 'if (events > MAX_SESSION_EVENTS - this.retainedEvents)',
    replacement:
      'if (false && events > MAX_SESSION_EVENTS - this.retainedEvents)',
  },
  {
    suite: 'batch',
    name: 'close-with-unfinished-writes',
    file: 'src/streams/batch-append-session.ts',
    original: 'this.activeWrites > 0 ||',
    replacement: 'false ||',
  },
  {
    suite: 'batch',
    name: 'reuse-rejected-correlation-id',
    file: 'src/streams/batch-append-session.ts',
    original: 'if (this.tombstones.has(correlationKey))',
    replacement: 'if (false && this.tombstones.has(correlationKey))',
  },
  {
    suite: 'group',
    name: 'retain-staged-results-across-retry',
    file: 'src/mongodb/group-commit.ts',
    original: 'this.#staged.clear();\n\n    return ++this.#attempt;',
    replacement: 'return ++this.#attempt;',
  },
  {
    suite: 'group',
    name: 'allow-incomplete-commit',
    file: 'src/mongodb/group-commit.ts',
    original: 'if (this.#staged.size !== this.members.length)',
    replacement: 'if (false && this.#staged.size !== this.members.length)',
  },
  {
    suite: 'group',
    name: 'seal-expired-writes',
    file: 'src/mongodb/group-commit.ts',
    original: 'if (this.#watchers.get(member)?.expired())',
    replacement: 'if (false && this.#watchers.get(member)?.expired())',
  },
  {
    suite: 'group',
    name: 'ignore-retained-byte-capacity',
    file: 'src/mongodb/group-commit.ts',
    original: 'bytes > this.#maxRetainedBytes - this.#retainedBytes',
    replacement: 'false',
  },
  {
    suite: 'scavenge',
    name: 'allow-any-nonempty-opt-in',
    file: 'src/mongodb/mongodb-event-store-lifecycle.ts',
    original: "process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE === 'true'",
    replacement: 'Boolean(process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE)',
  },
  {
    suite: 'postgres',
    name: 'allow-stale-append',
    file: 'src/postgres/postgres-event-store.service.ts',
    original:
      'if (matches) {\n      return null;\n    }\n\n    return {\n      wrongExpectedVersion:',
    replacement:
      'if (matches || expectedRevision !== undefined) {\n      return null;\n    }\n\n    return {\n      wrongExpectedVersion:',
  },
  {
    suite: 'postgres',
    name: 'reject-explicit-revision-zero',
    file: 'src/postgres/postgres-event-store.service.ts',
    original:
      'if (matches) {\n      return null;\n    }\n\n    return {\n      wrongExpectedVersion:',
    replacement:
      'if (matches && expectedRevision !== 0) {\n      return null;\n    }\n\n    return {\n      wrongExpectedVersion:',
  },
  {
    suite: 'postgres',
    name: 'return-empty-read-for-missing-stream',
    file: 'src/postgres/postgres-event-store-reader.ts',
    original:
      'if (getReadableCurrentRevision(streamState) === null) {\n      return [',
    replacement:
      'if (getReadableCurrentRevision(streamState) === null) {\n      return [];\n    }\n\n    if (false) {\n      return [',
  },
];

function runTests(workspace, suite, name) {
  const tests = suites[suite];
  const reportPath = join(workspace, `${name}.json`);
  const config = tests[0].startsWith('test/')
    ? ['--config', 'test/jest-e2e.json']
    : [];
  const filter =
    suite === 'postgres'
      ? [
          '--testNamePattern',
          'stale expected revisions|revision 0|missing stream|limits reads with maxCount',
        ]
      : [];
  const result = spawnSync(
    process.execPath,
    [
      '--experimental-vm-modules',
      'node_modules/jest/bin/jest.js',
      '--runInBand',
      '--reporters',
      'default',
      '--reporters',
      join(root, 'scripts', 'mutation-reporter.cjs'),
      ...config,
      ...filter,
      '--runTestsByPath',
      ...tests,
    ],
    {
      cwd: workspace,
      env: {
        ...process.env,
        E2E_BACKEND: 'dev',
        MUTATION_TEST_REPORT: reportPath,
      },
      encoding: 'utf8',
      timeout: 90_000,
      killSignal: 'SIGKILL',
    },
  );

  try {
    if (result.error) {
      throw result.error;
    }

    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Jest writes the report inside this run's private temporary directory.
    const report = JSON.parse(readFileSync(reportPath, 'utf8'));

    if (
      report.numRuntimeErrorTestSuites !== 0 ||
      report.numTotalTestSuites !== tests.length ||
      report.numPassedTests + report.numFailedTests === 0 ||
      result.status !== (report.numFailedTests > 0 ? 1 : 0)
    ) {
      throw new Error('Jest did not finish with usable test results');
    }

    return report;
  } catch (error) {
    process.stderr.write(result.stdout ?? '');
    process.stderr.write(result.stderr ?? '');

    throw new Error(`Mutation run '${name}' was inconclusive`, {
      cause: error,
    });
  }
}

function runMutations(workspace) {
  let killed = 0;
  let inconclusive = 0;

  for (const suite of Object.keys(suites)) {
    const baseline = runTests(workspace, suite, `baseline-${suite}`);

    if (baseline.numFailedTests > 0) {
      throw new Error(
        `Baseline failed for ${suite}\n${baseline.failureMessage}`,
      );
    }

    console.log(
      `Baseline passed for ${suite} (${baseline.numPassedTests} tests)`,
    );

    for (const { name, file, original, replacement } of mutations.filter(
      (mutation) => mutation.suite === suite,
    )) {
      const target = join(workspace, file);
      // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Mutation targets are fixed source paths in the temporary copy.
      const source = readFileSync(target, 'utf8');

      if (source.split(original).length !== 2) {
        throw new Error(
          `Update mutation '${name}' to match exactly once in ${file}`,
        );
      }

      try {
        // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Modify only the selected source file in the temporary copy.
        writeFileSync(
          target,
          source.replace(original, () => replacement),
        );
        const report = runTests(workspace, suite, name);

        if (
          report.numPassedTests + report.numFailedTests !==
          baseline.numPassedTests
        ) {
          throw new Error(`Mutation '${name}' changed the executed test count`);
        }

        if (report.numFailedTests > 0) {
          killed++;
          console.log(
            `Killed ${name} (${report.numFailedTests} failing tests)`,
          );
        } else {
          console.error(`Survived ${name} in ${file}`);
        }
      } catch (error) {
        inconclusive++;
        console.error(error);
      } finally {
        // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Restore the original contents in the temporary copy.
        writeFileSync(target, source);
      }
    }
  }

  console.log(`Killed ${killed}/${mutations.length} targeted mutations`);

  if (inconclusive > 0 || killed !== mutations.length) {
    process.exitCode = 1;
  }
}

const workspace = mkdtempSync(join(tmpdir(), 'kurrentdb-mutation-'));

try {
  for (const entry of [
    'package.json',
    'tsconfig.json',
    'src',
    'test',
    'proto',
    'generated',
  ]) {
    cpSync(join(root, entry), join(workspace, entry), { recursive: true });
  }

  // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Link installed dependencies into the private temporary copy.
  symlinkSync(
    join(root, 'node_modules'),
    join(workspace, 'node_modules'),
    'junction',
  );
  runMutations(workspace);
} finally {
  rmSync(workspace, { recursive: true, force: true });
}
