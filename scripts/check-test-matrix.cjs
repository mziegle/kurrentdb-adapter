'use strict';
const { execFileSync } = require('node:child_process');
const { readFileSync } = require('node:fs');
const { join, relative } = require('node:path');
const { stripVTControlCharacters } = require('node:util');
const root = join(__dirname, '..');
// Read-only inputs: CI reports and repository files selected by git ls-files.
// oxlint-disable-next-line security/detect-non-literal-fs-filename
const read = (path) => readFileSync(path, 'utf8');

function jestCases(report) {
  if (!report.success) {
    throw new Error('Jest failed');
  }
  const result = {};

  for (const suite of report.testResults) {
    const file = relative(root, suite.name);

    if (Object.hasOwn(result, file)) {
      throw new Error(`duplicate suite ${file}`);
    }
    result[file] = suite.assertionResults.map((test) => {
      if (test.status !== 'passed') {
        throw new Error(`${file}: ${test.status} ${test.title}`);
      }
      return [...test.ancestorTitles, test.title].join(' > ');
    });
  }

  return result;
}

function nodeCases(log) {
  const cases = [];

  for (const line of stripVTControlCharacters(log).split(/\r?\n/)) {
    const text = line.trimStart();

    if (!text.startsWith('✔ ') && !text.startsWith('﹣ ')) {
      continue;
    }
    const duration = text.lastIndexOf(' (');

    if (
      duration < 3 ||
      !/^\([\d.]+ms\)$/.test(text.slice(duration + 1).split(' #')[0])
    ) {
      throw new Error('Unrecognized Node test result');
    }

    const status = text.startsWith('✔ ') ? 'passed' : 'skipped';

    cases.push(`${status}: ${text.slice(2, duration)}`);
  }

  return cases;
}

function check(expected, actual) {
  for (const file of new Set([
    ...Object.keys(expected),
    ...Object.keys(actual),
  ])) {
    if (!Object.hasOwn(expected, file)) {
      throw new Error(`extra runner: ${file}`);
    }
    if (!Object.hasOwn(actual, file)) {
      throw new Error(`missing runner: ${file}`);
    }
    const want = new Set(expected[file]);
    const got = new Set(actual[file]);

    if (
      want.size !== expected[file].length ||
      got.size !== actual[file].length
    ) {
      throw new Error(`duplicate case: ${file}`);
    }
    for (const key of want) {
      if (!got.has(key)) throw new Error(`${file}: missing ${key}`);
    }
    for (const key of got) {
      if (!want.has(key)) throw new Error(`${file}: extra ${key}`);
    }
  }
}

function reports(dir, load = read) {
  const data = {};

  for (const phase of ['unit', 'container', 'kurrentdb']) {
    data[phase] = jestCases(JSON.parse(load(join(dir, `${phase}.json`))));
  }
  data.node = {};

  for (const phase of ['unit', 'security', 'posttest']) {
    const log = stripVTControlCharacters(load(join(dir, `${phase}.log`)));
    const segments = log.split(/^ℹ duration_ms [\d.]+\r?$/m);
    const tail = segments.pop();
    const incomplete = () => {
      throw new Error(`incomplete Node report: ${phase}`);
    };
    if (!segments.length || nodeCases(tail).length || /^ℹ /m.test(tail))
      incomplete();
    data.node[phase] = segments.flatMap((segment) => {
      const results = nodeCases(segment);
      const fields = [
        ...segment.matchAll(
          /^ℹ (tests|suites|pass|fail|cancelled|skipped|todo) (\d+)$/gm,
        ),
      ];
      const totals = Object.fromEntries(
        fields.map(([, key, value]) => [key, Number(value)]),
      );
      // Node prints one check mark per suite in addition to the tests.
      if (
        fields.length !== 7 ||
        Object.keys(totals).length !== 7 ||
        !totals.tests ||
        totals.fail ||
        totals.cancelled ||
        totals.todo ||
        totals.tests !== totals.pass + totals.skipped ||
        totals.skipped !==
          results.filter((result) => result.startsWith('skipped:')).length ||
        totals.tests + totals.suites !== results.length
      )
        incomplete();
      return results;
    });
  }
  return data;
}

function declarations(files) {
  const ts = require('typescript');
  const cases = [];
  for (const file of files) {
    const tree = ts.createSourceFile(
      file,
      read(join(root, file)),
      ts.ScriptTarget.Latest,
      true,
    );
    function visit(node) {
      if (
        ts.isCallExpression(node) &&
        ['test', 'it'].includes(node.expression.getText(tree))
      ) {
        const line =
          tree.getLineAndCharacterOfPosition(node.getStart()).line + 1;
        cases.push(
          `${file}:${line} ${node.arguments[0].getText(tree).slice(1, -1)}`,
        );
      }
      ts.forEachChild(node, visit);
    }
    visit(tree);
  }
  return cases;
}

function inventory(data) {
  const inv = require('../doc/test-inventar.json');
  const tracked = execFileSync('git', ['ls-files', '-z', 'src', 'test'], {
    cwd: root,
    encoding: 'utf8',
  }).split('\0');
  const entries = tracked.filter(
    (f) =>
      /\.(?:spec|e2e-spec|node-test|test)\.(?:ts|js|cjs)$/.test(f) ||
      (/^test\/.*\.(?:ts|js|cjs)$/.test(f) &&
        read(join(root, f)).includes('node:test')),
  );
  const wired = [
    'package.json',
    'scripts/run-mongodb-native-security-tests.cjs',
    '.github/workflows/ci.yml',
  ]
    .map((f) => read(join(root, f)))
    .join('\n');
  const files = (runner) =>
    inv.files.filter((row) => row.runner === runner).map((row) => row.path);
  const nodeFiles = entries.filter(
    (f) => !f.endsWith('.spec.ts') && !f.endsWith('.e2e-spec.ts'),
  );

  check(
    {
      support: inv.support.map((row) => row.path),
      entries: inv.files.map((row) => row.path),
      unit: files('Jest'),
      container: files('E2E'),
      node: files('Node CI'),
    },
    {
      support: tracked.filter(
        (f) => /^test\/.*\.(?:ts|js|cjs)$/.test(f) && !entries.includes(f),
      ),
      entries,
      unit: Object.keys(data.unit),
      container: Object.keys(data.container),
      node: nodeFiles.filter((f) => wired.includes(f)),
    },
  );

  check(
    {
      node: inv.nodeDeclarations.map(
        (row) => `${row.source}:${row.line} ${row.title}`,
      ),
    },
    { node: declarations(nodeFiles) },
  );
  for (const [helper, entry] of Object.entries(inv.nodeImports)) {
    const name = relative(require('node:path').dirname(entry), helper).replace(
      /\.ts$/,
      '',
    );
    if (!read(join(root, entry)).includes(`'./${name}'`))
      throw new Error(`missing import: ${helper}`);
  }

  for (const entry of inv.support) {
    if (!entry.runners) continue;
    for (const runner of entry.runners) {
      const rows = data.container[runner];
      if (
        !rows?.length ||
        (entry.group &&
          !rows.some((title) =>
            title
              .split(' > ')
              .some(
                (part) =>
                  part === entry.group ||
                  (entry.group.endsWith(':') && part.startsWith(entry.group)),
              ),
          ))
      ) {
        throw new Error(`unregistered group: ${entry.path} in ${runner}`);
      }
    }
  }
  for (const family of [
    'Streams',
    'Scavenge',
    'Write recovery',
    'Scavenge concurrency',
  ]) {
    const targets = {};

    for (const rows of [
      ...Object.values(data.container),
      ...Object.values(data.kurrentdb),
    ]) {
      for (const title of rows) {
        const [label, ...rest] = title.split(' > ');

        if (
          label.startsWith(`${family} contract: `) ||
          label.startsWith(`${family}: `)
        ) {
          (targets[label] ??= []).push(rest.join(' > '));
        }
      }
    }

    const values = Object.values(targets);

    if (
      values.length !== (family === 'Streams' || family === 'Scavenge' ? 3 : 2)
    ) {
      throw new Error(`missing target: ${family}`);
    }
    for (const group of values) {
      check({ [family]: values[0] }, { [family]: group });
    }
  }
}

if (require.main === module) {
  const expected = require('../doc/test-matrix.json');
  const actual = reports(process.argv[2]);

  for (const phase of Object.keys(actual)) {
    check(expected[phase], actual[phase]);
    console.log(
      `${phase}: ${Object.values(actual[phase]).flat().length} results checked`,
    );
  }

  inventory(actual);
}

module.exports = { check, jestCases, nodeCases, reports };
