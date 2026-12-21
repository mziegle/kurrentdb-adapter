'use strict';
const { writeFile } = require('node:fs/promises');
const { parseOptions } = require('./config.cjs');
const { run } = require('./run.cjs');

async function main() {
  if (Number(process.versions.node.split('.')[0]) !== 26) throw new Error('Node 26 is required');
  const options = parseOptions(process.argv.slice(2));
  const result = await run(options);
  const json = JSON.stringify(result, null, 2);
  if (options.output) {
    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Explicit caller-selected local output path; no SDK data in path.
    await writeFile(options.output, `${json}\n`, { flag: 'wx', mode: 0o600 });
  }
  console.log(json);
  if (!result.ok) process.exitCode = 1;
}
main().catch(() => {
  console.error('Benchmark failed: check Node 26, arguments, endpoint and a new writable output path. SDK details suppressed.');
  process.exitCode = 1;
});
