import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { getEncoding } from 'js-tiktoken';

const limit = 5_500;
const encoding = getEncoding('o200k_base');
const paths = execFileSync(
  'git',
  ['ls-files', '-z', '--cached', '--others', '--exclude-standard', '--deduplicate'],
  { encoding: 'utf8' },
).split('\0');

let checked = 0;

for (const path of paths) {
  if (
    !/\.(?:[cm]?[jt]sx?|proto)$/.test(path) &&
    path.split('/').at(-1) !== 'Dockerfile'
  ) {
    continue;
  }

  let source;

  try {
    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- The check reads paths from the current Git working tree.
    source = readFileSync(path, 'utf8');
  } catch (error) {
    if (error.code === 'ENOENT') {
      continue;
    }

    throw error;
  }

  checked++;
  const count = encoding.encode(source, [], []).length;

  if (count > limit) {
    console.error(`${path}: ${count} tokens (limit: ${limit})`);
    process.exitCode = 1;
  }
}

if (!process.exitCode) {
  console.log(`Checked ${checked} code files against the ${limit}-token limit.`);
}
