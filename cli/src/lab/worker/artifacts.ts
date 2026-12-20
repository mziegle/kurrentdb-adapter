import {
  mkdirSync,
  openSync,
  writeSync,
  fsyncSync,
  closeSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';

export function artifacts(options: {
  clientId: string;
  runId: string;
  logBudgetBytes: number;
}) {
  if (
    !/^(client-([1-9]|[12]\d|3[0-2])|chaos)$/.test(options.clientId) ||
    !/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$/.test(options.runId)
  ) {
    throw new Error('Invalid artifact identity');
  }

  const dir = join('/artifacts', options.clientId, options.runId);

  // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Both path components are validated safe identities beneath the fixed artifact root.
  mkdirSync(dir, { recursive: true });
  // Exclusive ledger creation also prevents run reuse across process restarts.
  // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Validated run directory, fixed filename, exclusive creation.
  const fd = openSync(join(dir, 'ledger.jsonl'), 'wx');
  let bytes = 0;

  return {
    dir,
    log(record: Record<string, unknown>) {
      const line =
        JSON.stringify({ at: new Date().toISOString(), ...record }) + '\n';

      bytes += Buffer.byteLength(line);

      if (bytes > options.logBudgetBytes) {
        throw new Error('Ledger budget exceeded');
      }

      writeSync(fd, line);
      fsyncSync(fd);
    },
    finish(report: { verdict: string }) {
      // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Validated run directory and fixed report filename.
      writeFileSync(join(dir, 'summary.json'), JSON.stringify(report, null, 2));
      // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Validated run directory and fixed report filename.
      writeFileSync(
        join(dir, 'report.md'),
        `# ${options.clientId} / ${options.runId}\n\nVerdict: **${report.verdict}**\n\n\`\`\`json\n${JSON.stringify(report, null, 2)}\n\`\`\`\n`,
      );
      fsyncSync(fd);
      closeSync(fd);
    },
  };
}
