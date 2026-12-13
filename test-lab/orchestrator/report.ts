import { aggregate } from './aggregate.js';
const runId = process.argv[2];

if (!runId || !/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$/.test(runId)) {
  throw new Error('Usage: node test-lab/orchestrator/dist/report.js RUN_ID');
}

const statuses = await Promise.all(
  Array.from({ length: 6 }, async (_, i) => {
    try {
      const r = await fetch(`http://127.0.0.1:${2311 + i}/status`, {
        signal: AbortSignal.timeout(3000),
      });

      return r.ok ? r.json() : {};
    } catch {
      return {};
    }
  }),
);
const report = aggregate(statuses, runId);

console.log(JSON.stringify(report, null, 2));
process.exitCode = report.verdict === 'PASS' ? 0 : 1;
