import { mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

export const exitCodes = {
  PASS: 0,
  FAIL: 1,
  INCOMPLETE: 2,
  DEGRADED: 3,
  ERROR: 4,
};
type Verdict = keyof typeof exitCodes;
export type Result = {
  error?: string;
  runId: string;
  clientId: string;
  verdict: string;
  verified?: boolean;
  complete?: boolean;
  stopped?: boolean;
  restored?: boolean;
  anomalies?: number;
  unknown?: number;
  ackEvents?: number;
  reads?: number;
};
type ContainerStatus = {
  name: string;
  image?: string;
  state: {
    waiting?: { reason?: string };
    terminated?: { message?: string; exitCode: number };
  };
};
export type Pod = {
  metadata: { labels: Record<string, string> };
  status: {
    phase: string;
    initContainerStatuses?: ContainerStatus[];
    containerStatuses?: ContainerStatus[];
  };
};

const imageErrors = new Set([
  'ErrImagePull',
  'ImagePullBackOff',
  'InvalidImageName',
  'ErrImageNeverPull',
]);

export function imageIssues(pods: Pod[]) {
  const issues = new Set<string>();

  for (const { status } of pods) {
    const containers = [
      ...(status.initContainerStatuses ?? []),
      ...(status.containerStatuses ?? []),
    ];

    for (const container of containers) {
      const reason = container.state.waiting?.reason;

      if (reason && imageErrors.has(reason)) {
        issues.add(reason + ' (' + (container.image ?? container.name) + ')');
      }
    }
  }

  if (issues.size) {
    return (
      [...issues].sort().join(', ') +
      '. Check registry access or import local images into the cluster. See deploy/README.md.'
    );
  }
}

export type Job = {
  metadata: { name: string };
  status?: { conditions?: { type: string; status: string }[] };
};

function classify(id: string, runId: string, pod: Pod) {
  const termination = pod.status.containerStatuses?.find(
    (c) => c.name === 'worker',
  )?.state.terminated;

  if (!termination?.message) {
    return;
  }

  try {
    const result = JSON.parse(termination.message) as Result;

    if (result.clientId !== id || result.runId !== runId) {
      return;
    }

    if (result.verdict === 'FAIL' || (result.anomalies ?? 0) > 0) {
      return { verdict: 'FAIL', result };
    }

    if (
      result.stopped !== false ||
      termination.exitCode !== 0 ||
      pod.status.phase !== 'Succeeded'
    ) {
      return { verdict: 'INCOMPLETE', result };
    }

    return verify(id, result);
  } catch {
    return;
  }
}

function verify(id: string, result: Result) {
  if (id === 'chaos') {
    return {
      verdict:
        result.restored === true && result.verdict === 'PASS'
          ? 'PASS'
          : 'INCOMPLETE',
      result,
    };
  }

  if (
    result.verified !== true ||
    result.complete !== true ||
    result.anomalies !== 0 ||
    !result.ackEvents ||
    !result.reads
  ) {
    return { verdict: 'INCOMPLETE', result };
  }

  if (result.verdict === 'DEGRADED' || (result.unknown ?? 0) > 0) {
    return { verdict: 'DEGRADED', result };
  }

  if (result.verdict === 'PASS' && result.unknown === 0) {
    return { verdict: 'PASS', result };
  }
}

export function aggregate(
  runId: string,
  expected: string[],
  jobs: Job[],
  pods: Pod[],
) {
  const workers = expected.map((id) => {
    const matches = pods.filter(
      (p) => p.metadata.labels['batch.kubernetes.io/job-name'] === id,
    );
    const job = jobs.find((j) => j.metadata.name === id);
    const condition = job?.status?.conditions?.find(
      (c) => c.status === 'True' && ['Failed', 'Complete'].includes(c.type),
    );
    const state =
      condition?.type ??
      (job ? (matches[0]?.status.phase ?? 'Pending') : 'Missing');
    const outcome =
      matches.length === 1 ? classify(id, runId, matches[0]) : undefined;
    const valid = state === 'Complete' || outcome?.verdict === 'FAIL';

    return {
      id,
      state,
      done: !!condition || !job,
      verdict: valid ? (outcome?.verdict ?? 'INCOMPLETE') : 'INCOMPLETE',
      result: outcome?.result,
    };
  });
  const done = workers.every((w) => w.done);
  let verdict: Verdict = 'PASS';

  if (workers.some((w) => w.verdict === 'FAIL')) {
    verdict = 'FAIL';
  } else if (
    !expected.length ||
    workers.some((w) => w.verdict === 'INCOMPLETE')
  ) {
    verdict = 'INCOMPLETE';
  } else if (workers.some((w) => w.verdict === 'DEGRADED')) {
    verdict = 'DEGRADED';
  }

  return { runId, done, verdict, workers };
}

export type Report = Omit<ReturnType<typeof aggregate>, 'verdict'> & {
  verdict: Verdict;
  error?: string;
  scenario?: string;
  plan?: unknown;
};
const escape = (s: string) =>
  s
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;');

export function render(report: Report, format: string) {
  const rows = report.workers.map((w) => [
    w.id,
    w.verdict,
    w.result?.error ?? w.state,
  ]);

  if (!rows.length || report.error) {
    rows.push(['run', report.verdict, report.error ?? 'Missing results']);
  }

  if (format === 'junit') {
    const failures = rows.filter(([, v]) => v !== 'PASS').length;

    return (
      '<testsuite name="' +
      escape(report.runId) +
      '" tests="' +
      rows.length +
      '" failures="' +
      failures +
      '">\n' +
      rows
        .map(
          ([id, v, state]) =>
            '<testcase name="' +
            escape(id) +
            '">' +
            (v === 'PASS'
              ? ''
              : '<failure message="' +
                escape(v) +
                '">' +
                escape(state) +
                '</failure>') +
            '</testcase>',
        )
        .join('\n') +
      '\n</testsuite>'
    );
  }

  if (format === 'markdown') {
    return (
      '# ' +
      report.runId +
      ' — ' +
      report.verdict +
      '\n\n| Worker | Verdict | State |\n|---|---|---|\n' +
      rows.map((row) => '| ' + row.join(' | ') + ' |').join('\n')
    );
  }

  return JSON.stringify(report, null, 2);
}

export function publish(report: Report, format: string, output?: string) {
  if (output) {
    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Explicit local CLI output directory.
    mkdirSync(output, { recursive: true });

    for (const [type, ext] of Object.entries({
      json: 'json',
      junit: 'xml',
      markdown: 'md',
    })) {
      // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Fixed filenames beneath the requested directory.
      writeFileSync(join(output, 'report.' + ext), render(report, type) + '\n');
    }
  }

  console.log(render(report, format));
  process.exitCode = exitCodes[report.verdict];
}
