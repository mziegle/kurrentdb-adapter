import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';

test('current client states use an instant query and actual CPU/RSS metric names', async () => {
  const dashboard = JSON.parse(
    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Test-only override points at the provisioned dashboard inside the built image.
    await readFile(
      process.env.LAB_DASHBOARD_FILE ??
        new URL('../../monitoring/dashboards/lab.json', import.meta.url),
      'utf8',
    ),
  );

  assert.equal(dashboard.panels[0].targets[0].instant, true);
  assert.equal(dashboard.panels[0].targets[0].range, false);
  const expressions = dashboard.panels
    .flatMap((p) => p.targets.map((q) => q.expr))
    .join('\n');

  assert.match(expressions, /kurrent_lab_process_cpu_seconds_total/);
  assert.match(expressions, /kurrent_lab_process_resident_memory_bytes/);

  for (const id of [11, 12]) {
    assert.match(
      dashboard.panels.find((p) => p.id === id).targets[0].expr,
      /job="lab-chaos"/,
    );
  }

  assert.doesNotMatch(expressions, /vector\(0\)/);
});
