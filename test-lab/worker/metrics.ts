const escape = (s: string) =>
  String(s)
    .replaceAll('\\', '\\\\')
    .replaceAll('\n', '\\n')
    .replaceAll('"', '\\"');
const buckets = [
  0.005,
  0.01,
  0.025,
  0.05,
  0.1,
  0.25,
  0.5,
  1,
  2.5,
  5,
  10,
  30,
  Infinity,
];
const outcomes = [
  'confirmed',
  'unknown',
  'rejected',
  'verified',
  'resolved_present',
  'resolved_absent',
  'recovery_conflict',
];
const faults = ['latency', 'timeout', 'disable'];

export class Metrics {
  id: string;
  counts: Map<string, number>;
  latencies: number[];
  sum: number;
  count: number;
  bytes: number;
  readErrors: number;
  mismatches: number;
  lag: number | null;
  progress: number;
  active: string | null;

  constructor(id: string) {
    this.id = id;
    this.counts = new Map();
    this.latencies = buckets.map(() => 0);
    this.sum = 0;
    this.count = 0;
    this.bytes = 0;
    this.readErrors = 0;
    this.mismatches = 0;
    this.lag = null;
    this.progress = 0;
    this.active = null;
  }

  add(kind: string, outcome: string, n = 1) {
    if (
      !['events', 'appends'].includes(kind) ||
      !outcomes.includes(outcome) ||
      !Number.isSafeInteger(n) ||
      n < 0
    ) {
      throw new Error('Invalid counter');
    }

    const key = `${kind}:${outcome}`;

    this.counts.set(key, (this.counts.get(key) ?? 0) + n);
    this.progress = Date.now() / 1000;
  }

  action(fault: string, outcome: string) {
    if (
      !faults.includes(fault) ||
      !['applied', 'restored', 'failed'].includes(outcome)
    ) {
      throw new Error('Invalid action');
    }

    const key = `chaos:${fault}:${outcome}`;

    this.counts.set(key, (this.counts.get(key) ?? 0) + 1);
  }

  observe(seconds: number) {
    if (!Number.isFinite(seconds) || seconds < 0) {
      throw new Error('Invalid observation');
    }

    this.count++;
    this.sum += seconds;
    buckets.forEach((b, i) => {
      if (seconds <= b) {
        this.latencies[i]++;
      }
    });
  }

  text(state: string) {
    const id = `client_id="${escape(this.id)}"`;
    const lines: string[] = [];
    const put = (name: string, value: number, labels = '') =>
      lines.push(
        `kurrent_lab_${name}{${id}${labels ? ',' + labels : ''}} ${value}`,
      );

    for (const s of ['idle', 'running', 'stopping', 'failed']) {
      put('client_state', Number(state === s), `state="${s}"`);
    }

    for (const kind of ['events', 'appends']) {
      lines.push(`# TYPE kurrent_lab_${kind}_total counter`);

      for (const outcome of outcomes) {
        put(
          `${kind}_total`,
          this.counts.get(`${kind}:${outcome}`) ?? 0,
          `outcome="${outcome}"`,
        );
      }
    }

    lines.push('# TYPE kurrent_lab_append_duration_seconds histogram');
    buckets.forEach((b, i) =>
      put(
        'append_duration_seconds_bucket',
        this.latencies[i],
        `le="${b === Infinity ? '+Inf' : b}"`,
      ),
    );
    put('append_duration_seconds_sum', this.sum);
    put('append_duration_seconds_count', this.count);
    put('payload_bytes_total', this.bytes);
    put('read_errors_total', this.readErrors);
    put(
      'readback_mismatches_total',
      this.mismatches,
      'kind="identity_revision_content"',
    );

    if (this.lag !== null) {
      put('subscription_lag_seconds', this.lag);
    }

    put('last_progress_timestamp_seconds', this.progress);
    put('process_resident_memory_bytes', process.memoryUsage().rss);
    put(
      'process_cpu_seconds_total',
      (process.cpuUsage().user + process.cpuUsage().system) / 1000000,
    );

    for (const fault of faults) {
      put('chaos_active', Number(this.active === fault), `fault="${fault}"`);

      for (const outcome of ['applied', 'restored', 'failed']) {
        put(
          'chaos_actions_total',
          this.counts.get(`chaos:${fault}:${outcome}`) ?? 0,
          `fault="${fault}",outcome="${outcome}"`,
        );
      }
    }

    return lines.join('\n') + '\n';
  }
}
