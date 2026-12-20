import test from 'node:test';
import assert from 'node:assert/strict';
import { Metrics } from '../../dist/lab/worker/metrics.js';

test('Prometheus escaping, cumulative counters and histogram buckets', () => {
  const m = new Metrics('x"\\\n');

  m.add('events', 'confirmed', 2);
  m.add('events', 'confirmed', 3);
  m.observe(0.2);
  m.observe(2);
  const text = m.text('idle');

  assert.ok(text.includes('client_id="x\\"\\\\\\n"'));
  assert.match(text, /outcome="confirmed"} 5/);
  assert.match(text, /le="0.25"} 1/);
  assert.match(text, /le="\+Inf"} 2/);
  assert.match(text, /duration_seconds_sum\{[^}]+} 2.2/);
  assert.throws(() => m.add('events', 'other', 1));
  assert.throws(() => m.add('events', 'confirmed', -1));
});

test('recovery outcomes have a finite allowlist independent from ACK/unknown counters', () => {
  const m = new Metrics('client-1');

  m.add('appends', 'resolved_present');
  m.add('events', 'resolved_present', 15);
  m.add('appends', 'resolved_absent');
  m.add('appends', 'recovery_conflict');
  assert.match(
    m.text('running'),
    /appends_total\{[^}]*outcome="resolved_present"} 1/,
  );
  assert.match(m.text('running'), /events_total\{[^}]*outcome="confirmed"} 0/);
  assert.throws(() => m.add('appends', 'run-unbounded'));
});
