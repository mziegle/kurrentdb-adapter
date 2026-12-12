import test from 'node:test';
import assert from 'node:assert/strict';
import { Metrics } from './metrics.mjs';
test('Prometheus escaping, cumulative counters and histogram buckets', () => {
 const m = new Metrics('x"\\\n'); m.add('events', 'confirmed', 2); m.add('events', 'confirmed', 3); m.observe(0.2); m.observe(2);
 const text = m.text('idle');
 assert.ok(text.includes('client_id="x\\"\\\\\\n"'));
 assert.match(text, /outcome="confirmed"} 5/);
 assert.match(text, /le="0.25"} 1/);
 assert.match(text, /le="\+Inf"} 2/);
 assert.match(text, /duration_seconds_sum\{[^}]+} 2.2/);
 assert.throws(() => m.add('events', 'other', 1));
 assert.throws(() => m.add('events', 'confirmed', -1));
});
