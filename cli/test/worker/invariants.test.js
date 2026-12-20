import test from 'node:test';
import assert from 'node:assert/strict';
import {
  body,
  eventId,
  checkEvent,
  verdict,
} from '../../dist/lab/worker/invariants.js';
const o = {
  runId: 'r',
  clientId: 'client1',
  parameters: { payloadBytes: 1024 },
};

test('readback catches wrong identity, duplicate revision, gaps and changed content', () => {
  const event = {
    streamId: 's',
    revision: 0,
    id: eventId(o, 0, 0),
    type: 'SoakEvent',
    data: body(o, 0, 0),
  };

  assert.equal(checkEvent(event, o, { index: 0, name: 's' }, 0), true);

  for (const patch of [
    { streamId: 'other' },
    { revision: 1n },
    { id: 'bad' },
    { data: { ...event.data, padding: 'bad' } },
  ]) {
    assert.equal(
      checkEvent({ ...event, ...patch }, o, { index: 0, name: 's' }, 0),
      false,
    );
  }

  assert.equal(checkEvent(event, o, { index: 0, name: 's' }, 1), false);
});

test('no successful verdict with unknown, missing verification, or incomplete work', () => {
  const good = {
    complete: true,
    verified: true,
    anomalies: 0,
    unknown: 0,
    reads: 1,
    ackEvents: 1,
    errorsOutsideChaos: 0,
  };

  assert.equal(verdict(good), 'PASS');
  assert.equal(verdict({ ...good, unknown: 1 }), 'DEGRADED');

  for (const patch of [
    { complete: false },
    { verified: false },
    { reads: 0 },
    { ackEvents: 0 },
    { burstRequestedEvents: 100000, burstAcknowledgedEvents: 1 },
  ]) {
    assert.equal(verdict({ ...good, ...patch }), 'INCOMPLETE');
  }

  assert.equal(verdict({ ...good, anomalies: 1 }), 'FAIL');
});
