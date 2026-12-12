import test from 'node:test';
import assert from 'node:assert/strict';
import { createDrafts, buildProfile } from './public/drafts.mjs';
test('six independent draft profiles build distinct plans without global mixed broadcast', () => {
  const drafts = createDrafts();
  const ids = Array.from({ length: 6 }, (_, i) => `client-${i + 1}`);
  assert.deepEqual(
    ids.map((id) => drafts.get(id)),
    [
      'read-heavy',
      'write-heavy',
      'burst',
      'mixed',
      'subscriptions',
      'read-heavy',
    ],
  );
  drafts.set('client-2', 'subscriptions');
  const plan = drafts.plan(ids, 120, 'large');
  assert.equal(plan['client-2'].name, 'subscriptions');
  assert.equal(plan['client-1'].name, 'read-heavy');
  assert.equal(
    drafts.plan(ids, 120, 'small')['client-2'].name,
    'subscriptions',
  );
  assert.equal(drafts.get('client-2'), 'subscriptions');
  assert.throws(() => drafts.set('client-7', 'mixed'));
  assert.throws(() => drafts.set('client-1', 'evil'));
  assert.equal(
    buildProfile('write-heavy', 120, 'small').parameters.readPercent,
    10,
  );
});
