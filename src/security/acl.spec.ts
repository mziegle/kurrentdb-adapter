import { evaluateAcl } from './acl';

describe('standalone stream ACL policy', () => {
  const alice = { username: 'contract-alice', groups: ['contract-readers'] };
  const bob = { username: 'contract-bob', groups: [] };
  const metadata = {
    $acl: {
      $r: 'contract-readers',
      $w: 'contract-alice',
      $mr: ['contract-readers'],
      $mw: ['contract-alice'],
      $d: [],
    },
  };
  const allowed = (
    action: 'read' | 'write' | 'delete' | 'metaread' | 'metawrite',
    principal: typeof alice | null,
    meta: unknown = metadata,
    stream = 'contract-secured',
  ) =>
    evaluateAcl({
      stream,
      action,
      principal,
      metadata: meta,
      defaultsKnown: true,
    });

  it('matches the secured reference group and username ACL contract', () => {
    for (const action of ['read', 'write', 'metaread', 'metawrite'] as const) {
      expect(allowed(action, alice)).toBe(true);
      expect(allowed(action, bob)).toBe(false);
    }
  });

  it('permits administrators even for empty roles', () => {
    expect(allowed('delete', { username: 'root', groups: ['$admins'] })).toBe(
      true,
    );
    expect(allowed('delete', bob)).toBe(false);
  });

  it('denies when defaults are unavailable even for administrators', () => {
    const request = {
      stream: 'normal',
      action: 'read' as const,
      principal: alice,
      metadata: {},
    };

    expect(evaluateAcl(request)).toBe(false);
    expect(
      evaluateAcl({
        ...request,
        principal: { username: 'root', groups: ['$admins'] },
      }),
    ).toBe(false);
  });

  it('uses ordinary and system defaults per missing operation', () => {
    expect(allowed('read', null, {}, 'normal')).toBe(false);
    expect(allowed('write', bob, {}, 'normal')).toBe(true);
    expect(allowed('read', bob, {}, '$system')).toBe(false);
    expect(allowed('write', bob, { $acl: { $r: 'other' } }, 'normal')).toBe(
      true,
    );
  });

  it('uses configured defaults only for operations omitted by the stream', () => {
    const request = {
      stream: 'normal',
      action: 'read' as const,
      principal: alice,
      metadata: { $acl: { $w: 'contract-bob' } },
      defaultsKnown: true,
      userDefault: { $r: ['contract-readers'] },
    };

    expect(evaluateAcl(request)).toBe(true);
    expect(evaluateAcl({ ...request, userDefault: { $r: ['other'] } })).toBe(
      false,
    );
    expect(evaluateAcl({ ...request, metadata: { $acl: { $r: [] } } })).toBe(
      false,
    );
    expect(evaluateAcl({ ...request, userDefault: { $r: null } })).toBe(false);
  });

  it('fails closed on malformed ACL and principal', () => {
    for (const meta of [
      { $acl: null },
      { $acl: { $r: 12 } },
      { $acl: { $w: [1] } },
      { $acl: [] },
    ]) {
      expect(allowed('read', alice, meta)).toBe(false);
    }
  });
});
