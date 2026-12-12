const ids = Array.from({ length: 6 }, (_, i) => `client-${i + 1}`);
export const profileNames = [
  'read-heavy',
  'write-heavy',
  'burst',
  'mixed',
  'subscriptions',
];
export function buildProfile(name, durationSeconds, batch) {
  const large = batch === 'large';
  return {
    name,
    durationSeconds: Number(durationSeconds),
    parameters: {
      readPercent:
        name === 'read-heavy' ? 90 : name === 'write-heavy' ? 10 : 50,
      batchEvents: large ? 15 : 8,
      payloadBytes: large ? 65536 : 1024,
      streams: 4,
      concurrency: 1,
      pauseMs: 100,
      burstEvents: name === 'burst' ? 60 : 0,
      burstEveryMs: 10000,
    },
  };
}
export function createDrafts() {
  const names = new Map(
    ids.map((id, i) => [
      id,
      [
        'read-heavy',
        'write-heavy',
        'burst',
        'mixed',
        'subscriptions',
        'read-heavy',
      ][i],
    ]),
  );
  return {
    get: (id) => names.get(id),
    set(id, name) {
      if (!ids.includes(id) || !profileNames.includes(name)) {
        throw new Error('Ungültiger Client oder Profil');
      }
      names.set(id, name);
    },
    plan(selected, duration, batch) {
      return Object.fromEntries(
        selected.map((id) => [
          id,
          buildProfile(names.get(id), duration, batch),
        ]),
      );
    },
  };
}
