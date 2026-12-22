import { readFileSync } from 'node:fs';
export type ProfileParameters = {
  readPercent: number;
  batchEvents: number;
  payloadBytes: number;
  streams: number;
  concurrency: number;
  pauseMs: number;
  burstEvents: number;
  burstEveryMs: number;
};
export type LabConfig = {
  version: number;
  durationSeconds: number;
  baselineSeconds: number;
  recoverySeconds: number;
  seed: number;
  timeoutMs: number;
  maxBatches: number;
  logBudgetBytes: number;
  profiles: Record<string, ProfileParameters>;
};

export const roles = ['read-heavy', 'write-heavy', 'burst', 'mixed'];

function integer(value: number, min: number, max: number, name: string) {
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    throw new Error(`Invalid ${name}`);
  }
}

function keys(object: unknown, allowed: string[]) {
  if (!object || typeof object !== 'object' || Array.isArray(object)) {
    throw new Error('Expected object');
  }

  for (const key of Object.keys(object)) {
    if (!allowed.includes(key)) {
      throw new Error(`Unknown field ${key}`);
    }
  }
}

export function validate(c: LabConfig) {
  keys(c, [
    'version',
    'durationSeconds',
    'baselineSeconds',
    'recoverySeconds',
    'seed',
    'timeoutMs',
    'maxBatches',
    'logBudgetBytes',
    'profiles',
  ]);
  integer(c.version, 1, 1, 'version');
  integer(c.durationSeconds, 20, 604800, 'durationSeconds');
  integer(c.baselineSeconds, 2, 86400, 'baselineSeconds');
  integer(c.recoverySeconds, 5, 86400, 'recoverySeconds');

  if (c.baselineSeconds + c.recoverySeconds + 9 > c.durationSeconds) {
    throw new Error('Insufficient chaos window');
  }

  integer(c.seed, 0, 4294967295, 'seed');
  integer(c.timeoutMs, 100, 30000, 'timeoutMs');
  integer(c.maxBatches, 1, 200000, 'maxBatches');
  integer(c.logBudgetBytes, 1048576, 134217728, 'logBudgetBytes');
  keys(c.profiles, roles);

  for (const p of Object.values(c.profiles)) {
    keys(p, [
      'readPercent',
      'batchEvents',
      'payloadBytes',
      'streams',
      'concurrency',
      'pauseMs',
      'burstEvents',
      'burstEveryMs',
    ]);
    integer(p.readPercent, 1, 99, 'readPercent');
    integer(p.batchEvents, 1, 1024, 'batchEvents');
    integer(p.payloadBytes, 256, 65536, 'payloadBytes');

    // Payload builder reserves identity space; allow 128 bytes for SDK envelope.
    if (p.batchEvents * (p.payloadBytes + 128) > 1048576) {
      throw new Error('Batch exceeds 1 MiB JSON budget');
    }

    integer(p.streams, 1, 128, 'streams');
    integer(p.concurrency, 1, Math.min(8, p.streams), 'concurrency');
    integer(p.pauseMs, 1, 60000, 'pauseMs');
    integer(p.burstEvents, 0, 100000, 'burstEvents');
    integer(p.burstEveryMs, 1000, 86400000, 'burstEveryMs');
  }

  return c;
}

export function random(seed: number) {
  let state = seed >>> 0;

  return () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;

    return state / 4294967296;
  };
}

export function loadConfig() {
  const name = process.env.LAB_CONFIG ?? 'default';

  if (!['default', 'smoke', 'soak'].includes(name)) {
    throw new Error('LAB_CONFIG must be default, smoke or soak');
  }

  const file = name === 'default' ? 'default.json' : 'smoke.json';
  const config = JSON.parse(
    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- The filename is one of two fixed bundled profiles.
    readFileSync(new URL('../profiles/' + file, import.meta.url), 'utf8'),
  ) as LabConfig;

  if (name === 'soak') {
    // Reserve room for readback and retries within the daily journal budget.
    for (const profile of Object.values(config.profiles)) {
      profile.pauseMs = 15000;
    }

    config.profiles.burst = {
      ...config.profiles.burst,
      streams: 1,
      concurrency: 1,
      readPercent: 99,
      batchEvents: 240,
      payloadBytes: 4096,
      burstEvents: 100000,
      burstEveryMs: 86400000,
    };
    config.durationSeconds = 86400;
    config.maxBatches = 10000;
  }

  return validate(config);
}
