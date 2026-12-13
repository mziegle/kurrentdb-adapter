import type { Parameters, Profile, ProfileName } from './contracts.js';

export const CLIENTS = Object.freeze(
  Array.from({ length: 6 }, (_, i) => `client-${i + 1}`),
);
export const PROFILES = Object.freeze([
  'read-heavy',
  'write-heavy',
  'burst',
  'mixed',
  'subscriptions',
]);

export function clientUrl(id: string) {
  if (!CLIENTS.includes(id) && id !== 'chaos') {
    throw new Error('Unbekannter Client');
  }

  return `http://${id}:8080`;
}

function validateParameters(parameters: Parameters) {
  const bounds = {
    readPercent: [1, 99],
    batchEvents: [1, 1024],
    payloadBytes: [256, 65536],
    streams: [1, 128],
    concurrency: [1, 8],
    pauseMs: [1, 60000],
    burstEvents: [0, 100000],
    burstEveryMs: [1000, 86400000],
  };

  if (
    !parameters ||
    typeof parameters !== 'object' ||
    Array.isArray(parameters) ||
    Object.keys(parameters).length !== Object.keys(bounds).length
  ) {
    throw new Error('Vollständige Parameter erforderlich');
  }

  for (const [k, [min, max]] of Object.entries(bounds)) {
    if (
      !Number.isSafeInteger(parameters[k as keyof Parameters]) ||
      parameters[k as keyof Parameters] < min ||
      parameters[k as keyof Parameters] > max
    ) {
      throw new Error(`Ungültig: ${k}`);
    }
  }

  if (
    Object.keys(parameters).some((k) => !Object.hasOwn(bounds, k)) ||
    parameters.concurrency > parameters.streams ||
    parameters.batchEvents * (parameters.payloadBytes + 512) > 1048576
  ) {
    throw new Error('Batch über 1 MiB oder ungültige Parallelität');
  }
}

export function validateStart(body: {
  name?: ProfileName;
  durationSeconds?: number;
  parameters?: Parameters;
}): Profile {
  const allowed = ['name', 'durationSeconds', 'parameters'];

  if (
    !body ||
    Array.isArray(body) ||
    typeof body !== 'object' ||
    Object.keys(body).some((k) => !allowed.includes(k))
  ) {
    throw new Error('Unbekannte Felder');
  }

  const name = body.name ?? 'mixed';
  const durationSeconds = body.durationSeconds ?? 120;

  if (!PROFILES.includes(name)) {
    throw new Error('Unbekanntes Profil');
  }

  if (
    !Number.isSafeInteger(durationSeconds) ||
    durationSeconds < 60 ||
    durationSeconds > 3600
  ) {
    throw new Error('Dauer: 60–3600 Sekunden');
  }

  const parameters = body.parameters ?? {
    readPercent: name === 'read-heavy' ? 90 : name === 'write-heavy' ? 10 : 50,
    batchEvents: 15,
    payloadBytes: 65536,
    streams: 4,
    concurrency: 1,
    pauseMs: 100,
    burstEvents: name === 'burst' ? 60 : 0,
    burstEveryMs: 10000,
  };

  validateParameters(parameters);

  return { name, durationSeconds, parameters };
}

export { Coordinator } from './coordinator.js';
