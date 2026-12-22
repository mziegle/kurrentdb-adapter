import { readFileSync, readdirSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { parse } from 'yaml';

export const root = fileURLToPath(new URL('../../../', import.meta.url));
const scenarios = new URL('./scenarios/', import.meta.url);

export function list() {
  // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Fixed repo-local directory relative to this module.
  return readdirSync(scenarios)
    .filter((file) => file.endsWith('.yaml'))
    .map((file) => file.slice(0, -5))
    .sort();
}

type Fields = Record<string, unknown>;

function object(value: unknown, keys: string): Fields {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error('Expected object with ' + keys);
  }

  for (const key of Object.keys(value)) {
    if (!keys.split(' ').includes(key)) {
      throw new Error('Unknown field ' + key);
    }
  }

  return value as Fields;
}

function number(value: unknown, min: number, max: number, field: string) {
  if (
    typeof value !== 'number' ||
    !Number.isSafeInteger(value) ||
    value < min ||
    value > max
  ) {
    throw new Error('Invalid ' + field);
  }

  return value;
}

export function seconds(value: unknown) {
  if (typeof value !== 'string') {
    throw new Error('Expected duration with unit s, m or h');
  }

  const match = /^(\d+)(s|m|h)$/.exec(value);

  if (!match) {
    throw new Error('Invalid duration ' + value);
  }

  return number(
    Number(match[1]) * (match[2] === 'h' ? 3600 : match[2] === 'm' ? 60 : 1),
    1,
    604800 + 3600,
    'duration',
  );
}

export type Overrides = {
  backend?: string;
  replicas?: string;
  clients?: string;
  duration?: string;
  seed?: string;
  monitoring?: boolean;
};
const profiles = [
  'mixed',
  'subscriptions',
  'read-heavy',
  'write-heavy',
  'burst',
];

function faults(input: unknown, duration: number, smoke: boolean) {
  if (!Array.isArray(input)) {
    throw new Error('Expected chaos windows');
  }

  let previous = smoke ? 5 : 20;

  return input.map((item: unknown) => {
    const fault = object(item, 'type after duration latency');
    const type = fault.type === 'disconnect' ? 'disable' : fault.type;

    if (type !== 'latency' && type !== 'disable' && type !== 'timeout') {
      throw new Error('Unknown fault');
    }

    const start = seconds(fault.after);
    const end = start + seconds(fault.duration);

    if (start < previous || end > duration - (smoke ? 10 : 30)) {
      throw new Error('Overlapping fault or insufficient baseline/recovery');
    }

    previous = end;
    const latency = fault.latency ?? '200ms';

    if (typeof latency !== 'string' || !/^\d+ms$/.test(latency)) {
      throw new Error('Expected latency in ms');
    }

    if (type !== 'latency' && fault.latency !== undefined) {
      throw new Error('Unexpected latency');
    }

    return {
      type,
      startMs: start * 1000,
      endMs: end * 1000,
      latency: number(Number(latency.slice(0, -2)), 1, 10000, 'latency'),
    };
  });
}

function mongoTopology(input: unknown, backend: string) {
  const mongo = object(input ?? {}, 'topology');
  const topology = mongo.topology ?? 'single';

  if (topology !== 'single' && topology !== 'replicaSet') {
    throw new Error('Invalid MongoDB topology');
  }

  if (topology === 'replicaSet' && backend !== 'mongodb') {
    throw new Error('MongoDB replicaSet topology requires MongoDB backend');
  }

  return topology;
}

export function plan(input: unknown, flags: Overrides = {}) {
  const scenario = object(
    input,
    'name deployment duration seed workloads config monitoring chaos assertions',
  );
  const deployment = object(scenario.deployment, 'backend adapter mongodb');
  const adapter = object(deployment.adapter, 'replicas');
  const backend = flags.backend ?? deployment.backend;

  if (backend !== 'postgres' && backend !== 'mongodb') {
    throw new Error('Invalid backend');
  }

  const topology = mongoTopology(deployment.mongodb, backend);

  const replicas = number(
    flags.replicas === undefined ? adapter.replicas : Number(flags.replicas),
    1,
    32,
    'replicas',
  );
  const seed = number(
    flags.seed === undefined ? scenario.seed : Number(flags.seed),
    0,
    4294967295,
    'seed',
  );
  const config = scenario.config ?? 'default';

  if (config !== 'default' && config !== 'smoke' && config !== 'soak') {
    throw new Error('Unknown config');
  }

  const duration = number(
    seconds(flags.duration ?? scenario.duration),
    config === 'default' ? 59 : 24,
    604800,
    'duration',
  );
  const monitoring =
    flags.monitoring ??
    object(scenario.monitoring ?? {}, 'enabled').enabled ??
    false;

  if (typeof monitoring !== 'boolean') {
    throw new Error('Invalid monitoring');
  }

  const workers = participants(scenario, flags.clients);
  const windows = faults(scenario.chaos ?? [], duration, config !== 'default');

  if (windows.length) {
    workers.push({ id: 'chaos', profile: 'mixed', concurrency: undefined });
  }

  return {
    backend,
    replicas,
    mongodb: { topology },
    lab: {
      enabled: true,
      config,
      monitoring,
      duration,
      seed,
      workers,
      windows,
    },
  };
}

function participants(scenario: Fields, clients?: string) {
  const assertions = object(
    scenario.assertions ?? {},
    'dataLoss duplicateEvents orderingViolations unresolvedWrites',
  );

  if (Object.values(assertions).some((v) => v !== 0)) {
    throw new Error('Only strict zero tolerance is supported');
  }

  if (!Array.isArray(scenario.workloads) || !scenario.workloads.length) {
    throw new Error('No workloads');
  }

  const profilesByClient = scenario.workloads.flatMap((item: unknown) => {
    const w = object(item, 'profile clients concurrency');
    const profile = w.profile;

    if (typeof profile !== 'string' || !profiles.includes(profile)) {
      throw new Error('Invalid profile');
    }

    const concurrency =
      w.concurrency === undefined
        ? undefined
        : number(w.concurrency, 1, 8, 'concurrency');

    return Array.from({ length: number(w.clients, 1, 32, 'clients') }, () => ({
      profile,
      concurrency,
    }));
  });
  const count = number(
    clients === undefined ? profilesByClient.length : Number(clients),
    1,
    32,
    'clients',
  );
  const workers = Array.from({ length: count }, (_, index) => ({
    id: 'client-' + (index + 1),
    ...profilesByClient[index % profilesByClient.length],
  }));

  return workers;
}

export type Plan = ReturnType<typeof plan>;

export function load(name: string, flags: Overrides = {}) {
  if (!list().includes(name)) {
    throw new Error('Unknown scenario ' + name);
  }

  // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Only filenames from the scenario directory are accepted.
  const source = readFileSync(new URL(name + '.yaml', scenarios), 'utf8');
  const data: unknown = parse(source, { maxAliasCount: 0 });

  if (
    object(
      data,
      'name deployment duration seed workloads config monitoring chaos assertions',
    ).name !== name
  ) {
    throw new Error('Scenario name mismatch');
  }

  return plan(data, flags);
}
