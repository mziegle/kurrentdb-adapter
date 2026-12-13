import {
  loadConfig,
  roles,
  validate,
  type ProfileParameters,
} from './config.js';

export type WorkerSettings = {
  name: string;
  durationSeconds: number;
  seed: number;
  timeoutMs: number;
  maxBatches: number;
  logBudgetBytes: number;
  parameters: ProfileParameters;
};

export function options(
  body: Partial<WorkerSettings> & { runId?: unknown },
  selected: WorkerSettings,
): WorkerSettings {
  const allowed = [
    'name',
    'durationSeconds',
    'seed',
    'timeoutMs',
    'maxBatches',
    'parameters',
    'runId',
  ];

  if (
    !body ||
    typeof body !== 'object' ||
    Array.isArray(body) ||
    Object.keys(body).some((key) => !allowed.includes(key))
  ) {
    throw new Error('Invalid request fields');
  }

  const name = body.name ?? selected.name;

  if (![...roles, 'subscriptions'].includes(name)) {
    throw new Error('Unknown profile');
  }

  const config = loadConfig();
  const parameters =
    body.parameters ??
    (body.name
      ? config.profiles[name === 'subscriptions' ? 'mixed' : name]
      : selected.parameters);
  const merged = { ...selected, ...body, name, parameters };
  const checked = validate({
    ...config,
    durationSeconds: merged.durationSeconds,
    seed: merged.seed,
    timeoutMs: merged.timeoutMs,
    maxBatches: merged.maxBatches,
    profiles: { mixed: parameters },
  });

  return {
    name,
    durationSeconds: checked.durationSeconds,
    seed: checked.seed,
    timeoutMs: checked.timeoutMs,
    maxBatches: checked.maxBatches,
    logBudgetBytes: config.logBudgetBytes,
    parameters,
  };
}
