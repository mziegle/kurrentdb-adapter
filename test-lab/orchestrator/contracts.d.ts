export type ClientId =
  | 'client-1'
  | 'client-2'
  | 'client-3'
  | 'client-4'
  | 'client-5'
  | 'client-6';
export type TargetId = ClientId | 'chaos';
export type ProfileName =
  | 'read-heavy'
  | 'write-heavy'
  | 'burst'
  | 'mixed'
  | 'subscriptions';
export interface Parameters {
  readPercent: number;
  batchEvents: number;
  payloadBytes: number;
  streams: number;
  concurrency: number;
  pauseMs: number;
  burstEvents: number;
  burstEveryMs: number;
}
export interface Profile {
  name: ProfileName;
  durationSeconds: number;
  parameters: Parameters;
}
export interface ClientStatus {
  state: 'idle' | 'running' | 'stopping';
  clientId?: TargetId;
  runId?: string;
  profile?: Profile;
  metrics?: Record<string, unknown>;
  result?: unknown;
}
export type ClientRequest = (
  id: TargetId,
  path: '/status' | '/start' | '/stop',
  body?: Record<string, unknown>,
) => Promise<ClientStatus>;
export type RunPhase =
  | 'starting'
  | 'running'
  | 'finalizing'
  | 'incomplete'
  | 'stopping'
  | 'stopped'
  | 'finished'
  | 'failed'
  | 'interrupted'
  | 'unknown';
export interface TestRun {
  id: string;
  runId: string;
  phase: RunPhase;
  clients: ClientId[];
  attempted: ClientId[];
  profile?: Profile;
  profiles: Partial<Record<ClientId, Profile>>;
  durationSeconds: number;
  createdAt: string;
  startedAt?: string;
  endedAt?: string;
  deadline?: number;
  finalizationDeadline?: number;
  forcedStop?: boolean;
  error?: string;
  results: Record<string, unknown>;
}
