import type {
  ClientId,
  TargetId,
  ClientRequest,
  ClientStatus,
  Profile,
  RunPhase,
  TestRun,
} from './contracts.js';

import { mkdir, readFile, writeFile, rename } from 'node:fs/promises';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { CLIENTS, clientUrl, validateStart } from './control.js';

export async function requestClient(
  id: TargetId,
  path: '/status' | '/start' | '/stop',
  body?: Record<string, unknown>,
): Promise<ClientStatus> {
  if (!['/start', '/stop', '/status'].includes(path)) {
    throw new Error('Unbekannter Pfad');
  }

  const response = await fetch(clientUrl(id) + path, {
    method: body ? 'POST' : 'GET',
    headers: body ? { 'content-type': 'application/json' } : {},
    body: body ? JSON.stringify(body) : undefined,
    redirect: 'error',
    signal: AbortSignal.timeout(path === '/stop' ? 45000 : 5000),
  });

  if (!response.ok) {
    throw new Error(`${id}: HTTP ${response.status}`);
  }

  return response.json() as Promise<ClientStatus>;
}

const incomplete = (run: TestRun) =>
  ['starting', 'running', 'finalizing', 'stopping', 'unknown'].includes(
    run.phase,
  );

function resolveProfiles(
  ids: ClientId[],
  body?: Partial<Profile>,
  profileMap?: Partial<Record<ClientId, Partial<Profile>>>,
) {
  const mapped = profileMap !== undefined;

  if (
    mapped &&
    (body !== undefined ||
      !profileMap ||
      typeof profileMap !== 'object' ||
      Array.isArray(profileMap) ||
      Object.keys(profileMap).length !== ids.length ||
      Object.keys(profileMap).some(
        (id) => !ids.some((client) => client === id),
      ) ||
      ids.some((id) => !Object.hasOwn(profileMap, id)))
  ) {
    throw new Error(
      'Profilplan muss genau die ausgewählten Clients enthalten; gemeinsames Profil nicht gleichzeitig erlaubt',
    );
  }

  const profile = mapped ? undefined : validateStart(body ?? {});
  const profiles = Object.fromEntries(
    ids.map((id) => [
      id,
      structuredClone(mapped ? validateStart(profileMap![id]!) : profile),
    ]),
  ) as Record<ClientId, Profile>;
  const durationSeconds = Math.max(
    ...Object.values(profiles).map((p) => p.durationSeconds),
  );

  return { profile, profiles, durationSeconds };
}

export class Coordinator {
  directory: string;
  request: ClientRequest;
  runs: TestRun[];
  busy: boolean;
  timer: NodeJS.Timeout | null;
  finishing?: { cancelled: boolean };
  /** @param {string} directory @param {import('./contracts').ClientRequest} request */
  constructor(directory: string, request: ClientRequest) {
    this.directory = directory;
    this.request = request;
    this.runs = [];
    this.busy = false;
    this.timer = null;
  }

  static async open(directory: string, request: ClientRequest = requestClient) {
    const c = new Coordinator(directory, request);

    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Directory is operator configuration, never an HTTP parameter.
    await mkdir(directory, { recursive: true, mode: 0o700 });

    try {
      // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Fixed filename beneath the operator-owned state directory.
      c.runs = JSON.parse(await readFile(join(directory, 'runs.json'), 'utf8'));

      if (!Array.isArray(c.runs)) {
        throw new Error('Invalid run state');
      }
    } catch (e) {
      if (!(e instanceof Error) || !('code' in e) || e.code !== 'ENOENT') {
        throw e;
      }
    }

    for (const run of c.runs.filter(incomplete)) {
      run.error =
        'Neustart: Lauf unterbrochen; kein automatischer Wiederanlauf';
      await c.cleanup(run, 'interrupted');
    }

    return c;
  }

  async save() {
    const path = join(this.directory, 'runs.json');

    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Both paths are fixed state filenames, not run IDs or HTTP input.
    await writeFile(path + '.tmp', JSON.stringify(this.runs), { mode: 0o600 });
    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Atomic replacement within the operator-owned state directory.
    await rename(path + '.tmp', path);
  }

  async statuses() {
    return Promise.all(
      ([...CLIENTS, 'chaos'] as TargetId[]).map(async (id) => {
        try {
          return {
            id,
            reachable: true,
            ...(await this.request(id, '/status')),
          };
        } catch (e) {
          return {
            id,
            state: 'unknown',
            reachable: false,
            error: e instanceof Error ? e.message : String(e),
          };
        }
      }),
    );
  }

  async get(id: string) {
    return this.runs.find((run) => run.id === id);
  }

  list() {
    return this.runs.slice(-50).reverse();
  }

  async start(
    ids: ClientId[],
    body?: Partial<Profile>,
    profileMap?: Partial<Record<ClientId, Partial<Profile>>>,
  ) {
    if (this.busy || this.runs.some(incomplete)) {
      throw new Error('Ein Lauf ist aktiv oder ungeklärt');
    }

    if (
      !Array.isArray(ids) ||
      !ids.length ||
      ids.length > 6 ||
      new Set(ids).size !== ids.length ||
      ids.some((id) => !CLIENTS.includes(id))
    ) {
      throw new Error('1–6 feste Clients auswählen');
    }

    const { profile, profiles, durationSeconds } = resolveProfiles(
      ids,
      body,
      profileMap,
    );

    this.busy = true;

    try {
      for (const id of ids) {
        const status = await this.request(id, '/status');

        if (status.state !== 'idle') {
          throw new Error(`${id}: nicht idle`);
        }
      }

      if (this.runs.length >= 500) {
        throw new Error(
          '500 Läufe erreicht; Zustand archivieren und Volume zurücksetzen',
        );
      }

      const id = randomUUID();
      const run: TestRun = {
        id,
        runId: id,
        phase: 'starting',
        clients: [...ids],
        attempted: [],
        profile,
        profiles,
        durationSeconds,
        createdAt: new Date().toISOString(),
        results: {},
      };

      this.runs.push(run);
      await this.save();

      try {
        for (const id of ids) {
          run.attempted.push(id);
          await this.save();
          const result = await this.request(id, '/start', {
            ...profiles[id],
            runId: run.id,
          });

          if (result.state !== 'running' || result.runId !== run.id) {
            throw new Error(`${id}: Start nicht bestätigt`);
          }
        }

        run.phase = 'running';
        run.startedAt = new Date().toISOString();
        run.deadline = Date.now() + durationSeconds * 1000;
        await this.save();
        this.timer = setTimeout(() => {
          this.finish(run.id).catch((e) =>
            console.error(
              'Bounded stop failed',
              e instanceof Error ? e.message : String(e),
            ),
          );
        }, durationSeconds * 1000);
        this.timer.unref();
      } catch (e) {
        run.error = e instanceof Error ? e.message : String(e);
        await this.cleanup(run, 'failed');
      }

      return structuredClone(run);
    } finally {
      this.busy = false;
    }
  }

  async finish(id: string, { graceMs = 90000, pollMs = 1000 } = {}) {
    const run = this.runs.find((r) => r.id === id);

    if (!run || !incomplete(run)) {
      return run;
    }

    const token = { cancelled: false };

    this.finishing = token;
    const admissionDeadline = Date.now() + graceMs;

    while (this.busy && !token.cancelled && Date.now() < admissionDeadline) {
      await new Promise((resolve) => setTimeout(resolve, pollMs));
    }

    if (token.cancelled) {
      return structuredClone(run);
    }

    if (this.busy) {
      run.phase = 'unknown';
      run.error =
        'Abschlusskoordination innerhalb des Nachlaufs nicht verfügbar';

      return structuredClone(run);
    }

    clearTimeout(this.timer ?? undefined);
    this.timer = null;
    this.busy = true;

    try {
      run.phase = 'finalizing';
      run.finalizationDeadline = admissionDeadline;
      await this.save();
    } finally {
      this.busy = false;
    }

    while (!token.cancelled && Date.now() < run.finalizationDeadline) {
      const statuses = await Promise.all(
        run.clients.map(async (client) => {
          try {
            return { client, status: await this.request(client, '/status') };
          } catch {
            return { client, status: null };
          }
        }),
      );

      if (token.cancelled) {
        return structuredClone(run);
      }

      if (
        !this.busy &&
        statuses.every(
          ({ status }) =>
            status?.state === 'idle' &&
            status.runId === run.id &&
            status.result &&
            typeof status.result === 'object',
        )
      ) {
        this.busy = true;

        try {
          for (const { client, status } of statuses) {
            run.results[client] = { stopped: false, status };
          }

          run.phase = 'finished';
          run.endedAt = new Date().toISOString();
          await this.save();

          return structuredClone(run);
        } finally {
          this.busy = false;
        }
      }

      await new Promise((resolve) => setTimeout(resolve, pollMs));
    }

    if (token.cancelled) {
      return structuredClone(run);
    }

    if (this.busy) {
      // Do not race another writer's runs.json.tmp. The durable running/finalizing state remains incomplete and is reconciled on restart.
      run.phase = 'unknown';
      run.error =
        'Nachlauf beendet, Abschlusskoordination beschäftigt; Stop muss abgeglichen werden';

      return structuredClone(run);
    }

    run.forcedStop = true;
    run.error =
      'Abschluss nach 90 Sekunden Nachlauf nicht bestätigt; erzwungener Stop, kein vollständiger Lauf';

    return this.stop(id, 'incomplete');
  }

  async cleanup(run: TestRun, phase: RunPhase) {
    run.phase = 'stopping';
    await this.save();
    let unknown = false;

    await Promise.all(
      run.attempted.map(async (id) => {
        try {
          const response = await this.request(id, '/stop', {});
          const status = await this.request(id, '/status');

          if (status.state !== 'idle') {
            throw new Error('Stop nicht bestätigt');
          }

          run.results[id] = { stopped: true, response, status };
        } catch (e) {
          unknown = true;
          run.results[id] = {
            stopped: false,
            error: e instanceof Error ? e.message : String(e),
          };
        }
      }),
    );
    run.phase = unknown ? 'unknown' : phase;
    run.endedAt = new Date().toISOString();
    await this.save();

    return structuredClone(run);
  }

  async stop(id: string, phase: RunPhase = 'stopped') {
    if (this.busy) {
      throw new Error('Koordination beschäftigt; erneut versuchen');
    }

    const run = this.runs.find((run) => run.id === id);

    if (!run) {
      throw new Error('Lauf nicht gefunden');
    }

    if (!incomplete(run)) {
      return structuredClone(run);
    }

    this.busy = true;
    this.dispose();

    try {
      return await this.cleanup(run, phase);
    } finally {
      this.busy = false;
    }
  }

  async stopClient(id: TargetId) {
    clientUrl(id);
    const run = this.runs.find(
      (r) => incomplete(r) && r.clients.some((client) => client === id),
    );

    if (run) {
      return this.stop(run.id);
    }

    if (this.busy) {
      throw new Error('Koordination beschäftigt');
    }

    this.busy = true;

    try {
      await this.request(id, '/stop', {});
      const status = await this.request(id, '/status');

      if (status.state !== 'idle') {
        throw new Error('Stop nicht bestätigt');
      }

      return status;
    } finally {
      this.busy = false;
    }
  }

  async chaosStart(body: Partial<Profile>) {
    if (this.busy) {
      throw new Error('Koordination beschäftigt');
    }

    const profile = validateStart(body);

    this.busy = true;

    try {
      return await this.request('chaos', '/start', {
        ...profile,
        runId: randomUUID(),
      });
    } catch (e) {
      try {
        await this.request('chaos', '/stop', {});
      } catch {
        /* Response remains failed; state is polled as unknown. */
      }

      throw e;
    } finally {
      this.busy = false;
    }
  }

  dispose() {
    if (this.finishing) {
      this.finishing.cancelled = true;
    }

    clearTimeout(this.timer ?? undefined);
    this.timer = null;
  }
}
