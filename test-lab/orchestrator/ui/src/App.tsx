import { useEffect, useRef, useState } from 'react';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Alert, AlertDescription } from '@/components/ui/alert';
import { Input } from '@/components/ui/input';
import { Field, FieldGroup, FieldLabel } from '@/components/ui/field';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';

type ProfileName =
  | 'read-heavy'
  | 'write-heavy'
  | 'burst'
  | 'mixed'
  | 'subscriptions';
type Client = {
  id: string;
  reachable: boolean;
  state: string;
  error?: string;
  runId?: string;
  profile?: { name: string };
};
type Profile = {
  name: ProfileName;
  durationSeconds: number;
  parameters: Record<string, number>;
};
type Run = {
  id: string;
  phase: string;
  clients: string[];
  profiles?: Record<string, Profile>;
  profile?: Profile;
  error?: string;
  deadline?: number;
};
type Status = { clients: Client[]; tests: Run[] };
const ids = Array.from({ length: 6 }, (_, index) => `client-${index + 1}`);
const names: ProfileName[] = [
  'read-heavy',
  'write-heavy',
  'burst',
  'mixed',
  'subscriptions',
];
const labels: Record<ProfileName, string> = {
  'read-heavy': 'Leseintensiv',
  'write-heavy': 'Schreibintensiv',
  burst: 'Lastspitzen',
  mixed: 'Gemischt',
  subscriptions: 'Abonnements',
};

function profile(
  name: ProfileName,
  durationSeconds: number,
  batch: string,
): Profile {
  const large = batch === 'large';

  return {
    name,
    durationSeconds,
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

async function api<T>(path: string, payload?: unknown): Promise<T> {
  const response = await fetch(path, {
    method: payload === undefined ? 'GET' : 'POST',
    headers:
      payload === undefined ? {} : { 'content-type': 'application/json' },
    body: payload === undefined ? undefined : JSON.stringify(payload),
  });
  const result = await response.json();

  if (!response.ok) {
    throw new Error(
      result.error ?? result.errorMessage ?? `HTTP ${response.status}`,
    );
  }

  return result as T;
}

export default function App() {
  const [data, setData] = useState<Status>({ clients: [], tests: [] });
  const [selected, setSelected] = useState<string[]>(ids);
  const [drafts, setDrafts] = useState<Record<string, ProfileName>>(
    Object.fromEntries(ids.map((id, i) => [id, names[i % names.length]])),
  );
  const [duration, setDuration] = useState(120);
  const [batch, setBatch] = useState('large');
  const [chaosProfile, setChaosProfile] = useState<ProfileName>('mixed');
  const [confirm, setConfirm] = useState(false);
  const [error, setError] = useState('');
  const [updated, setUpdated] = useState('Status wird geladen …');
  const [acting, setActing] = useState(false);
  const busy = useRef(false);

  const refresh = async () => {
    try {
      setData(await api<Status>('/api/clients'));
      setUpdated(`Abgefragt: ${new Date().toLocaleTimeString('de-DE')}`);
    } catch (e) {
      setError(String(e));
      setUpdated('Statusabfrage fehlgeschlagen');
    }
  };

  useEffect(() => {
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout>;

    const poll = async () => {
      if (!busy.current) {
        await refresh();
      }

      if (!cancelled) {
        timer = setTimeout(poll, 2500);
      }
    };

    void poll();

    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, []);

  const act = async (action: () => Promise<unknown>) => {
    if (busy.current) {
      return;
    }

    busy.current = true;
    setActing(true);
    setError('');

    try {
      await action();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      await refresh();
      busy.current = false;
      setActing(false);
    }
  };

  const chaos = data.clients.find((c) => c.id === 'chaos');

  return (
    <main className="mx-auto flex max-w-7xl flex-col gap-6 p-6">
      <header className="flex items-center justify-between">
        <div>
          <p className="text-muted-foreground">KURRENTDB ADAPTER</p>
          <h1 className="text-3xl font-semibold">Testlabor</h1>
        </div>
        <a
          href="/grafana/d/lab/teslabor?orgId=1"
          target="_blank"
          rel="noopener"
        >
          Grafana öffnen ↗
        </a>
      </header>
      {error && (
        <Alert variant="destructive" role="alert">
          <AlertDescription>{error}</AlertDescription>
        </Alert>
      )}
      <Card>
        <CardHeader>
          <CardTitle>Clients steuern</CardTitle>
          <p className="text-muted-foreground">{updated}</p>
          <p className="text-muted-foreground">
            Keine automatische Last. Maximal ein koordinierter Lauf. Stop eines
            beteiligten Clients beendet den gesamten Lauf.
          </p>
        </CardHeader>
        <CardContent className="flex flex-col gap-4">
          <form
            onSubmit={(e) => {
              e.preventDefault();
              void act(() =>
                api('/api/tests', {
                  clients: selected,
                  profiles: Object.fromEntries(
                    selected.map((id) => [
                      id,
                      profile(drafts[id], duration, batch),
                    ]),
                  ),
                }),
              );
            }}
          >
            <FieldGroup className="flex flex-row flex-wrap items-end">
              <Field>
                <FieldLabel htmlFor="duration">
                  Gemeinsame Dauer (Sekunden)
                </FieldLabel>
                <Input
                  id="duration"
                  type="number"
                  min={60}
                  max={3600}
                  required
                  value={duration}
                  onChange={(e) => setDuration(Number(e.target.value))}
                />
              </Field>
              <Field>
                <FieldLabel htmlFor="batch">Batchgröße</FieldLabel>
                <select
                  id="batch"
                  value={batch}
                  onChange={(e) => setBatch(e.target.value)}
                >
                  <option value="large">≈ 1 MiB</option>
                  <option value="small">Klein (8 × 1 KiB)</option>
                </select>
              </Field>
              <Button type="submit" disabled={acting}>
                Auswahl starten
              </Button>
              <Button
                type="button"
                variant="outline"
                disabled={acting}
                onClick={() =>
                  void act(async () => {
                    const failures: string[] = [];

                    for (const id of ids) {
                      try {
                        await api(`/api/clients/${id}/stop`, {});
                      } catch (e) {
                        failures.push(String(e));
                      }
                    }

                    if (failures.length) {
                      throw new Error(failures.join('\n'));
                    }
                  })
                }
              >
                Alle stoppen
              </Button>
            </FieldGroup>
          </form>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>
                  <input
                    type="checkbox"
                    aria-label="Alle auswählen"
                    checked={selected.length === ids.length}
                    onChange={(e) => setSelected(e.target.checked ? ids : [])}
                  />
                </TableHead>
                <TableHead>Client</TableHead>
                <TableHead>Zustand</TableHead>
                <TableHead>Nächstes Profil</TableHead>
                <TableHead>Aktuelles Profil</TableHead>
                <TableHead>Lauf</TableHead>
                <TableHead>Aktionen</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {data.clients
                .filter((c) => c.id !== 'chaos')
                .map((client) => (
                  <TableRow key={client.id}>
                    <TableCell>
                      <input
                        type="checkbox"
                        aria-label={`${client.id} auswählen`}
                        checked={selected.includes(client.id)}
                        onChange={(e) =>
                          setSelected(
                            e.target.checked
                              ? [...selected, client.id]
                              : selected.filter((id) => id !== client.id),
                          )
                        }
                      />
                    </TableCell>
                    <TableCell>{client.id}</TableCell>
                    <TableCell>
                      {client.reachable
                        ? client.state
                        : `Unbekannt · ${client.error}`}
                    </TableCell>
                    <TableCell>
                      <select
                        aria-label={`${client.id} Profil für nächsten Start`}
                        value={drafts[client.id]}
                        onChange={(e) =>
                          setDrafts({
                            ...drafts,
                            [client.id]: e.target.value as ProfileName,
                          })
                        }
                      >
                        {names.map((n) => (
                          <option key={n} value={n}>
                            {labels[n]}
                          </option>
                        ))}
                      </select>
                    </TableCell>
                    <TableCell>{client.profile?.name ?? '—'}</TableCell>
                    <TableCell>{client.runId ?? '—'}</TableCell>
                    <TableCell>
                      <div className="flex gap-2">
                        <Button
                          disabled={
                            acting ||
                            !client.reachable ||
                            client.state !== 'idle'
                          }
                          onClick={() =>
                            void act(() =>
                              api(
                                `/api/clients/${client.id}/start`,
                                profile(drafts[client.id], duration, batch),
                              ),
                            )
                          }
                        >
                          Start
                        </Button>
                        <Button
                          variant="outline"
                          disabled={acting}
                          onClick={() =>
                            void act(() =>
                              api(`/api/clients/${client.id}/stop`, {}),
                            )
                          }
                        >
                          Stop
                        </Button>
                      </div>
                    </TableCell>
                  </TableRow>
                ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
      <Card>
        <CardHeader>
          <CardTitle>Chaos</CardTitle>
          <p>
            {chaos?.reachable
              ? `Zustand: ${chaos.state}`
              : 'Zustand unbekannt – keine bestätigte Entwarnung'}
          </p>
        </CardHeader>
        <CardContent className="flex flex-wrap items-center gap-4">
          <label>
            Profil{' '}
            <select
              value={chaosProfile}
              onChange={(e) => setChaosProfile(e.target.value as ProfileName)}
            >
              {names.map((n) => (
                <option key={n} value={n}>
                  {labels[n]}
                </option>
              ))}
            </select>
          </label>
          <label>
            <input
              type="checkbox"
              checked={confirm}
              onChange={(e) => setConfirm(e.target.checked)}
            />{' '}
            Chaos bestätigen
          </label>
          <Button
            disabled={acting || !confirm}
            onClick={() =>
              void act(() =>
                api('/api/clients/chaos/start', {
                  confirm,
                  profile: profile(chaosProfile, duration, batch),
                }),
              )
            }
          >
            Chaos starten
          </Button>
          <Button
            variant="outline"
            disabled={acting}
            onClick={() => void act(() => api('/api/clients/chaos/stop', {}))}
          >
            Chaos stoppen
          </Button>
        </CardContent>
      </Card>
      <Card>
        <CardHeader>
          <CardTitle>Testläufe</CardTitle>
        </CardHeader>
        <CardContent className="flex flex-col gap-4">
          {data.tests.length === 0 && <p>Noch keine Tests gestartet.</p>}
          {data.tests.map((run) => (
            <div key={run.id} className="flex flex-wrap items-center gap-3">
              <code>{run.id}</code>
              <strong>{run.phase}</strong>
              <span>
                {run.clients
                  .map(
                    (id) =>
                      `${id}: ${(run.profiles?.[id] ?? run.profile)?.name ?? '—'} / ${(run.profiles?.[id] ?? run.profile)?.durationSeconds ?? '—'}s`,
                  )
                  .join(' · ')}
              </span>
              {run.error && <span>{run.error}</span>}
              {[
                'running',
                'starting',
                'finalizing',
                'stopping',
                'unknown',
              ].includes(run.phase) && (
                <Button
                  variant="outline"
                  disabled={acting}
                  onClick={() =>
                    void act(() => api('/api/tests/stop', { id: run.id }))
                  }
                >
                  Lauf stoppen / abgleichen
                </Button>
              )}
              {run.deadline && run.phase === 'running' && (
                <small>
                  Restzeit höchstens{' '}
                  {Math.max(0, Math.ceil((run.deadline - Date.now()) / 1000))}s
                  · kein Erfolgsnachweis
                </small>
              )}
            </div>
          ))}
        </CardContent>
      </Card>
    </main>
  );
}
