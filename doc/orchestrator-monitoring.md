# Orchestrator und Monitoring des lokalen Testlabors

## Individuelle Profile und natürlicher Abschluss

Jede Clientzeile hat einen unabhängigen lokalen Entwurf „Profil für nächsten Start“, getrennt vom tatsächlich aktiven/zuletzt gemeldeten Profil. Statuspolling überschreibt diese Entwürfe nicht. Startverteilung: client-1 `read-heavy`, client-2 `write-heavy`, client-3 `burst`, client-4 `mixed`, client-5 `subscriptions`, client-6 `read-heavy`. **Diese Auswahl startet keine Last.** „Auswahl starten“ sendet die einzelnen Profile als einen koordinierten Plan; individuelles Starten nutzt den Entwurf derselben Zeile. Dauer und Batchauswahl werden in der UI gemeinsam verwendet; die REST-API unterstützt darüber hinaus individuelle begrenzte Dauern. Das globale Profilfeld steuert nur noch das ausdrücklich gestartete Chaos.

Nach der längsten geplanten Dauer wechselt der Lauf in `finalizing`: Der Orchestrator wartet bis zu 90 Sekunden auf zugehörige Idle-Statusantworten mit exakt derselben Run-ID und vorhandenen Worker-Ergebnissen. Er sendet dabei **keinen Stop**, damit Final-Readback und Verifikation nicht abgebrochen werden. Beschäftigte kurzzeitige Chaos-Koordination wird innerhalb dieses begrenzten Nachlaufs erneut geprüft, nicht als verlorenes Timerereignis verworfen. Bestätigtes natürliches Ende ergibt `finished`, wobei die einzelnen originalen Worker-Verträge/Verifikationsverdicts maßgeblich bleiben; `finished` ist kein pauschales PASS. Nach unbestätigtem Nachlauf wird Stop erzwungen und `incomplete` gespeichert, bei nicht bestätigtem Cleanup `unknown`. Bleibt eine andere Koordination selbst am Nachlaufende beschäftigt, bleibt der Lauf konservativ `unknown`; der bereits persistierte unvollständige Zustand erzwingt beim Neustart Abgleich. Ein manueller Stop bleibt ein ausdrücklicher Abbruch und beendet auch eine laufende Abschlussbeobachtung. Gleichzeitige Stop-Anfragen lassen nur einen Cleanup-Schreiber zu.

Chaos-Dashboard-Panels filtern auf `job="lab-chaos"`, damit die von Clientprozessen ebenfalls exportierten Nullserien nicht die tatsächliche Fault-Zeitachse verfälschen.

## Start und Zugriff

Aus dem Repository-Verzeichnis, nur als eigenes Compose-Projekt starten:

```sh
docker compose -p kurrentdb-lab -f docker-compose.soak.yml -f docker-compose.monitoring.yml up -d --build --wait
# UI: http://localhost:3000/
# Grafana: http://localhost:3000/grafana/d/lab/testlabor
```

Alle sechs Clients starten **idle**; Chaos bleibt **aus**. Das Starten von Compose startet keinen Test und keine automatische Warteschlange. Die UI wählt Clients, Profil, eine endliche Dauer und kleine oder ungefähr 1-MiB-Batches. Individuelles Starten wird ebenfalls als koordinierter Lauf gespeichert. Maximal ein Clientlauf ist aktiv/ungeklärt. Der Stop eines beteiligten Clients stoppt den gesamten Lauf; „Alle stoppen“ stoppt alle sechs Clients. Chaos hat absichtlich getrennte Start-/Stop-Schaltflächen und eine zusätzliche Bestätigung.

Die UI bindet ausschließlich an Loopback. Android/Remote-Zugriff ist über einen ausdrücklich freigegebenen privaten Tailscale-Serve-HTTPS-Endpunkt oder SSH-Tunnel möglich; diese ungeschützte Steuerung **nicht** auf `0.0.0.0` veröffentlichen und kein Funnel aktivieren. Für den privaten HTTPS-Proxy beim Start den exakten Origin ohne abschließenden Slash setzen: `ORCHESTRATOR_PUBLIC_ORIGIN=https://minipc.tailee65a1.ts.net:8445 npm run start`. Der Gateway akzeptiert zusätzlich zu lokalem HTTP nur diesen expliziten Origin und dazu den identischen öffentlichen Host oder den Loopback-Backend-Host. Beliebige `X-Forwarded-Host`/`X-Forwarded-Proto`-Header autorisieren nichts. Compose setzt auch Grafanas Root-URL auf diesen Origin. Der tatsächliche Tailnet-Endpunkt muss separat eingerichtet und geprüft werden.

```sh
# Alternative lokale Portbelegung
LAB_UI_PORT=3100 docker compose -p kurrentdb-lab -f docker-compose.soak.yml -f docker-compose.monitoring.yml up -d --build --wait
# Stop erhält persistierte Zustände und Messdaten:
docker compose -p kurrentdb-lab -f docker-compose.soak.yml -f docker-compose.monitoring.yml down
# Achtung: down -v löscht Laufprotokolle, Grafana-Daten, Metriken und Lab-Daten!
```

## Integration

`docker-compose.monitoring.yml` fügt die Services **orchestrator** und **prometheus** auf dem mit `docker-compose.soak.yml` geteilten Netzwerk **control** hinzu. Es veröffentlicht nur `127.0.0.1:${LAB_UI_PORT:-3000}:3000`. Prometheus hat keinen Hostport; Grafana lauscht ausschließlich auf `127.0.0.1:3001` **innerhalb desselben Orchestrator-Containers**. Keine Docker-Sockets, privilegierten Container, cAdvisor oder Host-System-Mounts.

| Variable | Standard | Bedeutung |
| --- | --- | --- |
| `ORCHESTRATOR_PUBLIC_ORIGIN` | leer | optionaler exakter privater HTTPS-Origin, ohne Slash; steuert auch Grafana-Root-URL |
| `LAB_UI_PORT` | `3000` | lokaler HTTP-Port; UI, REST und Grafana teilen ihn |
| `LAB_METRICS_RETENTION` | `24h` | Prometheus-Zeitretention, z. B. `12h` |
| `LAB_METRICS_RETENTION_SIZE` | `512MB` | Prometheus-Blockretention |
| `ORCHESTRATOR_STATE_DIR` | `/var/lib/orchestrator` | interner Zustandspfad; Compose setzt diesen explizit |

Die Retentionsgröße ist **kein hartes Dateisystemquota**: WAL und Head-Daten benötigen zusätzlichen Platz. Zeit-/Größenretention greifen bei der Prometheus-Komprimierung. Betreiber müssen freien Plattenplatz überwachen. Die isolierten Named Volumes heißen `orchestrator-state`, `grafana-data` und `prometheus-data` (mit Compose-Projektpräfix). Maximal 500 Laufdatensätze, keine endlose Historie; anschließend exportieren/archivieren und den Orchestratorzustand bewusst zurücksetzen. Die UI listet die letzten 50; einzelne Zusammenfassungen bleiben bis zum manuellen Reset abrufbar.

Node 24.24.0 und Grafana 13.3.3 verwenden beide Alpine 3.24/musl. Node-Binary und benötigte C++-/GCC-Laufzeitbibliotheken werden aus dem digest-gepinnten Node-Image übernommen. Prometheus 3.17.0 ist ebenfalls mit Versionsnummer und Manifest-Digest gepinnt. Keine npm-/CDN-Abhängigkeiten für die Steuerungs-UI. Die Ressourcenlimits und `GOMAXPROCS`/Node-Threadlimits verhindern, dass die beiden Prozesse anhand der Host-CPU-Zahl unbegrenzt Threads anlegen.

## REST-Vertrag

Feste Ziele: `http://client-1:8080` bis `http://client-6:8080`; nur für Chaos zusätzlich `http://chaos:8080`. HTTP-Parameter können keinen Host, Port oder Zielpfad bestimmen. Redirects der Client-REST-Aufrufe werden verworfen. Grafanas Proxyziel ist konstant `127.0.0.1:3001`; Browser-Cookies und Authorization-Header werden nicht weitergeleitet.

- `GET /api/clients`: `{ clients: [...], tests: [...] }`; alle sieben Statusabfragen parallel, Fehler pro Ziel als `{id, reachable:false, state:"unknown", error}`.
- `POST /api/clients/client-1/start`: Profilobjekt; speichert einen koordinerten Lauf.
- `POST /api/clients/client-1/stop`: `{}`; stoppt den zugehörigen aktiven Lauf oder kontrolliert direkt Stop und anschließenden Idle-Status.
- `POST /api/tests`: `{ "clients": ["client-1", "client-2"], "profiles": { "client-1": { "name": "read-heavy", "durationSeconds": 60 }, "client-2": { "name": "subscriptions", "durationSeconds": 120 } } }`. Der Plan muss exakt die ausgewählten Client-IDs enthalten; unbekannte/fehlende IDs, doppelte Clients und gleichzeitiges `profile` plus `profiles` werden vor jedem Netzwerkaufruf verworfen. Rückwärtskompatibel bleibt `{clients:[...],profile:{...}}` als gemeinsames Profil. Persistierte `profiles` enthalten in beiden Fällen die tatsächlich gesendete vollständige Konfiguration jedes Clients.
- `POST /api/tests/stop`: `{ "id": "<run UUID>" }`.
- `GET /api/tests/<run UUID>`: persistierte Zusammenfassung mit `phase`, ausgewählten und tatsächlich angesprochenen Clients, Profil, Zeitpunkten, Fehlern und Stop-/Statusantworten.
- `POST /api/clients/chaos/start`: `{ "confirm": true, "profile": { "name": "mixed", "durationSeconds": 120 } }`.
- `POST /api/clients/chaos/stop`: `{}`.
- `GET /healthz`: HTTP 200 nur, wenn HTTP-App und Grafana-Datenbankprüfung funktionieren; sonst 503. Client- oder Adapterverfügbarkeit ist davon unabhängig.

Alle POSTs verlangen JSON und einen identischen lokalen HTTP-Origin oder den ausdrücklich konfigurierten privaten HTTPS-Origin. Beispiel für lokale CLI-Kontrollen:

```sh
curl -fsS -H 'Origin: http://localhost:3000' -H 'Content-Type: application/json' \
  -d '{"clients":["client-1"],"profile":{"name":"mixed","durationSeconds":120}}' \
  http://localhost:3000/api/tests
```

Der Gateway entfernt `Origin` beim internen Weiterreichen, da die Client-APIs Browser-Origins ablehnen. Der Client erhält bei Start `{name, durationSeconds, parameters, runId}` und muss `{state:"running", runId:<identische UUID>}` bestätigen. Stop `{}` muss nach Drain/Verifikation antworten; anschließend wird separat `GET /status` auf `state:"idle"` geprüft. Ohne exakte Startbestätigung wird zurückgerollt. Ein Stop allein ist kein fachlicher Integritätsnachweis: die originale `result`-Antwort bleibt in der Zusammenfassung.

Profilnamen: `read-heavy`, `write-heavy`, `burst`, `mixed`, `subscriptions`. Dauer **60–3600 Sekunden**, Standard 120. Die Mindestdauer berücksichtigt das aktuelle Standard-Chaosprofil (20 s Baseline + 30 s Recovery + Fehlerfenster); kürzere Tests über die UI werden nicht akzeptiert. Abbruch ist jederzeit möglich. Optionen `parameters` sind optional, müssen aber bei Angabe vollständig sein: `readPercent`, `batchEvents`, `payloadBytes`, `streams`, `concurrency`, `pauseMs`, `burstEvents`, `burstEveryMs`. Grenzen stehen in `test-lab/orchestrator/control.ts`; einschließlich konservativer JSON-Hülle darf ein Batch höchstens 1 MiB betragen. Der Standard nutzt 15 Events × 64 KiB, Parallelität 1, vier Streams und 100 ms Pause. Seeds, SDK-Timeout und Maximal-Batches kommen aus dem festen Clientprofil, nicht aus beliebigen Browserdaten.

### Laufzustand und Fehlerfälle

Vor jedem Startversuch wird der Zielclient im Named Volume atomar vermerkt. Bei einem Teilfehler werden **alle angesprochenen Clients** gestoppt, einschließlich eines Clients mit verloren gegangener Startantwort. Bestätigtes Cleanup ergibt `failed`, nicht bestätigtes Cleanup `unknown`; solange `unknown` besteht, wird kein neuer Clientlauf zugelassen. Es gibt keine automatische Retry-Queue. Zustände: `starting`, `running`, `finalizing`, `stopping`, `finished`, `incomplete`, `stopped`, `failed`, `interrupted`, `unknown`. `finished` bestätigt das natürliche Ende mit passenden Worker-Ergebnissen nach dem oben beschriebenen Nachlauf, **nicht** pauschal den Erfolg aller fachlichen Prüfungen.

Nach Neustart werden unvollständige Läufe gestoppt und als `interrupted` bzw. `unknown` gespeichert; Workloads werden niemals automatisch fortgesetzt. Chaos wird beim Prozessstart explizit gestoppt/abgeglichen. Ein nicht erreichbarer Chaos-Service wird als unbekannt angezeigt, nicht als ausgeschaltet. Auf SIGTERM beendet der Supervisor beide Prozessgruppen; die HTTP-App stoppt aktive Läufe und Chaos. Ein unerwartetes Ende eines Prozesses beendet den anderen und den Container mit Exitcode 1. Compose verwendet zusätzlich `init: true` zum Reapen von Nachkommen. Nach maximal 320 Sekunden folgt SIGKILL; bei unsicherem Cleanup bleibt der persistierte Lauf unvollständig und wird beim nächsten Start abgeglichen. Der Container hat kein automatisches Restart-Verhalten.

## Grafana und Metriken

Grafana ist anonym **Viewer**, Loginformular/Registrierung sind deaktiviert. Ein zufälliges Adminpasswort wird beim ersten Start in `grafana-data/admin-password` mit Modus 0600 erzeugt, niemals geloggt und später wiederverwendet. Der Proxy akzeptiert keine Login-/Adminschreibzugriffe oder Browser-Credentials. Er erlaubt GET für die Dashboard-/API-Ressourcen sowie genau den lesenden `POST /grafana/api/ds/query`, begrenzt auf 20 Prometheus-Abfragen und den festen Datasource-UID `lab-prometheus`. Grafanas interne Frontend-Telemetrie-POSTs werden absichtlich nicht weitergereicht.

Die Dashboard-Provisionierung liegt außerhalb des Datenvolumes in `/etc/grafana/dashboards`, damit Imageupdates auch bei vorhandenem Grafana-Volume wirksam werden. Das Dashboard ist nicht editierbar. Der separate Prometheus-Service scrapt sich selbst, die sechs Clients und Chaos alle fünf Sekunden.

Erwartete Metriken: `kurrent_lab_client_state{client_id,state}`, `kurrent_lab_events_total{client_id,outcome}`, `kurrent_lab_payload_bytes_total{client_id}`, `kurrent_lab_appends_total{client_id,outcome}`, `kurrent_lab_append_duration_seconds_bucket{le,...}`, `kurrent_lab_read_errors_total`, `kurrent_lab_readback_mismatches_total{kind,...}`, `kurrent_lab_subscription_lag_seconds`, `kurrent_lab_last_progress_timestamp_seconds`, `kurrent_lab_chaos_active{fault}`, `kurrent_lab_chaos_actions_total{fault,outcome}`. CPU/RSS werden nur angezeigt, wenn `kurrent_lab_process_cpu_seconds_total` und `kurrent_lab_process_resident_memory_bytes` tatsächlich exportiert werden. Keine Run-ID als Prometheus-Label; keine künstlichen `or vector(0)`-Gesundwerte. Fehlende Serien bleiben fehlend. Scrape-`up` ist explizit nur HTTP-Erreichbarkeit, keine fachliche Verfügbarkeit. Raten und Gesamtzähler sind unterschiedlich beschriftet. Zeit seit letztem Fortschritt kann bei Idle legitim wachsen.

## Prüfungen ohne Last

```sh
npm ci --prefix test-lab/orchestrator/ui
npm run test:lab
npm test --prefix test-lab/orchestrator/ui
node_modules/.bin/oxlint -c test-lab/worker/.oxlintrc.json test-lab
node_modules/.bin/oxlint -c oxlint.security.json test-lab/orchestrator
npm run format:lab -- --check
node scripts/check-file-size.cjs
# Separates Monitoring-Smoke-Projekt: keine Clients, kein Adapter, keine Last.
LAB_UI_PORT=3100 docker compose -p kurrent-orchestrator-check -f docker-compose.monitoring.yml up -d --build --wait
docker compose -p kurrent-orchestrator-check -f docker-compose.monitoring.yml exec prometheus promtool check config /etc/prometheus/prometheus.yml
docker compose -p kurrent-orchestrator-check -f docker-compose.monitoring.yml down -v
# Optionaler Browser-Testserver mit ausdrücklich simulierten REST-Peers:
node test-lab/orchestrator/testing/browser-fixture.ts
# http://127.0.0.1:3200/ ; client-6-Start erzeugt absichtlich einen Fehler, kein Grafana.
```

Unit-/HTTP-Tests ersetzen kein End-to-End gegen den Adapter. Der Simulationsserver ruft weder Adapter noch Datenbank auf und ist kein Modus des produktiven Entrypoints.

Referenzen: offizielle Grafana-Konfiguration `grafana/grafana` Tag `v13.3.3`, Datei `conf/defaults.ini`; Grafana-Dokumentation „Run Grafana behind a reverse proxy“; offizielle Docker-Dokumentation „Run multiple processes in a container“; Prometheus-Dokumentation „Storage“ sowie `prometheus --help` und `promtool` des gepinnten Images. Image-Tags und Manifest-Digests wurden vor dem Build über die offiziellen Docker-Hub-Repositories nachgeschlagen.
