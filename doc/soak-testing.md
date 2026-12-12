# REST-gesteuertes Dauer-/Chaos-Labor

## Start: sechs identische Clients, standardmäßig untätig

```sh
npm run start
```

Das vollständige Startkommando ist in `package.json` integriert (früherer Start als `start:legacy` erhalten):

```sh
docker compose -p kurrentdb-soak -f docker-compose.soak.yml -f docker-compose.monitoring.yml up -d --build --wait
```

Ohne Monitoringfragment lässt sich der vertikale Labor-Slice unabhängig starten:

```sh
docker compose -p kurrentdb-soak -f docker-compose.soak.yml up -d --build --wait
```

Der Start führt **keinen Test und keine Störung** aus. `client-1` bis `client-6` verwenden dasselbe Image und denselben API-Code; ein frischer SDK-Prozess je Lauf verhindert gemeinsam genutzte SDK-Pending-Korrelationen. `chaos` ist ebenfalls untätig und hat dieselbe REST-Hülle, aber die fest verdrahtete Rolle Netzwerk-Chaos. DB, Adapter und Proxy sind nur im internen `lab`-Netz; die Clients hängen zusätzlich am `control`-Netz. Keine Docker-Socket-Mounts, privilegierten Container, NET_ADMIN, externen Zieladressen oder bestehenden Datenvolumes. Es gibt keine KurrentDB-Referenzinstanz und daher keinen Performancevergleich.

Die neue Umgebung verwendet ausdrücklich **MongoDB als Single-Node-Replica-Set**, `w=majority&journal=true`, experimentelles Group Commit aus. Das ist **kein HA-Test**. Die bisherige Entwicklungs-Compose-Datei bleibt unverändert. Monitoring und UI: [Orchestrator/Monitoring](orchestrator-monitoring.md).

## REST-Vertrag

Maschinenlesbar: [`test-lab/api-contract.json`](../test-lab/api-contract.json).

| Dienst | Host-Adresse | Container-Adresse |
|---|---|---|
| Clients 1–6 | `127.0.0.1:2311` bis `:2316` | `client-1:8080` bis `client-6:8080` |
| Chaos | `127.0.0.1:2317` | `chaos:8080` |

- `GET /status`: Zustand, ausgewähltes Profil, letzter Lauf, Fortschritt, Ergebnis.
- `GET /profile`: ausgewähltes Profil und Grenzen.
- `POST /profile`: Profil ändern, nur wenn idle.
- `POST /start`: `{ "runId": "eindeutige-id", "name": "mixed" }`; optionale validierte Parameter siehe Vertrag. Antwort 202, Lauf asynchron. Wiederverwendete IDs und aktive Läufe ergeben 409.
- `POST /stop`: `{}`; keine neue Arbeit, begrenztes Draining und abschließendes Readback. Erst danach 200. Ein abgebrochener Lauf wird **nicht PASS**.
- `GET /metrics`: Prometheus-Text; kumulativ seit API-Prozessstart, keine Run-/Event-/Stream-Labels. Subscription-Lag fehlt bis zur ersten Messung, statt einen erfundenen Nullwert auszugeben.

Schreibende Aufrufe benötigen `Content-Type: application/json`, maximal 16 KiB, keinen `Origin`-Header. Der UI-Gateway muss seine eigene Same-Origin-Regel prüfen. **Keine Authentifizierung: nur vertrauenswürdiger lokaler Entwicklungsrechner.** Die Loopback-Ports nicht öffentlich weiterleiten.

```sh
curl -sS http://127.0.0.1:2311/status
curl -sS -H 'Content-Type: application/json' -d '{"runId":"read-demo-001","name":"read-heavy"}' http://127.0.0.1:2311/start
curl -sS -H 'Content-Type: application/json' -d '{}' http://127.0.0.1:2311/stop
```

## Profile und Grenzen

`read-heavy` (95 % Reads), `write-heavy` (5 % Reads), `mixed` (50 % Reads), `burst` (100.000 synthetische Events je Burst, verteilt auf begrenzte parallele Lanes, danach gemischte Last) und `subscriptions` (Mixed plus Beobachtung von Stream 0). Reads lesen vorher tatsächlich angelegte Streams; fehlende Streams zählen nicht als erfolgreiche Last. Burst-Abstand im Default 43.200.000 ms, also zweimal täglich; ein Burst beginnt unmittelbar nach dem Seeding. Die hier angenommenen etwa 1-KiB-JSON-Events sind **keine gemessenen Journey-/Calls-Payloads**. Default-Batches mit 900 Events liegen ungefähr bei 1 MiB, werden aber zusätzlich vor jedem Append gegen eine harte **1.048.576-Byte-Grenze des serialisierten SDK-JSON-Arrays** geprüft; das ist keine gRPC-Wire-/Heap-Grenze.

`POST /profile` bzw. `/start` können `durationSeconds`, `seed`, `timeoutMs`, `maxBatches` und ein vollständiges `parameters`-Objekt setzen. Keine Infinity-, negativen oder unbekannten Felder. Grenzen: Dauer 20 Sekunden bis 7 Tage (zusätzlich Platz für konfigurierte Baseline/Recovery nötig); Concurrency 1–8 und ≤ Streamzahl; Streams 1–128; Batch 1–1024 Events; Payloadgröße 256–65536 Bytes; Burst 0–100.000 Events; 1–200.000 Batches. Defaultdauer 120 Sekunden ist **nur ein API-Vorschlag, kein Autostart**. `LAB_CONFIG=smoke` lädt eine deutlich kleinere 30-Sekunden-Konfiguration. Profilname bleibt unabhängig vom Client wählbar.

Es gibt keine offene Arbeitsqueue: jede Lane hat höchstens einen Append/Read aktiv und eigene Streams. Ein unbekanntes Write-Ergebnis stoppt neue Schreibarbeit des Laufs; es wird **niemals blind wiederholt**. Laufzeit-, Batch- und Journalbudgets können daher zu einem bewusst unvollständigen Lauf führen. Stop wartet maximal 20 Sekunden auf den Worker; bei erzwungenem Prozessende ist das Ergebnis INCOMPLETE und unaufgelöste Attempts können unbekannt sein. Ein längeres Pausenintervall kann diese Grenze überschreiten; das ist kein bestätigter Rollback.

## Explizite Netzwerkstörungen

```sh
curl -sS -H 'Content-Type: application/json' -d '{"runId":"network-demo-001","durationSeconds":120}' http://127.0.0.1:2317/start
curl -sS -H 'Content-Type: application/json' -d '{}' http://127.0.0.1:2317/stop
```

`POST /start` ist der ausdrückliche Opt-in. Kein Compose-Start schaltet Chaos ein. Der deterministische Seed-Plan enthält Baseline, anschließend je ein begrenztes Fenster mit downstream Latenz 200 ms ± 50 ms, downstream Timeout 500 ms (Datenstopp, danach Verbindungsschluss) und Proxy disable/enable, danach Recovery. Der Controller spricht ausschließlich `toxiproxy:8474`, prüft stets `adapter:2113` als Upstream und verifiziert jede Aktivierung sowie Wiederherstellung per GET. Kein frei wählbares URL-/Upstream-Feld. Cleanup läuft bei Stop, Signalen und Fehlern; der API-Elternprozess versucht zusätzlich nach Workerende eine verifizierte Wiederherstellung.

**SIGKILL des gesamten Controllers, Hostverlust oder unerreichbarer Toxiproxy können Cleanup verhindern.** Das Ergebnis darf dann nicht als Wiederherstellung gelten. Ein Neustart des gesamten Labors lädt die saubere Proxy-Konfiguration erneut. Ein gestoppter Controller ist keine serverseitige TTL-Garantie. Nicht unterstützt: Adapter-Restarts, Primary-Elections, Mongo-Partitionen, Disk-Full, Prozess-/Host-Crash, Multi-Node-HA, Payload-Verteilung aus Produktion.

Primärquelle der implementierten HTTP-Semantik: [Shopify Toxiproxy v2.12.0 HTTP API und Toxics](https://github.com/Shopify/toxiproxy/blob/v2.12.0/README.md#http-api). Numeric Subscription-Reconnect wurde am realen Adapter mit dem installierten offiziellen SDK 1.1.1 geprüft: letzter Checkpoint als exklusiver Cursor, START beim ersten Connect. Doppelte Delivery beim Reconnect ist separat gezählt, nicht automatisch Datenkorruption.

## Beweise und Auswertung

Das benannte Volume `artifacts` enthält `<client-id>/<run-id>/ledger.jsonl`, `summary.json` und `report.md`. Vor jedem Append wird der Attempt mit Streamindex und Ordinalbereich synchron geschrieben; danach ACK, Unknown oder Rejection. Keine Eventpayloads, Credentials oder rohen Netzwerkbytes im Journal. Runtime, SDK-Version, Profilversion und `LAB_BUILD_REVISION` stehen in Metadaten; für einen exakten Build vor Start `LAB_BUILD_REVISION=$(git rev-parse HEAD)` setzen. Ohne Angabe ist die Buildrevision ausdrücklich `unrecorded`.

Pro Lauf maximal 32 MiB Journal im Default (validierte Obergrenze 128 MiB). Kein stilles Abschneiden der Attempt-Ledger; Budgetüberschreitung beendet den Lauf unvollständig. Docker-Logs je Dienst 2 × 5 MiB. **Keine globale Volume-Retention oder DB-Quota**: Betreiber müssen Speicherplatz überwachen/archivieren. Checkpoints werden im Journal persistiert und für Reconnects im laufenden Worker verwendet; automatische Wiederaufnahme eines abgestürzten Laufs ist noch nicht implementiert.

Readback prüft jeden tatsächlich zurückgelesenen Event gegen deterministische ID, Stream, Revision, Typ und synthetischen Inhalt; ACK-Prefix darf nicht fehlen, unbekannte Batches müssen vollständig vorhanden oder vollständig abwesend sein. Ein unbekannter Ausgang bleibt auch nach erfolgreichem Readback DEGRADED. Ergebnisse: FAIL bei nachgewiesenem Widerspruch; INCOMPLETE bei fehlendem Abschluss/Readback/Worker; DEGRADED bei Unknown oder Readfehlern; PASS nur bei vollständig überprüftem Lauf. Reads unter Chaos werden derzeit **konservativ** als Fehler gewertet, nicht automatisch als erwartet entschuldigt; die Chaos-Fenster stehen separat im Controllerjournal. Keine Behauptung, alle Ausfälle zu erkennen. Subscription-Beobachtung deckt nur Stream 0 des betreffenden Clients ab, nicht globales Ordering oder alle sechs Clients.

Nach Ende der Producer bleibt die Subscription für höchstens `timeoutMs + 2000` ms aktiv, um den letzten bestätigten Prefix einzuholen; erst danach wird sie abgemeldet. Nicht rechtzeitig bestätigter Catch-up ergibt **INCOMPLETE**, nicht Korruption. Tatsächlich gelieferte falsche Identität/Inhalte oder eine Revisionslücke bleiben **FAIL**. Ein `StreamNotFoundError` beim finalen Readback eines bereits bestätigten Streams ist ebenfalls **FAIL**; Transport-/Deadlinefehler lassen das Readback dagegen unbestätigt (**INCOMPLETE**). Das Journal enthält dafür begrenzte Phase-, Streamindex- und Fehlerklassenwerte, keine rohen SDK-Fehler.

`node test-lab/report.mjs RUN_ID` aggregiert den **zuletzt gemeldeten Lauf aller sechs Clients**. Fehlende/andere Runs, aktive oder unvollständige Worker können kein PASS ergeben. Historische Läufe bleiben als Einzelberichte im Volume; kein historischer Gesamt-Index in dieser ersten Version. Prometheus-Payloadbytes zählen serialisierte bestätigte Appends, Histogramm alle beobachteten Append-Laufzeiten inklusive Fehler. Subscription-Lag ist Storage-created-to-delivery, keine vollständige Producer-End-to-End-Latenz.

```sh
# Kurzer Integrationstest, explizit und mit verkleinertem Profil; kein Dauertest:
LAB_CONFIG=smoke docker compose -p kurrentdb-soak -f docker-compose.soak.yml up -d --build --wait
node --test test-lab/*.test.mjs
node test-lab/smoke.mjs

# Beweise kopieren, bevor ein bewusstes Löschen der Volumes erfolgt:
docker compose -p kurrentdb-soak -f docker-compose.soak.yml cp client-1:/artifacts ./soak-artifacts
# Stoppen, Daten/Beweise behalten:
docker compose -p kurrentdb-soak -f docker-compose.soak.yml -f docker-compose.monitoring.yml down
# Nur nach Archivierung und ausdrücklicher Absicht zusätzlich --volumes verwenden.
```
