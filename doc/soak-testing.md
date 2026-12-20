# Verteilte Tests mit kcli

## Einstieg

[Cluster und Images vorbereiten](../deploy/README.md). Im Repository `npm ci --prefix cli`
ausführen. Die folgenden Beispiele verwenden `kcli` als Kurzform für
`node cli/dist/index.js`. Alternativ funktioniert `npm run lab -- list`.

```sh
kcli lab list
kcli lab describe smoke
kcli lab run smoke --timeout 8m --output lab-results --format junit --cleanup
kcli lab run mixed --backend postgres --clients 6 --replicas 3 --duration 2m --seed 42
kcli lab run mongodb-chaos --monitoring
```

Jeder Aufruf von `run` erstellt eine neue Umgebung im aktuellen Kubernetes-Kontext.
Die Lauf-ID (z. B. `r-0123456789abcdef`) erscheint auf stderr. Helm startet Datenbank,
Adapter, Toxiproxy, den lesenden Artefakt-Pod und auf Wunsch das Monitoring.
Erst nach erfolgreichem Helm-Start erzeugt kcli die Jobs aus dem Chart.
Alle Jobs nutzen das CLI-Image. Für Lastclients ruft Helm `kcli lab worker`
auf, für Netzwerkstörungen `kcli lab chaos`. Die Rollen bekommen Lauf-ID,
Profil, Teilnehmerzahl und Zeitlimits über Umgebungsvariablen. Die
Worker melden ihre Bereitschaft über das gemeinsame Volume. Alle warten auf
die vollständige Teilnehmerzahl. Jeder Job hat `backoffLimit: 0` und ein Zeitlimit
von Laufdauer plus 240 Sekunden, auch wenn kcli abstürzt.

## Lauf untersuchen

```sh
kcli lab status r-0123456789abcdef
kcli lab watch r-0123456789abcdef
kcli lab logs r-0123456789abcdef
kcli lab report r-0123456789abcdef --format markdown
kcli lab stop r-0123456789abcdef
kcli lab clean r-0123456789abcdef
```

Ohne ID muss genau ein verwalteter Lauf existieren. `clean` verlangt immer die ID.
`watch` zeigt Statuswechsel bis zum Abschluss. `stop` beendet Jobs und startet
den Proxy neu. Die Job-Ergebnisse sind danach nicht mehr vollständig abrufbar.
Die Journale bleiben auf dem Volume. `clean` löscht den gesamten Lauf-Namespace
einschließlich der Volumes. `--cleanup` veranlasst dies automatisch auch bei Fehlern.
Ohne diese Option bleiben die Infrastruktur und die Daten bis zum Aufräumen bestehen.
Bei Verbindungsabbruch kann ein manuelles `clean` erforderlich sein.

Die schnelle Zusammenfassung nutzt den Kubernetes-Terminierungsbericht jedes Jobs.
Die vollständigen Dateien stehen unter `/artifacts/<client-id>/<run-id>/`.
Vor dem Aufräumen lassen sich die Journale und Berichte mit kubectl sichern.

```sh
ns=kcli-r-0123456789abcdef
pod=$(kubectl -n "$ns" get pod -l app.kubernetes.io/name=artifacts -o jsonpath='{.items[0].metadata.name}')
kubectl -n "$ns" cp "$pod:/artifacts" ./lab-artifacts
kubectl -n "$ns" port-forward svc/grafana 3000:3000
```

Grafana läuft nur mit Monitoring. Das Dashboard liegt unter
[http://localhost:3000/d/lab/testlabor](http://localhost:3000/d/lab/testlabor).
Prometheus erfasst während der Laufzeit die Worker-Metriken auf Port 8080.
Die einzige HTTP-Schnittstelle der Worker ist `GET /metrics`.

## Szenarien

Eine Datei in [cli/src/lab/scenarios](../cli/src/lab/scenarios) beschreibt einen Lauf.
Dateiname und `name` müssen übereinstimmen. [smoke.yaml](../cli/src/lab/scenarios/smoke.yaml)
enthält alle fünf Profile. [mongodb-chaos.yaml](../cli/src/lab/scenarios/mongodb-chaos.yaml)
zeigt zeitlich begrenzte Störungen. `lab describe` löst die Konfiguration ohne Clusterzugriff auf.

- `deployment.backend` ist `mongodb` oder `postgres`. `deployment.adapter.replicas`
  legt 1–32 Instanzen fest. Die Datenbank bleibt ein einzelner Knoten.
- `workloads` kombiniert `profile`, `clients` und optional `concurrency` (1–8).
  Insgesamt sind 1–32 Lastclients möglich. `--clients` kürzt die aufgelöste
  Liste oder wiederholt sie zyklisch. Jeder Client schreibt auf eigene Streams.
- `duration` und `--timeout` verwenden ganze Sekunden, Minuten oder Stunden
  mit Suffix s, m oder h. `seed` steuert den Zufallsgenerator. Der Gesamttimeout
  umfasst auch die Bereitstellung. Die Standardreserve beträgt 13 Minuten.
- `config: smoke` nutzt kleine Batches. `default` nutzt teilweise Batches von
  fast 1 MiB. `soak` begrenzt die Rate mit 15 Sekunden Pause pro Lane.
  Für längere Läufe Volumengröße und Journalbudget prüfen. Eine überschrittene
  Grenze verhindert einen erfolgreichen Abschluss.
- `chaos` aktiviert einen zusätzlichen Job. Die Fenster für `latency`, `timeout`
  und `disconnect` dürfen sich nicht überschneiden. Der Job prüft Konfiguration
  und Wiederherstellung des Proxys. Störungen betreffen die Strecke zwischen
  Clients und Adapter. Datenbank-Failover und Pod-Abschüsse sind nicht enthalten.
- `monitoring.enabled: true` oder `--monitoring` aktiviert Prometheus und Grafana.

## CI und Verifikation

`--output` schreibt report.json, report.xml (JUnit) und report.md.
Für parallele Läufe eigene Verzeichnisse verwenden. `--format` bestimmt die Ausgabe
auf stdout. Der JSON-Bericht enthält den aufgelösten Plan und Worker-Ergebnisse.
Die Detailjournale werden separat gesichert.

| Exitcode | Urteil | Bedeutung |
|---|---|---|
| 0 | PASS | Alle erwarteten Jobs erfolgreich abgeschlossen und verifiziert |
| 1 | FAIL | Nachgewiesene Verletzung einer Invariante |
| 2 | INCOMPLETE | Ergebnis fehlt, ist widersprüchlich oder die Prüfung blieb unvollständig |
| 3 | DEGRADED | Verifikation abgeschlossen, aber z. B. vorübergehend unklare Schreibvorgänge |
| 4 | ERROR | Konfigurations- oder Infrastrukturfehler |

Ein erfolgreicher Kubernetes-Job allein genügt nicht. kcli prüft Lauf-ID, Client-ID,
eindeutiges Ergebnis und Verifikationsstatus. Die Worker protokollieren Schreibversuche
vor dem Append im Ledger, gleichen unklare Antworten per Readback und exakter Revision
ab und prüfen die Reihenfolge und Identität der Events. Ein nachträglich gefundenes
Event zählt nicht als ACK. Ein unvollständiger Burst oder fehlender Subscription-Aufholvorgang
führt zu INCOMPLETE. Die strikten Integritätsbedingungen können nicht gelockert werden.
