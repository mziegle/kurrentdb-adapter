# Steuerbares Last- und Chaos-Testlabor

Status: **Implementiert und kurz abgenommen; kein Dauerlast- oder HA-Nachweis**.

Kanonische Planungsdaten: [test-lab-plan.json](test-lab-plan.json).

## Abnahmekriterien

### LAB-01
npm run start startet die gesamte Testumgebung.

Abnahme: Compose startet Datenbank, Adapter, Proxy, sechs Clients, Orchestrator mit Grafana und Prometheus gesund; es startet keine Last.

### LAB-02
Sechs identische Client-Container sind standardmäßig idle und über REST steuerbar.

Abnahme: Alle sechs melden idle; Start und Stop betreffen nur ausgewählte Clients; paralleler Zweitstart wird abgewiesen.

### LAB-03
Konfigurierbare Profile für Lesen, Schreiben, Bursts, Mischlast und Subscription-Beobachtung.

Abnahme: Jedes angebotene Profil führt echte Operationen aus und liefert abgegrenzte Metriken und persistente Ergebnisse.

### LAB-04
Chaos ist standardmäßig inaktiv, gezielt steuerbar und auf das Testnetz beschränkt.

Abnahme: Explizite Netzwerkstörung wird protokolliert, wirkt auf Testverkehr und wird bei Stop wieder aufgehoben; kein privilegierter Host-Zugriff.

### LAB-05
Ein Orchestrator-Container bündelt Bedienoberfläche und Grafana.

Abnahme: UI startet und stoppt Tests über reale REST-Aufrufe; Grafana zeigt gescrapte statt erfundene Daten; fehlende Daten bleiben erkennbar.

### LAB-06
Testausgänge unterscheiden Fehler, unklare Commits, Abbrüche und verifizierte Ergebnisse.

Abnahme: Unvollständige Läufe und ungeklärte Schreibausgänge ergeben keinen falschen Erfolgsstatus; Readback-Abweichungen bleiben auffindbar.

### LAB-07
Ein Dauertest startet ausschließlich nach bewusster Bedienung.

Abnahme: Start, Neustart und Wiederherstellung der Umgebung starten keine Last automatisch; Dauer und Zielprofile sind vor Run-Beginn festgelegt.

## Umsetzungsschritte

- 1. Portable Burst-Benchmarks abschließen, prüfen und separat committen — **abgeschlossen; 1f4d1e6 auf origin/master verifiziert**
- 2. REST-Clients und Profile implementieren und isoliert prüfen — **abgeschlossen; REST-Profile und 16 Lab-Tests bestanden**
- 3. Nicht privilegierte Netzwerk-Chaos-Steuerung prüfen — **abgeschlossen; echte Netzwerkstörungen und bestätigte Wiederherstellung geprüft**
- 4. Orchestrator-UI, Grafana und Prometheus integrieren — **abgeschlossen; UI, HTTPS-Zugriff, Grafana und Prometheus geprüft**
- 5. npm-run-start-Vertrag und gemeinsamen Compose-Smoke prüfen — **abgeschlossen; npm run start und sechs unterschiedliche Profile bis natürlichem Abschluss geprüft**
- 6. Unabhängiger Review und Ergebnisübergabe; Dauertest nur nach Freigabe — **abgeschlossen; unabhängige Nachreviews bestanden, kein Dauertest gestartet**

## Verifikation

- **offline:** 36 Lab-/Orchestrator-Tests, 31 CLI-Tests und 240 Adapter-Unit-Tests bestanden.
- **gates:** Build, Lint, Security-Lint einschließlich neuer Verzeichnisse, Dateigrößen- und Diff-Prüfung bestanden.
- **live:** Sechs Clients mit unterschiedlichen Profilen und 60 Sekunden Last; alle PASS nach natürlichem Abschluss und Readback. Tatsächliche Latenzstörung beobachtet und expliziter Stop mit bestätigter Proxy-Wiederherstellung geprüft.
- **limits:** Kurze lokale Abnahme, kein Dauerlast-, HA- oder Produktionsnachweis. Historische Ergebnisse werden nicht rückwirkend als bestanden markiert.

## Grenzen

- Keine Garantie, jede mögliche Auffälligkeit zu erkennen. Überprüfte Invarianten und Lücken werden dokumentiert.
- Erste Chaos-Abnahme umfasst Netzwerkfehler; Prozess-Kills, Datenträgerfehler und Primärwechsel sind nicht implizit abgenommen.
- Keine Produktionsfreigabe durch bestandenen lokalen Smoke-Test.
- Keine automatischen Langläufe oder neuen Pushes des Testlabors ohne passende Freigabe.
