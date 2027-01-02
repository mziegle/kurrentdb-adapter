# BR02.0 – Testinfrastruktur harmonisieren

Ziel: Derselbe fachliche Test läuft über den offiziellen Client gegen PostgreSQL und MongoDB. KurrentDB ist eine getrennte Kompatibilitätsreferenz. Unterschiede dokumentieren, nicht durch schwächere Assertions oder stille Skips verdecken. BR02-A bleibt ein eigener Abnahmepunkt.

## Arbeitspakete und Abnahme

- [x] H1 – Bestand erfassen. Versionierte Tests unter `src/` und `test/` einschließlich ausgelagerter Fälle und separater Node-Runner erfassen. Pro Fall Quelle, Verhalten, Ausführungsweg, Testziele und Einordnung prüfen. Hilfsdateien und manuelle Proben separat ausweisen. Statische Deklarationen nicht als ausgeführte Tests zählen.
- [x] H2 – Pilot `$all`-Positionen. Bisherige Fälle und fehlende PostgreSQL-Abdeckung vor dem Umbau nachweisen. Testkörper in `test/contracts/suites/` übernehmen, über `registerStreamsContractSuite` registrieren. Die alten Prüfungen auf MongoDB und KurrentDB erhalten; PostgreSQL ergänzen. Gleiche Testtitel und Ergebnisse auf allen drei Zielen nachweisen.
- [x] H3 – Weitere Client-Verträge. Zuerst `resolveLinkTos` und Stream-Cursor, dann Filter, Retention und Wiederanlauf. Pro Migration alte und neue Fälle zuordnen und Negativfälle erhalten. Erst nach grünem Vergleich doppelte Registrierungen entfernen.
- [x] H4 – Gemischte Tests trennen. Aufbau, Prozesssteuerung und Fehlerauslösung bleiben in Fixtures; beobachtbares Verhalten gemeinsam prüfen. Zuerst konkurrierende Writes und verlorene ACKs für BR02. Beide Gewinnerreihenfolgen und unabhängiges Readback prüfen.
- [x] H5 – Regression absichern. Testinventar gegen Runner abgleichen, fehlende oder doppelte Fälle und nicht begründete Skips erkennen. Vollständige lokale CI-Matrix, Lint und Typprüfung. Offene Abweichungen mit verantwortlichem BR-Paket dokumentieren.

## H1 und H5 – Bestand und Regressionsprüfung

[Dateiinventar](test-inventar.json) und [Sollmatrix](test-matrix.json) gemeinsam lesen: Die Datei bestimmt Runner, Zielbereich und Einordnung. Die Matrix listet die einzelnen beobachtbaren Fälle je Lauf, bei Jest mit Datei und vollständigem Gruppenpfad. „Gemischt“ bezeichnet einen Test mit technischen Vorbedingungen, nicht automatisch eine Abweichung. Zieldomänen sind keine Behauptung, dass jeder einzelne Test eine echte Datenbank startet.

- 65 Jest-Dateien, 48 E2E-Dateien. Die zwei Referenzdateien sind eine erneute Ausführung vorhandener Einstiege. Ausgelagerte Registrierungen sind über `support[].runners` zugeordnet. 21 ausgelagerte Fallquellen, 55 Hilfsdateien und sechs manuelle Proben unter `test/` werden nicht als zusätzliche Testläufe gezählt.
- 43 Node-Dateien: 21 direkt im CI-Testjob, 21 separate Einstiege und eine importierte Registrierung. Das Namensmuster allein übersah `mongodb-principal-security.ts` sowie `mongodb-write-auth-config-helper.ts`. `nodeDeclarations` erfasst Quellzeile und Titelvorlage per TypeScript-Syntaxbaum. Schleifen und Untertests sind nicht aus der Anzahl statischer Aufrufe ableitbar. `Node separat` ist **kein** Nachweis einer Ausführung; diese zusätzlichen Sicherheitsprüfungen sind BR03 zugeordnet. Die importierte Datei gehört zu `mongodb-write-auth.test.ts`.
- Zwei erwartete CLI-Skips aus `cli/test/env-client.spec.js` betreffen SDK-Proben und Trace gegen eine benannte k3d-Umgebung. Im Testjob ist `KCLI_TEST_K3D_ENV` nicht gesetzt. Der separate Lab-Smoke ersetzt diese beiden Proben nicht. Keine erlaubten Jest-Skips. Vier zuvor mehrdeutige Parametertitel haben jetzt einen Fallindex, ohne Testdaten oder Assertions zu ändern.

### Lokaler Nachweis

Ausgangspunkt `5d84985`. Node 26.15.1, isolierte Datenbankcontainer. Build, Dateigrößenprüfung, Lint, Security-Lint und TypeScript bestanden. Testjob lokal mit getrennten Jest-Berichten: 439 Unit-, 425 System- und 77 Referenzausführungen bestanden. Node: 105 CLI-, neun Security- und 64 Posttest-Fälle bestanden. Zusammen 1.119 bestanden, zwei begründet übersprungen. Eine zusätzliche Node-Suitenzeile im Reporter wird geprüft, aber nicht als Test gezählt. Separat: Lab-Smoke auf k3d statt Kind, fünf Worker `PASS` / `Complete`. Kein GitHub-Lauf und kein Nachweis der Produktionsreife. Die betroffenen Suiten wurden nach der Titeländerung erneut ausgeführt; die Nachläufe zählen nicht doppelt.

### CI und Pflege

[CI-Testjob](../.github/workflows/ci.yml) schreibt `unit.json`, `container.json`, `kurrentdb.json` sowie `unit.log`, `security.log`, `posttest.log` in ein eigenes Verzeichnis. `FACTENA_JEST_REPORT_DIR` trennt die beiden E2E-Berichte. Für die Vollprüfung keine externe Referenz, keinen Filter verwenden. Der [Prüfer](../scripts/check-test-matrix.cjs) liest den Node-26-Spec-Reporter und gleicht Titel, Status und Summen ab. Die Shell muss Pipeline-Fehler weiterreichen (`pipefail`).

```sh
node --test scripts/check-test-matrix.test.cjs
node scripts/check-test-matrix.cjs "$RUNNER_TEMP"
```

Bei neuen Fällen den Unterschied prüfen und gezielt die Sollmatrix und ggf. das Dateiinventar ergänzen. Nicht blind aus einem fehlerhaften Lauf neu erzeugen. Der Prüfer vergleicht auch die fachlichen Titel zwischen den Zielen. Gegenproben mit fehlendem, doppeltem und umbenanntem MongoDB-Fall sowie unerwartetem Skip schlugen wie vorgesehen an.

**Offene Produktfragen:** BR02-A ist inzwischen bestanden (siehe H4). BR05 muss die Auflösung tatsächlicher Link-Events klären; gleiche Optionen bei normalen Events belegen keine Link-Auflösung. BR06: MongoDB-Scavenging bleibt ein expliziter Test-Opt-in. Keine dieser Einschränkungen wird durch das Abhaken von H5 aufgehoben.

## Frühere Zwischenstände

H2: Vorher 40 Streams-Fälle je Factena-Backend und vier gesonderte `$all`-Fälle je MongoDB und KurrentDB. Jetzt [gemeinsame Suite](../test/contracts/suites/all-cursor.contract.ts): exakte Position, Position innerhalb eines Batches, zukünftige Position und Wechsel von Historie zu Live-Zustellung. Die Testtitel einschließlich Häufigkeit wurden gegen die bisherigen Läufe abgeglichen. Je 44 bestanden auf PostgreSQL im Testprozess, PostgreSQL im Factena-Container, MongoDB und der isolierten KurrentDB-Referenz. Keine zusätzlichen Container pro Testfall.

### H3.1 – Subscription-Cursor und Link-Option (abgenommen)

- [Cursor](../test/contracts/suites/subscription-cursor.contract.ts): sechs Fälle einschließlich Neustart, Retention und zukünftiger Revision. Der Vergleich reproduzierte sieben PostgreSQL-Abweichungen über beide Suiten hinweg. Numerische Abo-Cursor bezeichnen die letzte gelieferte Revision; normale Reads bleiben inklusiv.
- [Link-Option](../test/contracts/suites/subscription-resolve-links.contract.ts): fünf Fälle mit normalen Events und ein unverändert weitergereichter Link ohne Auflösung. Der [MongoDB-Negativtest](../test/mongodb/mongodb-subscription-resolve-links.e2e-spec.ts) bleibt separat. Keine Aussage über erfolgreiche Auflösung echter Links.
- Je 56 identische Testtitel inklusive Häufigkeit auf allen vier H2-Konfigurationen bestanden. Kein stiller Erfolg bei fehlender Neustartfähigkeit: der entsprechende Fall wird bei externer Referenz als übersprungen gemeldet.

H1: 24 Fälle aus `test/mongodb/mongodb-stream-state-cases.ts` einschließlich Parameterzeilen mit dem Jest-Lauf abgeglichen. Davon neun BR02-Kandidaten. Der Referenzvergleich unter H4 zeigt eine Abweichung: Der damalige MongoDB-Test verlangte Ablehnung; BR02-A ersetzt ihn durch den gemeinsamen ID-Vertrag. Den separaten Vergleich mit `:latest` nicht als versionsfesten Nachweis übernehmen.

### H3.2 – Filter, Retention und Stream-Lebenszyklus (abgenommen)

- [Filter](../test/contracts/suites/all-filter.contract.ts): drei Regex-Fälle und zwei Präfix-Fälle für `$all`, einschließlich historischer und laufender Zustellung.
- [Lebenszyklus](../test/contracts/suites/stream-lifecycle.contract.ts): sechs Fälle zu `maxCount`, Wechsel von `truncateBefore` zu `maxAge`, Löschung und Neuanlage, Abos und Tombstones. Die vorhandenen Delete- und Tombstone-Konflikttests prüfen zusätzlich die SDK-Fehlerklasse `WrongExpectedVersionError`.
- [Scavenging](../test/contracts/scavenge-contract-suite.ts): zwei zusätzliche Fälle für den Erhalt der letzten Revision und die Bereinigung nach Neuanlage. Ausführung über die bestehende Operations-Fixture statt direktem Aufruf des MongoDB-Service. MongoDB nur mit explizitem Opt-in in der Wegwerf-Fixture.
- Die KurrentDB-Referenz meldete unmittelbar nach bestätigter Neuanlage vorübergehend `StreamNotFoundError`. Nur diese Fixture wartet vor dem Test auf Lesbarkeit. Falsche Events oder fehlgeschlagene Abo-Prüfungen werden nicht wiederholt. Beide Factena-Backends müssen die Neuanlage unmittelbar sichtbar machen.
- Je 67 Streams- und sechs Scavenging-Fälle auf allen vier H2-Konfigurationen bestanden. Titel und Häufigkeiten abgeglichen. Der Abschnitt `H3.2` im Inventar ordnet 15 frühere Fälle zu, darunter zwei zusammengeführte Fehlerprüfungen. Alle 24 übrigen Tests des MongoDB-Streams-Runners bestanden separat. Die spezifische Fehlerauslösung bei parallelem Scavenging gehört zu H4. H5 bleibt eine separate Gesamtabnahme.

### H4 – Konkurrenz und verlorene Antworten (Testinfrastruktur und BR02-A abgenommen)

- Vier [gemeinsame Fälle](../test/contracts/suites/concurrent-writes.contract.ts) aus dem MongoDB-Helfer: konkurrierende Metadaten, Delete bzw. Tombstone gegen Append und acht gleichzeitige `NO_STREAM`-Writer. Je 71 Streams-Fälle in allen vier H2-Konfigurationen. Titel einschließlich Gruppen und Häufigkeiten gegen H3.2 plus vier neue Fälle verglichen.
- [Scavenging gegen Metadaten](../test/scavenge-race.e2e-spec.ts): beide alten IDs und Typen bleiben in `$all`, im Stream ist nur die letzte ID sichtbar. Die [Fixture](../test/contracts/scavenge-race.ts) hält bei MongoDB den Snapshot nach dem Policy-Read und prüft die blockierte Änderung; bei PostgreSQL hält sie den Writer per Advisory Lock bis zum Jobende und prüft die Bereinigung eines Kontrollstreams. Kein Nachweis einer identischen Sperrstrategie. Fünf alte Registrierungen entfernt, die übrigen 19 Fälle des MongoDB-Runners bestanden.
- [Prozessfälle](../test/contracts/suites/write-recovery.contract.ts): jeweils `NO_STREAM` und Revision 0. Zwei Adapterprozesse und getrennte SDK-Prozesse. Die [Fixture](../test/contracts/write-processes.ts) hält den ersten Commit bis `pg_blocking_pids` bzw. MongoDB-Fehler 112 beim Gegenwriter. Beide Gewinnerreihenfolgen: genau ein ACK und ein `WrongExpectedVersionError`. Vorher separater Warm-up-Stream, kein Rennen um die erstmalige Anlage des globalen Zählers.
- ACK-Verlust: Der [Testprozess](../test/contracts/write-adapter-worker.cjs) endet nach bestätigtem Datenbank-Commit vor der SDK-Antwort. Der Client erhält `UnavailableError`. Ein anderer Adapter liest vor und nach Retry; direkter SQL- bzw. Majority-Read prüft IDs, Daten, Revision und beide Positionskomponenten. Andere ID mit derselben veralteten Vorbedingung muss scheitern. Keine Aussage über Failover oder einen ungewissen Datenbank-Commit.
- **Regression:** 321/321 Ausführungen ohne Skips (vier Streams-Läufe, 19 Restfälle, zweimal Scavenging-Rennen, 16 Prozessfälle). Die [Registrierung](../test/write-recovery.e2e-spec.ts) verlangt pro Fall exakt die beobachtete Antwort. Keine Wahl zwischen Konflikt und Erfolg.
- **BR02-A vor der Korrektur:** 11/16 bestanden. In separaten seriellen Vergleichsläufen bestätigte KurrentDB 26.1.1 alle vier Wiederholungen mit ursprünglicher Position und Revision, auch bei geändertem Betrag (100 → 1000). PostgreSQL liefert vier Konflikte, MongoDB einen bei `NO_STREAM` mit geändertem Inhalt. Immer blieb nur das Original gespeichert. Die Referenz selbst wurde nicht zum Absturz gebracht.

**BR02-A nach der Korrektur:** 16/16 bestanden. Die gemeinsame Suite verlangt immer die Originalrevision und -position. Keine backendabhängige Konflikterwartung oder gesonderte Freigabe mehr. Zwei zusätzliche Append-Verträge prüfen die geänderte Nutzlast sowie Reihenfolge, Offset und das Ende des gespeicherten Bereichs.

```sh
E2E_BACKEND=dev node --experimental-vm-modules node_modules/jest/bin/jest.js --config test/jest-e2e.json --runInBand --runTestsByPath test/write-recovery.e2e-spec.ts
```

## Zuordnung

- **Vertrag:** über die öffentliche API beobachtbar, unabhängig vom Speichermotor. Testlogik einmal schreiben, Fixtures austauschen.
- **Intern:** konkrete Treiber-, Transaktions- oder Replikationsmechanik. Beim Backend lassen.
- **Gemischt:** gemeinsame Erwartung mit spezifischer Fehlerauslösung. Nur die Auslösung bleibt backendabhängig.
- **Redundanzkandidat:** erst nach Gleichheitsnachweis von Vorbedingungen, Fehlerpfad, Assertions und Ausführungsweg entfernen.

Keine pauschale Verzeichnisverschiebung. Bestehende CI-Einstiege und getrennte Referenzläufe nutzen. Keine Produktivänderungen im Pilot. Bei Abweichungen zuerst reproduzieren und fachlich entscheiden.
