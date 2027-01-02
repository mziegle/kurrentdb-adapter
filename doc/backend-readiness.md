# Factena – Backend-Readiness

**Analyse vom 01.01.2027 · Stand `0b23bc43cd` · Keine Produktionsfreigabe.**

Die gemeinsamen Stream-Operationen funktionieren im getesteten Ausschnitt. Die früheren Unterschiede bei der Wiederholung nach ACK-Verlust sind im geprüften Bereich unter BR02-A behoben. Die ursprünglich beobachteten RPC-Scheinerfolge sind unter BR01 korrigiert. Ein vollständiger öffentlicher Zugriffsschutz fehlt bei beiden.

## Direkter Vergleich zum Analysestand

Node 26.15.1, offizieller Client 1.1.1, Nest-gRPC im Testprozess, echte Wegwerfcontainer mit PostgreSQL 16 bzw. MongoDB 7 (ein Replica-Set-Mitglied). **34 identische Fälle pro Backend bestanden, 68 erfolgreiche Ausführungen.** Abgleich nach Suite und Testtitel, nicht nur Anzahl. 6 Fälle je Backend bewusst nicht ausgeführt (Delete, Tombstone und Lesen eines tombstonierten Streams). Kein Test der öffentlichen Proxy-/TLS-Schicht, von HA oder von KurrentDB in diesem Lauf.

| Gemeinsame Tests | PostgreSQL | MongoDB |
|---|---:|---:|
| Append | 8 | 8 |
| BatchAppend | 3 | 3 |
| ReadAll | 7 | 7 |
| Subscriptions | 7 | 7 |
| Restart | 1 | 1 |
| Read | 4 | 4 |
| Stream metadata | 4 | 4 |

**Zusätzlicher SDK-Versuch, außerhalb der obigen Zählung:** Je Backend und Fall einen frischen Stream verwenden. Ein Event mit `NO_STREAM` schreiben oder nach einem Seed mit erwarteter Revision `0` anhängen. Nach dem ACK exakt dasselbe Event mit gleicher Vorbedingung noch einmal senden. Danach eine andere ID mit derselben veralteten Vorbedingung senden.

| Fall | PostgreSQL | MongoDB | Inhalt nach Kontrolle |
|---|---|---|---|
| `NO_STREAM` wiederholt | `WrongExpectedVersionError` | ACK | nur Original, Revision 0 |
| Revision `0` wiederholt | `WrongExpectedVersionError` | ACK | Seed und Original, Revisionen 0 und 1 |

Die andere ID wurde in allen Fällen abgewiesen. SDK-Readback prüfte IDs, Reihenfolge, Revision und Daten. Kein Duplikat beobachtet. Das ist eine serielle Beobachtung nach Erfolg, kein Beweis für einen verlorenen ACK, parallele Retries oder Exactly-once. Diese Tabelle dokumentiert den damaligen Stand. Der aktuelle CI-Vertrag steht unter BR02-A.

**Reproduktion der gemeinsamen Auswahl im damaligen Checkout** aus dem Repository mit installierten Abhängigkeiten und Docker:

```sh
E2E_BACKEND=dev node --experimental-vm-modules node_modules/jest/bin/jest.js \
  --config test/jest-e2e.json --runInBand --runTestsByPath \
  test/streams.e2e-spec.ts test/mongodb/mongodb-contract.e2e-spec.ts \
  --testNamePattern='^Streams contract: .+ (Append |BatchAppend |ReadAll |Subscriptions |Restart |Stream metadata |Read (returns|reads|limits))'
```

## Abnahmematrix

[Quelldaten und Testnamen](backend-readiness.json). Die BR-IDs bezeichnen vorgeschlagene Anforderungen; `-A` ist der jeweilige Abnahmetest für beide Backends. P0 zuerst bearbeiten, P1 Semantik, P2 Betriebsnachweise. Alle gehören vor der Freigabe geprüft. Quellen sind Implementierungs- und Testhinweise, nicht automatisch Nachweise bestandener Tests. Keine Aussage über die Vollständigkeit fremder APIs.

### BR01 · Ehrliche gRPC-Funktionsliste (P0)

- **PostgreSQL:** 10 angekündigte Methoden einschließlich StartScavenge und StopScavenge. Unbekannte lokale Job-ID: NOT_FOUND.
- **MongoDB:** 8 angekündigte Methoden in der Standardkonfiguration. Beide Scavenging-RPCs sind standardmäßig deaktiviert und werden nur mit expliziter unsicherer Freigabe angeboten.
- **Entscheidung:** Persistente Gruppen werden derzeit nicht angeboten. Reguläre Stream-Abos bleiben unterstützt. Eine spätere Implementierung ist nicht Teil von BR01.
- [x] **BR01-A** Discovery und direkte RPCs am öffentlichen Server vergleichen. Nicht implementierte Methoden nie anbieten und direkt mit UNIMPLEMENTED ablehnen. Bei unterstützten Methoden die Wirkung nach Neustart belegen.

**Nachweis:** 31 registrierte RPCs je Standardkonfiguration. Das Sicherheitsinventar wird unabhängig gegen die Laufzeitregistrierung geprüft. Der Test vergleicht die vollständige Discovery-Liste mit der Soll-Liste und ruft jede nicht angebotene Methode über den öffentlichen Proxy auf. Er erwartet `UNIMPLEMENTED`, auch für die standardmäßig deaktivierte Benutzerverwaltung. Der experimentelle Zugriffsschutz darf Aufrufe vor der Ausführung mit `PERMISSION_DENIED` abweisen. Beim HTTP-Fallback des SDK für `GET /subscriptions` antwortet der Proxy mit 501.

Nach Neustart von Anwendung und Proxy prüft der Test die Liste erneut, liest Append- und BatchAppend-IDs in Reihenfolge, kontrolliert Delete und Tombstone und ruft Gossip und Monitoring erneut ab. PostgreSQL: Abbruch eines laufenden Scavenges zwischen zwei Batches mit anschließendem Readback über `$all`. Gemeinsamer Scavenging-Test: bereinigte Historie bleibt über Neustart erhalten (MongoDB nur mit explizitem Test-Opt-in). Kein Datenbank-Failover, TLS- oder HA-Nachweis.

**Abnahmelauf:** 60 RPC-Fälle (28 PostgreSQL, 29 MongoDB, 3 KurrentDB-Referenzfälle) und je 4 Scavenging-Fälle pro Factena-Backend. Die CI erfasst die Suite über `npm test`. Für die gezielte Wiederholung ohne externe Referenzverbindung:

```sh
env -u KURRENTDB_TEST_CONNECTION_STRING E2E_BACKEND=dev npm test -- --runTestsByPath test/rpc-capabilities.e2e-spec.ts test/scavenge.e2e-spec.ts test/mongodb/mongodb-scavenge.e2e-spec.ts
```

Belege: [test/rpc-capabilities.e2e-spec.ts:236](../test/rpc-capabilities.e2e-spec.ts#L236), [test/rpc-capabilities.e2e-spec.ts:292](../test/rpc-capabilities.e2e-spec.ts#L292), [test/rpc-capabilities.e2e-spec.ts:321](../test/rpc-capabilities.e2e-spec.ts#L321), [test/rpc-capabilities.e2e-spec.ts:376](../test/rpc-capabilities.e2e-spec.ts#L376), [test/contracts/scavenge-contract-suite.ts:81](../test/contracts/scavenge-contract-suite.ts#L81), [test/security-surface-contract.node-test.ts:325](../test/security-surface-contract.node-test.ts#L325)

### BR02 · Schreibwiederholung und Konkurrenz (P0)

Vorarbeit: [BR02.0 – Testinfrastruktur harmonisieren](test-harmonisierung.md).

- **PostgreSQL:** Beide Gewinnerreihenfolgen korrekt. Nach ACK-Verlust vier von vier Retries mit Originalrevision und -position bestätigt. Abgleich im gesperrten Stream ohne neuen Insert.
- **MongoDB:** Beide Gewinnerreihenfolgen korrekt. Nach ACK-Verlust vier von vier Retries bestätigt. Auch bei NO_STREAM zählen IDs statt Nutzdaten; Stream und Event benötigen gültige Herkunftsmarker.
- **Entscheidung:** Gleiche geordnete IDs im vollständig gespeicherten Bereich bestätigen das Original, auch bei geändertem Inhalt. NO_STREAM nur für ein einzelnes erstes Event bei Revision 0. Keine Deduplizierungsgarantie für ANY.
- [x] **BR02-A** Mit zwei Prozessen beide Gewinnerreihenfolgen erzwingen. Genau ein Commit je konkurrierender Revision; bei verlorenem ACK mit gleichen IDs und bei abweichenden Daten die vereinbarte Antwort prüfen. IDs, Positionen, Revisionen und Inhalt unabhängig nachlesen.

Belege: [append-replay.ts:1](../src/event-store/append-replay.ts#L1), [postgres-append-replay.ts:21](../src/postgres/postgres-append-replay.ts#L21), [postgres-event-store.service.ts:217](../src/postgres/postgres-event-store.service.ts#L217), [mongodb-append-transaction.ts:193](../src/mongodb/mongodb-append-transaction.ts#L193), [append.contract.ts:1](../test/contracts/suites/append.contract.ts#L1), [write-recovery.contract.ts:1](../test/contracts/suites/write-recovery.contract.ts#L1), [write-recovery.e2e-spec.ts:1](../test/write-recovery.e2e-spec.ts#L1), [write-processes.ts:1](../test/contracts/write-processes.ts#L1)

[Versuchsaufbau](test-harmonisierung.md): 16/16 bestanden, acht je Backend. Der Abbruch erfolgte nach bestätigtem Datenbank-Commit und vor der Antwort. SDK und unabhängiger Datenbank-Readback bestätigten ID, Revision, Position und unveränderte Daten. Kein Nachweis für eine ungewisse Commit-Entscheidung oder Exactly-once.

### BR03 · Öffentlicher Zugriffsschutz (P0)

- **PostgreSQL:** Gesicherter öffentlicher Start nicht verfügbar.
- **MongoDB:** Nativer Sicherheitsvertrag noch nicht öffentlich aktiviert.
- [ ] **BR03-A** Mit TLS und echten Clients gültige, fehlende, falsche und widerrufene Rechte für Verwaltung, Lesen, Schreiben, Metadaten, $all und laufende Abos prüfen. Beide Ports und HTTP testen. Kein Datenabfluss, keine unerlaubte Mutation. Nur als vollständigen Modus freigeben.

Voraussetzung: BR01. Belege: [public-security-preflight.md:3](../doc/public-security-preflight.md#L3), [native-mongodb-security-contract.md:3](../doc/native-mongodb-security-contract.md#L3), [security.md:7](../website/docs/security.md#L7)

### BR04 · Streams und BatchAppend (P1)

- **PostgreSQL:** Gemeinsame Suite über Nest-Testserver.
- **MongoDB:** Gleiche Suite über separaten Nest-Testserver.
- [ ] **BR04-A** Gleiche Testnamen auf beiden produktiven Startpfaden. Fehler in der Batchmitte darf keine Teilmenge speichern; überlappende Batch-Antworten korrekt zuordnen. Grenzwerte und Abbruch ohne hängende Aufrufe prüfen.

Voraussetzung: BR02. Belege: [event-store-backend.ts:45](../src/event-store/event-store-backend.ts#L45), [streams-contract-suite.ts:37](../test/contracts/streams-contract-suite.ts#L37), [streams.e2e-spec.ts:8](../test/streams.e2e-spec.ts#L8), [mongodb-contract.e2e-spec.ts:4](../test/mongodb/mongodb-contract.e2e-spec.ts#L4), [mongodb-backend.ts:54](../test/mongodb/mongodb-backend.ts#L54)

### BR05 · Globale Ordnung und Abos (P1)

- **PostgreSQL:** Transaktionssperre vor INSERT. Sequenzlücken nach Rollback sind zulässig.
- **MongoDB:** Transaktionaler Zähler; Change Stream dient zur Benachrichtigung.
- [ ] **BR05-A** Ersten Writer vor Commit halten, zweiten starten; Commit und Rollback getrennt testen. Laufendes und wiederaufgenommenes $all sowie Stream-Abos gegen gespeicherte IDs und beide Positionsfelder vergleichen. Keine ausgelassenen Commits.

Voraussetzung: BR04. Belege: [postgres-global-order.md:3](../doc/postgres-global-order.md#L3), [postgres-event-store.service.ts:247](../src/postgres/postgres-event-store.service.ts#L247), [mongodb-append-transaction.ts:25](../src/mongodb/mongodb-append-transaction.ts#L25), [mongodb-subscription-notifier.ts:1](../src/mongodb/mongodb-subscription-notifier.ts#L1), [all-cursor.contract.ts:15](../test/contracts/suites/all-cursor.contract.ts#L15)

### BR06 · Löschen und Aufbewahrung (P1)

- **PostgreSQL:** Scavenge verwaltet aktive Läufe pro Instanz.
- **MongoDB:** Physische Bereinigung standardmäßig deaktiviert; unsicheres Opt-in ist kein Freigabenachweis.
- [ ] **BR06-A** In isolierten Datenbanken nach Freigabe: Soft Delete, Wiederanlage, Tombstone und Richtlinienwechsel gegen parallele Writes prüfen. Sichtbarkeit im Stream und in $all vor/nach physischer Bereinigung, letztes Event, Abbruch, Fehler und Wiederanlauf separat belegen.

Voraussetzung: BR02. Belege: [postgres-event-store.service.ts:672](../src/postgres/postgres-event-store.service.ts#L672), [mongodb-event-store-lifecycle.ts:49](../src/mongodb/mongodb-event-store-lifecycle.ts#L49), [mongodb-event-store.service.ts:760](../src/mongodb/mongodb-event-store.service.ts#L760), [architecture.md:92](../doc/architecture.md#L92), [scavenge-contract-suite.ts:1](../test/contracts/scavenge-contract-suite.ts#L1)

### BR07 · Grenzen und Fehlersemantik (P1)

- **PostgreSQL:** toNumber weist unsichere Ganzzahlen ab.
- **MongoDB:** safeInteger weist unsichere Werte ab. Linkauflösung bei $>-Events nicht unterstützt.
- **Entscheidung:** 64-Bit-Vollbereich oder dokumentierte sichere Teilmenge? Linkauflösung Teil des Vertrags?
- [ ] **BR07-A** Für Revision, Generation und beide Positionswerte die letzte erlaubte und erste abgelehnte Zahl prüfen; kein Runden und keine Teilwrites. Links und Filter mit wirklichen Link-Events testen. SDK-Fehler und gRPC-Status vergleichen.

Voraussetzung: BR01. Belege: [postgres-value.ts:9](../src/postgres/postgres-value.ts#L9), [mongodb-values.ts:6](../src/mongodb/mongodb-values.ts#L6), [mongodb-event-store-reader.ts:195](../src/mongodb/mongodb-event-store-reader.ts#L195), [postgres-safe-integer-limits.md:3](../doc/postgres-safe-integer-limits.md#L3)

### BR08 · Failover und Shutdown (P2)

- **PostgreSQL:** Test mit mehreren Adaptern an einer Datenbank ist kein DB-Failover.
- **MongoDB:** Spezielle Election-, Commit- und Shutdown-Tests vorhanden. Keine Mehrhostabnahme hier.
- **Entscheidung:** Zieltopologie, Replikationsgarantien und zulässige Ausfallzeit festlegen.
- [ ] **BR08-A** Auf getrennter Infrastruktur Primärwechsel vor und nach Commit, Prozessabbruch und Wiederverbindung prüfen. Alle bestätigten IDs erhalten; unklare Ergebnisse separat abgleichen. Abos ab Checkpoint vollständig; Ressourcen nach Shutdown frei.

Voraussetzung: BR05, BR06. Belege: [load-balanced-adapter.e2e-spec.ts:78](../test/load-balanced-adapter.e2e-spec.ts#L78), [mongodb-commit-flight-live.e2e-spec.ts:1](../test/mongodb/mongodb-commit-flight-live.e2e-spec.ts#L1), [mongodb-process-shutdown.e2e-spec.ts:1](../test/mongodb/mongodb-process-shutdown.e2e-spec.ts#L1)

### BR09 · Wiederherstellung (P2)

- **PostgreSQL:** Kein entsprechender PostgreSQL-Wiederherstellungsnachweis im geprüften Material.
- **MongoDB:** Experimentelles Runbook und Restore-Fixtures vorhanden.
- **Entscheidung:** Zielwerte für Datenverlust und Wiederherstellungszeit vereinbaren.
- [ ] **BR09-A** Unter Schreiblast sichern, in frischer Umgebung zurückspielen, Events, Revisionen, Indizes, ACLs und Checkpoints prüfen; danach weiterlesen und schreiben. RPO/RTO messen.

Voraussetzung: BR03, BR06. Belege: [mongodb-backup-restore-runbook.md:3](../doc/mongodb-backup-restore-runbook.md#L3), [mongodb-backup-restore.e2e-spec.ts:1](../test/mongodb/mongodb-backup-restore.e2e-spec.ts#L1), [postgres-infrastructure.service.ts:1](../src/postgres/postgres-infrastructure.service.ts#L1)

### BR10 · Betriebsdiagnose und Last (P2)

- **PostgreSQL:** Metrikpfad vorhanden; kein gleichwertiger Lastnachweis in dieser Analyse.
- **MongoDB:** Lokaler Standardlastbericht ist kein Vergleich mit gleicher Topologie.
- **Entscheidung:** Payload-Verteilung, Parallelität, Zeitbudget, Lastdauer und Grenzwerte noch offen.
- [ ] **BR10-A** Gleiche Ressourcen und Durabilität, alternierende Durchgänge gegen Referenz. 100.000 Events in ca. 1-MB-Appends auf einem und mehreren Streams; vollständiger Readback, ACK/unklar/Fehler, p95/p99, Abo-Verzug und Speicher. Bei Überlast begrenzte Warteschlangen, aussagekräftige Metriken und Erholung prüfen.

Voraussetzung: BR08. Belege: [adapter-stats.service.ts:207](../src/operations/adapter-stats.service.ts#L207), [README.md:3](../doc/benchmarks/mongodb-standard-load/README.md#L3), [architecture.md:95](../doc/architecture.md#L95), [soak-testing.md:1](../doc/soak-testing.md#L1)

## Nächster Abschluss

BR02: Den Vertrag für wiederholte und konkurrierende Schreibvorgänge festlegen, bevor das Verhalten eines Backends zum Maßstab für das andere wird.
