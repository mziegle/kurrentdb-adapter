# Adapter architecture

## 1. Introduction and goals

Run the official KurrentDB client against a database-backed subset of the Streams API. The main goals are client-compatible stream operations, atomic writes with expected-revision checks, and reliable subscription cursors. [README](../README.md) lists the supported surface.

## 2. Constraints

The adapter exposes KurrentDB's protobuf/gRPC contract. Its positions are synthetic, so a checkpoint belongs to the backend and database that produced it. PostgreSQL is the default. MongoDB is experimental and needs a transaction-capable deployment. The local and system-test setup uses MongoDB 7 replica sets.

## 3. Context and scope

```mermaid
flowchart LR
    Client["KurrentDB client / kcli"] --> Listener["Public TCP listener"]
    Listener --> Grpc["NestJS gRPC controllers"]
    Listener --> Probes["HTTP health and compatibility endpoints"]
    Grpc --> Backend["EventStoreBackend"]
    Backend --> PostgreSQL
    Backend --> MongoDB
```

The adapter owns protocol mapping, stream and retention rules, and subscription delivery. The database owns transactional storage and replication. Deployment controls provide access control.

## 4. Solution strategy

| Backend | Write coordination | Subscription wake-up |
| --- | --- | --- |
| PostgreSQL | Per-stream advisory transaction lock and a database sequence for positions | `LISTEN` / `NOTIFY` |
| MongoDB | One transactional global counter shared by writers across adapter instances | One database change stream per adapter process |

PostgreSQL allows unrelated streams to write concurrently. A sequence value can be assigned before another transaction commits, so sequence order alone does not enforce commit order. MongoDB trades that concurrency for transactional position allocation.

## 5. Building block view

- [Bootstrap and proxy](../src/main.ts) expose the public listener and forward gRPC to NestJS.
- [Streams controller](../src/streams/streams.controller.ts) translates client requests and maps backend results to protocol responses. BatchAppend assembles fragments by correlation ID and bounds buffering.
- [Backend provider](../src/postgres/postgres.module.ts) selects PostgreSQL or MongoDB through the common backend interface.
- [MongoDB store](../src/mongodb/mongodb-event-store.service.ts) manages event documents, stream state, retention policies, and global positions.

## 6. Runtime view

### MongoDB append and global order

1. The adapter opens a MongoDB transaction and increments the shared `counters/global` document to reserve positions.
2. While holding that transactional write, it checks the stream state and expected revision. It inserts events and updates stream state and, for metadata writes, the affected retention policy.
3. MongoDB commits those changes together. An aborted transaction also rolls back the counter increment. Some successful transactions can reserve positions without inserting events, so readers must tolerate gaps.

The counter is scoped to one adapter database. Every append competes for it even if the streams differ. For example, if one append reserves positions 10 and 11, another transaction cannot commit an event at 12 while that reservation remains unresolved. This prevents a forward `$all` cursor from passing an earlier position that will become visible later. Concurrent writers can hit write conflicts and retry. A lost response can leave the client unsure whether the write committed. [MongoDB transaction behavior](https://www.mongodb.com/docs/manual/core/transactions-production-consideration/)

### Read and subscribe

Named streams use revisions. MongoDB reads stream state, retention policy, and events in one snapshot per read or subscription batch. `$all` queries use majority reads and global positions. A notification wakes the subscriber, which queries from its last cursor. MongoDB change-stream resume tokens stay internal.

## 7. Deployment view

The public listener defaults to port 2113 and the internal listener to loopback port 2213. See [configuration and TLS](../README.md#configuration) and [MongoDB setup](../docs/mongodb.md). A single-member MongoDB replica set acknowledges a majority of one. Replication redundancy requires multiple voting data-bearing members.

## 8. Cross-cutting concepts

- Expected revisions implement optimistic concurrency. Client-streaming Append returns wrong expected version in the protocol payload, including revision zero.
- Soft deletion hides the previous generation from named-stream reads. Tombstoning permanently rejects subsequent writes. Retention also hides events from named-stream reads, while stored events remain in `$all` until scavenging. See [scavenging](../docs/scavenging.md).
- A started transaction can outlive a client deadline or cancellation. Reconcile an unknown outcome before replaying a write. See [proxy shutdown](../docs/proxy-shutdown.md) and [BatchAppend limits](../docs/batch-append-buffer-limits.md).

## 9. Architecture decisions

| Decision | Benefit | Cost |
| --- | --- | --- |
| MongoDB global counter in the event transaction | Atomic positions and event visibility across streams and adapter instances | Shared write hot spot, retries and rising tail latency under contention |
| Majority acknowledgement with journaling | Acknowledgement requires the configured voting data-bearing majority and journal persistence | Commit latency depends on replication and storage. Loss of quorum can prevent progress |
| Optional group commit | Eligible appends share a transaction and commit round trip | Queueing latency and a shared failure outcome. Local admission cannot coordinate multiple adapters |
| Shared subscription notifier | One MongoDB change stream per process supports local and remote writes | Wake-ups fan out and sparse filters can repeat scans |

See the [group commit experiment](../docs/mongodb-group-dispatcher.md) and [standard MongoDB load results](../benchmark/results/mongodb-standard-load/README.md).

## 10. Quality requirements

- Concurrent writes with the same expected revision must not both advance that stream.
- A resumed MongoDB `$all` subscriber must see later committed positions in order, even when another adapter wrote them.
- An acknowledged MongoDB append should survive the primary election scenarios covered by the [failover suite](../test/mongodb/mongodb-failover.e2e-spec.ts). See [readiness checks](../docs/production-readiness-concept.md) for wider validation.

## 11. Risks and technical debt

MongoDB uses JavaScript safe integers for positions and revisions. General write idempotency, subscription recovery across elections, and complete client parity remain open. Experimental group commit and scavenging are disabled by default. See [MongoDB limitations](../docs/mongodb.md).

## 12. Glossary

| Term | Meaning |
| --- | --- |
| Revision | Event number within one stream |
| Global position | Event's ordering key within one database |
| `$all` | Read or subscription across streams in global position order |
| Scavenging | Physical removal of eligible stored events |
| Group commit | One MongoDB transaction for several independent eligible appends |

[arc42 template overview](https://arc42.org/overview/)
