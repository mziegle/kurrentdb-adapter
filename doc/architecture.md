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

Numeric subscription cursors resume after the supplied event. A forward named-stream read includes the supplied revision. After disconnecting, a subscriber resumes from its last safely processed checkpoint.

### Experimental MongoDB group commit

Set both `MONGODB_EXPERIMENTAL_GROUP_COMMIT=true` and `MONGODB_GROUP_COMMIT_ACKNOWLEDGE_SINGLE_ADAPTER=true` to try this mode with one adapter on disposable data. Group commit batches single-event `ANY` appends to distinct non-system streams into one transaction. One active group shares the global counter and one commit. The dispatcher collects for 1 ms and bounds each group to 32 requests or events and 1 MiB of estimated request data.

Group and ordinary mutations share process-local admission in this mode. Before dispatch, cancellation can remove a request. After dispatch, the caller can receive an unknown outcome while MongoDB continues processing. Capacity stays reserved until cleanup is confirmed. Other adapter instances bypass local admission. Mixed-instance experiments returned unknown outcomes for 38–40 of 60 writes. [Group commit tests](../test/mongodb/mongodb-group-app.e2e-spec.ts)

## 7. Deployment view

### MongoDB setup and listener configuration

The public listener defaults to port 2113 and the internal listener to loopback port 2213. The MongoDB backend is selected with `EVENT_STORE_BACKEND=mongodb` and uses a dedicated database configured through `MONGODB_URI` and `MONGODB_DATABASE`. The defaults are `mongodb://localhost:27017/?replicaSet=rs0` and `kurrentdb_adapter`. The adapter enforces `{ w: "majority", j: true }` and rejects tagged write concerns and numeric `w > 1`. A single-member replica set acknowledges a majority of one. Replication redundancy requires multiple voting data-bearing members. [Listener configuration and TLS](../README.md#configuration)

Before upgrading from a version that created the unique `eventId_1` index, back up the database and stop all old adapter instances. Startup ensures the position and stream-revision indexes before dropping that legacy index. Custom indexes stay in place. Downgrade may require restoring a backup if duplicate event IDs now exist.

### Shutdown

On shutdown, the proxy stops accepting connections and gives existing sockets 10 seconds before closing them and starting application shutdown. Existing HTTP/2 connections can carry streams during the grace period. MongoDB then bounds its wait for tracked work, cleanup and client closure to one second. If closure remains unconfirmed, it sets exit status 1 and continues waiting in the background. That failure status remains set even if cleanup later completes; the one-second response deadline is not a process-exit deadline.

The subscription wake-up change stream uses a separate Mongo client only for notification reads, with the same URI/database, a 5-second socket inactivity timeout, a 20-second server-selection timeout, a 2-second connect timeout, and a 5-second pool checkout timeout. Checkout includes connection setup, so its timeout leaves room for the driver to detect a stalled handshake during an election. These public driver options limit individual transport/selection phases of local `getMore`/`killCursors` work without changing transaction-client timeouts; they are not an overall `ChangeStream.close()` deadline. The notification client closes only after the notifier's close and consumption tasks settle, independently of write admission. The transaction client still remains open while any tracked read, write, session or cleanup is unconfirmed. A rejected notifier or notification-client close also conservatively retains the transaction client and reports a shutdown failure; this change does not guarantee process termination when cleanup itself rejects. There is no newly introduced forced process termination. The [standalone regression](../test/mongodb/mongodb-process-shutdown.e2e-spec.ts) checks natural exit within 45 seconds of SIGTERM with one former primary paused, an elected reachable replacement and an idle official-client subscription; this is not an exit guarantee for arbitrary live transactions or a total database outage.

Driver cursor close confirms local completion only: the driver can suppress `killCursors` failures, so neither a resolved close nor process exit proves that the old server destroyed its cursor. Cursor/session expiry remains server-managed. Finite notification timeouts can terminate a subscription when the driver's resume attempt cannot recover. A terminal notifier failure persists for the adapter process lifetime and also rejects new subscriptions when they enter live delivery. Client reconnection to that same process is not sufficient recovery: restart the adapter, then resume from the last application checkpoint. Automatic notifier restart is not implemented. [MongoDB driver connection options](https://www.mongodb.com/docs/drivers/node/current/connect/connection-options/)

## 8. Cross-cutting concepts

- Expected revisions implement optimistic concurrency. Client-streaming Append returns wrong expected version in the protocol payload, including revision zero.
### Retention and scavenging

Soft deletion hides the previous generation from named-stream reads. Tombstoning permanently rejects subsequent writes. Retention rules (`$maxCount`, `$maxAge`, `$tb`) hide events from named-stream reads while they remain in `$all` until scavenging. Scavenging preserves the last event when retention rules alone would empty a stream and can remove superseded metadata events. MongoDB scavenging is off by default. `MONGODB_UNSAFE_ENABLE_SCAVENGE=true` enables permanent deletion in one potentially large transaction per stream using the global writer lock. Stop requests take effect between streams. Completion reporting and cross-instance cancellation are unavailable.
### BatchAppend limits and retries

- By default BatchAppend has no process-wide active-session cap or server-imposed session lifetime. Operators may opt in independently using `BATCH_APPEND_MAX_SESSIONS` (positive decimal safe integer) and `BATCH_APPEND_MAX_SESSION_MS` (positive decimal integer at most 2147483647). Invalid configured values cause BatchAppend calls to fail with `UNAVAILABLE`. A configured cap rejects excess sessions with `RESOURCE_EXHAUSTED`; one client can occupy every slot and deny service to others, so this is not a fairness or denial-of-service protection. A configured lifetime expires even active calls with `DEADLINE_EXCEEDED`; dispatched writes may still commit and their outcomes are uncertain. Reconcile before retrying. Backend work remains accounted until cleanup settles. On input half-close, the adapter finishes after dispatched responses and cleanup, preserving its previous default; unlike Kurrent's observed behavior it does not wait indefinitely. These options do not bound HTTP/2 connections or transport buffers.
- BatchAppend bounds retained work to 64 groups, 10,000 events and 16 MiB of estimated request data per session, plus a 64 MiB process-wide estimate. Incomplete groups expire after 30 seconds. Dispatched work remains charged until response handling and backend cleanup settle. These estimates cover retained requests. Transport buffers and total process memory require separate limits.
- A started transaction can outlive a client deadline or cancellation. Reconcile unknown outcomes before replaying. MongoDB recognizes an exact single-event `NO_STREAM` retry only while that event remains the stream's sole initial event and the stream has never been soft-deleted. A recognized retry can leave a global position gap.

## 9. Architecture decisions

| Decision | Benefit | Cost |
| --- | --- | --- |
| MongoDB global counter in the event transaction | Atomic positions and event visibility across streams and adapter instances | Shared write hot spot, retries and rising tail latency under contention |
| Majority acknowledgement with journaling | Acknowledgement requires the configured voting data-bearing majority and journal persistence | Commit latency depends on replication and storage. Loss of quorum can prevent progress |
| Optional group commit | Eligible appends share a transaction and commit round trip | Queueing latency and a shared failure outcome. Local admission cannot coordinate multiple adapters |
| Shared subscription notifier | One MongoDB change stream per process supports local and remote writes | Wake-ups fan out and sparse filters can repeat scans |

See the [standard MongoDB load results](../benchmark/results/mongodb-standard-load/README.md).

## 10. Quality requirements

- Concurrent writes with the same expected revision must not both advance that stream.
- A resumed MongoDB `$all` subscriber must see later committed positions in order, even when another adapter wrote them.
- An acknowledged MongoDB append should survive a primary election. The [failover suite](../test/mongodb/mongodb-failover.e2e-spec.ts) covers controlled primary pauses. Wider readiness checks include checkpoint recovery, interrupted commits, mixed write contention, and subscription lag under sustained load.

## 11. Risks and technical debt

MongoDB limits positions and revisions to JavaScript safe integers. Full `uint64` support needs exact values across protobuf, application arithmetic, storage and queries. The proposed design uses `bigint` and BSON Decimal128, with an offline migration that validates existing data.

General write idempotency, subscription recovery across elections, and complete client parity remain open. MongoDB lacks backward subscriptions, named-stream filters, filter checkpoints, link resolution, metastream deletion, statistics and persistent subscriptions. With `resolveLinks=true`, encountering a link event returns `UNIMPLEMENTED`.

## 12. Glossary

| Term | Meaning |
| --- | --- |
| Revision | Event number within one stream |
| Global position | Event's ordering key within one database |
| `$all` | Read or subscription across streams in global position order |
| Scavenging | Physical removal of eligible stored events |
| Group commit | One MongoDB transaction for several independent eligible appends |

[arc42 template overview](https://arc42.org/overview/)
