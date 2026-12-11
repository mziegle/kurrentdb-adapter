# Experimental MongoDB backend

See the [architecture overview](../doc/architecture.md#mongodb-append-and-global-order) for the transaction and global ordering design.

## Setup

| Setting | Value |
| --- | --- |
| `EVENT_STORE_BACKEND` | `mongodb` |
| `MONGODB_URI` | Defaults to `mongodb://localhost:27017/?replicaSet=rs0` |
| `MONGODB_DATABASE` | Defaults to `kurrentdb_adapter` |

Use a dedicated database on a transaction-capable MongoDB deployment. The local and system-test setup uses MongoDB 7 replica sets. Migration from PostgreSQL or arbitrary MongoDB schemas is unsupported.

The adapter enforces `{ w: "majority", j: true }`. URI settings cannot weaken it. Tagged write concerns and numeric `w > 1` are rejected. A lost acknowledgement or deadline can leave the outcome unknown even with majority journaling. Reconcile against stored events before retrying. [MongoDB write concern](https://www.mongodb.com/docs/v7.0/reference/write-concern/)

## Compatibility and operational limits

- Numeric subscription cursors resume after the supplied revision or position. Named-stream forward reads include the supplied revision. Subscription `START` includes the first event and `END` starts after the current end.
- Positions and revisions are limited to JavaScript safe integers. Uniqueness is enforced on position and stream/generation/revision. Event IDs can repeat across streams.
- Retry recognition covers an exact single-event `NO_STREAM` replay while the original event is still the stream's only event and the stream has never been soft-deleted. IDs, metadata and data must match. A recognized retry can leave a gap in global positions. General write idempotency is still open.
- Backward subscriptions, named-stream filters, filter checkpoints, link resolution, metastream deletion, statistics and persistent subscriptions are unsupported. With `resolveLinks=true`, encountering a link event ends the read or subscription with `UNIMPLEMENTED`. Administrative and user-management stubs may return misleading success. Capability negotiation provides no access control.
- Set `MONGODB_UNSAFE_ENABLE_SCAVENGE=true` only for disposable or recoverable data. It enables permanent deletion in one potentially large transaction per stream and competes with appends for the global counter. Stop acts between streams. Completion reporting, persistent job state and cross-instance cancellation are unavailable.
- [Experimental group commit](mongodb-group-dispatcher.md) is off by default. Its shared admission protects only one process.

## Upgrade from the legacy event-ID index

Back up the database and stop all old adapter instances before upgrading. Startup ensures the position and stream-revision indexes, then drops the old adapter-created unique `eventId_1` index. Custom indexes are untouched. Mixed versions can recreate the old constraint, and downgrade may require restoring a backup if duplicate IDs now exist.

## Verification

Run the [shared stream contract](../test/mongodb/mongodb-contract.e2e-spec.ts) and [election suite](../test/mongodb/mongodb-failover.e2e-spec.ts) against disposable replica sets with Docker.

```sh
E2E_BACKEND=dev npm test -- mongodb-contract.e2e-spec.ts mongodb-failover.e2e-spec.ts
```

The election suite exercises controlled primary pauses. Broader network failure, storage loss and automatic subscription recovery remain open. See [production readiness checks](production-readiness-concept.md).
