# Experimental MongoDB group commit

## Experimental application integration

The default path uses one transaction per append. To test group commit on disposable data, set both flags to `true`.

- `MONGODB_EXPERIMENTAL_GROUP_COMMIT`
- `MONGODB_GROUP_COMMIT_ACKNOWLEDGE_SINGLE_ADAPTER`

The second flag records the operator's single-adapter assumption. Other adapter instances and direct MongoDB writers bypass local admission and can cause transaction conflicts.

## How it works

The dispatcher groups single-event `ANY` appends to distinct non-system streams. It uses a 1 ms collection window and allows one active group, up to 32 requests or events, 1 MiB estimated bytes per group, and 4 MiB retained bytes. Waiting for admission can take longer than the collection window.

The group shares one transaction, the global counter and one majority-journaled commit. Other mutations use ordinary transactions. Both paths share bounded process-local admission when grouping is enabled. The [start boundary](mongodb-cooperative-dispatcher.md) describes how ownership passes to the transaction runner.

## Trade-offs

- One commit amortizes database round trips across eligible appends. Queueing adds latency, and all groups still compete for the same global counter.
- Before a group starts, cancellation or deadline expiry removes the request. After it starts, a caller can receive an unknown outcome while MongoDB continues processing. A failed group can leave multiple callers with uncertain outcomes. Reconcile each write before retrying.
- Unconfirmed cleanup retains admission and capacity. This protects active work but can stall later requests. See [admission limitations](mongodb-admission-review-limitations.md).

## Evidence

The [application tests](../test/mongodb/mongodb-group-app.e2e-spec.ts) cover opt-in behavior and grouped writes through the official client. The [election tests](../test/mongodb/mongodb-failover.e2e-spec.ts) include grouped writes before and after a primary pause and a simulated lost acknowledgement after a real commit.

Three short instrumented, single-node comparisons reached 85–108% of the KurrentDB reference throughput on one concurrent workload. Run order, profiling and differing durability configurations limit the comparison. In separate concurrent mixed-instance runs, 38–40 of 60 writes returned unknown. These observations support retaining the default-off, single-adapter experimental scope.
