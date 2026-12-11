# Production readiness checks

Use these scenarios to assess a target deployment. The [architecture overview](../doc/architecture.md) describes the design. MongoDB remains experimental.

| Area | Evidence to collect |
| --- | --- |
| Restart and durability | Verify acknowledged events and saved checkpoints after adapter restart and database failover. Reconcile writes interrupted during commit. |
| Concurrent writes | Stress one stream with competing expected revisions and unrelated streams with global reads. Check duplicates, omissions, ordering and tail latency. |
| Reads and subscriptions | Check forward and backward reads, retention, cursor resumption and long-running Navigator subscriptions under concurrent writes and disconnects. |
| Deployment compatibility | Check health and discovery endpoints, TLS and connection limits with the intended clients and proxy configuration. |
| Load and recovery | Measure throughput, p95/p99 latency, write conflicts, pool pressure and subscriber lag during steady load, failover and recovery. |

Use the official client through the repository's `kcli` where it covers the scenario. See [contributor testing instructions](../CONTRIBUTING.md) and [MongoDB verification](mongodb.md#verification).
