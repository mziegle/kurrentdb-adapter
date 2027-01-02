# MongoDB exact-revision retries: compatibility and limits

This describes the experimental MongoDB adapter's numeric expected-revision replay recognition, not a general exactly-once guarantee or a contract for other backends. Comparisons are scoped to the pinned KurrentDB 26.1.1 fixture and official Node client in the [serial probes](../test/retry-contract-explore.md); they do not establish parity across versions or failures.

## What recognition means

For an eligible live stream and stale numeric expected revision, the adapter compares proposed event IDs in order with the stored range immediately after that revision. If checks pass, it acknowledges those existing events without appending. The returned revision and original position belong to the last matched event, not necessarily the stream's current end. A matching prefix can succeed even after later appends. Different IDs, order or offset, or a range extending beyond the stored end are rejected in the tested cases.

**ID matches prove neither content nor original request boundaries.** The range can be a prefix or span events originally written in separate appends. Data, event type/metadata and custom metadata are not compared. A serial probe changed data while keeping IDs and received success, with the original data unchanged. Keep durable evidence of the original request, IDs, order, expected revision and content; never reuse an ID for changed content. The `NO_STREAM` path uses the same ID and provenance checks, but only for a single initial event while the stream remains at revision 0.

## Eligibility and limits

The numeric path requires a non-system, live, non-recreated stream, a safe nonnegative stale expected revision, a nonempty in-range batch, contiguous matching rows and valid positions. A metadata stream or retention record prevents recognition, as do missing or mismatched candidate evidence and lifecycle ambiguity; a tombstone returns the deleted-stream error. A rejection is not proof the original request failed. A successful recognition can reserve global positions and leave gaps.

Numeric recognition requires `retryProvenance: 1` on the stream and every candidate row. Missing or unknown markers fail closed; there is no legacy unmarked-history fallback, regardless of history size. Indexed candidate-range checks replace a full-history count, so 4,096 is **not** a history-size limit for marked streams. Work on that range grows with the submitted batch, not a constant independent of batch size; it is not a bound on transaction latency or total resource use. See [provenance and deployment limits](mongodb-numeric-retry-limit.md).

Use a fresh database and only compatible participating writers, with consistent backup and restore of all related state. These are operational prerequisites, **not enforced by the application**; mixed-version or out-of-band writers and partial/inconsistent restores are unsupported. Markers are not independent proof against external mutation or corruption.

## Authorization and uncertain outcomes

Replay recognition is not an authorization mechanism. Acknowledgment does not prove access is currently permitted or that revocation races are fenced. Security is configuration-dependent and experimental; see [MongoDB security state](mongodb-security-state-experiment.md) and [write-fence limitations](mongodb-write-fence.md).

A timeout, disconnect or cancellation can leave commit outcome **unknown**; the original operation may still complete. Do not blindly retry, change IDs or contents, or assume absence proves it has settled. Reconcile using trusted request and stream evidence, accounting for in-flight operations, retention and lifecycle changes. If the outcome cannot be established safely, keep it unknown and escalate; application-specific coordination and durable evidence may be required.

Serial comparisons used acknowledged original writes. Separate worker races on disposable single-node fixtures observed one stored batch but do not prove recovery from unknown commit or failover; earlier and later observations differ ([race observations](../test/retry-race-observation.md), [probe notes](../test/retry-contract-explore.md)). Controlled two-adapter lifecycle, metadata and physical-scavenge race tests cover particular interleavings, not all races or authorization revocation. Retention and scavenge can remove evidence or make a retry ineligible; reference outcomes changed after restart in some experiments, without establishing MongoDB parity or general durability ([observations](../test/retry-retention-disposable-20261226.md)). These observations are not a production-readiness claim.
