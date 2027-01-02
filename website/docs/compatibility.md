---
sidebar_position: 4
title: gRPC compatibility and retention
---

# gRPC compatibility and retention

Factena supports a subset of the Streams API through the official KurrentDB client. Filtering is supported for `$all` reads and subscriptions, but not for named streams. Backwards subscriptions are not supported.

## Discovering available methods

Use `ServerFeatures.GetSupportedMethods` before calling optional RPCs. In the default configuration both backends advertise the five Streams methods, discovery itself, `Gossip.Read` and `Monitoring.Stats`. Gossip describes a single endpoint, not a replicated cluster.

Regular stream subscriptions work without persistent subscription groups. Neither backend implements persistent groups or the administrative operations `Shutdown`, `MergeIndexes`, `ResignNode`, `SetNodePriority` and `RestartPersistentSubscriptions`. These methods are absent from discovery and return gRPC `UNIMPLEMENTED` when called directly. The SDK may fall back to `GET /subscriptions`, which returns HTTP 501 rather than an empty list.

## Retention and scavenging

PostgreSQL advertises `StartScavenge` and `StopScavenge`. MongoDB disables both by default. Its unsafe opt-in is not a production recommendation. Send cancellation to the instance running the job. A missing or completed job returns `NOT_FOUND`; a batch already in progress may finish after cancellation.

Retention metadata (`$maxCount`, `$maxAge` and `$tb`) hides events from stream reads before scavenging. Hidden events can remain in storage and in `$all` until a scavenge runs. Truncation metadata alone does not scavenge a stream to absolute emptiness: the last event is retained.

PostgreSQL global positions use a sequence rather than full KurrentDB position semantics. Factena serializes inserts through commit, subject to the deployment and writer prerequisites in the repository's PostgreSQL global-position ordering guide.

## Retry recognition

For eligible retries, Factena uses the KurrentDB convention of matching event IDs in order at the stream revisions immediately following the expected revision. A match acknowledges the existing events without rewriting them. The returned revision and position refer to the last matched event, not necessarily the current end of the stream.

Both PostgreSQL and MongoDB compare IDs, not event types, data or metadata. A retry with changed content can succeed without storing the change. Use a new ID for a correction.

- With `NO_STREAM`, recognition is limited to one event while it is still the stream’s only event at revision 0. Do not rely on replaying an initial batch or a create request after later appends.
- With a numeric expected revision, the entire submitted range must already exist in order. A prefix can match, even if later events have been appended. A mismatched ID or a range extending past the last event results in a revision conflict.
- Use ordinary, live streams. System streams, metadata, retention and recreation can prevent recognition. MongoDB also requires valid retry markers on the stream and each matching event; older data without those markers cannot be recognized.

Event IDs do not guarantee exactly-once delivery. Do not rely on deduplication with `ANY`. See [Event IDs and retries](clients.md#event-ids-and-retries) for client responsibilities and recovery after a lost reply.
