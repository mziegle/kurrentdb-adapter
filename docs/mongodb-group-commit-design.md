# MongoDB group commit decision

The ordinary per-append transaction remains the default. Group commit was introduced as a default-off experiment to amortize commit costs across independent writes while preserving global ordering.

The deciding trade-off is fewer commits versus queueing, shared failure outcomes and extra ownership tracking. The shared counter still limits write concurrency. Process-local admission cannot coordinate competing adapter instances, so evidence from one adapter cannot justify multi-instance use.

See [implementation, limits and evidence](mongodb-group-dispatcher.md).
