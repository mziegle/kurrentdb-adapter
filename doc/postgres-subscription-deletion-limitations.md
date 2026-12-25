# PostgreSQL subscription deletion compatibility limits

The single-stream subscription sends the tombstone revision as the exact decimal string `9223372036854775807` to the gRPC serializer and then terminates with StreamDeleted. Its stored internal event revision is still an ordinary stream revision. This special case does not implement general 64-bit revision or position support: existing PostgreSQL paths use JavaScript numbers (`toNumber`) and do not reliably reject values beyond the safe integer range. Do not rely on exact operation at those ranges; full-width handling or consistent fail-closed validation remains necessary.

The pinned Kurrent reference's finite native SDK read after subscribing to an already soft-deleted stream and recreating it returned StreamNotFound in the tested sequence, while PostgreSQL returned the recreated event. Subscription delivery matched. This finite-read difference is not resolved by the subscription change.

The deletion differential and gated in-process PostgreSQL race tests cover their stated sequences, not all retention, concurrent scavenging, numeric boundaries, cross-instance or failover cases. Global `$all` tombstone presentation has not been compared by these tests.
