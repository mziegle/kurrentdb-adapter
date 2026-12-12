# Single-stream burst checkpoint

Run from the repository root with **Node 24** and dependencies installed via
`npm ci`. This small external-endpoint harness complements `kcli bench report`:
that command runs its existing scenario/report workflow; this harness controls
one pre-generated, sequential single-stream burst without provisioning services.
Only the installed official `@kurrent/kurrentdb-client` **1.1.1** is used.

## Repeatable commands

Supply already-running, disposable endpoints; these commands do not start,
restart, reconfigure or delete any database. They create unique streams using
`--prefix` plus a UUID (and a separate `-warmup` stream), and leave them in place.
Use environment variables for credential-bearing connection strings rather than
shell arguments. Each target must run in a separate Node process.

```sh
node --test scripts/benchmark/*.test.cjs
mkdir -p benchmark/local

# Set these externally; do not commit credentials or local endpoint manifests.
# MONGO_ADAPTER_URL: official-client connection string for the Mongo adapter
# REFERENCE_URL: official-client connection string for the reference server
BURST_URL="$MONGO_ADAPTER_URL" node scripts/benchmark/burst.cjs \
  --target mongo --prefix checkpoint --count 1000 \
  --byte-budget 65536 --payload-bytes 1024 \
  --output benchmark/local/mongo-smoke.json
BURST_URL="$REFERENCE_URL" node scripts/benchmark/burst.cjs \
  --target reference --prefix checkpoint --count 1000 \
  --byte-budget 65536 --payload-bytes 1024 \
  --output benchmark/local/reference-smoke.json

# Larger checkpoint, only when intentionally requested:
BURST_URL="$MONGO_ADAPTER_URL" node scripts/benchmark/burst.cjs \
  --target mongo --prefix checkpoint --count 100000 \
  --byte-budget 1048576 --payload-bytes 1024 \
  --output benchmark/local/mongo-burst.json
```

All options also accept `BURST_` environment variables: uppercase and replace
hyphens with underscores. CLI values take precedence.

| Option | Default / meaning |
| --- | --- |
| `--url` | Required connection string, or `BURST_URL`; no built-in host/port |
| `--target` | `external`; non-secret label, letters/digits/underscore/hyphen |
| `--prefix` | `burst`; same allowed characters, max 80 |
| `--count` | 1000; positive safe integer, at most 1,000,000 |
| `--payload-bytes` | 1024 ASCII `x` bytes; JSON fields add bytes |
| `--byte-budget` | 1,048,576 UTF-8 bytes of JSON **event data** per append |
| `--batch` | 1,000,000 events maximum per append; byte budget also applies |
| `--deadline-ms` | 30,000; each write/cleanup and each complete read phase is bounded |
| `--max-read-events` | 1,000,000; must exceed count; caps stream/global scanning |
| `--global-read` | Off; explicit opt-in scan of **all database history**, from START |
| `--output` | Optional new JSON path; parent directory must exist; refuses overwrite |

`BURST_GLOBAL_READ` is `true`/`false`. Numeric inputs are finite positive safe
integers with safety ceilings; pre-generated data is capped at an estimated
256 MiB (not a hard JavaScript heap limit). An individual event larger than the
data budget fails, rather than producing an oversized batch. For 1,000,000
events, explicitly increase `--max-read-events` above count.

JSON is printed on stdout, optionally written to the selected file. Exit 0
requires all ACKs, expected revisions, stream verification, optional global
verification and awaited client disposal. Reports contain no full UUID arrays,
event bodies, connection queries, credentials or raw SDK errors. The stream UUID,
SDK/Node versions, companion-source SHA-256, configuration and aggregate counters
are retained. Keep reports under ignored `benchmark/local/`; do not commit raw
logs/results. Labels and prefixes must never contain secrets.

## What this verifies and measures

- Ordinary sequential `appendToStream` with multi-event arrays, **one in-flight
  append** and one target stream; no harness-side group commit or automatic retry.
  The SDK can negotiate BatchAppend RPC: this is not a claim that the classic
  Append RPC is selected. Disable experimental server-side group commit in the
  externally supplied adapter configuration; the client cannot prove that setting.
- `streamState: NO_STREAM`, then the previous acknowledged numeric revision.
  Warmup rejects both repeated NO_STREAM and a stale numeric revision with fresh
  sentinel IDs, and reads back the warmup to ensure rejected sentinels are absent.
- Full stream readback checks ID, stream, ordinal revision, type, synthetic data,
  duplicate IDs and strictly increasing `(commit, prepare)` positions.
- Optional `$all` validation checks target IDs/revisions/data and global position
  order. Only the first item of a new page with the same position **and ID** may
  count as inclusive cursor overlap. The seven independent guard fixtures cover
  overlaps, duplicates, equal-position/different-ID and backwards positions.
  A global read hitting its scan limit/deadline fails; it never silently succeeds.
- `ackWallMs` covers only the sequential write/ACK phase, including SDK work in
  the calls. Warmup, UUID/event/batch generation and stream/global reads have
  separate timers. Append p50/p95/p99 use successful **append-call** samples
  (sorted index `floor((n-1)*p)`), not per-event latency. No wire-byte claim:
  UUIDs, metadata, protobuf, gRPC and transport overhead are excluded from budget.
- On an append error/deadline, stop issuing writes; do not replay uncertain work.
  Count attempted, acknowledged and unknown events separately, then read the
  stream and count acknowledged/unknown IDs observed. `unknownNotObserved` is
  only a snapshot, **not proof of rollback or loss**: a timed-out commit may finish
  later. Read/cleanup errors remain failures. No unconditional `process.exit`.
  SDK cleanup confirmation is local, not proof of server-side cancellation.
  Use an outer process watchdog in automation; a forced kill is incomplete, not
  a successful zero-error run. Local operation deadlines are not a total-run SLA.

## Comparison limits and setup manifest

Before comparing runs, separately record adapter Git/build revision and effective
backend/group-commit settings, exact server versions and immutable image digests,
resource limits (including host adapter/client), storage, durability/write concern,
TLS/auth, topology, existing data volume and competing load. These are externally
supplied facts, not values this client invents. Use pinned images rather than a
moving `latest` tag. The implementation smoke used Node 24.22.3, SDK 1.1.1, a
single-member Mongo replica set and a KurrentDB reference; this is a functionality
checkpoint, not a production or performance-parity result.

The payload is synthetic and repetitive, not a measured Journey→Calls size
distribution. ACK duration is not end-to-end transformation/refresh time. A
single-member majority/journaled setup does not prove HA, crash durability or
parity with reference flush policy. Repeated comparisons should alternate target
order and report resource/durability differences rather than declare a winner.

Historical scratch runs using the wrong SDK option (`expectedRevision` instead
of `streamState`) are invalid pilots. A previous global validator skipped equal
positions beyond legitimate page overlaps: earlier successful stream readbacks
remain useful, but do not retroactively claim complete global duplicate coverage.
No historical benchmark data is included or rewritten by this port.
