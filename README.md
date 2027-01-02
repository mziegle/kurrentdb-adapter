<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="doc/brand/factena-dark.svg">
    <img alt="Factena" src="doc/brand/factena-light.svg" width="420">
  </picture>
</h1>

**Store facts. Derive state.**

Factena is an event store backed by PostgreSQL by default, with an experimental MongoDB backend.

Its current interface implements a compatible subset of the KurrentDB/EventStore `Streams` gRPC API, so users can connect the official KurrentDB client without running a full KurrentDB node. A separate HTTP-based interface is planned alongside gRPC; it is not implemented yet.

After installing the dependencies, run `npm run --silent factena -- --help` from the repository root. See the [Factena CLI guide](cli/README.md#install) for installation and configuration.

See the [backend readiness assessment](doc/backend-readiness.md) for verified behavior, known gaps and proposed release criteria.

Read the [arc42 architecture overview](doc/architecture.md) for the request flow, MongoDB global ordering, and design trade-offs.

Development and contributor information lives in [CONTRIBUTING.md](CONTRIBUTING.md).

The documentation website lives in [website](website). To preview it locally,
run `npm ci --prefix website` followed by `npm --prefix website start`. The
GitHub Pages workflow builds it on pushes to `master`; configure the repository's
Pages source as GitHub Actions before the first deployment.

## What It Supports

- `Append`
- `BatchAppend`
- `Read`
- `ReadAll`
- stream metadata retention with `$maxCount`, `$maxAge`, and `$tb`
- stream subscriptions
- `$all` subscriptions
- `Delete`
- `Tombstone`
- scavenging through the partial `Operations` service (MongoDB: disabled by default; see [MongoDB safety notes](doc/architecture.md#mongodb-setup-and-listener-configuration))

## Behavior Notes

- The adapter persists events in PostgreSQL by default; the experimental [MongoDB backend](doc/architecture.md#mongodb-setup-and-listener-configuration) is opt-in and is not production-ready.
- It is compatible with the official `@kurrent/kurrentdb-client` for the currently supported surface.
- Retention rules affect stream reads immediately, but hidden records can remain visible in `$all` until scavenging runs.
- The adapter follows the KurrentDB rule that truncation metadata alone does not scavenge a stream down to absolute emptiness.
- MongoDB can recognize some stale numeric expected-revision retries by matching event IDs, without comparing content; this is not an exactly-once guarantee. It requires a fresh database and compatible participating writers, among other conditions that the application does not enforce. See [retry compatibility and deployment prerequisites](doc/mongodb-id-retry-compatibility.md), including how to handle unknown outcomes.
- For experimental MongoDB full backups and isolated recovery, see the [backup and restore runbook](doc/mongodb-backup-restore-runbook.md).
- After a terminal MongoDB notification change-stream failure, the adapter attempts bounded automatic recovery. If retries are exhausted or cleanup cannot be confirmed, notifier waiters fail until the process is restarted; resume interrupted subscriptions from a safely processed checkpoint. See [notifier recovery](doc/architecture.md#mongodb-notifier-recovery).

More scavenging detail is documented in [retention and scavenging](doc/architecture.md#retention-and-scavenging).

## Limitations

- This is a partial adapter, not a full KurrentDB replacement.
- PostgreSQL global positions use a sequence, not full KurrentDB position semantics. Sequence allocation alone does not establish commit order; the adapter serializes event inserts through commit with an advisory lock, subject to the writer and deployment prerequisites in [PostgreSQL global-position ordering](doc/postgres-global-order.md). MongoDB uses a transactional global counter.
- `Append` wrong-expected-version failures are returned as `AppendResp.wrongExpectedVersion` because that is what the Kurrent client expects.
- Filtering is supported on `$all` reads and `$all` subscriptions, not direct named-stream reads or subscriptions.
- Backwards subscriptions are not supported.
- Requests that are neither named-stream operations nor `$all` operations are not supported.

## Configuration

PostgreSQL is the default. For the experimental MongoDB backend, its configuration, unsafe opt-ins and restrictions, see [MongoDB safety notes](doc/architecture.md#mongodb-setup-and-listener-configuration). Experimental group commit is default-off and does not provide production-ready multi-instance operation.

To use the local single-node MongoDB replica set in development:

```bash
EVENT_STORE_BACKEND=mongodb \
MONGODB_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true' \
MONGODB_DATABASE=kurrentdb_adapter \
npm run dev
```

The development chart stores MongoDB data on a persistent volume. Use `npm run stop -- dev` to pause the cluster workloads.

Use either `POSTGRES_URL`:

```bash
POSTGRES_URL=postgres://postgres:postgres@localhost:5432/kurrentdb_adapter
```

Or the individual PostgreSQL settings:

```bash
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=kurrentdb_adapter
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
```

The external listener defaults to:

```bash
GRPC_URL=0.0.0.0:2113
```

The adapter also starts an internal Nest gRPC server. Unless `INTERNAL_GRPC_URL` is set, its address is `127.0.0.1` with the public port plus 100; with the default public port this is:

```bash
INTERNAL_GRPC_URL=127.0.0.1:2213
```

The external listener acts as a lightweight TCP probe proxy in front of that internal gRPC server.

`GRPC_MAX_RECEIVE_MESSAGE_BYTES` sets the maximum inbound gRPC message size on the internal server, before protobuf decoding. It defaults to 4,194,304 bytes (4 MiB) and can be lowered to a positive decimal integer; 4 MiB is also the hard maximum. Empty, zero, negative, malformed, and larger values fail startup. This applies per message to all RPCs, not per append or stream. The official Node client's default BatchAppend batch size is 3 MiB; the extra MiB allows protobuf framing overhead, but unusually large individual events or metadata can exceed the cap, and lowering it may require smaller client batches. Rejected streaming writes can have unknown outcomes; do not assume rollback. The client may fail unrelated pending BatchAppend promises on a stream error.

This limit bounds individual received messages, not total process memory, connections, simultaneous RPCs, decompression overhead, or aggregate stream buffering. Deploy connection/rate limits and resource isolation separately; see [BatchAppend buffering limits](doc/architecture.md#batchappend-limits-and-retries).

### Public proxy connection bounds

`PROXY_MAX_CONNECTIONS` defaults to 1024 concurrent accepted public TCP sockets (including probes and HTTP/2 connections); valid values are decimal integers from 1 to 100000. Excess sockets are immediately closed. A slot is released when the client socket closes. This is per process, not per IP, and includes long-lived subscriptions.

`PROXY_PREFACE_TIMEOUT_MS` defaults to 10000 ms and accepts decimal integers from 0 to 2147483647; 0 disables it. It is an absolute deadline from TCP acceptance in plaintext mode or from successful handshake in TLS mode. Incoming bytes do not reset it. It closes both sides unless the client sends the complete 24-byte HTTP/2 connection preface in time. This protects silent and slow partial-preface sockets, but also closes HTTP/1 or other non-HTTP/2 connections still open after the deadline; increase or disable it if required. Complete HTTP/2 prefaces disable this deadline even if no valid HTTP/2 session follows: a client can bypass the deadline simply by sending the preface. There is deliberately no established-connection idle timeout, so quiet subscriptions are not disconnected; the connection cap can still be exhausted by idle or malicious established clients. Neither setting is an authentication or rate limit. Invalid values fail startup without printing the supplied value.

These limits apply only to the public proxy. Direct access to `INTERNAL_GRPC_URL` bypasses them completely. Use an external gateway and process supervision for additional connection, rate, and shutdown controls.

On SIGTERM or SIGINT, the proxy stops accepting connections and allows existing connections a fixed 10-second grace period before destroying remaining client and upstream sockets. It does not send HTTP/2 GOAWAY, so existing connections can carry streams during that period. Normal Nest shutdown starts afterwards and is not bounded by the proxy deadline. Forced disconnects interrupt subscriptions; resume from a safely processed checkpoint. An interrupted or unacknowledged write has an unknown outcome and may already have committed; reconcile before retrying according to the application's idempotency rules. See [proxy shutdown](doc/architecture.md#shutdown).

### TLS and deployment

Set both variables to enable TLS on the public proxy:

```bash
GRPC_TLS_CERT_FILE=./certs/adapter-chain.pem
GRPC_TLS_KEY_FILE=./certs/adapter-key.pem
```

Supply a PEM certificate chain (leaf certificate first) and its matching unencrypted PEM private key. Mount the files read-only when running the container and restart the adapter after replacing them. Invalid or incomplete configuration fails startup. When both variables are absent, the public proxy uses plaintext.

TLS requires version 1.2 or newer. The public listener negotiates HTTP/2 for gRPC and HTTP/1.1 for HTTPS probes. Its TCP connection limit also counts pending handshakes, which have a separate 10-second timeout. The proxy-to-Nest hop remains plaintext on loopback. TLS mode requires `INTERNAL_GRPC_URL` to use `127.0.0.1`, `::1`, or `localhost`.

Use a hostname in the client connection string that matches the certificate. For a private CA, configure it in the official client with `tlsCaFile`, for example `kurrentdb://adapter.example.internal:2113?tls=true&tlsCaFile=./certs/adapter-ca.pem`. Configure HTTP health checks to use HTTPS on the public listener.

TLS encrypts traffic and lets clients verify the server. The public server does not support client authentication or authorization; experimental security components are isolated and are not enabled on it. See the [public security preflight](doc/public-security-preflight.md). User-management RPCs, including user details and password changes, are unsupported and return gRPC UNIMPLEMENTED; they are not advertised in feature discovery. Anyone who can reach either listener can use the adapter's operations, including destructive operations. Bind the public listener to loopback or a private interface, restrict access to trusted workloads, and protect the internal listener from untrusted local processes. Use an authenticated gateway where access control is required. Restrict database connectivity, use database authentication and TLS appropriate to the backend, and manage credentials outside the repository. See the [MongoDB backend limitations](doc/architecture.md#11-risks-and-technical-debt).

Logs may contain sensitive data. Trace logging can include request fields and event metadata. The proxy logs protocol and request metadata, not raw first-chunk previews, and omits unhandled HTTP request targets; other logs can include client-supplied identifiers. Credential-name redaction and metadata allowlisting do not guarantee that secrets are absent. Avoid trace logging with sensitive data, restrict and retain logs appropriately, and do not put secrets in URLs or client-controlled identifiers.

## Running The Test Laboratory

Prepare the Kubernetes context and images using the [Helm guide](deploy/README.md).
Run a reproducible scenario with the repo CLI.

```bash
npm ci --prefix cli
node cli/dist/index.js lab list
node cli/dist/index.js lab run smoke --timeout 8m --output lab-results --cleanup
```

Each run has a dedicated namespace and finite Kubernetes Jobs. The CLI writes
JSON, JUnit and Markdown reports. Only verified PASS results return exit code
zero. See the [lab guide](doc/soak-testing.md) for YAML scenarios, optional
Grafana and Prometheus, chaos, status, cancellation and artifact export.
`npm start` builds and deploys PostgreSQL and the adapter to local k3d. For an existing database use `--runtime local`; for a self-contained setup without Kubernetes use `--runtime compose`. See the [environment quickstart](deploy/README.md#environment-quickstart) for setup, JSON output, monitoring and recovery.

## Running The Adapter In Development

Use Node.js `>=26.15.1 <27`. The development command starts PostgreSQL, MongoDB and KurrentDB with [Helm](deploy/README.md) in Kubernetes and runs the adapter locally with hot reload; it requires the cluster and tools described in that guide.

```bash
npm ci
npm run dev
```

To run the compiled adapter:

```bash
npx --no-install nest build
node dist/main.js
```

See the [daily development commands](CONTRIBUTING.md#daily-commands) for tests,
benchmarks and audits.

## Client Compatibility

The adapter is designed to be used through the official KurrentDB client:

**MongoDB metastream behavior change:** Direct reads and catch-up subscriptions of a `$$` metastream expose only its latest metadata revision, rather than the earlier metadata history. This aligns with the tested KurrentDB behavior; ordinary streams are not subject to this rule. Earlier metadata events remain stored and may still appear in `$all` until scavenged.

```ts
import { KurrentDBClient } from '@kurrent/kurrentdb-client';

const client =
  KurrentDBClient.connectionString`kurrentdb://127.0.0.1:2113?tls=false`;
```

## Service Surface

The adapter exposes the `Streams` service with support for:

- `Read(ReadReq) returns (stream ReadResp)`
- `Append(stream AppendReq) returns (AppendResp)`
- `Delete(DeleteReq) returns (DeleteResp)`
- `Tombstone(TombstoneReq) returns (TombstoneResp)`
- `BatchAppend(stream BatchAppendReq) returns (stream BatchAppendResp)`

Use `ServerFeatures.GetSupportedMethods` to discover available RPCs. The `Operations` service supports scavenging on PostgreSQL and only with explicit opt-in on MongoDB. Persistent subscription groups and cluster administration are not supported. Direct calls to unimplemented RPCs return `UNIMPLEMENTED`.
