# kurrentdb-adapter

`kurrentdb-adapter` is a gRPC adapter backed by PostgreSQL by default, with an experimental MongoDB backend, for the KurrentDB/EventStore `Streams` API.

It is intended for users who want to point the official KurrentDB client at this service and work with a compatible subset of stream operations without running a full KurrentDB node.

Read the [arc42 architecture overview](doc/architecture.md) for the request flow, MongoDB global ordering, and design trade-offs.

Development and contributor information lives in [CONTRIBUTING.md](CONTRIBUTING.md).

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

More scavenging detail is documented in [retention and scavenging](doc/architecture.md#retention-and-scavenging).

## Limitations

- This is a partial adapter, not a full KurrentDB replacement.
- PostgreSQL stream positions use a simple global sequence, not full KurrentDB position semantics; MongoDB uses a transactional global counter.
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

The Compose setup persists data in the `mongodb-data` volume. `docker compose
down` stops it without deleting data; add `--volumes` only when intentionally
discarding the local databases.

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

The adapter also starts an internal Nest gRPC server, which defaults to:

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

TLS encrypts traffic and lets clients verify the server. Client authentication and authorization require external controls. The adapter's user-management endpoints are stubs. Anyone who can reach either listener can use the adapter's operations, including destructive operations. Bind the public listener to loopback or a private interface, restrict access to trusted workloads, and protect the internal listener from untrusted local processes. Use an authenticated gateway where access control is required. Restrict database connectivity, use database authentication and TLS appropriate to the backend, and manage credentials outside the repository. See the [MongoDB backend limitations](doc/architecture.md#11-risks-and-technical-debt).

Logs may contain sensitive data. Trace logging can include request fields and event metadata. The proxy logs protocol and request metadata, not raw first-chunk previews, and omits unhandled HTTP request targets; other logs can include client-supplied identifiers. Credential-name redaction and metadata allowlisting do not guarantee that secrets are absent. Avoid trace logging with sensitive data, restrict and retain logs appropriately, and do not put secrets in URLs or client-controlled identifiers.

## Running The Test Laboratory

Development and test tooling target Node.js 24. Start the isolated MongoDB test
laboratory, six identical idle REST clients, explicit network-chaos controller,
and the orchestrator containing the control UI and Grafana:

```bash
npm run start
```

Open `http://localhost:3000`. Startup does **not** start load or chaos. Select
profiles independently per client, then explicitly start a coordinated test.
Prometheus and test artifacts use named volumes; missing or incomplete results
are not successful tests. See [the soak laboratory](doc/soak-testing.md) and
[orchestrator and monitoring](doc/orchestrator-monitoring.md) for REST controls,
trusted-network access, retention, fault coverage, and limitations.

Stop this laboratory without deleting its volumes:

```bash
docker compose -p kurrentdb-soak -f docker-compose.soak.yml -f docker-compose.monitoring.yml down
```

The laboratory uses a single-node MongoDB replica set; this does not change the
adapter's PostgreSQL default or establish production readiness. To use the
previous PostgreSQL adapter-only Compose workflow instead:

```bash
npm run start:legacy
```

This builds the adapter and waits for `127.0.0.1:2113` to become healthy. Stop that
separate development stack with `docker compose --profile container down`.

## Running The Adapter In Development

Start PostgreSQL, MongoDB and KurrentDB in Docker and run the adapter with hot reload.

```bash
npm ci
npm run dev
```

To run the compiled adapter:

```bash
npx --no-install nest build
node dist/src/main.js
```

See the [daily development commands](CONTRIBUTING.md#daily-commands) for tests,
benchmarks and audits.

## Client Compatibility

The adapter is designed to be used through the official KurrentDB client:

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

It also exposes a partial `Operations` service for scavenging endpoints.
