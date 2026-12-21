# Contributing

This document is for contributors working on `kurrentdb-adapter`.

User-facing adapter information lives in [README.md](README.md).

## Development Setup

### Prerequisites

- Node.js 26 (latest LTS)
- npm
- Helm and kubectl with a [test cluster](deploy/README.md)
- Docker for image builds and Testcontainers-based system tests

### Install

```bash
npm ci
npm ci --prefix cli
```

## Daily Commands

| Command | What it runs |
| --- | --- |
| `npm run dev` | Starts PostgreSQL, MongoDB and KurrentDB with Helm, then runs the adapter in watch mode. |
| `npm run start` | Starts the PostgreSQL adapter on Kubernetes and forwards port 2113. |
| `npm run lab -- run smoke --cleanup` | Runs the [Kubernetes smoke scenario](doc/soak-testing.md) and removes the test namespace. |
| `npm test` | Builds the adapter image and runs the Docker-backed system tests, including the shared Streams contract against the adapter and reference KurrentDB. |
| `npm run unittest` | Runs the adapter and CLI unit tests. |
| `npm run test:mutation` | Runs StrykerJS with the BatchAppend, group commit, and scavenge safety unit suites. |
| `npm run test:mutation:targeted` | Runs the curated contract and safety mutations using Jest and Docker. |
| `npm run bench` | Runs the kcli benchmark scenarios against the local adapter and KurrentDB and writes JSON and HTML reports to `benchmark/local/`. |
| `npm run lint:file-size` | Checks the 5,500-token limit per code file using `o200k_base`. |
| `npm run format` | Formats the adapter TypeScript sources and tests with Oxfmt. Add `-- --check` to check formatting. |
| `npm run lint` | Checks adapter formatting with Oxfmt and lints the adapter and CLI with Oxlint. |
| `npm run lint:security` | Runs the open-source `eslint-plugin-security` checks in Oxlint over adapter, CLI, test, and script sources. |
| `npm run audit` | Runs the file-size check, lint, source security lint, and both npm dependency audits in parallel. The dependency audits query the npm registry. |

CI checks the full text of TypeScript, JavaScript, and Protobuf files and Dockerfiles. The token count includes comments, and the check covers tracked files and unignored new files.

Oxfmt formats adapter source and tests with LF line endings. Oxlint runs the
standard and type-aware rules and loads the repository's whitespace rules and
Stylistic through its JavaScript plugin interface. npm records ESLint as a
Stylistic peer in the lockfile. The project omits peer-only packages at install
time so the ESLint engine is absent from the lint environment.

Security lint errors fail CI. Dynamic file paths and regular expressions are
reported as review warnings because the rules cannot determine whether those
values come from trusted sources.

The mutation workflow runs on pull requests and pushes to `master` when
critical adapter code, its tests, or the mutation setup changes. StrykerJS
reports a score for selected BatchAppend, group commit, and scavenge safety
guards. Review the ranges in `stryker.config.json` when editing the target
files.

The targeted runner checks MongoDB and PostgreSQL contract behavior and the
scavenge opt-in with a truthy value. It applies one mutation at a time in a
temporary copy of the working tree. Each baseline must pass, and the runner
fails if a curated mutation survives or yields an inconclusive result.

Use Ctrl+C to stop the adapter. Run `npm run stop -- dev` to scale the development services to zero and keep their volumes.

Run benchmarks in a second terminal while `npm run dev` is running. Use
`npm run bench -- --fast` for a shorter run. Set `BENCH_TARGET_CONNECTION_STRING`
and `BENCH_COMPARE_CONNECTION_STRING` to benchmark other endpoints.

Pass a Jest file or name filter after `npm test --`. For example,
`npm test -- proxy-subscription.e2e-spec.ts` runs the proxy suite.
The Streams and Scavenge contracts also run against a disposable KurrentDB
container pinned by image digest. Set `KURRENTDB_TEST_CONNECTION_STRING` to run
the Streams contract against an existing KurrentDB instance. The runner skips
reference scavenging on an external instance because it affects the entire
database.
Use `E2E_BACKEND=dev npm test` to run the adapter contract in-process against
PostgreSQL without building the adapter image.

## Build and Developer Tools

Build and run the compiled adapter with `npx --no-install nest build`
and `node dist/main.js`.

Run the repo-local [kcli](cli) with `npm --prefix cli run dev -- ping`.

Regenerate the Nest/ts-proto interfaces and typed gRPC helpers from the
protobuf sources in `proto/Grpc`.

```bash
npx --no-install protoc --proto_path=./proto/Grpc --ts_proto_out=./src/interfaces \
  ./proto/Grpc/*.proto --ts_proto_opt=nestJs=true
npx --no-install proto-loader-gen-types -I proto/Grpc -O generated/grpc \
  --grpcLib=@grpc/grpc-js --keepCase --longs=Number --defaults --oneofs operations.proto
```

## Current Contract Coverage

The shared contract tests currently cover:

- single-event append/read
- stale expected revision rejection on append
- `NO_STREAM` append behavior
- `STREAM_EXISTS` append behavior
- `BatchAppend`
- empty append behavior on missing and existing streams
- missing stream reads
- multi-event append ordering
- backward reads
- reads from a specific revision
- explicit revision `0` handling
- `maxCount` slicing
- `$all` reads in both directions
- `$all` filtering by stream name prefix
- `$all` filtering by event type
- stream metadata retention behavior
- stream and `$all` subscriptions
- persistence across app restart on both the adapter and the KurrentDB targets
- `Delete`
- `Tombstone`
- scavenging behavior against both the adapter and real KurrentDB
