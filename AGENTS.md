# Agent Notes

## Commit messages

- Follow [Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/) and use exactly one line. When asked for a commit message, return only that line.

## Current shape of the project

- Use repo-local paths and relative references in docs, comments, and skills.
- Do not use global filesystem paths such as `C:\Users\...` in repo content unless the user explicitly asks for them.
- This repo is a NestJS gRPC adapter that exposes the KurrentDB/EventStore `Streams` service.
- The repo-local CLI `kcli` should be the default tool for agent-led testing, tracing, and debugging when it covers the workflow.
- If testing, tracing, or debugging a behavior feels awkward through the current CLI, prefer proposing or implementing CLI improvements instead of reaching immediately for one-off scripts or lower-level tooling.
- Persistence is backed by PostgreSQL in [src/postgres-event-store.service.ts](c:/Users/User/source/repos/kurrentdb-adapter/src/postgres-event-store.service.ts).
- E2E coverage is in [test/streams.e2e-spec.ts](c:/Users/User/source/repos/kurrentdb-adapter/test/streams.e2e-spec.ts) and uses Testcontainers with Docker.

## Readable conditions

- Extract compound business conditions into named helpers, especially when a guard negates several alternatives. Name the helper for the decision it makes, such as `matchesExpectedStreamState`.
- Use early returns or simple checks inside the helper. Reuse it wherever the same decision applies.

## Important implementation lessons

- Do not assume numeric protobuf fields arrive as plain numbers.
- The Kurrent client sends some 64-bit values as protobuf `Long` objects.
- This already mattered for:
  expected stream revision in append
  read count / read revision values
- Normalize those values before comparing them or passing them into SQL.

- `Append` should be handled via `@GrpcStreamCall`, not the earlier buffered observable approach.
- Using Nest's `@GrpcStreamMethod` path caused a deadlock with client-stream append handling.
- The current direct stream/callback implementation in [src/streams.controller.ts](c:/Users/User/source/repos/kurrentdb-adapter/src/streams.controller.ts) is the stable version that passed e2e tests.

- Wrong expected version currently works by returning an `AppendResp.wrongExpectedVersion` payload, not by throwing a gRPC error.
- The Kurrent client expects that response shape for append failures.
- Be careful with revision `0`; presence/encoding mistakes around zero broke the client path earlier.

- Read-missing-stream behavior is implemented by returning `streamNotFound` in the read response stream.
- The Kurrent client converts that into `StreamNotFoundError`.

- Scavenging behavior is subtle and should follow the verified KurrentDB notes in
  [the architecture guide](doc/architecture.md#retention-and-scavenging).
- In particular, `$tb`, `$maxCount`, and `$maxAge` hide events from stream reads
  before scavenging, but KurrentDB keeps those records in storage and in `$all`
  until a scavenge runs.
- KurrentDB also keeps the last event in a stream rather than scavenging a
  stream to emptiness purely because of truncation metadata.

## Testing lessons

- Run e2e tests with Docker/Testcontainers available.
- Inside this environment, `npm test` needs access to Docker outside the sandbox.
- Any code change should leave the repo lint-clean. Before finishing, run `npm run lint` and `npm run lint:security` and fix violations in touched code.
- Use only the official `@kurrent/kurrentdb-client` in tests and support code by default.
- Do not add raw gRPC/protobuf client calls, hand-built protocol requests, or direct low-level `Streams` RPC usage unless the user explicitly approves that exception first.

- Prefer asserting behavior only through the Kurrent client interface in e2e tests.
- Direct database assertions were removed on purpose.

- The current e2e suite covers:
  single-event append/read
  stale expected revision rejection
  missing stream read
  multi-event append ordering

## High-risk areas

- Any change to append error mapping can silently break the Kurrent client.
- Any change to revision/count typing can reintroduce `Long` comparison bugs.
- Any attempt to "simplify" the append controller back to pure observable buffering should be treated skeptically unless reverified with the e2e suite.
