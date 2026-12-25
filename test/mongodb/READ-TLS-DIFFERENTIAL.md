# Experimental Mongo read TLS differential

Run from the repository root with Docker, OpenSSL, Python 3, installed dependencies and Node 26.15.1:

```sh
mise exec node@26.15.1 -- python3 test/mongodb/run-read-tls-differential.py
```

The runner creates uniquely named disposable loopback MongoDB and KurrentDB containers, a test-only loopback adapter process, random credentials and a one-day local CA. It uses pinned image digests in the runner, `@kurrent/kurrentdb-client` 1.1.1, and actual generated grpc-js clients with verified TLS; it removes its own containers and certificate directory on normal exit or handled setup failure. Port reservation races and fixed reference/Mongo startup wait may cause setup failure; crashes, termination signals or Docker errors can leave resources. Inspect `mongo-read-diff-` containers before manual cleanup. Run on a trusted isolated host: Docker administrators can inspect environment variables. Never direct the client script at existing services: it creates fixed users and stream names. The Mongo fixture is inserted directly in a randomly named database because secured Mongo writes are not established by this test; the reference is seeded through official APIs. The adapter is the separate experimental test process, not the public entry point.

Each JSON line records expected and observed result on both systems, event count, known-fixture count and pass. Exit 0 means every expectation held, 1 means an authorization/readback mismatch, and 2 means setup, unexpected transport or timeout failure. An allowed read must contain the specific fixture stream and payload, or metadata ACL for a metastream read; a denied read must return zero events. `$all` scans at most the first 1,000 events.

## Observed matrix

Node 26.15.1, pinned secured KurrentDB 26.1.1, pinned MongoDB image, real TLS adapter and clients: the 30 authorization rows passed. The table applies to both systems and to both SDK and raw gRPC reads. Codes are raw gRPC; SDK returned `ok` or `access-denied`.

| Target | Admin | readers group | nonmember | anonymous | bad password |
|---|---|---|---|---|---|
| `secured-read` | allow / 0 / fixture | allow / 0 / fixture | deny / 7 / no events | deny / 7 / no events | deny / 16 / no events |
| `$$secured-read` | allow / 0 / ACL fixture | allow / 0 / ACL fixture | deny / 7 / no events | deny / 7 / no events | deny / 16 / no events |
| `$all` | allow / 0 / fixture | deny / 7 / no events | deny / 7 / no events | deny / 7 / no events | deny / 16 / no events |

The `$all` assertion checks fixture presence, not equality of system-event populations. The visibility regression writes metadata revisions 0 and 1 and compares complete stream revision lists for SDK and raw gRPC reads in both directions, including boundaries. It checks a two-event ordinary stream separately. Mongo keeps both metadata events physically; its reader uses the snapshot stream revision to expose only the latest in individual-stream reads. A borrowed-session regression checks that an old snapshot continues to see revision 0 after revision 1 commits, while a fresh read sees revision 1.

Raw gRPC forward reads from explicit `end` returned status 2 and no event on both systems for the tested ordinary stream and metastream. The SDK's forward `END` follows different client behavior and returns metadata revision 1 on both. The expanded differential includes both raw cases (53 total). This does not establish behavior for missing streams or subscriptions.

This is a narrow read-only experiment: it does not establish parity for writes, subscriptions, user management, revocation races, other RPCs, HTTP paths, deployment safety, or production readiness. Experimental public startup remains blocked. Tests use an intentionally seeded adapter database and do not prove secured write authorization.
