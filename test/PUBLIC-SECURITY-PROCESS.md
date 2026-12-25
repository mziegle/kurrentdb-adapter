# Public bootstrap security inventory and process regression

Run `node -r ts-node/register --test test/public-security-process.test.ts test/guarded-surface.test.ts` from the repository root with Node 26.15.1. Both require Docker, the local `postgres:16-alpine` image and installed Node dependencies. The first starts the real `src/main.ts` and AppModule with disposable loopback PostgreSQL; the second starts a separate disposable loopback AppModule listener in the test process with the three experimental auth flags and explicitly attaches the experimental interceptor. Neither mocks clients or enables public incomplete security mode. Port reservations are released before binding, so concurrent processes can race them. The process test removes its own container on normal completion and handled failures; abrupt termination can leave `public-security-test-*` containers.

## Exposed surfaces

The public proxy forwards gRPC to a separately reachable plaintext internal listener. With experimental flags unset or `false`, neither listener enforces the experimental gateway. The registered service contracts are:

| Service | RPCs |
| --- | --- |
| Streams | Read, Append, Delete, Tombstone, BatchAppend |
| Users | Create, Update, Delete, Disable, Enable, Details, ChangePassword, ResetPassword |
| Operations | StartScavenge, StopScavenge, Shutdown, MergeIndexes, ResignNode, SetNodePriority, RestartPersistentSubscriptions |
| PersistentSubscriptions | Create, Update, Delete, Read, GetInfo, ReplayParked, List, RestartSubsystem |
| Monitoring | Stats |
| Gossip | Read |
| ServerFeatures | GetSupportedMethods |

Registration does not mean every handler implements a successful operation; backend-dependent and unsupported methods may return errors. The proxy also handles unauthenticated HTTP/1.1 GET `/health/live`, `/info`, `/info/options`, `/gossip`, `/stats`, `/metrics`, `/ping`, and HEAD `/health/live`. Other traffic is forwarded to the internal listener. The experimental gateway's narrower delegation/denial policy is documented in `doc/experimental-rpc-gateway.md` and is unreachable via public bootstrap.

## What the regression proves—and does not

For each of the three experimental flags and `MONGODB_TEST_WRITE_AUTH`, both `true` and malformed `TRUE`, plus all four flags `true`, the real public process exits 1 with the expected rejection and both configured ports are closed after exit. The test does not observe every instant before exit, or exhaust every malformed flag value or flag combination.

In legacy mode it confirms all seven HTTP GET routes and the HEAD probe return successful responses without credentials, and a real unauthenticated grpc-js `ServerFeatures.GetSupportedMethods` call directly to the internal listener returns discovery data. An official SDK client writes a unique event without credentials through the public listener, and another reads its exact type and data through the internal listener against the disposable PostgreSQL database. Unknown GET paths and POST to each listed route produce an HTTP/2 protocol error or reset rather than an HTTP success. These are exposure and representative negative checks, **not secure-mode denial tests**; unknown HTTP traffic is forwarded, not explicitly rejected by the proxy.

The separate guarded fixture checks its loaded proto inventory against an explicit contract and calls every listed method over a real grpc-js channel. Gossip, Monitoring, Operations, and PersistentSubscriptions return PERMISSION_DENIED (17 RPCs); Users Details returns PERMISSION_DENIED and the other seven Users calls return UNAUTHENTICATED for empty requests; ServerFeatures.GetSupportedMethods deliberately succeeds. Empty Streams requests return PERMISSION_DENIED for Read, UNKNOWN for Append, Delete and Tombstone, and DEADLINE_EXCEEDED for BatchAppend; these dispatch probes do not establish ACL semantics. An unknown method on a known service and a method on an unknown service return UNIMPLEMENTED. grpc-js may reject them before the interceptor, so it does not prove the interceptor itself handled them. Inventory is based on the test's explicit proto/package list, not automatic extraction of the public bootstrap configuration; changes to the latter need review.

The intentionally blocked public secure configuration cannot be booted to test direct-listener interception, malformed/fragmented HTTP bypasses, denied privileged RPCs, TLS, or database authorization through the real public process. The guarded fixture does not test the public proxy, usable Streams ACL requests, authenticated user management, multiple payloads/credentials, or HTTP variants beyond those stated. It does not establish a production security boundary. Do not remove the startup block or treat these results as authorization evidence for public startup.
