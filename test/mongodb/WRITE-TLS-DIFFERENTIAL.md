# Experimental Mongo authenticated append: TLS differential

Run from the repository root with Docker, OpenSSL, Python 3, installed dependencies and Node 26.15.1:

```sh
mise exec node@26.15.1 -- python3 test/mongodb/run-write-tls-differential.py
```

This creates disposable, uniquely named loopback containers using pinned KurrentDB and Mongo image digests, and a loopback-only **test** adapter with `NODE_ENV=test`, `MONGODB_TEST_WRITE_AUTH=true`, and `MONGODB_TEST_WRITE_FENCE=true`. It uses a temporary CA, verified TLS, random credentials, the pinned official SDK and raw grpc-js clients. It removes its own containers and credentials on normal completion and handled failures; abrupt termination or Docker failure may leave resources. Inspect `mongo-write-diff-` containers before manual cleanup. Docker administrators can inspect credentials. Never run the client fixture against an existing server; it creates users and streams. Reference users are created through gRPC; Mongo principals are directly inserted into a random disposable database, but both stream and metadata seed events are written using the SDK through each real server.

The 20 rows cover stream and metadata writes via SDK and raw gRPC for admin, writers group, nonmember, anonymous, and bad password. SDK requests with per-call credentials use Append; anonymous SDK requests use BatchAppend. An additional mandatory BatchAppend fixture negotiates the official SDK method using default credentials, tests allowed and denied nonempty writes, sends three correlated mixed-ACL groups on one raw stream, checks bad-password transport status, and verifies markers by privileged readback. Before and after each of the 20 operations, privileged SDK reads capture IDs, event types and JSON bodies of the target stream and its counterpart; a denied write requires both visible snapshots unchanged. Rows compare raw gRPC status, SDK error type and exposed cause code where available, and visible event counts; they do not prove absence of internal database writes or changes outside the tested streams. Reads are bounded to 100 events.

Exit 0 requires all rows to match; 1 means a contract mismatch; 2 means setup, unexpected transport or timeout failure. The runner's socket allocation has a race and it uses a fixed Mongo startup wait. An adapter, container, TLS, or fixture startup failure is inconclusive, never a pass. No startup blocker occurred in the run below.

## Observed result

Node 26.15.1, the pinned secured KurrentDB reference and pinned MongoDB: **PASS, 20/20 rows**, exit 0. The additional SDK and mixed-group BatchAppend fixture also passed on both systems. Bad passwords produced stream-level `UNAUTHENTICATED`; ACL denials produced correlated access-denied responses. A separate disposable Mongo gRPC test checks denied groups leave tested Mongo collections unchanged and that revocation during a BatchAppend transaction causes reauthentication on retry and denial.

This is a narrow experimental contract, not production-security or complete side-effect evidence. Public secure startup remains disabled.
