# Initial differential security baseline

This opt-in experiment runs reference user, group and stream ACL contracts, then compares an authenticated `ReadAll` call and two negative credential cases against **secured** KurrentDB and the adapter's TLS public listener. It creates users only on the disposable reference. It does not configure or claim to implement adapter authentication, modify production code, or touch existing clusters.

## Run

Prerequisites: Docker daemon, Python 3, OpenSSL, installed repo dependencies (`npm ci`), and a Node version supported by `package.json`. Run from the repository root:

```sh
node --test test/security-differential.test.cjs
python3 test/run-security-differential.py
```

The second command creates uniquely named disposable KurrentDB and PostgreSQL containers, generates a one-day local CA and certificate, and launches this checkout's adapter as a separate process. It binds ports to loopback, uses fresh random test passwords, and removes only containers it created, the process, and temporary certificate directory on normal exit or handled setup failure. Docker, Python, OpenSSL and an accessible copy of the pinned images are required. The runner uses fixed startup waits; slow systems can produce a setup/transport error, which is **not** counted as denial. Reserved ports are subject to a bind race. SIGINT, SIGTERM, SIGKILL, host failure or Docker failure can leave disposable resources behind; identify them by the `security-diff-` prefix before manually inspecting/removing them. Docker administrators can inspect container environment variables, and local processes may observe the short-lived test certificate private key. Use a trusted isolated host; never reuse these credentials or certificates. No passwords are printed by this harness, and child logs are suppressed because they may contain sensitive fields.

The client-only test can be run separately against **disposable** already-running TLS endpoints by setting `SECURITY_DISPOSABLE=yes`, `SECURITY_REFERENCE_URL`, `SECURITY_ADAPTER_URL`, `SECURITY_USER`, `SECURITY_PASSWORD`, and a distinct `SECURITY_INVALID_PASSWORD`, then running `node test/security-differential.cjs`. Each URL must be a `kurrentdb://` URL without embedded credentials, explicitly include `tls=true` and `tlsCaFile`, and must not disable verification. Only `tls`, `tlsCaFile`, and optional `tlsVerifyCert=true` are accepted; duplicates are rejected after case, hyphen, and underscore normalization, matching SDK option-name normalization. Protect environment variables from untrusted users. This mode does not start, verify the identity/version of, or clean up the endpoints; the caller must ensure the reference is secured and both endpoints are isolated and disposable.

Results are `ok`, `denied` (gRPC UNAUTHENTICATED/PERMISSION_DENIED or the official client's access-denied type), or `error` (including transport and unrelated failures). Exit 0 requires the reference to match the expected valid/invalid/anonymous results and the adapter to match the reference; 1 means mismatch or inconclusive probe; 2 means setup failure. An empty successful `ReadAll` still establishes an accepted RPC, not exposure of a specific event. This narrow test does not establish other RPC permissions, user lifecycle, ACLs, wrong username, TLS attack resistance, or secure deployment.

## Executable reference contracts — 2026-12-23

`python3 test/run-security-differential.py` now runs `test/security-reference.cjs` first and prints each reference assertion and `REFERENCE PASS` or `REFERENCE FAIL` independently of the subsequent adapter comparison. Run with `mise exec node@26.15.1 -- python3 test/run-security-differential.py`. The combined exit is 0 only if both pass, 1 for an assertion or adapter mismatch, and 2 for setup, transport, or other unexpected reference errors. The current adapter mismatch therefore still makes the command exit 1. The reference contract may also run on an explicitly disposable fresh localhost TLS reference using `SECURITY_DISPOSABLE=yes`, `SECURITY_REFERENCE_URL` and `SECURITY_PASSWORD`; it writes fixed fixture names, so never target a shared or existing database. The reference address must be `localhost` and its certificate must validate for localhost.

Fixture: admin creates `contract-alice` in group `contract-readers` and `contract-bob` without groups, using the generated password. Admin appends a fixture event to `contract-secured` and sets its ACL: read and metadata read `contract-readers`; write and metadata write `contract-alice`. The official Node client 1.1.1 exercises streams and metadata; the real grpc-js client and checked-in protobuf exercise user creation because this SDK exposes no user management API, and raw reads because the SDK discards status codes for read authorization failures. TLS is verified; grpc-js uses localhost as the TLS name. No mock clients or servers are used.

Assertions against the pinned secured 26.1.1: Alice's group stream/metadata reads, direct-user write/metadata write and admin `$all` succeed; Bob's stream/metadata reads, writes and metadata writes are denied. Raw gRPC confirms status **7 PERMISSION_DENIED** for Bob's stream and metadata reads, an ordinary user's and anonymous `$all` reads, and Bob's attempt to create a user. SDK denied writes expose code 7 and `access-denied`; SDK denied reads expose `access-denied` but no code. A wrong admin password on raw `$all` returns **16 UNAUTHENTICATED**. Raw successful stream read requires a returned event, admin `$all` must return the seeded event (within the first 1,000 records), and SDK metadata read checks the ACL content. The actual contract is limited to these calls; it does not yet test group changes, user disable/delete, ACL inheritance, delete rights, subscriptions, or administrative RPCs beyond user creation. The adapter differential still covers only `$all` valid/invalid/anonymous, not the new ACL matrix. No production authorization is implemented.

On the recorded run all 19 reference cases passed; the adapter accepted both invalid and absent credentials on `$all` and the overall runner exited 1. Focused existing harness unit tests passed (4/4). Existing containers were left untouched.

## Recorded execution — 2026-12-22

- KurrentDB 26.1.1 image `docker.kurrent.io/kurrent-latest/kurrentdb@sha256:e5c9d59716174a4a47f9d54d6ce45aaaca48114b7ee668135aeb9f16934d74c8`, `KURRENTDB_INSECURE=false`, locally generated verified TLS certificate and configured fresh admin password.
- Adapter checkout `cb92c47` plus existing unrelated working-tree changes; adapter public TLS enabled; PostgreSQL `postgres@sha256:aa6cb33cf4c19c765cefcf48d96176258800870a9a1e930ad126200f9d825139`; official Node client `@kurrent/kurrentdb-client` 1.1.1; repeated on supported Node v26.15.1.
- `ReadAll` results:

| credentials | secured KurrentDB | adapter with TLS |
|---|---|---|
| valid admin | ok | ok |
| wrong password | denied | ok |
| absent | denied | ok |

The runner returned **1**, as intended for a discrepancy. This matches the documented adapter limitation: TLS provides transport encryption, not client authentication or authorization. The pre-existing Docker containers were not removed. The focused harness logic tests passed. No claim is made that the overall repository suite was run.
