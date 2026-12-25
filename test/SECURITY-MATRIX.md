# Experimental security contract matrix

Run from the repository root with Docker, OpenSSL, installed dependencies and the supported Node version:

```sh
mise exec node@26.15.1 -- node --test test/security-matrix.test.cjs test/security-matrix-fixtures.test.cjs
mise exec node@26.15.1 -- python3 test/run-security-matrix.py
```

The runner creates uniquely named disposable pinned KurrentDB and PostgreSQL containers, generates short-lived TLS credentials, and starts a **test-only loopback** Nest gRPC server using the real AppModule, experimental flags, PostgreSQL and verified TLS. It initializes PostgreSQL and provisions a disposable administrator with the experimental offline bootstrap tool. It runs `security-matrix-contract.cjs`, a 25-case contract, separately against each backend using the real official SDK and grpc-js clients. It prints one JSON matrix row per case; `blocked` is not a pass. Each direct contract invocation generates its own 128-bit random prefix for streams, metadata, users and roles; caller-supplied prefixes are not accepted. The network check creates independent random fixtures. Random names make collisions extremely unlikely, not impossible: run only against fresh disposable databases, since fixtures create users, write and tombstone streams, and read `$all`. `SECURITY_DISPOSABLE=yes` is an operator assertion, not proof of isolation. Never expose the test-only server or use it as the public adapter: the public startup deliberately refuses experimental read authentication. Local users and Docker administrators may inspect process environments. Container/image cleanup and interruption caveats in `doc/security-differential.md` also apply.

Exit 0 requires all 25 reference expectations and exact adapter results to match; 1 means an observed behavioral mismatch; 2 means missing/duplicate cases, setup failure, unsupported calls, transport or other unexpected errors. A code other than 7 or 16 is never accepted as authorization denial, even if an SDK error also has an access-denied label. An incomplete fixture prevents dependent cases from running and is reported as blocked, not as successful tests. The matrix checks the specified contract, not all security features.

## Observed isolated run, 2026-12-25

The pinned KurrentDB/PostgreSQL TLS matrix completed all 25 cases with exact matches (exit 0); the independent secure proxy network check also passed. This does not establish production security or remove the requirement for disposable resources.

## Observed isolated run, 2026-12-23

The isolated run completed all 19 cases using the official SDK and raw grpc-js over TLS; the matrix exited 1 (mismatch), not 0. In the raw `$all` read, the reference returned **7 PERMISSION_DENIED** for no credentials and **16 UNAUTHENTICATED** for a wrong password. The adapter returned 16 in both cases. Both 7 and 16 classify as denial, but exact codes are compared, so the anonymous row fails. The SDK maps both anonymous results to `access-denied`, masking that wire-level distinction.

Two additional cases mismatched in this run: the reference denied nonmember event and metadata writes with code 7, while the adapter allowed them. These are observations of the experimental fixture at the time of the run, not assertions about later changes. Public startup still refuses experimental read authentication. No production authorization code was modified for this investigation.
