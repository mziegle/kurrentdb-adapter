# Public PostgreSQL security preflight (not available)

The legacy default is unchanged and **is not an authentication boundary**.
`SECURITY_MODE=postgres-secure` is reserved for future integration; it always
fails before Nest or either public/internal listener starts. No setting or
flag can assert that the gateway or guards are installed. Experimental flags
remain forbidden on the public server.

Preflight requires both `GRPC_TLS_CERT_FILE` and `GRPC_TLS_KEY_FILE`, readable
and accepted by the existing TLS loader, `EVENT_STORE_BACKEND=postgres`, and an
explicit PostgreSQL `POSTGRES_URL` with host and database. These checks are
necessary, not evidence that the database, schema, identities, external entry
points, transport isolation, or security resources are safe or operational.
Unknown `SECURITY_MODE` values fail closed. Omission retains legacy behavior.

Enabling the future mode requires code that actually installs and verifies the
complete gateway/guard bundle and covers every exposed entry point and
resource. Configuration alone must never bypass the unconditional refusal.

Run the process preflight regression with Node 26.15.1 and OpenSSL:
`node --test test/secure-mode-startup.test.cjs`. It samples both loopback
listener ports while each child starts and checks them again after exit; this
is not continuous proof that no transient bind was possible. The preflight is
called before Nest initialization in the public bootstrap.
