# Experimental PostgreSQL write authorization: concurrency evidence

This is not a production security boundary. Public security remains disabled.
The experimental write path starts a PostgreSQL transaction, takes the global
settings advisory lock (exclusive for `$settings`, shared for other streams),
then an exclusive advisory lock for the canonical parent stream (shared by a
stream and its `$$` metadata). It authenticates, takes a row-level `FOR SHARE`
lock on the principal, authenticates again, and evaluates the ACL while holding
those locks through commit or rollback. The intended isolation is PostgreSQL's
READ COMMITTED: the second authentication and subsequent ACL query must see
changes committed while lock acquisition waited.

`src/security/read-auth.grpc.spec.ts` uses real gRPC and a disposable PostgreSQL
16 container. The following controlled schedules were observed on Node 26.15.1:

* A `$settings` append held its exclusive advisory lock while an ordinary append
  waited on an advisory lock. After the settings append committed a default
  write ACL excluding the caller, the waiting append returned PERMISSION_DENIED
  and SQL readback found zero events in its target stream.
* A direct SQL group revocation or disable held the user row uncommitted while
  the gRPC append waited in `FOR SHARE`. After commit, group revocation returned
  PERMISSION_DENIED; disable returned UNAUTHENTICATED. Both target streams had
  zero events on SQL readback.
* A real `$$stream` metadata append held the canonical parent advisory lock
  while a target-stream append waited. After the metadata ACL revocation
  committed, the waiting append returned PERMISSION_DENIED and its target had
  zero events. Existing tests also gate metadata writes against delete and
  tombstone, each returning PERMISSION_DENIED after the ACL change commits.

This evidence covers the indicated orderings only. It does not show that an
already-authorized write is aborted by a later revocation; the row/advisory locks
instead allow the write that acquired them first to finish before conflicting
updates proceed. Direct SQL event mutations, administrative bypasses, other
implementations that do not honor the advisory locks, changes to transaction
isolation, crashes, multi-node failover, cancellation during commit, timeouts,
starvation, and all RPCs are not covered. Direct SQL user updates participate
in PostgreSQL row locking, but the tested user mutations were not Users gRPC
calls. A gRPC error due to a transport failure or deadline is not proof of
rollback. Hash collisions may serialize unrelated streams. These tests are not
proof of production readiness or of equivalence to a reference server.
