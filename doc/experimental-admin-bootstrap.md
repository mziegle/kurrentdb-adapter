# Experimental PostgreSQL administrator bootstrap

**Not a production security boundary.** The public adapter still refuses the experimental security flags. This tool is for an isolated, trusted PostgreSQL fixture only; it does not make the server safe for deployment. User-management authorization, authentication abuse resistance, audit coverage, and other RPCs remain incomplete. The test-only loopback gateway is not a public server.

First create the experimental user-store schema using `UserStoreSchema` with both experimental user-management and read-auth flags enabled and a PostgreSQL connection. Use a fresh, isolated database and stop all adapter instances before provisioning. Set `POSTGRES_URL` securely for the process; its contents may be visible to local processes or database administrators. Protect the database connection, enforce verified TLS when remote, and trust the database/schema owner: a database administrator can modify both users and the audit table. Do not use a production database.

Then, with a pre-existing, owner-only secret file containing **only the UTF-8 password bytes** (no trailing newline unless it is intended to be part of the password), run:

```sh
node scripts/bootstrap-admin.cjs 'chosen-login' 'Administrator name' < /path/to/private-password-file
```

Standard input may instead be a protected pipe. An interactive terminal is rejected to avoid terminal echo. Never put the password in arguments, shell history, or a process environment. Choose a long random secret; the tool imposes no strength policy. Protect and dispose of the input file or pipe according to your environment. The login and display name are not secret and appear in command arguments. No default administrator or credential is supplied.

The command requires the user table to exist and be empty. It takes an exclusive table lock, creates a durable `adapter_auth_bootstrap_audit` marker recording only login and time, and inserts one enabled member of `$admins` with a random salt and scrypt hash in a single transaction. Subsequent invocations fail without modifying users, even after the initial user is deleted; concurrent bootstrap attempts serialize. Existing users cause failure and roll back the marker. It is not a general user-management or account-recovery tool. The marker is minimal mutable database evidence, not tamper-resistant auditing and does not record failed attempts. Database owners can defeat it; do not drop it to re-bootstrap.

A connection failure around commit can leave the outcome **unknown**. Inspect the user and audit tables through a trusted connection before taking any action. Do not blindly retry or reset the marker. For isolated tests, recreate the disposable database instead. Passwords and database errors are not printed by the tool; this does not protect against privileged host or database inspection, server-side SQL/parameter logging, memory inspection, or an insecure input producer.

The disposable security matrix initializes the schema, provisions through this command, then starts the test-only gateway. Its differential comparisons cover only the listed reference cases, not the bootstrap interface itself. Public startup refusal is unchanged.
