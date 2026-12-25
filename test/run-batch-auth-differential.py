#!/usr/bin/env python3
"""Run against fresh local containers; never connect to or remove existing services."""
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REFERENCE = 'docker.kurrent.io/kurrent-latest/kurrentdb@sha256:e5c9d59716174a4a47f9d54d6ce45aaaca48114b7ee668135aeb9f16934d74c8'
POSTGRES = 'postgres@sha256:aa6cb33cf4c19c765cefcf48d96176258800870a9a1e930ad126200f9d825139'

def run(args, **kwargs):
    return subprocess.run(args, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, **kwargs)

def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]

def combined_result(reference, differential):
    # Unknown exit codes and signals also represent an inconclusive run.
    if reference not in (0, 1) or differential not in (0, 1):
        return 2
    return max(reference, differential)

def main():
    # The private directory and key are readable by the runner's uid only.
    tmp = Path(tempfile.mkdtemp(prefix='security-diff-'))
    name = 'batch-auth-diff-' + secrets.token_hex(8)
    containers = []
    proc = None
    result = 2
    password, pgpass = secrets.token_urlsafe(24), secrets.token_urlsafe(24)
    try:
        def openssl(*args):
            run(['openssl', *args], cwd=tmp)
        openssl('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'ca.key', '-out', 'ca.crt', '-days', '1', '-subj', '/CN=Test CA', '-addext', 'basicConstraints=critical,CA:TRUE')
        openssl('req', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'node.key', '-out', 'node.csr', '-subj', '/CN=eventstoredb-node')
        (tmp / 'ext').write_text('subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n')
        openssl('x509', '-req', '-in', 'node.csr', '-CA', 'ca.crt', '-CAkey', 'ca.key', '-CAcreateserial', '-out', 'node.crt', '-days', '1', '-extfile', 'ext')
        (tmp / 'roots').mkdir()
        shutil.copy(tmp / 'ca.crt', tmp / 'roots/ca.crt')
        # The reference runs as this uid so both consumers can read a 0600 key.
        (tmp / 'node.key').chmod(0o600)
        ref, pg, ap, internal = [port() for _ in range(4)]
        env = os.environ.copy()
        for variable in ('DEBUG', 'NODE_DEBUG', 'GRPC_TRACE', 'GRPC_VERBOSITY'):
            env.pop(variable, None)
        env.update(KURRENTDB_DEFAULT_ADMIN_PASSWORD=password, POSTGRES_PASSWORD=pgpass)
        configs = [
            (name + '-ref', ['--user', f'{os.getuid()}:{os.getgid()}', '-p', f'127.0.0.1:{ref}:2113', '-v', f'{tmp}:/certs:ro', '-e', 'KURRENTDB_INSECURE=false', '-e', 'KURRENTDB_DB=/tmp/kurrentdb-data', '-e', 'KURRENTDB_LOG=/tmp/kurrentdb-log', '-e', 'KURRENTDB_CERTIFICATE_FILE=/certs/node.crt', '-e', 'KURRENTDB_CERTIFICATE_PRIVATE_KEY_FILE=/certs/node.key', '-e', 'KURRENTDB_TRUSTED_ROOT_CERTIFICATES_PATH=/certs/roots', '-e', 'KURRENTDB_DEFAULT_ADMIN_PASSWORD', REFERENCE]),
            (name + '-pg', ['-p', f'127.0.0.1:{pg}:5432', '-e', 'POSTGRES_PASSWORD', POSTGRES]),
        ]
        for container, config in configs:
            run(['docker', 'run', '-d', '--name', container, *config], env=env)
            containers.append(container)
        env.update(POSTGRES_URL=f'postgres://postgres:{pgpass}@127.0.0.1:{pg}/postgres', GRPC_URL=f'127.0.0.1:{ap}', INTERNAL_GRPC_URL=f'127.0.0.1:{internal}', GRPC_TLS_CERT_FILE=str(tmp / 'node.crt'), GRPC_TLS_KEY_FILE=str(tmp / 'node.key'))
        env.update(SECURITY_DISPOSABLE='yes', SECURITY_PASSWORD=password, EVENT_STORE_BACKEND='postgres', EXPERIMENTAL_READ_AUTH='true', EXPERIMENTAL_WRITE_AUTH='true', EXPERIMENTAL_USER_MANAGEMENT='true', BATCH_APPEND_MAX_SESSIONS='64')
        env.pop('BATCH_APPEND_MAX_SESSION_MS', None)
        time.sleep(12)
        run(['node', '-r', 'ts-node/register', '-e', "new (require('./src/users/user-store-schema').UserStoreSchema)().onModuleInit().catch(() => process.exit(1))"], cwd=ROOT, env=env)
        run(['node', 'scripts/bootstrap-admin.cjs', 'admin', 'Initial Administrator'], cwd=ROOT, env=env, input=password.encode())
        proc = subprocess.Popen(['node', 'test/security-experimental-server.mjs'], cwd=ROOT, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(15)
        if proc.poll() is not None:
            raise RuntimeError('adapter failed to start')
        env.update(SECURITY_DISPOSABLE='yes', SECURITY_REFERENCE_URL=f'kurrentdb://localhost:{ref}?tls=true&tlsCaFile={tmp}/ca.crt', SECURITY_ADAPTER_URL=f'kurrentdb://localhost:{ap}?tls=true&tlsCaFile={tmp}/ca.crt', SECURITY_USER='admin', SECURITY_PASSWORD=password, SECURITY_INVALID_PASSWORD=secrets.token_urlsafe(24))
        admission = subprocess.run(['node', 'test/batch-session-admission.cjs'], cwd=ROOT, env=env, timeout=90).returncode
        if admission:
            return admission
        result = subprocess.run(['node', '-r', 'ts-node/register', 'test/batch-auth-differential.ts'], cwd=ROOT, env=env, timeout=260).returncode
        if result == 0:
            env['SECURITY_ADAPTER_PID'] = str(proc.pid)
            result = subprocess.run(['node', 'test/batch-session-admission.cjs', '--shutdown'], cwd=ROOT, env=env, timeout=20).returncode
            if result == 0:
                if proc.wait(timeout=15) != 0:
                    raise RuntimeError('adapter shutdown failed')
    except (OSError, RuntimeError, subprocess.SubprocessError):
        result = 2
        print('Setup failed or timed out; inspect Docker and prerequisites without exposing credentials.', file=sys.stderr)
    finally:
        if proc:
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        for container in containers:
            subprocess.run(['docker', 'rm', '-f', container], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        shutil.rmtree(tmp, ignore_errors=True)
    return result

if __name__ == '__main__':
    sys.exit(main())
