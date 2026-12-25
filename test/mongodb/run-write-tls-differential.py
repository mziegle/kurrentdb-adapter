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

ROOT = Path(__file__).resolve().parent.parent.parent
REFERENCE = 'docker.kurrent.io/kurrent-latest/kurrentdb@sha256:e5c9d59716174a4a47f9d54d6ce45aaaca48114b7ee668135aeb9f16934d74c8'
MONGO = 'mongo@sha256:8bb4442761a63a8dda452744082cdac9644b429807eb977b42324a63cef59ca4'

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
    name = 'mongo-write-diff-' + secrets.token_hex(8)
    containers = []
    proc = None
    result = 2
    password = secrets.token_urlsafe(24)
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
        ref, mongo, ap, internal = [port() for _ in range(4)]
        env = os.environ.copy()
        for variable in ('DEBUG', 'NODE_DEBUG', 'GRPC_TRACE', 'GRPC_VERBOSITY'):
            env.pop(variable, None)
        env.update(KURRENTDB_DEFAULT_ADMIN_PASSWORD=password)
        configs = [
            (name + '-ref', ['--user', f'{os.getuid()}:{os.getgid()}', '-p', f'127.0.0.1:{ref}:2113', '-v', f'{tmp}:/certs:ro', '-e', 'KURRENTDB_INSECURE=false', '-e', 'KURRENTDB_DB=/tmp/kurrentdb-data', '-e', 'KURRENTDB_LOG=/tmp/kurrentdb-log', '-e', 'KURRENTDB_CERTIFICATE_FILE=/certs/node.crt', '-e', 'KURRENTDB_CERTIFICATE_PRIVATE_KEY_FILE=/certs/node.key', '-e', 'KURRENTDB_TRUSTED_ROOT_CERTIFICATES_PATH=/certs/roots', '-e', 'KURRENTDB_DEFAULT_ADMIN_PASSWORD', REFERENCE]),
            (name + '-mongo', ['-p', f'127.0.0.1:{mongo}:27017', MONGO, 'mongod', '--replSet', 'rs0', '--bind_ip_all']),
        ]
        for container, config in configs:
            run(['docker', 'run', '-d', '--name', container, *config], env=env)
            containers.append(container)
        env.update(MONGODB_URI=f'mongodb://127.0.0.1:{mongo}/?directConnection=true', MONGODB_DATABASE='read_tls_' + secrets.token_hex(8), GRPC_URL=f'127.0.0.1:{ap}', INTERNAL_GRPC_URL=f'127.0.0.1:{internal}', GRPC_TLS_CERT_FILE=str(tmp / 'node.crt'), GRPC_TLS_KEY_FILE=str(tmp / 'node.key'))
        env.update(SECURITY_DISPOSABLE='yes', SECURITY_PASSWORD=password, EVENT_STORE_BACKEND='mongodb', EXPERIMENTAL_READ_AUTH='true', EXPERIMENTAL_WRITE_AUTH='true', EXPERIMENTAL_USER_MANAGEMENT='false', NODE_ENV='test', MONGODB_TEST_WRITE_AUTH='true', MONGODB_TEST_WRITE_FENCE='true')
        time.sleep(12)
        run(['docker', 'exec', name + '-mongo', 'mongosh', '--quiet', '--eval', "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)"], timeout=60)
        proc = subprocess.Popen(['node', 'test/security-experimental-server.mjs'], cwd=ROOT, env=env, stdout=subprocess.DEVNULL)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError('adapter failed to start')
            try:
                with socket.create_connection(('127.0.0.1', ap), timeout=0.5):
                    break
            except OSError:
                time.sleep(0.2)
        else:
            raise RuntimeError('adapter startup timed out')
        env.update(SECURITY_DISPOSABLE='yes', SECURITY_REFERENCE_URL=f'kurrentdb://localhost:{ref}?tls=true&tlsCaFile={tmp}/ca.crt', SECURITY_ADAPTER_URL=f'kurrentdb://localhost:{ap}?tls=true&tlsCaFile={tmp}/ca.crt', SECURITY_USER='admin', SECURITY_PASSWORD=password, SECURITY_INVALID_PASSWORD=secrets.token_urlsafe(24))
        child_result = subprocess.run(['node', 'test/mongodb/write-tls-differential.ts'], cwd=ROOT, env=env, timeout=260).returncode
        result = combined_result(0, child_result)
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f'Setup failed or timed out ({type(error).__name__}); inspect Docker and prerequisites without exposing credentials.', file=sys.stderr)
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