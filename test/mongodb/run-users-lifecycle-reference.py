#!/usr/bin/env python3
"""Probe a new disposable pinned secured reference and always remove it."""
import os
import secrets
import shutil
import subprocess
import tempfile
import time
from pathlib import Path
import importlib.util
spec = importlib.util.spec_from_file_location('runner', Path(__file__).parent.parent / 'run-security-differential.py')
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
REFERENCE, port, run, ROOT = runner.REFERENCE, runner.port, runner.run, runner.ROOT


def main():
    tmp = Path(tempfile.mkdtemp(prefix='users-details-', dir=os.environ.get('TMPDIR')))
    name = 'users-details-' + secrets.token_hex(8)
    created = False
    try:
        def openssl(*args):
            run(['openssl', *args], cwd=tmp)
        openssl('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'ca.key', '-out', 'ca.crt', '-days', '1', '-subj', '/CN=Test CA', '-addext', 'basicConstraints=critical,CA:TRUE')
        openssl('req', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'node.key', '-out', 'node.csr', '-subj', '/CN=eventstoredb-node')
        (tmp / 'ext').write_text('subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n')
        openssl('x509', '-req', '-in', 'node.csr', '-CA', 'ca.crt', '-CAkey', 'ca.key', '-CAcreateserial', '-out', 'node.crt', '-days', '1', '-extfile', 'ext')
        (tmp / 'roots').mkdir()
        shutil.copy(tmp / 'ca.crt', tmp / 'roots/ca.crt')
        ref = port()
        env = os.environ.copy()
        env['KURRENTDB_DEFAULT_ADMIN_PASSWORD'] = secrets.token_urlsafe(24)
        run(['docker', 'run', '-d', '--name', name, '--user', f'{os.getuid()}:{os.getgid()}', '-p', f'127.0.0.1:{ref}:2113', '-v', f'{tmp}:/certs:ro', '-e', 'KURRENTDB_INSECURE=false', '-e', 'KURRENTDB_DB=/tmp/kurrentdb-data', '-e', 'KURRENTDB_LOG=/tmp/kurrentdb-log', '-e', 'KURRENTDB_CERTIFICATE_FILE=/certs/node.crt', '-e', 'KURRENTDB_CERTIFICATE_PRIVATE_KEY_FILE=/certs/node.key', '-e', 'KURRENTDB_TRUSTED_ROOT_CERTIFICATES_PATH=/certs/roots', '-e', 'KURRENTDB_DEFAULT_ADMIN_PASSWORD', REFERENCE], env=env)
        created = True
        time.sleep(12)
        env.update(SECURITY_DISPOSABLE='yes', SECURITY_REFERENCE_URL=f'kurrentdb://localhost:{ref}?tls=true&tlsCaFile={tmp}/ca.crt', SECURITY_PASSWORD=env['KURRENTDB_DEFAULT_ADMIN_PASSWORD'])
        return subprocess.run(['node', '-r', 'ts-node/register', 'test/mongodb/users-lifecycle-reference.ts'], cwd=ROOT, env=env, timeout=60).returncode
    finally:
        if created:
            subprocess.run(['docker', 'rm', '-f', name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        shutil.rmtree(tmp, ignore_errors=True)

if __name__ == '__main__':
    raise SystemExit(main())
