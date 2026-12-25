#!/usr/bin/env python3
"""Start and remove a fresh pinned secured KurrentDB for the ACL contract."""
import os, secrets, shutil, socket, subprocess, tempfile, time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
IMAGE = 'docker.kurrent.io/kurrent-latest/kurrentdb@sha256:e5c9d59716174a4a47f9d54d6ce45aaaca48114b7ee668135aeb9f16934d74c8'
def main():
    tmp = Path(tempfile.mkdtemp(prefix='acl-reference-'))
    name = 'acl-reference-' + secrets.token_hex(8)
    started = False
    try:
        def ssl(*args): subprocess.run(['openssl', *args], cwd=tmp, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        ssl('req','-x509','-newkey','rsa:2048','-nodes','-keyout','ca.key','-out','ca.crt','-days','1','-subj','/CN=Test CA','-addext','basicConstraints=critical,CA:TRUE')
        ssl('req','-newkey','rsa:2048','-nodes','-keyout','node.key','-out','node.csr','-subj','/CN=eventstoredb-node')
        (tmp/'ext').write_text('subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n')
        ssl('x509','-req','-in','node.csr','-CA','ca.crt','-CAkey','ca.key','-CAcreateserial','-out','node.crt','-days','1','-extfile','ext')
        (tmp/'roots').mkdir(); shutil.copy(tmp/'ca.crt',tmp/'roots/ca.crt'); (tmp/'node.key').chmod(0o600)
        with socket.socket() as sock:
            sock.bind(('127.0.0.1',0)); port = sock.getsockname()[1]
        env = os.environ.copy(); password = secrets.token_urlsafe(24); env['KURRENTDB_DEFAULT_ADMIN_PASSWORD'] = password
        subprocess.run(['docker','run','-d','--name',name,'--user',f'{os.getuid()}:{os.getgid()}','-p',f'127.0.0.1:{port}:2113','-v',f'{tmp}:/certs:ro','-e','KURRENTDB_INSECURE=false','-e','KURRENTDB_DB=/tmp/kurrentdb-data','-e','KURRENTDB_LOG=/tmp/kurrentdb-log','-e','KURRENTDB_CERTIFICATE_FILE=/certs/node.crt','-e','KURRENTDB_CERTIFICATE_PRIVATE_KEY_FILE=/certs/node.key','-e','KURRENTDB_TRUSTED_ROOT_CERTIFICATES_PATH=/certs/roots','-e','KURRENTDB_DEFAULT_ADMIN_PASSWORD',IMAGE],check=True,env=env,stdout=subprocess.DEVNULL)
        started = True; time.sleep(12)
        env.update(SECURITY_DISPOSABLE='yes',SECURITY_REFERENCE_URL=f'kurrentdb://localhost:{port}?tls=true&tlsCaFile={tmp}/ca.crt',SECURITY_PASSWORD=password)
        return subprocess.run(['node','-r','ts-node/register','src/security/acl-reference.ts'],cwd=ROOT,env=env,timeout=120).returncode
    finally:
        if started: subprocess.run(['docker','rm','-f',name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        shutil.rmtree(tmp,ignore_errors=True)
if __name__ == '__main__': raise SystemExit(main())
