import { open, chmod, readFile } from 'node:fs/promises';
import { randomBytes } from 'node:crypto';
import { supervise } from './supervisor.js';
const secret = '/var/lib/grafana/admin-password';

try {
  const file = await open(secret, 'wx', 0o600);

  try {
    await file.writeFile(randomBytes(48).toString('base64url'));
    await file.sync();
  } finally {
    await file.close();
  }
} catch (e) {
  if (!(e instanceof Error) || !('code' in e) || e.code !== 'EEXIST') {
    throw e;
  }
}

await chmod(secret, 0o600);

if ((await readFile(secret, 'utf8')).length < 32) {
  throw new Error('Invalid persisted Grafana secret');
}

supervise();
