// Test-only fixture: simulated REST peers, no adapter or database traffic.
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Coordinator } from '../dist/coordinator.js';
import { createApp } from '../dist/server.js';
const peers = new Map(
  Array.from({ length: 6 }, (_, i) => [`client-${i + 1}`, { state: 'idle' }]),
);

peers.set('chaos', { state: 'idle' });

/** @type {import('../contracts').ClientRequest} */
const request = async (id, path, body) => {
  const peer = peers.get(id);

  if (path === '/start') {
    if (id === 'client-6') {
      throw new Error('Simulierter Clientfehler');
    }

    peer.state = 'running';
    peer.runId = body.runId;
    peer.profile = body;
  }

  if (path === '/stop') {
    peer.state = 'idle';
  }

  return structuredClone(peer);
};

const dir = await mkdtemp(join(tmpdir(), 'orchestrator-browser-'));
const coordinator = await Coordinator.open(dir, request);
const app = createApp(coordinator, { grafanaHealth: async () => false });

app.listen(3200, '127.0.0.1', () =>
  console.log(
    'SIMULATION ONLY: http://127.0.0.1:3200; client-6 start fails; no Grafana',
  ),
);
process.on('SIGTERM', () => {
  coordinator.dispose();
  app.close();
  app.closeAllConnections();
});
