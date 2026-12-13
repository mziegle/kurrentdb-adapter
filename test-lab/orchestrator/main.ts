import { Coordinator } from './coordinator.js';
import { createApp } from './server.js';
const coordinator = await Coordinator.open(
  process.env.ORCHESTRATOR_STATE_DIR ?? '/var/lib/orchestrator',
);

// Always reconcile chaos on restart as well. A missing chaos service is displayed unknown.
try {
  await coordinator.stopClient('chaos');
} catch (e) {
  console.error(
    'Chaos restart reconciliation:',
    e instanceof Error ? e.message : String(e),
  );
}

const app = createApp(coordinator);

app.listen(3000, '0.0.0.0', () =>
  console.log('Testlabor UI listening on :3000'),
);
let stopping = false;

async function shutdown() {
  if (stopping) {
    return;
  }

  stopping = true;
  coordinator.dispose();
  app.close();
  app.closeIdleConnections();

  while (coordinator.busy) {
    await new Promise((resolve) => setTimeout(resolve, 100));
  }

  for (const run of coordinator.runs.filter((r) =>
    ['starting', 'running', 'finalizing', 'stopping', 'unknown'].includes(
      r.phase,
    ),
  )) {
    try {
      await coordinator.stop(run.id);
    } catch (e) {
      console.error(
        'Run shutdown:',
        e instanceof Error ? e.message : String(e),
      );
    }
  }

  try {
    await coordinator.stopClient('chaos');
  } catch (e) {
    console.error(
      'Chaos shutdown:',
      e instanceof Error ? e.message : String(e),
    );
  }

  app.closeAllConnections();
}

process.on('SIGTERM', () => {
  shutdown().then(
    () => process.exit(0),
    () => process.exit(1),
  );
});
process.on('SIGINT', () => {
  shutdown().then(
    () => process.exit(0),
    () => process.exit(1),
  );
});
