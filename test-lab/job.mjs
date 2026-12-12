import { Metrics } from './metrics.mjs';
import { workload } from './workload.mjs';
import { chaos } from './chaos.mjs';
const controller = new AbortController();
process.on('message', message => { if (message.type === 'stop') controller.abort(); });
process.on('SIGTERM', () => controller.abort());
process.on('SIGINT', () => controller.abort());
process.once('message', async message => {
 if (message.type !== 'start') return;
 const metrics = new Metrics(message.options.clientId);
 let snapshotPending = false;
 const snapshot = () => {
  if (!process.connected || snapshotPending) return;
  snapshotPending = true;
  process.send({ type: 'snapshot', metrics: { ...metrics, counts: [...metrics.counts] } }, () => { snapshotPending = false; });
 };
 const timer = setInterval(snapshot, 250);
 let code = 0;
 try {
  const result = await (message.role === 'chaos' ? chaos : workload)(message.options, controller.signal, metrics);
  snapshot(); if (process.connected) process.send({ type: 'result', result });
 } catch { code = 1; if (process.connected) process.send({ type: 'result', result: { verdict: 'INCOMPLETE', error: 'Worker failed; consult ledger' } }); }
 finally { clearInterval(timer); process.disconnect(); }
 // Dedicated SDK isolate. Explicit exit only after workload's bounded cleanup,
 // with an INCOMPLETE result if cleanup could not be confirmed.
 process.exit(code);
});
