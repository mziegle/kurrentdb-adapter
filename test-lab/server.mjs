import { fork } from 'node:child_process';
import { createApi } from './api.mjs';
import { cleanup } from './proxy.mjs';
import { Metrics } from './metrics.mjs';
const clientId = process.env.CLIENT_ID;
if (!/^(client-[1-6]|chaos)$/.test(clientId ?? '')) throw new Error('Invalid CLIENT_ID');
const metrics = new Metrics(clientId); let progress = {};
function execute(options, signal) {
 return new Promise(resolve => {
  const child = fork(new URL('./job.mjs', import.meta.url), [], { stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
  let result; let previous; let stopTimer;
  const deadline = setTimeout(() => { result = { verdict: 'INCOMPLETE', error: 'Worker deadline; pending attempts may be unknown' }; child.kill('SIGKILL'); }, (options.durationSeconds + 60) * 1000);
  const stop = () => { if (child.connected) child.send({ type: 'stop' }); stopTimer = setTimeout(() => { result = { verdict: 'INCOMPLETE', error: 'Drain unconfirmed; pending attempts may be unknown' }; child.kill('SIGKILL'); }, 20000); };
  signal.addEventListener('abort', stop, { once: true });
  child.on('message', message => {
   if (message.type === 'result') result = message.result;
   if (message.type === 'progress') progress = message.metrics;
   if (message.type !== 'snapshot') return;
   const next = message.metrics;
   for (const [key, count] of next.counts) { const before = new Map(previous?.counts ?? []).get(key) ?? 0; metrics.counts.set(key, (metrics.counts.get(key) ?? 0) + count - before); }
   for (const key of ['sum', 'count', 'bytes', 'readErrors', 'mismatches']) metrics[key] += next[key] - (previous?.[key] ?? 0);
   next.latencies.forEach((value, i) => { metrics.latencies[i] += value - (previous?.latencies[i] ?? 0); });
   metrics.lag = next.lag; metrics.progress = next.progress; metrics.active = next.active; previous = next;
  });
  child.on('error', () => { result = { verdict: 'INCOMPLETE', error: 'Worker launch failed' }; });
  child.on('close', async (code, sig) => {
   clearTimeout(deadline); clearTimeout(stopTimer); signal.removeEventListener('abort', stop);
   if (clientId === 'chaos') {
    try { await cleanup(); metrics.active = null; }
    catch { result = { ...result, verdict: 'INCOMPLETE', restored: false, error: 'Parent proxy cleanup unconfirmed' }; }
   }
   resolve(code === 0 && !sig && result ? result : { ...result, verdict: 'INCOMPLETE', error: 'Worker exited abnormally; inspect ledger' });
  });
  child.send({ type: 'start', options, role: clientId === 'chaos' ? 'chaos' : 'client' });
  if (signal.aborted) stop();
 });
}
const api = createApi({ clientId, run: execute, onProgress: () => progress, metrics });
api.listen(8080, '0.0.0.0');
let closing = false;
for (const name of ['SIGINT', 'SIGTERM']) process.on(name, async () => {
 if (closing) return; closing = true;
 await api.shutdown();
});
