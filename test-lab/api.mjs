import { createServer } from 'node:http';
import { loadConfig, roles, validate } from './config.mjs';

export function options(body, selected) {
  const allowed = ['name', 'durationSeconds', 'seed', 'timeoutMs', 'maxBatches', 'parameters', 'runId'];
  if (!body || typeof body !== 'object' || Array.isArray(body) || Object.keys(body).some(k => !allowed.includes(k))) throw new Error('Invalid request fields');
  const name = body.name ?? selected.name;
  if (![...roles, 'subscriptions'].includes(name)) throw new Error('Unknown profile');
  const c = loadConfig();
  const parameters = body.parameters ?? (body.name ? c.profiles[name === 'subscriptions' ? 'mixed' : name] : selected.parameters);
  const merged = { ...selected, ...body, name, parameters };
  const check = validate({ ...c, durationSeconds: merged.durationSeconds, seed: merged.seed, timeoutMs: merged.timeoutMs, maxBatches: merged.maxBatches, profiles: { mixed: parameters } });
  return { name, durationSeconds: check.durationSeconds, seed: check.seed, timeoutMs: check.timeoutMs, maxBatches: check.maxBatches, logBudgetBytes: c.logBudgetBytes, parameters };
}
export function createApi({ clientId, run, onProgress = () => ({}), metrics }) {
  const c = loadConfig();
  let selected = { name: 'mixed', parameters: c.profiles.mixed, durationSeconds: c.durationSeconds, seed: c.seed, timeoutMs: c.timeoutMs, maxBatches: c.maxBatches, logBudgetBytes: c.logBudgetBytes };
  let state = 'idle'; let result = null; let controller; let pending; let current;
  const used = new Set();
  const server = createServer(async (req, res) => {
    const reply = (code, data) => { res.writeHead(code, { 'content-type': 'application/json', 'cache-control': 'no-store' }); res.end(JSON.stringify(data)); };
    if (req.method === 'GET' && req.url === '/metrics' && metrics) { res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' }); res.end(metrics.text(state)); return; }
    if (req.method === 'GET' && req.url === '/status') return reply(200, { clientId, state, runId: current, profile: selected, metrics: onProgress(), result });
    if (req.method === 'GET' && req.url === '/profile') return reply(200, selected);
    if (req.method !== 'POST' || !['/start', '/stop', '/profile'].includes(req.url)) return reply(404, { error: 'Not found' });
    // Reject browser cross-origin writes. This is not authentication.
    if (req.headers.origin || req.headers['content-type']?.split(';')[0] !== 'application/json') return reply(415, { error: 'JSON without Origin required' });
    try {
      let text = '';
      for await (const chunk of req) { text += chunk; if (Buffer.byteLength(text) > 16384) return reply(413, { error: 'Body limit' }); }
      const body = JSON.parse(text || '{}');
      if (req.url === '/stop') {
        if (state !== 'idle') { state = 'stopping'; controller.abort(); await pending; }
        return reply(200, { state, result });
      }
      if (state !== 'idle') return reply(409, { error: 'Run active; stop and drain first' });
      const next = options(body, selected);
      if (req.url === '/profile') { selected = next; return reply(200, selected); }
      const id = body.runId;
      if (typeof id !== 'string' || !/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$/.test(id)) throw new Error('runId required, 1..48 safe characters');
      if (used.has(id)) return reply(409, { error: 'runId already used' });
      if (used.size >= 10000) return reply(409, { error: 'Session run limit; restart client' });
      used.add(id); selected = next; current = id; result = null; state = 'running'; controller = new AbortController();
      pending = Promise.resolve().then(() => run({ ...next, runId: id, clientId }, controller.signal))
        .then(value => { result = value; }, () => { result = { verdict: 'INCOMPLETE', error: 'Run failed; inspect persisted artifacts' }; })
        .finally(() => { state = 'idle'; });
      return reply(202, { clientId, runId: id, state });
    } catch { return reply(400, { error: 'Invalid request/profile; finite bounds and known fields required' }); }
  });
  server.requestTimeout = 10000; server.headersTimeout = 10000;
  server.shutdown = async () => { if (controller) controller.abort(); if (pending) await pending; server.closeAllConnections(); await new Promise(resolve => server.close(resolve)); };
  return server;
}
