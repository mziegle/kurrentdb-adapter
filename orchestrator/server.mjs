import { createServer, request as httpRequest } from 'node:http';
import { readFile } from 'node:fs/promises';
import { CLIENTS, clientUrl } from './control.mjs';
const assets = new Map([
  ['/', ['index.html', 'text/html']],
  ['/app.js', ['app.js', 'text/javascript']],
  ['/drafts.mjs', ['drafts.mjs', 'text/javascript']],
  ['/style.css', ['style.css', 'text/css']],
]);
async function body(req) {
  let text = '';
  for await (const chunk of req) {
    text += chunk;
    if (Buffer.byteLength(text) > 16384) {
      throw new Error('Body größer als 16 KiB');
    }
  }
  return JSON.parse(text || '{}');
}
export function validOrigin(req) {
  if (['cross-site', 'none'].includes(req.headers['sec-fetch-site'])) {
    return false;
  }
  const host = req.headers.host;
  if (!host) {
    return false;
  }
  let parsed;
  try {
    parsed = new URL(`http://${host}`);
  } catch {
    return false;
  }
  if (parsed.host !== host) {
    return false;
  }
  const loopback = ['localhost', '127.0.0.1', '[::1]'].includes(
    parsed.hostname,
  );
  const configured = process.env.ORCHESTRATOR_PUBLIC_ORIGIN;
  if (configured && req.headers.origin === configured) {
    try {
      const origin = new URL(configured);
      return (
        origin.origin === configured &&
        ['https:', 'http:'].includes(origin.protocol) &&
        (host === origin.host || loopback)
      );
    } catch {
      return false;
    }
  }
  return loopback && req.headers.origin === `http://${host}`;
}
export function validGrafanaQuery(input) {
  return (
    Array.isArray(input?.queries) &&
    input.queries.length > 0 &&
    input.queries.length <= 20 &&
    input.queries.every(
      (q) =>
        q?.datasource?.uid === 'lab-prometheus' &&
        typeof q.expr === 'string' &&
        q.expr.length <= 4096,
    )
  );
}
export function proxyGrafana(req, res, payload) {
  // Constant destination; path cannot replace the upstream host. Never forward credentials.
  const upstream = httpRequest(
    {
      hostname: '127.0.0.1',
      port: 3001,
      path: req.url,
      method: payload ? 'POST' : 'GET',
      headers: {
        'content-type': 'application/json',
        host: 'localhost:3000',
        accept: req.headers.accept || '*/*',
        'accept-encoding': 'identity',
      },
      timeout: 15000,
    },
    (response) => {
      const headers = { ...response.headers };
      delete headers['set-cookie'];
      res.writeHead(response.statusCode, headers);
      response.pipe(res);
    },
  );
  upstream.on('timeout', () => upstream.destroy(new Error('Grafana timeout')));
  upstream.on('error', () => {
    if (!res.headersSent) {
      res.writeHead(502, { 'content-type': 'text/plain' });
    }
    res.end('Grafana nicht erreichbar');
  });
  res.on('close', () => upstream.destroy());
  upstream.end(payload ? JSON.stringify(payload) : undefined);
}
export function createApp(
  coordinator,
  {
    grafanaHealth = async () => {
      try {
        const r = await fetch('http://127.0.0.1:3001/grafana/api/health', {
          signal: AbortSignal.timeout(2000),
        });
        const j = await r.json();
        return r.ok && j.database === 'ok';
      } catch {
        return false;
      }
    },
  } = {},
) {
  const app = createServer(async (req, res) => {
    const reply = (code, data) => {
      res.writeHead(code, {
        'content-type': 'application/json',
        'cache-control': 'no-store',
      });
      res.end(JSON.stringify(data));
    };
    res.setHeader('x-content-type-options', 'nosniff');
    res.setHeader('referrer-policy', 'same-origin');
    res.setHeader(
      'content-security-policy',
      "default-src 'self'; script-src 'self'; style-src 'self'; frame-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'self'",
    );
    if (req.url.startsWith('/grafana/')) {
      if (
        req.method === 'POST' &&
        req.url.split('?')[0] === '/grafana/api/ds/query'
      ) {
        if (
          !validOrigin(req) ||
          req.headers['content-type']?.split(';')[0] !== 'application/json'
        ) {
          return reply(403, { error: 'Ungültiger Query-Origin' });
        }
        try {
          const query = await body(req);
          if (!validGrafanaQuery(query)) {
            return reply(400, {
              error: 'Nur begrenzte Prometheus-Abfragen erlaubt',
            });
          }
          res.removeHeader('content-security-policy');
          return proxyGrafana(req, res, query);
        } catch {
          return reply(400, { error: 'Ungültige Abfrage' });
        }
      }
      if (
        req.method !== 'GET' ||
        !/^\/grafana\/(?:public\/|api\/|apis\/|d\/|d-solo\/|\?(?:.*)$|$)/.test(
          req.url,
        )
      ) {
        return reply(403, { error: 'Grafana: nur lesender Dashboardzugriff' });
      }
      res.removeHeader('content-security-policy');
      return proxyGrafana(req, res);
    }
    if (req.method === 'GET' && req.url === '/healthz') {
      const grafana = await grafanaHealth();
      return reply(grafana ? 200 : 503, { ui: true, grafana });
    }
    if (req.method === 'GET' && assets.has(req.url)) {
      const [file, type] = assets.get(req.url);
      res.writeHead(200, { 'content-type': type, 'cache-control': 'no-cache' });
      return res.end(
        // oxlint-disable-next-line security/detect-non-literal-fs-filename -- The filename comes only from the three-entry static assets map.
        await readFile(new URL(`./public/${file}`, import.meta.url)),
      );
    }
    try {
      if (req.method === 'GET' && req.url === '/api/clients') {
        return reply(200, {
          clients: await coordinator.statuses(),
          tests: coordinator.list(),
        });
      }
      const testMatch = /^\/api\/tests\/([a-zA-Z0-9-]{1,48})$/.exec(req.url);
      if (req.method === 'GET' && testMatch) {
        const run = await coordinator.get(testMatch[1]);
        return reply(run ? 200 : 404, run ?? { error: 'Lauf nicht gefunden' });
      }
      if (req.method !== 'POST') {
        return reply(404, { error: 'Nicht gefunden' });
      }
      if (!validOrigin(req)) {
        return reply(403, { error: 'Gleicher lokaler Origin erforderlich' });
      }
      if (req.headers['content-type']?.split(';')[0] !== 'application/json') {
        return reply(415, { error: 'application/json erforderlich' });
      }
      let input;
      try {
        input = await body(req);
      } catch {
        return reply(400, { error: 'Ungültiges JSON oder Bodylimit' });
      }
      if (req.url === '/api/tests') {
        if (
          !input ||
          Object.keys(input).some(
            (k) => !['clients', 'profile', 'profiles'].includes(k),
          )
        ) {
          return reply(400, { error: 'Unbekannte Felder' });
        }
        const run = await coordinator.start(
          input.clients,
          Object.hasOwn(input, 'profiles')
            ? input.profile
            : (input.profile ?? {}),
          input.profiles,
        );
        return reply(run.phase === 'running' ? 202 : 409, run);
      }
      if (req.url === '/api/tests/stop') {
        if (typeof input.id !== 'string') {
          return reply(400, { error: 'id erforderlich' });
        }
        return reply(200, await coordinator.stop(input.id));
      }
      const match = /^\/api\/clients\/(client-[1-6]|chaos)\/(start|stop)$/.exec(
        req.url,
      );
      if (match) {
        const [, id, action] = match;
        clientUrl(id);
        if (action === 'stop') {
          return reply(200, await coordinator.stopClient(id));
        }
        if (id === 'chaos') {
          if (input.confirm !== true) {
            return reply(400, {
              error: 'Chaos muss ausdrücklich bestätigt werden',
            });
          }
          return reply(202, await coordinator.chaosStart(input.profile ?? {}));
        }
        if (!CLIENTS.includes(id)) {
          return reply(400, { error: 'Client unbekannt' });
        }
        const run = await coordinator.start([id], input);
        return reply(run.phase === 'running' ? 202 : 409, run);
      }
      return reply(404, { error: 'Nicht gefunden' });
    } catch (e) {
      return reply(409, { error: e.message });
    }
  });
  app.requestTimeout = 60000;
  app.headersTimeout = 10000;
  app.maxRequestsPerSocket = 100;
  return app;
}
