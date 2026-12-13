import {
  createServer,
  request as httpRequest,
  type IncomingMessage,
  type ServerResponse,
} from 'node:http';
import type { Coordinator } from './coordinator.js';
import type { ClientId, TargetId, Profile } from './contracts.js';
type Reply = (code: number, data: unknown) => void;
type GrafanaQuery = {
  queries?: { datasource?: { uid?: string }; expr?: unknown }[];
};
type CommandInput = Partial<Profile> & {
  clients: ClientId[];
  profile?: Partial<Profile>;
  profiles?: Partial<Record<ClientId, Partial<Profile>>>;
  id?: string;
  confirm?: boolean;
};
import { readFile } from 'node:fs/promises';
import { CLIENTS, clientUrl } from './control.js';

async function body<T>(req: IncomingMessage): Promise<T> {
  let text = '';

  for await (const chunk of req) {
    text += chunk;

    if (Buffer.byteLength(text) > 16384) {
      throw new Error('Body größer als 16 KiB');
    }
  }

  return JSON.parse(text || '{}') as T;
}

export function validOrigin(req: IncomingMessage) {
  if (
    typeof req.headers['sec-fetch-site'] === 'string' &&
    ['cross-site', 'none'].includes(req.headers['sec-fetch-site'])
  ) {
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

export function validGrafanaQuery(input: GrafanaQuery | null) {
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

export function proxyGrafana(
  req: IncomingMessage,
  res: ServerResponse,
  payload?: unknown,
) {
  // Constant destination; path cannot replace the upstream host. Never forward credentials.
  const upstream = httpRequest(
    {
      hostname: '127.0.0.1',
      port: 3001,
      path: req.url ?? '',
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
      res.writeHead(response.statusCode ?? 502, headers);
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

async function handleGrafana(
  req: IncomingMessage,
  res: ServerResponse,
  reply: Reply,
) {
  if (
    req.method === 'POST' &&
    (req.url ?? '').split('?')[0] === '/grafana/api/ds/query'
  ) {
    if (
      !validOrigin(req) ||
      req.headers['content-type']?.split(';')[0] !== 'application/json'
    ) {
      return reply(403, { error: 'Ungültiger Query-Origin' });
    }

    try {
      const query = await body<GrafanaQuery>(req);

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
      req.url ?? '',
    )
  ) {
    return reply(403, { error: 'Grafana: nur lesender Dashboardzugriff' });
  }

  res.removeHeader('content-security-policy');

  return proxyGrafana(req, res);
}

async function serveAsset(
  req: IncomingMessage,
  res: ServerResponse,
  reply: Reply,
  url: string,
): Promise<boolean> {
  const builtAsset =
    url === '/'
      ? 'index.html'
      : /^\/assets\/[a-zA-Z0-9._-]+\.(?:js|css|woff2)$/.test(url)
        ? url.slice(1)
        : null;

  if (req.method === 'GET' && builtAsset) {
    const type = builtAsset.endsWith('.html')
      ? 'text/html'
      : builtAsset.endsWith('.js')
        ? 'text/javascript'
        : builtAsset.endsWith('.css')
          ? 'text/css'
          : 'font/woff2';

    try {
      // oxlint-disable-next-line security/detect-non-literal-fs-filename -- The path is restricted to fixed build assets above.
      const content = await readFile(
        new URL(`../ui/dist/${builtAsset}`, import.meta.url),
      );

      res.writeHead(200, {
        'content-type': type,
        'cache-control': 'no-cache',
      });

      res.end(content);

      return true;
    } catch {
      reply(404, { error: 'Nicht gefunden' });

      return true;
    }
  }

  return false;
}

export function createApp(
  coordinator: Coordinator,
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
  async function handleCommand(
    req: IncomingMessage,
    input: CommandInput,
    reply: Reply,
  ) {
    if ((req.url ?? '') === '/api/tests') {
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

    if ((req.url ?? '') === '/api/tests/stop') {
      if (typeof input.id !== 'string') {
        return reply(400, { error: 'id erforderlich' });
      }

      return reply(200, await coordinator.stop(input.id));
    }

    const match = /^\/api\/clients\/(client-[1-6]|chaos)\/(start|stop)$/.exec(
      req.url ?? '',
    );

    if (match) {
      const [, rawId, action] = match;
      const id = rawId as TargetId;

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
  }

  const app = createServer(async (req, res) => {
    const reply = (code: number, data: unknown) => {
      res.writeHead(code, {
        'content-type': 'application/json',
        'cache-control': 'no-store',
      });
      res.end(JSON.stringify(data));
    };

    const url = req.url ?? '';

    res.setHeader('x-content-type-options', 'nosniff');
    res.setHeader('referrer-policy', 'same-origin');
    res.setHeader(
      'content-security-policy',
      "default-src 'self'; script-src 'self'; style-src 'self'; frame-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'self'",
    );

    if (url.startsWith('/grafana/')) {
      return handleGrafana(req, res, reply);
    }

    if (req.method === 'GET' && url === '/healthz') {
      const grafana = await grafanaHealth();

      return reply(grafana ? 200 : 503, { ui: true, grafana });
    }

    if (await serveAsset(req, res, reply, url)) {
      return;
    }

    try {
      if (req.method === 'GET' && url === '/api/clients') {
        return reply(200, {
          clients: await coordinator.statuses(),
          tests: coordinator.list(),
        });
      }

      const testMatch = /^\/api\/tests\/([a-zA-Z0-9-]{1,48})$/.exec(url);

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

      let input: CommandInput;

      try {
        input = await body<CommandInput>(req);
      } catch {
        return reply(400, { error: 'Ungültiges JSON oder Bodylimit' });
      }

      return await handleCommand(req, input, reply);
    } catch (e) {
      return reply(409, { error: e instanceof Error ? e.message : String(e) });
    }
  });

  app.requestTimeout = 60000;
  app.headersTimeout = 10000;
  app.maxRequestsPerSocket = 100;

  return app;
}
