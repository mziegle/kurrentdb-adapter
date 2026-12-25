import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import {
  createServer,
  Server as NetServer,
  Socket,
  AddressInfo,
} from 'node:net';
import {
  createInfoResponseBody,
  createInfoOptionsResponseBody,
  createHttpGossipResponseBody,
} from './stub-utils';
import { logHotPath } from './shared/debug-log';
import { AdapterStatsService } from './operations/adapter-stats.service';
import { appLogger } from './shared/logger';
import { parseGrpcReceiveLimit } from './grpc-receive-limit';
import { EventEmitter } from 'node:events';
import { createServer as createTlsServer, TlsOptions } from 'node:tls';
import { loadProbeTls } from './probe-tls';
import { internalGrpcChannelOptions } from './security-bootstrap';
import { validatePublicSecurityConfiguration } from './public-security-config';

const proxySockets = new WeakMap<NetServer, Set<Socket>>();
const proxyShutdowns = new WeakMap<NetServer, Promise<void>>();
const proxyErrors = new WeakMap<
  NetServer,
  { failed: boolean; shutdown?: () => void }
>();
const PROXY_SHUTDOWN_GRACE_MS = 10000;

export function shutdownProbeProxy(
  server: NetServer,
  graceMs = PROXY_SHUTDOWN_GRACE_MS,
): Promise<void> {
  const existing = proxyShutdowns.get(server);

  if (existing) {
    return existing;
  }

  const sockets = proxySockets.get(server);

  if (!sockets) {
    return Promise.reject(new Error('Not a probe proxy'));
  }

  let finish!: () => void;
  const result = new Promise<void>((resolve) => {
    finish = resolve;
  });

  proxyShutdowns.set(server, result);
  const timer = setTimeout(() => {
    for (const socket of sockets) {
      socket.destroy();
    }

    finish();
  }, graceMs);

  server.close(() => {
    clearTimeout(timer);

    // A half-closed upstream can outlive its client-side socket.
    for (const socket of sockets) {
      socket.destroy();
    }

    finish();
  });

  return result;
}

export function registerProxyShutdown(
  server: NetServer,
  app: { close: () => Promise<void> },
  signals: EventEmitter = process,
  graceMs = PROXY_SHUTDOWN_GRACE_MS,
): () => void {
  let shuttingDown = false;

  const beginShutdown = () => {
    if (shuttingDown) {
      return;
    }

    shuttingDown = true;
    void shutdownProbeProxy(server, graceMs)
      .then(() => app.close())
      .catch(() => {
        try {
          appLogger.error('Application shutdown failed');
        } catch {
          /* best effort */
        }

        process.exitCode = 1;
      });
  };

  const handler = () => {
    if (shuttingDown && signals === process) {
      process.exit(1);
    }

    beginShutdown();
  };

  const errorState = proxyErrors.get(server);

  if (errorState) {
    errorState.shutdown = beginShutdown;

    if (errorState.failed) {
      beginShutdown();
    }
  }

  signals.on('SIGTERM', handler);
  signals.on('SIGINT', handler);

  return () => {
    if (errorState?.shutdown === beginShutdown) {
      delete errorState.shutdown;
    }

    signals.off('SIGTERM', handler);
    signals.off('SIGINT', handler);
  };
}

async function bootstrap() {
  validatePublicSecurityConfiguration(process.env);

  // Experimental tracers are not a server-wide authentication boundary.
  for (const flag of [
    'EXPERIMENTAL_READ_AUTH',
    'EXPERIMENTAL_WRITE_AUTH',
    'EXPERIMENTAL_USER_MANAGEMENT',
    'MONGODB_TEST_WRITE_AUTH',
  ]) {
    if (process.env[flag] !== undefined && process.env[flag] !== 'false') {
      throw new Error(`${flag} cannot be enabled on the public server`);
    }
  }

  parseProxyMaxConnections(process.env.PROXY_MAX_CONNECTIONS);
  parseProxyPrefaceTimeout(process.env.PROXY_PREFACE_TIMEOUT_MS);
  const maxReceiveMessageLength = parseGrpcReceiveLimit(
    process.env.GRPC_MAX_RECEIVE_MESSAGE_BYTES,
  );
  const grpcUrl = process.env.GRPC_URL ?? '0.0.0.0:2113';
  const internalGrpcUrl =
    process.env.INTERNAL_GRPC_URL ?? deriveInternalGrpcUrl(grpcUrl);
  const protoDir = resolveProtoDir();
  const tls = loadProbeTls(process.env);

  if (tls) {
    requireLoopbackUpstream(internalGrpcUrl);
  }

  const app = await NestFactory.createMicroservice<MicroserviceOptions>(
    AppModule,
    {
      transport: Transport.GRPC,
      options: {
        maxReceiveMessageLength,
        channelOptions: internalGrpcChannelOptions(
          process.env.EXPERIMENTAL_READ_AUTH === 'true' &&
            process.env.EXPERIMENTAL_WRITE_AUTH === 'true' &&
            process.env.EXPERIMENTAL_USER_MANAGEMENT === 'true',
        ),
        url: internalGrpcUrl,
        package: [
          'event_store.client.gossip',
          'event_store.client.monitoring',
          'event_store.client.operations',
          'event_store.client.persistent_subscriptions',
          'event_store.client.streams',
          'event_store.client.server_features',
          'event_store.client.users',
        ],
        protoPath: [
          join(protoDir, 'gossip.proto'),
          join(protoDir, 'monitoring.proto'),
          join(protoDir, 'operations.proto'),
          join(protoDir, 'persistent.proto'),
          join(protoDir, 'streams.proto'),
          join(protoDir, 'serverfeatures.proto'),
          join(protoDir, 'users.proto'),
        ],
        loader: {
          includeDirs: [protoDir],
        },
      },
    },
  );

  await app.listen();

  const stats = app.get(AdapterStatsService);
  const proxyServer = await startProbeProxy(
    grpcUrl,
    internalGrpcUrl,
    stats,
    tls,
  );

  registerProxyShutdown(proxyServer, app);
  const proxyAddress = proxyServer.address() as AddressInfo;

  appLogger.info(
    {
      event: 'probe_proxy_started',
      listenAddress: `${proxyAddress.address}:${proxyAddress.port}`,
      upstreamAddress: internalGrpcUrl,
      tls: Boolean(tls),
    },
    'Probe proxy listening',
  );
}

if (require.main === module) {
  bootstrap().catch((err) => {
    appLogger.error({ err }, 'Error during application bootstrap');
    process.exit(1);
  });
}

function resolveProtoDir(): string {
  const candidates = [
    join(process.cwd(), 'proto/Grpc'),
    join(__dirname, '../proto/Grpc'),
    join(__dirname, 'proto/Grpc'),
  ];

  for (const candidate of candidates) {
    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Probe fixed schema paths relative to the application or its working directory.
    if (existsSync(join(candidate, 'streams.proto'))) {
      return candidate;
    }
  }

  throw new Error('Could not locate proto/Grpc/streams.proto.');
}

function deriveInternalGrpcUrl(publicGrpcUrl: string): string {
  const endpoint = parseTcpEndpoint(publicGrpcUrl);

  return `127.0.0.1:${endpoint.port + 100}`;
}

function parseTcpEndpoint(urlOrHostPort: string): {
  host: string;
  port: number;
} {
  const normalized = urlOrHostPort.includes('://')
    ? urlOrHostPort
    : `tcp://${urlOrHostPort}`;
  const parsed = new URL(normalized);
  const port = parsed.port ? Number(parsed.port) : 2113;

  return {
    host: parsed.hostname.replace(/^\[(.*)\]$/, '$1'),
    port,
  };
}

function requireLoopbackUpstream(url: string): void {
  const { host } = parseTcpEndpoint(url);

  if (!['localhost', '127.0.0.1', '::1'].includes(host)) {
    throw new Error('TLS requires a loopback INTERNAL_GRPC_URL');
  }
}

export async function startProbeProxy(
  publicGrpcUrl: string,
  internalGrpcUrl: string,
  stats: AdapterStatsService,
  tls?: TlsOptions,
  policy?: 'experimental-fail-closed',
): Promise<NetServer> {
  const maxConnections = parseProxyMaxConnections(
    process.env.PROXY_MAX_CONNECTIONS,
  );
  const prefaceTimeout = parseProxyPrefaceTimeout(
    process.env.PROXY_PREFACE_TIMEOUT_MS,
  );
  const publicEndpoint = parseTcpEndpoint(publicGrpcUrl);
  const internalEndpoint = parseTcpEndpoint(internalGrpcUrl);

  if (tls || policy) {
    requireLoopbackUpstream(internalGrpcUrl);
  }

  if (policy && prefaceTimeout === 0) {
    throw new Error('Experimental proxy requires a preface timeout');
  }

  const sockets = new Set<Socket>();

  const track = (socket: Socket) => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
  };

  const handleConnection = (clientSocket: Socket) => {
    const upstreamSocket = new Socket({ allowHalfOpen: true });
    let routed = false;
    let loggedFirstChunk = false;
    const preface = Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n');
    let matched = 0;
    let prefacePossible = true;
    let pending = Buffer.alloc(0);
    let handled = false;
    const deadline =
      prefaceTimeout === 0
        ? undefined
        : setTimeout(() => {
            clientSocket.destroy();
            upstreamSocket.destroy();
          }, prefaceTimeout);

    clientSocket.once('close', () => clearTimeout(deadline));

    const destroyBoth = () => {
      clientSocket.destroy();
      upstreamSocket.destroy();
    };

    clientSocket.on('data', (chunk: Buffer) => {
      if (policy && !routed) {
        if (handled) {
          return;
        }

        pending = Buffer.concat([pending, chunk]);
        const prefix = pending.subarray(
          0,
          Math.min(preface.length, pending.length),
        );

        if (preface.subarray(0, prefix.length).equals(prefix)) {
          if (pending.length < preface.length) {
            return;
          }

          chunk = pending;
          pending = Buffer.alloc(0);
        } else {
          if (pending.length > 8192) {
            destroyBoth();

            return;
          }

          const end = pending.indexOf('\r\n\r\n');

          if (end < 0) {
            return;
          }

          handled = true;
          clearTimeout(deadline);
          const line = pending
            .subarray(0, end)
            .toString('latin1')
            .split('\r\n', 1)[0];
          const health =
            line === 'GET /health/live HTTP/1.1' ||
            line === 'HEAD /health/live HTTP/1.1';

          clientSocket.end(
            health
              ? 'HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n'
              : 'HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n',
          );

          return;
        }
      }

      if (prefacePossible && matched < preface.length) {
        for (const byte of chunk) {
          if (byte !== preface[matched]) {
            prefacePossible = false;
            break;
          }

          if (++matched === preface.length) {
            clearTimeout(deadline);
            break;
          }
        }
      }

      if (routed) {
        return;
      }

      if (!loggedFirstChunk) {
        loggedFirstChunk = true;
        logIncomingProbe(clientSocket, chunk);
      }

      if (
        tryHandleHealthProbe(clientSocket, chunk) ||
        tryHandleInfoRequest(clientSocket, chunk) ||
        tryHandleInfoOptionsRequest(clientSocket, chunk) ||
        tryHandleGossipRequest(clientSocket, chunk) ||
        tryHandleStatsRequest(clientSocket, chunk, stats) ||
        tryHandleMetricsRequest(clientSocket, chunk, stats) ||
        tryHandlePingRequest(clientSocket, chunk)
      ) {
        return;
      }

      routed = true;
      track(upstreamSocket);
      // Keep the first chunk in order and stop reading until it is accepted.
      clientSocket.pause();
      upstreamSocket.connect(
        internalEndpoint.port,
        internalEndpoint.host,
        () => {
          if (clientSocket.destroyed || upstreamSocket.destroyed) {
            destroyBoth();

            return;
          }

          upstreamSocket.pipe(clientSocket);
          const ready = upstreamSocket.write(chunk);

          const forward = () => {
            if (!clientSocket.destroyed && !upstreamSocket.destroyed) {
              clientSocket.pipe(upstreamSocket);
            }
          };

          if (ready) {
            forward();
          } else {
            upstreamSocket.once('drain', forward);
          }
        },
      );
    });

    clientSocket.on('end', () => {
      if (!routed) {
        clientSocket.end();
      }
    });
    clientSocket.on('close', () => {
      if (!clientSocket.readableEnded) {
        upstreamSocket.destroy();
      }
    });
    upstreamSocket.on('close', () => {
      if (!upstreamSocket.readableEnded) {
        clientSocket.destroy();
      }
    });
    clientSocket.on('error', (error) => {
      logProbeSocketError('Probe proxy client error', error);
      destroyBoth();
    });
    upstreamSocket.on('error', (error) => {
      logProbeSocketError('Probe proxy upstream error', error);
      destroyBoth();
    });
  };

  const server = tls
    ? createTlsServer({ allowHalfOpen: true, ...tls }, handleConnection)
    : createServer({ allowHalfOpen: true }, handleConnection);

  server.maxConnections = maxConnections;
  server.prependListener('connection', track);
  server.on('tlsClientError', (_error: Error, socket: Socket) => {
    socket.destroy();
  });

  const errorState: { failed: boolean; shutdown?: () => void } = {
    failed: false,
  };

  proxyErrors.set(server, errorState);
  server.on('error', () => {
    errorState.failed = true;
    process.exitCode = 1;

    try {
      appLogger.error('Probe proxy server error');
    } catch {
      /* best effort */
    }

    errorState.shutdown?.();
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(publicEndpoint.port, publicEndpoint.host, () => {
      server.off('error', reject);
      resolve();
    });
  });

  proxySockets.set(server, sockets);

  return server;
}

function parseProxyPrefaceTimeout(value: string | undefined): number {
  if (value === undefined) {
    return 10000;
  }

  if (!/^(0|[1-9][0-9]*)$/.test(value)) {
    throw new Error('Invalid PROXY_PREFACE_TIMEOUT_MS');
  }

  const parsed = Number(value);

  if (!Number.isSafeInteger(parsed) || parsed > 2147483647) {
    throw new Error('Invalid PROXY_PREFACE_TIMEOUT_MS');
  }

  return parsed;
}

function parseProxyMaxConnections(value: string | undefined): number {
  if (value === undefined) {
    return 1024;
  }

  if (!/^[1-9][0-9]*$/.test(value)) {
    throw new Error('Invalid PROXY_MAX_CONNECTIONS');
  }

  const parsed = Number(value);

  if (!Number.isSafeInteger(parsed) || parsed > 100000) {
    throw new Error('Invalid PROXY_MAX_CONNECTIONS');
  }

  return parsed;
}

function logProbeSocketError(message: string, error: Error): void {
  if (isBenignSocketCloseError(error)) {
    appLogger.debug({ err: error }, message);

    return;
  }

  appLogger.warn({ err: error }, message);
}

function isBenignSocketCloseError(error: Error & { code?: string }): boolean {
  return (
    error.code === 'ERR_SOCKET_CLOSED' ||
    error.code === 'EPIPE' ||
    error.code === 'ECONNRESET'
  );
}

export function logIncomingProbe(clientSocket: Socket, chunk: Buffer): void {
  const remoteAddress = `${clientSocket.remoteAddress ?? 'unknown'}:${clientSocket.remotePort ?? 0}`;
  const requestLine = chunk.toString('utf8').split('\r\n', 1)[0] ?? '';
  const knownHttpPath = getKnownHttpPath(requestLine);

  if (knownHttpPath) {
    logHotPath(`HTTP ${knownHttpPath}`, {
      summary: `from ${remoteAddress}`,
      trace: {
        remoteAddress,
        bytes: chunk.length,
      },
    });

    return;
  }

  if (isHttp1RequestLine(requestLine)) {
    const method = requestLine.split(' ', 1)[0];

    appLogger.info(
      {
        event: 'incoming_request',
        requestLabel: 'HTTP unhandled',
        summary: `${method} [target omitted] from ${remoteAddress}`,
      },
      'HTTP unhandled request',
    );
    appLogger.trace(
      {
        event: 'incoming_request',
        requestLabel: 'HTTP unhandled',
        trace: {
          remoteAddress,
          method,
          bytes: chunk.length,
        },
      },
      'HTTP unhandled request full details',
    );

    return;
  }

  const protocolGuess = guessProtocol(chunk);

  appLogger.info(
    {
      event: 'probe_request',
      remoteAddress,
      protocolGuess,
    },
    'Probe proxy received unknown request',
  );
  appLogger.trace(
    {
      event: 'probe_request',
      remoteAddress,
      protocolGuess,
      bytes: chunk.length,
    },
    'Probe proxy request details',
  );
}

function guessProtocol(chunk: Buffer): string {
  const preview = chunk.subarray(0, 24).toString('utf8');

  if (preview.startsWith('PRI * HTTP/2.0')) {
    return 'http2-prior-knowledge';
  }

  if (/^(GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS) /.test(preview)) {
    return 'http1';
  }

  return 'unknown';
}

function getKnownHttpPath(requestLine: string): string | undefined {
  if (requestLine.startsWith('HEAD /health/live HTTP/1.1')) {
    return 'HEAD /health/live';
  }

  if (requestLine.startsWith('GET /health/live HTTP/1.1')) {
    return 'GET /health/live';
  }

  if (requestLine.startsWith('GET /info HTTP/1.1')) {
    return 'GET /info';
  }

  if (requestLine.startsWith('GET /info/options HTTP/1.1')) {
    return 'GET /info/options';
  }

  if (requestLine.startsWith('GET /gossip HTTP/1.1')) {
    return 'GET /gossip';
  }

  if (requestLine.startsWith('GET /stats HTTP/1.1')) {
    return 'GET /stats';
  }

  if (requestLine.startsWith('GET /metrics HTTP/1.1')) {
    return 'GET /metrics';
  }

  if (requestLine.startsWith('GET /ping HTTP/1.1')) {
    return 'GET /ping';
  }

  return undefined;
}

function isHttp1RequestLine(requestLine: string): boolean {
  return /^(GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS) .+ HTTP\/1\.[01]$/.test(
    requestLine,
  );
}

function tryHandleHealthProbe(clientSocket: Socket, chunk: Buffer): boolean {
  const requestLine = chunk.subarray(0, 64).toString('utf8');

  if (
    requestLine.startsWith('HEAD /health/live HTTP/1.1') ||
    requestLine.startsWith('GET /health/live HTTP/1.1')
  ) {
    writeHttpResponse(
      clientSocket,
      'HEAD /health/live',
      204,
      'No Content',
      'text/plain; charset=utf-8',
      '',
    );

    return true;
  }

  return false;
}

function tryHandleInfoRequest(clientSocket: Socket, chunk: Buffer): boolean {
  const requestLine = chunk.subarray(0, 64).toString('utf8');

  if (!requestLine.startsWith('GET /info HTTP/1.1')) {
    return false;
  }

  const body = createInfoResponseBody();

  writeHttpResponse(
    clientSocket,
    'GET /info',
    200,
    'OK',
    'application/json; charset=utf-8',
    body,
  );

  return true;
}

function tryHandleInfoOptionsRequest(
  clientSocket: Socket,
  chunk: Buffer,
): boolean {
  const requestLine = chunk.subarray(0, 64).toString('utf8');

  if (!requestLine.startsWith('GET /info/options HTTP/1.1')) {
    return false;
  }

  const body = createInfoOptionsResponseBody();

  writeHttpResponse(
    clientSocket,
    'GET /info/options',
    200,
    'OK',
    'application/json; charset=utf-8',
    body,
  );

  return true;
}

function tryHandleGossipRequest(clientSocket: Socket, chunk: Buffer): boolean {
  const requestLine = chunk.subarray(0, 64).toString('utf8');

  if (!requestLine.startsWith('GET /gossip HTTP/1.1')) {
    return false;
  }

  const body = createHttpGossipResponseBody();

  writeHttpResponse(
    clientSocket,
    'GET /gossip',
    200,
    'OK',
    'application/json; charset=utf-8',
    body,
  );

  return true;
}

function tryHandleStatsRequest(
  clientSocket: Socket,
  chunk: Buffer,
  stats: AdapterStatsService,
): boolean {
  const requestLine = chunk.subarray(0, 64).toString('utf8');

  if (!requestLine.startsWith('GET /stats HTTP/1.1')) {
    return false;
  }

  void stats
    .createHttpStatsResponseBody()
    .then((body) => {
      writeHttpResponse(
        clientSocket,
        'GET /stats',
        200,
        'OK',
        'application/json; charset=utf-8',
        body,
      );
    })
    .catch((error: unknown) => {
      appLogger.warn({ err: error }, 'Failed to build /stats response');
      writeHttpResponse(
        clientSocket,
        'GET /stats',
        500,
        'Internal Server Error',
        'text/plain; charset=utf-8',
        'stats unavailable',
      );
    });

  return true;
}

function tryHandleMetricsRequest(
  clientSocket: Socket,
  chunk: Buffer,
  stats: AdapterStatsService,
): boolean {
  const requestLine = chunk.subarray(0, 64).toString('utf8');

  if (!requestLine.startsWith('GET /metrics HTTP/1.1')) {
    return false;
  }

  void stats
    .createPrometheusMetrics()
    .then((body) => {
      writeHttpResponse(
        clientSocket,
        'GET /metrics',
        200,
        'OK',
        'text/plain; version=0.0.4; charset=utf-8',
        body,
      );
    })
    .catch((error: unknown) => {
      appLogger.warn({ err: error }, 'Failed to build /metrics response');
      writeHttpResponse(
        clientSocket,
        'GET /metrics',
        500,
        'Internal Server Error',
        'text/plain; charset=utf-8',
        'metrics unavailable',
      );
    });

  return true;
}

function tryHandlePingRequest(clientSocket: Socket, chunk: Buffer): boolean {
  const requestText = chunk.toString('utf8');
  const requestLine = requestText.split('\r\n', 1)[0] ?? '';

  if (!requestLine.startsWith('GET /ping HTTP/1.1')) {
    return false;
  }

  const acceptHeader = requestText.match(/^accept:\s*(.+)$/im)?.[1]?.trim();
  const response = createPingHttpResponse(acceptHeader);

  writeHttpResponse(
    clientSocket,
    'GET /ping',
    200,
    'OK',
    response.contentType,
    response.body,
  );

  return true;
}

function writeHttpResponse(
  clientSocket: Socket,
  path: string,
  statusCode: number,
  statusText: string,
  contentType: string,
  body: string,
): void {
  const contentLength = Buffer.byteLength(body, 'utf8');

  appLogger.debug(
    {
      event: 'http_response',
      path,
      statusCode,
      bytes: contentLength,
    },
    'HTTP response sent',
  );
  clientSocket.write(
    [
      `HTTP/1.1 ${statusCode} ${statusText}`,
      `Content-Type: ${contentType}`,
      `Content-Length: ${contentLength}`,
      'Connection: keep-alive',
      '',
      body,
    ].join('\r\n'),
  );
}

function createPingHttpResponse(acceptHeader?: string): {
  body: string;
  contentType: string;
} {
  if (acceptsMediaType(acceptHeader, 'text/plain')) {
    return {
      body: 'Text: Ping request successfully handled',
      contentType: 'text/plain; charset=utf-8',
    };
  }

  if (acceptsMediaType(acceptHeader, 'application/xml')) {
    return {
      body: [
        '<?xml version="1.0" encoding="utf-8"?>',
        '<TextMessage xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:xsd="http://www.w3.org/2001/XMLSchema">',
        '  <Text>Ping request successfully handled</Text>',
        '</TextMessage>',
      ].join(''),
      contentType: 'application/xml; charset=utf-8',
    };
  }

  if (acceptsMediaType(acceptHeader, 'text/xml')) {
    return {
      body: [
        '<?xml version="1.0" encoding="utf-8"?>',
        '<TextMessage xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:xsd="http://www.w3.org/2001/XMLSchema">',
        '  <Text>Ping request successfully handled</Text>',
        '</TextMessage>',
      ].join(''),
      contentType: 'text/xml; charset=utf-8',
    };
  }

  return {
    body: JSON.stringify({
      text: 'Ping request successfully handled',
      label: 'Http',
    }),
    contentType: 'application/json; charset=utf-8',
  };
}

function acceptsMediaType(
  acceptHeader: string | undefined,
  mediaType: string,
): boolean {
  if (!acceptHeader) {
    return false;
  }

  const normalizedAcceptHeader = acceptHeader.toLowerCase();
  const normalizedMediaType = mediaType.toLowerCase();

  if (
    normalizedAcceptHeader.includes('*/*') &&
    normalizedMediaType === 'application/json'
  ) {
    return true;
  }

  return normalizedAcceptHeader
    .split(',')
    .map((value) => value.split(';', 1)[0]?.trim())
    .includes(normalizedMediaType);
}
