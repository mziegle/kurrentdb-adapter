import { NestFactory } from '@nestjs/core';
import { INestMicroservice } from '@nestjs/common';
import { ServerInterceptor } from '@grpc/grpc-js';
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
  logIncomingProbe,
  tryHandleHealthProbe,
  tryHandleInfoRequest,
  tryHandleInfoOptionsRequest,
  tryHandleGossipRequest,
  tryHandleStatsRequest,
  tryHandleMetricsRequest,
  tryHandlePingRequest,
  tryRejectSubscriptionList,
} from './probe-http-handlers';
export { logIncomingProbe } from './probe-http-handlers';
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

export async function bootstrap() {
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

  return startServerRuntime({
    createApp: (options) =>
      NestFactory.createMicroservice<MicroserviceOptions>(AppModule, options),
    channelOptions: internalGrpcChannelOptions(false),
  });
}

// Explicit dependency injection for separate programs; the deployed entrypoint
// above always supplies production options after its unconditional preflight.
export async function startServerRuntime(options: {
  createApp: (options: MicroserviceOptions) => Promise<INestMicroservice>;
  channelOptions: { interceptors?: ServerInterceptor[] };
  configureApp?: (app: INestMicroservice) => void;
  proxyPolicy?: 'experimental-fail-closed';
}) {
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

  const app = await options.createApp({
    transport: Transport.GRPC,
    options: {
      maxReceiveMessageLength,
      channelOptions: options.channelOptions,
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
  });

  options.configureApp?.(app);
  await app.listen();

  const stats = app.get(AdapterStatsService);
  const proxyServer = await startProbeProxy(
    grpcUrl,
    internalGrpcUrl,
    stats,
    tls,
    options.proxyPolicy,
  );

  const unregisterShutdown = registerProxyShutdown(proxyServer, app);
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

  return { app, proxyServer, unregisterShutdown };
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

    const matchPreface = (chunk: Buffer) => {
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

      matchPreface(chunk);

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
        tryRejectSubscriptionList(clientSocket, chunk) ||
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
