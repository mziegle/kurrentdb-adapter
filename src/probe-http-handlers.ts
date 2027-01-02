import { Socket } from 'node:net';
import {
  createInfoResponseBody,
  createInfoOptionsResponseBody,
  createHttpGossipResponseBody,
} from './stub-utils';
import { logHotPath } from './shared/debug-log';
import { AdapterStatsService } from './operations/adapter-stats.service';
import { appLogger } from './shared/logger';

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

export function tryHandleHealthProbe(
  clientSocket: Socket,
  chunk: Buffer,
): boolean {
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

export function tryHandleInfoRequest(
  clientSocket: Socket,
  chunk: Buffer,
): boolean {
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

export function tryHandleInfoOptionsRequest(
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

export function tryHandleGossipRequest(
  clientSocket: Socket,
  chunk: Buffer,
): boolean {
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

export function tryHandleStatsRequest(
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

export function tryHandleMetricsRequest(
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

// The SDK falls back to HTTP when discovery omits PersistentSubscriptions.List.
export function tryRejectSubscriptionList(
  clientSocket: Socket,
  chunk: Buffer,
): boolean {
  const requestLine = chunk.toString('utf8').split('\r\n', 1)[0];

  if (!requestLine.startsWith('GET /subscriptions HTTP/1.1')) {
    return false;
  }

  writeHttpResponse(
    clientSocket,
    'GET /subscriptions',
    501,
    'Not Implemented',
    'text/plain',
    'Persistent subscriptions are not supported',
  );

  return true;
}

export function tryHandlePingRequest(
  clientSocket: Socket,
  chunk: Buffer,
): boolean {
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
