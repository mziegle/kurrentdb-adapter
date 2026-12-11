import { AddressInfo, connect, Server, Socket } from 'node:net';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { get as httpsGet } from 'node:https';
import { tmpdir } from 'node:os';
import { connect as tlsConnect } from 'node:tls';
import { once } from 'node:events';
import { join } from 'node:path';
import { INestMicroservice } from '@nestjs/common';
import { Transport } from '@nestjs/microservices';
import { Test } from '@nestjs/testing';
import {
  AllStreamResolvedEvent,
  END,
  START,
  KurrentDBClient,
  jsonEvent,
  streamNameFilter,
} from '@kurrent/kurrentdb-client';
import { GenericContainer, StartedTestContainer, Wait } from 'testcontainers';
import { AppModule } from '../src/app.module';
import { shutdownProbeProxy, startProbeProxy } from '../src/main';
import { AdapterStatsService } from '../src/operations/adapter-stats.service';
import { getFreePort } from './util/get-free-port';
import { loadProbeTls } from '../src/probe-tls';

// Importing main normally starts a second application. Keep its bootstrap pending;
// the real proxy function and the test's real AppModule are otherwise untouched.
jest.mock('@nestjs/core', () => {
  const actual =
    jest.requireActual<typeof import('@nestjs/core')>('@nestjs/core');

  return {
    ...actual,
    NestFactory: { createMicroservice: () => new Promise(() => {}) },
  };
});

async function bounded<T>(
  promise: Promise<T>,
  ms: number,
  label: string,
): Promise<T> {
  let timer: NodeJS.Timeout | undefined;

  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`${label} timed out`)), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

describe('official live subscription through the limited probe proxy', () => {
  jest.setTimeout(120000);
  const previous = { ...process.env };
  let mongo: StartedTestContainer;
  let app: INestMicroservice;
  let proxy: Server;
  let internalPort: number;
  let client: KurrentDBClient;
  const sockets = new Set<Socket>();

  async function startApp() {
    const fixture = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();

    internalPort = await getFreePort();

    app = fixture.createNestMicroservice({
      transport: Transport.GRPC,
      options: {
        package: [
          'event_store.client.streams',
          'event_store.client.server_features',
        ],
        protoPath: [
          join(__dirname, '../proto/Grpc/streams.proto'),
          join(__dirname, '../proto/Grpc/serverfeatures.proto'),
        ],
        loader: { includeDirs: [join(__dirname, '../proto/Grpc')] },
        url: `127.0.0.1:${internalPort}`,
      },
    });
    await app.listen();
  }

  async function startPlaintextProxy() {
    proxy = await startProbeProxy(
      '127.0.0.1:0',
      `127.0.0.1:${internalPort}`,
      app.get(AdapterStatsService),
    );
    proxy.on('connection', (socket) => {
      sockets.add(socket);
      socket.once('close', () => sockets.delete(socket));
    });
    const port = (proxy.address() as AddressInfo).port;

    client = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;
  }

  beforeAll(async () => {
    mongo = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    const init = await mongo.exec([
      'mongosh',
      '--quiet',
      '--eval',
      "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
    ]);

    if (init.exitCode !== 0) {
      throw new Error(init.output);
    }

    process.env.EVENT_STORE_BACKEND = 'mongodb';
    process.env.MONGODB_URI = `mongodb://${mongo.getHost()}:${mongo.getMappedPort(27017)}/?directConnection=true`;
    process.env.MONGODB_DATABASE = 'proxy_subscription';
    process.env.PROXY_MAX_CONNECTIONS = '8';
    process.env.PROXY_PREFACE_TIMEOUT_MS = '250';
    await startApp();
    await startPlaintextProxy();
  });

  afterAll(async () => {
    try {
      await client?.dispose();

      for (const socket of sockets) {
        socket.destroy();
      }

      if (proxy?.listening) {
        await bounded(
          new Promise<void>((resolve) => proxy.close(() => resolve())),
          5000,
          'proxy cleanup',
        );
      }

      await bounded(app?.close() ?? Promise.resolve(), 10000, 'app cleanup');
    } finally {
      await mongo?.stop();
      process.env = previous;
    }
  });

  it('resumes $all after an adapter restart over verified TLS and closes pending handshakes', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'adapter-tls-'));
    const certFile = join(directory, 'cert.pem');
    const keyFile = join(directory, 'key.pem');
    let secureProxy: Server | undefined;
    let secureClient: KurrentDBClient | undefined;
    let plaintextClient: KurrentDBClient | undefined;
    let pendingHandshake: Socket | undefined;

    try {
      const caFile = join(directory, 'ca.pem');
      const caKey = join(directory, 'ca-key.pem');
      const csr = join(directory, 'server.csr');
      const extensions = join(directory, 'server.ext');

      const openssl = (args: string[]) => {
        execFileSync('openssl', args, { stdio: 'ignore' });
      };

      openssl([
        'req',
        '-x509',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-days',
        '1',
        '-subj',
        '/CN=Adapter test CA',
        '-keyout',
        caKey,
        '-out',
        caFile,
      ]);
      openssl([
        'req',
        '-new',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-subj',
        '/CN=localhost',
        '-keyout',
        keyFile,
        '-out',
        csr,
      ]);
      // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Write the OpenSSL fixture under the test's temporary directory.
      writeFileSync(
        extensions,
        'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n',
      );
      openssl([
        'x509',
        '-req',
        '-in',
        csr,
        '-CA',
        caFile,
        '-CAkey',
        caKey,
        '-CAcreateserial',
        '-days',
        '1',
        '-extfile',
        extensions,
        '-out',
        certFile,
      ]);

      const tls = loadProbeTls({
        GRPC_TLS_CERT_FILE: certFile,
        GRPC_TLS_KEY_FILE: keyFile,
      });

      secureProxy = await startProbeProxy(
        '127.0.0.1:0',
        `127.0.0.1:${internalPort}`,
        app.get(AdapterStatsService),
        tls,
      );
      const port = (secureProxy.address() as AddressInfo).port;
      // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Read the generated CA from the test's temporary directory.
      const ca = readFileSync(caFile);
      const event = jsonEvent({ type: 'tls-smoke', data: {} });

      secureClient = KurrentDBClient.connectionString(
        `kurrentdb://localhost:${port}?tls=true&tlsCaFile=${caFile}`,
      );
      await bounded(
        secureClient.appendToStream('proxy-tls', event, { deadline: 3000 }),
        5000,
        'TLS append',
      );

      const received: string[] = [];

      for await (const { event: stored } of secureClient.readStream(
        'proxy-tls',
        {
          deadline: 3000,
        },
      )) {
        if (stored) {
          received.push(stored.id);
        }
      }

      expect(received).toEqual([event.id]);

      const health = () =>
        new Promise<number | undefined>((resolve, reject) => {
          httpsGet(
            {
              hostname: 'localhost',
              port,
              path: '/health/live',
              ca,
              agent: false,
            },
            (response) => {
              response.resume();
              resolve(response.statusCode);
            },
          ).once('error', reject);
        });

      await expect(bounded(health(), 3000, 'HTTPS health probe')).resolves.toBe(
        204,
      );

      const filter = streamNameFilter({ prefixes: ['proxy-tls'] });
      const initial = secureClient.subscribeToAll({
        fromPosition: START,
        filter,
      });
      const initialIterator = initial[Symbol.asyncIterator]() as AsyncIterator<
        AllStreamResolvedEvent,
        void
      >;
      const checkpoint = await (async () => {
        try {
          const first = await bounded(
            initialIterator.next(),
            5000,
            'initial TLS subscription',
          );

          expect(first.value?.event?.id).toBe(event.id);
          const position = first.value?.event?.position;

          if (!position) {
            throw new Error('Initial TLS event is missing its checkpoint');
          }

          return position;
        } finally {
          await initial.unsubscribe();
        }
      })();

      await secureClient.dispose();
      secureClient = undefined;
      await shutdownProbeProxy(secureProxy, 50);
      await client.dispose();
      await shutdownProbeProxy(proxy, 50);
      await app.close();
      await startApp();
      await startPlaintextProxy();

      secureProxy = await startProbeProxy(
        `127.0.0.1:${port}`,
        `127.0.0.1:${internalPort}`,
        app.get(AdapterStatsService),
        tls,
      );
      secureClient = KurrentDBClient.connectionString(
        `kurrentdb://localhost:${port}?tls=true&tlsCaFile=${caFile}`,
      );
      await expect(
        bounded(health(), 3000, 'HTTPS health probe after restart'),
      ).resolves.toBe(204);

      const backlog = jsonEvent({ type: 'tls-backlog', data: {} });
      const live = jsonEvent({ type: 'tls-live', data: {} });

      await secureClient.appendToStream('proxy-tls', backlog, {
        deadline: 3000,
      });
      const resumed = secureClient.subscribeToAll({
        fromPosition: checkpoint,
        filter,
      });

      try {
        const iterator = resumed[Symbol.asyncIterator]() as AsyncIterator<
          AllStreamResolvedEvent,
          void
        >;
        const first = await bounded(
          iterator.next(),
          5000,
          'resumed TLS backlog',
        );

        expect(first.value?.event?.id).toBe(backlog.id);
        await secureClient.appendToStream('proxy-tls', live, {
          deadline: 3000,
        });
        const second = await bounded(
          iterator.next(),
          5000,
          'resumed TLS live event',
        );

        expect(second.value?.event?.id).toBe(live.id);
      } finally {
        await resumed.unsubscribe();
      }

      const persisted: string[] = [];

      for await (const { event: stored } of secureClient.readStream(
        'proxy-tls',
        {
          deadline: 3000,
        },
      )) {
        if (stored) {
          persisted.push(stored.id);
        }
      }

      expect(persisted).toEqual([event.id, backlog.id, live.id]);

      const untrusted = tlsConnect({ host: 'localhost', port });

      try {
        await expect(
          bounded(once(untrusted, 'secureConnect'), 3000, 'untrusted TLS'),
        ).rejects.toMatchObject({ code: 'UNABLE_TO_VERIFY_LEAF_SIGNATURE' });
      } finally {
        untrusted.destroy();
      }

      plaintextClient = KurrentDBClient.connectionString`kurrentdb://localhost:${port}?tls=false`;
      const plaintext = plaintextClient.readStream('proxy-tls', {
        deadline: 1000,
      });

      await expect(plaintext[Symbol.asyncIterator]().next()).rejects.toThrow();

      pendingHandshake = connect(port, 'localhost');
      await once(pendingHandshake, 'connect');
      const closed = once(pendingHandshake, 'close');

      await shutdownProbeProxy(secureProxy, 50);
      await bounded(closed, 1000, 'pending TLS handshake shutdown');
    } finally {
      pendingHandshake?.destroy();
      await secureClient?.dispose();
      await plaintextClient?.dispose();

      if (secureProxy?.listening) {
        await shutdownProbeProxy(secureProxy, 50);
      }

      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('delivers after the preface deadline and close waits for an established session', async () => {
    const stream = 'proxy-live';

    await client.appendToStream(stream, jsonEvent({ type: 'seed', data: {} }));
    const subscription = client.subscribeToStream(stream, {
      fromRevision: END,
    });
    const caughtUp = once(subscription, 'caughtUp');
    const iterator = subscription[Symbol.asyncIterator]() as AsyncIterator<
      { event?: { id: string } },
      void
    >;
    let closed: Promise<void> | undefined;

    try {
      await bounded(caughtUp, 10000, 'subscription caught up');
      const established = [...sockets];

      expect(established.length).toBeGreaterThan(0);
      await new Promise((resolve) => setTimeout(resolve, 1000));
      expect(
        established.every((socket) => sockets.has(socket) && !socket.destroyed),
      ).toBe(true);
      const event = jsonEvent({ type: 'after-idle', data: { value: 42 } });

      await bounded(client.appendToStream(stream, event), 10000, 'append');
      const received = await bounded(iterator.next(), 10000, 'live event');

      expect(received.value?.event?.id).toBe(event.id);
      expect(sockets.size).toBeGreaterThan(0);
      closed = shutdownProbeProxy(proxy, 800);
      const state = await Promise.race([
        closed.then(() => 'closed'),
        new Promise<string>((resolve) =>
          setTimeout(() => resolve('waiting'), 500),
        ),
      ]);

      expect(state).toBe('waiting');
      await bounded(closed, 3000, 'bounded proxy shutdown');
      await bounded(
        Promise.all(
          established.map((socket) =>
            socket.destroyed ? Promise.resolve() : once(socket, 'close'),
          ),
        ),
        3000,
        'proxy sockets close',
      );
      expect(established.every((socket) => socket.destroyed)).toBe(true);
    } finally {
      await subscription.unsubscribe();
      await client.dispose();

      // Node's close is graceful: an established HTTP/2 connection may remain
      // open even after cancellation. Destroy only fixture-owned sockets.
      for (const socket of sockets) {
        socket.destroy();
      }

      if (closed) {
        await bounded(closed, 5000, 'proxy close after socket cleanup');
      }
    }
  });
});
