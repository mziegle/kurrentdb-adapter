// Test-only, loopback-only process. Never use as a public server.
import 'reflect-metadata';
import 'ts-node/register';
import { NestFactory } from '@nestjs/core';
import { Transport } from '@nestjs/microservices';
import * as grpc from '@grpc/grpc-js';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { createRequire } from 'node:module';
import { createServer } from 'node:net';

async function main() {
  const load = createRequire(import.meta.url);
  const { AppModule } = /** @type {typeof import('../src/app.module')} */ (
    load('../src/app.module')
  );
  const { internalGrpcChannelOptions } = /** @type {typeof import('../src/security-bootstrap')} */ (
    load('../src/security-bootstrap')
  );
  const { AdapterStatsService } = /** @type {typeof import('../src/operations/adapter-stats.service')} */ (
    load('../src/operations/adapter-stats.service')
  );
  const { startProbeProxy, shutdownProbeProxy } = /** @type {typeof import('../src/main')} */ (
    load('../src/main')
  );

  if (
    process.env.SECURITY_DISPOSABLE !== 'yes' ||
    process.env.EXPERIMENTAL_READ_AUTH !== 'true' ||
    process.env.EXPERIMENTAL_WRITE_AUTH !== 'true' ||
    !/^127\.0\.0\.1:\d+$/.test(process.env.GRPC_URL || '')
  ) {
    throw new Error('test server requires disposable loopback');
  }

  const backend = process.env.EVENT_STORE_BACKEND;
  const validPostgres = backend === 'postgres' &&
    process.env.EXPERIMENTAL_USER_MANAGEMENT === 'true';
  const validMongo = backend === 'mongodb' &&
    process.env.EXPERIMENTAL_USER_MANAGEMENT === 'false' &&
    /** @type {typeof import('../src/mongodb/mongodb-test-write-auth')} */ (
      load('../src/mongodb/mongodb-test-write-auth')
    ).mongoTestWriteAuthEnabled();

  if (!validPostgres && !validMongo) {
    throw new Error('test server requires complete security bundle');
  }

  const dir = join(process.cwd(), 'proto/Grpc');
  const names = [
    'gossip',
    'monitoring',
    'operations',
    'persistent',
    'streams',
    'serverfeatures',
    'users',
  ];
  const packages = [
    'gossip',
    'monitoring',
    'operations',
    'persistent_subscriptions',
    'streams',
    'server_features',
    'users',
  ].map((x) => `event_store.client.${x}`);
  // The internal server retains the gateway, including for direct loopback clients.
  let internalUrl = process.env.INTERNAL_GRPC_URL;

  if (internalUrl !== undefined && !/^127\.0\.0\.1:[1-9]\d*$/.test(internalUrl)) {
    throw new Error('test server requires a loopback internal endpoint');
  }

  if (!internalUrl) {
    const reservation = createServer();

    await new Promise((resolve, reject) => {
      reservation.once('error', reject);
      reservation.listen(0, '127.0.0.1', resolve);
    });
    const address = reservation.address();

    if (!address || typeof address === 'string') {
      throw new Error('test server failed to reserve a TCP port');
    }

    const internalPort = address.port;

    await new Promise((resolve, reject) => reservation.close((e) => e ? reject(e) : resolve()));
    internalUrl = `127.0.0.1:${internalPort}`;
  }

  const app = await NestFactory.createMicroservice(AppModule, {
    logger: false,
    transport: Transport.GRPC,
    options: {
      url: internalUrl,
      package: packages,
      protoPath: names.map((n) => join(dir, `${n}.proto`)),
      loader: { includeDirs: [dir] },
      channelOptions: internalGrpcChannelOptions(true),
      credentials: grpc.ServerCredentials.createInsecure(),
    },
  });

  await app.listen();
  let proxy;

  try {
    proxy = await startProbeProxy(process.env.GRPC_URL, internalUrl, app.get(AdapterStatsService), {
      key: readFileSync(process.env.GRPC_TLS_KEY_FILE),
      cert: readFileSync(process.env.GRPC_TLS_CERT_FILE),
      ALPNProtocols: ['h2', 'http/1.1'],
    }, 'experimental-fail-closed');
  } catch (error) {
    await app.close();
    throw error;
  }

  process.on('SIGTERM', () => {
    void shutdownProbeProxy(proxy).then(() => app.close()).then(() => process.exit(0));
  });
  console.log('READY');
}

main().catch((e) => {
  console.error(
    'Test adapter startup failed:',
    e instanceof Error ? e.message : e,
  );
  process.exitCode = 2;
});
