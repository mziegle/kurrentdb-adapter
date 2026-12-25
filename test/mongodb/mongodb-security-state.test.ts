import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as net from 'node:net';
import { GenericContainer, Wait } from 'testcontainers';
import { NestFactory } from '@nestjs/core';
import { INestMicroservice } from '@nestjs/common';
import { Transport } from '@nestjs/microservices';
import { KurrentDBClient, jsonEvent } from '@kurrent/kurrentdb-client';
import { ClientSession, MongoServerError } from 'mongodb';
import { AppModule } from '../../src/app.module';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { MongoSecurityState } from '../../src/mongodb/mongodb-security-state';

void test(
  'membership and settings changes invalidate stale authorization snapshots',
  { timeout: 120000 },
  async () => {
    const container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    const old = { ...process.env };
    let app: INestMicroservice | undefined;
    let sdk: KurrentDBClient | undefined;
    let session: ClientSession | undefined;

    try {
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0, init.output);
      Object.assign(process.env, {
        NODE_ENV: 'test',
        MONGODB_TEST_WRITE_FENCE: 'true',
        EVENT_STORE_BACKEND: 'mongodb',
        MONGODB_URI: `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`,
        MONGODB_DATABASE: 'security_state',
      });
      const port = await new Promise<number>((resolve, reject) => {
        const s = net.createServer();

        s.on('error', reject);
        s.listen(0, '127.0.0.1', () => {
          const address = s.address();

          assert.ok(address && typeof address !== 'string');
          const p = address.port;

          s.close(() => resolve(p));
        });
      });

      app = await NestFactory.createMicroservice(AppModule, {
        logger: false,
        transport: Transport.GRPC,
        options: {
          url: `127.0.0.1:${port}`,
          package: [
            'event_store.client.streams',
            'event_store.client.server_features',
          ],
          protoPath: [
            'proto/Grpc/streams.proto',
            'proto/Grpc/serverfeatures.proto',
          ],
          loader: { includeDirs: ['proto/Grpc'] },
        },
      });
      await app.listen();
      sdk = KurrentDBClient.connectionString(
        `kurrentdb://127.0.0.1:${port}?tls=false`,
      );
      const client = app
        .get<MongoEventStoreService>(EVENT_STORE_BACKEND)
        ['infrastructure'].getClient();
      const db = client.db('security_state');
      const security = new MongoSecurityState(client, 'security_state');

      delete process.env.MONGODB_TEST_WRITE_FENCE;
      await assert.rejects(security.setGroups('alice', []), /disabled/);
      process.env.MONGODB_TEST_WRITE_FENCE = 'true';
      await assert.rejects(security.setGroups('missing', []), /not found/);
      assert.equal(
        await db
          .collection<{ _id: string }>('authorization_global_fence')
          .findOne({ _id: 'security' }),
        null,
        'failed changes roll back the fence',
      );
      await assert.rejects(
        security.setGroups('alice', [42] as unknown as string[]),
        /Invalid membership/,
      );
      await db
        .collection<{ _id: string; groups: string[] }>('adapter_auth_users')
        .insertOne({ _id: 'alice', groups: ['writers'] });
      await sdk.appendToStream(
        'target',
        jsonEvent({ type: 'created', data: {} }),
      );
      session = client.startSession();
      session.startTransaction({ readConcern: { level: 'snapshot' } });
      assert.deepEqual(
        (
          await db
            .collection<{ _id: string; groups: string[] }>('adapter_auth_users')
            .findOne({ _id: 'alice' }, { session })
        )?.groups,
        ['writers'],
      );
      await security.setGroups('alice', []);
      await assert.rejects(
        security.touchAuthorizationFence(session),
        (error: unknown) =>
          error instanceof MongoServerError &&
          error.hasErrorLabel('TransientTransactionError'),
      );
      await session.endSession();
      session = client.startSession();
      session.startTransaction({ readConcern: { level: 'snapshot' } });
      assert.deepEqual(
        (
          await db
            .collection<{ _id: string; groups: string[] }>('adapter_auth_users')
            .findOne({ _id: 'alice' }, { session })
        )?.groups,
        [],
      );
      await sdk.appendToStream(
        '$settings',
        jsonEvent({
          type: '$settings',
          data: { $userStreamAcl: { $w: '$admins' } },
        }),
      );
      await assert.rejects(
        security.touchAuthorizationFence(session),
        (error: unknown) =>
          error instanceof MongoServerError &&
          error.hasErrorLabel('TransientTransactionError'),
      );
    } finally {
      await session?.endSession();
      await sdk?.dispose();
      await app?.close();
      await container.stop();
      process.env = old;
    }
  },
);
