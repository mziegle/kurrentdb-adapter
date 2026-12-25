import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as net from 'node:net';
import { GenericContainer, Wait } from 'testcontainers';
import { NestFactory } from '@nestjs/core';
import { INestMicroservice } from '@nestjs/common';
import { Transport } from '@nestjs/microservices';
import { KurrentDBClient, jsonEvent } from '@kurrent/kurrentdb-client';
import { ClientSession, MongoServerError, Binary } from 'mongodb';
import { AppModule } from '../../src/app.module';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';

void test(
  'parent and ACL metadata writes share a transactional fence against a stale snapshot',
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
        EVENT_STORE_BACKEND: 'mongodb',
        MONGODB_URI: `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`,
        MONGODB_DATABASE: 'write_fence',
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
      const backend = app.get<MongoEventStoreService>(EVENT_STORE_BACKEND);
      const client = backend['infrastructure'].getClient();
      const db = client.db('write_fence');

      delete process.env.MONGODB_TEST_WRITE_FENCE;
      await sdk.appendToStream(
        'default-mode',
        jsonEvent({ type: 'created', data: {} }),
      );
      const fences = db.collection<{ _id: string; epoch: number }>(
        'authorization_fences',
      );

      assert.equal(
        await fences.findOne({ _id: 'default-mode' }),
        null,
        'default writes must not create authorization fences',
      );
      process.env.NODE_ENV = 'test';
      process.env.MONGODB_TEST_WRITE_FENCE = 'true';
      await sdk.appendToStream(
        'victim',
        jsonEvent({ type: 'created', data: {} }),
      );
      const first = await fences.findOne({ _id: 'victim' });

      assert.ok(first, 'parent append must create a fence');
      await sdk.appendToStream(
        '$$victim',
        jsonEvent({ type: '$metadata', data: { $acl: { $w: 'writers' } } }),
      );
      const granted = await fences.findOne({ _id: 'victim' });

      assert.notDeepEqual(
        granted,
        first,
        'metadata append must change the parent fence',
      );
      session = client.startSession();
      session.startTransaction({ readConcern: { level: 'snapshot' } });
      const snapshot = await db
        .collection<{ streamName: string; revision: number; data: Binary }>(
          'stream_events',
        )
        .findOne(
          { streamName: '$$victim' },
          { session, sort: { revision: -1 } },
        );

      assert.ok(snapshot);
      assert.match(snapshot.data.buffer.toString(), /writers/);
      await sdk.appendToStream(
        '$$victim',
        jsonEvent({ type: '$metadata', data: { $acl: { $w: '$admins' } } }),
      );
      await assert.rejects(
        fences.updateOne(
          { _id: 'victim' },
          { $inc: { epoch: 1 } },
          { session },
        ),
        (error: unknown) =>
          error instanceof MongoServerError &&
          error.hasErrorLabel('TransientTransactionError'),
      );
      await session.abortTransaction();
      const revoked = await fences.findOne({ _id: 'victim' });

      assert.notDeepEqual(revoked, granted);
      const latest = await db
        .collection<{ streamName: string; revision: number; data: Binary }>(
          'stream_events',
        )
        .findOne({ streamName: '$$victim' }, { sort: { revision: -1 } });

      assert.ok(latest);
      assert.match(latest.data.buffer.toString(), /\$admins/);
      await sdk.appendToStream(
        'victim',
        jsonEvent({ type: 'after', data: {} }),
      );
      assert.notDeepEqual(
        await fences.findOne({ _id: 'victim' }),
        revoked,
        'subsequent parent append must change the same fence',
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
