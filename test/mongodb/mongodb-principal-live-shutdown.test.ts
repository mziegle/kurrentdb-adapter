import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { Metadata } from '@grpc/grpc-js';
import { Collection, MongoClient } from 'mongodb';
import { scryptSync } from 'node:crypto';
import { GenericContainer, Wait } from 'testcontainers';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';

void test(
  'shutdown keeps the real client open while a principal read is live',
  { timeout: 120000 },
  async () => {
    const container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    const previous = {
      uri: process.env.MONGODB_URI,
      db: process.env.MONGODB_DATABASE,
      exitCode: process.exitCode,
    };
    const original = Object.getOwnPropertyDescriptor(
      Collection.prototype,
      'findOne',
    )!.value as typeof Collection.prototype.findOne;
    let release!: () => void;
    let reached!: () => void;
    let client: MongoClient | undefined;
    let pending: Promise<unknown> | undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const entered = new Promise<void>((resolve) => {
      reached = resolve;
    });

    try {
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0, init.output);
      process.env.MONGODB_URI = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;
      process.env.MONGODB_DATABASE = 'principal_live';
      const backend = new MongoEventStoreService();

      await backend.onModuleInit();
      client = backend['infrastructure'].getClient();
      const salt = Buffer.alloc(16, 5);

      await client
        .db('principal_live')
        .collection<{
          _id: string;
          password_salt: Buffer;
          password_hash: Buffer;
          disabled: boolean;
          groups: string[];
        }>('adapter_auth_users')
        .insertOne({
          _id: 'alice',
          password_salt: salt,
          password_hash: scryptSync('secret', salt, 64),
          disabled: false,
          groups: [],
        });

      Collection.prototype.findOne = async function (...args) {
        const result: unknown = await (Reflect.apply(
          original,
          this,
          args,
        ) as Promise<unknown>);

        if (this.collectionName === 'adapter_auth_users') {
          reached();
          await gate;
        }

        return result;
      };

      const metadata = new Metadata();

      metadata.set(
        'authorization',
        `Basic ${Buffer.from('alice:secret').toString('base64')}`,
      );
      pending = backend
        .readAuthenticated(
          {
            options: {
              stream: {
                streamIdentifier: { streamName: Buffer.from('victim') },
              },
              count: 1,
            },
          } as unknown as Parameters<
            MongoEventStoreService['readAuthenticated']
          >[0],
          metadata,
        )
        .then(
          () => null,
          (error: unknown) => error,
        );
      await entered;
      await backend.onModuleDestroy();
      assert.equal(process.exitCode, 1);
      const observedClient = client as unknown as {
        topology?: { isConnected(): boolean };
      };

      assert.equal(observedClient.topology?.isConnected(), true);
      release();
      await pending;

      for (let i = 0; i < 100 && observedClient.topology?.isConnected(); i++) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }

      assert.equal(
        observedClient.topology?.isConnected() ?? false,
        false,
        'confirmed late cleanup should close the client',
      );
    } finally {
      release();
      await pending;
      Collection.prototype.findOne = original;
      await client?.close();
      process.exitCode = previous.exitCode;

      if (previous.uri === undefined) {
        delete process.env.MONGODB_URI;
      } else {
        process.env.MONGODB_URI = previous.uri;
      }

      if (previous.db === undefined) {
        delete process.env.MONGODB_DATABASE;
      } else {
        process.env.MONGODB_DATABASE = previous.db;
      }

      await container.stop();
    }
  },
);
