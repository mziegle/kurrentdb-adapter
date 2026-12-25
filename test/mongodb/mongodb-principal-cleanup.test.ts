import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { Metadata, status } from '@grpc/grpc-js';
import { Collection, MongoClient } from 'mongodb';
import { scryptSync } from 'node:crypto';
import { GenericContainer, Wait } from 'testcontainers';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';

for (const failingFind of [1, 2]) {
  void test(
    `failed principal find ${failingFind} retains ownership across shutdown`,
    { timeout: 120000 },
    async () => {
      const container = await new GenericContainer('mongo:7')
        .withCommand([
          'mongod',
          '--replSet',
          'rs0',
          '--bind_ip_all',
          '--setParameter',
          'enableTestCommands=1',
        ])
        .withExposedPorts(27017)
        .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
        .start();
      const previous = {
        uri: process.env.MONGODB_URI,
        db: process.env.MONGODB_DATABASE,
        exitCode: process.exitCode,
      };
      let client: MongoClient | undefined;
      const originalFindOne = Object.getOwnPropertyDescriptor(
        Collection.prototype,
        'findOne',
      )!.value as typeof Collection.prototype.findOne;

      try {
        const init = await container.exec([
          'mongosh',
          '--quiet',
          '--eval',
          "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
        ]);

        assert.equal(init.exitCode, 0, init.output);
        process.env.MONGODB_URI = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;
        process.env.MONGODB_DATABASE = 'principal_cleanup';
        const backend = new MongoEventStoreService();

        await backend.onModuleInit();
        client = backend['infrastructure'].getClient();
        const activeClient = client;
        let sessionEnded = false;
        const startSession = activeClient.startSession.bind(
          activeClient,
        ) as MongoClient['startSession'];

        activeClient.startSession = (...args) => {
          const session = startSession(...args);
          const endSession = session.endSession.bind(
            session,
          ) as typeof session.endSession;

          session.endSession = async (...endArgs) => {
            await endSession(...endArgs);
            sessionEnded = true;
          };

          return session;
        };

        const salt = Buffer.alloc(16, 5);

        await client
          .db('principal_cleanup')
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
        let queries = 0;

        Collection.prototype.findOne = async function (...args) {
          if (
            this.collectionName === 'adapter_auth_users' &&
            ++queries === failingFind
          ) {
            await activeClient.db('admin').command({
              configureFailPoint: 'failCommand',
              mode: { times: 1 },
              data: { failCommands: ['find'], errorCode: 2 },
            });
          }

          const result = Reflect.apply(
            originalFindOne,
            this,
            args,
          ) as Promise<unknown>;

          return result;
        };

        const metadata = new Metadata();

        metadata.set(
          'authorization',
          `Basic ${Buffer.from('alice:secret').toString('base64')}`,
        );
        await assert.rejects(
          backend.readAuthenticated(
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
          ),
          (error: unknown) => {
            if (
              typeof error !== 'object' ||
              error === null ||
              !('getError' in error) ||
              typeof error.getError !== 'function'
            ) {
              return false;
            }

            const details: unknown = (error.getError as () => unknown)();

            return (
              typeof details === 'object' &&
              details !== null &&
              'code' in details &&
              details.code === status.UNAVAILABLE
            );
          },
        );
        assert.equal(queries, failingFind);
        assert.equal(sessionEnded, true);
        await backend.onModuleDestroy();
        assert.equal(
          process.exitCode,
          1,
          'unconfirmed find cleanup must cause bounded shutdown to report failure',
        );
        assert.equal(
          (
            client as unknown as { topology: { isConnected(): boolean } }
          ).topology.isConnected(),
          true,
          'client must remain open',
        );
      } finally {
        Collection.prototype.findOne = originalFindOne;
        // The failed request and real endSession have settled; the fixture alone closes
        // this disposable client even though production deliberately retains ownership.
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
}
