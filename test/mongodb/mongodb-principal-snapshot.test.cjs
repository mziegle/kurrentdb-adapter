/* oxlint-disable typescript/no-require-imports -- These executable .cjs tests require CommonJS loading. */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { scryptSync } = require('node:crypto');
const { Metadata } = require('@grpc/grpc-js');
const { MongoClient } = require('mongodb');
const { GenericContainer, Wait } = require('testcontainers');

require('ts-node/register');
const {
  MongoPrincipalService,
} = require('../../src/mongodb/mongodb-principal.service');

test(
  'Mongo principal uses the caller snapshot and borrowed client',
  { timeout: 120000 },
  async () => {
    const container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    let client, session, service;

    try {
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0, init.output);
      const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;

      client = new MongoClient(uri);
      await client.connect();
      const users = client.db('snapshot_test').collection('adapter_auth_users');
      const salt = Buffer.alloc(16, 5);

      await users.insertOne({
        _id: 'alice',
        password_salt: salt,
        password_hash: scryptSync('secret', salt, 64),
        disabled: false,
        groups: ['readers'],
      });
      const metadata = new Metadata();

      metadata.set(
        'authorization',
        `Basic ${Buffer.from('alice:secret').toString('base64')}`,
      );
      service = new MongoPrincipalService(client, 'snapshot_test');
      session = client.startSession();
      await assert.rejects(service.authenticateWithSession(metadata, session));
      session.startTransaction({ readConcern: { level: 'snapshot' } });
      assert.deepEqual(
        await service.authenticateWithSession(metadata, session),
        { login: 'alice', groups: ['readers'] },
      );
      await users.updateOne({ _id: 'alice' }, { $set: { disabled: true } });
      assert.deepEqual(
        await service.authenticateWithSession(metadata, session),
        { login: 'alice', groups: ['readers'] },
      );
      await session.commitTransaction();
      await assert.rejects(service.authenticate(metadata));
      await service.onModuleDestroy();
      assert.equal((await users.findOne({ _id: 'alice' })).disabled, true);
    } finally {
      await session?.endSession();
      await client?.close();
      await container.stop();
    }
  },
);
