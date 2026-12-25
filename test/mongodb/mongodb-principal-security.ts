import { strict as assert } from 'node:assert';
import { test } from 'node:test';
import { scryptSync } from 'node:crypto';
import { Metadata, status } from '@grpc/grpc-js';
import { RpcException } from '@nestjs/microservices';
import { MongoClient } from 'mongodb';
import { GenericContainer, Wait } from 'testcontainers';
import { MongoPrincipalService } from '../../src/mongodb/mongodb-principal.service';

test(
  'experimental Mongo principal survives reconnect and enforces credentials, disabled and groups',
  { timeout: 120000 },
  async () => {
    const container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    let mongo: MongoClient | undefined;
    let service: MongoPrincipalService | undefined;

    try {
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0, init.output);
      const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;

      mongo = new MongoClient(uri);
      await mongo.connect();
      const users = mongo.db('principal_test').collection<{
        _id: string;
        password_salt: Buffer;
        password_hash: Buffer;
        disabled: boolean;
        groups: string[];
      }>('adapter_auth_users');
      const salt = Buffer.alloc(16, 7);

      await users.insertOne({
        _id: 'alice',
        password_salt: salt,
        password_hash: scryptSync('secret', salt, 64),
        disabled: false,
        groups: ['readers'],
      });

      const metadata = (value: string) => {
        const m = new Metadata();

        m.set(
          'authorization',
          `Basic ${Buffer.from(value).toString('base64')}`,
        );

        return m;
      };

      service = new MongoPrincipalService(uri, 'principal_test');
      assert.deepEqual(await service.authenticate(metadata('alice:secret')), {
        login: 'alice',
        groups: ['readers'],
      });
      await service.onModuleDestroy();
      service = new MongoPrincipalService(uri, 'principal_test');
      const principal = await service.authenticate(metadata('alice:secret'));

      assert(Object.isFrozen(principal) && Object.isFrozen(principal.groups));
      const rejected = async (value: string) =>
        assert.rejects(
          service!.authenticate(metadata(value)),
          (error: unknown) =>
            error instanceof RpcException &&
            (error.getError() as { code: number }).code ===
              Number(status.UNAUTHENTICATED),
        );

      await rejected('alice:wrong');
      await rejected('unknown:secret');
      await users.updateOne({ _id: 'alice' }, { $set: { disabled: true } });
      await rejected('alice:secret');
      await users.updateOne(
        { _id: 'alice' },
        { $set: { disabled: false, groups: ['writers'] } },
      );
      assert.deepEqual(
        (await service.authenticate(metadata('alice:secret'))).groups,
        ['writers'],
      );
      assert.deepEqual(principal.groups, ['readers']);
    } finally {
      await service?.onModuleDestroy();
      await mongo?.close();
      await container.stop();
    }
  },
);
