import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { scryptSync } from 'node:crypto';
import * as grpc from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { GenericContainer, Wait } from 'testcontainers';
import { Collection, MongoClient, MongoServerError } from 'mongodb';
import { RpcException } from '@nestjs/microservices';
import { UserDocument, UserMethod, UsersPackage } from './users-grpc-types';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import { UsersController } from '../../src/users/users.controller';
import { PRINCIPAL_SERVICE } from '../../src/security/principal.service';
import { MongoPrincipalService } from '../../src/mongodb/mongodb-principal.service';
import { getFreePort } from '../util/get-free-port';
import { principalScryptPool } from '../../src/security/scrypt-pool';
import * as userPassword from '../../src/security/user-password';

void test(
  'Mongo users create and disable through authenticated gRPC',
  { timeout: 120000 },
  async () => {
    const old = { ...process.env };
    const container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    let mongo: MongoClient | undefined;
    let app:
      | ReturnType<
          Awaited<
            ReturnType<ReturnType<typeof Test.createTestingModule>['compile']>
          >['createNestMicroservice']
        >
      | undefined;
    let client: grpc.Client | undefined;

    try {
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0, init.output);
      const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;

      Object.assign(process.env, {
        EVENT_STORE_BACKEND: 'mongodb',
        MONGODB_URI: uri,
        MONGODB_DATABASE: 'users_test',
        NODE_ENV: 'test',
        MONGODB_TEST_WRITE_FENCE: 'true',
        MONGODB_TEST_WRITE_AUTH: 'true',
        EXPERIMENTAL_WRITE_AUTH: 'true',
        EXPERIMENTAL_READ_AUTH: 'true',
        EXPERIMENTAL_USER_MANAGEMENT: 'true',
        MONGODB_TEST_USER_MANAGEMENT: 'true',
      });
      mongo = new MongoClient(uri);
      await mongo.connect();
      const users = mongo
        .db('users_test')
        .collection<UserDocument>('adapter_auth_users');
      const salt = Buffer.alloc(16, 7);

      await users.insertOne({
        _id: 'admin',
        password_salt: salt,
        password_hash: scryptSync('secret', salt, 64),
        disabled: false,
        groups: ['$admins'],
      });
      const principal = new MongoPrincipalService(mongo, 'users_test');
      const module = await Test.createTestingModule({
        controllers: [UsersController],
        providers: [{ provide: PRINCIPAL_SERVICE, useValue: principal }],
      }).compile();
      const port = await getFreePort();

      app = module.createNestMicroservice({
        transport: Transport.GRPC,
        options: {
          package: 'event_store.client.users',
          protoPath: 'proto/Grpc/users.proto',
          loader: { includeDirs: ['proto/Grpc'] },
          url: `127.0.0.1:${port}`,
        },
      });
      await app.listen();
      const root = grpc.loadPackageDefinition(
        loadSync('proto/Grpc/users.proto', { includeDirs: ['proto/Grpc'] }),
      ) as unknown as UsersPackage;
      const rpc = new root.event_store.client.users.Users(
        `127.0.0.1:${port}`,
        grpc.credentials.createInsecure(),
      );

      client = rpc;
      const metadata = new grpc.Metadata();

      metadata.set(
        'authorization',
        `Basic ${Buffer.from('admin:secret').toString('base64')}`,
      );
      const call = (method: UserMethod, options: object) =>
        new Promise<grpc.status>((resolve) =>
          rpc[method]({ options }, metadata, (err: grpc.ServiceError | null) =>
            resolve(err?.code ?? 0),
          ),
        );

      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const held = [
        principalScryptPool.run(() => gate),
        principalScryptPool.run(() => gate),
      ];

      try {
        assert.equal(
          await call('create', {
            loginName: 'blocked',
            fullName: 'Blocked',
            password: 'pass',
            groups: [],
          }),
          grpc.status.UNAVAILABLE,
        );
        assert.equal(await users.findOne({ _id: 'blocked' }), null);
      } finally {
        release();
        await Promise.all(held);
      }

      for (const [method, targetHash] of [
        ['create', 1],
        ['changePassword', 1],
        ['changePassword', 2],
      ] as const) {
        let hashCalls = 0;
        let releaseHash!: () => void;
        const hashGate = new Promise<void>((resolve) => {
          releaseHash = resolve;
        });
        const hashHeld: Promise<void>[] = [];
        const original = userPassword.deriveUserHash;

        Object.defineProperty(userPassword, 'deriveUserHash', {
          configurable: true,
          value: (password: string, passwordSalt: Buffer) => {
            if (++hashCalls === targetHash) {
              hashHeld.push(
                principalScryptPool.run(() => hashGate),
                principalScryptPool.run(() => hashGate),
              );
            }

            return original(password, passwordSalt);
          },
        });

        try {
          const before = await users.findOne({ _id: 'admin' });
          const fence: Collection<{ _id: string; token: string }> = mongo
            .db('users_test')
            .collection('authorization_global_fence');
          const fenceBefore = await fence.findOne({ _id: 'security' });
          const options =
            method === 'create'
              ? {
                  loginName: 'hash-blocked',
                  fullName: 'Blocked',
                  password: 'pass',
                  groups: [],
                }
              : {
                  loginName: 'admin',
                  currentPassword: 'secret',
                  newPassword: 'new',
                };

          assert.equal(await call(method, options), grpc.status.UNAVAILABLE);
          assert.equal(hashHeld.length, 2);
          assert.deepEqual(await users.findOne({ _id: 'admin' }), before);
          assert.deepEqual(
            await fence.findOne({ _id: 'security' }),
            fenceBefore,
          );
          assert.equal(await users.findOne({ _id: 'hash-blocked' }), null);
        } finally {
          Object.defineProperty(userPassword, 'deriveUserHash', {
            configurable: true,
            value: original,
          });
          releaseHash();
          await Promise.all(hashHeld);
        }
      }

      assert.equal(
        await call('create', {
          loginName: 'writer',
          fullName: 'Writer',
          password: 'pass',
          groups: ['writers'],
        }),
        grpc.status.OK,
      );
      assert.equal(
        await call('create', {
          loginName: 'writer',
          fullName: 'Writer',
          password: 'pass',
          groups: ['writers'],
        }),
        grpc.status.OK,
      );
      assert.equal(
        await call('create', {
          loginName: 'writer',
          fullName: 'Changed',
          password: 'other',
          groups: [],
        }),
        grpc.status.FAILED_PRECONDITION,
      );
      assert.deepEqual(
        (
          await principal.authenticate(
            (() => {
              const m = new grpc.Metadata();

              m.set(
                'authorization',
                `Basic ${Buffer.from('writer:pass').toString('base64')}`,
              );

              return m;
            })(),
          )
        ).groups,
        ['writers'],
      );
      const stale = mongo.startSession();

      try {
        stale.startTransaction({ readConcern: { level: 'snapshot' } });
        assert.equal(
          (await users.findOne({ _id: 'writer' }, { session: stale }))
            ?.disabled,
          false,
        );
        assert.equal(
          await call('disable', { loginName: 'writer' }),
          grpc.status.OK,
        );
        await assert.rejects(
          mongo
            .db('users_test')
            .collection<{ _id: string; token: string }>(
              'authorization_global_fence',
            )
            .updateOne(
              { _id: 'security' },
              { $set: { token: 'stale' } },
              { session: stale },
            ),
          (e: unknown) =>
            e instanceof MongoServerError &&
            e.hasErrorLabel('TransientTransactionError'),
        );
        await stale.abortTransaction();
      } finally {
        await stale.endSession();
      }

      assert.equal((await users.findOne({ _id: 'writer' }))?.disabled, true);
      metadata.set(
        'authorization',
        `Basic ${Buffer.from('writer:pass').toString('base64')}`,
      );
      await assert.rejects(
        principal.authenticate(metadata),
        (error: unknown) => {
          if (!(error instanceof RpcException)) {
            return false;
          }

          const detail = error.getError();

          return (
            typeof detail === 'object' &&
            detail !== null &&
            'code' in detail &&
            detail.code === grpc.status.UNAUTHENTICATED
          );
        },
      );
      assert.equal(
        await call('create', {
          loginName: 'forbidden',
          fullName: 'Forbidden',
          password: 'pass',
          groups: [],
        }),
        grpc.status.PERMISSION_DENIED,
      );
      assert.equal(
        await call('disable', { loginName: 'admin' }),
        grpc.status.PERMISSION_DENIED,
      );
      assert.equal(await users.findOne({ _id: 'forbidden' }), null);
      assert.equal((await users.findOne({ _id: 'admin' }))?.disabled, false);
      metadata.set(
        'authorization',
        `Basic ${Buffer.from('admin:wrong').toString('base64')}`,
      );
      assert.equal(
        await call('create', {
          loginName: 'forbidden',
          fullName: 'Forbidden',
          password: 'pass',
          groups: [],
        }),
        grpc.status.UNAUTHENTICATED,
      );
      metadata.remove('authorization');
      assert.equal(
        await call('create', {
          loginName: 'forbidden',
          fullName: 'Forbidden',
          password: 'pass',
          groups: [],
        }),
        grpc.status.PERMISSION_DENIED,
      );
      metadata.set(
        'authorization',
        `Basic ${Buffer.from('admin:secret').toString('base64')}`,
      );
      assert.equal(
        await call('enable', { loginName: 'writer' }),
        grpc.status.OK,
      );
      assert.equal((await users.findOne({ _id: 'writer' }))?.disabled, false);
      assert.equal(
        await call('enable', { loginName: 'missing' }),
        grpc.status.NOT_FOUND,
      );
    } finally {
      client?.close();
      await app?.close();
      await mongo?.close();
      await container.stop();
      process.env = old;
    }
  },
);
