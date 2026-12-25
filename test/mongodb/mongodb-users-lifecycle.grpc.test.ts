import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { scryptSync } from 'node:crypto';
import * as grpc from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { GenericContainer, Wait } from 'testcontainers';
import { Binary, MongoClient, MongoServerError } from 'mongodb';
import { RpcException } from '@nestjs/microservices';
import {
  UserDocument,
  UserMethod,
  UsersPackage,
  UserDetails,
} from './users-grpc-types';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import { UsersController } from '../../src/users/users.controller';
import { PRINCIPAL_SERVICE } from '../../src/security/principal.service';
import { MongoPrincipalService } from '../../src/mongodb/mongodb-principal.service';
import { getFreePort } from '../util/get-free-port';

void test(
  'Mongo users lifecycle and transactional actor revocation over gRPC',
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
        full_name: 'Fixture administrator',
        updated_at: new Date(),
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

      // Gate only after a real transaction has read and authenticated the actor.
      const originalAuthenticate = Object.getOwnPropertyDescriptor(
        MongoPrincipalService.prototype,
        'authenticateWithSession',
      )!.value as MongoPrincipalService['authenticateWithSession'];
      const cases = [
        [
          'create',
          { loginName: 'target', fullName: 'New', password: 'new', groups: [] },
        ],
        ['update', { loginName: 'target', fullName: 'Changed', groups: [] }],
        ['disable', { loginName: 'target' }],
        ['enable', { loginName: 'target' }],
        ['delete', { loginName: 'target' }],
        ['resetPassword', { loginName: 'target', newPassword: 'new' }],
        [
          'changePassword',
          { loginName: 'target', currentPassword: 'old', newPassword: 'new' },
        ],
      ] as const;

      for (const [method, options] of cases) {
        for (const revoke of ['disable', 'groups', 'password'] as const) {
          await users.deleteMany({ _id: { $in: ['actor', 'target'] } });
          await users.insertMany(
            ['actor', 'target'].map((name) => ({
              _id: name,
              password_salt: salt,
              password_hash: scryptSync(
                name === 'actor' ? 'actor-pass' : 'old',
                salt,
                64,
              ),
              disabled: name === 'target' && method === 'enable',
              groups: name === 'actor' ? ['$admins'] : [],
              full_name: name,
              updated_at: new Date(0),
            })),
          );

          if (method === 'create') {
            await users.deleteOne({ _id: 'target' });
          }

          const before = await users.findOne({ _id: 'target' });
          let reached!: () => void;
          let release!: () => void;
          const arrived = new Promise<void>((resolve) => {
            reached = resolve;
          });
          const gate = new Promise<void>((resolve) => {
            release = resolve;
          });
          let held = false;

          MongoPrincipalService.prototype.authenticateWithSession =
            async function (...args) {
              const authenticate = originalAuthenticate.bind(
                this,
              ) as typeof originalAuthenticate;
              const result = await authenticate(...args);

              if (result.login === 'actor' && !held) {
                held = true;
                reached();
                await gate;
              }

              return result;
            };

          metadata.set(
            'authorization',
            `Basic ${Buffer.from('actor:actor-pass').toString('base64')}`,
          );
          const pending = call(method, options);

          try {
            const timer = setTimeout(() => reached(), 10000);

            await arrived;
            clearTimeout(timer);
            assert.equal(held, true, `gate timeout: ${method}/${revoke}`);
            metadata.set(
              'authorization',
              `Basic ${Buffer.from('admin:secret').toString('base64')}`,
            );
            const result =
              revoke === 'disable'
                ? await call('disable', { loginName: 'actor' })
                : revoke === 'groups'
                  ? await call('update', {
                      loginName: 'actor',
                      fullName: 'actor',
                      groups: [],
                    })
                  : await call('resetPassword', {
                      loginName: 'actor',
                      newPassword: 'changed',
                    });

            assert.equal(result, grpc.status.OK, `revoke ${method}/${revoke}`);
          } finally {
            release();
            MongoPrincipalService.prototype.authenticateWithSession =
              originalAuthenticate;
          }

          const outcome = await pending;

          if (method === 'changePassword' && revoke === 'groups') {
            assert.equal(outcome, grpc.status.OK, `${method}/${revoke}`);
            const changed = await users.findOne({ _id: 'target' });

            assert.ok(changed);
            assert.ok(changed.password_hash instanceof Binary);
            assert.ok(changed.password_salt instanceof Binary);
            assert.deepEqual(
              Buffer.from(changed.password_hash.buffer),
              scryptSync('new', Buffer.from(changed.password_salt.buffer), 64),
            );
          } else {
            assert.equal(
              outcome,
              revoke === 'password'
                ? grpc.status.UNAUTHENTICATED
                : grpc.status.PERMISSION_DENIED,
              `${method}/${revoke}`,
            );
            assert.deepEqual(
              await users.findOne({ _id: 'target' }),
              before,
              `${method}/${revoke}`,
            );
          }
        }
      }

      metadata.set(
        'authorization',
        `Basic ${Buffer.from('admin:secret').toString('base64')}`,
      );
      await users.deleteMany({ _id: { $in: ['actor', 'target'] } });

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
      assert.equal(
        await call('update', {
          loginName: 'writer',
          fullName: 'Updated',
          groups: ['readers'],
        }),
        grpc.status.OK,
      );
      assert.equal(
        (await users.findOne({ _id: 'writer' }))?.full_name,
        'Updated',
      );
      assert.deepEqual((await users.findOne({ _id: 'writer' }))?.groups, [
        'readers',
      ]);
      const details = (name: string) =>
        new Promise<UserDetails[]>((resolve, reject) => {
          const rows: UserDetails[] = [];
          const stream = rpc.details(
            { options: { loginName: name } },
            metadata,
          );

          stream.on('data', (row: { userDetails: UserDetails }) =>
            rows.push(row.userDetails),
          );
          stream.on('error', reject);
          stream.on('end', () => resolve(rows));
        });
      const detailRows = await details('writer');

      assert.equal(detailRows.length, 1);
      assert.equal(detailRows[0].fullName, 'Updated');
      assert.deepEqual(detailRows[0].groups, ['readers']);
      assert.equal(
        BigInt(detailRows[0].lastUpdated.ticksSinceEpoch.toString()),
        BigInt(
          (await users.findOne({ _id: 'writer' }))!.updated_at!.getTime(),
        ) * 10000n,
      );
      metadata.set(
        'authorization',
        `Basic ${Buffer.from('writer:pass').toString('base64')}`,
      );
      assert.equal((await details('')).length, 2);
      metadata.set(
        'authorization',
        `Basic ${Buffer.from('admin:secret').toString('base64')}`,
      );
      await assert.rejects(
        details('missing'),
        (err: grpc.ServiceError) => err.code === grpc.status.NOT_FOUND,
      );
      assert.equal(
        await call('update', {
          loginName: 'missing',
          fullName: 'Updated',
          groups: [],
        }),
        grpc.status.NOT_FOUND,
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
      assert.equal(
        await call('resetPassword', {
          loginName: 'writer',
          newPassword: 'new-pass',
        }),
        grpc.status.OK,
      );
      assert.equal(
        await call('resetPassword', {
          loginName: 'missing',
          newPassword: 'new-pass',
        }),
        grpc.status.NOT_FOUND,
      );
      const changedCredentials = new grpc.Metadata();

      changedCredentials.set(
        'authorization',
        `Basic ${Buffer.from('writer:new-pass').toString('base64')}`,
      );
      assert.equal(
        (await principal.authenticate(changedCredentials)).login,
        'writer',
      );
      assert.equal(
        await call('changePassword', {
          loginName: 'writer',
          currentPassword: 'new-pass',
          newPassword: 'final-pass',
        }),
        grpc.status.OK,
      );
      changedCredentials.set(
        'authorization',
        `Basic ${Buffer.from('writer:final-pass').toString('base64')}`,
      );
      assert.equal(
        (await principal.authenticate(changedCredentials)).login,
        'writer',
      );
      assert.equal(
        await call('changePassword', {
          loginName: 'writer',
          currentPassword: 'wrong',
          newPassword: 'x',
        }),
        grpc.status.PERMISSION_DENIED,
      );
      const race = await Promise.all(
        ['race-one', 'race-two'].map((newPassword) =>
          call('changePassword', {
            loginName: 'writer',
            currentPassword: 'final-pass',
            newPassword,
          }),
        ),
      );

      assert.deepEqual(
        [...race].sort((a, b) => a - b),
        [grpc.status.OK, grpc.status.PERMISSION_DENIED],
      );
      changedCredentials.set(
        'authorization',
        `Basic ${Buffer.from(`writer:${race[0] === grpc.status.OK ? 'race-one' : 'race-two'}`).toString('base64')}`,
      );
      assert.equal(
        (await principal.authenticate(changedCredentials)).login,
        'writer',
      );
      assert.equal(
        await call('delete', { loginName: 'writer' }),
        grpc.status.OK,
      );
      assert.equal(await users.findOne({ _id: 'writer' }), null);
      assert.equal(
        await call('delete', { loginName: 'writer' }),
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
