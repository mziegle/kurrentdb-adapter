import { Test } from '@nestjs/testing';
import { INestMicroservice } from '@nestjs/common';
import { Transport } from '@nestjs/microservices';
import {
  Client,
  credentials,
  loadPackageDefinition,
  Metadata,
  ServiceError,
  status,
} from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { PostgreSqlContainer } from '@testcontainers/postgresql';
import { Pool } from 'pg';
import { scryptSync } from 'node:crypto';
import { join } from 'node:path';
import { UsersModule } from '../users/users.module';
import { experimentalRpcGateway } from './rpc-gateway';
import { getFreePort } from '../../test/util/get-free-port';

type Method =
  | 'create'
  | 'update'
  | 'delete'
  | 'disable'
  | 'enable'
  | 'resetPassword'
  | 'changePassword';
type Users = Client &
  Record<
    Method,
    (
      request: object,
      metadata: Metadata,
      callback: (error: ServiceError | null) => void,
    ) => void
  >;

describe('experimental gateway user management', () => {
  it('delegates verified operations and rejects unauthorized mutations over real gRPC', async () => {
    const previous = { ...process.env };
    const container = await new PostgreSqlContainer(
      'postgres:16-alpine',
    ).start();
    const pool = new Pool({ connectionString: container.getConnectionUri() });
    let app: INestMicroservice | undefined;
    let client: Users | undefined;

    try {
      process.env.POSTGRES_URL = container.getConnectionUri();
      process.env.EVENT_STORE_BACKEND = 'postgres';
      process.env.EXPERIMENTAL_READ_AUTH = 'true';
      process.env.EXPERIMENTAL_USER_MANAGEMENT = 'true';
      await pool.query(
        "CREATE TABLE adapter_auth_users (login_name TEXT PRIMARY KEY, password_salt BYTEA NOT NULL, password_hash BYTEA NOT NULL, full_name TEXT NOT NULL DEFAULT '', disabled BOOLEAN NOT NULL DEFAULT FALSE, groups TEXT[] NOT NULL DEFAULT '{}', updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp())",
      );
      const salt = Buffer.from('0123456789abcdef');

      await pool.query(
        'INSERT INTO adapter_auth_users(login_name,password_salt,password_hash,groups) VALUES ($1,$2,$3,$4)',
        ['root', salt, scryptSync('secret', salt, 64), ['$admins']],
      );
      const module = await Test.createTestingModule({
        imports: [UsersModule],
      }).compile();
      const port = await getFreePort();
      const dir = join(__dirname, '../../proto/Grpc');
      const proto = join(dir, 'users.proto');

      app = module.createNestMicroservice({
        transport: Transport.GRPC,
        options: {
          package: 'event_store.client.users',
          protoPath: proto,
          loader: { includeDirs: [dir] },
          url: `127.0.0.1:${port}`,
          channelOptions: { interceptors: [experimentalRpcGateway] },
        },
      });
      await app.listen();
      const root = loadPackageDefinition(
        loadSync(proto, { includeDirs: [dir] }),
      ) as unknown as {
        event_store: {
          client: {
            users: {
              Users: new (
                address: string,
                creds: ReturnType<typeof credentials.createInsecure>,
              ) => Users;
            };
          };
        };
      };

      client = new root.event_store.client.users.Users(
        `127.0.0.1:${port}`,
        credentials.createInsecure(),
      );
      const call = (method: Method, options: object, credential?: string) =>
        new Promise<number>((resolve) => {
          const metadata = new Metadata();

          if (credential) {
            metadata.set(
              'authorization',
              `Basic ${Buffer.from(credential).toString('base64')}`,
            );
          }

          client![method]({ options }, metadata, (error) =>
            resolve(error?.code ?? status.OK),
          );
        });

      expect(
        await call(
          'create',
          {
            loginName: 'alice',
            fullName: 'Alice',
            password: 'pass',
            groups: [],
          },
          'root:secret',
        ),
      ).toBe(status.OK);
      const cases: Array<[Method, object]> = [
        [
          'update',
          { loginName: 'alice', fullName: 'Changed', groups: ['writers'] },
        ],
        ['delete', { loginName: 'alice' }],
        ['disable', { loginName: 'alice' }],
        ['enable', { loginName: 'alice' }],
        ['resetPassword', { loginName: 'alice', newPassword: 'newpass' }],
      ];

      for (const [method, options] of cases) {
        const before = (
          await pool.query(
            'SELECT * FROM adapter_auth_users ORDER BY login_name',
          )
        ).rows;

        expect(await call(method, options)).toBe(status.UNAUTHENTICATED);
        expect(await call(method, options, 'root:wrong')).toBe(
          status.UNAUTHENTICATED,
        );
        expect(await call(method, options, 'alice:pass')).toBe(
          status.PERMISSION_DENIED,
        );
        expect(
          (
            await pool.query(
              'SELECT * FROM adapter_auth_users ORDER BY login_name',
            )
          ).rows,
        ).toEqual(before);
      }

      const change = {
        loginName: 'alice',
        currentPassword: 'wrong',
        newPassword: 'newpass',
      };
      const before = (
        await pool.query('SELECT * FROM adapter_auth_users ORDER BY login_name')
      ).rows;

      expect(await call('changePassword', change, 'alice:pass')).toBe(
        status.PERMISSION_DENIED,
      );
      expect(
        await call(
          'changePassword',
          { ...change, currentPassword: 'pass' },
          'root:wrong',
        ),
      ).toBe(status.UNAUTHENTICATED);
      expect(
        (
          await pool.query(
            'SELECT * FROM adapter_auth_users ORDER BY login_name',
          )
        ).rows,
      ).toEqual(before);
      expect(await call('update', cases[0][1], 'root:secret')).toBe(status.OK);
      expect(
        (
          await pool.query(
            "SELECT full_name, groups FROM adapter_auth_users WHERE login_name='alice'",
          )
        ).rows,
      ).toEqual([{ full_name: 'Changed', groups: ['writers'] }]);
      expect(await call('disable', { loginName: 'alice' }, 'root:secret')).toBe(
        status.OK,
      );
      expect(
        (
          await pool.query<{ disabled: boolean }>(
            "SELECT disabled FROM adapter_auth_users WHERE login_name='alice'",
          )
        ).rows[0].disabled,
      ).toBe(true);
      expect(await call('enable', { loginName: 'alice' }, 'root:secret')).toBe(
        status.OK,
      );
      expect(
        (
          await pool.query<{ disabled: boolean }>(
            "SELECT disabled FROM adapter_auth_users WHERE login_name='alice'",
          )
        ).rows[0].disabled,
      ).toBe(false);
      expect(
        await call(
          'resetPassword',
          { loginName: 'alice', newPassword: 'newpass' },
          'root:secret',
        ),
      ).toBe(status.OK);
      expect(
        await call(
          'changePassword',
          {
            loginName: 'alice',
            currentPassword: 'newpass',
            newPassword: 'finalpass',
          },
          'alice:newpass',
        ),
      ).toBe(status.OK);
      expect(await call('update', cases[0][1], 'alice:finalpass')).toBe(
        status.PERMISSION_DENIED,
      );
      expect(await call('update', cases[0][1], 'alice:pass')).toBe(
        status.UNAUTHENTICATED,
      );
      expect(await call('delete', { loginName: 'alice' }, 'root:secret')).toBe(
        status.OK,
      );
      expect(
        (
          await pool.query(
            "SELECT login_name FROM adapter_auth_users WHERE login_name='alice'",
          )
        ).rowCount,
      ).toBe(0);
    } finally {
      client?.close();
      await app?.close();
      await pool.end();
      await container.stop();
      process.env = previous;
    }
  }, 120000);
});
