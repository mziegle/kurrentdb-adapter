import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  Client,
  ClientReadableStream,
  credentials,
  loadPackageDefinition,
  Metadata,
  ServiceError,
  status,
} from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import {
  PostgreSqlContainer,
  StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import { Pool } from 'pg';
import { scryptSync } from 'node:crypto';
import { join } from 'node:path';
import { getFreePort } from '../../test/util/get-free-port';
import { UsersModule } from './users.module';
import { principalScryptPool } from '../security/scrypt-pool';
import * as userPassword from '../security/user-password';

type Users = Client & {
  details(
    request: object,
    metadata: Metadata,
  ): ClientReadableStream<{
    userDetails: {
      loginName: string;
      fullName: string;
      groups?: string[];
      lastUpdated: { ticksSinceEpoch: string };
      disabled?: boolean;
    };
  }>;
  changePassword(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
  update(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
  delete(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
  resetPassword(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
  create(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
  disable(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
  enable(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
};

describe('experimental user management', () => {
  let container: StartedPostgreSqlContainer;
  let pool: Pool;
  let app: INestMicroservice;
  let client: Users;
  const previous = { ...process.env };

  beforeAll(async () => {
    container = await new PostgreSqlContainer('postgres:16-alpine').start();
    process.env.POSTGRES_URL = container.getConnectionUri();
    process.env.EVENT_STORE_BACKEND = 'postgres';
    process.env.EXPERIMENTAL_READ_AUTH = 'true';
    process.env.EXPERIMENTAL_USER_MANAGEMENT = 'true';
    pool = new Pool({ connectionString: process.env.POSTGRES_URL });
    await pool.query(
      "CREATE TABLE adapter_auth_users (login_name TEXT PRIMARY KEY, password_salt BYTEA NOT NULL, password_hash BYTEA NOT NULL, full_name TEXT NOT NULL DEFAULT '', disabled BOOLEAN NOT NULL DEFAULT TRUE, groups TEXT[] NOT NULL DEFAULT '{}')",
    );
    const salt = Buffer.from('0123456789abcdef');

    await pool.query(
      'INSERT INTO adapter_auth_users(login_name,password_salt,password_hash,groups,disabled) VALUES ($1,$2,$3,$4,FALSE)',
      ['root', salt, scryptSync('secret', salt, 64), ['$admins']],
    );
  }, 120000);

  async function start() {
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
  }

  it('admits user creation hashing through the shared pool', async () => {
    await start();
    const spy = jest.spyOn(principalScryptPool, 'run');
    const metadata = new Metadata();

    metadata.set(
      'authorization',
      `Basic ${Buffer.from('root:secret').toString('base64')}`,
    );

    try {
      const code = await new Promise<number>((resolve) =>
        client.create(
          {
            options: {
              loginName: 'pool-test',
              fullName: 'Pool',
              password: 'pass',
              groups: [],
            },
          },
          metadata,
          (error) => resolve(error?.code ?? status.OK),
        ),
      );

      expect(code).toBe(status.OK);
      expect(spy).toHaveBeenCalledTimes(3);
      spy.mockRestore();
      const original = userPassword.deriveUserHash;

      for (const [method, targetHash] of [
        ['create', 1],
        ['changePassword', 1],
        ['changePassword', 2],
      ] as const) {
        let hashCalls = 0;
        let release!: () => void;
        const gate = new Promise<void>((resolve) => {
          release = resolve;
        });
        const held: Promise<void>[] = [];
        const hashSpy = jest
          .spyOn(userPassword, 'deriveUserHash')
          .mockImplementation((password, salt) => {
            if (++hashCalls === targetHash) {
              held.push(
                principalScryptPool.run(() => gate),
                principalScryptPool.run(() => gate),
              );
            }

            return original(password, salt);
          });

        try {
          const before = await pool.query(
            'SELECT password_salt, password_hash FROM adapter_auth_users WHERE login_name = $1',
            ['pool-test'],
          );
          const options =
            method === 'create'
              ? {
                  loginName: 'pool-blocked',
                  fullName: 'Blocked',
                  password: 'pass',
                  groups: [],
                }
              : {
                  loginName: 'pool-test',
                  currentPassword: 'pass',
                  newPassword: 'new',
                };
          const result = await new Promise<number>((resolve) =>
            client[method]({ options }, metadata, (error) =>
              resolve(error?.code ?? status.OK),
            ),
          );

          expect(result).toBe(status.UNAVAILABLE);
          expect(held).toHaveLength(2);
          expect(
            (
              await pool.query(
                'SELECT password_salt, password_hash FROM adapter_auth_users WHERE login_name = $1',
                ['pool-test'],
              )
            ).rows,
          ).toEqual(before.rows);
          expect(
            (
              await pool.query(
                'SELECT 1 FROM adapter_auth_users WHERE login_name = $1',
                ['pool-blocked'],
              )
            ).rowCount,
          ).toBe(0);
        } finally {
          hashSpy.mockRestore();
          release();
          await Promise.all(held);
        }
      }
    } finally {
      spy.mockRestore();
      await pool.query('DELETE FROM adapter_auth_users WHERE login_name = $1', [
        'pool-test',
      ]);
      client.close();
      await app.close();
    }
  }, 120000);

  it('allows only a verified administrator to create a persistent user', async () => {
    await start();
    const call = (credential: string, loginName: string) =>
      new Promise<number>((resolve) => {
        const metadata = new Metadata();

        metadata.set(
          'authorization',
          `Basic ${Buffer.from(credential).toString('base64')}`,
        );
        client.create(
          {
            options: {
              loginName,
              password: 'pass',
              fullName: 'Name',
              groups: ['readers'],
            },
          },
          metadata,
          (error) => resolve(error?.code ?? status.OK),
        );
      });

    delete process.env.EXPERIMENTAL_USER_MANAGEMENT;
    expect(await call('root:secret', 'bad')).toBe(status.UNIMPLEMENTED);
    process.env.EXPERIMENTAL_USER_MANAGEMENT = 'true';
    process.env.EXPERIMENTAL_READ_AUTH = 'false';
    expect(await call('root:secret', 'bad')).toBe(status.UNIMPLEMENTED);
    process.env.EXPERIMENTAL_READ_AUTH = 'true';
    expect(await call('root:wrong', 'bad')).toBe(status.UNAUTHENTICATED);
    expect(await call('root:secret', 'alice')).toBe(status.OK);
    expect(await call('alice:pass', 'bad')).toBe(status.PERMISSION_DENIED);
    expect(
      (
        await pool.query(
          'SELECT login_name, groups, disabled FROM adapter_auth_users WHERE login_name = $1',
          ['alice'],
        )
      ).rows,
    ).toEqual([{ login_name: 'alice', groups: ['readers'], disabled: false }]);
  }, 120000);

  it('creates an enabled user when a legacy schema defaults disabled to true', async () => {
    const md = new Metadata();

    md.set(
      'authorization',
      `Basic ${Buffer.from('root:secret').toString('base64')}`,
    );

    try {
      await new Promise<void>((resolve, reject) =>
        client.create(
          {
            options: {
              loginName: 'legacy-default',
              password: 'pass',
              fullName: 'Legacy',
              groups: [],
            },
          },
          md,
          (error) => (error ? reject(error) : resolve()),
        ),
      );
      const result = await pool.query(
        'SELECT disabled FROM adapter_auth_users WHERE login_name = $1',
        ['legacy-default'],
      );

      expect(result.rows).toEqual([{ disabled: false }]);
      const user = new Metadata();

      user.set(
        'authorization',
        `Basic ${Buffer.from('legacy-default:pass').toString('base64')}`,
      );
      const code = await new Promise<number>((resolve) =>
        client.create(
          {
            options: {
              loginName: 'unauthorized',
              password: 'pass',
              fullName: 'No',
            },
          },
          user,
          (error) => resolve(error?.code ?? status.OK),
        ),
      );

      expect(code).toBe(status.PERMISSION_DENIED);
    } finally {
      await pool.query('DELETE FROM adapter_auth_users WHERE login_name = $1', [
        'legacy-default',
      ]);
    }
  });

  it.each(['disable', 'suppress'])(
    'does not report success when an insert trigger can %s the created user',
    async (behavior) => {
      await pool.query(
        `CREATE FUNCTION test_create_trigger() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${behavior === 'disable' ? 'NEW.disabled := TRUE; RETURN NEW;' : 'RETURN NULL;'} END $$`,
      );
      await pool.query(
        'CREATE TRIGGER test_create_trigger BEFORE INSERT ON adapter_auth_users FOR EACH ROW EXECUTE FUNCTION test_create_trigger()',
      );
      const md = new Metadata();

      md.set(
        'authorization',
        `Basic ${Buffer.from('root:secret').toString('base64')}`,
      );

      try {
        const code = await new Promise<number>((resolve) =>
          client.create(
            {
              options: {
                loginName: 'trigger-user',
                password: 'pass',
                fullName: 'Trigger',
                groups: [],
              },
            },
            md,
            (error) => resolve(error?.code ?? status.OK),
          ),
        );

        expect(code).not.toBe(status.OK);
        expect(
          (
            await pool.query(
              'SELECT login_name FROM adapter_auth_users WHERE login_name = $1',
              ['trigger-user'],
            )
          ).rows,
        ).toEqual([]);
      } finally {
        await pool.query(
          'DROP TRIGGER test_create_trigger ON adapter_auth_users',
        );
        await pool.query('DROP FUNCTION test_create_trigger()');
        await pool.query(
          'DELETE FROM adapter_auth_users WHERE login_name = $1',
          ['trigger-user'],
        );
      }
    },
  );

  it('creates and updates users with empty groups over gRPC', async () => {
    const md = new Metadata();

    md.set(
      'authorization',
      `Basic ${Buffer.from('root:secret').toString('base64')}`,
    );

    for (const [method, options] of [
      [
        'create',
        {
          loginName: 'empty-groups',
          fullName: 'Empty',
          password: 'pass',
          groups: [],
        },
      ],
      [
        'update',
        { loginName: 'empty-groups', fullName: 'Updated', groups: [] },
      ],
    ] as const) {
      await new Promise<void>((resolve, reject) =>
        client[method]({ options }, md, (error) =>
          error ? reject(error) : resolve(),
        ),
      );
    }

    const result = await pool.query(
      'SELECT full_name, groups FROM adapter_auth_users WHERE login_name = $1',
      ['empty-groups'],
    );

    expect(result.rows).toEqual([{ full_name: 'Updated', groups: [] }]);
    await pool.query('DELETE FROM adapter_auth_users WHERE login_name = $1', [
      'empty-groups',
    ]);
  });

  it('streams persistent user details with Unix-epoch 100ns ticks', async () => {
    const md = new Metadata();

    md.set(
      'authorization',
      `Basic ${Buffer.from('root:secret').toString('base64')}`,
    );
    const stream = client.details({ options: { loginName: 'alice' } }, md);
    const rows: Array<{
      userDetails: {
        loginName: string;
        fullName: string;
        lastUpdated: { ticksSinceEpoch: string };
      };
    }> = [];

    await new Promise<void>((resolve, reject) => {
      stream.on(
        'data',
        (row: {
          userDetails: {
            loginName: string;
            fullName: string;
            lastUpdated: { ticksSinceEpoch: string };
          };
        }) => rows.push(row),
      );
      stream.on('error', reject);
      stream.on('end', resolve);
    });
    expect(rows).toHaveLength(1);
    expect(rows[0].userDetails.loginName).toBe('alice');
    expect(rows[0].userDetails.fullName).toBe('Name');
    const ticks = BigInt(rows[0].userDetails.lastUpdated.ticksSinceEpoch);

    client.close();
    await app.close();
    await start();
    const afterRestart = client.details(
      { options: { loginName: 'alice' } },
      md,
    );
    const persisted: string[] = [];

    await new Promise<void>((resolve, reject) => {
      afterRestart.on(
        'data',
        (row: { userDetails: { lastUpdated: { ticksSinceEpoch: string } } }) =>
          persisted.push(String(row.userDetails.lastUpdated.ticksSinceEpoch)),
      );
      afterRestart.on('error', reject);
      afterRestart.on('end', resolve);
    });
    expect(persisted).toEqual([String(ticks)]);

    expect(ticks / 10000n).toBeGreaterThan(BigInt(Date.now() - 60000));
    expect(ticks / 10000n).toBeLessThanOrEqual(BigInt(Date.now()));
  });

  it('authorizes details streams and reports missing users', async () => {
    const read = (loginName: string, credential?: string) =>
      new Promise<{ code: number; names: string[] }>((resolve) => {
        const metadata = new Metadata();

        if (credential) {
          metadata.set(
            'authorization',
            `Basic ${Buffer.from(credential).toString('base64')}`,
          );
        }

        const names: string[] = [];
        const stream = client.details({ options: { loginName } }, metadata);

        stream.on('data', (row: { userDetails: { loginName: string } }) =>
          names.push(row.userDetails.loginName),
        );
        stream.on('error', (error: ServiceError) =>
          resolve({ code: error.code, names }),
        );
        stream.on('end', () => resolve({ code: status.OK, names }));
      });

    expect(await read('alice')).toEqual({
      code: status.PERMISSION_DENIED,
      names: [],
    });
    expect(await read('alice', 'root:wrong')).toEqual({
      code: status.UNAUTHENTICATED,
      names: [],
    });
    expect(await read('missing', 'root:secret')).toEqual({
      code: status.NOT_FOUND,
      names: [],
    });
    expect(await read('root', 'alice:pass')).toEqual({
      code: status.OK,
      names: ['root'],
    });
    expect(await read('', 'alice:pass')).toEqual({
      code: status.OK,
      names: ['alice', 'root'],
    });
  });

  it('updates the stored timestamp after each successful mutation', async () => {
    const md = new Metadata();

    md.set(
      'authorization',
      `Basic ${Buffer.from('root:secret').toString('base64')}`,
    );
    const calls: Array<
      [
        'update' | 'disable' | 'enable' | 'resetPassword' | 'changePassword',
        object,
      ]
    > = [
      ['update', { loginName: 'alice', fullName: 'Name', groups: ['readers'] }],
      ['disable', { loginName: 'alice' }],
      ['enable', { loginName: 'alice' }],
      ['resetPassword', { loginName: 'alice', newPassword: 'newpass' }],
      [
        'changePassword',
        { loginName: 'alice', currentPassword: 'newpass', newPassword: 'pass' },
      ],
    ];

    for (const [method, options] of calls) {
      await pool.query(
        "UPDATE adapter_auth_users SET updated_at = '2000-01-01' WHERE login_name = 'alice'",
      );
      await new Promise<void>((resolve, reject) =>
        client[method]({ options }, md, (error) =>
          error ? reject(error) : resolve(),
        ),
      );
      const result = await pool.query<{ recent: boolean }>(
        "SELECT updated_at > '2020-01-01' AS recent FROM adapter_auth_users WHERE login_name = 'alice'",
      );

      expect(result.rows[0].recent).toBe(true);
    }
  });

  it('disables a persisted user and rejects its credentials after restart', async () => {
    client?.close();
    await app?.close();
    await pool.query('DELETE FROM adapter_auth_users WHERE login_name = $1', [
      'alice',
    ]);
    await start();

    const md = (credential: string) => {
      const m = new Metadata();

      m.set(
        'authorization',
        `Basic ${Buffer.from(credential).toString('base64')}`,
      );

      return m;
    };

    const created = await new Promise<number>((resolve) =>
      client.create(
        {
          options: {
            loginName: 'alice',
            password: 'pass',
            fullName: 'Alice',
            groups: ['readers'],
          },
        },
        md('root:secret'),
        (error) => resolve(error?.code ?? status.OK),
      ),
    );

    expect(created).toBe(status.OK);
    const disable = (credential: string, loginName: string) =>
      new Promise<number>((resolve) =>
        client.disable({ options: { loginName } }, md(credential), (error) =>
          resolve(error?.code ?? status.OK),
        ),
      );

    expect(await disable('alice:pass', 'root')).toBe(status.PERMISSION_DENIED);
    client.close();
    await app.close();
    await start();
    expect(await disable('alice:pass', 'root')).toBe(status.PERMISSION_DENIED);
    expect(await disable('root:secret', 'alice')).toBe(status.OK);
    client.close();
    await app.close();
    await start();
    const create = (credential: string) =>
      new Promise<number>((resolve) =>
        client.create(
          {
            options: {
              loginName: 'bad',
              password: 'pass',
              fullName: 'Bad',
              groups: [],
            },
          },
          md(credential),
          (error) => resolve(error?.code ?? status.OK),
        ),
      );

    expect(await create('alice:pass')).toBe(status.UNAUTHENTICATED);
    expect(
      (
        await pool.query<{ disabled: boolean }>(
          'SELECT disabled FROM adapter_auth_users WHERE login_name = $1',
          ['alice'],
        )
      ).rows[0].disabled,
    ).toBe(true);
  }, 120000);

  it('only a verified admin can enable a user, persisting restored authentication', async () => {
    const md = (credential: string) => {
      const metadata = new Metadata();

      metadata.set(
        'authorization',
        `Basic ${Buffer.from(credential).toString('base64')}`,
      );

      return metadata;
    };

    const enable = (credential: string, loginName: string) =>
      new Promise<number>((resolve) =>
        client.enable({ options: { loginName } }, md(credential), (error) =>
          resolve(error?.code ?? status.OK),
        ),
      );

    expect(await enable('root:wrong', 'alice')).toBe(status.UNAUTHENTICATED);
    expect(await enable('root:secret', 'missing')).toBe(status.NOT_FOUND);
    expect(await enable('root:secret', 'alice')).toBe(status.OK);
    client.close();
    await app.close();
    await start();
    expect(await enable('alice:pass', 'root')).toBe(status.PERMISSION_DENIED);
    expect(
      (
        await pool.query<{ disabled: boolean }>(
          'SELECT disabled FROM adapter_auth_users WHERE login_name = $1',
          ['alice'],
        )
      ).rows[0].disabled,
    ).toBe(false);
  }, 120000);

  it('changes another user password only with its current password', async () => {
    const md = (credential: string) => {
      const metadata = new Metadata();

      metadata.set(
        'authorization',
        `Basic ${Buffer.from(credential).toString('base64')}`,
      );

      return metadata;
    };

    const call = (credential: string, currentPassword: string) =>
      new Promise<number>((resolve) =>
        client.changePassword(
          {
            options: {
              loginName: 'root',
              currentPassword,
              newPassword: 'changed-secret',
            },
          },
          md(credential),
          (error) => resolve(error?.code ?? status.OK),
        ),
      );

    expect(await call('alice:pass', 'wrong')).toBe(status.PERMISSION_DENIED);
    expect(await call('alice:pass', 'secret')).toBe(status.OK);
    client.close();
    await app.close();
    await start();
    expect(await call('root:secret', 'changed-secret')).toBe(
      status.UNAUTHENTICATED,
    );
    expect(await call('root:changed-secret', 'changed-secret')).toBe(status.OK);
    await new Promise<void>((resolve, reject) =>
      client.resetPassword(
        { options: { loginName: 'root', newPassword: 'secret' } },
        md('root:changed-secret'),
        (error) => (error ? reject(error) : resolve()),
      ),
    );
  });

  it('updates user profile only for admins and persists it', async () => {
    const call = (credential: string, loginName: string) =>
      new Promise<number>((resolve) => {
        const metadata = new Metadata();

        metadata.set(
          'authorization',
          `Basic ${Buffer.from(credential).toString('base64')}`,
        );
        client.update(
          { options: { loginName, fullName: 'Updated', groups: ['writers'] } },
          metadata,
          (error) => resolve(error?.code ?? status.OK),
        );
      });

    expect(await call('alice:pass', 'alice')).toBe(status.PERMISSION_DENIED);
    expect(await call('root:secret', 'missing')).toBe(status.NOT_FOUND);
    expect(await call('root:secret', 'alice')).toBe(status.OK);
    expect(
      (
        await pool.query(
          'SELECT full_name, groups FROM adapter_auth_users WHERE login_name = $1',
          ['alice'],
        )
      ).rows,
    ).toEqual([{ full_name: 'Updated', groups: ['writers'] }]);
  });

  it('only admin resets passwords and invalidates the old password', async () => {
    const md = (credential: string) => {
      const m = new Metadata();

      m.set(
        'authorization',
        `Basic ${Buffer.from(credential).toString('base64')}`,
      );

      return m;
    };

    const call = (credential: string, loginName: string) =>
      new Promise<number>((resolve) =>
        client.resetPassword(
          { options: { loginName, newPassword: 'newpass' } },
          md(credential),
          (error) => resolve(error?.code ?? status.OK),
        ),
      );

    expect(await call('alice:pass', 'alice')).toBe(status.PERMISSION_DENIED);
    expect(await call('root:secret', 'missing')).toBe(status.NOT_FOUND);
    expect(await call('root:secret', 'alice')).toBe(status.OK);
    expect(await call('alice:pass', 'alice')).toBe(status.UNAUTHENTICATED);
    expect(await call('alice:newpass', 'alice')).toBe(status.PERMISSION_DENIED);
    expect(await call('root:secret', 'alice')).toBe(status.OK);
  });

  it('only admin deletes existing users, invalidating credentials', async () => {
    const call = (credential: string, loginName: string) =>
      new Promise<number>((resolve) => {
        const metadata = new Metadata();

        metadata.set(
          'authorization',
          `Basic ${Buffer.from(credential).toString('base64')}`,
        );
        client.delete({ options: { loginName } }, metadata, (error) =>
          resolve(error?.code ?? status.OK),
        );
      });

    expect(await call('alice:newpass', 'alice')).toBe(status.PERMISSION_DENIED);
    expect(await call('root:secret', 'missing')).toBe(status.NOT_FOUND);
    expect(await call('root:secret', 'alice')).toBe(status.OK);
    expect(await call('alice:newpass', 'root')).toBe(status.UNAUTHENTICATED);
    expect(
      (
        await pool.query(
          'SELECT login_name FROM adapter_auth_users WHERE login_name = $1',
          ['alice'],
        )
      ).rowCount,
    ).toBe(0);
  });

  afterAll(async () => {
    client?.close();
    await app?.close();
    await pool?.end();
    await container?.stop();
    process.env = previous;
  }, 120000);
});
