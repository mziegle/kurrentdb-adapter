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
import { Pool, PoolClient } from 'pg';
import { scryptSync } from 'node:crypto';
import { join } from 'node:path';
import { getFreePort } from '../../test/util/get-free-port';
import { UsersModule } from './users.module';
import { PostgresPrincipalService } from '../security/principal.service';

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
      "CREATE TABLE adapter_auth_users (login_name TEXT PRIMARY KEY, password_salt BYTEA NOT NULL, password_hash BYTEA NOT NULL, full_name TEXT NOT NULL DEFAULT '', disabled BOOLEAN NOT NULL DEFAULT FALSE, groups TEXT[] NOT NULL DEFAULT '{}')",
    );
    await pool.query(
      'ALTER TABLE adapter_auth_users ADD COLUMN updated_at timestamptz NOT NULL DEFAULT clock_timestamp()',
    );
    const salt = Buffer.from('0123456789abcdef');

    await pool.query(
      'INSERT INTO adapter_auth_users(login_name,password_salt,password_hash,groups) VALUES ($1,$2,$3,$4)',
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

  it('rejects an admin mutation after the administrator is disabled', async () => {
    await start();
    const salt = Buffer.from('0123456789abcdef');

    await pool.query(
      'INSERT INTO adapter_auth_users(login_name,password_salt,password_hash,full_name) VALUES ($1,$2,$3,$4)',
      ['target', salt, scryptSync('pass', salt, 64), 'Before'],
    );
    let release!: () => void;
    let reached!: () => void;
    const waiting = new Promise<void>((resolve) => {
      reached = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    // The original method is explicitly invoked with its instance below.
    // eslint-disable-next-line typescript/unbound-method
    const original = PostgresPrincipalService.prototype.authenticate;
    const spy = jest
      .spyOn(PostgresPrincipalService.prototype, 'authenticate')
      .mockImplementation(async function (
        this: PostgresPrincipalService,
        metadata: Metadata | undefined,
        db?: PoolClient,
      ) {
        const principal = (await original.call(
          this,
          metadata,
          db,
        )) as import('../security/principal.service').AuthenticatedPrincipal;

        reached();
        await gate;

        return principal;
      });
    const md = new Metadata();

    md.set(
      'authorization',
      `Basic ${Buffer.from('root:secret').toString('base64')}`,
    );
    const response = new Promise<number>((resolve) => {
      client.update(
        { options: { loginName: 'target', fullName: 'After', groups: [] } },
        md,
        (error) => resolve(error?.code ?? status.OK),
      );
    });

    try {
      await Promise.race([
        waiting,
        new Promise<never>((_, reject) =>
          setTimeout(
            () => reject(new Error('authentication gate timed out')),
            5000,
          ).unref(),
        ),
      ]);
      await pool.query(
        "UPDATE adapter_auth_users SET disabled = TRUE WHERE login_name = 'root'",
      );
    } finally {
      release();
    }

    try {
      expect(await response).toBe(status.UNAUTHENTICATED);
      expect(
        (
          await pool.query<{ full_name: string }>(
            "SELECT full_name FROM adapter_auth_users WHERE login_name = 'target'",
          )
        ).rows[0].full_name,
      ).toBe('Before');
    } finally {
      spy.mockRestore();
    }
  }, 30000);

  it('rejects create after the administrator group is revoked', async () => {
    await pool.query(
      "UPDATE adapter_auth_users SET disabled = FALSE, groups = ARRAY['$admins'] WHERE login_name = 'root'",
    );
    let release!: () => void;
    let reached!: () => void;
    const waiting = new Promise<void>((resolve) => {
      reached = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    // The original method is explicitly invoked with its instance below.
    // eslint-disable-next-line typescript/unbound-method
    const original = PostgresPrincipalService.prototype.authenticate;
    const spy = jest
      .spyOn(PostgresPrincipalService.prototype, 'authenticate')
      .mockImplementation(async function (
        this: PostgresPrincipalService,
        metadata: Metadata | undefined,
        db?: PoolClient,
      ) {
        const principal = (await original.call(
          this,
          metadata,
          db,
        )) as import('../security/principal.service').AuthenticatedPrincipal;

        if (!db) {
          reached();
          await gate;
        }

        return principal;
      });
    const md = new Metadata();

    md.set(
      'authorization',
      `Basic ${Buffer.from('root:secret').toString('base64')}`,
    );
    const response = new Promise<number>((resolve) => {
      client.create(
        {
          options: {
            loginName: 'new-user',
            fullName: 'New',
            password: 'pass',
            groups: [],
          },
        },
        md,
        (error) => resolve(error?.code ?? status.OK),
      );
    });

    try {
      await Promise.race([
        waiting,
        new Promise<never>((_, reject) =>
          setTimeout(
            () => reject(new Error('authentication gate timed out')),
            5000,
          ).unref(),
        ),
      ]);
      await pool.query(
        "UPDATE adapter_auth_users SET groups = ARRAY[]::text[] WHERE login_name = 'root'",
      );
    } finally {
      release();
    }

    try {
      expect(await response).toBe(status.PERMISSION_DENIED);
      expect(
        (
          await pool.query(
            "SELECT 1 FROM adapter_auth_users WHERE login_name = 'new-user'",
          )
        ).rowCount,
      ).toBe(0);
    } finally {
      spy.mockRestore();
    }
  }, 30000);

  it.each(['delete', 'disable', 'enable', 'resetPassword'] as const)(
    'rejects %s after admin group revocation without changing the target',
    async (method) => {
      await pool.query(
        "UPDATE adapter_auth_users SET disabled = FALSE, groups = ARRAY['$admins'] WHERE login_name = 'root'",
      );
      const before = (
        await pool.query<Record<string, unknown>>(
          "SELECT * FROM adapter_auth_users WHERE login_name = 'target'",
        )
      ).rows[0];
      let release!: () => void;
      let reached!: () => void;
      const waiting = new Promise<void>((resolve) => {
        reached = resolve;
      });
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      // The original method is explicitly invoked with its instance below.
      // eslint-disable-next-line typescript/unbound-method
      const original = PostgresPrincipalService.prototype.authenticate;
      const spy = jest
        .spyOn(PostgresPrincipalService.prototype, 'authenticate')
        .mockImplementation(async function (
          this: PostgresPrincipalService,
          metadata: Metadata | undefined,
          db?: PoolClient,
        ) {
          const principal = (await original.call(
            this,
            metadata,
            db,
          )) as import('../security/principal.service').AuthenticatedPrincipal;

          if (!db) {
            reached();
            await gate;
          }

          return principal;
        });
      const md = new Metadata();

      md.set(
        'authorization',
        `Basic ${Buffer.from('root:secret').toString('base64')}`,
      );
      const response = new Promise<number>((resolve) => {
        client[method](
          { options: { loginName: 'target', newPassword: 'new' } },
          md,
          (error) => resolve(error?.code ?? status.OK),
        );
      });

      try {
        await Promise.race([
          waiting,
          new Promise<never>((_, reject) =>
            setTimeout(
              () => reject(new Error('authentication gate timed out')),
              5000,
            ).unref(),
          ),
        ]);
        await pool.query(
          "UPDATE adapter_auth_users SET groups = ARRAY[]::text[] WHERE login_name = 'root'",
        );
      } finally {
        release();
      }

      try {
        expect(await response).toBe(status.PERMISSION_DENIED);
        expect(
          (
            await pool.query(
              "SELECT * FROM adapter_auth_users WHERE login_name = 'target'",
            )
          ).rows[0],
        ).toEqual(before);
      } finally {
        spy.mockRestore();
      }
    },
    30000,
  );

  it.each(['disabled', 'password', 'deleted'] as const)(
    'rejects changePassword when its actor is %s before mutation',
    async (revocation) => {
      const salt = Buffer.from('0123456789abcdef');

      await pool.query(
        "INSERT INTO adapter_auth_users(login_name,password_salt,password_hash,groups) VALUES ('root',$1,$2,ARRAY['$admins']) ON CONFLICT (login_name) DO UPDATE SET disabled = FALSE, password_salt = $1, password_hash = $2",
        [salt, scryptSync('secret', salt, 64)],
      );
      const before = (
        await pool.query<Record<string, unknown>>(
          "SELECT * FROM adapter_auth_users WHERE login_name = 'target'",
        )
      ).rows[0];
      let release!: () => void;
      let reached!: () => void;
      const waiting = new Promise<void>((resolve) => {
        reached = resolve;
      });
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      // eslint-disable-next-line typescript/unbound-method
      const original = PostgresPrincipalService.prototype.authenticate;
      const spy = jest
        .spyOn(PostgresPrincipalService.prototype, 'authenticate')
        .mockImplementation(async function (
          this: PostgresPrincipalService,
          metadata: Metadata | undefined,
          db?: PoolClient,
        ) {
          const actor = (await original.call(
            this,
            metadata,
            db,
          )) as import('../security/principal.service').AuthenticatedPrincipal;

          if (!db) {
            reached();
            await gate;
          }

          return actor;
        });
      const md = new Metadata();

      md.set(
        'authorization',
        `Basic ${Buffer.from('root:secret').toString('base64')}`,
      );
      const response = new Promise<number>((resolve) =>
        client.changePassword(
          {
            options: {
              loginName: 'target',
              currentPassword: 'pass',
              newPassword: 'new',
            },
          },
          md,
          (error) => resolve(error?.code ?? status.OK),
        ),
      );

      try {
        await Promise.race([
          waiting,
          new Promise<never>((_, reject) =>
            setTimeout(
              () => reject(new Error('authentication gate timed out')),
              5000,
            ).unref(),
          ),
        ]);

        if (revocation === 'disabled') {
          await pool.query(
            "UPDATE adapter_auth_users SET disabled = TRUE WHERE login_name = 'root'",
          );
        } else if (revocation === 'password') {
          await pool.query(
            "UPDATE adapter_auth_users SET password_hash = $1 WHERE login_name = 'root'",
            [scryptSync('revoked', salt, 64)],
          );
        } else {
          await pool.query(
            "DELETE FROM adapter_auth_users WHERE login_name = 'root'",
          );
        }
      } finally {
        release();
      }

      try {
        expect(await response).toBe(status.UNAUTHENTICATED);
        expect(
          (
            await pool.query(
              "SELECT * FROM adapter_auth_users WHERE login_name = 'target'",
            )
          ).rows[0],
        ).toEqual(before);
      } finally {
        spy.mockRestore();
      }
    },
    30000,
  );

  it('serializes opposite-direction password changes without deadlock', async () => {
    const salt = Buffer.from('0123456789abcdef');

    await pool.query(
      "INSERT INTO adapter_auth_users(login_name,password_salt,password_hash,groups) VALUES ('root',$1,$2,ARRAY['$admins']) ON CONFLICT (login_name) DO UPDATE SET disabled = FALSE, password_salt = $1, password_hash = $2",
      [salt, scryptSync('secret', salt, 64)],
    );
    let release!: () => void;
    let reached!: () => void;
    let count = 0;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const waiting = new Promise<void>((resolve) => {
      reached = resolve;
    });
    // eslint-disable-next-line typescript/unbound-method
    const original = PostgresPrincipalService.prototype.authenticate;
    const spy = jest
      .spyOn(PostgresPrincipalService.prototype, 'authenticate')
      .mockImplementation(async function (
        this: PostgresPrincipalService,
        metadata: Metadata | undefined,
        db?: PoolClient,
      ) {
        const actor = (await original.call(
          this,
          metadata,
          db,
        )) as import('../security/principal.service').AuthenticatedPrincipal;

        if (!db) {
          if (++count === 2) {
            reached();
          }

          await gate;
        }

        return actor;
      });

    const call = (
      credential: string,
      loginName: string,
      currentPassword: string,
    ) => {
      const md = new Metadata();

      md.set(
        'authorization',
        `Basic ${Buffer.from(credential).toString('base64')}`,
      );

      return new Promise<number>((resolve) =>
        client.changePassword(
          { options: { loginName, currentPassword, newPassword: 'new' } },
          md,
          (error) => resolve(error?.code ?? status.OK),
        ),
      );
    };

    const responses = Promise.all([
      call('root:secret', 'target', 'pass'),
      call('target:pass', 'root', 'secret'),
    ]);

    try {
      await Promise.race([
        waiting,
        new Promise<never>((_, reject) =>
          setTimeout(
            () => reject(new Error('authentication gate timed out')),
            5000,
          ).unref(),
        ),
      ]);
    } finally {
      release();
    }

    try {
      expect((await responses).sort((a, b) => a - b)).toEqual([
        status.OK,
        status.UNAUTHENTICATED,
      ]);
    } finally {
      spy.mockRestore();
      await pool.query(
        "UPDATE adapter_auth_users SET password_salt = $1, password_hash = CASE WHEN login_name = 'root' THEN $2::bytea ELSE $3::bytea END WHERE login_name IN ('root', 'target')",
        [salt, scryptSync('secret', salt, 64), scryptSync('pass', salt, 64)],
      );
    }
  }, 15000);

  it.each(['root', 'target'])(
    'times out a blocked %s lock during changePassword without mutation',
    async (blocked) => {
      const salt = Buffer.from('0123456789abcdef');

      await pool.query(
        "INSERT INTO adapter_auth_users(login_name,password_salt,password_hash,groups) VALUES ('root',$1,$2,ARRAY['$admins']) ON CONFLICT (login_name) DO UPDATE SET disabled = FALSE, password_salt = $1, password_hash = $2, groups = ARRAY['$admins']",
        [salt, scryptSync('secret', salt, 64)],
      );
      const before = (
        await pool.query<Record<string, unknown>>(
          "SELECT * FROM adapter_auth_users WHERE login_name = 'target'",
        )
      ).rows[0];
      const blocker = await pool.connect();
      const md = new Metadata();

      md.set(
        'authorization',
        `Basic ${Buffer.from('root:secret').toString('base64')}`,
      );

      try {
        await blocker.query('BEGIN');
        await blocker.query(
          'SELECT 1 FROM adapter_auth_users WHERE login_name = $1 FOR UPDATE',
          [blocked],
        );
        const code = await new Promise<number>((resolve) =>
          client.changePassword(
            {
              options: {
                loginName: 'target',
                currentPassword: 'pass',
                newPassword: 'new',
              },
            },
            md,
            (error) => resolve(error?.code ?? status.OK),
          ),
        );

        expect(code).toBe(status.UNAVAILABLE);
        expect(
          (
            await pool.query(
              "SELECT * FROM adapter_auth_users WHERE login_name = 'target'",
            )
          ).rows[0],
        ).toEqual(before);
      } finally {
        await blocker.query('ROLLBACK');
        blocker.release();
      }
    },
    15000,
  );

  it('times out a blocked target lock without changing the user', async () => {
    await pool.query(
      "UPDATE adapter_auth_users SET disabled = FALSE, groups = ARRAY['$admins'] WHERE login_name = 'root'",
    );
    const blocker = await pool.connect();
    const md = new Metadata();

    md.set(
      'authorization',
      `Basic ${Buffer.from('root:secret').toString('base64')}`,
    );

    try {
      await blocker.query('BEGIN');
      await blocker.query(
        "SELECT 1 FROM adapter_auth_users WHERE login_name = 'target' FOR UPDATE",
      );
      const code = await new Promise<number>((resolve) =>
        client.delete({ options: { loginName: 'target' } }, md, (error) =>
          resolve(error?.code ?? status.OK),
        ),
      );

      expect(code).toBe(status.UNAVAILABLE);
      expect(
        (
          await blocker.query(
            "SELECT 1 FROM adapter_auth_users WHERE login_name = 'target'",
          )
        ).rowCount,
      ).toBe(1);
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  }, 15000);

  afterAll(async () => {
    client?.close();
    await app?.close();
    await pool?.end();
    await container?.stop();
    process.env = previous;
  }, 120000);
});
