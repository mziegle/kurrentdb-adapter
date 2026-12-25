import {
  PostgreSqlContainer,
  StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import { Pool } from 'pg';
import { spawn } from 'node:child_process';
import { UserStoreSchema } from './user-store-schema';
import { PostgresPrincipalService } from '../security/principal.service';
import { Metadata } from '@grpc/grpc-js';

jest.setTimeout(120000);
describe('experimental administrator bootstrap', () => {
  let container: StartedPostgreSqlContainer;
  let pool: Pool;
  const previous = { ...process.env };

  beforeAll(async () => {
    container = await new PostgreSqlContainer('postgres:16-alpine').start();
    process.env.POSTGRES_URL = container.getConnectionUri();
    process.env.EVENT_STORE_BACKEND = 'postgres';
    process.env.EXPERIMENTAL_READ_AUTH = 'true';
    process.env.EXPERIMENTAL_USER_MANAGEMENT = 'true';
    pool = new Pool({ connectionString: process.env.POSTGRES_URL });
    await new UserStoreSchema().onModuleInit();
  });
  afterAll(async () => {
    await pool?.end();
    await container?.stop();
    process.env = previous;
  });

  function run(
    login: string,
    password: string,
  ): Promise<{ code: number | null; output: string }> {
    return new Promise((resolve, reject) => {
      const p = spawn(
        process.execPath,
        ['scripts/bootstrap-admin.cjs', login, 'Initial Administrator'],
        { env: process.env },
      );
      let output = '';

      p.stdout.on('data', (b) => (output += b));
      p.stderr.on('data', (b) => (output += b));
      p.on('error', reject);
      p.on('close', (code) => resolve({ code, output }));

      p.stdin.end(password);
    });
  }

  it('creates an enabled authenticating admin even with a legacy disabled default', async () => {
    await pool.query(
      'ALTER TABLE adapter_auth_users ALTER COLUMN disabled SET DEFAULT true',
    );

    try {
      const result = await run('legacy', 'legacy secret');

      expect(result.code).toBe(0);
      expect(
        (
          await pool.query(
            "SELECT disabled FROM adapter_auth_users WHERE login_name = 'legacy'",
          )
        ).rows,
      ).toEqual([{ disabled: false }]);
      const principal = new PostgresPrincipalService();
      const metadata = new Metadata();

      metadata.set(
        'authorization',
        'Basic ' + Buffer.from('legacy:legacy secret').toString('base64'),
      );

      try {
        await expect(principal.authenticate(metadata)).resolves.toMatchObject({
          login: 'legacy',
          groups: ['$admins'],
        });
      } finally {
        await principal.onModuleDestroy();
      }
    } finally {
      await pool.query('DROP TABLE IF EXISTS adapter_auth_bootstrap_audit');
      await pool.query('DELETE FROM adapter_auth_users');
      await pool.query(
        'ALTER TABLE adapter_auth_users ALTER COLUMN disabled SET DEFAULT false',
      );
    }
  });

  it.each([
    [
      'wrong type',
      'ALTER TABLE adapter_auth_users ALTER COLUMN full_name TYPE varchar',
      'ALTER TABLE adapter_auth_users ALTER COLUMN full_name TYPE text',
    ],
    [
      'missing default',
      'ALTER TABLE adapter_auth_users ALTER COLUMN groups DROP DEFAULT',
      "ALTER TABLE adapter_auth_users ALTER COLUMN groups SET DEFAULT '{}'",
    ],
  ])(
    'rejects %s without a persistent marker',
    async (_label, damage, restore) => {
      await pool.query(damage);

      try {
        const result = await run('invalid-schema', 'private secret');

        expect(result.code).toBe(1);
        expect(result.output).not.toContain('private secret');
        expect(
          (await pool.query('SELECT * FROM adapter_auth_users')).rowCount,
        ).toBe(0);
        expect(
          (
            await pool.query<{ relation: string | null }>(
              "SELECT to_regclass('adapter_auth_bootstrap_audit') AS relation",
            )
          ).rows[0].relation,
        ).toBeNull();
      } finally {
        await pool.query(restore);
      }
    },
  );

  it('rolls back if a trigger makes the inserted account unusable', async () => {
    await pool.query(`CREATE FUNCTION bootstrap_disable_test() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN NEW.disabled := true; RETURN NEW; END $$`);
    await pool.query(
      'CREATE TRIGGER bootstrap_disable_test BEFORE INSERT ON adapter_auth_users FOR EACH ROW EXECUTE FUNCTION bootstrap_disable_test()',
    );

    try {
      expect((await run('triggered', 'private secret')).code).toBe(1);
      expect(
        (await pool.query('SELECT * FROM adapter_auth_users')).rowCount,
      ).toBe(0);
      expect(
        (
          await pool.query<{ relation: string | null }>(
            "SELECT to_regclass('adapter_auth_bootstrap_audit') AS relation",
          )
        ).rows[0].relation,
      ).toBeNull();
    } finally {
      await pool.query(
        'DROP TRIGGER bootstrap_disable_test ON adapter_auth_users',
      );
      await pool.query('DROP FUNCTION bootstrap_disable_test()');
    }
  });

  it('rolls back when a deferred trigger disables the new account', async () => {
    await pool.query(`CREATE FUNCTION bootstrap_deferred_test() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN UPDATE adapter_auth_users SET disabled = true WHERE login_name = NEW.login_name; RETURN NULL; END $$`);
    await pool.query(
      'CREATE CONSTRAINT TRIGGER bootstrap_deferred_test AFTER INSERT ON adapter_auth_users DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION bootstrap_deferred_test()',
    );

    try {
      expect((await run('deferred', 'private secret')).code).toBe(1);
      expect(
        (await pool.query('SELECT * FROM adapter_auth_users')).rowCount,
      ).toBe(0);
      expect(
        (
          await pool.query<{ relation: string | null }>(
            "SELECT to_regclass('adapter_auth_bootstrap_audit') AS relation",
          )
        ).rows[0].relation,
      ).toBeNull();
    } finally {
      await pool.query(
        'DROP TRIGGER bootstrap_deferred_test ON adapter_auth_users',
      );
      await pool.query('DROP FUNCTION bootstrap_deferred_test()');
      await pool.query('DROP TABLE IF EXISTS adapter_auth_bootstrap_audit');
      await pool.query('DELETE FROM adapter_auth_users');
    }
  });

  it.each([false, true])(
    'rolls back an extra user inserted by an after trigger (deferred: %s)',
    async (deferred) => {
      await pool.query(`CREATE FUNCTION bootstrap_extra_test() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF NEW.login_name = 'triggered' THEN
            INSERT INTO adapter_auth_users(login_name, password_salt, password_hash, groups)
            VALUES ('extra', NEW.password_salt, NEW.password_hash, ARRAY['$admins']);
          END IF;
          RETURN NULL;
        END $$`);
      await pool.query(
        deferred
          ? 'CREATE CONSTRAINT TRIGGER bootstrap_extra_test AFTER INSERT ON adapter_auth_users DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION bootstrap_extra_test()'
          : 'CREATE TRIGGER bootstrap_extra_test AFTER INSERT ON adapter_auth_users FOR EACH ROW EXECUTE FUNCTION bootstrap_extra_test()',
      );

      try {
        expect((await run('triggered', 'private secret')).code).toBe(1);
        expect(
          (await pool.query('SELECT * FROM adapter_auth_users')).rowCount,
        ).toBe(0);
        expect(
          (
            await pool.query<{ relation: string | null }>(
              "SELECT to_regclass('adapter_auth_bootstrap_audit') AS relation",
            )
          ).rows[0].relation,
        ).toBeNull();
      } finally {
        await pool.query(
          'DROP TRIGGER bootstrap_extra_test ON adapter_auth_users',
        );
        await pool.query('DROP FUNCTION bootstrap_extra_test()');
        await pool.query('DROP TABLE IF EXISTS adapter_auth_bootstrap_audit');
        await pool.query('DELETE FROM adapter_auth_users');
      }
    },
  );

  it('refuses a populated store without leaving an audit marker', async () => {
    await pool.query(
      "INSERT INTO adapter_auth_users(login_name,password_salt,password_hash) VALUES ('existing', decode('01','hex'), decode('02','hex'))",
    );
    expect((await run('other', 'a sufficiently long secret')).code).toBe(1);
    expect(
      (await pool.query('SELECT login_name FROM adapter_auth_users')).rows,
    ).toEqual([{ login_name: 'existing' }]);
    expect(
      (
        await pool.query<{ relation: string | null }>(
          "SELECT to_regclass('adapter_auth_bootstrap_audit') AS relation",
        )
      ).rows[0].relation,
    ).toBeNull();
    await pool.query('DELETE FROM adapter_auth_users');
  });

  it('creates exactly one administrator despite concurrent invocations, and cannot be repeated after deletion', async () => {
    const results = await Promise.all([
      run('one', 'a sufficiently long secret one'),
      run('two', 'a sufficiently long secret two'),
    ]);

    expect(results.map((x) => x.code).sort()).toEqual([0, 1]);
    expect(results.map((x) => x.output).join('')).not.toContain(
      'a sufficiently long secret',
    );
    const rows = (
      await pool.query<{
        login_name: string;
        groups: string[];
        password_hash: Buffer;
      }>('SELECT login_name, groups, password_hash FROM adapter_auth_users')
    ).rows;

    expect(rows).toHaveLength(1);
    expect(rows[0].groups).toEqual(['$admins']);
    expect(rows[0].password_hash).toHaveLength(64);
    await new UserStoreSchema().onModuleInit(); // simulate module restart
    const principal = new PostgresPrincipalService();
    const metadata = new Metadata();
    const password =
      rows[0].login_name === 'one'
        ? 'a sufficiently long secret one'
        : 'a sufficiently long secret two';

    metadata.set(
      'authorization',
      'Basic ' +
        Buffer.from(rows[0].login_name + ':' + password).toString('base64'),
    );
    await expect(principal.authenticate(metadata)).resolves.toMatchObject({
      login: rows[0].login_name,
      groups: ['$admins'],
    });
    await principal.onModuleDestroy();
    await pool.query('DELETE FROM adapter_auth_users');
    expect((await run('three', 'another sufficiently long secret')).code).toBe(
      1,
    );
    expect(
      (await pool.query('SELECT * FROM adapter_auth_users')).rowCount,
    ).toBe(0);
    expect(
      (await pool.query('SELECT login_name FROM adapter_auth_bootstrap_audit'))
        .rows,
    ).toEqual([{ login_name: rows[0].login_name }]);
  });
});
