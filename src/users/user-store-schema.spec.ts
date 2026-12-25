import { Test } from '@nestjs/testing';
import {
  PostgreSqlContainer,
  StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import { Pool } from 'pg';
import { UsersModule } from './users.module';

describe('experimental user store provisioning', () => {
  let container: StartedPostgreSqlContainer;
  let pool: Pool;
  const previous = { ...process.env };

  beforeAll(async () => {
    container = await new PostgreSqlContainer('postgres:16-alpine').start();
    process.env.POSTGRES_URL = container.getConnectionUri();
    process.env.EVENT_STORE_BACKEND = 'postgres';
    pool = new Pool({ connectionString: process.env.POSTGRES_URL });
  }, 120000);

  beforeEach(async () => {
    await pool.query('DROP TABLE IF EXISTS adapter_auth_users');
    process.env.EXPERIMENTAL_READ_AUTH = 'true';
    process.env.EXPERIMENTAL_USER_MANAGEMENT = 'true';
  });

  afterAll(async () => {
    process.env = previous;
    await pool?.end();
    await container?.stop();
  });

  async function initialize() {
    const module = await Test.createTestingModule({
      imports: [UsersModule],
    }).compile();

    try {
      await module.init();
    } finally {
      await module.close();
    }
  }

  it('creates a new store with concurrent initializations and preserves records on restart', async () => {
    await Promise.all(Array.from({ length: 8 }, () => initialize()));
    await pool.query(
      "INSERT INTO adapter_auth_users(login_name,password_salt,password_hash,full_name,groups) VALUES ('old', decode('01','hex'), decode('02','hex'), 'Old', ARRAY['group'])",
    );
    const before = (await pool.query('SELECT * FROM adapter_auth_users')).rows;

    await initialize();
    expect((await pool.query('SELECT * FROM adapter_auth_users')).rows).toEqual(
      before,
    );
  });

  it('migrates a legacy user without altering existing values', async () => {
    await pool.query(
      'CREATE TABLE adapter_auth_users (login_name TEXT PRIMARY KEY, password_salt BYTEA NOT NULL, password_hash BYTEA NOT NULL, disabled BOOLEAN NOT NULL DEFAULT FALSE)',
    );
    await pool.query(
      "INSERT INTO adapter_auth_users VALUES ('old', decode('01','hex'), decode('02','hex'), true)",
    );
    await Promise.all(Array.from({ length: 8 }, () => initialize()));
    const row = (
      await pool.query<{ updated_at: Date }>('SELECT * FROM adapter_auth_users')
    ).rows[0];

    expect(row).toMatchObject({
      login_name: 'old',
      password_salt: Buffer.from([1]),
      password_hash: Buffer.from([2]),
      disabled: true,
      full_name: '',
      groups: [],
    });
    expect(row.updated_at).toBeInstanceOf(Date);
    await initialize();
    expect(
      (await pool.query('SELECT * FROM adapter_auth_users')).rows[0],
    ).toEqual(row);
  });

  it('rolls back additions and fails startup for an incompatible legacy schema', async () => {
    await pool.query(
      'CREATE TABLE adapter_auth_users (login_name TEXT PRIMARY KEY, password_salt TEXT NOT NULL, password_hash BYTEA NOT NULL)',
    );
    await expect(initialize()).rejects.toThrow(
      'Incompatible experimental user store schema',
    );
    const columns = await pool.query<{ column_name: string }>(
      "SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'adapter_auth_users' ORDER BY column_name",
    );

    expect(columns.rows.map((row) => row.column_name)).toEqual([
      'login_name',
      'password_hash',
      'password_salt',
    ]);
  });

  it('rejects existing columns without defaults required for new users', async () => {
    await pool.query(
      "CREATE TABLE adapter_auth_users (login_name TEXT PRIMARY KEY, password_salt BYTEA NOT NULL, password_hash BYTEA NOT NULL, full_name TEXT NOT NULL, disabled BOOLEAN NOT NULL DEFAULT FALSE, groups TEXT[] NOT NULL DEFAULT '{}', updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp())",
    );
    await expect(initialize()).rejects.toThrow(
      'Incompatible experimental user store schema',
    );
  });

  it('does not provision without both explicit flags', async () => {
    delete process.env.EXPERIMENTAL_USER_MANAGEMENT;
    await initialize();
    process.env.EXPERIMENTAL_USER_MANAGEMENT = 'true';
    process.env.EXPERIMENTAL_READ_AUTH = 'false';
    await initialize();
    expect(
      (
        await pool.query<{ relation: string | null }>(
          "SELECT to_regclass('adapter_auth_users') AS relation",
        )
      ).rows[0].relation,
    ).toBeNull();
  });
});
