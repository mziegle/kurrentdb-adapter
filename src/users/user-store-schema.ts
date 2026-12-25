import { Injectable, OnModuleInit } from '@nestjs/common';
import { Pool } from 'pg';

/** Experimental only; the public server refuses the required opt-ins. */
@Injectable()
export class UserStoreSchema implements OnModuleInit {
  async onModuleInit(): Promise<void> {
    if (
      process.env.EXPERIMENTAL_USER_MANAGEMENT !== 'true' ||
      process.env.EXPERIMENTAL_READ_AUTH !== 'true'
    ) {
      return;
    }

    if (
      !process.env.POSTGRES_URL ||
      process.env.EVENT_STORE_BACKEND === 'mongodb'
    ) {
      throw new Error('Experimental user store requires PostgreSQL');
    }

    const pool = new Pool({ connectionString: process.env.POSTGRES_URL });

    try {
      const client = await pool.connect();

      try {
        await client.query('BEGIN');
        // Transaction-scoped, database-wide serialization, including first creation.
        await client.query(
          "SELECT pg_advisory_xact_lock(hashtext('kurrentdb-adapter:user-store:' || current_schema()))",
        );
        await client.query(`CREATE TABLE IF NOT EXISTS adapter_auth_users (
          login_name TEXT PRIMARY KEY,
          password_salt BYTEA NOT NULL,
          password_hash BYTEA NOT NULL,
          full_name TEXT NOT NULL DEFAULT '',
          disabled BOOLEAN NOT NULL DEFAULT FALSE,
          groups TEXT[] NOT NULL DEFAULT '{}',
          updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        )`);
        await client.query(`ALTER TABLE adapter_auth_users
          ADD COLUMN IF NOT EXISTS full_name TEXT NOT NULL DEFAULT '',
          ADD COLUMN IF NOT EXISTS disabled BOOLEAN NOT NULL DEFAULT FALSE,
          ADD COLUMN IF NOT EXISTS groups TEXT[] NOT NULL DEFAULT '{}',
          ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`);
        const result = await client.query<{ valid: boolean }>(`SELECT
          (SELECT count(*) = 7 FROM pg_attribute a
           JOIN (VALUES ('login_name','text'), ('password_salt','bytea'),
             ('password_hash','bytea'), ('full_name','text'), ('disabled','boolean'),
             ('groups','text[]'), ('updated_at','timestamp with time zone')) AS expected(name, type)
             ON a.attname = expected.name AND format_type(a.atttypid, a.atttypmod) = expected.type
           WHERE a.attrelid = 'adapter_auth_users'::regclass AND a.attnotnull AND NOT a.attisdropped)
          AND (SELECT count(*) = 4 FROM pg_attribute a WHERE a.attrelid = 'adapter_auth_users'::regclass
            AND a.attname IN ('full_name', 'disabled', 'groups', 'updated_at') AND a.atthasdef AND NOT a.attisdropped)
          AND EXISTS (SELECT 1 FROM pg_index i JOIN pg_attribute a
            ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
            WHERE i.indrelid = 'adapter_auth_users'::regclass AND i.indisprimary
              AND i.indnkeyatts = 1 AND a.attname = 'login_name') AS valid`);

        if (!result.rows[0].valid) {
          throw new Error('Incompatible experimental user store schema');
        }

        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK');
        throw error;
      } finally {
        client.release();
      }
    } finally {
      await pool.end();
    }
  }
}
