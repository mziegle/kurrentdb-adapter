#!/usr/bin/env node
'use strict';
// Experimental, offline provisioning only. Run after the user-store migration.
const { randomBytes, scrypt: scryptCallback } = require('node:crypto');
const { promisify } = require('node:util');
const { Pool } = require('pg');
const scrypt = promisify(scryptCallback);

async function main() {
  const [login, fullName, ...extra] = process.argv.slice(2);
  if (extra.length || !login || login.includes(':') || !fullName ||
      Buffer.byteLength(login) > 512 || Buffer.byteLength(fullName) > 1024 ||
      login.includes('\0') || fullName.includes('\0') || process.stdin.isTTY ||
      !process.env.POSTGRES_URL || process.env.EVENT_STORE_BACKEND === 'mongodb') {
    throw new Error('invalid input');
  }
  let length = 0;
  const chunks = [];
  for await (const chunk of process.stdin) {
    length += chunk.length;
    if (length > 3500) throw new Error('input too large');
    chunks.push(chunk);
  }
  const bytes = Buffer.concat(chunks);
  const password = bytes.toString('utf8');
  if (!bytes.length || !Buffer.from(password, 'utf8').equals(bytes) || password.includes('\0') ||
      Buffer.byteLength(login) + 1 + bytes.length > 4096) throw new Error('invalid password');
  const salt = randomBytes(16);
  const hash = await scrypt(password, salt, 64);
  const pool = new Pool({ connectionString: process.env.POSTGRES_URL });
  try {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      // Conflicts with all ordinary writes, not just other bootstrap processes.
      await client.query('LOCK TABLE adapter_auth_users IN ACCESS EXCLUSIVE MODE');
      const schema = await client.query(`SELECT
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
      if (!schema.rows[0].valid) throw new Error('incompatible schema');
      // No IF NOT EXISTS: an existing marker always denies reprovisioning.
      await client.query('CREATE TABLE adapter_auth_bootstrap_audit (login_name TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp())');
      const existing = await client.query('SELECT 1 FROM adapter_auth_users LIMIT 1');
      if (existing.rowCount) throw new Error('store not empty');
      await client.query('INSERT INTO adapter_auth_users(login_name,password_salt,password_hash,full_name,disabled,groups,updated_at) VALUES ($1,$2,$3,$4,FALSE,$5,clock_timestamp())', [login, salt, hash, fullName, ['$admins']]);
      // Execute deferred user-table triggers before checking the persisted row.
      await client.query('SET CONSTRAINTS ALL IMMEDIATE');
      const verified = await client.query(`SELECT login_name, full_name, password_salt, password_hash, disabled,
        to_jsonb(u)->'groups' AS groups FROM adapter_auth_users u LIMIT 2`);
      const user = verified.rows[0];
      if (verified.rowCount !== 1 || user.login_name !== login || user.full_name !== fullName || user.disabled !== false ||
          !Buffer.isBuffer(user.password_salt) || user.password_salt.length !== 16 ||
          !Buffer.isBuffer(user.password_hash) || user.password_hash.length !== 64 ||
          !Array.isArray(user.groups) || user.groups.length !== 1 || user.groups[0] !== '$admins') {
        throw new Error('provisioned account unusable');
      }
      const check = await scrypt(password, user.password_salt, 64);
      try {
        if (!require('node:crypto').timingSafeEqual(check, user.password_hash)) throw new Error('provisioned account unusable');
      } finally { check.fill(0); }
      await client.query('INSERT INTO adapter_auth_bootstrap_audit(login_name) VALUES ($1)', [login]);
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally { client.release(); }
  } finally { await pool.end(); bytes.fill(0); hash.fill(0); }
  console.log('Experimental administrator provisioned.');
}
main().catch(() => {
  // Database errors can contain connection details or values; do not print them.
  console.error('Experimental administrator provisioning failed; outcome may be unknown after a database connection failure.');
  process.exitCode = 1;
});
