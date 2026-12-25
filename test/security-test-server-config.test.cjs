// This test is intentionally CommonJS for the node:test runner.
/* eslint-disable typescript/no-require-imports */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
/* eslint-enable typescript/no-require-imports */

const base = {
  ...process.env,
  SECURITY_DISPOSABLE: 'yes', GRPC_URL: '127.0.0.1:12345',
  EXPERIMENTAL_READ_AUTH: 'true', EXPERIMENTAL_WRITE_AUTH: 'true',
  EXPERIMENTAL_USER_MANAGEMENT: 'true', EVENT_STORE_BACKEND: 'postgres',
};

test('test server fails closed before binding for incomplete backend security bundles', () => {
  for (const changes of [
    { EXPERIMENTAL_USER_MANAGEMENT: 'false' },
    { EVENT_STORE_BACKEND: 'mongodb', NODE_ENV: 'test', MONGODB_TEST_WRITE_AUTH: 'false', MONGODB_TEST_WRITE_FENCE: 'true' },
    { EVENT_STORE_BACKEND: 'mongodb', NODE_ENV: 'test', MONGODB_TEST_WRITE_AUTH: 'true', MONGODB_TEST_WRITE_FENCE: 'false' },
    { EVENT_STORE_BACKEND: 'mongodb', NODE_ENV: 'production', MONGODB_TEST_WRITE_AUTH: 'true', MONGODB_TEST_WRITE_FENCE: 'true' },
    { EVENT_STORE_BACKEND: 'mongodb', NODE_ENV: 'test', MONGODB_TEST_WRITE_AUTH: 'true', MONGODB_TEST_WRITE_FENCE: 'true', MONGODB_EXPERIMENTAL_GROUP_COMMIT: 'true' },
  ]) {
    const env = { ...base, ...changes };

    if (env.EVENT_STORE_BACKEND === 'mongodb') {
      env.EXPERIMENTAL_USER_MANAGEMENT = 'false';
    }

    const result = spawnSync(process.execPath, ['test/security-experimental-server.mjs'], {
      cwd: process.cwd(), env, encoding: 'utf8', timeout: 30000,
    });

    assert.equal(result.status, 2, result.stderr);
    assert.match(result.stderr, /test server requires complete security bundle/, result.stderr);
  }
});
