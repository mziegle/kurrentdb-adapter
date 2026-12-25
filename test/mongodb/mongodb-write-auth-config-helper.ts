import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';

void test('rejects unsafe experimental configuration before connecting', async () => {
  const old = { ...process.env };

  try {
    Object.assign(process.env, {
      NODE_ENV: 'test',
      MONGODB_TEST_WRITE_AUTH: 'true',
      MONGODB_TEST_WRITE_FENCE: 'false',
      EXPERIMENTAL_WRITE_AUTH: 'true',
    });
    const backend = new MongoEventStoreService();

    await assert.rejects(
      backend.onModuleInit(),
      /Unsafe MongoDB test write authorization configuration/,
    );
    await backend.onModuleDestroy();
  } finally {
    process.env = old;
  }
});
