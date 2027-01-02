import { status } from '@grpc/grpc-js';
import { MongoEventStoreService } from '../mongodb/mongodb-event-store.service';
import { PostgresEventStoreService } from '../postgres/postgres-event-store.service';
import { PostgresInfrastructureService } from '../postgres/postgres-infrastructure.service';
import { PostgresProtocolService } from '../postgres/postgres-protocol.service';
import { PostgresSubscriptionService } from '../postgres/postgres-subscription.service';

const missing = { options: { scavengeId: 'missing' } };

it('does not acknowledge an unknown PostgreSQL scavenge', async () => {
  const store = new PostgresEventStoreService(
    new PostgresInfrastructureService(),
    new PostgresProtocolService(),
    new PostgresSubscriptionService(),
  );

  try {
    await expect(
      Promise.resolve().then(() => store.stopScavenge(missing)),
    ).rejects.toMatchObject({ code: status.NOT_FOUND });
  } finally {
    await store.onModuleDestroy();
  }
});

it.each([
  ['false', status.UNIMPLEMENTED],
  ['true', status.NOT_FOUND],
] as const)(
  'checks the MongoDB scavenge capability before stopping (%s)',
  async (enabled, code) => {
    const key = 'MONGODB_UNSAFE_ENABLE_SCAVENGE';
    const original = process.env[key];

    try {
      process.env[key] = enabled;
      const store = new MongoEventStoreService();

      await expect(
        Promise.resolve().then(() => store.stopScavenge(missing)),
      ).rejects.toMatchObject({ code });
    } finally {
      if (original === undefined) {
        delete process.env[key];
      } else {
        process.env[key] = original;
      }
    }
  },
);
