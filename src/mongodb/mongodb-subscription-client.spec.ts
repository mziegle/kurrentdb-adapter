import { MongoInfrastructureService } from './mongodb-infrastructure.service';

// No network is opened: these assertions use the driver's public options.
test('bounds only the dedicated notification client, not transaction sockets', async () => {
  const infrastructure = new MongoInfrastructureService(
    'mongodb://127.0.0.1:27017/?socketTimeoutMS=0&serverSelectionTimeoutMS=30000&waitQueueTimeoutMS=0',
    'subscription_shutdown',
  );
  const writer = infrastructure.getClient();
  const db = infrastructure.getSubscriptionDatabase();

  try {
    expect(db.databaseName).toBe('subscription_shutdown');
    expect(db.client).not.toBe(writer);
    expect(infrastructure.getSubscriptionDatabase().client).toBe(db.client);
    expect(db.client.options).toMatchObject({
      connectTimeoutMS: 2000,
      socketTimeoutMS: 5000,
      serverSelectionTimeoutMS: 20_000,
      waitQueueTimeoutMS: 5000,
    });
    expect(db.client.options.waitQueueTimeoutMS).toBeGreaterThan(
      db.client.options.connectTimeoutMS,
    );
    expect(writer.options).toMatchObject({
      socketTimeoutMS: 0,
      serverSelectionTimeoutMS: 30_000,
      waitQueueTimeoutMS: 0,
      writeConcern: { w: 'majority', j: true },
    });
    const closeSubscription = jest.spyOn(db.client, 'close');
    const closeWriter = jest.spyOn(writer, 'close');

    await infrastructure.closeSubscriptionClient();
    expect(closeSubscription).toHaveBeenCalledTimes(1);
    expect(closeWriter).not.toHaveBeenCalled();
  } finally {
    await infrastructure.close();
  }
});
