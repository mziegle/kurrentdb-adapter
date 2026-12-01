import { MongoClient } from 'mongodb';
import { acquire, protectedWrite } from './mongodb-fenced-tracer';
import { startMongoElectionFixture } from './mongodb-election-fixture';

describe('test-only fence across a three-node election', () => {
  jest.setTimeout(180_000);
  let replicaSet: Awaited<ReturnType<typeof startMongoElectionFixture>>;
  let oldClient: MongoClient;
  let newClient: MongoClient;

  beforeAll(async () => {
    replicaSet = await startMongoElectionFixture();
    oldClient = new MongoClient(replicaSet.uri);
    newClient = new MongoClient(replicaSet.uri);
    await Promise.all([oldClient.connect(), newClient.connect()]);
    const db = oldClient.db('fence_election');

    await db
      .collection<{
        _id: string;
        owner: string | null;
        epoch: number;
        writes: number;
      }>('fence')
      .insertOne(
        { _id: 'writer', owner: null, epoch: 0, writes: 0 },
        { writeConcern: { w: 'majority', j: true } },
      );
    await db
      .collection('events')
      .createIndex({ position: 1 }, { unique: true });
  });

  afterAll(async () => {
    await oldClient?.close();
    await newClient?.close();
    await replicaSet?.stop();
  });

  it('fences a paused owner after a majority election and preserves acknowledged positions', async () => {
    const oldDb = oldClient.db('fence_election');
    const newDb = newClient.db('fence_election');
    const old = await acquire(oldDb, null, 0, 'old');

    await protectedWrite(oldClient, oldDb, old, 'ack-before');
    const oldPrimary = await replicaSet.primary();
    let release!: () => void;
    let entered!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const pending = protectedWrite(oldClient, oldDb, old, 'stale', async () => {
      entered();
      await gate;
    });
    // Attach the rejection handler immediately, even if election setup fails.
    const stale = pending.then(
      () => ({ committed: true as const }),
      (error: unknown) => ({ committed: false as const, error }),
    );
    let paused = false;

    try {
      await started;
      await replicaSet.pause(oldPrimary);
      paused = true;
      expect(await replicaSet.primary(oldPrimary)).not.toBe(oldPrimary);
      const next = await acquire(newDb, old.owner, old.epoch, 'new');

      expect(next).toEqual({ owner: 'new', epoch: old.epoch + 1 });
      await protectedWrite(newClient, newDb, next, 'ack-after');
      release();
      const result = await stale;

      expect(result.committed).toBe(false);

      if (result.committed) {
        throw new Error('stale owner committed');
      }

      expect(result.error).toBeInstanceOf(Error);
      expect((result.error as Error).message).toBe('fence rejected');
      const events = await newDb
        .collection<{ name: string; position: number }>('events')
        .find({}, { readConcern: { level: 'majority' } })
        .sort({ position: 1 })
        .toArray();

      expect(events.map(({ name, position }) => ({ name, position }))).toEqual([
        { name: 'ack-before', position: 1 },
        { name: 'ack-after', position: 2 },
      ]);
      expect(new Set(events.map((event) => event.position)).size).toBe(
        events.length,
      );
    } finally {
      release();

      if (paused) {
        await replicaSet.unpause(oldPrimary);
      }

      await stale;
    }
  });
});
