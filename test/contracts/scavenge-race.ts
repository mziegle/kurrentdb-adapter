import { Collection, Document } from 'mongodb';
import { Client } from 'pg';
import { PostgresEventStoreService } from '../../src/postgres/postgres-event-store.service';
import { setTimeout as delay } from 'node:timers/promises';
import { jsonEvent } from '@kurrent/kurrentdb-client';
import { POSTGRES_STREAM_WRITE_LOCK_NAMESPACE } from '../../src/postgres/postgres.constants';
import { ScavengeCapableBackend } from './contract-test-context';

type Update = () => Promise<unknown>;

export async function mongoSnapshot(
  backend: ScavengeCapableBackend,
  stream: string,
  update: Update,
) {
  let release!: () => void;
  let observed!: () => void;
  const paused = new Promise<void>((resolve) => (observed = resolve));
  const resume = new Promise<void>((resolve) => (release = resolve));
  // oxlint-disable-next-line typescript/unbound-method
  const original = Collection.prototype.findOne;
  let intercepted = false;
  const spy = jest
    .spyOn(Collection.prototype, 'findOne')
    .mockImplementation(async function (this: Collection, filter, options) {
      const result = (await original.call(
        this,
        filter,
        options,
      )) as Document | null;

      if (
        this.collectionName === 'retention' &&
        filter._id === stream &&
        !intercepted
      ) {
        intercepted = true;
        observed();
        await resume;
      }

      return result;
    });
  let timer: NodeJS.Timeout | undefined;

  let pending: Promise<unknown> | undefined;

  try {
    await backend.startScavenge();
    await Promise.race([
      paused,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error('scavenge timeout')), 10000);
      }),
    ]);
    pending = update();
    const result = await Promise.race([
      pending.then(() => 'completed'),
      delay(150, 'blocked'),
    ]);

    // The MongoDB counter fence must keep the policy change pending.
    expect(result).toBe('blocked');
  } finally {
    clearTimeout(timer);
    release();
    spy.mockRestore();
    await pending;
  }
}

async function waitFor(check: () => Promise<boolean>) {
  const deadline = Date.now() + 10000;

  while (!(await check())) {
    if (Date.now() > deadline) {
      throw new Error('Scavenge interleaving not observed');
    }

    await delay(20);
  }
}

// PostgreSQL snapshots each DELETE statement. Hold the metadata writer until a
// separate eligible event proves collection has reached this isolated database.
export async function postgresSnapshot(
  backend: ScavengeCapableBackend,
  stream: string,
  update: Update,
) {
  const witness = `${stream}-witness`;
  const client = backend.getClient();

  await client.appendToStream(
    witness,
    ['a', 'b'].map((type) => jsonEvent({ type, data: {} })),
  );
  await client.setStreamMetadata(witness, { maxCount: 1 });
  const db = new Client({ connectionString: process.env.POSTGRES_URL });

  await db.connect();
  let pending: Promise<unknown> | undefined;
  // Wait for the entire job, not just its first batch, before releasing the writer.
  const service = PostgresEventStoreService.prototype as unknown as {
    runScavenge: (...args: unknown[]) => Promise<void>;
  };
  const job = jest.spyOn(service, 'runScavenge');

  try {
    await db.query('BEGIN');
    await db.query('SELECT pg_advisory_xact_lock($1, hashtext($2))', [
      POSTGRES_STREAM_WRITE_LOCK_NAMESPACE,
      stream,
    ]);
    pending = update();
    const blocked = async () =>
      !!(
        await db.query(
          'SELECT 1 FROM pg_stat_activity WHERE pg_backend_pid()=ANY(pg_blocking_pids(pid))',
        )
      ).rowCount;

    await Promise.race([
      waitFor(blocked),
      pending.then(() => {
        throw new Error('Metadata write escaped lock');
      }),
    ]);
    const count = async () =>
      (
        await db.query('SELECT 1 FROM stream_events WHERE stream_name=$1', [
          witness,
        ])
      ).rowCount;

    expect(await count()).toBe(2);
    await backend.startScavenge();
    expect(job).toHaveBeenCalledTimes(1);
    await job.mock.results[0].value;
    expect(await count()).toBe(1);
    expect(await blocked()).toBe(true);
  } finally {
    try {
      job.mockRestore();
      await db.query('ROLLBACK');
    } finally {
      await db.end();
      await pending;
    }
  }
}
