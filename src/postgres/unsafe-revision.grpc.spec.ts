import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  PostgreSqlContainer,
  StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import {
  BACKWARDS,
  END,
  START,
  KurrentDBClient,
  jsonEvent,
} from '@kurrent/kurrentdb-client';
import { join } from 'node:path';
import { Pool } from 'pg';
import { AppModule } from '../app.module';
import { getFreePort } from '../../test/util/get-free-port';

describe('PostgreSQL unsafe revisions', () => {
  let db: StartedPostgreSqlContainer;
  let app: INestMicroservice;
  let client: KurrentDBClient;
  let pool: Pool;
  const previous = { ...process.env };

  beforeAll(async () => {
    db = await new PostgreSqlContainer('postgres:16-alpine').start();
    process.env.POSTGRES_URL = db.getConnectionUri();
    process.env.EVENT_STORE_BACKEND = 'postgres';
    delete process.env.EXPERIMENTAL_READ_AUTH;
    delete process.env.EXPERIMENTAL_WRITE_AUTH;
    pool = new Pool({ connectionString: db.getConnectionUri() });
    const module = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();
    const port = await getFreePort();
    const dir = join(__dirname, '../../proto/Grpc');

    app = module.createNestMicroservice({
      transport: Transport.GRPC,
      options: {
        package: [
          'event_store.client.streams',
          'event_store.client.server_features',
        ],
        protoPath: [
          join(dir, 'streams.proto'),
          join(dir, 'serverfeatures.proto'),
        ],
        loader: { includeDirs: [dir] },
        url: `127.0.0.1:${port}`,
      },
    });
    await app.listen();
    client = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;
  }, 120000);
  afterAll(async () => {
    await client?.dispose();
    await app?.close();
    await pool?.end();
    await db?.stop();
    process.env = previous;
  }, 120000);

  it.each([
    { commit: 1n, prepare: 9007199254740993n },
    { commit: 9007199254740993n, prepare: 1n },
  ])(
    'rejects unsafe $all position components before returning a snapshot: %o',
    async (position) => {
      const read = async () => {
        for await (const _ of client.readAll({
          fromPosition: position,
          deadline: 5000,
        })) {
          /* consume */
        }
      };

      await expect(read()).rejects.toThrow();
    },
    30000,
  );

  it.each([
    { commit: 1n, prepare: 9007199254740993n },
    { commit: 9007199254740993n, prepare: 1n },
  ])(
    'rejects unsafe $all subscription position components: %o',
    async (position) => {
      const sub = client.subscribeToAll({ fromPosition: position });
      let timer: NodeJS.Timeout | undefined;

      try {
        const timeout = new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => reject(new Error('subscription timed out')),
            2000,
          );
        });

        await expect(
          Promise.race([sub[Symbol.asyncIterator]().next(), timeout]),
        ).rejects.not.toThrow('subscription timed out');
      } finally {
        if (timer) {
          clearTimeout(timer);
        }

        await sub.unsubscribe();
      }
    },
    30000,
  );

  it('rejects a backward all read when the newest position is unsafe', async () => {
    await pool.query(
      'INSERT INTO stream_events (global_position, stream_name, stream_generation, stream_revision, event_id) VALUES ($1, $2, 0, 0, gen_random_uuid())',
      ['9007199254740993', 'unsafe-all-position'],
    );

    const read = async () => {
      for await (const _ of client.readAll({
        fromPosition: END,
        direction: BACKWARDS,
        maxCount: 1,
        deadline: 5000,
      })) {
        /* consume */
      }
    };

    try {
      await expect(read()).rejects.toThrow();
    } finally {
      await pool.query('DELETE FROM stream_events WHERE stream_name = $1', [
        'unsafe-all-position',
      ]);
    }
  }, 30000);

  it('rejects an unsafe client expected revision against safe persisted state', async () => {
    const stream = 'unsafe-client-expected';

    await client.appendToStream(
      stream,
      jsonEvent({ type: 'initial', data: {} }),
      { credentials: { username: 'test', password: 'test' }, deadline: 5000 },
    );
    await expect(
      client.appendToStream(stream, jsonEvent({ type: 'rejected', data: {} }), {
        streamState: 9007199254740993n,
        credentials: { username: 'test', password: 'test' },
        deadline: 5000,
      }),
    ).rejects.toThrow();
    expect(
      (
        await pool.query(
          'SELECT stream_revision::text FROM stream_events WHERE stream_name = $1 ORDER BY stream_revision',
          [stream],
        )
      ).rows,
    ).toEqual([{ stream_revision: '0' }]);
  }, 30000);

  it('rejects an unsafe requested revision even for a missing stream', async () => {
    const stream = 'unsafe-read-absent';

    const read = async () => {
      for await (const _ of client.readStream(stream, {
        fromRevision: 9007199254740992n,
        deadline: 5000,
      })) {
        /* consume */
      }
    };

    await expect(read()).rejects.toThrow('UnavailableError');
  }, 30000);

  it('rejects reopening a deleted stream when its generation would overflow', async () => {
    const stream = 'unsafe-reopen-generation';

    await pool.query(
      'INSERT INTO stream_retention_policies (stream_name, current_generation, current_revision, deleted_at) VALUES ($1, $2, 0, now())',
      [stream, '9007199254740991'],
    );
    await expect(
      client.appendToStream(stream, jsonEvent({ type: 'test', data: {} }), {
        credentials: { username: 'test', password: 'test' },
        deadline: 5000,
      }),
    ).rejects.toThrow();
    const state = await pool.query<{
      current_generation: string;
      deleted_at: Date | null;
    }>(
      'SELECT current_generation::text, deleted_at FROM stream_retention_policies WHERE stream_name = $1',
      [stream],
    );

    expect(state.rows[0].current_generation).toBe('9007199254740991');
    expect(state.rows[0].deleted_at).not.toBeNull();
    expect(
      (
        await pool.query('SELECT 1 FROM stream_events WHERE stream_name = $1', [
          stream,
        ])
      ).rows,
    ).toEqual([]);
  }, 30000);

  it('rejects a subscription when a deleted stream generation would overflow', async () => {
    const stream = 'unsafe-subscription-generation';

    await pool.query(
      'INSERT INTO stream_retention_policies (stream_name, current_generation, current_revision, deleted_at) VALUES ($1, $2, 0, now())',
      [stream, '9007199254740991'],
    );
    const sub = client.subscribeToStream(stream, { fromRevision: START });
    let timer: NodeJS.Timeout | undefined;

    try {
      const next = sub[Symbol.asyncIterator]().next();
      const timeout = new Promise<never>((_, reject) => {
        timer = setTimeout(
          () => reject(new Error('subscription timed out')),
          2000,
        );
      });

      await expect(Promise.race([next, timeout])).rejects.not.toThrow(
        'subscription timed out',
      );
    } finally {
      if (timer) {
        clearTimeout(timer);
      }

      await sub.unsubscribe();
    }
  }, 30000);

  it('rejects unsafe stored revisions instead of matching a distinct BigInt expected revision', async () => {
    const stream = 'unsafe-revision-alias';

    await pool.query(
      'INSERT INTO stream_retention_policies (stream_name, current_revision) VALUES ($1, $2)',
      [stream, '9007199254740992'],
    );
    await expect(
      client.appendToStream(stream, jsonEvent({ type: 'test', data: {} }), {
        streamState: 9007199254740993n,
        credentials: { username: 'test', password: 'test' },
        deadline: 5000,
      }),
    ).rejects.toThrow();
    const rows = await pool.query(
      'SELECT stream_revision::text FROM stream_events WHERE stream_name = $1',
      [stream],
    );

    expect(rows.rows).toEqual([]);
  }, 30000);

  it('does not commit a soft delete when its response position is unsafe', async () => {
    const stream = 'unsafe-delete-position';

    await pool.query(
      `INSERT INTO stream_events (global_position, stream_name, stream_generation, stream_revision, event_id) VALUES ($1, $2, 0, 0, gen_random_uuid())`,
      ['9007199254740993', stream],
    );
    await pool.query(
      'INSERT INTO stream_retention_policies (stream_name, current_revision) VALUES ($1, 0)',
      [stream],
    );
    await expect(
      client.deleteStream(stream, { deadline: 5000 }),
    ).rejects.toThrow();
    const state = await pool.query<{ deleted_at: Date | null }>(
      'SELECT deleted_at FROM stream_retention_policies WHERE stream_name = $1',
      [stream],
    );

    expect(state.rows[0].deleted_at).toBeNull();
  }, 30000);

  it('rejects tombstone revision overflow without committing', async () => {
    const stream = 'unsafe-tombstone-overflow';

    await pool.query(
      'INSERT INTO stream_retention_policies (stream_name, current_revision) VALUES ($1, $2)',
      [stream, '9007199254740991'],
    );
    await expect(
      client.tombstoneStream(stream, { deadline: 5000 }),
    ).rejects.toThrow();
    expect(
      (
        await pool.query('SELECT 1 FROM stream_events WHERE stream_name = $1', [
          stream,
        ])
      ).rows,
    ).toEqual([]);
    expect(
      (
        await pool.query(
          'SELECT 1 FROM tombstoned_streams WHERE stream_name = $1',
          [stream],
        )
      ).rows,
    ).toEqual([]);
  }, 30000);

  it('rejects revision arithmetic beyond the safe integer range without committing', async () => {
    const stream = 'unsafe-revision-overflow';

    await pool.query(
      'INSERT INTO stream_retention_policies (stream_name, current_revision) VALUES ($1, $2)',
      [stream, '9007199254740991'],
    );
    await expect(
      client.appendToStream(stream, jsonEvent({ type: 'test', data: {} }), {
        credentials: { username: 'test', password: 'test' },
        deadline: 5000,
      }),
    ).rejects.toThrow();
    const rows = await pool.query(
      'SELECT stream_revision::text FROM stream_events WHERE stream_name = $1',
      [stream],
    );

    expect(rows.rows).toEqual([]);
    const state = await pool.query<{ current_revision: string }>(
      'SELECT current_revision::text FROM stream_retention_policies WHERE stream_name = $1',
      [stream],
    );

    expect(state.rows[0].current_revision).toBe('9007199254740991');
  }, 30000);

  it('rolls back an append assigned an unsafe global position', async () => {
    await pool.query(
      "SELECT setval(pg_get_serial_sequence('stream_events', 'global_position'), $1::bigint, true)",
      ['9007199254740991'],
    );
    const stream = 'unsafe-sequence-position';

    await expect(
      client.appendToStream(stream, jsonEvent({ type: 'test', data: {} }), {
        credentials: { username: 'test', password: 'test' },
        deadline: 5000,
      }),
    ).rejects.toThrow();
    expect(
      (
        await pool.query('SELECT 1 FROM stream_events WHERE stream_name = $1', [
          stream,
        ])
      ).rows,
    ).toEqual([]);
    expect(
      (
        await pool.query(
          'SELECT 1 FROM stream_retention_policies WHERE stream_name = $1',
          [stream],
        )
      ).rows,
    ).toEqual([]);
  }, 30000);
});
