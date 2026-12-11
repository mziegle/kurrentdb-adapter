import { Pool, PoolClient } from 'pg';
import { StreamRetentionPolicy, StreamStateRow } from './postgres.types';
import { toNumber } from './postgres-value';

export async function getStreamRetentionPolicy(
  client: PoolClient | Pool,
  streamName: string,
): Promise<StreamRetentionPolicy> {
  const policyResult = await client.query<
    StreamStateRow & {
      max_age: string | number | null;
      max_count: string | number | null;
      truncate_before: string | number | null;
    }
  >(
    `
      SELECT
        current_generation,
        current_revision,
        deleted_at,
        max_age,
        max_count,
        truncate_before
      FROM stream_retention_policies
      WHERE stream_name = $1
    `,
    [streamName],
  );

  if (policyResult.rows.length > 0) {
    const row = policyResult.rows[0];

    return {
      currentGeneration: toNumber(row.current_generation ?? 0),
      currentRevision:
        row.current_revision === null ? null : toNumber(row.current_revision),
      deletedAt: row.deleted_at,
      maxAge: row.max_age === null ? null : toNumber(row.max_age),
      maxCount: row.max_count === null ? null : toNumber(row.max_count),
      truncateBefore:
        row.truncate_before === null ? null : toNumber(row.truncate_before),
    };
  }

  const fallbackResult = await client.query<{
    stream_generation: string | number;
    stream_revision: string | number;
  }>(
    `
      SELECT stream_generation, stream_revision
      FROM stream_events
      WHERE stream_name = $1
      ORDER BY stream_generation DESC, stream_revision DESC
      LIMIT 1
    `,
    [streamName],
  );

  if (fallbackResult.rows.length === 0) {
    return {
      currentGeneration: 0,
      currentRevision: null,
      deletedAt: null,
      maxAge: null,
      maxCount: null,
      truncateBefore: null,
    };
  }

  return {
    currentGeneration: toNumber(fallbackResult.rows[0].stream_generation),
    currentRevision: toNumber(fallbackResult.rows[0].stream_revision),
    deletedAt: null,
    maxAge: null,
    maxCount: null,
    truncateBefore: null,
  };
}

export async function isStreamTombstoned(
  streamName: string,
  client: PoolClient | Pool,
): Promise<boolean> {
  const result = await client.query<{ exists: boolean }>(
    `
      SELECT EXISTS(
        SELECT 1 FROM tombstoned_streams WHERE stream_name = $1
      ) AS exists
    `,
    [streamName],
  );

  return result.rows[0]?.exists ?? false;
}
