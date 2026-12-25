import { PoolClient } from 'pg';
import { StreamRetentionPolicy } from './postgres.types';

export async function upsertStreamCurrentRevision(
  client: PoolClient,
  streamName: string,
  currentGeneration: number,
  currentRevision: number,
): Promise<void> {
  await client.query(
    `
      INSERT INTO stream_retention_policies (
        stream_name,
        current_generation,
        current_revision,
        deleted_at
      )
      VALUES ($1, $2, $3, NULL)
      ON CONFLICT (stream_name)
      DO UPDATE SET
        current_generation = EXCLUDED.current_generation,
        current_revision = EXCLUDED.current_revision,
        deleted_at = NULL
    `,
    [streamName, currentGeneration, currentRevision],
  );
}

export async function upsertStreamRetentionPolicy(
  client: PoolClient,
  streamName: string,
  policy: Omit<
    StreamRetentionPolicy,
    'currentGeneration' | 'currentRevision' | 'deletedAt'
  >,
): Promise<void> {
  await client.query(
    `
      INSERT INTO stream_retention_policies (
        stream_name,
        current_generation,
        current_revision,
        deleted_at,
        max_age,
        max_count,
        truncate_before
      )
      VALUES ($1, 0, NULL, NULL, $2, $3, $4)
      ON CONFLICT (stream_name)
      DO UPDATE SET
        max_age = EXCLUDED.max_age,
        max_count = EXCLUDED.max_count,
        truncate_before = EXCLUDED.truncate_before
    `,
    [streamName, policy.maxAge, policy.maxCount, policy.truncateBefore],
  );
}

export async function markStreamDeleted(
  client: PoolClient,
  streamName: string,
  currentGeneration: number,
  currentRevision: number | null,
): Promise<void> {
  await client.query(
    `
      INSERT INTO stream_retention_policies (
        stream_name,
        current_generation,
        current_revision,
        deleted_at
      )
      VALUES ($1, $2, $3, NOW())
      ON CONFLICT (stream_name)
      DO UPDATE SET
        current_generation = EXCLUDED.current_generation,
        current_revision = EXCLUDED.current_revision,
        deleted_at = EXCLUDED.deleted_at
    `,
    [streamName, currentGeneration, currentRevision],
  );
}
