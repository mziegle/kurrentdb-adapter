import { replayBoundary } from '../event-store/append-replay';
import type { PoolClient } from 'pg';
import type {
  AppendReq,
  AppendReq_ProposedMessage,
} from '../interfaces/streams';
import type { StreamRetentionPolicy } from './postgres.types';
import { getEventId, toNumber } from './postgres-value';

function matchesEventId(stored: string, requested: string): boolean {
  // PostgreSQL permits paired braces and optional hyphens after each four hex digits.
  const id =
    requested.startsWith('{') && requested.endsWith('}')
      ? requested.slice(1, -1)
      : requested;

  if (id.length < 32 || id.length > 39) {
    return false;
  }

  const groups = id.split('-');

  return (
    groups.every((group) => group.length > 0 && group.length % 4 === 0) &&
    groups.join('').toLowerCase() === stored.replaceAll('-', '')
  );
}

function eligible(stream: string, state: StreamRetentionPolicy): boolean {
  return (
    !stream.startsWith('$') &&
    state.currentGeneration === 0 &&
    state.deletedAt === null &&
    state.maxAge === null &&
    state.maxCount === null &&
    state.truncateBefore === null
  );
}

// Called only on a mismatch, under the same stream lock and authorization as the append.
export async function findAppendReplay(
  client: PoolClient,
  stream: string,
  state: StreamRetentionPolicy,
  options: NonNullable<AppendReq['options']>,
  events: AppendReq_ProposedMessage[],
) {
  if (!eligible(stream, state)) {
    return undefined;
  }

  const expected =
    options.revision === undefined ? undefined : toNumber(options.revision);
  const boundary = replayBoundary(
    options,
    state.currentRevision,
    expected,
    events.length,
  );

  if (boundary === undefined) {
    return undefined;
  }

  const start = boundary + 1;
  const end = boundary + events.length;
  const { rows } = await client.query<{
    event_id: string;
    stream_revision: string;
    global_position: string;
  }>(
    `
      SELECT event_id, stream_revision, global_position
      FROM stream_events
      WHERE stream_name = $1 AND stream_generation = 0
        AND stream_revision BETWEEN $2 AND $3
        AND NOT EXISTS (SELECT 1 FROM stream_events WHERE stream_name = $4)
      ORDER BY stream_revision
    `,
    [stream, start, end, `$$${stream}`],
  );

  if (rows.length !== events.length) {
    return undefined;
  }

  for (const [index, row] of rows.entries()) {
    if (
      toNumber(row.stream_revision) !== start + index ||
      !matchesEventId(row.event_id, getEventId(events[index].id))
    ) {
      return undefined;
    }
  }

  return {
    revision: end,
    position: toNumber(rows[rows.length - 1].global_position),
  };
}
