import { PoolClient } from 'pg';
import { status } from '@grpc/grpc-js';
import { AppendReq_ProposedMessage } from '../interfaces/streams';
import { GrpcStatusError } from '../event-store/event-store.errors';
import { getEventId, toNumber } from './postgres-value';

export async function insertAppendEvents(
  client: PoolClient,
  streamName: string,
  targetGeneration: number,
  nextRevision: number,
  proposedMessages: AppendReq_ProposedMessage[],
): Promise<{ nextRevision: number; lastPosition: number }> {
  if (!Number.isSafeInteger(nextRevision + proposedMessages.length)) {
    throw new GrpcStatusError(
      'Stream revision exceeds the safe integer range',
      status.OUT_OF_RANGE,
    );
  }

  const insertValues: Array<string | number | Buffer> = [];
  const rowPlaceholders: string[] = [];

  for (const proposedMessage of proposedMessages) {
    nextRevision += 1;

    const parameterOffset = insertValues.length;

    rowPlaceholders.push(
      `($${parameterOffset + 1}, $${parameterOffset + 2}, $${parameterOffset + 3}, $${parameterOffset + 4}::uuid, $${parameterOffset + 5}::jsonb, $${parameterOffset + 6}, $${parameterOffset + 7})`,
    );
    insertValues.push(
      streamName,
      targetGeneration,
      nextRevision,
      getEventId(proposedMessage.id),
      JSON.stringify(proposedMessage.metadata ?? {}),
      Buffer.from(proposedMessage.customMetadata ?? new Uint8Array()),
      Buffer.from(proposedMessage.data ?? new Uint8Array()),
    );
  }

  const result = await client.query<{ global_position: string | number }>(
    `
      INSERT INTO stream_events (
        stream_name,
        stream_generation,
        stream_revision,
        event_id,
        metadata,
        custom_metadata,
        data
      )
      VALUES ${rowPlaceholders.join(', ')}
      RETURNING global_position
    `,
    insertValues,
  );

  const lastPosition = toNumber(
    result.rows[result.rows.length - 1].global_position,
  );

  return { nextRevision, lastPosition };
}
