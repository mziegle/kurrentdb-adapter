import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { Pool, PoolClient } from 'pg';
import {
  AppendReq,
  AppendReq_ProposedMessage,
  AppendResp,
  BatchAppendReq,
  BatchAppendResp,
  DeleteReq,
  DeleteResp,
  ReadReq,
  ReadResp,
  TombstoneReq,
  TombstoneResp,
} from '../interfaces/streams';
import {
  ScavengeResp,
  ScavengeResp_ScavengeResult,
  StartScavengeReq,
  StopScavengeReq,
} from '../interfaces/operations';
import {
  EventStoreBackend,
  EventStoreStatsSnapshot,
  WriteRequestContext,
} from '../event-store/event-store-backend';
import { authorizeWrite } from '../security/write-auth';
import { GrpcStatusError } from '../event-store/event-store.errors';
import { status } from '@grpc/grpc-js';
import { StreamDeletedServiceError } from '../event-store/event-store.errors';
import {
  POSTGRES_ALL_STREAM_KEY,
  POSTGRES_GLOBAL_POSITION_LOCK_KEY,
  POSTGRES_SCAVENGE_BATCH_SIZE,
  POSTGRES_SCHEMA_INIT_LOCK_KEY,
  POSTGRES_STREAM_UPDATES_CHANNEL,
  POSTGRES_STREAM_WRITE_LOCK_NAMESPACE,
} from './postgres.constants';
import { PostgresInfrastructureService } from './postgres-infrastructure.service';
import { PostgresProtocolService } from './postgres-protocol.service';
import { PostgresSubscriptionService } from './postgres-subscription.service';
import { ActiveScavenge, StreamRetentionPolicy } from './postgres.types';
import {
  buildScavengeEligibilityClause,
  getReadableCurrentRevision,
  isMetastream,
  parseMetadataPolicyUpdate,
} from './postgres-retention';
import { decodeStreamName, getEventId, toNumber } from './postgres-value';

import {
  getStreamRetentionPolicy,
  isStreamTombstoned,
} from './postgres-stream-state';
import { PostgresEventStoreReader } from './postgres-event-store-reader';

@Injectable()
export class PostgresEventStoreService
  implements EventStoreBackend, OnModuleInit, OnModuleDestroy
{
  private readonly pool: Pool;
  private readonly reader: PostgresEventStoreReader;
  private readonly activeScavenges = new Map<string, ActiveScavenge>();

  constructor(
    private readonly infrastructure: PostgresInfrastructureService,
    private readonly protocol: PostgresProtocolService,
    private readonly subscriptions: PostgresSubscriptionService,
  ) {
    this.pool = this.infrastructure.createPool();
    this.reader = new PostgresEventStoreReader(
      this.pool,
      this.protocol,
      this.subscriptions,
    );
  }

  async onModuleInit(): Promise<void> {
    const client = await this.pool.connect();

    try {
      await client.query('SELECT pg_advisory_lock($1)', [
        POSTGRES_SCHEMA_INIT_LOCK_KEY,
      ]);
      await this.infrastructure.initializeSchema(client);
    } finally {
      try {
        await client.query('SELECT pg_advisory_unlock($1)', [
          POSTGRES_SCHEMA_INIT_LOCK_KEY,
        ]);
      } finally {
        client.release();
      }
    }

    await this.subscriptions.initialize(
      this.pool,
      POSTGRES_STREAM_UPDATES_CHANNEL,
      POSTGRES_ALL_STREAM_KEY,
    );
  }

  async onModuleDestroy(): Promise<void> {
    await this.subscriptions.destroy(POSTGRES_STREAM_UPDATES_CHANNEL);
    await this.pool.end();
  }

  async getStatsSnapshot(): Promise<EventStoreStatsSnapshot> {
    const result = await this.pool.query<{
      current_global_position: string | number | null;
      retention_policy_count: string | number;
      stream_count: string | number;
      tombstoned_stream_count: string | number;
      total_events: string | number;
    }>(
      `
        SELECT
          (SELECT MAX(global_position) FROM stream_events) AS current_global_position,
          (SELECT COUNT(*) FROM stream_events) AS total_events,
          (SELECT COUNT(DISTINCT stream_name) FROM stream_events) AS stream_count,
          (SELECT COUNT(*) FROM tombstoned_streams) AS tombstoned_stream_count,
          (SELECT COUNT(*) FROM stream_retention_policies) AS retention_policy_count
      `,
    );
    const row = result.rows[0];

    return {
      activeScavenges: this.activeScavenges.size,
      currentGlobalPosition:
        row.current_global_position === null
          ? 0
          : toNumber(row.current_global_position),
      pgPoolIdleCount: this.pool.idleCount,
      pgPoolTotalCount: this.pool.totalCount,
      pgPoolWaitingCount: this.pool.waitingCount,
      retentionPolicyCount: toNumber(row.retention_policy_count),
      streamCount: toNumber(row.stream_count),
      tombstonedStreamCount: toNumber(row.tombstoned_stream_count),
      totalEvents: toNumber(row.total_events),
    };
  }

  async append(
    messages: AppendReq[],
    context?: WriteRequestContext,
  ): Promise<AppendResp> {
    let options: AppendReq['options'] | undefined;
    const proposedMessages: AppendReq_ProposedMessage[] = [];

    for (const message of messages) {
      if (message.options && !options) {
        options = message.options;
      }

      if (message.proposedMessage) {
        proposedMessages.push(message.proposedMessage);
      }
    }

    return this.appendPrepared(options, proposedMessages, context);
  }

  private async appendPrepared(
    options: AppendReq['options'],
    proposedMessages: AppendReq_ProposedMessage[],
    context?: WriteRequestContext,
  ): Promise<AppendResp> {
    if (!options) {
      throw new Error('Append request must include options.');
    }

    if (!options.streamIdentifier?.streamName) {
      throw new Error('Append request is missing a stream identifier.');
    }

    const streamName = decodeStreamName(options.streamIdentifier.streamName);
    const metadataPolicyUpdate = parseMetadataPolicyUpdate(
      streamName,
      proposedMessages,
    );

    const client = await this.pool.connect();

    try {
      await client.query('BEGIN');
      await this.lockStreamTransaction(client, streamName);
      const mode = process.env.EXPERIMENTAL_WRITE_AUTH;

      if (mode !== undefined && mode !== 'false') {
        if (mode !== 'true' || !context?.authorizationMetadata) {
          throw new GrpcStatusError(
            'Write authentication unavailable',
            status.UNAVAILABLE,
          );
        }

        await authorizeWrite(client, streamName, context.authorizationMetadata);
      }

      await this.ensureStreamIsNotTombstoned(streamName, client);

      const streamState = await getStreamRetentionPolicy(client, streamName);
      const currentRevision = getReadableCurrentRevision(streamState);
      const mismatch = this.getExpectedVersionMismatch(
        options,
        currentRevision,
      );

      if (mismatch) {
        await client.query('ROLLBACK');

        return mismatch;
      }

      const targetGeneration = streamState.deletedAt
        ? toNumber(streamState.currentGeneration + 1)
        : streamState.currentGeneration;
      let nextRevision = streamState.currentRevision ?? -1;
      let lastPosition = currentRevision === null ? null : 0;

      if (proposedMessages.length > 0) {
        // Hold through COMMIT so a later position cannot become visible first.
        await client.query('SELECT pg_advisory_xact_lock($1)', [
          POSTGRES_GLOBAL_POSITION_LOCK_KEY,
        ]);
        ({ nextRevision, lastPosition } = await this.insertAppendEvents(
          client,
          streamName,
          targetGeneration,
          nextRevision,
          proposedMessages,
        ));
      }

      if (proposedMessages.length > 0 && !isMetastream(streamName)) {
        await this.upsertStreamCurrentRevision(
          client,
          streamName,
          targetGeneration,
          nextRevision,
        );
      }

      if (metadataPolicyUpdate) {
        await this.upsertStreamRetentionPolicy(
          client,
          metadataPolicyUpdate.streamName,
          metadataPolicyUpdate.policy,
        );
      }

      await client.query('COMMIT');

      if (proposedMessages.length > 0) {
        await this.subscriptions.notifyStreamUpdated(
          streamName,
          POSTGRES_STREAM_UPDATES_CHANNEL,
          client,
        );
      }

      if (proposedMessages.length === 0) {
        return {
          success: {
            currentRevision: currentRevision ?? undefined,
            noStream: currentRevision === null ? {} : undefined,
            noPosition: {},
          },
        };
      }

      return {
        success: {
          currentRevision: nextRevision,
          position:
            lastPosition === null
              ? undefined
              : {
                  commitPosition: lastPosition,
                  preparePosition: lastPosition,
                },
        },
      };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  private async insertAppendEvents(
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

  async batchAppend(
    requests: BatchAppendReq[],
    context?: WriteRequestContext,
  ): Promise<BatchAppendResp> {
    const firstRequest = requests[0];
    const options = requests.find((request) => request.options)?.options;

    if (!firstRequest?.correlationId) {
      throw new Error('Batch append request must include a correlation id.');
    }

    if (!options?.streamIdentifier?.streamName) {
      throw new Error('Batch append request must include stream options.');
    }

    const responseFields = {
      correlationId: firstRequest.correlationId,
      streamIdentifier: options.streamIdentifier,
      streamPosition: options.streamPosition,
      noStream: options.noStream ? {} : undefined,
      any: options.any ? {} : undefined,
      streamExists: options.streamExists ? {} : undefined,
    };
    const appendOptions: AppendReq['options'] = {
      streamIdentifier: responseFields.streamIdentifier,
      revision: responseFields.streamPosition,
      noStream: responseFields.noStream,
      any: responseFields.any,
      streamExists: responseFields.streamExists,
    };
    const proposedMessages: AppendReq_ProposedMessage[] = [];

    for (const request of requests) {
      for (const message of request.proposedMessages ?? []) {
        proposedMessages.push(message);
      }
    }

    let appendResponse: AppendResp;

    try {
      appendResponse = await this.appendPrepared(
        appendOptions,
        proposedMessages,
        context,
      );
    } catch (error) {
      if (error instanceof StreamDeletedServiceError) {
        return {
          ...responseFields,
          error: this.protocol.createBatchAppendStreamDeletedStatus(
            options.streamIdentifier.streamName,
          ),
        };
      }

      throw error;
    }

    if (appendResponse.success) {
      const currentRevision =
        appendResponse.success.currentRevision ??
        (appendResponse.success.noStream ? -1 : undefined);

      return {
        ...responseFields,
        success: {
          currentRevision,
          position: appendResponse.success.position
            ? {
                commitPosition: appendResponse.success.position.commitPosition,
                preparePosition:
                  appendResponse.success.position.preparePosition,
              }
            : undefined,
        },
      };
    }

    return {
      ...responseFields,
      error: this.protocol.createBatchAppendWrongExpectedVersionStatus(
        options,
        appendResponse.wrongExpectedVersion!,
      ),
    };
  }

  read(request: ReadReq): Promise<ReadResp[]> {
    return this.reader.read(request);
  }

  readWithClient(request: ReadReq, client: PoolClient): Promise<ReadResp[]> {
    return this.reader.read(request, client);
  }

  subscribeToStream(
    request: ReadReq,
    isCancelled: () => boolean,
  ): AsyncGenerator<ReadResp> {
    return this.reader.subscribeToStream(request, isCancelled);
  }

  async delete(
    request: DeleteReq,
    context?: WriteRequestContext,
  ): Promise<DeleteResp> {
    const options = request.options;

    if (!options?.streamIdentifier?.streamName) {
      throw new Error('Delete request is missing a stream identifier.');
    }

    const streamName = decodeStreamName(options.streamIdentifier.streamName);

    const client = await this.pool.connect();

    try {
      await client.query('BEGIN');

      await this.lockStreamTransaction(client, streamName);
      await this.authorizeDelete(client, streamName, context);
      await this.ensureStreamIsNotTombstoned(streamName, client);
      const streamState = await getStreamRetentionPolicy(client, streamName);
      const currentRevision = getReadableCurrentRevision(streamState);
      const mismatch = this.getDeleteExpectedVersionMismatch(
        options,
        currentRevision,
        streamName,
      );

      if (mismatch) {
        await client.query('ROLLBACK');
        throw mismatch;
      }

      if (currentRevision === null) {
        await client.query('COMMIT');

        return { noPosition: {} };
      }

      const lastEvent = await client.query<{
        global_position: string | number;
      }>(
        `
          SELECT global_position
          FROM stream_events
          WHERE stream_name = $1
            AND stream_generation = $2
          ORDER BY stream_revision DESC
          LIMIT 1
        `,
        [streamName, streamState.currentGeneration],
      );

      const lastPosition = toNumber(lastEvent.rows[0].global_position);

      await this.markStreamDeleted(
        client,
        streamName,
        streamState.currentGeneration,
        streamState.currentRevision,
      );

      await client.query('COMMIT');

      await this.subscriptions.notifyStreamUpdated(
        streamName,
        POSTGRES_STREAM_UPDATES_CHANNEL,
        client,
      );

      return {
        position: {
          commitPosition: lastPosition,
          preparePosition: lastPosition,
        },
      };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async tombstone(
    request: TombstoneReq,
    context?: WriteRequestContext,
  ): Promise<TombstoneResp> {
    const options = request.options;

    if (!options?.streamIdentifier?.streamName) {
      throw new Error('Tombstone request is missing a stream identifier.');
    }

    const streamName = decodeStreamName(options.streamIdentifier.streamName);
    const client = await this.pool.connect();

    try {
      await client.query('BEGIN');

      await this.lockStreamTransaction(client, streamName);
      await this.authorizeDelete(client, streamName, context);
      const alreadyTombstoned = await isStreamTombstoned(streamName, client);

      if (alreadyTombstoned) {
        await client.query('ROLLBACK');
        throw new StreamDeletedServiceError(streamName);
      }

      const streamState = await getStreamRetentionPolicy(client, streamName);
      const currentRevision = getReadableCurrentRevision(streamState);
      const mismatch = this.getTombstoneExpectedVersionMismatch(
        options,
        currentRevision,
        streamName,
      );

      if (mismatch) {
        await client.query('ROLLBACK');
        throw mismatch;
      }

      const lastEvent = await client.query<{
        global_position: string | number;
      }>(
        `
          SELECT global_position
          FROM stream_events
          WHERE stream_name = $1
            AND stream_generation = $2
          ORDER BY stream_revision DESC
          LIMIT 1
        `,
        [streamName, streamState.currentGeneration],
      );

      let nextRevision = streamState.currentRevision ?? -1;
      let lastPosition =
        lastEvent.rows.length === 0
          ? 0
          : toNumber(lastEvent.rows[0].global_position);

      nextRevision += 1;

      if (!Number.isSafeInteger(nextRevision)) {
        throw new GrpcStatusError(
          'Stream revision exceeds the safe integer range',
          status.OUT_OF_RANGE,
        );
      }

      await client.query('SELECT pg_advisory_xact_lock($1)', [
        POSTGRES_GLOBAL_POSITION_LOCK_KEY,
      ]);
      const tombstoneEvent = await client.query<{
        global_position: string | number;
      }>(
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
          VALUES ($1, $2, $3, $4::uuid, $5::jsonb, $6, $7)
          RETURNING global_position
        `,
        [
          streamName,
          streamState.currentGeneration,
          nextRevision,
          randomUUID(),
          JSON.stringify({
            type: '$streamDeleted',
            'content-type': 'application/octet-stream',
          }),
          Buffer.alloc(0),
          Buffer.alloc(0),
        ],
      );

      lastPosition = toNumber(tombstoneEvent.rows[0].global_position);

      await client.query(
        `
          INSERT INTO tombstoned_streams (stream_name, last_position)
          VALUES ($1, $2)
          ON CONFLICT (stream_name)
          DO UPDATE SET last_position = EXCLUDED.last_position
        `,
        [streamName, lastPosition],
      );

      await this.markStreamDeleted(
        client,
        streamName,
        streamState.currentGeneration,
        nextRevision,
      );

      await client.query('COMMIT');

      await this.subscriptions.notifyStreamUpdated(
        streamName,
        POSTGRES_STREAM_UPDATES_CHANNEL,
        client,
      );

      return {
        position: {
          commitPosition: lastPosition,
          preparePosition: lastPosition,
        },
      };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  startScavenge(request: StartScavengeReq): ScavengeResp {
    void request;

    const scavengeId = randomUUID();
    const activeScavenge: ActiveScavenge = {
      cancelled: false,
    };

    this.activeScavenges.set(scavengeId, activeScavenge);
    void this.runScavenge(scavengeId, activeScavenge);

    return {
      scavengeId,
      scavengeResult: ScavengeResp_ScavengeResult.Started,
    };
  }

  stopScavenge(request: StopScavengeReq): ScavengeResp {
    const scavengeId = request.options?.scavengeId ?? '';
    const activeScavenge = this.activeScavenges.get(scavengeId);

    if (activeScavenge) {
      activeScavenge.cancelled = true;
    }

    return {
      scavengeId,
      scavengeResult: ScavengeResp_ScavengeResult.Stopped,
    };
  }

  private async ensureStreamIsNotTombstoned(
    streamName: string,
    client: PoolClient | Pool = this.pool,
  ): Promise<void> {
    if (await isStreamTombstoned(streamName, client)) {
      throw new StreamDeletedServiceError(streamName);
    }
  }

  private async authorizeDelete(
    client: PoolClient,
    streamName: string,
    context?: WriteRequestContext,
  ): Promise<void> {
    const mode = process.env.EXPERIMENTAL_WRITE_AUTH;

    if (mode !== undefined && mode !== 'false') {
      if (mode !== 'true' || !context?.authorizationMetadata) {
        throw new GrpcStatusError(
          'Write authentication unavailable',
          status.UNAVAILABLE,
        );
      }

      await authorizeWrite(
        client,
        streamName,
        context.authorizationMetadata,
        'delete',
      );
    }
  }

  private async lockStreamTransaction(
    client: PoolClient,
    streamName: string,
  ): Promise<void> {
    const parent = streamName.startsWith('$$')
      ? streamName.slice(2)
      : streamName;

    // Settings affect every ACL: all appenders acquire this lock before the stream lock.
    await client.query(
      `SELECT ${parent === '$settings' ? 'pg_advisory_xact_lock' : 'pg_advisory_xact_lock_shared'}($1, hashtext($2))`,
      [POSTGRES_STREAM_WRITE_LOCK_NAMESPACE, '$settings'],
    );

    if (parent === '$settings') {
      return;
    }

    await client.query('SELECT pg_advisory_xact_lock($1, hashtext($2))', [
      POSTGRES_STREAM_WRITE_LOCK_NAMESPACE,
      parent,
    ]);
  }

  private async runScavenge(
    scavengeId: string,
    activeScavenge: ActiveScavenge,
  ): Promise<void> {
    try {
      while (!activeScavenge.cancelled) {
        const deletedCount = await this.deleteScavengedBatch();

        if (deletedCount === 0) {
          return;
        }
      }
    } finally {
      this.activeScavenges.delete(scavengeId);
    }
  }

  private async deleteScavengedBatch(): Promise<number> {
    const result = await this.pool.query<{ deleted_count: string | number }>(
      `
        WITH doomed AS (
          SELECT events.ctid
          FROM stream_events events
          LEFT JOIN stream_retention_policies retention
            ON retention.stream_name = events.stream_name
          LEFT JOIN tombstoned_streams tombstones
            ON tombstones.stream_name = events.stream_name
          WHERE ${buildScavengeEligibilityClause(
            'events',
            'retention',
            'tombstones',
          )}
          ORDER BY events.global_position ASC
          LIMIT $1
        )
        DELETE FROM stream_events events
        USING doomed
        WHERE events.ctid = doomed.ctid
        RETURNING 1 AS deleted_count
      `,
      [POSTGRES_SCAVENGE_BATCH_SIZE],
    );

    return result.rows.length;
  }

  private async upsertStreamCurrentRevision(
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

  private async upsertStreamRetentionPolicy(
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

  private async markStreamDeleted(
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

  private getExpectedVersionMismatch(
    options: NonNullable<AppendReq['options']>,
    currentRevision: number | null,
  ): AppendResp | null {
    const expectedRevision =
      options.revision === undefined ? undefined : toNumber(options.revision);
    const matches =
      options.any !== undefined ||
      (options.noStream !== undefined && currentRevision === null) ||
      (options.streamExists !== undefined && currentRevision !== null) ||
      (expectedRevision !== undefined && currentRevision === expectedRevision);

    if (matches) {
      return null;
    }

    return {
      wrongExpectedVersion: {
        currentRevision:
          currentRevision === null
            ? undefined
            : (String(currentRevision) as unknown as number),
        currentNoStream: currentRevision === null ? {} : undefined,
        expectedRevision:
          expectedRevision === undefined
            ? undefined
            : (String(expectedRevision) as unknown as number),
        expectedAny: options.any,
        expectedStreamExists: options.streamExists,
        expectedNoStream: options.noStream,
      },
    };
  }

  private getDeleteExpectedVersionMismatch(
    options: NonNullable<DeleteReq['options']>,
    currentRevision: number | null,
    streamName: string,
  ): Error | null {
    const expectedRevision =
      options.revision === undefined ? undefined : toNumber(options.revision);
    const matches =
      options.any !== undefined ||
      (options.noStream !== undefined && currentRevision === null) ||
      (options.streamExists !== undefined && currentRevision !== null) ||
      (expectedRevision !== undefined && currentRevision === expectedRevision);

    if (matches) {
      return null;
    }

    return this.protocol.createWrongExpectedVersionError(
      streamName,
      expectedRevision,
      currentRevision,
    );
  }

  private getTombstoneExpectedVersionMismatch(
    options: NonNullable<TombstoneReq['options']>,
    currentRevision: number | null,
    streamName: string,
  ): Error | null {
    const expectedRevision =
      options.revision === undefined ? undefined : toNumber(options.revision);
    const matches =
      options.any !== undefined ||
      (options.noStream !== undefined && currentRevision === null) ||
      (options.streamExists !== undefined && currentRevision !== null) ||
      (expectedRevision !== undefined && currentRevision === expectedRevision);

    if (matches) {
      return null;
    }

    return this.protocol.createWrongExpectedVersionError(
      streamName,
      expectedRevision,
      currentRevision,
    );
  }
}
