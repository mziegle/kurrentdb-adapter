import { randomUUID } from 'node:crypto';
import { Pool, PoolClient } from 'pg';
import {
  ReadReq,
  ReadReq_Options_FilterOptions,
  ReadReq_Options_FilterOptions_Expression,
  ReadResp,
} from '../interfaces/streams';
import { appLogger } from '../shared/logger';
import {
  InvalidArgumentServiceError,
  StreamDeletedServiceError,
} from '../event-store/event-store.errors';
import {
  POSTGRES_ALL_STREAM_KEY,
  POSTGRES_SCAVENGES_STREAM,
  POSTGRES_SERVER_INFO_STREAM,
  POSTGRES_STREAMS_STREAM,
} from './postgres.constants';
import { PostgresProtocolService } from './postgres-protocol.service';
import { PostgresSubscriptionService } from './postgres-subscription.service';
import {
  PersistedEventRow,
  StreamRetentionPolicy,
  StreamStateRow,
} from './postgres.types';
import {
  buildRetentionVisibilityClause,
  getReadableCurrentRevision,
} from './postgres-retention';
import {
  createTimestamp,
  decodeStreamName,
  isBackwardsRead,
  toNumber,
} from './postgres-value';

import {
  getStreamRetentionPolicy,
  isStreamTombstoned,
} from './postgres-stream-state';

export class PostgresEventStoreReader {
  constructor(
    private readonly pool: Pool,
    private readonly protocol: PostgresProtocolService,
    private readonly subscriptions: PostgresSubscriptionService,
  ) {}

  async read(
    request: ReadReq,
    client: Pool | PoolClient = this.pool,
  ): Promise<ReadResp[]> {
    const options = request.options;

    if (!options) {
      throw new Error('Read request must include options.');
    }

    const streamOptionCase = this.getReadStreamOptionCase(options);

    if (streamOptionCase === 'None') {
      throw new InvalidArgumentServiceError(
        "'None' is not a valid EventStore.Client.Streams.ReadReq+Types+Options+StreamOptionOneofCase",
      );
    }

    this.assertSupportedReadCombination(options, streamOptionCase);

    if (options.stream?.streamIdentifier?.streamName) {
      const streamName = decodeStreamName(
        options.stream.streamIdentifier.streamName,
      );

      return this.readStreamSnapshot(streamName, options, client);
    }

    if (options.all) {
      return this.readAllSnapshot(options, client);
    }

    throw new Error('Only stream and $all reads are currently supported.');
  }

  async *subscribeToStream(
    request: ReadReq,
    isCancelled: () => boolean,
  ): AsyncGenerator<ReadResp> {
    const options = request.options;

    if (!options) {
      throw new Error('Read request must include options.');
    }

    if (!options.subscription) {
      throw new Error('Subscription reads must include subscription options.');
    }

    const streamOptionCase = this.getReadStreamOptionCase(options);

    if (streamOptionCase === 'None') {
      throw new InvalidArgumentServiceError(
        "'None' is not a valid EventStore.Client.Streams.ReadReq+Types+Options+StreamOptionOneofCase",
      );
    }

    this.assertSupportedReadCombination(options, streamOptionCase);

    if (options.stream) {
      this.resolveReadBoundary(options);
    }

    if (options.all?.position) {
      toNumber(options.all.position.commitPosition);
      toNumber(options.all.position.preparePosition);
    }

    if (options.stream?.streamIdentifier?.streamName) {
      const name = decodeStreamName(options.stream.streamIdentifier.streamName);
      const state = await getStreamRetentionPolicy(this.pool, name);

      if (state.deletedAt) {
        toNumber(state.currentGeneration + 1);
      }
    }

    yield {
      confirmation: {
        subscriptionId: randomUUID(),
      },
    };

    if (options.stream?.streamIdentifier?.streamName) {
      const streamName = decodeStreamName(
        options.stream.streamIdentifier.streamName,
      );

      if (await isStreamTombstoned(streamName, this.pool)) {
        throw new StreamDeletedServiceError(streamName);
      }

      yield* this.subscribeToSingleStream(streamName, options, isCancelled);

      return;
    }

    if (options.all) {
      yield* this.subscribeToAll(options, isCancelled);

      return;
    }

    throw new Error(
      'Only stream and $all subscriptions are currently supported.',
    );
  }

  private async *subscribeToSingleStream(
    streamName: string,
    options: NonNullable<ReadReq['options']>,
    isCancelled: () => boolean,
  ): AsyncGenerator<ReadResp> {
    const streamState = await getStreamRetentionPolicy(this.pool, streamName);
    const activeGeneration = streamState.deletedAt
      ? toNumber(streamState.currentGeneration + 1)
      : streamState.currentGeneration;
    let nextRevisionExclusive = await this.resolveStreamSubscriptionBoundary(
      streamName,
      options,
    );
    let caughtUp = false;

    while (!isCancelled()) {
      const versionBeforeRead = this.subscriptions.getStreamVersion(streamName);
      // Capture the watermark before the row query: a later watermark could
      // include an event committed after an empty query and skip it forever.
      const caughtUpRevision = !caughtUp
        ? ((await this.getCurrentRevision(this.pool, streamName)) ?? -1)
        : -1;
      const rows = await this.readStreamSubscriptionRows(
        streamName,
        activeGeneration,
        nextRevisionExclusive,
      );

      if (rows.length > 0) {
        for (const row of rows) {
          if (isCancelled()) {
            return;
          }

          nextRevisionExclusive = toNumber(row.stream_revision);
          const response = this.protocol.mapRowToReadResponse(row);

          if (row.is_tombstone) {
            // proto-loader serializes decimal strings losslessly as uint64. The
            // generated TS interface uses number, which cannot hold this value.
            response.event!.event!.streamRevision =
              '9223372036854775807' as unknown as number;
            yield response;
            throw new StreamDeletedServiceError(streamName);
          }

          yield response;
        }

        continue;
      }

      if (!caughtUp) {
        nextRevisionExclusive = Math.max(
          nextRevisionExclusive,
          caughtUpRevision,
        );

        yield {
          caughtUp: {
            timestamp: createTimestamp(),
            streamRevision:
              caughtUpRevision >= 0 ? caughtUpRevision : undefined,
          },
        };
        caughtUp = true;
      }

      if (
        versionBeforeRead !== this.subscriptions.getStreamVersion(streamName)
      ) {
        continue;
      }

      await this.subscriptions.waitForStreamUpdate(
        streamName,
        versionBeforeRead,
        isCancelled,
      );
    }
  }

  private getReadStreamOptionCase(
    options: NonNullable<ReadReq['options']>,
  ): 'Stream' | 'All' | 'None' {
    if (options.stream?.streamIdentifier?.streamName) {
      return 'Stream';
    }

    if (options.all) {
      return 'All';
    }

    return 'None';
  }

  private getReadCountOptionCase(
    options: NonNullable<ReadReq['options']>,
  ): 'Count' | 'Subscription' | 'None' {
    if (options.subscription) {
      return 'Subscription';
    }

    if (options.count !== undefined) {
      return 'Count';
    }

    return 'None';
  }

  private getReadFilterOptionCase(
    options: NonNullable<ReadReq['options']>,
  ): 'Filter' | 'NoFilter' {
    return options.filter ? 'Filter' : 'NoFilter';
  }

  private assertSupportedReadCombination(
    options: NonNullable<ReadReq['options']>,
    streamOptionCase: 'Stream' | 'All',
  ): void {
    const countOptionCase = this.getReadCountOptionCase(options);
    const readDirection = isBackwardsRead(options.readDirection)
      ? 'Backwards'
      : 'Forwards';
    const filterOptionCase = this.getReadFilterOptionCase(options);

    const isSupported =
      (streamOptionCase === 'Stream' &&
        countOptionCase === 'Count' &&
        filterOptionCase === 'NoFilter') ||
      (streamOptionCase === 'All' && countOptionCase === 'Count') ||
      (streamOptionCase === 'Stream' &&
        countOptionCase === 'Subscription' &&
        readDirection === 'Forwards' &&
        filterOptionCase === 'NoFilter') ||
      (streamOptionCase === 'All' &&
        countOptionCase === 'Subscription' &&
        readDirection === 'Forwards');

    if (isSupported) {
      return;
    }

    throw new InvalidArgumentServiceError(
      `The combination of (${streamOptionCase}, ${countOptionCase}, ${readDirection}, ${filterOptionCase}) is invalid.`,
    );
  }

  private async *subscribeToAll(
    options: NonNullable<ReadReq['options']>,
    isCancelled: () => boolean,
  ): AsyncGenerator<ReadResp> {
    let nextPositionExclusive =
      await this.resolveAllSubscriptionBoundary(options);
    let caughtUp = false;

    while (!isCancelled()) {
      const versionBeforeRead = this.subscriptions.getStreamVersion(
        POSTGRES_ALL_STREAM_KEY,
      );
      const caughtUpPosition = !caughtUp
        ? await this.getCurrentGlobalPosition()
        : null;
      const rows = await this.readAllSubscriptionRows(
        nextPositionExclusive,
        options.filter,
      );

      if (rows.length > 0) {
        for (const row of rows) {
          if (isCancelled()) {
            return;
          }

          nextPositionExclusive = toNumber(row.global_position);
          yield this.protocol.mapRowToReadResponse(row);
        }

        continue;
      }

      if (!caughtUp) {
        nextPositionExclusive = Math.max(
          nextPositionExclusive,
          caughtUpPosition ?? -1,
        );

        yield {
          caughtUp: {
            timestamp: createTimestamp(),
            position:
              caughtUpPosition !== null && caughtUpPosition >= 0
                ? {
                    commitPosition: caughtUpPosition,
                    preparePosition: caughtUpPosition,
                  }
                : undefined,
          },
        };
        caughtUp = true;
      }

      if (
        versionBeforeRead !==
        this.subscriptions.getStreamVersion(POSTGRES_ALL_STREAM_KEY)
      ) {
        continue;
      }

      await this.subscriptions.waitForStreamUpdate(
        POSTGRES_ALL_STREAM_KEY,
        versionBeforeRead,
        isCancelled,
      );
    }
  }

  private async getCurrentRevision(
    client: PoolClient | Pool,
    streamName: string,
  ): Promise<number | null> {
    const streamState = await getStreamRetentionPolicy(client, streamName);

    return getReadableCurrentRevision(streamState);
  }

  private async readStreamSnapshot(
    streamName: string,
    options: NonNullable<ReadReq['options']>,
    client: Pool | PoolClient,
  ): Promise<ReadResp[]> {
    const boundary = this.resolveReadBoundary(options);

    if (streamName === POSTGRES_SERVER_INFO_STREAM) {
      return [
        this.protocol.createSyntheticReadResponse(streamName, '$ServerInfo'),
      ];
    }

    if (
      streamName === POSTGRES_STREAMS_STREAM ||
      streamName === POSTGRES_SCAVENGES_STREAM
    ) {
      return this.protocol.createExistingEmptyStreamReadResponses(options);
    }

    const streamState = await this.getReadStreamSnapshotState(
      streamName,
      client,
    );

    if (getReadableCurrentRevision(streamState) === null) {
      return [
        {
          streamNotFound: {
            streamIdentifier: {
              streamName: Buffer.from(streamName),
            },
          },
        },
      ];
    }

    const limit = options.count !== undefined ? toNumber(options.count) : 100;
    const isBackwards = isBackwardsRead(options.readDirection);
    const order = isBackwards ? 'DESC' : 'ASC';
    const comparator = isBackwards ? '<=' : '>=';

    const params: Array<number | string> = [
      streamName,
      streamState.currentGeneration,
    ];
    let whereClause =
      'WHERE events.stream_name = $1 AND events.stream_generation = $2';

    if (boundary !== null) {
      params.push(boundary);
      whereClause += ` AND events.stream_revision ${comparator} $${
        params.length
      }`;
    }

    params.push(limit);

    const result = await client.query<PersistedEventRow>(
      `
        SELECT
          events.global_position,
          events.stream_name,
          events.stream_revision,
          events.event_id,
          events.created_at,
          events.metadata,
          events.custom_metadata,
          events.data
        FROM stream_events events
        LEFT JOIN stream_retention_policies retention
          ON retention.stream_name = events.stream_name
        ${whereClause}
          ${whereClause ? 'AND' : 'WHERE'}
          ${buildRetentionVisibilityClause('events', 'retention')}
        ORDER BY events.stream_revision ${order}
        LIMIT $${params.length}
      `,
      params,
    );

    return result.rows.map((row) => this.protocol.mapRowToReadResponse(row));
  }

  private async getReadStreamSnapshotState(
    streamName: string,
    client: Pool | PoolClient,
  ): Promise<StreamRetentionPolicy> {
    const result = await client.query<
      StreamStateRow & {
        fallback_generation: string | number | null;
        fallback_revision: string | number | null;
        is_tombstoned: boolean;
        max_age: string | number | null;
        max_count: string | number | null;
        truncate_before: string | number | null;
      }
    >(
      `
        SELECT
          EXISTS(
            SELECT 1
            FROM tombstoned_streams tombstones
            WHERE tombstones.stream_name = $1
          ) AS is_tombstoned,
          retention.current_generation,
          retention.current_revision,
          retention.deleted_at,
          retention.max_age,
          retention.max_count,
          retention.truncate_before,
          latest.stream_generation AS fallback_generation,
          latest.stream_revision AS fallback_revision
        FROM (SELECT 1) seed
        LEFT JOIN stream_retention_policies retention
          ON retention.stream_name = $1
        LEFT JOIN LATERAL (
          SELECT stream_generation, stream_revision
          FROM stream_events
          WHERE stream_name = $1
          ORDER BY stream_generation DESC, stream_revision DESC
          LIMIT 1
        ) latest ON TRUE
      `,
      [streamName],
    );

    const row = result.rows[0];

    if (row.is_tombstoned) {
      throw new StreamDeletedServiceError(streamName);
    }

    if (
      row.current_generation !== null &&
      row.current_generation !== undefined
    ) {
      return {
        currentGeneration: toNumber(row.current_generation),
        currentRevision:
          row.current_revision === null ? null : toNumber(row.current_revision),
        deletedAt: row.deleted_at,
        maxAge: row.max_age === null ? null : toNumber(row.max_age),
        maxCount: row.max_count === null ? null : toNumber(row.max_count),
        truncateBefore:
          row.truncate_before === null ? null : toNumber(row.truncate_before),
      };
    }

    if (row.fallback_generation === null || row.fallback_revision === null) {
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
      currentGeneration: toNumber(row.fallback_generation),
      currentRevision: toNumber(row.fallback_revision),
      deletedAt: null,
      maxAge: null,
      maxCount: null,
      truncateBefore: null,
    };
  }

  private async readAllSnapshot(
    options: NonNullable<ReadReq['options']>,
    client: Pool | PoolClient,
  ): Promise<ReadResp[]> {
    const limit = options.count !== undefined ? toNumber(options.count) : 100;
    const isBackwards = isBackwardsRead(options.readDirection);
    const order = isBackwards ? 'DESC' : 'ASC';
    const comparator = isBackwards ? '<=' : '>=';
    const boundary = this.resolveAllReadBoundary(options);

    const params: Array<number | string> = [];
    const whereClauses: string[] = [];

    if (boundary !== null) {
      params.push(boundary);
      whereClauses.push(
        `events.global_position ${comparator} $${params.length}`,
      );
    }

    if (options.filter) {
      const filterClause = this.buildReadFilterClause(
        options.filter,
        params,
        'events',
      );

      whereClauses.push(filterClause.sql);
    }

    params.push(limit);
    const whereClause =
      whereClauses.length > 0 ? `WHERE ${whereClauses.join(' AND ')}` : '';

    const result = await client.query<PersistedEventRow>(
      `
        SELECT
          events.global_position,
          events.stream_name,
          events.stream_revision,
          events.event_id,
          events.created_at,
          events.metadata,
          events.custom_metadata,
          events.data
        FROM stream_events events
        LEFT JOIN stream_retention_policies retention
          ON retention.stream_name = events.stream_name
        ${whereClause}
        ORDER BY events.global_position ${order}
        LIMIT $${params.length}
      `,
      params,
    );

    if (result.rows.length === 0) {
      appLogger.debug(
        {
          event: 'read_all_empty_snapshot',
          boundary: boundary === null ? 'none' : String(boundary),
          filterApplied: Boolean(options.filter),
        },
        'ReadAll snapshot empty, returning caughtUp',
      );

      return [
        {
          // Emit a terminal frame so clients don't see an entirely empty
          // response stream when $all is read against an empty database.
          caughtUp: {
            timestamp: createTimestamp(),
          },
        },
      ];
    }

    return result.rows.map((row) => this.protocol.mapRowToReadResponse(row));
  }

  private async resolveStreamSubscriptionBoundary(
    streamName: string,
    options: NonNullable<ReadReq['options']>,
  ): Promise<number> {
    const streamState = await getStreamRetentionPolicy(this.pool, streamName);

    if (getReadableCurrentRevision(streamState) === null) {
      return -1;
    }

    const stream = options.stream;

    if (!stream) {
      return -1;
    }

    if (stream.revision !== undefined) {
      // Subscription cursors identify the last delivered event, unlike inclusive reads.
      return toNumber(stream.revision);
    }

    if (stream.end !== undefined) {
      return (await this.getCurrentRevision(this.pool, streamName)) ?? -1;
    }

    return -1;
  }

  private async resolveAllSubscriptionBoundary(
    options: NonNullable<ReadReq['options']>,
  ): Promise<number> {
    const all = options.all;

    if (!all) {
      return -1;
    }

    if (all.position) {
      return toNumber(all.position.commitPosition);
    }

    if (all.end !== undefined) {
      return (await this.getCurrentGlobalPosition()) ?? -1;
    }

    return -1;
  }

  private async readStreamSubscriptionRows(
    streamName: string,
    streamGeneration: number,
    nextRevisionExclusive: number,
  ): Promise<Array<PersistedEventRow & { is_tombstone: boolean }>> {
    const result = await this.pool.query<
      PersistedEventRow & { is_tombstone: boolean }
    >(
      `
        SELECT
          events.global_position,
          events.stream_name,
          events.stream_generation,
          events.stream_revision,
          events.event_id,
          events.created_at,
          events.metadata,
          events.custom_metadata,
          events.data,
          (tombstones.last_position = events.global_position) IS TRUE AS is_tombstone
        FROM stream_events events
        LEFT JOIN stream_retention_policies retention
          ON retention.stream_name = events.stream_name
        LEFT JOIN tombstoned_streams tombstones
          ON tombstones.stream_name = events.stream_name
        WHERE events.stream_name = $1
          AND (events.stream_generation >= $2 OR tombstones.last_position = events.global_position)
          AND events.stream_revision > $3
          AND (${buildRetentionVisibilityClause('events', 'retention')} OR tombstones.last_position = events.global_position)
        ORDER BY events.stream_revision ASC
        LIMIT 100
      `,
      [streamName, streamGeneration, nextRevisionExclusive],
    );

    return result.rows;
  }

  private async readAllSubscriptionRows(
    nextPositionExclusive: number,
    filter?: ReadReq_Options_FilterOptions,
  ): Promise<PersistedEventRow[]> {
    const params: Array<number | string> = [nextPositionExclusive];
    const whereClauses = [`events.global_position > $1`];

    if (filter) {
      const filterClause = this.buildReadFilterClause(filter, params, 'events');

      whereClauses.push(filterClause.sql);
    }

    const result = await this.pool.query<PersistedEventRow>(
      `
        SELECT
          events.global_position,
          events.stream_name,
          events.stream_revision,
          events.event_id,
          events.created_at,
          events.metadata,
          events.custom_metadata,
          events.data
        FROM stream_events events
        LEFT JOIN stream_retention_policies retention
          ON retention.stream_name = events.stream_name
        WHERE ${whereClauses.join(' AND ')}
        ORDER BY events.global_position ASC
        LIMIT 100
      `,
      params,
    );

    return result.rows;
  }

  private buildReadFilterClause(
    filter: ReadReq_Options_FilterOptions,
    params: Array<number | string>,
    eventsAlias: string,
  ): { sql: string } {
    const { columnSql, expression } = this.resolveReadFilterTarget(
      filter,
      eventsAlias,
    );
    const prefixes = (expression.prefix ?? []).filter(
      (prefix) => prefix.length > 0,
    );

    if (prefixes.length > 0) {
      const likePredicates = prefixes.map((prefix) => {
        params.push(`${prefix}%`);

        return `${columnSql} LIKE $${params.length}`;
      });

      return {
        sql: `(${likePredicates.join(' OR ')})`,
      };
    }

    if (expression.regex.length > 0) {
      params.push(expression.regex);

      return {
        sql: `${columnSql} ~ $${params.length}`,
      };
    }

    throw new Error(
      'Read filters must include a stream name or event type regex/prefix.',
    );
  }

  private resolveReadFilterTarget(
    filter: ReadReq_Options_FilterOptions,
    eventsAlias: string,
  ): {
    columnSql: string;
    expression: ReadReq_Options_FilterOptions_Expression;
  } {
    if (filter.streamIdentifier) {
      return {
        columnSql: `${eventsAlias}.stream_name`,
        expression: filter.streamIdentifier,
      };
    }

    if (filter.eventType) {
      return {
        columnSql: `${eventsAlias}.metadata ->> 'type'`,
        expression: filter.eventType,
      };
    }

    throw new Error(
      'Read filters must target a stream identifier or event type.',
    );
  }

  private async getCurrentGlobalPosition(): Promise<number | null> {
    const result = await this.pool.query<{ global_position: string | number }>(
      `
        SELECT global_position
        FROM stream_events
        ORDER BY global_position DESC
        LIMIT 1
      `,
    );

    if (result.rows.length === 0) {
      return null;
    }

    return toNumber(result.rows[0].global_position);
  }

  private resolveReadBoundary(
    options: NonNullable<ReadReq['options']>,
  ): number | null {
    const stream = options.stream;

    if (!stream) {
      return null;
    }

    if (stream.revision !== undefined) {
      return toNumber(stream.revision);
    }

    if (stream.start !== undefined) {
      return isBackwardsRead(options.readDirection)
        ? Number.MAX_SAFE_INTEGER
        : 0;
    }

    if (stream.end !== undefined) {
      return isBackwardsRead(options.readDirection)
        ? Number.MAX_SAFE_INTEGER
        : null;
    }

    return null;
  }

  private resolveAllReadBoundary(
    options: NonNullable<ReadReq['options']>,
  ): number | null {
    const all = options.all;

    if (!all) {
      return null;
    }

    if (all.position !== undefined) {
      const commitPosition = toNumber(all.position.commitPosition);

      toNumber(all.position.preparePosition);

      return isBackwardsRead(options.readDirection)
        ? commitPosition - 1
        : commitPosition;
    }

    if (all.start !== undefined) {
      return isBackwardsRead(options.readDirection) ? null : 0;
    }

    if (all.end !== undefined) {
      return null;
    }

    return null;
  }
}
