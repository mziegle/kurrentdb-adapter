import { Binary, ClientSession, Db, Document, FindCursor } from 'mongodb';
import { RpcException } from '@nestjs/microservices';
import { status } from '@grpc/grpc-js';
import { StreamDeletedServiceError } from '../event-store/event-store.errors';
import { randomUUID } from 'node:crypto';
import {
  ReadReq,
  ReadReq_Options_FilterOptions,
  ReadResp,
} from '../interfaces/streams';
import { PostgresProtocolService } from '../postgres/postgres-protocol.service';
import {
  createTimestamp,
  decodeStreamName,
  isBackwardsRead,
} from '../postgres/postgres-value';
import { MongoInfrastructureService } from './mongodb-infrastructure.service';
import { GroupDispatchError } from './group-dispatcher';
import { OrdinaryCleanup } from './ordinary-cleanup';
import { MongoSubscriptionNotifier } from './mongodb-subscription-notifier';

import {
  safeInteger,
  toNumber,
  unsupported,
  visibleFrom,
  toBuffer,
} from './mongodb-values';

function isLinkRow(row: Document): boolean {
  return (row.metadata as Record<string, unknown> | undefined)?.type === '$>';
}

export class MongoEventStoreReader {
  private readonly protocol = new PostgresProtocolService();

  constructor(
    private readonly infrastructure: MongoInfrastructureService,
    private readonly subscriptionNotifier: MongoSubscriptionNotifier,
    private readonly isShuttingDown: () => boolean,
    private readonly trackRead: <T>(
      work: (cleanup: OrdinaryCleanup) => Promise<T>,
    ) => Promise<T>,
    private readonly readCursor: <T extends Document, R>(
      cursor: FindCursor<T>,
      cleanup: OrdinaryCleanup,
      work: () => Promise<R>,
    ) => Promise<R>,
    private readonly readOne: <T>(
      cleanup: OrdinaryCleanup,
      work: () => Promise<T>,
    ) => Promise<T>,
  ) {}

  async read(request: ReadReq): Promise<ReadResp[]> {
    return this.trackRead((cleanup) => this.readTracked(request, cleanup));
  }

  async readWithSession(
    request: ReadReq,
    session: ClientSession,
  ): Promise<ReadResp[]> {
    if (!session.inTransaction()) {
      throw new Error('A caller-owned transaction is required');
    }

    return this.trackRead((cleanup) =>
      this.readTracked(request, cleanup, session),
    );
  }

  private async readTracked(
    request: ReadReq,
    cleanup: OrdinaryCleanup,
    borrowedSession?: ClientSession,
  ): Promise<ReadResp[]> {
    const options = request.options;

    if (!options) {
      throw new Error('Read request must include options.');
    }

    if (options.stream?.revision !== undefined) {
      toNumber(options.stream.revision);
    }

    if (options.all?.position) {
      toNumber(options.all.position.commitPosition ?? 0);
      toNumber(options.all.position.preparePosition ?? 0);
    }

    if (options.filter && !options.all) {
      return unsupported('filtered stream reads');
    }

    if (options.all) {
      return this.readAll(options.all, options, cleanup, borrowedSession);
    }

    if (!options.stream?.streamIdentifier?.streamName) {
      return unsupported('reads other than individual streams or $all');
    }

    const streamName = decodeStreamName(
      options.stream.streamIdentifier.streamName,
    );
    const stream = options.stream;
    const client = this.infrastructure.getClient();
    const db = client.db(this.infrastructure.getDatabaseName());
    const session = borrowedSession ?? client.startSession();

    cleanup.cleanup = 'unconfirmed';
    const cursorCleanup: OrdinaryCleanup = { cleanup: 'complete' };

    try {
      const readSnapshot = async () => {
        const state = await this.readOne(cursorCleanup, () =>
          db
            .collection('streams')
            .findOne({ _id: streamName } as Document, { session }),
        );

        if (state?.tombstoned) {
          throw new StreamDeletedServiceError(streamName);
        }

        if (!state || state.deleted) {
          return [
            {
              streamNotFound: {
                streamIdentifier: { streamName: Buffer.from(streamName) },
              },
            },
          ];
        }

        const backwards = isBackwardsRead(options.readDirection);

        // Kurrent rejects an explicit END on forward finite stream reads. The
        // SDK's forward END uses a different wire boundary and is unaffected.
        if (!backwards && stream.end !== undefined) {
          throw new RpcException({
            code: status.UNKNOWN,
            message: 'Forward stream reads cannot start from end.',
          });
        }

        const boundary =
          stream.revision !== undefined
            ? toNumber(stream.revision)
            : backwards && stream.start !== undefined
              ? 0
              : undefined;
        const policy = await this.readOne(cursorCleanup, () =>
          db
            .collection('retention')
            .findOne({ _id: streamName } as Document, { session }),
        );
        const visibleRevision = visibleFrom(state, policy, streamName);
        const filter: Document = {
          streamName,
          generation: 0,
          revision: { $gte: visibleRevision },
        };

        if (boundary !== undefined) {
          filter.revision = backwards
            ? { $gte: visibleRevision, $lte: boundary }
            : { $gte: Math.max(visibleRevision, boundary) };
        }

        if (policy?.maxAge != null) {
          filter.createdAt = {
            $gte: new Date(Date.now() - Number(policy.maxAge) * 1000),
          };
        }

        const cursor = db
          .collection('stream_events')
          .find(filter, { session })
          .sort({ revision: backwards ? -1 : 1 })
          .limit(options.count === undefined ? 100 : toNumber(options.count));
        const rows = await this.readCursor(cursor, cursorCleanup, () =>
          cursor.toArray(),
        );

        if (
          options.resolveLinks &&
          rows.some(
            (row) =>
              (row.metadata as Record<string, unknown> | undefined)?.type ===
              '$>',
          )
        ) {
          return unsupported('link resolution');
        }

        return rows.map((row) => this.mapRow(row));
      };

      return borrowedSession
        ? await readSnapshot()
        : await session.withTransaction(readSnapshot, {
            readConcern: { level: 'snapshot' },
          });
    } finally {
      if (!borrowedSession) {
        await session.endSession();
      }

      cleanup.cleanup = cursorCleanup.cleanup;
    }
  }

  private async readAll(
    all: NonNullable<NonNullable<ReadReq['options']>['all']>,
    options: NonNullable<ReadReq['options']>,
    cleanup: OrdinaryCleanup,
    session?: ClientSession,
  ): Promise<ReadResp[]> {
    const backwards = isBackwardsRead(options.readDirection);
    const boundary = all.position
      ? toNumber(all.position.commitPosition ?? 0) - (backwards ? 1 : 0)
      : undefined;
    const filter: Document = {};

    if (options.filter) {
      Object.assign(filter, this.readFilter(options.filter));
    }

    if (boundary !== undefined) {
      filter.position = backwards ? { $lte: boundary } : { $gte: boundary };
    }

    const cursor = this.infrastructure
      .getClient()
      .db(this.infrastructure.getDatabaseName())
      .collection('stream_events')
      .find(
        filter,
        session ? { session } : { readConcern: { level: 'majority' } },
      )
      .sort({ position: backwards ? -1 : 1 })
      .limit(options.count === undefined ? 100 : toNumber(options.count));
    const rows = await this.readCursor(cursor, cleanup, () => cursor.toArray());

    if (
      options.resolveLinks &&
      rows.some(
        (row) =>
          (row.metadata as Record<string, unknown> | undefined)?.type === '$>',
      )
    ) {
      return unsupported('link resolution');
    }

    return rows.map((row) => this.mapRow(row));
  }

  private readFilter(filter: ReadReq_Options_FilterOptions): Document {
    const expression = filter.streamIdentifier ?? filter.eventType;

    if (!expression) {
      throw new Error(
        'Read filters must target a stream identifier or event type.',
      );
    }

    const prefixes = (expression.prefix ?? []).filter(
      (prefix) => prefix.length > 0,
    );
    const pattern = prefixes.length
      ? `^(?:${prefixes.map((prefix) => prefix.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join('|')})`
      : expression.regex;

    if (!pattern) {
      throw new Error(
        'Read filters must include a stream name or event type regex/prefix.',
      );
    }

    return {
      [filter.streamIdentifier ? 'streamName' : 'metadata.type']: {
        $regex: pattern,
      },
    };
  }

  private mapRow(row: Document): ReadResp {
    return this.protocol.mapRowToReadResponse({
      global_position: safeInteger(row.position),
      stream_name: String(row.streamName),
      stream_revision: safeInteger(row.revision),
      event_id: String(row.eventId),
      created_at: row.createdAt as Date,
      metadata: row.metadata as Record<string, string>,
      custom_metadata: toBuffer(row.customMetadata as Binary | Buffer),
      data: toBuffer(row.data as Binary | Buffer),
    });
  }

  private getAllSubscriptionPosition(
    position: NonNullable<NonNullable<ReadReq['options']>['all']>['position'],
  ): number {
    if (!position) {
      return -1;
    }

    const commit = toNumber(position.commitPosition ?? 0);

    toNumber(position.preparePosition ?? 0);

    return commit;
  }

  private async *subscribeToAll(
    options: NonNullable<ReadReq['options']>,
    isCancelled: () => boolean,
  ): AsyncGenerator<ReadResp> {
    const events = this.infrastructure
      .getClient()
      .db(this.infrastructure.getDatabaseName())
      .collection('stream_events');
    const filter = options.filter ? this.readFilter(options.filter) : {};

    const resolveLinks = options.resolveLinks === true;
    let position = this.getAllSubscriptionPosition(options.all?.position);

    if (options.all?.end !== undefined) {
      const last = await this.trackRead(async (cleanup) => {
        const cursor = events
          .find({}, { readConcern: { level: 'majority' } })
          .sort({ position: -1 })
          .limit(1);

        return this.readCursor(cursor, cleanup, () => cursor.next());
      });

      position = last ? safeInteger(last.position) : -1;
    }

    yield { confirmation: { subscriptionId: randomUUID() } };
    let caughtUp = false;

    while (!this.isShuttingDown() && !isCancelled()) {
      const observedVersion = this.subscriptionNotifier.observe();
      const rows = await this.trackRead(async (cleanup) => {
        const cursor = events
          .find(
            { ...filter, position: { $gt: position } },
            { readConcern: { level: 'majority' } },
          )
          .sort({ position: 1 })
          .limit(256);

        return this.readCursor(cursor, cleanup, () => cursor.toArray());
      });

      if (rows.length) {
        for (const row of rows) {
          if (this.isShuttingDown() || isCancelled()) {
            return;
          }

          if (resolveLinks && isLinkRow(row)) {
            return unsupported('link resolution in $all subscriptions');
          }

          position = safeInteger(row.position);
          yield this.mapRow(row);
        }

        continue;
      }

      if (!caughtUp) {
        yield { caughtUp: { timestamp: createTimestamp() } };
        caughtUp = true;
      }

      await this.subscriptionNotifier.waitForChange(observedVersion);
    }
  }

  async *subscribeToStream(
    request: ReadReq,
    isCancelled: () => boolean,
  ): AsyncGenerator<ReadResp> {
    if (this.isShuttingDown()) {
      throw new GroupDispatchError('closed');
    }

    const options = request.options;

    if (options?.all) {
      if (isBackwardsRead(options.readDirection)) {
        return unsupported('backwards $all subscriptions');
      }

      yield* this.subscribeToAll(options, isCancelled);

      return;
    }

    if (!options?.stream?.streamIdentifier?.streamName) {
      return unsupported('$all subscriptions');
    }

    if (options.filter) {
      return unsupported('filters on individual-stream subscriptions');
    }

    if (isBackwardsRead(options.readDirection)) {
      return unsupported('backwards stream subscriptions');
    }

    const streamName = decodeStreamName(
      options.stream.streamIdentifier.streamName,
    );
    const db = this.infrastructure
      .getClient()
      .db(this.infrastructure.getDatabaseName());
    const events = db.collection('stream_events');
    let lastRevision = await this.getStreamSubscriptionRevision(
      db,
      streamName,
      options.stream,
    );
    const isStopped = () => this.isShuttingDown() || isCancelled();

    yield { confirmation: { subscriptionId: randomUUID() } };
    let caughtUp = false;

    while (!isStopped()) {
      const observedVersion = this.subscriptionNotifier.observe();
      const batch = await this.trackRead(async (cleanup) => {
        const session = this.infrastructure.getClient().startSession();

        cleanup.cleanup = 'unconfirmed';
        const cursorCleanup: OrdinaryCleanup = { cleanup: 'complete' };

        try {
          return await session.withTransaction(
            async () => {
              const state = await this.readOne(cursorCleanup, () =>
                db
                  .collection('streams')
                  .findOne({ _id: streamName } as Document, { session }),
              );

              if (state?.tombstoned) {
                throw new StreamDeletedServiceError(streamName);
              }

              const policy = await this.readOne(cursorCleanup, () =>
                db
                  .collection('retention')
                  .findOne({ _id: streamName } as Document, { session }),
              );
              const visibleRevision = Math.max(
                lastRevision,
                visibleFrom(state ?? {}, policy, streamName) - 1,
              );

              if (!state || state.deleted) {
                return {
                  rows: [],
                  visibleRevision: Math.max(
                    lastRevision,
                    safeInteger(state?.visibleFrom ?? 0) - 1,
                  ),
                };
              }

              const cursor = events
                .find(
                  {
                    streamName,
                    generation: 0,
                    revision: { $gt: visibleRevision },
                    ...(policy?.maxAge == null
                      ? {}
                      : {
                          createdAt: {
                            $gte: new Date(
                              Date.now() - Number(policy.maxAge) * 1000,
                            ),
                          },
                        }),
                  },
                  { session },
                )
                .sort({ revision: 1 })
                .limit(256);
              const rows = await this.readCursor(cursor, cursorCleanup, () =>
                cursor.toArray(),
              );

              return {
                rows,
                visibleRevision: Math.max(
                  lastRevision,
                  Math.min(visibleRevision, safeInteger(state.revision)),
                ),
              };
            },
            { readConcern: { level: 'snapshot' } },
          );
        } finally {
          await session.endSession();
          cleanup.cleanup = cursorCleanup.cleanup;
        }
      });
      const rows = batch.rows;

      lastRevision = batch.visibleRevision;

      if (rows.length) {
        for (const row of rows) {
          if (isStopped()) {
            return;
          }

          if (options.resolveLinks && isLinkRow(row)) {
            return unsupported('link resolution in stream subscriptions');
          }

          lastRevision = safeInteger(row.revision);
          yield this.mapRow(row);
        }

        continue;
      }

      if (!caughtUp) {
        yield {
          caughtUp: {
            timestamp: createTimestamp(),
            streamRevision: lastRevision >= 0 ? lastRevision : undefined,
          },
        };
        caughtUp = true;
      }

      await this.subscriptionNotifier.waitForChange(observedVersion);
    }
  }

  private async getStreamSubscriptionRevision(
    db: Db,
    streamName: string,
    stream: NonNullable<NonNullable<ReadReq['options']>['stream']>,
  ): Promise<number> {
    let lastRevision =
      stream.revision !== undefined ? toNumber(stream.revision) : -1;

    if (stream.end !== undefined) {
      const state = await this.trackRead((cleanup) =>
        this.readOne(cleanup, () =>
          db.collection('streams').findOne({ _id: streamName } as Document),
        ),
      );

      lastRevision =
        state?.revision === undefined ? -1 : safeInteger(state.revision);
    }

    return lastRevision;
  }
}
