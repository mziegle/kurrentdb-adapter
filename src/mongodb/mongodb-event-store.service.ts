import {
  canRecognizeInitialAppend,
  getAppendMismatch,
} from './mongodb-append-expectation';
import { status } from '@grpc/grpc-js';
import { Binary, ClientSession, Db, Document } from 'mongodb';
import { StreamDeletedServiceError } from '../event-store/event-store.errors';
import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import {
  EventStoreBackend,
  EventStoreStatsSnapshot,
  WriteRequestContext,
} from '../event-store/event-store-backend';
import {
  AppendReq,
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
  StopScavengeReq,
} from '../interfaces/operations';
import { PostgresProtocolService } from '../postgres/postgres-protocol.service';
import { decodeStreamName, getEventId } from '../postgres/postgres-value';
import { parseMetadataPolicyUpdate } from '../postgres/postgres-retention';
import { GroupDispatchError } from './group-dispatcher';
import { requestSize } from './request-size';
import { endOrdinarySession, OrdinaryCleanup } from './ordinary-cleanup';

import { MongoEventStoreLifecycle } from './mongodb-event-store-lifecycle';
import { MongoEventStoreReader } from './mongodb-event-store-reader';
import {
  safeInteger,
  toNumber,
  unsupported,
  visibleFrom,
  toBuffer,
} from './mongodb-values';

export class MongoEventStoreService
  extends MongoEventStoreLifecycle
  implements EventStoreBackend
{
  private readonly protocol = new PostgresProtocolService();
  private readonly reader = new MongoEventStoreReader(
    this.infrastructure,
    this.subscriptionNotifier,
    () => this.shuttingDown,
    (work) => this.trackRead(work),
    (cursor, cleanup, work) => this.readCursor(cursor, cleanup, work),
    (cleanup, work) => this.readOne(cleanup, work),
  );

  read(request: ReadReq): Promise<ReadResp[]> {
    return this.reader.read(request);
  }

  subscribeToStream(
    request: ReadReq,
    isCancelled: () => boolean,
  ): AsyncGenerator<ReadResp> {
    return this.reader.subscribeToStream(request, isCancelled);
  }

  async append(
    messages: AppendReq[],
    context?: WriteRequestContext,
    cleanup?: OrdinaryCleanup,
  ): Promise<AppendResp> {
    if (cleanup) {
      cleanup.cleanup = 'complete';
    }

    const options = messages.find((message) => message.options)?.options;

    if (!options?.streamIdentifier?.streamName) {
      throw new Error('Append request must include a stream identifier.');
    }

    if (options.revision !== undefined) {
      toNumber(options.revision);
    }

    const streamName = decodeStreamName(options.streamIdentifier.streamName);
    const events = messages.flatMap((message) =>
      message.proposedMessage ? [message.proposedMessage] : [],
    );

    if (
      this.groupDispatcher &&
      !streamName.startsWith('$') &&
      options.any !== undefined &&
      options.revision === undefined &&
      options.noStream === undefined &&
      options.streamExists === undefined &&
      events.length === 1
    ) {
      // Group cleanup is governed by its own ownership protocol.
      if (cleanup) {
        cleanup.cleanup = 'unconfirmed';
      }

      const result = await this.groupDispatcher.enqueue(
        { stream: streamName, options, events },
        1,
        requestSize(messages, 1024 * 1024, true),
        context,
      );

      if (result.kind === 'error') {
        throw result.error;
      }

      return result.value;
    }

    const policyUpdate = parseMetadataPolicyUpdate(streamName, events);

    if (policyUpdate) {
      if (policyUpdate.policy.truncateBefore != null) {
        safeInteger(policyUpdate.policy.truncateBefore);
      }

      if (policyUpdate.policy.maxCount != null) {
        safeInteger(policyUpdate.policy.maxCount);
      }
    }

    return this.admitted(
      this.admission ? requestSize(messages, 16 * 1024 * 1024, true) : 0,
      context,
      async (cleanup) => {
        const client = this.infrastructure.getClient();
        const db = client.db(this.infrastructure.getDatabaseName());
        const session = client.startSession();

        if (cleanup) {
          cleanup.cleanup = 'unconfirmed';
        }

        try {
          const result = await session.withTransaction(() =>
            this.appendInTransaction(
              session,
              db,
              options,
              streamName,
              events,
              policyUpdate,
            ),
          );

          if (!result) {
            throw new Error('MongoDB transaction returned no result');
          }

          return result;
        } finally {
          await endOrdinarySession(session, cleanup);
        }
      },
      cleanup,
    );
  }

  /** The only isolated member error occurs before event writes. */
  protected async appendGroupMember(
    session: ClientSession,
    db: Db,
    options: NonNullable<AppendReq['options']>,
    streamName: string,
    events: NonNullable<AppendReq['proposedMessage']>[],
  ): Promise<
    | { kind: 'result'; value: AppendResp }
    | { kind: 'error'; error: StreamDeletedServiceError }
  > {
    try {
      return {
        kind: 'result',
        value: await this.appendInTransaction(
          session,
          db,
          options,
          streamName,
          events,
          null,
        ),
      };
    } catch (error) {
      if (error instanceof StreamDeletedServiceError) {
        // The helper acquired the global writer fence before checking the stream.
        // Undo only this member's reservation, retaining the transactional lock.
        await db
          .collection('counters')
          .updateOne(
            { _id: 'global' } as Document,
            { $inc: { value: -(events.length || 1) } },
            { session },
          );

        return { kind: 'error', error };
      }

      throw error;
    }
  }

  private async appendInTransaction(
    session: ClientSession,
    db: Db,
    options: NonNullable<AppendReq['options']>,
    streamName: string,
    events: NonNullable<AppendReq['proposedMessage']>[],
    policyUpdate: ReturnType<typeof parseMetadataPolicyUpdate>,
  ): Promise<AppendResp> {
    // One transactional counter serializes writers before inspecting stream state.
    const counter = await db
      .collection('counters')
      .findOneAndUpdate(
        { _id: 'global' } as Document,
        { $inc: { value: events.length || 1 } },
        { upsert: true, returnDocument: 'after', session },
      );
    const state = await db
      .collection('streams')
      .findOne({ _id: streamName } as Document, { session });

    if (state?.tombstoned) {
      throw new StreamDeletedServiceError(streamName);
    }

    const current =
      state?.revision === undefined || state.deleted
        ? null
        : safeInteger(state.revision);
    const expected =
      options.revision === undefined ? undefined : toNumber(options.revision);

    if (canRecognizeInitialAppend(options, state, current, events.length)) {
      const replay = await this.recognizeInitialAppend(
        session,
        db,
        streamName,
        events,
      );

      if (replay) {
        return replay;
      }
    }

    const mismatch = getAppendMismatch(options, current, expected);

    if (mismatch) {
      return mismatch;
    }

    if (!events.length) {
      return {
        success: {
          currentRevision: current ?? undefined,
          noStream: current === null ? {} : undefined,
          noPosition: {},
        },
      };
    }

    const lastPosition = safeInteger(counter!.value);
    const revision =
      state?.revision === undefined ? -1 : safeInteger(state.revision);

    await db.collection('stream_events').insertMany(
      events.map((event, i) => ({
        streamName,
        generation: 0,
        revision: safeInteger(revision + i + 1),
        eventId: getEventId(event.id),
        position: lastPosition - events.length + i + 1,
        createdAt: new Date(),
        metadata: event.metadata ?? {},
        customMetadata: Buffer.from(event.customMetadata ?? []),
        data: Buffer.from(event.data ?? []),
      })),
      { session },
    );

    if (policyUpdate) {
      await db
        .collection('retention')
        .updateOne(
          { _id: policyUpdate.streamName } as Document,
          { $set: policyUpdate.policy },
          { upsert: true, session },
        );
    }

    const lastRevision = safeInteger(revision + events.length);

    await db
      .collection('streams')
      .updateOne(
        { _id: streamName } as Document,
        { $set: { revision: lastRevision, deleted: false } },
        { upsert: true, session },
      );

    return {
      success: {
        currentRevision: lastRevision,
        position: {
          commitPosition: lastPosition,
          preparePosition: lastPosition,
        },
      },
    };
  }

  private async recognizeInitialAppend(
    session: ClientSession,
    db: Db,
    streamName: string,
    events: NonNullable<AppendReq['proposedMessage']>[],
  ): Promise<AppendResp | undefined> {
    const stored = await db
      .collection('stream_events')
      .find({ streamName, generation: 0 }, { session })
      .sort({ revision: 1 })
      .toArray();

    if (
      stored.length === events.length &&
      stored.every(
        (row, index) =>
          safeInteger(row.revision) === index &&
          row.eventId === getEventId(events[index].id) &&
          isDeepStrictEqual(row.metadata, events[index].metadata ?? {}) &&
          toBuffer(row.data as Binary | Buffer).equals(
            Buffer.from(events[index].data ?? []),
          ) &&
          toBuffer(row.customMetadata as Binary | Buffer).equals(
            Buffer.from(events[index].customMetadata ?? []),
          ),
      )
    ) {
      const position = safeInteger(stored[stored.length - 1].position);

      return {
        success: {
          currentRevision: 0,
          position: {
            commitPosition: position,
            preparePosition: position,
          },
        },
      };
    }
  }

  async getStatsSnapshot(): Promise<EventStoreStatsSnapshot> {
    return this.trackRead(async () => {
      const db = this.infrastructure
        .getClient()
        .db(this.infrastructure.getDatabaseName());
      const events = db.collection('stream_events');
      const streams = db.collection('streams');
      const [
        totalEvents,
        streamCount,
        tombstonedStreamCount,
        retentionPolicyCount,
        latest,
      ] = await Promise.all([
        events.countDocuments(),
        streams.countDocuments(),
        streams.countDocuments({ tombstoned: true }),
        db.collection('retention').countDocuments(),
        events.findOne(
          {},
          { sort: { position: -1 }, projection: { position: 1 } },
        ),
      ]);

      return {
        activeScavenges: this.scavenges.size,
        currentGlobalPosition: latest ? safeInteger(latest.position) : 0,
        pgPoolIdleCount: 0,
        pgPoolTotalCount: 0,
        pgPoolWaitingCount: 0,
        retentionPolicyCount,
        streamCount,
        tombstonedStreamCount,
        totalEvents,
      };
    });
  }

  async batchAppend(
    requests: BatchAppendReq[],
    context?: WriteRequestContext,
  ): Promise<BatchAppendResp> {
    const first = requests[0];
    const options = requests.find((request) => request.options)?.options;

    if (!first?.correlationId || !options?.streamIdentifier?.streamName) {
      throw new Error('Batch append requires correlation and stream options.');
    }

    let result: AppendResp;

    try {
      result = await this.append(
        [
          {
            options: {
              streamIdentifier: options.streamIdentifier,
              revision: options.streamPosition,
              noStream: options.noStream,
              any: options.any,
              streamExists: options.streamExists,
            },
          },
          ...requests.flatMap((request) =>
            (request.proposedMessages ?? []).map((proposedMessage) => ({
              proposedMessage,
            })),
          ),
        ],
        context,
      );
    } catch (error) {
      if (error instanceof StreamDeletedServiceError) {
        return {
          correlationId: first.correlationId,
          streamIdentifier: options.streamIdentifier,
          streamPosition: options.streamPosition,
          noStream: options.noStream,
          any: options.any,
          streamExists: options.streamExists,
          error: this.protocol.createBatchAppendStreamDeletedStatus(
            options.streamIdentifier.streamName,
          ),
        };
      }

      if (
        error instanceof GroupDispatchError ||
        (error instanceof Error &&
          'code' in error &&
          error.code === status.OUT_OF_RANGE)
      ) {
        throw error;
      }

      // The write may have committed even if the driver reported an error.
      // Settle this correlation without tearing down the shared BatchAppend RPC.
      throw new GroupDispatchError('unknown', error);
    }

    const common = {
      correlationId: first.correlationId,
      streamIdentifier: options.streamIdentifier,
      streamPosition: options.streamPosition,
      noStream: options.noStream,
      any: options.any,
      streamExists: options.streamExists,
    };

    if (result.success) {
      return {
        ...common,
        success: {
          currentRevision:
            result.success.currentRevision ??
            (result.success.noStream ? -1 : undefined),
          position: result.success.position,
        },
      };
    }

    return {
      ...common,
      error: this.protocol.createBatchAppendWrongExpectedVersionStatus(
        options,
        result.wrongExpectedVersion!,
      ),
    };
  }

  async delete(
    request: DeleteReq,
    context?: WriteRequestContext,
    cleanup?: OrdinaryCleanup,
  ): Promise<DeleteResp> {
    if (cleanup) {
      cleanup.cleanup = 'complete';
    }

    const options = request.options;

    if (!options?.streamIdentifier?.streamName) {
      throw new Error('Missing stream identifier');
    }

    const streamName = decodeStreamName(options.streamIdentifier.streamName);

    if (streamName.startsWith('$$')) {
      return unsupported('stream metadata and retention');
    }

    return this.admitted(
      this.admission ? requestSize(request, 16 * 1024 * 1024, true) : 0,
      context,
      async (cleanup) => {
        const client = this.infrastructure.getClient();
        const db = client.db(this.infrastructure.getDatabaseName());
        const session = client.startSession();

        if (cleanup) {
          cleanup.cleanup = 'unconfirmed';
        }

        try {
          return await session.withTransaction(async () => {
            await db
              .collection('counters')
              .updateOne(
                { _id: 'global' } as Document,
                { $inc: { value: 0 } },
                { upsert: true, session },
              );
            const state = await db
              .collection('streams')
              .findOne({ _id: streamName } as Document, { session });

            if (state?.tombstoned) {
              throw new StreamDeletedServiceError(streamName);
            }

            const current =
              state?.revision === undefined || state.deleted
                ? null
                : safeInteger(state.revision);
            const expected =
              options.revision === undefined
                ? undefined
                : toNumber(options.revision);

            if (
              !(
                options.any !== undefined ||
                (options.noStream !== undefined && current === null) ||
                (options.streamExists !== undefined && current !== null) ||
                (expected !== undefined && expected === current)
              )
            ) {
              throw this.protocol.createWrongExpectedVersionError(
                streamName,
                expected,
                current,
              );
            }

            if (current === null) {
              return { noPosition: {} };
            }

            const last = await db
              .collection('stream_events')
              .findOne(
                { streamName, generation: 0, revision: current },
                { session },
              );

            await db.collection('streams').updateOne(
              { _id: streamName } as Document,
              {
                $set: {
                  deleted: true,
                  visibleFrom: safeInteger(current + 1),
                },
              },
              { session },
            );
            const position = safeInteger(last!.position);

            return {
              position: { commitPosition: position, preparePosition: position },
            };
          });
        } finally {
          await endOrdinarySession(session, cleanup);
        }
      },
      cleanup,
    );
  }

  async tombstone(
    request: TombstoneReq,
    context?: WriteRequestContext,
    cleanup?: OrdinaryCleanup,
  ): Promise<TombstoneResp> {
    if (cleanup) {
      cleanup.cleanup = 'complete';
    }

    const options = request.options;

    if (!options?.streamIdentifier?.streamName) {
      throw new Error('Missing stream identifier');
    }

    const streamName = decodeStreamName(options.streamIdentifier.streamName);

    if (streamName.startsWith('$$')) {
      return unsupported('stream metadata and retention');
    }

    return this.admitted(
      this.admission ? requestSize(request, 16 * 1024 * 1024, true) : 0,
      context,
      async (cleanup) => {
        const client = this.infrastructure.getClient();
        const db = client.db(this.infrastructure.getDatabaseName());
        const session = client.startSession();

        if (cleanup) {
          cleanup.cleanup = 'unconfirmed';
        }

        try {
          return await session.withTransaction(async () => {
            const counter = await db
              .collection('counters')
              .findOneAndUpdate(
                { _id: 'global' } as Document,
                { $inc: { value: 1 } },
                { upsert: true, returnDocument: 'after', session },
              );
            const state = await db
              .collection('streams')
              .findOne({ _id: streamName } as Document, { session });

            if (state?.tombstoned) {
              throw new StreamDeletedServiceError(streamName);
            }

            const current =
              state?.revision === undefined || state.deleted
                ? null
                : safeInteger(state.revision);
            const expected =
              options.revision === undefined
                ? undefined
                : toNumber(options.revision);

            if (
              !(
                options.any !== undefined ||
                (options.noStream !== undefined && current === null) ||
                (options.streamExists !== undefined && current !== null) ||
                (expected !== undefined && expected === current)
              )
            ) {
              throw this.protocol.createWrongExpectedVersionError(
                streamName,
                expected,
                current,
              );
            }

            const revision = safeInteger(
              (state?.revision === undefined
                ? -1
                : safeInteger(state.revision)) + 1,
            );
            const position = safeInteger(counter!.value);

            await db.collection('stream_events').insertOne(
              {
                streamName,
                generation: 0,
                revision,
                eventId: randomUUID(),
                position,
                createdAt: new Date(),
                metadata: {
                  type: '$streamDeleted',
                  'content-type': 'application/octet-stream',
                },
                customMetadata: Buffer.alloc(0),
                data: Buffer.alloc(0),
              },
              { session },
            );
            await db
              .collection('streams')
              .updateOne(
                { _id: streamName } as Document,
                { $set: { revision, tombstoned: true } },
                { upsert: true, session },
              );

            return {
              position: { commitPosition: position, preparePosition: position },
            };
          });
        } finally {
          await endOrdinarySession(session, cleanup);
        }
      },
      cleanup,
    );
  }

  startScavenge(): ScavengeResp {
    if (this.shuttingDown) {
      throw new GroupDispatchError('closed');
    }

    if (!this.scavengeEnabled) {
      unsupported('scavenging (disabled by default)');
    }

    const scavengeId = randomUUID();
    const state: {
      cancelled: boolean;
      controller: AbortController;
      task?: Promise<void>;
    } = {
      cancelled: false,
      controller: new AbortController(),
    };

    this.scavenges.set(scavengeId, state);
    state.task = this.runScavenge(state)
      .catch((error: unknown) => {
        if (!state.cancelled) {
          console.error('MongoDB scavenge failed', error);
        }
      })
      .finally(() => this.scavenges.delete(scavengeId));

    return { scavengeId, scavengeResult: ScavengeResp_ScavengeResult.Started };
  }

  stopScavenge(request: StopScavengeReq): ScavengeResp {
    const scavengeId = request.options?.scavengeId ?? '';
    const state = this.scavenges.get(scavengeId);

    if (state) {
      state.cancelled = true;
      state.controller.abort();
    }

    return { scavengeId, scavengeResult: ScavengeResp_ScavengeResult.Stopped };
  }

  private async runScavenge(state: {
    cancelled: boolean;
    controller: AbortController;
  }): Promise<void> {
    const client = this.infrastructure.getClient();
    const db = client.db(this.infrastructure.getDatabaseName());
    const cursor = db
      .collection('streams')
      .find({}, { projection: { _id: 1 }, signal: state.controller.signal });

    try {
      for await (const stream of cursor) {
        if (state.cancelled) {
          break;
        }

        const streamName = String(stream._id);

        await this.admitted(
          1,
          { signal: state.controller.signal },
          async (cleanup) => {
            if (state.cancelled) {
              return;
            }

            const session = client.startSession();

            cleanup.cleanup = 'unconfirmed';

            try {
              await session.withTransaction(
                async () => {
                  // A real write to the same counter document used by all mutations
                  // prevents stale policy or stream snapshots from deleting live data.
                  await db
                    .collection('counters')
                    .updateOne(
                      { _id: 'global' } as Document,
                      { $inc: { scavengeEpoch: 1 } },
                      { upsert: true, session },
                    );
                  const current = await db
                    .collection('streams')
                    .findOne({ _id: streamName } as Document, { session });

                  if (!current || current.revision === undefined) {
                    return;
                  }

                  const policy = await db
                    .collection('retention')
                    .findOne({ _id: streamName } as Document, { session });
                  const last = safeInteger(current.revision);
                  const before =
                    current.tombstoned || current.deleted
                      ? last
                      : visibleFrom(current, policy);
                  const conditions: Document[] = [
                    { revision: { $lt: before } },
                  ];

                  if (streamName.startsWith('$$')) {
                    const latestMetadata = await db
                      .collection('stream_events')
                      .findOne(
                        {
                          streamName,
                          'metadata.type': '$metadata',
                          'metadata.content-type': 'application/json',
                        },
                        { sort: { revision: -1 }, session },
                      );

                    if (latestMetadata) {
                      conditions.push({
                        'metadata.type': '$metadata',
                        'metadata.content-type': 'application/json',
                        revision: { $lt: safeInteger(latestMetadata.revision) },
                      });
                    }
                  }

                  if (policy?.maxAge != null) {
                    conditions.push({
                      createdAt: {
                        $lt: new Date(
                          Date.now() - Number(policy.maxAge) * 1000,
                        ),
                      },
                    });
                  }

                  await db.collection('stream_events').deleteMany(
                    {
                      streamName,
                      revision: { $lt: last },
                      $or: conditions,
                    },
                    { session },
                  );
                },
                { readConcern: { level: 'snapshot' } },
              );
            } finally {
              await endOrdinarySession(session, cleanup);
            }
          },
          undefined,
          (task, cleanup) => {
            this.liveScavengeTransactions.add(task);
            void task.then(
              () => {
                if (cleanup.cleanup === 'complete') {
                  this.liveScavengeTransactions.delete(task);
                }
              },
              () => {
                if (cleanup.cleanup === 'complete') {
                  this.liveScavengeTransactions.delete(task);
                }
              },
            );
          },
        );
      }
    } finally {
      await cursor.close().catch((error: unknown) => {
        this.unconfirmedScavengeCleanup = true;
        throw error;
      });
    }
  }
}
