import {
  authorizeDeleteInTransaction,
  rejectUnsupportedSecureMutation,
} from './mongodb-delete-authorization';
import { mongoBatchAppend } from './mongodb-batch-append';
import { checkDeleteExpectedState } from './mongodb-delete-expectation';
import { appendInTransaction } from './mongodb-append-transaction';
import { Metadata, status } from '@grpc/grpc-js';
import { RpcException } from '@nestjs/microservices';
import { MongoPrincipalService } from './mongodb-principal.service';
import { mongoTestWriteAuthEnabled } from './mongodb-test-write-auth';
import { authorizeMongoAppend } from './mongodb-write-authorization';
import { MongoNativeWrite } from './mongodb-native-write';
import { validateNativeComposition } from './mongodb-native-composition';
import { MongoInfrastructureService } from './mongodb-infrastructure.service';
import { GrpcStatusError } from '../event-store/event-store.errors';
import { evaluateAcl } from '../security/acl';
import { Binary, ClientSession, Db, Document } from 'mongodb';
import { StreamDeletedServiceError } from '../event-store/event-store.errors';
import { randomUUID } from 'node:crypto';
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
import { decodeStreamName } from '../postgres/postgres-value';
import { parseMetadataPolicyUpdate } from '../postgres/postgres-retention';
import { GroupDispatchError } from './group-dispatcher';
import { requestSize } from './request-size';
import { endOrdinarySession, OrdinaryCleanup } from './ordinary-cleanup';

import {
  MongoEventStoreLifecycle,
  type ScavengeState,
} from './mongodb-event-store-lifecycle';
import { MongoEventStoreReader } from './mongodb-event-store-reader';
import {
  safeInteger,
  toNumber,
  unsupported,
  visibleFrom,
  toBuffer,
} from './mongodb-values';

import { authenticatedReadStream } from './mongodb-authenticated-read-stream';
import {
  isGroupAppendEligible,
  requestedWriteAuthorization,
} from './mongodb-append-admission-policy';

export class MongoEventStoreService
  extends MongoEventStoreLifecycle
  implements EventStoreBackend
{
  readonly #nativeWrite?: MongoNativeWrite;

  constructor(
    nativeWrite?: MongoNativeWrite,
    infrastructure?: MongoInfrastructureService,
  ) {
    super(validateNativeComposition(nativeWrite, infrastructure));
    this.#nativeWrite = nativeWrite;
  }

  override onModuleInit(): Promise<void> {
    if (this.#nativeWrite) {
      validateNativeComposition(this.#nativeWrite, this.infrastructure);
    }

    return super.onModuleInit();
  }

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
    this.denyNativeOperation();

    return this.reader.read(request);
  }

  private denyNativeOperation(): void {
    if (this.#nativeWrite) {
      throw new GrpcStatusError(
        'Native operation unavailable',
        status.PERMISSION_DENIED,
      );
    }
  }

  /** Isolated experimental entry point; not wired to the public RPC server. */
  async readAuthenticated(
    request: ReadReq,
    metadata: Metadata,
  ): Promise<ReadResp[]> {
    if (this.#nativeWrite) {
      throw new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Read not authorized',
      });
    }

    const denied = () =>
      new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Read not authorized',
      });

    return this.trackRead(async (cleanup) => {
      const client = this.infrastructure.getClient();
      const db = client.db(this.infrastructure.getDatabaseName());
      const session = client.startSession();

      cleanup.cleanup = 'unconfirmed';
      const cursorCleanup: OrdinaryCleanup = { cleanup: 'complete' };

      try {
        return await session.withTransaction(
          async () => {
            if (!metadata?.get('authorization').length) {
              throw denied();
            }

            const principal = await new MongoPrincipalService(
              client,
              this.infrastructure.getDatabaseName(),
            ).authenticateWithSession(metadata, session, (work) =>
              this.readOne(cursorCleanup, work),
            );
            const { stream, isMeta } = authenticatedReadStream(request, denied);

            const state = async (
              name: string,
            ): Promise<Record<string, unknown>> => {
              const collection = db.collection('stream_events');
              const streamState = await this.readOne(cursorCleanup, () =>
                db
                  .collection('streams')
                  .findOne({ _id: name } as Document, { session }),
              );

              if (streamState?.deleted || streamState?.tombstoned) {
                throw new Error('Authorization state deleted');
              }

              const row = await this.readOne(cursorCleanup, () =>
                collection.findOne(
                  { streamName: name, generation: 0 },
                  { session, sort: { revision: -1 } },
                ),
              );

              if (!row) {
                if (
                  streamState ||
                  (await this.readOne(cursorCleanup, () =>
                    collection.findOne({ streamName: name }, { session }),
                  ))
                ) {
                  throw new Error('Authorization state unavailable');
                }

                return {};
              }

              if (!streamState || streamState.revision !== row.revision) {
                throw new Error('Inconsistent authorization state');
              }

              const data = toBuffer(row.data as Binary | Buffer);

              if (data.length > 65536) {
                throw new Error('Authorization state too large');
              }

              const value: unknown = JSON.parse(data.toString('utf8'));

              if (!value || typeof value !== 'object' || Array.isArray(value)) {
                throw new Error('Invalid authorization state');
              }

              return value as Record<string, unknown>;
            };

            const acl = await state(`$$${stream}`);
            const settings = await state('$settings');

            if (
              !evaluateAcl({
                stream,
                action: isMeta ? 'metaread' : 'read',
                principal: {
                  username: principal.login,
                  groups: [...principal.groups],
                },
                metadata: acl,
                defaultsKnown: true,
                userDefault: settings.$userStreamAcl,
                systemDefault: settings.$systemStreamAcl,
              })
            ) {
              throw denied();
            }

            return this.reader.readWithSession(request, session);
          },
          { readConcern: { level: 'snapshot' } },
        );
      } catch (error) {
        if (error instanceof RpcException) {
          throw error;
        }

        if (error instanceof StreamDeletedServiceError) {
          const trailers = new Metadata();

          trailers.set('exception', 'stream-deleted');
          trailers.set('stream-name', error.streamName);
          throw new RpcException({
            code: status.FAILED_PRECONDITION,
            message: 'Stream deleted.',
            metadata: trailers,
          });
        }

        throw new RpcException({
          code: status.UNAVAILABLE,
          message: 'Read unavailable',
        });
      } finally {
        await session.endSession();

        if (cursorCleanup.cleanup === 'complete') {
          cleanup.cleanup = 'complete';
        }
      }
    });
  }

  subscribeToStream(
    request: ReadReq,
    isCancelled: () => boolean,
  ): AsyncGenerator<ReadResp> {
    this.denyNativeOperation();

    return this.reader.subscribeToStream(request, isCancelled);
  }

  async append(
    messages: AppendReq[],
    context?: WriteRequestContext,
    cleanup?: OrdinaryCleanup,
  ): Promise<AppendResp> {
    const secured = !!this.#nativeWrite || mongoTestWriteAuthEnabled();

    if (requestedWriteAuthorization() && !secured) {
      throw new GrpcStatusError(
        'Mongo append authorization unavailable',
        status.PERMISSION_DENIED,
      );
    }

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
      isGroupAppendEligible(secured, streamName, options, events.length)
    ) {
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
        if (this.#nativeWrite) {
          validateNativeComposition(this.#nativeWrite, this.infrastructure);
        }

        const client =
          this.#nativeWrite?.client ?? this.infrastructure.getClient();
        const database =
          this.#nativeWrite?.database ?? this.infrastructure.getDatabaseName();
        const db = client.db(database);
        const session = client.startSession();

        if (cleanup) {
          cleanup.cleanup = 'unconfirmed';
        }

        try {
          const result = await session.withTransaction(
            async () => {
              if (secured) {
                if (!this.#nativeWrite && !mongoTestWriteAuthEnabled()) {
                  throw new GrpcStatusError(
                    'Mongo append authorization unavailable',
                    status.PERMISSION_DENIED,
                  );
                }

                await authorizeMongoAppend(
                  client,
                  db,
                  session,
                  streamName,
                  context?.authorizationMetadata,
                  'append',
                  this.#nativeWrite?.principal,
                );
              }

              return appendInTransaction(
                session,
                db,
                options,
                streamName,
                events,
                policyUpdate,
                secured,
              );
            },
            secured ? { readConcern: { level: 'snapshot' } } : undefined,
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
        value: await appendInTransaction(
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

  async getStatsSnapshot(): Promise<EventStoreStatsSnapshot> {
    this.denyNativeOperation();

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
    return mongoBatchAppend(
      requests,
      context,
      (messages, writeContext) => this.append(messages, writeContext),
      this.protocol,
      !!this.#nativeWrite,
    );
  }

  async delete(
    request: DeleteReq,
    context?: WriteRequestContext,
    cleanup?: OrdinaryCleanup,
  ): Promise<DeleteResp> {
    if (!this.#nativeWrite) {
      rejectUnsupportedSecureMutation();
    }

    const secured = !!this.#nativeWrite || mongoTestWriteAuthEnabled();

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
        if (this.#nativeWrite) {
          validateNativeComposition(this.#nativeWrite, this.infrastructure);
        }

        const client =
          this.#nativeWrite?.client ?? this.infrastructure.getClient();
        const db = client.db(
          this.#nativeWrite?.database ?? this.infrastructure.getDatabaseName(),
        );
        const session = client.startSession();

        if (cleanup) {
          cleanup.cleanup = 'unconfirmed';
        }

        try {
          return await session.withTransaction(
            async () => {
              await authorizeDeleteInTransaction(
                client,
                db,
                session,
                streamName,
                secured,
                context,
                this.#nativeWrite?.principal,
              );
              const fence = await db
                .collection('counters')
                .findOneAndUpdate(
                  { _id: 'global' } as Document,
                  { $inc: { lifecycleEpoch: 1 } },
                  { upsert: true, returnDocument: 'after', session },
                );

              safeInteger(fence!.lifecycleEpoch);
              const state = await db
                .collection('streams')
                .findOne({ _id: streamName } as Document, { session });

              const current = checkDeleteExpectedState(
                options,
                state,
                streamName,
                this.protocol,
              );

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
                position: {
                  commitPosition: position,
                  preparePosition: position,
                },
              };
            },
            secured
              ? {
                  readConcern: { level: 'snapshot' },
                  readPreference: 'primary',
                }
              : undefined,
          );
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
    if (!this.#nativeWrite) {
      rejectUnsupportedSecureMutation();
    }

    const secured = !!this.#nativeWrite || mongoTestWriteAuthEnabled();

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
        if (this.#nativeWrite) {
          validateNativeComposition(this.#nativeWrite, this.infrastructure);
        }

        const client =
          this.#nativeWrite?.client ?? this.infrastructure.getClient();
        const db = client.db(
          this.#nativeWrite?.database ?? this.infrastructure.getDatabaseName(),
        );
        const session = client.startSession();

        if (cleanup) {
          cleanup.cleanup = 'unconfirmed';
        }

        try {
          return await session.withTransaction(
            async () => {
              await authorizeDeleteInTransaction(
                client,
                db,
                session,
                streamName,
                secured,
                context,
                this.#nativeWrite?.principal,
              );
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

              checkDeleteExpectedState(
                options,
                state,
                streamName,
                this.protocol,
              );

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
                position: {
                  commitPosition: position,
                  preparePosition: position,
                },
              };
            },
            secured
              ? {
                  readConcern: { level: 'snapshot' },
                  readPreference: 'primary',
                }
              : undefined,
          );
        } finally {
          await endOrdinarySession(session, cleanup);
        }
      },
      cleanup,
    );
  }

  startScavenge(): ScavengeResp {
    this.denyNativeOperation();

    if (this.shuttingDown) {
      throw new GroupDispatchError('closed');
    }

    if (!this.scavengeEnabled) {
      unsupported('scavenging (disabled by default)');
    }

    const scavengeId = randomUUID();
    const state: ScavengeState = {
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
    this.denyNativeOperation();
    const scavengeId = request.options?.scavengeId ?? '';

    if (!this.scavengeEnabled) {
      unsupported('scavenging (disabled by default)');
    }

    const state = this.scavenges.get(scavengeId);

    if (!state) {
      throw new GrpcStatusError(
        'No active scavenge on this instance',
        status.NOT_FOUND,
      );
    }

    state.cancelled = true;
    state.controller.abort();

    return { scavengeId, scavengeResult: ScavengeResp_ScavengeResult.Stopped };
  }

  private async runScavenge(state: ScavengeState): Promise<void> {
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
