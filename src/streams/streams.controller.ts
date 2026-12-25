import { Controller, Inject, UseGuards } from '@nestjs/common';
import { ReadAuthGuard } from '../security/read-auth.guard';
import {
  GrpcMethod,
  GrpcStreamCall,
  RpcException,
} from '@nestjs/microservices';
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
import { Observable } from 'rxjs';
import { once } from 'node:events';
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { createTimestamp, toNumber } from '../postgres/postgres-value';
import {
  EVENT_STORE_BACKEND,
  EventStoreBackend,
} from '../event-store/event-store-backend';
import {
  GrpcStatusError,
  InvalidArgumentServiceError,
  StreamDeletedServiceError,
} from '../event-store/event-store.errors';
import { AdapterStatsService } from '../operations/adapter-stats.service';
import {
  Metadata,
  ServerReadableStream,
  ServerUnaryCall,
  ServerWritableStream,
  sendUnaryData,
  status,
} from '@grpc/grpc-js';
import { ServerDuplexStream } from '@grpc/grpc-js';
import {
  extractGrpcMetadata,
  logHotPath,
  logStreamRequestMessage,
  summarizeGrpcMetadata,
} from '../shared/debug-log';
import { appLogger } from '../shared/logger';
import { BatchAppendSession } from './batch-append-session';
import { createWriteContext } from './write-context';
import { GroupDispatchError } from '../mongodb/group-dispatcher';
import { PostgresProtocolService } from '../postgres/postgres-protocol.service';
import { PostgresEventStoreService } from '../postgres/postgres-event-store.service';
import { MongoEventStoreService } from '../mongodb/mongodb-event-store.service';
import { mongoTestWriteAuthEnabled } from '../mongodb/mongodb-test-write-auth';

function experimentalWriteAuthEnabled(): boolean {
  return (
    (process.env.MONGODB_TEST_WRITE_AUTH !== undefined &&
      process.env.MONGODB_TEST_WRITE_AUTH !== 'false') ||
    (process.env.EXPERIMENTAL_WRITE_AUTH !== undefined &&
      process.env.EXPERIMENTAL_WRITE_AUTH !== 'false')
  );
}

let activeBatchAppendSessions = 0;

function optionalBatchLimit(name: string, maximum: number): number | undefined {
  const value = process.env[name];

  if (value === undefined) {
    return undefined;
  }

  if (!/^[1-9][0-9]*$/.test(value)) {
    throw new Error(`Invalid ${name}`);
  }

  const parsed = Number(value);

  if (!Number.isSafeInteger(parsed) || parsed > maximum) {
    throw new Error(`Invalid ${name}`);
  }

  return parsed;
}

@Controller()
export class StreamsController {
  private readonly batchSessions = new Set<() => void>();
  private shuttingDown = false;

  onModuleDestroy(): void {
    this.shuttingDown = true;

    for (const close of this.batchSessions) {
      close();
    }
  }

  constructor(
    @Inject(EVENT_STORE_BACKEND)
    private readonly eventStore: EventStoreBackend,
    private readonly stats: AdapterStatsService,
    private readonly readAuth?: ReadAuthGuard,
  ) {}

  @GrpcMethod('Streams', 'read')
  @UseGuards(ReadAuthGuard)
  read(
    request: ReadReq,
    metadata?: Metadata,
    call?: ServerWritableStream<ReadReq, ReadResp>,
  ): Observable<ReadResp> {
    logHotPath('gRPC Streams.Read', {
      summary: [
        summarizeGrpcMetadata(metadata),
        this.summarizeReadRequest(request),
      ]
        .filter(Boolean)
        .join(' '),
      trace: {
        metadata: extractGrpcMetadata(metadata),
        request,
      },
    });
    const operation = this.stats.startOperation('read');

    return new Observable<ReadResp>((subscriber) => {
      const readLifetime = new AbortController();
      let cancelled = false;
      let completed = false;

      const cancelHandler = () => {
        cancelled = true;
        readLifetime.abort();
      };

      call?.on('cancelled', cancelHandler);

      if (call?.cancelled) {
        cancelHandler();
      }

      void (async () => {
        try {
          if (request.options?.subscription) {
            const securedSubscription =
              process.env.EXPERIMENTAL_READ_AUTH === 'true'
                ? this.readAuth?.takeSubscription(request)
                : undefined;

            if (
              process.env.EXPERIMENTAL_READ_AUTH === 'true' &&
              !securedSubscription
            ) {
              throw new RpcException({
                code: status.UNAVAILABLE,
                message: 'Secure subscription unavailable',
              });
            }

            const responses = securedSubscription
              ? this.secureSubscription(
                  securedSubscription,
                  readLifetime.signal,
                )
              : this.eventStore.subscribeToStream(request, () => cancelled);

            for await (const response of responses) {
              if (cancelled) {
                return;
              }

              subscriber.next(response);

              if (call?.writableNeedDrain) {
                await once(call, 'drain', { signal: readLifetime.signal });
              }
            }

            if (!cancelled) {
              operation.succeeded();
              completed = true;
              subscriber.complete();
            }

            return;
          }

          const secured = this.readAuth?.takeResult(request);

          if (process.env.EXPERIMENTAL_READ_AUTH === 'true' && !secured) {
            throw new RpcException({
              code: status.UNAVAILABLE,
              message: 'Secure read unavailable',
            });
          }

          const responses = secured ?? (await this.eventStore.read(request));

          appLogger.debug(
            {
              event: 'grpc_response',
              rpc: 'Streams.Read',
              responseCount: responses.length,
              summary: this.summarizeReadResponses(responses),
            },
            'gRPC Streams.Read resolved',
          );

          for (const response of responses) {
            if (cancelled) {
              return;
            }

            subscriber.next(response);

            if (call?.writableNeedDrain) {
              await once(call, 'drain', { signal: readLifetime.signal });
            }
          }

          operation.succeeded();
          completed = true;
          subscriber.complete();
        } catch (error: unknown) {
          operation.failed();

          if (!cancelled) {
            subscriber.error(this.createRpcException(error));
          }
        }
      })();

      return () => {
        if (cancelled && !completed) {
          operation.failed();
        }

        cancelHandler();
        call?.off('cancelled', cancelHandler);
      };
    });
  }

  private async *secureSubscription(
    session: {
      initial: ReadResp[];
      next: (cursor: number) => Promise<ReadResp[]>;
    },
    signal: AbortSignal,
  ): AsyncGenerator<ReadResp> {
    let cursor = -1;
    let page = session.initial;
    let caughtUp = false;

    yield { confirmation: { subscriptionId: randomUUID() } };

    while (!signal.aborted) {
      for (const response of page) {
        const revision = response.event?.event?.streamRevision;

        if (
          revision === undefined ||
          !Number.isSafeInteger(toNumber(revision)) ||
          toNumber(revision) <= cursor
        ) {
          throw new RpcException({
            code: status.FAILED_PRECONDITION,
            message: 'Unsupported subscription cursor',
          });
        }

        cursor = toNumber(revision);
        yield response;
      }

      if (page.length === 0) {
        if (!caughtUp) {
          yield {
            caughtUp: {
              timestamp: createTimestamp(),
              streamRevision: cursor >= 0 ? cursor : undefined,
            },
          };
          caughtUp = true;
        }

        await sleep(250, undefined, { signal });
      }

      if (!signal.aborted) {
        page = await session.next(cursor);
      }
    }
  }

  private summarizeReadRequest(request: ReadReq): string {
    const options = request.options;

    if (!options) {
      return 'options=missing';
    }

    if (options.all) {
      const boundary =
        options.all.position !== undefined
          ? `position=${options.all.position.commitPosition}/${options.all.position.preparePosition}`
          : options.all.start !== undefined
            ? 'from=start'
            : options.all.end !== undefined
              ? 'from=end'
              : 'from=unset';
      const mode = options.subscription ? 'subscription' : 'count';
      const count =
        options.count !== undefined ? ` count=${String(options.count)}` : '';

      return `$all ${mode} ${boundary}${count}`;
    }

    const streamName = request.options?.stream?.streamIdentifier?.streamName;

    if (streamName) {
      return `stream=${Buffer.from(streamName).toString('utf8')}`;
    }

    return 'streamOption=none';
  }

  private summarizeReadResponses(responses: ReadResp[]): string {
    if (responses.length === 0) {
      return 'summary=empty';
    }

    const parts = responses.map((response) => {
      if (response.event) {
        const recordedEvent = response.event.event;
        const streamName = recordedEvent?.streamIdentifier?.streamName
          ? Buffer.from(recordedEvent.streamIdentifier.streamName).toString(
              'utf8',
            )
          : 'unknown';
        const streamRevision =
          recordedEvent?.streamRevision !== undefined
            ? String(recordedEvent.streamRevision)
            : 'unknown';

        return `event:${streamName}@${streamRevision}`;
      }

      if (response.caughtUp) {
        if (response.caughtUp.position) {
          return `caughtUp:${response.caughtUp.position.commitPosition}`;
        }

        if (response.caughtUp.streamRevision !== undefined) {
          return `caughtUp:${String(response.caughtUp.streamRevision)}`;
        }

        return 'caughtUp:empty';
      }

      if (response.streamNotFound) {
        const streamName = response.streamNotFound.streamIdentifier?.streamName
          ? Buffer.from(
              response.streamNotFound.streamIdentifier.streamName,
            ).toString('utf8')
          : 'unknown';

        return `streamNotFound:${streamName}`;
      }

      if (response.firstStreamPosition !== undefined) {
        return `firstStreamPosition:${String(response.firstStreamPosition)}`;
      }

      if (response.lastStreamPosition !== undefined) {
        return `lastStreamPosition:${String(response.lastStreamPosition)}`;
      }

      return 'other';
    });

    return `summary=${parts.join(',')}`;
  }

  @GrpcStreamCall('Streams', 'append')
  append(
    call: ServerReadableStream<AppendReq, AppendResp>,
    callback: sendUnaryData<AppendResp>,
  ): void {
    // MongoDB is admitted only by the isolated test-mode guard.
    if (
      experimentalWriteAuthEnabled() &&
      !(this.eventStore instanceof PostgresEventStoreService) &&
      !(
        this.eventStore instanceof MongoEventStoreService &&
        mongoTestWriteAuthEnabled()
      )
    ) {
      callback(
        new GrpcStatusError(
          'Append is not authorized',
          status.PERMISSION_DENIED,
        ),
        null,
      );

      return;
    }

    logHotPath('gRPC Streams.Append', {
      summary: summarizeGrpcMetadata(call.metadata),
      trace: {
        metadata: extractGrpcMetadata(call.metadata),
      },
    });
    const operation = this.stats.startOperation('append');
    const writeContext = createWriteContext(call, undefined, false);

    writeContext.context.authorizationMetadata = call.metadata.clone();
    let completed = false;
    const messages: AppendReq[] = [];

    call.on('data', (message: AppendReq) => {
      logStreamRequestMessage('gRPC Streams.Append', message, {
        rpc: 'Streams.Append',
      });
      messages.push(message);
    });

    call.on('end', () => {
      this.eventStore
        .append(messages, writeContext.context)
        .then((response) => {
          completed = true;
          operation.succeeded();
          callback(null, response);
        })
        .catch((error: unknown) => {
          completed = true;
          operation.failed();
          callback(this.mapServiceError(error), null);
        })
        .finally(writeContext.dispose);
    });

    call.on('error', (error) => {
      if (!completed) {
        completed = true;
        operation.failed();
      }

      callback(error, null);
      writeContext.dispose();
    });
  }

  @GrpcMethod('Streams', 'delete')
  delete(
    request: DeleteReq,
    metadata?: Metadata,
    call?: ServerUnaryCall<DeleteReq, DeleteResp>,
  ): Promise<DeleteResp> | Observable<DeleteResp> | DeleteResp {
    if (
      experimentalWriteAuthEnabled() &&
      !(this.eventStore instanceof PostgresEventStoreService) &&
      !(
        this.eventStore instanceof MongoEventStoreService &&
        mongoTestWriteAuthEnabled()
      )
    ) {
      throw new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Delete is not authorized',
      });
    }

    logHotPath('gRPC Streams.Delete', {
      summary: summarizeGrpcMetadata(metadata),
      trace: {
        metadata: extractGrpcMetadata(metadata),
        request,
      },
    });
    const operation = this.stats.startOperation('delete');
    const writeContext = call ? createWriteContext(call) : undefined;

    if (writeContext && metadata) {
      writeContext.context.authorizationMetadata = metadata.clone();
    }

    return (async () => {
      try {
        const response = await this.eventStore.delete(
          request,
          writeContext?.context,
        );

        operation.succeeded();

        return response;
      } catch (error: unknown) {
        operation.failed();
        throw this.createRpcException(error);
      } finally {
        writeContext?.dispose();
      }
    })();
  }

  @GrpcMethod('Streams', 'tombstone')
  tombstone(
    request: TombstoneReq,
    metadata?: Metadata,
    call?: ServerUnaryCall<TombstoneReq, TombstoneResp>,
  ): Promise<TombstoneResp> | Observable<TombstoneResp> | TombstoneResp {
    if (
      experimentalWriteAuthEnabled() &&
      !(this.eventStore instanceof PostgresEventStoreService) &&
      !(
        this.eventStore instanceof MongoEventStoreService &&
        mongoTestWriteAuthEnabled()
      )
    ) {
      throw new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Tombstone is not authorized',
      });
    }

    logHotPath('gRPC Streams.Tombstone', {
      summary: summarizeGrpcMetadata(metadata),
      trace: {
        metadata: extractGrpcMetadata(metadata),
        request,
      },
    });
    const operation = this.stats.startOperation('tombstone');
    const writeContext = call ? createWriteContext(call) : undefined;

    if (writeContext && metadata) {
      writeContext.context.authorizationMetadata = metadata.clone();
    }

    return (async () => {
      try {
        const response = await this.eventStore.tombstone(
          request,
          writeContext?.context,
        );

        operation.succeeded();

        return response;
      } catch (error: unknown) {
        operation.failed();
        throw this.createRpcException(error);
      } finally {
        writeContext?.dispose();
      }
    })();
  }

  @GrpcStreamCall('Streams', 'batchAppend')
  batchAppend(call: ServerDuplexStream<BatchAppendReq, BatchAppendResp>): void {
    // Admit only backends with per-group authorization; unsupported modes fail closed.
    if (
      experimentalWriteAuthEnabled() &&
      !(
        (process.env.EXPERIMENTAL_WRITE_AUTH === 'true' &&
          this.eventStore instanceof PostgresEventStoreService) ||
        (this.eventStore instanceof MongoEventStoreService &&
          mongoTestWriteAuthEnabled())
      )
    ) {
      call.emit(
        'error',
        new GrpcStatusError(
          'Batch append is not authorized',
          status.PERMISSION_DENIED,
        ),
      );

      return;
    }

    logHotPath('gRPC Streams.BatchAppend', {
      summary: summarizeGrpcMetadata(call.metadata),
      trace: {
        metadata: extractGrpcMetadata(call.metadata),
      },
    });

    let cap: number | undefined;
    let lifetime: number | undefined;

    try {
      cap = optionalBatchLimit(
        'BATCH_APPEND_MAX_SESSIONS',
        Number.MAX_SAFE_INTEGER,
      );
      lifetime = optionalBatchLimit(
        'BATCH_APPEND_MAX_SESSION_MS',
        2_147_483_647,
      );
    } catch {
      call.emit(
        'error',
        new GrpcStatusError(
          'Invalid BatchAppend session configuration',
          status.UNAVAILABLE,
        ),
      );

      return;
    }

    if (
      this.shuttingDown ||
      (cap !== undefined && activeBatchAppendSessions >= cap)
    ) {
      call.emit(
        'error',
        new GrpcStatusError(
          this.shuttingDown
            ? 'Server shutting down'
            : 'Batch append session capacity exceeded',
          this.shuttingDown ? status.UNAVAILABLE : status.RESOURCE_EXHAUSTED,
        ),
      );

      return;
    }

    activeBatchAppendSessions++;
    const timer =
      lifetime === undefined
        ? undefined
        : setTimeout(() => {
            session.onClose();
            call.emit(
              'error',
              new GrpcStatusError(
                'Batch append session lifetime exceeded; in-flight outcomes may be unknown',
                status.DEADLINE_EXCEEDED,
              ),
            );
          }, lifetime);

    timer?.unref();

    const closeForShutdown = () => {
      session.onClose();
      call.emit(
        'error',
        new GrpcStatusError('Server shutting down', status.UNAVAILABLE),
      );
    };

    this.batchSessions.add(closeForShutdown);
    const session = new BatchAppendSession(
      call,
      (requestGroup, enqueueResponse, startedAt, retainUntil) =>
        this.handleBatchAppendGroup(
          call,
          requestGroup,
          enqueueResponse,
          startedAt,
          retainUntil,
        ),
      (correlationId) => this.getBatchAppendCorrelationKey(correlationId),
      (error) => this.mapServiceError(error),
      () => {
        clearTimeout(timer);
        activeBatchAppendSessions--;
        this.batchSessions.delete(closeForShutdown);
      },
    );

    call.on('data', (message: BatchAppendReq) => {
      logStreamRequestMessage('gRPC Streams.BatchAppend', message, {
        rpc: 'Streams.BatchAppend',
      });
      session.onData(message);
    });
    call.on('end', () => {
      session.onEnd();
    });
    call.on('cancelled', () => {
      session.onClose();
    });
    call.on('close', () => {
      session.onClose();
    });
    call.on('error', (error) => {
      session.onError(error);
    });
  }

  private async handleBatchAppendGroup(
    call: ServerDuplexStream<BatchAppendReq, BatchAppendResp>,
    requestGroup: BatchAppendReq[],
    enqueueResponse: (response: BatchAppendResp) => Promise<void>,
    startedAt: number,
    retainUntil: (completion: Promise<void>) => void,
  ): Promise<void> {
    const operation = this.stats.startOperation('batchAppend');
    const options = requestGroup.find((request) => request.options)?.options;
    const groupDeadline = this.getBatchAppendDeadline(options, startedAt);
    const writeContext = createWriteContext(call, groupDeadline);

    writeContext.context.retainUntil = retainUntil;
    writeContext.context.authorizationMetadata = call.metadata.clone();

    try {
      let response: BatchAppendResp;

      try {
        response = await this.eventStore.batchAppend(
          requestGroup,
          writeContext.context,
        );
      } finally {
        writeContext.dispose();
      }

      if (call.destroyed) {
        operation.succeeded();

        return;
      }

      await enqueueResponse(response);
      operation.succeeded();
    } catch (error: unknown) {
      operation.failed();

      if (
        error instanceof GrpcStatusError &&
        error.code === status.UNAUTHENTICATED
      ) {
        if (!call.destroyed) {
          call.emit('error', error);
        }

        return;
      }

      const response = this.createBatchAppendErrorResponse(
        error,
        requestGroup[0]?.correlationId,
        options,
        writeContext.context.deadline,
      );

      if (response) {
        await enqueueResponse(response);

        return;
      }

      if (!call.destroyed) {
        call.destroy(this.mapServiceError(error));
      }
    }
  }

  private createBatchAppendErrorResponse(
    error: unknown,
    correlationId: BatchAppendReq['correlationId'],
    options: BatchAppendReq['options'],
    deadline: number | undefined,
  ): BatchAppendResp | undefined {
    const streamIdentifier = options?.streamIdentifier;

    if (!correlationId || !streamIdentifier?.streamName) {
      return undefined;
    }

    const responseFields = {
      correlationId,
      streamIdentifier,
      streamPosition: options?.streamPosition,
      noStream: options?.noStream,
      any: options?.any,
      streamExists: options?.streamExists,
    };

    if (
      error instanceof GrpcStatusError &&
      error.code === status.PERMISSION_DENIED
    ) {
      return {
        ...responseFields,
        error:
          new PostgresProtocolService().createBatchAppendAccessDeniedStatus(),
      };
    }

    if (error instanceof GroupDispatchError) {
      // Only a pre-dispatch cancellation can be reported as a timeout.
      const protocol = new PostgresProtocolService();

      return {
        ...responseFields,
        error:
          error.code === 'cancelled' &&
          deadline !== undefined &&
          Date.now() >= deadline
            ? protocol.createBatchAppendTimeoutStatus()
            : protocol.createBatchAppendUnknownStatus(
                error.code === 'capacity' || error.code === 'closed'
                  ? 'Append was not dispatched.'
                  : undefined,
              ),
      };
    }

    if (
      error instanceof StreamDeletedServiceError &&
      Buffer.from(streamIdentifier.streamName).toString('utf8') ===
        error.streamName
    ) {
      return {
        ...responseFields,
        error:
          new PostgresProtocolService().createBatchAppendStreamDeletedStatus(
            streamIdentifier.streamName,
          ),
      };
    }

    // A backend failure may have happened after a commit; never imply rollback.
    return {
      ...responseFields,
      error: new PostgresProtocolService().createBatchAppendUnknownStatus(),
    };
  }

  private getBatchAppendDeadline(
    options: BatchAppendReq['options'],
    startedAt: number,
  ): number | undefined {
    // protobufjs preserves underscores before digits in this legacy field.
    const absoluteDeadline =
      options?.deadline21100 ??
      (
        options as typeof options & {
          deadline_21_10_0?: NonNullable<typeof options>['deadline21100'];
        }
      )?.deadline_21_10_0;
    const time = absoluteDeadline ?? options?.deadline;

    return time
      ? (absoluteDeadline ? 0 : startedAt) +
          Number(time.seconds) * 1000 +
          // Floor before adding the epoch: floating-point rounding at epoch scale
          // could otherwise extend a sub-millisecond deadline.
          Math.floor(Number(time.nanos ?? 0) / 1_000_000)
      : undefined;
  }

  private getBatchAppendCorrelationKey(
    correlationId: BatchAppendReq['correlationId'],
  ): string {
    const invalid = () => new Error('Invalid batch append correlation id.');

    if (
      !correlationId ||
      (correlationId.string !== undefined) ===
        (correlationId.structured !== undefined)
    ) {
      throw invalid();
    }

    if (correlationId.string !== undefined) {
      if (
        typeof correlationId.string !== 'string' ||
        !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(
          correlationId.string,
        )
      ) {
        throw invalid();
      }

      return correlationId.string.replace(/-/g, '').toLowerCase();
    }

    const structured = correlationId.structured;

    if (!structured || typeof structured !== 'object') {
      throw invalid();
    }

    const bits = (value: unknown): string => {
      let n: bigint;

      if (value === undefined) {
        n = 0n; // Omitted proto3 scalar defaults to zero.
      } else if (typeof value === 'number' && Number.isSafeInteger(value)) {
        n = BigInt(value);
      } else if (typeof value === 'bigint') {
        n = value;
      } else if (
        typeof value === 'string' &&
        /^-?\d+$/.test(value) &&
        value.length <= 20
      ) {
        n = BigInt(value);
      } else if (
        value &&
        typeof value === 'object' &&
        'low' in value &&
        'high' in value &&
        'unsigned' in value
      ) {
        n = this.getStructuredCorrelationBits(value);
      } else {
        throw invalid();
      }

      if (n < -(1n << 63n) || n >= 1n << 64n) {
        throw invalid();
      }

      return BigInt.asUintN(64, n).toString(16).padStart(16, '0');
    };

    return (
      bits(structured.mostSignificantBits) +
      bits(structured.leastSignificantBits)
    );
  }

  private getStructuredCorrelationBits(value: {
    low: unknown;
    high: unknown;
    unsigned: unknown;
  }): bigint {
    const { low, high, unsigned } = value;

    if (
      typeof low !== 'number' ||
      typeof high !== 'number' ||
      !Number.isInteger(low) ||
      !Number.isInteger(high) ||
      low < -2147483648 ||
      low > 2147483647 ||
      high < -2147483648 ||
      high > 2147483647 ||
      typeof unsigned !== 'boolean'
    ) {
      throw new Error('Invalid batch append correlation id.');
    }

    return (BigInt(high >>> 0) << 32n) | BigInt(low >>> 0);
  }

  private createRpcException(error: unknown): RpcException {
    if (error instanceof RpcException) {
      return error;
    }

    const mapped = this.mapServiceError(error);

    if (mapped instanceof GrpcStatusError) {
      const { code, message, details, metadata } = mapped;

      return new RpcException({ code, message, details, metadata });
    }

    return new RpcException(mapped);
  }

  private mapServiceError(error: unknown): Error {
    if (error instanceof StreamDeletedServiceError) {
      const metadata = new Metadata();

      metadata.set('exception', 'stream-deleted');
      metadata.set('stream-name', error.streamName);

      return new GrpcStatusError(
        `Stream "${error.streamName}" is deleted.`,
        status.UNKNOWN,
        'Stream deleted.',
        metadata,
      );
    }

    if (error instanceof InvalidArgumentServiceError) {
      return new GrpcStatusError(error.message, status.INVALID_ARGUMENT);
    }

    return error as Error;
  }
}
