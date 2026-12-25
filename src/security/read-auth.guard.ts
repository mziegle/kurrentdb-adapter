import {
  Inject,
  CanActivate,
  ExecutionContext,
  Injectable,
  Optional,
} from '@nestjs/common';
import { RpcException } from '@nestjs/microservices';
import { Metadata, ServerWritableStream, status } from '@grpc/grpc-js';
import { Pool, PoolClient } from 'pg';
import { ReadReq, ReadResp } from '../interfaces/streams';
import {
  EVENT_STORE_BACKEND,
  EventStoreBackend,
} from '../event-store/event-store-backend';
import { PostgresEventStoreService } from '../postgres/postgres-event-store.service';
import {
  getStreamRetentionPolicy,
  isStreamTombstoned,
} from '../postgres/postgres-stream-state';
import { MongoEventStoreService } from '../mongodb/mongodb-event-store.service';
import { isBackwardsRead, toNumber } from '../postgres/postgres-value';
import { evaluateAcl } from './acl';
import {
  PRINCIPAL_SERVICE,
  PrincipalService,
  AuthenticatedPrincipal,
} from './principal.service';

/** Experimental Read-only tracer, not a server-wide security boundary. */
@Injectable()
export class ReadAuthGuard implements CanActivate {
  private pool?: Pool;
  private static readonly results = new WeakMap<ReadReq, ReadResp[]>();
  private static readonly subscriptions = new WeakMap<
    ReadReq,
    { initial: ReadResp[]; next: (cursor: number) => Promise<ReadResp[]> }
  >();

  takeSubscription(
    request: ReadReq,
  ):
    | { initial: ReadResp[]; next: (cursor: number) => Promise<ReadResp[]> }
    | undefined {
    const result = ReadAuthGuard.subscriptions.get(request);

    ReadAuthGuard.subscriptions.delete(request);

    return result;
  }

  takeResult(request: ReadReq): ReadResp[] | undefined {
    const result = ReadAuthGuard.results.get(request);

    ReadAuthGuard.results.delete(request);

    return result;
  }

  /** Read an authenticated subscription page in its own snapshot. */
  async readSubscriptionPage(
    context: ExecutionContext,
    cursor: number,
  ): Promise<ReadResp[]> {
    const rpc = context.switchToRpc();
    const request = rpc.getData<ReadReq>();
    const options = request?.options;

    if (
      process.env.EXPERIMENTAL_READ_AUTH !== 'true' ||
      process.env.EVENT_STORE_BACKEND !== 'postgres' ||
      !options?.subscription ||
      !options.stream?.streamIdentifier?.streamName ||
      options.all ||
      options.filter ||
      options.resolveLinks ||
      isBackwardsRead(options.readDirection) ||
      !Number.isSafeInteger(cursor) ||
      cursor < -1 ||
      cursor >= Number.MAX_SAFE_INTEGER
    ) {
      throw new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Read not authorized',
      });
    }

    const page = {
      ...request,
      options: {
        ...options,
        stream: {
          ...options.stream,
          start: undefined,
          end: undefined,
          revision: cursor + 1,
        },
        subscription: undefined,
        count: 100,
      },
    } as ReadReq;

    await this.activate(context, page);
    const result = this.takeResult(page);

    if (!result) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'Read unavailable',
      });
    }

    return result;
  }

  async onModuleDestroy(): Promise<void> {
    await this.pool?.end();
  }

  constructor(
    @Inject(PRINCIPAL_SERVICE) private readonly principals: PrincipalService,
    @Optional()
    @Inject(EVENT_STORE_BACKEND)
    private readonly backend?: EventStoreBackend,
  ) {}

  async canActivate(context: ExecutionContext): Promise<boolean> {
    const request = context.switchToRpc().getData<ReadReq>();

    if (
      process.env.EXPERIMENTAL_READ_AUTH === 'true' &&
      process.env.EVENT_STORE_BACKEND === 'postgres' &&
      request?.options?.subscription
    ) {
      const stream = request.options.stream;

      if (
        !stream?.start ||
        stream.end ||
        stream.revision !== undefined ||
        Buffer.from(stream.streamIdentifier?.streamName ?? [])
          .toString('utf8')
          .startsWith('$')
      ) {
        throw new RpcException({
          code: status.PERMISSION_DENIED,
          message: 'Unsupported subscription',
        });
      }

      const initial = await this.readSubscriptionPage(context, -1);

      ReadAuthGuard.subscriptions.set(request, {
        initial,
        next: (cursor) => this.readSubscriptionPage(context, cursor),
      });

      return true;
    }

    return this.activate(context);
  }

  private async activate(
    context: ExecutionContext,
    override?: ReadReq,
  ): Promise<boolean> {
    const mode = process.env.EXPERIMENTAL_READ_AUTH;

    if (mode === undefined || mode === 'false') {
      return true;
    }

    if (mode === 'true' && process.env.EVENT_STORE_BACKEND === 'mongodb') {
      if (
        process.env.SECURITY_DISPOSABLE !== 'yes' ||
        !/^127\.0\.0\.1:\d+$/.test(process.env.GRPC_URL ?? '') ||
        !(this.backend instanceof MongoEventStoreService)
      ) {
        throw new RpcException({
          code: status.UNAVAILABLE,
          message: 'Read authentication configuration unavailable',
        });
      }

      const request = context.switchToRpc().getData<ReadReq>();
      const metadata = context.switchToRpc().getContext<Metadata>();
      const call = context.getArgByIndex<
        ServerWritableStream<ReadReq, ReadResp> | undefined
      >(2);

      if (call?.cancelled) {
        throw new RpcException({
          code: status.CANCELLED,
          message: 'Read cancelled',
        });
      }

      const responses = await this.backend.readAuthenticated(request, metadata);

      if (call?.cancelled) {
        throw new RpcException({
          code: status.CANCELLED,
          message: 'Read cancelled',
        });
      }

      ReadAuthGuard.results.set(request, responses);

      return true;
    }

    if (
      mode !== 'true' ||
      process.env.EVENT_STORE_BACKEND === 'mongodb' ||
      !process.env.POSTGRES_URL
    ) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'Read authentication configuration unavailable',
      });
    }

    if (!(this.backend instanceof PostgresEventStoreService)) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'Read backend unavailable',
      });
    }

    this.pool ??= new Pool({
      connectionString: process.env.POSTGRES_URL,
      connectionTimeoutMillis: 1000,
      statement_timeout: 1000,
    });
    const call = context.getArgByIndex<
      ServerWritableStream<ReadReq, ReadResp> | undefined
    >(2);

    const checkCancelled = () => {
      if (call?.cancelled) {
        throw new RpcException({
          code: status.CANCELLED,
          message: 'Read cancelled',
        });
      }
    };

    let client: PoolClient | undefined;
    let destroy = false;

    try {
      client = await this.pool.connect();
      checkCancelled();
      await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      const request = override ?? context.switchToRpc().getData<ReadReq>();

      await this.authorize(context, client, checkCancelled, request);
      checkCancelled();

      let subscriptionRevision: number | undefined;
      let subscriptionCurrentRevision: number | null = null;

      if (override) {
        const name = Buffer.from(
          request.options!.stream!.streamIdentifier!.streamName,
        ).toString('utf8');
        const state = await getStreamRetentionPolicy(client, name);

        if (
          state.currentGeneration !== 0 ||
          state.currentRevision === null ||
          state.deletedAt ||
          state.maxAge !== null ||
          state.maxCount !== null ||
          state.truncateBefore !== null ||
          (await isStreamTombstoned(name, client))
        ) {
          throw new RpcException({
            code: status.FAILED_PRECONDITION,
            message: 'Subscription stream state unsupported',
          });
        }

        subscriptionRevision = toNumber(request.options!.stream!.revision!);
        subscriptionCurrentRevision = state.currentRevision;
      }

      const responses = await this.backend.readWithClient(request, client);

      if (subscriptionRevision !== undefined) {
        let expected = subscriptionRevision;

        for (const response of responses) {
          const revision = response.event?.event?.streamRevision;

          if (revision === undefined || toNumber(revision) !== expected) {
            throw new RpcException({
              code: status.FAILED_PRECONDITION,
              message: 'Subscription cursor gap',
            });
          }

          expected++;
        }

        if (
          responses.length < 100 &&
          subscriptionCurrentRevision !== null &&
          expected <= subscriptionCurrentRevision
        ) {
          throw new RpcException({
            code: status.FAILED_PRECONDITION,
            message: 'Subscription cursor gap',
          });
        }
      }

      checkCancelled();
      await client.query('COMMIT');
      checkCancelled();
      ReadAuthGuard.results.set(request, responses);

      return true;
    } catch (error) {
      if (client) {
        try {
          await client.query('ROLLBACK');
        } catch {
          destroy = true;
        }
      }

      if (error instanceof RpcException) {
        throw error;
      }

      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'Read unavailable',
      });
    } finally {
      client?.release(destroy);
    }
  }

  private async authorize(
    context: ExecutionContext,
    client: PoolClient,
    checkCancelled: () => void,
    request: ReadReq,
  ): Promise<void> {
    const rpc = context.switchToRpc();
    const authMetadata = rpc.getContext<Metadata>();

    // Anonymous reads remain denied; do not treat absent credentials as a
    // failed authentication attempt or enable public ACL access here.
    if (!authMetadata?.get('authorization').length) {
      throw new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Read not authorized',
      });
    }

    const call = context.getArgByIndex<
      ServerWritableStream<ReadReq, ReadResp> | undefined
    >(2);
    const cancellation = new AbortController();
    const onCancel = () => cancellation.abort();

    call?.on('cancelled', onCancel);

    if (call?.cancelled) {
      cancellation.abort();
    }

    const deadline = call?.getDeadline();
    const deadlineMs = deadline instanceof Date ? deadline.getTime() : deadline;
    const remaining =
      deadlineMs === undefined ? Infinity : deadlineMs - Date.now();

    if (remaining <= 0) {
      cancellation.abort();
    }

    const timer =
      Number.isFinite(remaining) && remaining > 0 && remaining <= 2147483647
        ? setTimeout(onCancel, remaining)
        : undefined;
    let principal: AuthenticatedPrincipal;

    try {
      principal = await this.principals.authenticate(
        authMetadata,
        client,
        call ? cancellation.signal : undefined,
      );
    } finally {
      call?.removeListener('cancelled', onCancel);

      if (timer) {
        clearTimeout(timer);
      }
    }

    checkCancelled();
    const options = request?.options;
    const bytes = options?.stream?.streamIdentifier?.streamName;
    const raw =
      options?.all && !options?.stream
        ? '$all'
        : bytes
          ? Buffer.from(bytes).toString('utf8')
          : '';

    const count = options?.count === undefined ? NaN : toNumber(options.count);

    if (
      !raw ||
      options?.subscription ||
      options?.resolveLinks ||
      !Number.isSafeInteger(count) ||
      count < 1 ||
      count > 1000
    ) {
      throw new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Read not authorized',
      });
    }

    const isMeta = raw.startsWith('$$');
    const stream = isMeta ? raw.slice(2) : raw;

    if (!stream) {
      throw new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Read not authorized',
      });
    }

    let metadata: unknown = {};
    let settings: Record<string, unknown> = {};

    try {
      const result = await client.query<{
        stream_name: string;
        data: Buffer | null;
        oversized: boolean | null;
        deleted_at: Date | null;
        current_generation: string | null;
        tombstoned: boolean;
        has_history: boolean;
      }>(
        `SELECT requested.stream_name, e.data, e.oversized, p.deleted_at, p.current_generation,
                EXISTS (SELECT 1 FROM tombstoned_streams t WHERE t.stream_name = requested.stream_name) AS tombstoned,
                EXISTS (SELECT 1 FROM stream_events h WHERE h.stream_name = requested.stream_name) AS has_history
         FROM unnest($1::text[]) AS requested(stream_name)
         LEFT JOIN stream_retention_policies p ON p.stream_name = requested.stream_name
         LEFT JOIN LATERAL (
           SELECT CASE WHEN octet_length(data) <= 65536 THEN data END AS data,
                  octet_length(data) > 65536 AS oversized FROM stream_events
           WHERE stream_name = requested.stream_name
             AND stream_generation = COALESCE(p.current_generation, 0)
           ORDER BY stream_revision DESC LIMIT 1
         ) e ON TRUE`,
        [[`$$${stream}`, '$settings']],
      );

      if (result.rows.length !== 2) {
        throw new Error('Incomplete authorization state');
      }

      for (const row of result.rows) {
        if (row.oversized || row.deleted_at !== null || row.tombstoned) {
          throw new Error('Deleted authorization state');
        }

        if (row.data === null) {
          if (row.current_generation !== null || row.has_history) {
            throw new Error('Unavailable authorization state');
          }

          continue;
        }

        const value: unknown = JSON.parse(
          Buffer.from(row.data).toString('utf8'),
        );

        if (row.stream_name === '$settings') {
          if (!value || typeof value !== 'object' || Array.isArray(value)) {
            throw new Error('Invalid settings');
          }

          settings = value as Record<string, unknown>;
        } else {
          metadata = value;
        }
      }
    } catch {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'Read authorization unavailable',
      });
    }

    if (
      !evaluateAcl({
        stream,
        action: isMeta ? 'metaread' : 'read',
        principal: { username: principal.login, groups: [...principal.groups] },
        metadata,
        defaultsKnown: true,
        userDefault: settings.$userStreamAcl,
        systemDefault: settings.$systemStreamAcl,
      })
    ) {
      throw new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Read not authorized',
      });
    }
  }
}
