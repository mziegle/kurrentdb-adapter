import { ClientSession, Db, Document, FindCursor } from 'mongodb';
import { StreamDeletedServiceError } from '../event-store/event-store.errors';
import { WriteRequestContext } from '../event-store/event-store-backend';
import { AppendReq, AppendResp } from '../interfaces/streams';
import { MongoInfrastructureService } from './mongodb-infrastructure.service';
import { CooperativeDispatcher } from './cooperative-dispatcher';
import { GroupDispatchError } from './group-dispatcher';
import { TransactionAdmission } from './transaction-admission';
import { runMongoGroup } from './group-runner';
import { OrdinaryCleanup } from './ordinary-cleanup';
import { MongoSubscriptionNotifier } from './mongodb-subscription-notifier';
import { mongoTestWriteAuthEnabled } from './mongodb-test-write-auth';

type GroupRequest = {
  stream: string;
  options: NonNullable<AppendReq['options']>;
  events: NonNullable<AppendReq['proposedMessage']>[];
};
export type GroupResult =
  | { kind: 'result'; value: AppendResp }
  | { kind: 'error'; error: StreamDeletedServiceError };

export abstract class MongoEventStoreLifecycle {
  protected readonly infrastructure: MongoInfrastructureService;
  protected readonly groupDispatcher?: CooperativeDispatcher<
    GroupRequest,
    GroupResult
  >;

  protected readonly admission?: TransactionAdmission;
  protected shuttingDown = false;
  private readonly liveOrdinary = new Set<Promise<void>>();
  private readonly liveReads = new Set<Promise<void>>();
  protected readonly subscriptionNotifier = new MongoSubscriptionNotifier();
  private closingClient?: Promise<void>;

  protected readonly scavengeEnabled =
    process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE === 'true';

  protected readonly liveScavengeTransactions = new Set<Promise<unknown>>();
  protected unconfirmedScavengeCleanup = false;
  protected readonly scavenges = new Map<
    string,
    { cancelled: boolean; controller: AbortController; task?: Promise<void> }
  >();

  constructor() {
    if (
      process.env.MONGODB_EXPERIMENTAL_GROUP_COMMIT === 'true' &&
      process.env.MONGODB_GROUP_COMMIT_ACKNOWLEDGE_SINGLE_ADAPTER !== 'true'
    ) {
      throw new Error(
        'Experimental MongoDB group commit requires MONGODB_GROUP_COMMIT_ACKNOWLEDGE_SINGLE_ADAPTER=true; this acknowledgement does not enforce single-adapter operation or provide fencing.',
      );
    }

    this.infrastructure = new MongoInfrastructureService(
      process.env.MONGODB_URI ?? 'mongodb://localhost:27017/?replicaSet=rs0',
      process.env.MONGODB_DATABASE ?? 'kurrentdb_adapter',
    );

    if (process.env.MONGODB_EXPERIMENTAL_GROUP_COMMIT === 'true') {
      const client = this.infrastructure.getClient();
      const db = client.db(this.infrastructure.getDatabaseName());
      const admission = (this.admission = new TransactionAdmission(
        256,
        16 * 1024 * 1024,
      ));

      this.groupDispatcher = new CooperativeDispatcher(
        {
          maxRequests: 32,
          maxEvents: 32,
          maxBytes: 1024 * 1024,
          maxActiveGroups: 1,
          maxRetainedBytes: 4 * 1024 * 1024,
        },
        1,
        (value) => value.stream,
        async (finalize, ownership) => {
          const release = await admission.acquire(1);
          const batch = finalize();

          if (!batch) {
            release();

            return;
          }

          const outcome = await runMongoGroup(
            client,
            batch,
            (value, session) =>
              this.appendGroupMember(
                session,
                db,
                value.options,
                value.stream,
                value.events,
              ),
            { maxAttempts: 1, maxCommitAttempts: 1 },
            ownership(),
          );

          if (outcome.cleanup === 'complete') {
            release();
          }

          return outcome;
        },
      );
    }
  }

  async onModuleInit(): Promise<void> {
    if (
      process.env.MONGODB_TEST_WRITE_AUTH !== undefined &&
      process.env.MONGODB_TEST_WRITE_AUTH !== 'false' &&
      !mongoTestWriteAuthEnabled()
    ) {
      throw new Error('Unsafe MongoDB test write authorization configuration');
    }

    await this.infrastructure.connect();

    try {
      await this.subscriptionNotifier.start(
        this.infrastructure.getSubscriptionDatabase(),
      );
    } catch (error) {
      await this.infrastructure.close();
      throw error;
    }
  }

  private shutdownResponse?: Promise<void>;

  onModuleDestroy(): Promise<void> {
    if (this.shutdownResponse) {
      return this.shutdownResponse;
    }

    this.shuttingDown = true;

    for (const scavenge of this.scavenges.values()) {
      scavenge.cancelled = true;
      scavenge.controller.abort();
    }

    const groups = this.groupDispatcher?.shutdown(1000);
    const admission = this.admission?.shutdown();
    const tasks = [...this.scavenges.values()].flatMap((s) =>
      s.task ? [s.task] : [],
    );
    // The timed group shutdown only settles callers. Admission and live work
    // independently prove that the underlying transactions and cleanup ended.
    const drained = Promise.all([
      groups,
      admission,
      this.subscriptionNotifier
        .close()
        .then(() => this.infrastructure.closeSubscriptionClient()),
      ...this.liveOrdinary,
      ...this.liveReads,
      ...tasks,
    ]).then(async () => {
      if (
        this.liveScavengeTransactions.size ||
        this.unconfirmedScavengeCleanup
      ) {
        throw new Error('Scavenge cleanup unconfirmed');
      }

      await (this.closingClient ??= this.infrastructure.close());
    });

    const report = (message: string) => {
      try {
        console.error(message);
      } catch {
        /* Diagnostics cannot affect safety. */
      }
    };

    let timedOut = false;

    void drained.catch(() => {
      if (timedOut) {
        report('MongoDB shutdown or client close failed after timeout');
        process.exitCode = 1;
      }
    });
    this.shutdownResponse = (async () => {
      let timer: ReturnType<typeof setTimeout> | undefined;

      try {
        const complete = await Promise.race([
          drained.then(() => true),
          new Promise<boolean>((resolve) => {
            timer = setTimeout(() => {
              timedOut = true;
              process.exitCode = 1;
              resolve(false);
            }, 1000);
          }),
        ]);

        if (!complete) {
          report('MongoDB shutdown or client close not confirmed');
        }
      } finally {
        if (timer) {
          clearTimeout(timer);
        }
      }
    })();

    return this.shutdownResponse;
  }

  protected async trackRead<T>(
    work: (cleanup: OrdinaryCleanup) => Promise<T>,
  ): Promise<T> {
    if (this.shuttingDown) {
      throw new GroupDispatchError('closed');
    }

    let release!: () => void;
    const live = new Promise<void>((resolve) => {
      release = resolve;
    });

    this.liveReads.add(live);
    const cleanup: OrdinaryCleanup = { cleanup: 'complete' };

    try {
      return await work(cleanup);
    } finally {
      if (cleanup.cleanup === 'complete') {
        this.liveReads.delete(live);
        release();
      }
    }
  }

  protected async readCursor<T extends Document, R>(
    cursor: FindCursor<T>,
    cleanup: OrdinaryCleanup,
    work: () => Promise<R>,
  ): Promise<R> {
    const previouslyUnconfirmed = cleanup.cleanup === 'unconfirmed';

    cleanup.cleanup = 'unconfirmed';

    try {
      return await work();
    } finally {
      await cursor.close();

      // This only confirms local driver work has settled. The driver suppresses
      // killCursors errors; server-side cursor destruction is not confirmed.
      if (!previouslyUnconfirmed) {
        cleanup.cleanup = 'complete';
      }
    }
  }

  // findOne's internal cursor is only explicitly closed on success.
  protected async readOne<T>(
    cleanup: OrdinaryCleanup,
    work: () => Promise<T>,
  ): Promise<T> {
    const uncertain = cleanup.cleanup === 'unconfirmed';

    cleanup.cleanup = 'unconfirmed';
    const result = await work();

    if (!uncertain) {
      cleanup.cleanup = 'complete';
    }

    return result;
  }

  protected async admitted<T>(
    bytes: number,
    context: WriteRequestContext | undefined,
    work: (cleanup: OrdinaryCleanup) => Promise<T>,
    externalCleanup?: OrdinaryCleanup,
    trackLive?: (task: Promise<T>, cleanup: OrdinaryCleanup) => void,
  ): Promise<T> {
    if (this.shuttingDown) {
      throw new GroupDispatchError('closed');
    }

    const cleanup = externalCleanup ?? { cleanup: 'complete' };
    const release = await this.admission?.acquire(bytes, context);

    if (this.shuttingDown) {
      release?.();
      throw new GroupDispatchError('closed');
    }

    if (
      context?.signal.aborted ||
      (context?.deadline !== undefined && context.deadline <= Date.now())
    ) {
      release?.();
      throw new GroupDispatchError('cancelled');
    }

    const task = (async () => {
      try {
        return await work(cleanup);
      } catch (error) {
        if (cleanup.cleanup === 'unconfirmed') {
          try {
            console.error('MongoDB ordinary cleanup unconfirmed', error);
          } catch {
            // Logging must not alter the uncertain transaction outcome.
          }

          throw new GroupDispatchError('unknown', error);
        }

        throw error;
      } finally {
        if (cleanup.cleanup === 'complete') {
          release?.();
        }
      }
    })();
    const settled = () =>
      cleanup.cleanup === 'complete'
        ? Promise.resolve()
        : new Promise<void>(() => {});
    const live = task.then(settled, settled);

    this.liveOrdinary.add(live);
    void live.then(() => this.liveOrdinary.delete(live));

    if (context?.retainUntil) {
      context.retainUntil(live);
    }

    trackLive?.(task, cleanup);

    if (!context) {
      return task;
    }

    return new Promise<T>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      let settled = false;

      const clear = () => {
        context.signal.removeEventListener('abort', cancel);

        if (timer !== undefined) {
          clearTimeout(timer);
        }
      };

      const cancel = () => {
        if (settled) {
          return;
        }

        settled = true;
        clear();
        reject(new GroupDispatchError('unknown'));
      };

      const expire = () => {
        if (
          context.signal.aborted ||
          (context.deadline !== undefined && context.deadline <= Date.now())
        ) {
          cancel();
        } else if (context.deadline !== undefined) {
          if (timer !== undefined) {
            clearTimeout(timer);
          }

          timer = setTimeout(
            expire,
            Math.min(context.deadline - Date.now(), 2147483647),
          );
        }
      };

      context.signal.addEventListener('abort', cancel, { once: true });
      expire();
      void task.then(
        (value) => {
          expire();

          if (settled) {
            return;
          }

          settled = true;
          clear();
          resolve(value);
        },
        (error: unknown) => {
          expire();

          if (settled) {
            return;
          }

          settled = true;
          clear();
          // Preserve protocol errors, including non-Error driver rejections.
          // oxlint-disable-next-line typescript/prefer-promise-reject-errors
          reject(error);
        },
      );
    });
  }

  protected abstract appendGroupMember(
    session: ClientSession,
    db: Db,
    options: NonNullable<AppendReq['options']>,
    streamName: string,
    events: NonNullable<AppendReq['proposedMessage']>[],
  ): Promise<GroupResult>;
}
