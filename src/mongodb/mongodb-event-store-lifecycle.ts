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

export class MongoDrainUnconfirmedError extends Error {
  constructor() {
    super(
      'MongoDB shutdown unconfirmed; retain borrowed infrastructure until drain succeeds',
    );
    this.name = 'MongoDrainUnconfirmedError';
  }
}

export type ScavengeState = {
  cancelled: boolean;
  controller: AbortController;
  task?: Promise<void>;
};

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
  private startup?: Promise<void>;
  private startupWork?: Promise<void>;
  private readonly ownsInfrastructure: boolean;

  protected readonly scavengeEnabled =
    process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE === 'true';

  protected readonly liveScavengeTransactions = new Set<Promise<unknown>>();
  protected unconfirmedScavengeCleanup = false;
  protected readonly scavenges = new Map<string, ScavengeState>();

  constructor(infrastructure?: MongoInfrastructureService) {
    if (
      infrastructure !== undefined &&
      !MongoInfrastructureService.isConcrete(infrastructure)
    ) {
      throw new Error('Expected a concrete MongoInfrastructureService');
    }

    this.ownsInfrastructure = infrastructure === undefined;

    if (
      process.env.MONGODB_EXPERIMENTAL_GROUP_COMMIT === 'true' &&
      process.env.MONGODB_GROUP_COMMIT_ACKNOWLEDGE_SINGLE_ADAPTER !== 'true'
    ) {
      throw new Error(
        'Experimental MongoDB group commit requires MONGODB_GROUP_COMMIT_ACKNOWLEDGE_SINGLE_ADAPTER=true; this acknowledgement does not enforce single-adapter operation or provide fencing.',
      );
    }

    this.infrastructure =
      infrastructure ??
      new MongoInfrastructureService(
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

  onModuleInit(): Promise<void> {
    if (this.shuttingDown) {
      return Promise.reject(new Error('MongoDB lifecycle is closed'));
    }

    if (this.startup) {
      return this.startup;
    }

    let notifierStarted = false;
    // Register the work before executing user/driver code, including reentrant
    // shutdown. Drain waits for work, not the wrapper that may await shutdown.
    let resolveWork!: () => void;
    let rejectWork!: (reason: unknown) => void;
    const work = (this.startupWork = new Promise<void>((resolve, reject) => {
      resolveWork = resolve;
      rejectWork = reject;
    }));

    this.startup = work.catch(async (error: unknown) => {
      if (!notifierStarted) {
        throw error;
      }

      // Startup cleanup may await shutdown, so shutdown must wait only for work.
      try {
        await this.onModuleDestroy();
      } catch {
        process.exitCode = 1;

        try {
          console.error('MongoDB startup cleanup failed');
        } catch {
          /* Diagnostics cannot replace the startup error. */
        }
      }

      throw error;
    });
    void (async () => {
      if (this.shuttingDown) {
        throw new Error('MongoDB lifecycle is closed');
      }

      if (
        process.env.MONGODB_TEST_WRITE_AUTH !== undefined &&
        process.env.MONGODB_TEST_WRITE_AUTH !== 'false' &&
        !mongoTestWriteAuthEnabled()
      ) {
        throw new Error(
          'Unsafe MongoDB test write authorization configuration',
        );
      }

      await (this.ownsInfrastructure
        ? this.infrastructure.connect()
        : this.infrastructure.connect({ closeOnFailure: false }));

      if (this.shuttingDown) {
        throw new Error('MongoDB lifecycle is closed');
      }

      notifierStarted = true;
      await this.subscriptionNotifier.start(
        this.infrastructure.getSubscriptionDatabase(),
      );
    })().then(resolveWork, rejectWork);

    return this.startup;
  }

  private shutdownResponse?: Promise<void>;
  private drainPromise?: Promise<void>;

  /**
   * Available after shutdown starts, including startup cleanup. Owners must
   * await successful drains from every borrower before closing either client:
   * `await Promise.all(borrowers.map(b => b.whenDrainConfirmed()))`. A rejection
   * or a never-settling drain is not permission to close. Use allSettled when
   * collecting every borrower's error, and close only if every result fulfilled.
   */
  whenDrainConfirmed(): Promise<void> {
    if (!this.drainPromise) {
      throw new Error('MongoDB shutdown has not started');
    }

    return this.drainPromise;
  }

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
    const notifierAndConnection = Promise.allSettled([
      this.subscriptionNotifier.close(),
      this.startupWork?.then(
        () => {},
        () => {},
      ),
    ]).then(async (results) => {
      const failures = results.filter((result) => result.status === 'rejected');

      if (failures.length === 1) {
        throw failures[0].reason;
      }

      if (failures.length) {
        throw new AggregateError(
          failures.map((result): unknown => result.reason as unknown),
          'MongoDB notifier or connection cleanup failed',
        );
      }

      if (this.ownsInfrastructure) {
        await this.infrastructure.closeSubscriptionClient();
      }
    });
    const drained = (this.drainPromise = Promise.allSettled([
      groups,
      admission,
      notifierAndConnection,
      ...this.liveOrdinary,
      ...this.liveReads,
      ...tasks,
    ]).then(async (results) => {
      const failures = results.filter((result) => result.status === 'rejected');

      if (failures.length === 1) {
        throw failures[0].reason;
      }

      if (failures.length) {
        throw new AggregateError(
          failures.map((result): unknown => result.reason as unknown),
          'MongoDB drain failed',
        );
      }

      if (
        this.liveScavengeTransactions.size ||
        this.unconfirmedScavengeCleanup
      ) {
        throw new Error('Scavenge cleanup unconfirmed');
      }

      if (this.ownsInfrastructure) {
        await (this.closingClient ??= this.infrastructure.close());
      }
    }));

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

          if (!this.ownsInfrastructure) {
            throw new MongoDrainUnconfirmedError();
          }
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
