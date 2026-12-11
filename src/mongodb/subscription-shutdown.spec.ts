import { MongoEventStoreService } from './mongodb-event-store.service';
import { ReadReq } from '../interfaces/streams';

test('shutdown leaves Mongo open while a subscription transaction is live', async () => {
  jest.useFakeTimers();
  const originalExitCode = process.exitCode;
  const service = new MongoEventStoreService();
  let release!: () => void;
  let entered!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const started = new Promise<void>((resolve) => {
    entered = resolve;
  });
  const session = {
    withTransaction: async () => {
      entered();
      await gate;

      return { rows: [], visibleRevision: -1 };
    },
    endSession: async () => {},
  };

  jest.spyOn(service['infrastructure'], 'getClient').mockReturnValue({
    db: () => ({ collection: () => ({}) }),
    startSession: () => session,
  } as never);
  const close = jest
    .spyOn(service['infrastructure'], 'close')
    .mockResolvedValue();
  const closeSubscription = jest
    .spyOn(service['infrastructure'], 'closeSubscriptionClient')
    .mockResolvedValue();
  const diagnostic = jest.spyOn(console, 'error').mockImplementation();
  const request = {
    options: { stream: { streamIdentifier: { streamName: Buffer.from('s') } } },
  } as unknown as ReadReq;
  const iterator = service.subscribeToStream(request, () => false);

  try {
    await iterator.next();
    const pending = iterator.next();

    await started;
    const shutdown = service.onModuleDestroy();

    await jest.advanceTimersByTimeAsync(1100);
    await shutdown;
    expect(process.exitCode).toBe(1);
    expect(close).not.toHaveBeenCalled();
    expect(closeSubscription).toHaveBeenCalledTimes(1);
    release();
    await pending;
    await iterator.return(undefined);
    await jest.advanceTimersByTimeAsync(0);
    expect(close).toHaveBeenCalledTimes(1);
    expect(process.exitCode).toBe(1);
  } finally {
    release();
    process.exitCode = originalExitCode;
    diagnostic.mockRestore();
    jest.useRealTimers();
  }
});

test.each(['notifier', 'client'] as const)(
  'a rejected notification %s close retains the transaction client and sticky failure',
  async (stage) => {
    jest.useFakeTimers();
    const originalExitCode = process.exitCode;
    const service = new MongoEventStoreService();
    let reject!: (error: Error) => void;
    const gate = new Promise<void>((_, rejectGate) => {
      reject = rejectGate;
    });
    const error = new Error('injected unconfirmed notification cleanup');

    if (stage === 'notifier') {
      jest
        .spyOn(service['subscriptionNotifier'], 'close')
        .mockReturnValue(gate);
    } else {
      jest
        .spyOn(service['infrastructure'], 'closeSubscriptionClient')
        .mockReturnValue(gate);
    }

    const close = jest
      .spyOn(service['infrastructure'], 'close')
      .mockResolvedValue();
    const diagnostic = jest.spyOn(console, 'error').mockImplementation();

    try {
      const shutdown = service.onModuleDestroy();

      await jest.advanceTimersByTimeAsync(1100);
      await shutdown;
      expect(close).not.toHaveBeenCalled();
      expect(process.exitCode).toBe(1);
      reject(error);
      await jest.advanceTimersByTimeAsync(0);
      // A rejected close does not prove that its underlying work has ended.
      // Keep the conservative fail-closed policy rather than force writer close.
      expect(close).not.toHaveBeenCalled();
      expect(process.exitCode).toBe(1);
      expect(diagnostic).toHaveBeenCalledWith(
        'MongoDB shutdown or client close failed after timeout',
      );
    } finally {
      reject(error);
      process.exitCode = originalExitCode;
      diagnostic.mockRestore();
      jest.useRealTimers();
    }
  },
);

test('shutdown keeps both clients open until notifier work actually settles', async () => {
  jest.useFakeTimers();
  const originalExitCode = process.exitCode;
  const service = new MongoEventStoreService();
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });

  jest.spyOn(service['subscriptionNotifier'], 'close').mockReturnValue(gate);
  const closeSubscription = jest
    .spyOn(service['infrastructure'], 'closeSubscriptionClient')
    .mockResolvedValue();
  const close = jest
    .spyOn(service['infrastructure'], 'close')
    .mockResolvedValue();
  const diagnostic = jest.spyOn(console, 'error').mockImplementation();

  try {
    const shutdown = service.onModuleDestroy();

    await jest.advanceTimersByTimeAsync(1100);
    await shutdown;
    expect(closeSubscription).not.toHaveBeenCalled();
    expect(close).not.toHaveBeenCalled();
    expect(process.exitCode).toBe(1);
    release();
    await jest.advanceTimersByTimeAsync(0);
    expect(closeSubscription).toHaveBeenCalledTimes(1);
    expect(close).toHaveBeenCalledTimes(1);
    expect(process.exitCode).toBe(1);
  } finally {
    release();
    process.exitCode = originalExitCode;
    diagnostic.mockRestore();
    jest.useRealTimers();
  }
});
