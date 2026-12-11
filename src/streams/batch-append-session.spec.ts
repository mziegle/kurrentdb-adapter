import { BatchAppendReq, BatchAppendResp } from '../interfaces/streams';
import { BatchAppendSession } from './batch-append-session';
import {
  FakeBatchAppendCall,
  createBatchAppendRequest,
  createBatchAppendResponse,
  createDeferred,
  flushAsyncWork,
} from './batch-append-session-fixture';

describe('BatchAppendSession', () => {
  it('expires abandoned incomplete groups so other sessions can use the budget', () => {
    jest.useFakeTimers();

    try {
      const call = new FakeBatchAppendCall();
      const session = new BatchAppendSession(
        call as never,
        async () => {},
        (id) => id?.string ?? '',
        (error) => error as Error,
      );

      session.onData(createBatchAppendRequest('abandoned', 'event', false));
      jest.advanceTimersByTime(30_000);
      expect(call.ended).toBe(true);
      expect(session['retainedBytes']).toBe(0);
    } finally {
      jest.useRealTimers();
    }
  });

  it('shares backing charges across sessions and retains them through closed active cleanup', async () => {
    const calls = Array.from({ length: 8 }, () => new FakeBatchAppendCall());
    const cleanup = createDeferred<void>();
    const sessions = calls.map(
      (call, index) =>
        new BatchAppendSession(
          call as never,
          (_group, _respond, _started, retainUntil) => {
            if (index === 0) {
              retainUntil(cleanup.promise);
            }

            return Promise.resolve();
          },
          (id) => id?.string ?? '',
          (error) => error as Error,
        ),
    );
    const shared = Buffer.alloc(15 * 1024 * 1024);

    for (let i = 0; i < 2; i++) {
      const request = createBatchAppendRequest(String(i), 'event', i === 0);

      request.proposedMessages[0].data = shared.subarray(0, 1);
      sessions[i].onData(request);
    }

    sessions[0].onClose();
    sessions[1].onClose();
    await flushAsyncWork();

    for (let i = 2; i < 5; i++) {
      const request = createBatchAppendRequest(String(i), 'event', false);

      request.proposedMessages[0].data = Buffer.alloc(15 * 1024 * 1024);
      sessions[i].onData(request);
    }

    const sharedAgain = createBatchAppendRequest('shared', 'event', false);

    sharedAgain.proposedMessages[0].data = shared.subarray(0, 1);
    sessions[7].onData(sharedAgain);
    expect(calls[7].ended).toBe(false);
    sessions[7].onClose();
    const overflow = createBatchAppendRequest('overflow', 'event', false);

    overflow.proposedMessages[0].data = Buffer.alloc(15 * 1024 * 1024);
    sessions[5].onData(overflow);
    expect(calls[4].ended).toBe(false);
    expect(calls[5].ended).toBe(false);
    expect(sessions[5]['pendingMessages'].size).toBe(0);
    cleanup.resolve();
    await flushAsyncWork();
    const replacement = createBatchAppendRequest('replacement', 'event', false);

    replacement.proposedMessages[0].data = Buffer.alloc(15 * 1024 * 1024);
    sessions[6].onData(replacement);
    expect(calls[6].ended).toBe(false);
    sessions.forEach((session) => session.onClose());
  });

  it('bounds incomplete requests across sessions and reuses released capacity', () => {
    const calls = Array.from({ length: 6 }, () => new FakeBatchAppendCall());
    const sessions = calls.map(
      (call) =>
        new BatchAppendSession(
          call as never,
          async () => {},
          (id) => id?.string ?? '',
          (error) => error as Error,
        ),
    );

    for (let i = 0; i < 5; i++) {
      const request = createBatchAppendRequest(String(i), 'event', false);

      request.proposedMessages[0].data = Buffer.alloc(15 * 1024 * 1024);
      sessions[i].onData(request);
    }

    expect(calls[3].ended).toBe(false);
    expect(calls[4].ended).toBe(false);
    expect(sessions[4]['pendingMessages'].size).toBe(0);
    sessions[0].onClose();
    const request = createBatchAppendRequest('replacement', 'event', false);

    request.proposedMessages[0].data = Buffer.alloc(15 * 1024 * 1024);
    sessions[5].onData(request);
    expect(calls[5].ended).toBe(false);
    sessions.forEach((session) => session.onClose());
  });

  it('fails closed without throwing when the correlation id is malformed', () => {
    const call = new FakeBatchAppendCall();
    const session = new BatchAppendSession(
      call as never,
      async () => {},
      () => {
        throw new Error('Missing correlation id');
      },
      (error) => error as Error,
    );
    const request = createBatchAppendRequest('a', 'event', false);

    request.correlationId = undefined;
    expect(() => session.onData(request)).not.toThrow();
    expect(call.destroyed).toBe(true);
    expect(session['pendingMessages'].size).toBe(0);
  });

  it('fails closed before retaining unbounded incomplete correlations', () => {
    const call = new FakeBatchAppendCall();
    const handleGroup = jest.fn(async () => {});
    const session = new BatchAppendSession(
      call as never,
      handleGroup,
      (id) => id?.string ?? '',
      (error) => error as Error,
    );

    for (let i = 0; i < 200; i++) {
      session.onData(createBatchAppendRequest(String(i), 'event', false));
    }

    expect(call.ended).toBe(true);
    expect(handleGroup).not.toHaveBeenCalled();
  });

  it('rejects only the group exceeding the byte budget', () => {
    const call = new FakeBatchAppendCall();
    const session = new BatchAppendSession(
      call as never,
      async () => {},
      (id) => id?.string ?? '',
      (error) => error as Error,
    );

    for (const id of ['a', 'b', 'c']) {
      const request = createBatchAppendRequest(id, 'event', false);

      request.proposedMessages[0].data = Buffer.alloc(6 * 1024 * 1024);
      session.onData(request);
    }

    expect(call.ended).toBe(false);
    expect(session['pendingMessages'].size).toBe(2);
    session.onClose();
  });

  it('charges shared backing once across fragments and groups until the last handler settles', async () => {
    const call = new FakeBatchAppendCall();
    const held = createDeferred<void>();
    const session = new BatchAppendSession(
      call as never,
      () => held.promise,
      (id) => id?.string ?? '',
      (error) => error as Error,
    );
    const shared = Buffer.alloc(10 * 1024 * 1024);

    for (const [id, final] of [
      ['a', false],
      ['a', true],
      ['b', false],
    ] as const) {
      const request = createBatchAppendRequest(id, 'event', final);

      request.proposedMessages[0].data = shared.subarray(0, 1);
      session.onData(request);
    }

    expect(call.ended).toBe(false);
    held.resolve();
    await flushAsyncWork();
    const request = createBatchAppendRequest('c', 'event', false);

    request.proposedMessages[0].data = Buffer.alloc(7 * 1024 * 1024);
    session.onData(request);
    expect(call.ended).toBe(false);
    expect(session['pendingMessages'].size).toBe(1);
    session.onClose();
    expect(session['retainedBytes']).toBe(0);
  });

  it('keeps shared active storage charged after incomplete groups close and releases it on settlement', async () => {
    const call = new FakeBatchAppendCall();
    const held = createDeferred<void>();
    const session = new BatchAppendSession(
      call as never,
      () => held.promise,
      (id) => id?.string ?? '',
      (error) => error as Error,
    );
    const shared = Buffer.alloc(8 * 1024 * 1024);

    for (const [id, final] of [
      ['active', true],
      ['pending', false],
    ] as const) {
      const request = createBatchAppendRequest(id, 'event', final);

      request.proposedMessages[0].data = shared.subarray(0, 1);
      session.onData(request);
    }

    session.onClose();
    expect(session['retainedBytes']).toBeGreaterThanOrEqual(shared.byteLength);
    held.resolve();
    await flushAsyncWork();
    expect(session['retainedBytes']).toBe(0);
    expect(session['retainedBackings'].size).toBe(0);
  });

  it('accounts for backing storage retained by a small byte-array view', () => {
    const call = new FakeBatchAppendCall();
    const session = new BatchAppendSession(
      call as never,
      async () => {},
      (id) => id?.string ?? '',
      (error) => error as Error,
    );
    const request = createBatchAppendRequest('a', 'event', false);

    request.proposedMessages[0].data = Buffer.alloc(20 * 1024 * 1024).subarray(
      0,
      1,
    );
    session.onData(request);
    expect(call.ended).toBe(false);
    expect(session['pendingMessages'].size).toBe(0);
    session.onClose();
  });

  it('bounds the total retained event count across fragments', () => {
    const call = new FakeBatchAppendCall();
    const session = new BatchAppendSession(
      call as never,
      async () => {},
      (id) => id?.string ?? '',
      (error) => error as Error,
    );

    for (let i = 0; i < 101; i++) {
      const request = createBatchAppendRequest('a', 'event', false);

      request.proposedMessages = Array.from({ length: 100 }, () => ({
        ...request.proposedMessages[0],
        id: { ...request.proposedMessages[0].id },
        metadata: { ...request.proposedMessages[0].metadata },
        data: Buffer.alloc(0),
        customMetadata: Buffer.alloc(0),
      }));
      session.onData(request);

      if (i < 100) {
        expect(call.ended).toBe(false);
      }
    }

    expect(call.ended).toBe(false);
    expect(session['retainedEvents']).toBe(0);
    session.onClose();
  });

  it('counts dispatched groups until their handlers settle', async () => {
    const call = new FakeBatchAppendCall();
    const held = createDeferred<void>();
    const session = new BatchAppendSession(
      call as never,
      () => held.promise,
      (id) => id?.string ?? '',
      (error) => error as Error,
    );

    for (let i = 0; i < 65; i++) {
      session.onData(createBatchAppendRequest(String(i), 'event', true));
    }

    await flushAsyncWork();
    expect(call.ended).toBe(false);
    expect(call.writes).toHaveLength(1);
    expect(call.writes[0].correlationId).toEqual({
      string: '64',
      structured: undefined,
    });
    held.resolve();
    await flushAsyncWork();
    session.onClose();
  });

  it('clears incomplete fragments immediately on stream error', () => {
    const call = new FakeBatchAppendCall();
    const session = new BatchAppendSession(
      call as never,
      async () => {},
      (id) => id?.string ?? '',
      (error) => error as Error,
    );

    session.onData(createBatchAppendRequest('a', 'event', false));
    session.onError(new Error('cancelled'));
    expect(session['retainedBytes']).toBe(0);
    expect(session['retainedEvents']).toBe(0);
    expect(session['pendingMessages'].size).toBe(0);
  });

  it('releases incomplete groups at input end while active writes settle', () => {
    const call = new FakeBatchAppendCall();
    const held = createDeferred<void>();
    const session = new BatchAppendSession(
      call as never,
      () => held.promise,
      (id) => id?.string ?? '',
      (error) => error as Error,
    );

    session.onData(createBatchAppendRequest('active', 'event', true));
    session.onData(createBatchAppendRequest('pending', 'event', false));
    session.onEnd();
    expect(session['pendingMessages'].size).toBe(0);
    held.resolve();
  });

  it('reuses accounting after completed groups settle', async () => {
    const call = new FakeBatchAppendCall();
    const session = new BatchAppendSession(
      call as never,
      async () => {},
      (id) => id?.string ?? '',
      (error) => error as Error,
    );

    for (let i = 0; i < 100; i++) {
      session.onData(createBatchAppendRequest(String(i), 'event', true));
      await flushAsyncWork();
    }

    expect(call.destroyed).toBe(false);
    expect(session['retainedBytes']).toBe(0);
    expect(session['retainedEvents']).toBe(0);
  });

  it('fails closed and releases incomplete groups if a handler throws synchronously', () => {
    const call = new FakeBatchAppendCall();
    const session = new BatchAppendSession(
      call as never,
      () => {
        throw new Error('handler failed');
      },
      (id) => id?.string ?? '',
      (error) => error as Error,
    );

    session.onData(createBatchAppendRequest('pending', 'event', false));
    expect(() =>
      session.onData(createBatchAppendRequest('active', 'event', true)),
    ).not.toThrow();
    expect(call.destroyed).toBe(true);
    expect(session['retainedBytes']).toBe(0);
  });

  it('keeps interleaved correlation groups isolated before dispatching them', async () => {
    const firstGroup = createDeferred<BatchAppendResp>();
    const secondGroup = createDeferred<BatchAppendResp>();
    const handleGroup = jest.fn<
      Promise<void>,
      [BatchAppendReq[], (response: BatchAppendResp) => Promise<void>]
    >((requestGroup, enqueueResponse) => {
      const correlationId = requestGroup[0]?.correlationId?.string;

      if (correlationId === 'alpha') {
        return firstGroup.promise.then((response) => enqueueResponse(response));
      }

      if (correlationId === 'beta') {
        return secondGroup.promise.then((response) =>
          enqueueResponse(response),
        );
      }

      throw new Error(
        `Unexpected correlation id ${correlationId ?? 'missing'}`,
      );
    });
    const call = new FakeBatchAppendCall();
    const session = new BatchAppendSession(
      call as never,
      handleGroup,
      (correlationId) => {
        if (!correlationId?.string) {
          throw new Error('Missing correlation id');
        }

        return correlationId.string;
      },
      (error) => error as Error,
    );

    session.onData(createBatchAppendRequest('alpha', 'alpha-1', false));
    session.onData(createBatchAppendRequest('beta', 'beta-1', false));
    session.onData(createBatchAppendRequest('beta', 'beta-2', true));
    session.onData(createBatchAppendRequest('alpha', 'alpha-2', true));
    session.onEnd();

    await flushAsyncWork();

    expect(handleGroup).toHaveBeenCalledTimes(2);
    expect(handleGroup.mock.calls[0]?.[0]).toMatchObject([
      {
        correlationId: { string: 'beta' },
        isFinal: false,
        proposedMessages: [{ metadata: { type: 'beta-1' } }],
      },
      {
        correlationId: { string: 'beta' },
        isFinal: true,
        proposedMessages: [{ metadata: { type: 'beta-2' } }],
      },
    ]);
    expect(handleGroup.mock.calls[1]?.[0]).toMatchObject([
      {
        correlationId: { string: 'alpha' },
        isFinal: false,
        proposedMessages: [{ metadata: { type: 'alpha-1' } }],
      },
      {
        correlationId: { string: 'alpha' },
        isFinal: true,
        proposedMessages: [{ metadata: { type: 'alpha-2' } }],
      },
    ]);
    expect(call.ended).toBe(false);

    secondGroup.resolve(createBatchAppendResponse('beta'));
    await flushAsyncWork();
    expect(call.writes).toEqual([createBatchAppendResponse('beta')]);
    expect(call.ended).toBe(false);

    firstGroup.resolve(createBatchAppendResponse('alpha'));
    await flushAsyncWork();
    expect(call.writes).toEqual([
      createBatchAppendResponse('beta'),
      createBatchAppendResponse('alpha'),
    ]);
    expect(call.ended).toBe(true);
  });

  it('does not write or end the stream after the duplex call closes', async () => {
    const deferredResponse = createDeferred<BatchAppendResp>();
    const handleGroup = jest.fn<
      Promise<void>,
      [BatchAppendReq[], (response: BatchAppendResp) => Promise<void>]
    >((_, enqueueResponse) =>
      deferredResponse.promise.then((response) => enqueueResponse(response)),
    );
    const call = new FakeBatchAppendCall();
    const session = new BatchAppendSession(
      call as never,
      handleGroup,
      (correlationId) => {
        if (!correlationId?.string) {
          throw new Error('Missing correlation id');
        }

        return correlationId.string;
      },
      (error) => error as Error,
    );

    session.onData(createBatchAppendRequest('alpha', 'alpha-1', true));
    session.onEnd();

    await flushAsyncWork();
    session.onClose();

    deferredResponse.resolve(createBatchAppendResponse('alpha'));
    await flushAsyncWork();

    expect(handleGroup).toHaveBeenCalledTimes(1);
    expect(call.writes).toEqual([]);
    expect(call.ended).toBe(false);
    expect(call.destroyed).toBe(false);
  });
});
