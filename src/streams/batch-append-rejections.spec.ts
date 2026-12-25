import { BatchAppendReq } from '../interfaces/streams';
import { BatchAppendSession } from './batch-append-session';
import * as sizing from '../mongodb/request-size';
// oxlint-disable-next-line typescript/no-require-imports
import Long = require('long');
import {
  correlationKey,
  FakeBatchAppendCall,
  createBatchAppendRequest,
  createDeferred,
  flushAsyncWork,
} from './batch-append-session-fixture';

describe('BatchAppendSession', () => {
  it('fails closed on a malformed rejection stream identifier', () => {
    const call = new FakeBatchAppendCall();
    const session = new BatchAppendSession(
      call as never,
      async () => {},
      (id) => id?.string ?? '',
      (error) => error as Error,
    );
    const request = createBatchAppendRequest('bad-name', 'event', true);

    request.options!.streamIdentifier!.streamName = { byteLength: 5 } as never;
    request.proposedMessages[0].data = Buffer.alloc(17 * 1024 * 1024);
    expect(() => session.onData(request)).not.toThrow();
    expect(call.ended).toBe(true);
    expect(call.writes).toHaveLength(0);
  });

  it('fails closed without queuing a rejection when the shared budget cannot cover it', () => {
    const spy = jest.spyOn(sizing, 'requestSize');
    const sessions: BatchAppendSession[] = [];

    const make = (call = new FakeBatchAppendCall()) => {
      const session = new BatchAppendSession(
        call as never,
        async () => {},
        (id) => id?.string ?? '',
        (e) => e as Error,
      );

      sessions.push(session);

      return session;
    };

    for (let i = 0; i < 4; i++) {
      const request = createBatchAppendRequest(String(i), 'event', false);

      request.proposedMessages[0].data = Buffer.alloc(15 * 1024 * 1024);
      make().onData(request);
    }

    const probe = make();

    spy.mockClear();
    probe.onData(createBatchAppendRequest('probe', 'event', false));
    const remaining = spy.mock.calls[1][1];

    probe.onClose();
    const filler = createBatchAppendRequest('filler', 'event', false);

    filler.options!.streamIdentifier!.streamName = new Uint8Array(1);
    filler.proposedMessages[0].customMetadata = new Uint8Array(0);
    filler.proposedMessages[0].data = new Uint8Array(0);
    const overhead = sizing.requestSize(filler, Infinity, true);

    filler.proposedMessages[0].data = new Uint8Array(
      remaining - overhead - 512,
    );
    const fillSession = make();

    fillSession.onData(filler);
    expect(fillSession['pendingMessages'].size).toBe(1);
    const call = new FakeBatchAppendCall();
    const rejectedSession = make(call);
    const rejected = createBatchAppendRequest('rejected', 'event', true);

    rejected.options!.streamIdentifier!.streamName = new Uint8Array(4096);
    rejected.proposedMessages[0].data = Buffer.alloc(17 * 1024 * 1024);
    rejectedSession.onData(rejected);
    expect(call.ended).toBe(true);
    expect(call.writes).toHaveLength(0);
    expect(rejectedSession['rejectionEntries'].size).toBe(0);
    sessions.forEach((session) => session.onClose());
    spy.mockRestore();
  });

  it('drops queued rejections on close but keeps an in-flight response charged until callback', async () => {
    const spy = jest.spyOn(sizing, 'requestSize');

    const probe = () => {
      const peer = new BatchAppendSession(
        new FakeBatchAppendCall() as never,
        async () => {},
        (id) => id?.string ?? '',
        (e) => e as Error,
      );

      spy.mockClear();
      peer.onData(createBatchAppendRequest('probe', 'event', false));
      const limit = spy.mock.calls[1][1];

      peer.onClose();

      return limit;
    };

    const baseline = probe();
    const calls = [new FakeBatchAppendCall(), new FakeBatchAppendCall()];
    const callbacks: ((error?: Error | null) => void)[] = [];
    const sessions = calls.map((call) => {
      jest.spyOn(call, 'write').mockImplementation((_response, callback) => {
        callbacks.push(callback);
      });

      return new BatchAppendSession(
        call as never,
        async () => {},
        (id) => id?.string ?? '',
        (e) => e as Error,
      );
    });
    const payload = Buffer.alloc(17 * 1024 * 1024);

    for (const session of sessions) {
      for (let i = 0; i < 64; i++) {
        const request = createBatchAppendRequest(String(i), 'event', true);

        request.options!.streamIdentifier!.streamName = new Uint8Array(4096);
        request.proposedMessages[0].data = payload;
        session.onData(request);
      }
    }

    await flushAsyncWork();
    expect(callbacks).toHaveLength(2);
    expect(baseline - probe()).toBeGreaterThan(128 * 4096);
    sessions.forEach((session) => session.onClose());
    const afterClose = probe();

    expect(baseline - afterClose).toBeGreaterThanOrEqual(2 * 4096);
    expect(baseline - afterClose).toBeLessThan(128 * 4096);
    callbacks.forEach((callback) => callback(null));
    await flushAsyncWork();
    sessions.forEach((session) => session.onClose());
    expect(probe()).toBe(baseline);
    spy.mockRestore();
  });

  it('charges stalled rejection responses across sessions until their write callback', async () => {
    const spy = jest.spyOn(sizing, 'requestSize');
    const call = new FakeBatchAppendCall();
    let finish!: (error?: Error | null) => void;

    jest.spyOn(call, 'write').mockImplementation((_response, callback) => {
      finish = callback;
    });
    const session = new BatchAppendSession(
      call as never,
      async () => {},
      (id) => id?.string ?? '',
      (e) => e as Error,
    );

    const probe = () => {
      const peer = new BatchAppendSession(
        new FakeBatchAppendCall() as never,
        async () => {},
        (id) => id?.string ?? '',
        (e) => e as Error,
      );

      spy.mockClear();
      peer.onData(createBatchAppendRequest('probe', 'event', false));
      const limit = spy.mock.calls[1][1];

      peer.onClose();

      return limit;
    };

    const baseline = probe();
    const request = createBatchAppendRequest('oversized', 'event', true);

    request.options!.streamIdentifier!.streamName = new Uint8Array(4096);
    request.proposedMessages[0].data = Buffer.alloc(17 * 1024 * 1024);
    session.onData(request);
    await flushAsyncWork();
    expect(baseline - probe()).toBeGreaterThanOrEqual(4096);
    finish(null);
    await flushAsyncWork();
    expect(probe()).toBeGreaterThan(baseline - 4096);
    session.onClose();
    expect(probe()).toBe(baseline);
    spy.mockRestore();
  });

  it('does not dispatch a structured alias of a tombstoned UUID and preserves peers and response id', async () => {
    const call = new FakeBatchAppendCall();
    const handler = jest.fn(async (group: BatchAppendReq[]) => {
      void group;
      await Promise.resolve();
    });
    const session = new BatchAppendSession(
      call as never,
      handler,
      correlationKey,
      (e) => e as Error,
    );
    const id = '00000000-0000-0001-0000-000000000002';
    const rejected = createBatchAppendRequest(id, 'large', false);

    rejected.proposedMessages[0].data = Buffer.alloc(17 * 1024 * 1024);
    session.onData(rejected);
    const alias = createBatchAppendRequest(id, 'late', true);

    alias.correlationId = {
      structured: { mostSignificantBits: 1, leastSignificantBits: 2 },
    };
    session.onData(alias);
    session.onData(
      createBatchAppendRequest(
        '00000000-0000-0001-0000-000000000003',
        'peer',
        true,
      ),
    );
    await flushAsyncWork();
    expect(call.ended).toBe(false);
    expect(call.writes[0].correlationId?.string).toBe(id);
    expect(handler).toHaveBeenCalledTimes(1);
    expect(handler.mock.calls[0][0][0].correlationId?.string).toBe(
      '00000000-0000-0001-0000-000000000003',
    );
    session.onClose();
  });

  it('fails closed on active UUID aliases without dispatching twice', async () => {
    const call = new FakeBatchAppendCall();
    const held = createDeferred<void>();
    const handler = jest.fn(() => held.promise);
    const session = new BatchAppendSession(
      call as never,
      handler,
      correlationKey,
      (e) => e as Error,
    );
    const id = '00000000-0000-0001-0000-000000000002';

    session.onData(createBatchAppendRequest(id, 'first', true));
    const alias = createBatchAppendRequest(id, 'duplicate', true);

    alias.correlationId = {
      structured: { mostSignificantBits: 1, leastSignificantBits: 2 },
    };
    session.onData(alias);
    expect(call.ended).toBe(true);
    expect(handler).toHaveBeenCalledTimes(1);
    expect(call.writes).toHaveLength(0);
    held.resolve();
    await flushAsyncWork();
  });

  it('fails closed before dispatch on malformed correlation UUIDs', () => {
    const call = new FakeBatchAppendCall();
    const handler = jest.fn(async () => {});
    const session = new BatchAppendSession(
      call as never,
      handler,
      correlationKey,
      (e) => e as Error,
    );
    const request = createBatchAppendRequest('not-a-uuid', 'event', true);

    session.onData(request);
    expect(call.destroyed).toBe(true);
    expect(handler).not.toHaveBeenCalled();
    expect(call.writes).toHaveLength(0);
  });

  it('normalizes signed and unsigned Long bits and validates representations', () => {
    const structured = (most: unknown, least: unknown) =>
      ({
        structured: { mostSignificantBits: most, leastSignificantBits: least },
      }) as never;

    expect(
      correlationKey(
        structured(
          Long.fromString('18446744073709551615', true),
          Long.fromInt(-1),
        ),
      ),
    ).toBe(correlationKey({ string: 'FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF' }));
    expect(
      correlationKey(
        structured(Long.fromString('9223372036854775808', true), 0),
      ),
    ).toBe(correlationKey({ string: '80000000-0000-0000-0000-000000000000' }));
    expect(correlationKey(structured(-1, -9223372036854775808n))).toBe(
      correlationKey({ string: 'ffffffff-ffff-ffff-8000-000000000000' }),
    );

    for (const bad of [
      undefined,
      {},
      { string: '' },
      { string: 'not-a-uuid' },
      { string: '00000000-0000-0001-0000-000000000002', structured: {} },
      structured(1.5, 0),
      structured(Number.MAX_SAFE_INTEGER + 1, 0),
      structured('18446744073709551616', 0),
      structured('-9223372036854775809', 0),
      structured({}, 0),
    ]) {
      expect(() => correlationKey(bad as never)).toThrow();
    }
  });

  it('tombstones non-final overflow for the lifetime of the stream while peers continue', async () => {
    const call = new FakeBatchAppendCall();
    const handleGroup = jest.fn(async (group: BatchAppendReq[]) => {
      await Promise.resolve();
      void group;
    });
    const session = new BatchAppendSession(
      call as never,
      handleGroup,
      (id) => id?.string ?? '',
      (error) => error as Error,
    );

    session.onData(createBatchAppendRequest('peer', 'first', false));
    session.onData(createBatchAppendRequest('bad', 'first', false));
    const overflow = createBatchAppendRequest('bad', 'overflow', false);

    overflow.proposedMessages[0].data = Buffer.alloc(17 * 1024 * 1024);
    session.onData(overflow);
    session.onData(createBatchAppendRequest('bad', 'late-final', true));
    session.onData(createBatchAppendRequest('bad', 'duplicate', false));
    session.onData(createBatchAppendRequest('bad', 'duplicate-final', true));
    session.onData(createBatchAppendRequest('peer', 'final', true));
    await flushAsyncWork();
    expect(call.ended).toBe(false);
    expect(call.writes).toHaveLength(1);
    expect(call.writes[0]).toMatchObject({
      correlationId: { string: 'bad' },
      error: { code: 2, message: 'Append was not dispatched.' },
    });
    expect(handleGroup).toHaveBeenCalledTimes(1);
    expect(handleGroup.mock.calls[0][0][0].correlationId?.string).toBe('peer');
    session.onClose();
  });

  it('fails closed only after 64 lifetime tombstones, even after rejection writes finish', async () => {
    const call = new FakeBatchAppendCall();
    const session = new BatchAppendSession(
      call as never,
      async () => {},
      (id) => id?.string ?? '',
      (error) => error as Error,
    );
    const large = Buffer.alloc(17 * 1024 * 1024);

    for (let i = 0; i < 64; i++) {
      const request = createBatchAppendRequest(String(i), 'event', false);

      request.proposedMessages[0].data = large;
      session.onData(request);
      await flushAsyncWork();
    }

    expect(call.writes).toHaveLength(64);
    session.onData(createBatchAppendRequest('0', 'late', true));
    expect(call.ended).toBe(false);
    const extra = createBatchAppendRequest('extra', 'event', false);

    extra.proposedMessages[0].data = large;
    session.onData(extra);
    expect(call.ended).toBe(true);
    expect(call.writes).toHaveLength(64);
  });

  it('keeps a tombstone past the incomplete-group timeout without closing the stream', async () => {
    jest.useFakeTimers();

    try {
      const call = new FakeBatchAppendCall();
      const handler = jest.fn(async () => {});
      const session = new BatchAppendSession(
        call as never,
        handler,
        (id) => id?.string ?? '',
        (error) => error as Error,
      );

      session.onData(createBatchAppendRequest('bad', 'first', false));
      const overflow = createBatchAppendRequest('bad', 'large', false);

      overflow.proposedMessages[0].data = Buffer.alloc(17 * 1024 * 1024);
      session.onData(overflow);
      jest.advanceTimersByTime(60_000);
      session.onData(createBatchAppendRequest('bad', 'late', true));
      await Promise.resolve();
      expect(call.ended).toBe(false);
      expect(handler).not.toHaveBeenCalled();
      expect(call.writes).toHaveLength(1);
      session.onClose();
    } finally {
      jest.useRealTimers();
    }
  });

  it('fails closed on reuse of an active correlation without issuing a false rejection', async () => {
    const call = new FakeBatchAppendCall();
    const held = createDeferred<void>();
    const handler = jest.fn(() => held.promise);
    const session = new BatchAppendSession(
      call as never,
      handler,
      (id) => id?.string ?? '',
      (error) => error as Error,
    );

    session.onData(createBatchAppendRequest('active', 'first', true));
    session.onData(createBatchAppendRequest('active', 'duplicate', true));
    expect(call.ended).toBe(true);
    expect(call.writes).toHaveLength(0);
    expect(handler).toHaveBeenCalledTimes(1);
    held.resolve();
    await flushAsyncWork();
  });

  it('rejects an overflowing final fragment without dispatching it or disturbing another group', async () => {
    const call = new FakeBatchAppendCall();
    const handleGroup = jest.fn(async (group: BatchAppendReq[]) => {
      await Promise.resolve();
      void group;
    });
    const session = new BatchAppendSession(
      call as never,
      handleGroup,
      (id) => id?.string ?? '',
      (error) => error as Error,
    );
    const other = createBatchAppendRequest('other', 'event', false);
    const first = createBatchAppendRequest('rejected', 'event', false);

    first.proposedMessages[0].data = Buffer.alloc(8 * 1024 * 1024);
    session.onData(other);
    session.onData(first);
    const final = createBatchAppendRequest('rejected', 'event', true);

    final.options = undefined;
    final.proposedMessages[0].data = Buffer.alloc(9 * 1024 * 1024);
    session.onData(final);
    await flushAsyncWork();
    expect(call.ended).toBe(false);
    expect(handleGroup).not.toHaveBeenCalled();
    expect(call.writes).toHaveLength(1);
    expect(call.writes[0]).toMatchObject({
      correlationId: { string: 'rejected' },
      error: { code: 2, message: 'Append was not dispatched.' },
    });
    expect(Buffer.from(call.writes[0].streamIdentifier!.streamName)).toEqual(
      first.options!.streamIdentifier!.streamName,
    );
    expect(session['pendingMessages'].size).toBe(1);
    expect(session['retainedBytes']).toBeLessThan(8 * 1024 * 1024);
    session.onData(createBatchAppendRequest('other', 'last', true));
    await flushAsyncWork();
    expect(handleGroup).toHaveBeenCalledTimes(1);
    expect(handleGroup.mock.calls[0][0]).toHaveLength(2);
    session.onClose();
    expect(session['retainedBytes']).toBe(0);
  });

  it('finishes after writing a correlated rejection on input end', async () => {
    const call = new FakeBatchAppendCall();
    let finishWrite!: (error?: Error | null) => void;

    jest.spyOn(call, 'write').mockImplementation((_response, callback) => {
      finishWrite = callback;
    });
    const session = new BatchAppendSession(
      call as never,
      async () => {},
      (id) => id?.string ?? '',
      (error) => error as Error,
    );
    const request = createBatchAppendRequest('oversized', 'event', true);

    request.proposedMessages[0].data = Buffer.alloc(17 * 1024 * 1024);
    session.onData(request);
    session.onEnd();
    await flushAsyncWork();
    expect(call.ended).toBe(false);
    finishWrite(null);
    await flushAsyncWork();
    expect(call.ended).toBe(true);
    session.onClose();
  });

  it('fails closed when rejection responses accumulate beyond their bound', () => {
    const call = new FakeBatchAppendCall();
    const session = new BatchAppendSession(
      call as never,
      async () => {},
      (id) => id?.string ?? '',
      (error) => error as Error,
    );
    const large = Buffer.alloc(17 * 1024 * 1024);

    for (let i = 0; i < 65; i++) {
      const request = createBatchAppendRequest(String(i), 'event', true);

      request.proposedMessages[0].data = large;
      session.onData(request);
    }

    expect(call.ended).toBe(true);
  });
});
