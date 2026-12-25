import { ScryptPool } from './scrypt-pool';

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => {
    resolve = done;
  });

  return { promise, resolve };
}

describe('bounded scrypt execution', () => {
  it('rejects overload, removes cancelled queued jobs and retains active capacity until settlement', async () => {
    const pool = new ScryptPool(1, 1);
    const first = deferred<Buffer>();
    const active = pool.run(() => first.promise);
    const abort = new AbortController();
    let started = false;
    const queued = pool.run(() => {
      started = true;

      return Promise.resolve(Buffer.alloc(1));
    }, abort.signal);
    const queuedResult = expect(queued).rejects.toThrow();

    await expect(
      pool.run(() => Promise.resolve(Buffer.alloc(1))),
    ).rejects.toThrow();
    abort.abort();
    await queuedResult;
    expect(started).toBe(false);
    const next = pool.run(() => Promise.resolve(Buffer.from('ok')));

    await expect(
      pool.run(() => Promise.resolve(Buffer.alloc(1))),
    ).rejects.toThrow();
    first.resolve(Buffer.from('done'));
    await expect(active).resolves.toEqual(Buffer.from('done'));
    await expect(next).resolves.toEqual(Buffer.from('ok'));
  });

  it('recovers after a synchronous throw or rejected work and never starts a pre-cancelled job', async () => {
    const pool = new ScryptPool(1, 1);

    await expect(
      pool.run(() => {
        throw new Error('failed');
      }),
    ).rejects.toThrow('failed');
    await expect(
      pool.run(() => Promise.reject(new Error('failed'))),
    ).rejects.toThrow('failed');
    const controller = new AbortController();

    controller.abort();
    let started = false;

    await expect(
      pool.run(() => {
        started = true;

        return Promise.resolve();
      }, controller.signal),
    ).rejects.toThrow();
    expect(started).toBe(false);
    await expect(pool.run(() => Promise.resolve('ok'))).resolves.toBe('ok');
  });

  it('does not release an active permit when its caller cancels', async () => {
    const pool = new ScryptPool(1, 0);
    const work = deferred<Buffer>();
    const abort = new AbortController();
    const active = pool.run(() => work.promise, abort.signal);

    abort.abort();
    await expect(
      pool.run(() => Promise.resolve(Buffer.alloc(1))),
    ).rejects.toThrow();
    work.resolve(Buffer.from('done'));
    await expect(active).resolves.toEqual(Buffer.from('done'));
    await expect(
      pool.run(() => Promise.resolve(Buffer.from('ok'))),
    ).resolves.toEqual(Buffer.from('ok'));
  });
});
