import { UnknownError } from '@kurrent/kurrentdb-client';
import { reconcileElectionAppend } from './election-append-reconciliation';

const seed = [
  { id: 'zero', revision: 0n },
  { id: 'one', revision: 1n },
];
const target = { id: 'two', revision: 2n };

describe('election append reconciliation', () => {
  const unknown = Object.create(UnknownError.prototype) as UnknownError;

  function setup(reads: (typeof seed)[], error: unknown = unknown) {
    const read = jest.fn(() => {
      const result = reads.shift();

      if (!result) {
        return Promise.reject(new Error('unexpected read'));
      }

      return Promise.resolve(result);
    });
    const retry = jest.fn(() => Promise.resolve());
    const waitForPrimary = jest.fn(() => Promise.resolve());
    const outcome = Promise.resolve({ acknowledged: false as const, error });
    const run = () =>
      reconcileElectionAppend({
        outcome,
        waitForPrimary,
        read,
        retry,
        expectedPrefix: seed,
        target,
      });

    return { run, read, retry, waitForPrimary };
  }

  it('does not retry a committed unknown outcome', async () => {
    const t = setup([[...seed, target]]);

    await t.run();
    expect(t.waitForPrimary).toHaveBeenCalledTimes(1);
    expect(t.read).toHaveBeenCalledTimes(1);
    expect(t.retry).not.toHaveBeenCalled();
    expect(t.waitForPrimary.mock.invocationCallOrder[0]).toBeLessThan(
      t.read.mock.invocationCallOrder[0],
    );
  });

  it('retries only after absence is established, then verifies the event', async () => {
    const t = setup([seed, [...seed, target]]);

    await t.run();
    expect(t.retry).toHaveBeenCalledTimes(1);
    expect(t.read).toHaveBeenCalledTimes(2);
    expect(t.read.mock.invocationCallOrder[0]).toBeLessThan(
      t.retry.mock.invocationCallOrder[0],
    );
    expect(t.retry.mock.invocationCallOrder[0]).toBeLessThan(
      t.read.mock.invocationCallOrder[1],
    );
  });

  it.each([
    ['duplicate', [...seed, target, target]],
    ['wrong id', [...seed, { id: 'other', revision: 2n }]],
    ['wrong revision', [...seed, { ...target, revision: 3n }]],
    ['missing prefix', [seed[0]]],
    ['duplicate id in prefix', [seed[0], { id: target.id, revision: 1n }]],
  ])('fails closed on %s', async (_label, observed) => {
    const t = setup([observed]);

    await expect(t.run()).rejects.toThrow();
    expect(t.retry).not.toHaveBeenCalled();
  });

  it('rejects a failed read without retrying', async () => {
    const t = setup([]);

    await expect(t.run()).rejects.toThrow('unexpected read');
    expect(t.retry).not.toHaveBeenCalled();
  });

  it('propagates non-unknown append errors without reading or retrying', async () => {
    const error = new Error('definitive failure');
    const t = setup([], error);

    await expect(t.run()).rejects.toBe(error);
    expect(t.read).not.toHaveBeenCalled();
    expect(t.retry).not.toHaveBeenCalled();
  });

  it('rejects a post-retry mismatch', async () => {
    const t = setup([seed, seed]);

    await expect(t.run()).rejects.toThrow();
    expect(t.retry).toHaveBeenCalledTimes(1);
  });

  it('does not reconcile an acknowledged append', async () => {
    const t = setup([]);

    await reconcileElectionAppend({
      outcome: Promise.resolve({ acknowledged: true }),
      waitForPrimary: t.waitForPrimary,
      read: t.read,
      retry: t.retry,
      expectedPrefix: seed,
      target,
    });
    expect(t.waitForPrimary).toHaveBeenCalledTimes(1);
    expect(t.read).not.toHaveBeenCalled();
    expect(t.retry).not.toHaveBeenCalled();
  });

  it('does not retry if primary discovery fails', async () => {
    const t = setup([seed]);
    const failure = new Error('no primary');

    await expect(
      reconcileElectionAppend({
        outcome: Promise.resolve({ acknowledged: false, error: unknown }),
        waitForPrimary: () => Promise.reject(failure),
        read: t.read,
        retry: t.retry,
        expectedPrefix: seed,
        target,
      }),
    ).rejects.toBe(failure);
    expect(t.read).not.toHaveBeenCalled();
    expect(t.retry).not.toHaveBeenCalled();
  });

  it('reconciles an original commit between absence read and conditional retry', async () => {
    const stream = [...seed];
    const read = jest.fn(() => Promise.resolve([...stream]));
    const retry = jest.fn(() => {
      // Original commits after read; a retry at expected revision 1 is rejected.
      stream.push(target);

      if (stream.at(-1)?.revision !== 1n) {
        return Promise.reject(new Error('wrong expected revision'));
      }

      stream.push(target);

      return Promise.resolve();
    });

    await reconcileElectionAppend({
      outcome: Promise.resolve({ acknowledged: false, error: unknown }),
      waitForPrimary: () => Promise.resolve(),
      read,
      retry,
      expectedPrefix: seed,
      target,
    });
    expect(stream).toEqual([...seed, target]);
    expect(retry).toHaveBeenCalledTimes(1);
    expect(read).toHaveBeenCalledTimes(2);
  });

  it('reconciles an ambiguous retry that committed', async () => {
    const t = setup([seed, [...seed, target]]);

    t.retry.mockRejectedValueOnce(unknown);
    await expect(t.run()).resolves.toBeUndefined();
    expect(t.retry).toHaveBeenCalledTimes(1);
  });

  it('retains the original, retry, and read errors when readback fails', async () => {
    const t = setup([seed]);
    const failure = new Error('retry failed');

    t.retry.mockRejectedValueOnce(failure);
    const result: unknown = await t.run().catch((error: unknown) => error);

    expect(result).toBeInstanceOf(AggregateError);
    expect((result as AggregateError).message).toContain(
      'outcome remains unknown',
    );
    const errors = (result as AggregateError).errors as unknown[];

    expect(errors.slice(0, 2)).toEqual([unknown, failure]);
    expect(errors[2]).toEqual(new Error('unexpected read'));
    expect(t.retry).toHaveBeenCalledTimes(1);
  });

  it.each([[seed], [[...seed, { ...target, id: 'other' }]]])(
    'preserves a retry failure when readback is absent or mismatched (case %#)',
    async (observed) => {
      const t = setup([seed, observed]);
      const failure = new Error('retry failed');

      t.retry.mockRejectedValueOnce(failure);
      const result: unknown = await t.run().catch((error: unknown) => error);

      expect(result).toBeInstanceOf(AggregateError);
      expect((result as AggregateError).message).toContain(
        'outcome remains unknown',
      );
      expect((result as AggregateError).errors).toEqual([unknown, failure]);
      expect(t.retry).toHaveBeenCalledTimes(1);
      expect(t.read).toHaveBeenCalledTimes(2);
    },
  );
});
