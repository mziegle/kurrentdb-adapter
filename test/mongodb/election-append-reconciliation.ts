import { UnknownError } from '@kurrent/kurrentdb-client';

type EventIdentity = { id: string; revision: bigint };
type Outcome = { acknowledged: true } | { acknowledged: false; error: unknown };

export async function reconcileElectionAppend({
  outcome,
  waitForPrimary,
  read,
  retry,
  expectedPrefix,
  target,
}: {
  outcome: Promise<Outcome>;
  waitForPrimary: () => Promise<unknown>;
  read: () => Promise<EventIdentity[]>;
  retry: () => Promise<unknown>;
  expectedPrefix: EventIdentity[];
  target: EventIdentity;
}): Promise<void> {
  const [, result] = await Promise.all([waitForPrimary(), outcome]);

  if (result.acknowledged) {
    return;
  }

  if (!(result.error instanceof UnknownError)) {
    throw result.error;
  }

  const matches = (actual: EventIdentity[], expected: EventIdentity[]) =>
    actual.length === expected.length &&
    actual.every(
      (event, index) =>
        event.id === expected[index].id &&
        event.revision === expected[index].revision,
    );
  const committed = [...expectedPrefix, target];
  const observed = await read();

  if (matches(observed, committed)) {
    return;
  }

  if (!matches(observed, expectedPrefix)) {
    throw new Error(
      'Unexpected stream contents while reconciling election append',
    );
  }

  // Absence is only a snapshot, not proof that the original has settled.
  // The caller must retry the identical event with the same concrete expected
  // revision, so concurrent attempts cannot both advance the stream.
  try {
    await retry();
  } catch (retryError) {
    let afterRetry: EventIdentity[];

    try {
      afterRetry = await read();
    } catch (readError) {
      throw new AggregateError(
        [result.error, retryError, readError],
        'Election append outcome remains unknown after retry and failed read',
      );
    }

    if (matches(afterRetry, committed)) {
      return;
    }

    throw new AggregateError(
      [result.error, retryError],
      'Election append outcome remains unknown after retry; readback did not match',
    );
  }

  if (!matches(await read(), committed)) {
    throw new Error('Unexpected stream contents after reconciled append');
  }
}
