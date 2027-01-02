import type { AppendReq } from '../interfaces/streams';

// Only consider fully stored ranges. The boundary precedes the first candidate;
// -1 is internal and cannot be supplied as a numeric protocol revision.
export function replayBoundary(
  options: NonNullable<AppendReq['options']>,
  current: number | null,
  expected: number | undefined,
  count: number,
): number | undefined {
  if (current === null || count === 0 || !Number.isSafeInteger(current + 1)) {
    return undefined;
  }

  if (options.noStream !== undefined) {
    return current === 0 && count === 1 ? -1 : undefined;
  }

  if (expected === undefined || expected < 0 || count > current - expected) {
    return undefined;
  }

  return expected;
}
