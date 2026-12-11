import type { Document } from 'mongodb';
import type { AppendReq, AppendResp } from '../interfaces/streams';

export function getAppendMismatch(
  options: NonNullable<AppendReq['options']>,
  current: number | null,
  expected: number | undefined,
): AppendResp | undefined {
  if (
    !(
      options.any !== undefined ||
      (options.noStream !== undefined && current === null) ||
      (options.streamExists !== undefined && current !== null) ||
      (expected !== undefined && expected === current)
    )
  ) {
    return {
      wrongExpectedVersion: {
        currentRevision:
          current === null ? undefined : (String(current) as unknown as number),
        currentNoStream: current === null ? {} : undefined,
        expectedRevision:
          expected === undefined
            ? undefined
            : (String(expected) as unknown as number),
        expectedAny: options.any,
        expectedNoStream: options.noStream,
        expectedStreamExists: options.streamExists,
      },
    };
  }
}

export function canRecognizeInitialAppend(
  options: NonNullable<AppendReq['options']>,
  state: Document | null,
  current: number | null,
  eventCount: number,
): boolean {
  // Only a single initial event proves the original request boundary.
  return (
    options.noStream !== undefined &&
    current === 0 &&
    !state?.deleted &&
    (state?.visibleFrom ?? 0) === 0 &&
    eventCount === 1
  );
}
