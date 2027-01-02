import type { AppendReq, AppendResp } from '../interfaces/streams';

export function matchesExpectedStreamState(
  options: NonNullable<AppendReq['options']>,
  current: number | null,
  expected: number | undefined,
): boolean {
  if (options.any !== undefined) {
    return true;
  }

  if (current === null) {
    return options.noStream !== undefined;
  }

  return options.streamExists !== undefined || expected === current;
}

export function getAppendMismatch(
  options: NonNullable<AppendReq['options']>,
  current: number | null,
  expected: number | undefined,
): AppendResp | undefined {
  if (matchesExpectedStreamState(options, current, expected)) {
    return undefined;
  }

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
