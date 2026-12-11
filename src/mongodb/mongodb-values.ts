import { status } from '@grpc/grpc-js';
import { Binary, Document } from 'mongodb';
import { GrpcStatusError } from '../event-store/event-store.errors';
import { toNumber as toProtocolNumber } from '../postgres/postgres-value';

export function safeInteger(value: unknown): number {
  const result = Number(value);

  if (!Number.isSafeInteger(result)) {
    throw new GrpcStatusError(
      'MongoDB positions and revisions must be safe integers.',
      status.OUT_OF_RANGE,
    );
  }

  return result;
}

export function toNumber(
  value: Parameters<typeof toProtocolNumber>[0],
): number {
  return safeInteger(toProtocolNumber(value));
}

export function unsupported(operation: string): never {
  throw new GrpcStatusError(
    `MongoDB backend does not support ${operation}.`,
    status.UNIMPLEMENTED,
  );
}

export function visibleFrom(state: Document, policy: Document | null): number {
  safeInteger(state.revision ?? -1);

  return safeInteger(
    Math.max(
      safeInteger(state.visibleFrom ?? 0),
      safeInteger(policy?.truncateBefore ?? 0),
      policy?.maxCount == null
        ? 0
        : safeInteger(state.revision ?? -1) - safeInteger(policy.maxCount) + 1,
    ),
  );
}

export function toBuffer(value: Binary | Buffer): Buffer {
  return Buffer.isBuffer(value) ? value : Buffer.from(value.buffer);
}
