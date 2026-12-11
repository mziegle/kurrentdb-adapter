import type { Metadata, status } from '@grpc/grpc-js';

export class StreamDeletedServiceError extends Error {
  constructor(readonly streamName: string) {
    super(`Stream "${streamName}" is deleted.`);
  }
}

export class InvalidArgumentServiceError extends Error {}

export class GrpcStatusError extends Error {
  constructor(
    message: string,
    readonly code: status,
    readonly details: string = message,
    readonly metadata?: Metadata,
  ) {
    super(message);
  }
}
