import { status } from '@grpc/grpc-js';
import { WriteRequestContext } from '../event-store/event-store-backend';
import {
  GrpcStatusError,
  StreamDeletedServiceError,
} from '../event-store/event-store.errors';
import {
  AppendReq,
  AppendResp,
  BatchAppendReq,
  BatchAppendResp,
} from '../interfaces/streams';
import { PostgresProtocolService } from '../postgres/postgres-protocol.service';
import { GroupDispatchError } from './group-dispatcher';

export async function mongoBatchAppend(
  requests: BatchAppendReq[],
  context: WriteRequestContext | undefined,
  append: (
    messages: AppendReq[],
    context?: WriteRequestContext,
  ) => Promise<AppendResp>,
  protocol: PostgresProtocolService,
): Promise<BatchAppendResp> {
  const first = requests[0];
  const options = requests.find((request) => request.options)?.options;

  if (!first?.correlationId || !options?.streamIdentifier?.streamName) {
    throw new Error('Batch append requires correlation and stream options.');
  }

  let result: AppendResp;

  try {
    result = await append(
      [
        {
          options: {
            streamIdentifier: options.streamIdentifier,
            revision: options.streamPosition,
            noStream: options.noStream,
            any: options.any,
            streamExists: options.streamExists,
          },
        },
        ...requests.flatMap((request) =>
          (request.proposedMessages ?? []).map((proposedMessage) => ({
            proposedMessage,
          })),
        ),
      ],
      context,
    );
  } catch (error) {
    if (error instanceof StreamDeletedServiceError) {
      return {
        correlationId: first.correlationId,
        streamIdentifier: options.streamIdentifier,
        streamPosition: options.streamPosition,
        noStream: options.noStream,
        any: options.any,
        streamExists: options.streamExists,
        error: protocol.createBatchAppendStreamDeletedStatus(
          options.streamIdentifier.streamName,
        ),
      };
    }

    if (
      error instanceof GroupDispatchError ||
      (error instanceof GrpcStatusError &&
        (error.code === status.PERMISSION_DENIED ||
          error.code === status.UNAUTHENTICATED)) ||
      (error instanceof Error &&
        'code' in error &&
        error.code === status.OUT_OF_RANGE)
    ) {
      throw error;
    }

    // The write may have committed even if the driver reported an error.
    // Settle this correlation without tearing down the shared BatchAppend RPC.
    throw new GroupDispatchError('unknown', error);
  }

  const common = {
    correlationId: first.correlationId,
    streamIdentifier: options.streamIdentifier,
    streamPosition: options.streamPosition,
    noStream: options.noStream,
    any: options.any,
    streamExists: options.streamExists,
  };

  if (result.success) {
    return {
      ...common,
      success: {
        currentRevision:
          result.success.currentRevision ??
          (result.success.noStream ? -1 : undefined),
        position: result.success.position,
      },
    };
  }

  return {
    ...common,
    error: protocol.createBatchAppendWrongExpectedVersionStatus(
      options,
      result.wrongExpectedVersion!,
    ),
  };
}
