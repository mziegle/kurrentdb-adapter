import { EventEmitter } from 'node:events';
import { BatchAppendReq, BatchAppendResp } from '../interfaces/streams';
import { StreamsController } from './streams.controller';

const controller = new StreamsController({} as never, {} as never);

export const correlationKey = (id: BatchAppendReq['correlationId']): string =>
  controller['getBatchAppendCorrelationKey'](id);

export class FakeBatchAppendCall extends EventEmitter {
  destroyed = false;
  ended = false;
  readonly writes: BatchAppendResp[] = [];
  destroyError: Error | undefined;
  writeError: Error | undefined;

  constructor() {
    super();
    this.on('error', () => this.end());
  }

  write(
    response: BatchAppendResp,
    callback: (error?: Error | null) => void,
  ): void {
    if (this.writeError) {
      callback(this.writeError);

      return;
    }

    this.writes.push(response);
    callback(null);
  }

  end(): void {
    this.ended = true;
  }

  destroy(error?: Error): void {
    this.destroyed = true;
    this.destroyError = error;
    this.emit('close');
  }
}

export function createBatchAppendRequest(
  correlationId: string,
  eventType: string,
  isFinal: boolean,
): BatchAppendReq {
  return {
    correlationId: { string: correlationId },
    options: {
      streamIdentifier: {
        streamName: Buffer.from(`stream-${correlationId}`, 'utf8'),
      },
      noStream: {},
    },
    proposedMessages: [
      {
        id: { string: `${correlationId}-${eventType}` },
        metadata: {
          type: eventType,
          'content-type': 'application/json',
        },
        customMetadata: new Uint8Array(),
        data: Buffer.from(`{"type":"${eventType}"}`, 'utf8'),
      },
    ],
    isFinal,
  };
}

export function createBatchAppendResponse(
  correlationId: string,
): BatchAppendResp {
  return {
    correlationId: { string: correlationId },
    streamIdentifier: {
      streamName: Buffer.from(`stream-${correlationId}`, 'utf8'),
    },
    noStream: {},
    success: {
      currentRevision: 0,
      position: {
        commitPosition: 1,
        preparePosition: 1,
      },
    },
  };
}

export function createDeferred<T>(): {
  promise: Promise<T>;
  resolve: (value: T) => void;
} {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((resolvePromise) => {
    resolve = resolvePromise;
  });

  return { promise, resolve };
}

export async function flushAsyncWork(): Promise<void> {
  await new Promise<void>((resolve) => setImmediate(resolve));
}
