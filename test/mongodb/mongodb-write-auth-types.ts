import * as grpc from '@grpc/grpc-js';

export type Request = Record<string, unknown>;
export type StreamsClient = grpc.Client & {
  append(
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: (error: grpc.ServiceError | null, response: unknown) => void,
  ): grpc.ClientWritableStream<Request>;
  delete(
    request: Request,
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: (error: grpc.ServiceError | null) => void,
  ): grpc.ClientUnaryCall;
  tombstone(
    request: Request,
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: (error: grpc.ServiceError | null) => void,
  ): grpc.ClientUnaryCall;
  batchAppend(
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
  ): grpc.ClientDuplexStream<Request, unknown>;
};
export type StreamsPackage = {
  event_store: {
    client: {
      streams: {
        Streams: new (
          address: string,
          credentials: grpc.ChannelCredentials,
        ) => StreamsClient;
      };
    };
  };
};
