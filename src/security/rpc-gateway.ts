import {
  ServerInterceptor,
  ServerInterceptingCall,
  status,
} from '@grpc/grpc-js';

// This inventory is intentionally conservative. Streams are owned by their
// separate experimental guards; user RPCs enforce their own authentication
// and authorization. Feature discovery returns static metadata.
const delegated = new Set([
  '/event_store.client.streams.Streams/Read',
  '/event_store.client.streams.Streams/Append',
  '/event_store.client.streams.Streams/Delete',
  '/event_store.client.streams.Streams/Tombstone',
  '/event_store.client.streams.Streams/BatchAppend',
  '/event_store.client.users.Users/Create',
  '/event_store.client.users.Users/Details',
  '/event_store.client.users.Users/Update',
  '/event_store.client.users.Users/Delete',
  '/event_store.client.users.Users/Disable',
  '/event_store.client.users.Users/Enable',
  '/event_store.client.users.Users/ChangePassword',
  '/event_store.client.users.Users/ResetPassword',
  '/event_store.client.server_features.ServerFeatures/GetSupportedMethods',
]);

/** Test-only gateway: unknown and unreviewed methods never reach handlers. */
export const experimentalRpcGateway: ServerInterceptor = (method, call) => {
  if (delegated.has(method.path)) {
    return new ServerInterceptingCall(call);
  }

  return new ServerInterceptingCall(call, {
    start: (next) =>
      next({
        onReceiveMetadata: () =>
          call.sendStatus({
            code: status.PERMISSION_DENIED,
            details: 'RPC not available in experimental security mode',
          }),
        onReceiveMessage: () => undefined,
        onReceiveHalfClose: () => undefined,
      }),
  });
};
