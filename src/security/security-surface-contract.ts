import {
  ServerInterceptor,
  ServerInterceptingCall,
  status,
} from '@grpc/grpc-js';

type Intended = 'authorize' | 'deny';
type Entry = Readonly<{
  intended: Intended;
  requestStream: boolean;
  responseStream: boolean;
}>;

// Snapshot of services loaded by the public bootstrap. The CI contract test
// compares every full path and stream shape with the actual protobuf loader.
const rows: ReadonlyArray<readonly [string, Intended, boolean, boolean]> = [
  ['/event_store.client.gossip.Gossip/Read', 'deny', false, false],
  ['/event_store.client.monitoring.Monitoring/Stats', 'deny', false, true],
  [
    '/event_store.client.operations.Operations/StartScavenge',
    'deny',
    false,
    false,
  ],
  [
    '/event_store.client.operations.Operations/StopScavenge',
    'deny',
    false,
    false,
  ],
  ['/event_store.client.operations.Operations/Shutdown', 'deny', false, false],
  [
    '/event_store.client.operations.Operations/MergeIndexes',
    'deny',
    false,
    false,
  ],
  [
    '/event_store.client.operations.Operations/ResignNode',
    'deny',
    false,
    false,
  ],
  [
    '/event_store.client.operations.Operations/SetNodePriority',
    'deny',
    false,
    false,
  ],
  [
    '/event_store.client.operations.Operations/RestartPersistentSubscriptions',
    'deny',
    false,
    false,
  ],
  [
    '/event_store.client.persistent_subscriptions.PersistentSubscriptions/Create',
    'deny',
    false,
    false,
  ],
  [
    '/event_store.client.persistent_subscriptions.PersistentSubscriptions/Update',
    'deny',
    false,
    false,
  ],
  [
    '/event_store.client.persistent_subscriptions.PersistentSubscriptions/Delete',
    'deny',
    false,
    false,
  ],
  [
    '/event_store.client.persistent_subscriptions.PersistentSubscriptions/Read',
    'deny',
    true,
    true,
  ],
  [
    '/event_store.client.persistent_subscriptions.PersistentSubscriptions/GetInfo',
    'deny',
    false,
    false,
  ],
  [
    '/event_store.client.persistent_subscriptions.PersistentSubscriptions/ReplayParked',
    'deny',
    false,
    false,
  ],
  [
    '/event_store.client.persistent_subscriptions.PersistentSubscriptions/List',
    'deny',
    false,
    false,
  ],
  [
    '/event_store.client.persistent_subscriptions.PersistentSubscriptions/RestartSubsystem',
    'deny',
    false,
    false,
  ],
  ['/event_store.client.streams.Streams/Read', 'authorize', false, true],
  ['/event_store.client.streams.Streams/Append', 'authorize', true, false],
  ['/event_store.client.streams.Streams/Delete', 'authorize', false, false],
  ['/event_store.client.streams.Streams/Tombstone', 'authorize', false, false],
  ['/event_store.client.streams.Streams/BatchAppend', 'authorize', true, true],
  [
    '/event_store.client.server_features.ServerFeatures/GetSupportedMethods',
    'deny',
    false,
    false,
  ],
  ['/event_store.client.users.Users/Create', 'deny', false, false],
  ['/event_store.client.users.Users/Update', 'deny', false, false],
  ['/event_store.client.users.Users/Delete', 'deny', false, false],
  ['/event_store.client.users.Users/Disable', 'deny', false, false],
  ['/event_store.client.users.Users/Enable', 'deny', false, false],
  ['/event_store.client.users.Users/Details', 'deny', false, true],
  ['/event_store.client.users.Users/ChangePassword', 'deny', false, false],
  ['/event_store.client.users.Users/ResetPassword', 'deny', false, false],
];

export function assertUniqueGrpcPaths(
  methods: ReadonlyArray<{ path: string }>,
): void {
  const paths = new Set<string>();

  for (const { path } of methods) {
    if (paths.has(path)) {
      throw new Error(`Duplicate gRPC path: ${path}`);
    }

    paths.add(path);
  }
}

export function buildGrpcPolicy(
  entries: ReadonlyArray<readonly [string, Intended, boolean, boolean]>,
): Readonly<Record<string, Entry>> {
  assertUniqueGrpcPaths(entries.map(([path]) => ({ path })));

  return Object.freeze(
    Object.fromEntries(
      entries.map(([path, intended, requestStream, responseStream]) => [
        path,
        Object.freeze({ intended, requestStream, responseStream }),
      ]),
    ),
  );
}

export const grpcPolicy = buildGrpcPolicy(rows);

export function intendedGrpc(path: string): Intended {
  return Object.hasOwn(grpcPolicy, path) ? grpcPolicy[path].intended : 'deny';
}

// Exact HTTP/1.1 request-targets; all other methods, targets and versions deny.
export const httpPolicy = Object.freeze({
  'GET /health/live': 'public',
  'HEAD /health/live': 'public',
  'GET /info': 'deny',
  'GET /info/options': 'deny',
  'GET /gossip': 'deny',
  'GET /stats': 'deny',
  'GET /metrics': 'deny',
  'GET /ping': 'deny',
  'GET /subscriptions': 'deny',
} as const);

export function intendedHttp(
  method: string,
  target: string,
  version: string,
): 'public' | 'deny' {
  const key = `${method} ${target}`;

  return version === 'HTTP/1.1' &&
    Object.hasOwn(httpPolicy, key) &&
    httpPolicy[key as keyof typeof httpPolicy] === 'public'
    ? 'public'
    : 'deny';
}

// This stage admits no application RPC, even those marked 'authorize'. It is
// deliberately not installed in public bootstrap and is not authentication.
export const closedGrpcGate: ServerInterceptor = (_method, call) =>
  new ServerInterceptingCall(call, {
    start: (next) =>
      next({
        onReceiveMetadata: () =>
          call.sendStatus({
            code: status.PERMISSION_DENIED,
            details: 'RPC unavailable',
          }),
        onReceiveMessage: () => undefined,
        onReceiveHalfClose: () => undefined,
      }),
  });
