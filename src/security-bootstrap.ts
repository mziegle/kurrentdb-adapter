import { experimentalRpcGateway } from './security/rpc-gateway';

// The public entry point currently rejects experimental flags before this is
// evaluated. This option is also exercised by a loopback-only test server.
export function internalGrpcChannelOptions(secured: boolean) {
  return secured ? { interceptors: [experimentalRpcGateway] } : {};
}
