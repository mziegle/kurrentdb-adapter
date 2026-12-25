/* oxlint-disable typescript/no-require-imports -- These executable .cjs tests require CommonJS loading. */
// Test-only loopback authentication endpoint. No event-store RPCs or ACLs.
require('ts-node/register');
const grpc = require('@grpc/grpc-js');
const { loadSync } = require('@grpc/proto-loader');
const { RpcException } = require('@nestjs/microservices');
const { join } = require('node:path');
const {
  MongoPrincipalService,
} = require('../../src/mongodb/mongodb-principal.service');

const service = new MongoPrincipalService(
  process.argv[2],
  'principal_grpc_test',
);
const loaded = /** @type {unknown} */ (grpc.loadPackageDefinition(
  loadSync(join(__dirname, 'mongodb-auth-grpc.proto')),
));
const definition = /** @type {{ mongoauth: { Authentication: { service: import('@grpc/grpc-js').ServiceDefinition } } }} */ (loaded).mongoauth.Authentication.service;
const server = new grpc.Server();

server.addService(definition, {
  /** @param {import('@grpc/grpc-js').ServerUnaryCall<unknown, unknown>} call
   * @param {import('@grpc/grpc-js').sendUnaryData<unknown>} callback */
  check(call, callback) {
    service.authenticate(call.metadata).then(
      (principal) => { callback(null, principal); },
      (/** @type {unknown} */ error) => {
        const detail = error instanceof RpcException ? error.getError() : null;

        callback({
          code:
            typeof detail === 'object' && detail && 'code' in detail && typeof detail.code === 'number'
              ? detail.code
              : grpc.status.UNAVAILABLE,
          message: 'Authentication failed',
        });
      },
    );
  },
});
server.bindAsync(
  '127.0.0.1:0',
  grpc.ServerCredentials.createInsecure(),
  (error, port) => {
    if (error) {
      console.error(error);
      process.exitCode = 1;

      return;
    }

    process.send(`127.0.0.1:${port}`);
  },
);
process.on('message', (message) => {
  if (message === 'stop') {
    server.tryShutdown(() => {
      service.onModuleDestroy().then(
        () => process.exit(0),
        () => process.exit(1),
      );
    });
  }
});
