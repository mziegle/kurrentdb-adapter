import { status } from '@grpc/grpc-js';
import { OperationsController } from './operations.controller';

describe('administrative RPC contract', () => {
  it.each([
    'mergeIndexes',
    'shutdown',
    'resignNode',
    'restartPersistentSubscriptions',
    'setNodePriority',
  ] as const)('rejects %s without any backend', async (method) => {
    const invoke = () => OperationsController.prototype[method]();

    await expect(Promise.resolve().then(invoke)).rejects.toMatchObject({
      error: { code: status.UNIMPLEMENTED },
    });
  });
});
