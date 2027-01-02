import { status } from '@grpc/grpc-js';
import { PersistentSubscriptionsController } from './persistent-subscriptions.controller';

describe.each(['postgres', 'mongodb'])(
  '%s persistent subscriptions',
  (backend) => {
    const original = process.env.EVENT_STORE_BACKEND;

    afterEach(() => {
      if (original === undefined) {
        delete process.env.EVENT_STORE_BACKEND;
      } else {
        process.env.EVENT_STORE_BACKEND = original;
      }
    });

    it.each([
      'create',
      'update',
      'delete',
      'read',
      'getInfo',
      'replayParked',
      'list',
      'restartSubsystem',
    ] as const)('rejects %s without a success response', async (method) => {
      process.env.EVENT_STORE_BACKEND = backend;
      const controller = new PersistentSubscriptionsController();

      await expect(
        Promise.resolve().then(() => controller[method]()),
      ).rejects.toMatchObject({ error: { code: status.UNIMPLEMENTED } });
    });
  },
);
