import { Metadata } from '@grpc/grpc-js';
import { ExecutionContext } from '@nestjs/common';
import { ReadAuthGuard } from './read-auth.guard';
import { PostgresPrincipalService } from './principal.service';

describe('ReadAuthGuard shared authentication', () => {
  it('denies a credential-free read as anonymous rather than unauthenticated', async () => {
    const service = new PostgresPrincipalService();
    const guard = new ReadAuthGuard(service);
    const context = {
      switchToRpc: () => ({ getContext: () => new Metadata() }),
    } as unknown as ExecutionContext;
    const target = guard as unknown as {
      authorize: (
        context: ExecutionContext,
        client: never,
        check: () => void,
      ) => Promise<void>;
    };

    await expect(
      target.authorize(context, undefined as never, () => {}),
    ).rejects.toMatchObject({
      error: { code: 7 },
    });
  });

  it('keeps invalid supplied credentials unauthenticated', async () => {
    const metadata = new Metadata();

    metadata.set('authorization', 'invalid');
    const guard = new ReadAuthGuard(new PostgresPrincipalService());
    const context = {
      switchToRpc: () => ({ getContext: () => metadata }),
      getArgByIndex: () => undefined,
    } as unknown as ExecutionContext;
    const target = guard as unknown as {
      authorize: (
        context: ExecutionContext,
        client: never,
        check: () => void,
      ) => Promise<void>;
    };

    await expect(
      target.authorize(context, undefined as never, () => {}),
    ).rejects.toMatchObject({
      error: { code: 16 },
    });
  });

  it('fails closed without a PostgreSQL event backend', async () => {
    const old = { ...process.env };

    process.env.EXPERIMENTAL_READ_AUTH = 'true';
    process.env.EVENT_STORE_BACKEND = 'postgres';
    process.env.POSTGRES_URL = 'postgres://test';
    const metadata = new Metadata();
    const service = new PostgresPrincipalService();
    const authenticate = jest
      .spyOn(service, 'authenticate')
      .mockResolvedValue(
        Object.freeze({ login: 'alice', groups: Object.freeze([]) }),
      );
    const context = {
      switchToRpc: () => ({ getContext: () => metadata, getData: () => ({}) }),
    } as unknown as ExecutionContext;

    try {
      const guard = new ReadAuthGuard(service);

      await expect(guard.canActivate(context)).rejects.toBeDefined();
      expect(authenticate).not.toHaveBeenCalled();
    } finally {
      process.env = old;
    }
  });
});
