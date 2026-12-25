import { INestMicroservice } from '@nestjs/common';
import {
  Client,
  ClientReadableStream,
  Metadata,
  ServiceError,
  status,
} from '@grpc/grpc-js';
import { Pool } from 'pg';
import { principalScryptPool } from '../security/scrypt-pool';
import * as userPassword from '../security/user-password';

export type Users = Client & {
  details(
    request: object,
    metadata: Metadata,
  ): ClientReadableStream<{
    userDetails: {
      loginName: string;
      fullName: string;
      groups?: string[];
      lastUpdated: { ticksSinceEpoch: string };
      disabled?: boolean;
    };
  }>;
  changePassword(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
  update(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
  delete(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
  resetPassword(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
  create(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
  disable(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
  enable(
    request: object,
    metadata: Metadata,
    callback: (error: ServiceError | null) => void,
  ): void;
};

export async function testSharedPool(
  client: Users,
  pool: Pool,
  app: INestMicroservice,
) {
  const spy = jest.spyOn(principalScryptPool, 'run');
  const metadata = new Metadata();

  metadata.set(
    'authorization',
    `Basic ${Buffer.from('root:secret').toString('base64')}`,
  );

  try {
    const code = await new Promise<number>((resolve) =>
      client.create(
        {
          options: {
            loginName: 'pool-test',
            fullName: 'Pool',
            password: 'pass',
            groups: [],
          },
        },
        metadata,
        (error) => resolve(error?.code ?? status.OK),
      ),
    );

    expect(code).toBe(status.OK);
    expect(spy).toHaveBeenCalledTimes(3);
    spy.mockRestore();
    const original = userPassword.deriveUserHash;

    for (const [method, targetHash] of [
      ['create', 1],
      ['changePassword', 1],
      ['changePassword', 2],
    ] as const) {
      let hashCalls = 0;
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const held: Promise<void>[] = [];
      const hashSpy = jest
        .spyOn(userPassword, 'deriveUserHash')
        .mockImplementation((password, salt) => {
          if (++hashCalls === targetHash) {
            held.push(
              principalScryptPool.run(() => gate),
              principalScryptPool.run(() => gate),
            );
          }

          return original(password, salt);
        });

      try {
        const before = await pool.query(
          'SELECT password_salt, password_hash FROM adapter_auth_users WHERE login_name = $1',
          ['pool-test'],
        );
        const options =
          method === 'create'
            ? {
                loginName: 'pool-blocked',
                fullName: 'Blocked',
                password: 'pass',
                groups: [],
              }
            : {
                loginName: 'pool-test',
                currentPassword: 'pass',
                newPassword: 'new',
              };
        const result = await new Promise<number>((resolve) =>
          client[method]({ options }, metadata, (error) =>
            resolve(error?.code ?? status.OK),
          ),
        );

        expect(result).toBe(status.UNAVAILABLE);
        expect(held).toHaveLength(2);
        expect(
          (
            await pool.query(
              'SELECT password_salt, password_hash FROM adapter_auth_users WHERE login_name = $1',
              ['pool-test'],
            )
          ).rows,
        ).toEqual(before.rows);
        expect(
          (
            await pool.query(
              'SELECT 1 FROM adapter_auth_users WHERE login_name = $1',
              ['pool-blocked'],
            )
          ).rowCount,
        ).toBe(0);
      } finally {
        hashSpy.mockRestore();
        release();
        await Promise.all(held);
      }
    }
  } finally {
    spy.mockRestore();
    await pool.query('DELETE FROM adapter_auth_users WHERE login_name = $1', [
      'pool-test',
    ]);
    client.close();
    await app.close();
  }
}
