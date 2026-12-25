import { Metadata, status } from '@grpc/grpc-js';
import { RpcException } from '@nestjs/microservices';
import { randomBytes, timingSafeEqual } from 'node:crypto';
import { deriveUserHash } from '../security/user-password';
import { MongoClient, MongoServerError } from 'mongodb';
import {
  DisabledMongoPrincipalError,
  MongoPrincipalService,
} from './mongodb-principal.service';
import { MongoSecurityState } from './mongodb-security-state';
import { DetailsResp } from '../interfaces/users';

/** Isolated test-mode user mutations; never a public security boundary. */
export class MongoUsersService {
  private readonly client: MongoClient;
  private readonly principal: MongoPrincipalService;
  private readonly state: MongoSecurityState;

  constructor(
    uri: string,
    private readonly database: string,
  ) {
    if (
      process.env.NODE_ENV !== 'test' ||
      process.env.MONGODB_TEST_USER_MANAGEMENT !== 'true' ||
      process.env.MONGODB_TEST_WRITE_AUTH !== 'true' ||
      process.env.MONGODB_TEST_WRITE_FENCE !== 'true' ||
      process.env.EXPERIMENTAL_WRITE_AUTH !== 'true'
    ) {
      throw new Error('Unsafe Mongo user management configuration');
    }

    this.client = new MongoClient(uri, {
      readPreference: 'primary',
      promoteBuffers: true,
    });
    this.principal = new MongoPrincipalService(this.client, database);
    this.state = new MongoSecurityState(this.client, database);
  }

  private async mutate(
    metadata: Metadata | undefined,
    operation: (session: import('mongodb').ClientSession) => Promise<void>,
    requireAdmin = true,
  ): Promise<void> {
    const session = this.client.startSession();

    try {
      await session.withTransaction(
        async () => {
          const actor = await this.principal.authenticateWithSession(
            metadata,
            session,
          );

          if (requireAdmin && !actor.groups.includes('$admins')) {
            throw new RpcException({
              code: status.PERMISSION_DENIED,
              message: 'Administrator required',
            });
          }

          await this.state.touchAuthorizationFence(session);
          await operation(session);
        },
        { readConcern: { level: 'snapshot' }, writeConcern: { w: 'majority' } },
      );
    } catch (error) {
      if (error instanceof DisabledMongoPrincipalError) {
        throw new RpcException({
          code: status.PERMISSION_DENIED,
          message: 'Administrator required',
        });
      }

      if (error instanceof RpcException) {
        throw error;
      }

      if (error instanceof MongoServerError && error.code === 11000) {
        throw new RpcException({
          code: status.ALREADY_EXISTS,
          message: 'User already exists',
        });
      }

      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    } finally {
      await session.endSession();
    }
  }

  async create(
    metadata: Metadata | undefined,
    options: {
      loginName: string;
      fullName: string;
      password: string;
      groups: string[];
    },
  ): Promise<void> {
    const salt = randomBytes(16);
    const hash = await deriveUserHash(options.password, salt);

    await this.mutate(metadata, async (session) => {
      const users = this.client.db(this.database).collection<{
        _id: string;
        full_name: string;
        password_salt: Buffer;
        password_hash: Buffer;
        groups: string[];
        disabled: boolean;
      }>('adapter_auth_users');
      const existing = await users.findOne(
        { _id: options.loginName },
        { session },
      );

      if (existing) {
        const valid =
          Buffer.isBuffer(existing.password_salt) &&
          existing.password_salt.length === 16 &&
          Buffer.isBuffer(existing.password_hash) &&
          existing.password_hash.length === 64;
        const candidate = valid
          ? await deriveUserHash(options.password, existing.password_salt)
          : undefined;

        if (
          existing.disabled === false &&
          existing.full_name === options.fullName &&
          Array.isArray(existing.groups) &&
          existing.groups.length === options.groups.length &&
          existing.groups.every((group, i) => group === options.groups[i]) &&
          candidate &&
          timingSafeEqual(candidate, existing.password_hash)
        ) {
          return;
        }

        throw new RpcException({
          code: status.FAILED_PRECONDITION,
          message: 'User already exists',
        });
      }

      await users.insertOne(
        {
          _id: options.loginName,
          full_name: options.fullName,
          password_salt: salt,
          password_hash: hash,
          groups: [...options.groups],
          disabled: false,
          updated_at: new Date(),
        } as never,
        { session },
      );
    });
  }

  async disable(metadata: Metadata | undefined, login: string): Promise<void> {
    return this.setDisabled(metadata, login, true);
  }

  async update(
    metadata: Metadata | undefined,
    options: { loginName: string; fullName: string; groups: string[] },
  ): Promise<void> {
    await this.mutate(metadata, async (session) => {
      const result = await this.client
        .db(this.database)
        .collection<{ _id: string }>('adapter_auth_users')
        .updateOne(
          { _id: options.loginName },
          {
            $set: {
              full_name: options.fullName,
              groups: [...options.groups],
              updated_at: new Date(),
            },
          },
          { session },
        );

      if (result.matchedCount !== 1) {
        throw new RpcException({
          code: status.NOT_FOUND,
          message: 'User not found',
        });
      }
    });
  }

  async details(
    metadata: Metadata | undefined,
    login: string,
  ): Promise<DetailsResp[]> {
    const session = this.client.startSession();

    try {
      let output: DetailsResp[] = [];

      await session.withTransaction(
        async () => {
          await this.principal.authenticateWithSession(metadata, session);
          const users = await this.client
            .db(this.database)
            .collection<{
              _id: string;
              full_name: string;
              groups: string[];
              disabled: boolean;
              updated_at: Date;
            }>('adapter_auth_users')
            .find(login ? { _id: login } : {}, {
              session,
              projection: {
                _id: 1,
                full_name: 1,
                groups: 1,
                disabled: 1,
                updated_at: 1,
              },
            })
            .sort({ _id: 1 })
            .toArray();

          if (login && users.length === 0) {
            throw new RpcException({
              code: status.NOT_FOUND,
              message: 'User not found',
            });
          }

          output = users.map((user) => {
            if (
              typeof user._id !== 'string' ||
              typeof user.full_name !== 'string' ||
              !Array.isArray(user.groups) ||
              !user.groups.every((group) => typeof group === 'string') ||
              typeof user.disabled !== 'boolean' ||
              !(user.updated_at instanceof Date) ||
              !Number.isFinite(user.updated_at.getTime())
            ) {
              throw new Error('Invalid user record');
            }

            return {
              userDetails: {
                loginName: user._id,
                fullName: user.full_name,
                groups: user.groups,
                disabled: user.disabled,
                lastUpdated: {
                  ticksSinceEpoch: (
                    BigInt(user.updated_at.getTime()) * 10000n
                  ).toString() as unknown as number,
                },
              },
            };
          });
        },
        { readConcern: { level: 'snapshot' }, writeConcern: { w: 'majority' } },
      );

      return output;
    } catch (error) {
      if (error instanceof RpcException) {
        throw error;
      }

      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    } finally {
      await session.endSession();
    }
  }

  async changePassword(
    metadata: Metadata | undefined,
    login: string,
    currentPassword: string,
    newPassword: string,
  ): Promise<void> {
    await this.mutate(
      metadata,
      async (session) => {
        const users = this.client.db(this.database).collection<{
          _id: string;
          password_salt: Buffer;
          password_hash: Buffer;
        }>('adapter_auth_users');
        const user = await users.findOne({ _id: login }, { session });

        if (
          !user ||
          !Buffer.isBuffer(user.password_salt) ||
          user.password_salt.length !== 16 ||
          !Buffer.isBuffer(user.password_hash) ||
          user.password_hash.length !== 64 ||
          !timingSafeEqual(
            await deriveUserHash(currentPassword, user.password_salt),
            user.password_hash,
          )
        ) {
          throw new RpcException({
            code: status.PERMISSION_DENIED,
            message: 'Invalid current password',
          });
        }

        const salt = randomBytes(16);
        const hash = await deriveUserHash(newPassword, salt);
        const result = await users.updateOne(
          {
            _id: login,
            password_salt: user.password_salt,
            password_hash: user.password_hash,
          },
          {
            $set: {
              password_salt: salt,
              password_hash: hash,
              updated_at: new Date(),
            },
          },
          { session },
        );

        if (result.matchedCount !== 1) {
          throw new RpcException({
            code: status.PERMISSION_DENIED,
            message: 'User changed during password verification',
          });
        }
      },
      false,
    );
  }

  async resetPassword(
    metadata: Metadata | undefined,
    login: string,
    password: string,
  ): Promise<void> {
    const salt = randomBytes(16);
    const hash = await deriveUserHash(password, salt);

    await this.mutate(metadata, async (session) => {
      const result = await this.client
        .db(this.database)
        .collection<{ _id: string }>('adapter_auth_users')
        .updateOne(
          { _id: login },
          {
            $set: {
              password_salt: salt,
              password_hash: hash,
              updated_at: new Date(),
            },
          },
          { session },
        );

      if (result.matchedCount !== 1) {
        throw new RpcException({
          code: status.NOT_FOUND,
          message: 'User not found',
        });
      }
    });
  }

  async delete(metadata: Metadata | undefined, login: string): Promise<void> {
    await this.mutate(metadata, async (session) => {
      const result = await this.client
        .db(this.database)
        .collection<{ _id: string }>('adapter_auth_users')
        .deleteOne({ _id: login }, { session });

      if (result.deletedCount !== 1) {
        throw new RpcException({
          code: status.NOT_FOUND,
          message: 'User not found',
        });
      }
    });
  }

  async setDisabled(
    metadata: Metadata | undefined,
    login: string,
    disabled: boolean,
  ): Promise<void> {
    await this.mutate(metadata, async (session) => {
      const result = await this.client
        .db(this.database)
        .collection<{ _id: string }>('adapter_auth_users')
        .updateOne(
          { _id: login },
          { $set: { disabled, updated_at: new Date() } },
          { session },
        );

      if (result.matchedCount !== 1) {
        throw new RpcException({
          code: status.NOT_FOUND,
          message: 'User not found',
        });
      }
    });
  }

  async close(): Promise<void> {
    await this.client.close();
  }
}
