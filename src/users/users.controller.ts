import { Controller, Inject, Optional, OnModuleDestroy } from '@nestjs/common';
import { Metadata } from '@grpc/grpc-js';
import { randomBytes, timingSafeEqual } from 'node:crypto';
import { deriveUserHash } from '../security/user-password';
import { Pool, PoolClient } from 'pg';
import { MongoUsersService } from '../mongodb/mongodb-users.service';
import { DisabledMongoPrincipalError } from '../mongodb/mongodb-principal.service';
import { AuthenticatedPrincipal } from '../security/principal.service';
import {
  PRINCIPAL_SERVICE,
  PrincipalService,
} from '../security/principal.service';
import { CreateReq, DetailsReq, DetailsResp } from '../interfaces/users';
import { from, mergeMap, Observable } from 'rxjs';

import { RpcException } from '@nestjs/microservices';
import { status } from '@grpc/grpc-js';
import {
  UsersController as UsersControllerContract,
  UsersControllerMethods,
} from '../interfaces/users';

@Controller()
@UsersControllerMethods()
export class UsersController
  implements UsersControllerContract, OnModuleDestroy
{
  private pool?: Pool;
  private mongoUsers?: MongoUsersService;
  constructor(
    @Optional()
    @Inject(PRINCIPAL_SERVICE)
    private readonly principal?: PrincipalService,
  ) {}

  async onModuleDestroy(): Promise<void> {
    await this.pool?.end();
    await this.mongoUsers?.close();
  }

  private mongo(): MongoUsersService {
    try {
      if (!process.env.MONGODB_URI || !process.env.MONGODB_DATABASE) {
        throw new Error('Missing MongoDB configuration');
      }

      return (this.mongoUsers ??= new MongoUsersService(
        process.env.MONGODB_URI,
        process.env.MONGODB_DATABASE,
      ));
    } catch {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }
  }

  private unsupported(): never {
    throw new RpcException({
      code: status.UNIMPLEMENTED,
      message: 'User management is not implemented',
    });
  }

  private async requireAdmin(
    metadata?: Metadata,
  ): Promise<import('../security/principal.service').AuthenticatedPrincipal> {
    if (
      process.env.EXPERIMENTAL_USER_MANAGEMENT !== 'true' ||
      process.env.EXPERIMENTAL_READ_AUTH !== 'true'
    ) {
      return this.unsupported();
    }

    if (!this.principal) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'Authentication unavailable',
      });
    }

    if (
      process.env.EVENT_STORE_BACKEND === 'mongodb' &&
      !metadata?.get('authorization').length
    ) {
      throw new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Authentication required',
      });
    }

    let principal: AuthenticatedPrincipal;

    try {
      principal = await this.principal.authenticate(metadata);
    } catch (error) {
      if (
        process.env.EVENT_STORE_BACKEND === 'mongodb' &&
        error instanceof DisabledMongoPrincipalError
      ) {
        throw new RpcException({
          code: status.PERMISSION_DENIED,
          message: 'Administrator required',
        });
      }

      throw error;
    }

    if (!principal.groups.includes('$admins')) {
      throw new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Administrator required',
      });
    }

    return principal;
  }

  private async userTransaction<T>(
    actor: AuthenticatedPrincipal,
    metadata: Metadata | undefined,
    target: string,
    operation: (client: PoolClient) => Promise<T>,
    requireAdmin = true,
  ): Promise<T> {
    this.pool ??= new Pool({ connectionString: process.env.POSTGRES_URL });
    const client = await this.pool.connect();
    let destroy = false;

    try {
      await client.query('BEGIN');
      await client.query("SET LOCAL lock_timeout = '2s'");

      // All user mutations acquire exclusive locks in the same string order.
      // Locking each row separately avoids depending on query planner ordering.
      for (const login of [...new Set([actor.login, target])].sort()) {
        await client.query(
          'SELECT 1 FROM adapter_auth_users WHERE login_name = $1 FOR UPDATE',
          [login],
        );
      }

      const current = await this.principal!.authenticate(metadata, client);

      if (
        current.login !== actor.login ||
        (requireAdmin && !current.groups.includes('$admins'))
      ) {
        throw new RpcException({
          code: status.PERMISSION_DENIED,
          message: 'Administrator required',
        });
      }

      const result = await operation(client);

      await client.query('COMMIT');

      return result;
    } catch (error) {
      try {
        await client.query('ROLLBACK');
      } catch {
        destroy = true;
      }

      throw error;
    } finally {
      client.release(destroy);
    }
  }

  async create(
    request: CreateReq,
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    const actor = await this.requireAdmin(metadata);
    const options = request?.options;
    const groups = options?.groups ?? [];

    if (
      !options?.loginName ||
      options.loginName.includes(':') ||
      !options.password ||
      !options.fullName ||
      !Array.isArray(groups) ||
      groups.some((g) => !g)
    ) {
      throw new RpcException({
        code: status.INVALID_ARGUMENT,
        message: 'Invalid user',
      });
    }

    if (process.env.EVENT_STORE_BACKEND === 'mongodb') {
      await this.mongo().create(metadata, { ...options, groups });

      return {};
    }

    if (
      !process.env.POSTGRES_URL ||
      process.env.EVENT_STORE_BACKEND === 'mongodb'
    ) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }

    const salt = randomBytes(16);
    const hash = await deriveUserHash(options.password, salt);

    try {
      await this.userTransaction(
        actor,
        metadata,
        options.loginName,
        async (client) => {
          // Hold a lock that prevents trigger DDL until commit. Deferred or AFTER
          // triggers could otherwise undo even a checked INSERT after it returns.
          await client.query(
            'LOCK TABLE adapter_auth_users IN ROW EXCLUSIVE MODE',
          );
          const triggers = await client.query<{ present: boolean }>(
            "SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = 'adapter_auth_users'::regclass AND NOT tgisinternal AND tgenabled <> 'D') AS present",
          );

          if (triggers.rows[0].present) {
            throw new Error('Unsupported user store triggers');
          }

          const inserted = await client.query<{ disabled: boolean }>(
            'INSERT INTO adapter_auth_users(login_name,password_salt,password_hash,full_name,groups,disabled) VALUES ($1,$2,$3,$4,$5,FALSE) RETURNING disabled',
            [options.loginName, salt, hash, options.fullName, groups],
          );

          if (inserted.rowCount !== 1 || inserted.rows[0].disabled !== false) {
            throw new Error('User was not created enabled');
          }
        },
      );
    } catch (error) {
      if (error instanceof RpcException) {
        throw error;
      }

      if ((error as { code?: string }).code === '23505') {
        throw new RpcException({
          code: status.ALREADY_EXISTS,
          message: 'User already exists',
        });
      }

      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }

    return {};
  }

  async update(
    request: {
      options?: { loginName: string; fullName: string; groups: string[] };
    },
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    const actor = await this.requireAdmin(metadata);
    const options = request?.options;
    const groups = options?.groups ?? [];

    if (
      !options?.loginName ||
      !options.fullName ||
      !Array.isArray(groups) ||
      groups.some((g) => !g)
    ) {
      throw new RpcException({
        code: status.INVALID_ARGUMENT,
        message: 'Invalid user',
      });
    }

    if (process.env.EVENT_STORE_BACKEND === 'mongodb') {
      await this.mongo().update(metadata, { ...options, groups });

      return {};
    }

    if (
      !process.env.POSTGRES_URL ||
      process.env.EVENT_STORE_BACKEND === 'mongodb'
    ) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }

    try {
      await this.userTransaction(
        actor,
        metadata,
        options.loginName,
        async (client) => {
          const result = await client.query(
            'UPDATE adapter_auth_users SET full_name = $2, groups = $3, updated_at = clock_timestamp() WHERE login_name = $1',
            [options.loginName, options.fullName, groups],
          );

          if (!result.rowCount) {
            throw new RpcException({
              code: status.NOT_FOUND,
              message: 'User not found',
            });
          }
        },
      );
    } catch (error) {
      if (error instanceof RpcException) {
        throw error;
      }

      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }

    return {};
  }

  async delete(
    request: { options?: { loginName: string } },
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    const actor = await this.requireAdmin(metadata);

    if (!request?.options?.loginName) {
      throw new RpcException({
        code: status.INVALID_ARGUMENT,
        message: 'Invalid user',
      });
    }

    if (process.env.EVENT_STORE_BACKEND === 'mongodb') {
      await this.mongo().delete(metadata, request.options.loginName);

      return {};
    }

    if (
      !process.env.POSTGRES_URL ||
      process.env.EVENT_STORE_BACKEND === 'mongodb'
    ) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }

    try {
      await this.userTransaction(
        actor,
        metadata,
        request.options.loginName,
        async (client) => {
          const result = await client.query(
            'DELETE FROM adapter_auth_users WHERE login_name = $1',
            [request.options!.loginName],
          );

          if (!result.rowCount) {
            throw new RpcException({
              code: status.NOT_FOUND,
              message: 'User not found',
            });
          }
        },
      );
    } catch (error) {
      if (error instanceof RpcException) {
        throw error;
      }

      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }

    return {};
  }

  async disable(
    request: { options?: { loginName: string } },
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    return this.setDisabled(request, metadata, true);
  }

  async enable(
    request: { options?: { loginName: string } },
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    return this.setDisabled(request, metadata, false);
  }

  private async setDisabled(
    request: { options?: { loginName: string } },
    metadata: Metadata | undefined,
    disabled: boolean,
  ): Promise<Record<string, never>> {
    const actor = await this.requireAdmin(metadata);

    if (!request?.options?.loginName) {
      throw new RpcException({
        code: status.INVALID_ARGUMENT,
        message: 'Invalid user',
      });
    }

    if (process.env.EVENT_STORE_BACKEND === 'mongodb') {
      await this.mongo().setDisabled(
        metadata,
        request.options.loginName,
        disabled,
      );

      return {};
    }

    if (
      !process.env.POSTGRES_URL ||
      process.env.EVENT_STORE_BACKEND === 'mongodb'
    ) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }

    try {
      await this.userTransaction(
        actor,
        metadata,
        request.options.loginName,
        async (client) => {
          const result = await client.query(
            'UPDATE adapter_auth_users SET disabled = $2, updated_at = clock_timestamp() WHERE login_name = $1',
            [request.options!.loginName, disabled],
          );

          if (!result.rowCount) {
            throw new RpcException({
              code: status.NOT_FOUND,
              message: 'User not found',
            });
          }
        },
      );
    } catch (error) {
      if (error instanceof RpcException) {
        throw error;
      }

      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }

    return {};
  }

  details(request: DetailsReq, metadata?: Metadata): Observable<DetailsResp> {
    return from(this.loadDetails(request, metadata)).pipe(
      mergeMap((rows) => from(rows)),
    );
  }

  private async loadDetails(
    request: DetailsReq,
    metadata?: Metadata,
  ): Promise<DetailsResp[]> {
    if (
      process.env.EXPERIMENTAL_USER_MANAGEMENT !== 'true' ||
      process.env.EXPERIMENTAL_READ_AUTH !== 'true'
    ) {
      return this.unsupported();
    }

    if (!this.principal) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'Authentication unavailable',
      });
    }

    if (!metadata?.get('authorization').length) {
      throw new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Authentication required',
      });
    }

    await this.principal.authenticate(metadata);

    if (process.env.EVENT_STORE_BACKEND === 'mongodb') {
      return this.mongo().details(metadata, request?.options?.loginName || '');
    }

    if (
      !process.env.POSTGRES_URL ||
      process.env.EVENT_STORE_BACKEND === 'mongodb'
    ) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }

    try {
      this.pool ??= new Pool({ connectionString: process.env.POSTGRES_URL });
      const name = request?.options?.loginName || '';
      const result = await this.pool.query<{
        login_name: string;
        full_name: string;
        groups: string[];
        disabled: boolean;
        ticks: string;
      }>(
        "SELECT login_name, full_name, groups, disabled, (extract(epoch from updated_at) * 10000000)::bigint::text AS ticks FROM adapter_auth_users WHERE ($1 = '' OR login_name = $1) ORDER BY login_name",
        [name],
      );

      if (name && !result.rowCount) {
        throw new RpcException({
          code: status.NOT_FOUND,
          message: 'User not found',
        });
      }

      return result.rows.map((row) => ({
        userDetails: {
          loginName: row.login_name,
          fullName: row.full_name,
          groups: row.groups,
          disabled: row.disabled,
          lastUpdated: { ticksSinceEpoch: row.ticks as unknown as number },
        },
      }));
    } catch (error) {
      if (error instanceof RpcException) {
        throw error;
      }

      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }
  }

  // Password verification, optimistic concurrency and error mapping share one RPC.
  // eslint-disable-next-line eslint/complexity
  async changePassword(
    request: {
      options?: {
        loginName: string;
        currentPassword: string;
        newPassword: string;
      };
    },
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    if (
      process.env.EXPERIMENTAL_USER_MANAGEMENT !== 'true' ||
      process.env.EXPERIMENTAL_READ_AUTH !== 'true'
    ) {
      return this.unsupported();
    }

    if (!this.principal) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'Authentication unavailable',
      });
    }

    const actor = await this.principal.authenticate(metadata);
    const options = request?.options;

    if (
      !options?.loginName ||
      !options.currentPassword ||
      !options.newPassword
    ) {
      throw new RpcException({
        code: status.INVALID_ARGUMENT,
        message: 'Invalid user',
      });
    }

    if (process.env.EVENT_STORE_BACKEND === 'mongodb') {
      await this.mongo().changePassword(
        metadata,
        options.loginName,
        options.currentPassword,
        options.newPassword,
      );

      return {};
    }

    if (
      !process.env.POSTGRES_URL ||
      process.env.EVENT_STORE_BACKEND === 'mongodb'
    ) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }

    try {
      await this.userTransaction(
        actor,
        metadata,
        options.loginName,
        async (client) => {
          const result = await client.query<{
            password_salt: Buffer;
            password_hash: Buffer;
            version: string;
          }>(
            'SELECT password_salt, password_hash, xmin::text AS version FROM adapter_auth_users WHERE login_name = $1',
            [options.loginName],
          );
          const user = result.rows[0];

          if (
            !user ||
            !Buffer.isBuffer(user.password_salt) ||
            user.password_salt.length !== 16 ||
            !Buffer.isBuffer(user.password_hash) ||
            user.password_hash.length !== 64
          ) {
            throw new RpcException({
              code: status.PERMISSION_DENIED,
              message: 'Invalid current password',
            });
          }

          const current = await deriveUserHash(
            options.currentPassword,
            user.password_salt,
          );

          if (!timingSafeEqual(current, user.password_hash)) {
            throw new RpcException({
              code: status.PERMISSION_DENIED,
              message: 'Invalid current password',
            });
          }

          const salt = randomBytes(16);
          const hash = await deriveUserHash(options.newPassword, salt);
          const updated = await client.query(
            'UPDATE adapter_auth_users SET password_salt = $2, password_hash = $3, updated_at = clock_timestamp() WHERE login_name = $1 AND xmin::text = $4',
            [options.loginName, salt, hash, user.version],
          );

          if (updated.rowCount !== 1) {
            throw new RpcException({
              code: status.PERMISSION_DENIED,
              message: 'User changed during password verification',
            });
          }
        },
        false,
      );

      return {};
    } catch (error) {
      if (error instanceof RpcException) {
        throw error;
      }

      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }
  }

  async resetPassword(
    request: { options?: { loginName: string; newPassword: string } },
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    const actor = await this.requireAdmin(metadata);
    const options = request?.options;

    if (!options?.loginName || !options.newPassword) {
      throw new RpcException({
        code: status.INVALID_ARGUMENT,
        message: 'Invalid user',
      });
    }

    if (process.env.EVENT_STORE_BACKEND === 'mongodb') {
      await this.mongo().resetPassword(
        metadata,
        options.loginName,
        options.newPassword,
      );

      return {};
    }

    if (
      !process.env.POSTGRES_URL ||
      process.env.EVENT_STORE_BACKEND === 'mongodb'
    ) {
      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }

    const salt = randomBytes(16);
    const hash = await deriveUserHash(options.newPassword, salt);

    try {
      await this.userTransaction(
        actor,
        metadata,
        options.loginName,
        async (client) => {
          const result = await client.query(
            'UPDATE adapter_auth_users SET password_salt = $2, password_hash = $3, updated_at = clock_timestamp() WHERE login_name = $1',
            [options.loginName, salt, hash],
          );

          if (!result.rowCount) {
            throw new RpcException({
              code: status.NOT_FOUND,
              message: 'User not found',
            });
          }
        },
      );
    } catch (error) {
      if (error instanceof RpcException) {
        throw error;
      }

      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    }

    return {};
  }
}
