import { Injectable, OnModuleDestroy } from '@nestjs/common';
import { RpcException } from '@nestjs/microservices';
import { Metadata, status } from '@grpc/grpc-js';
import { timingSafeEqual } from 'node:crypto';
import { Pool, PoolClient } from 'pg';
import { derivePrincipalHash } from './scrypt-pool';

export interface AuthenticatedPrincipal {
  readonly login: string;
  readonly groups: readonly string[];
}

export const PRINCIPAL_SERVICE = Symbol('PRINCIPAL_SERVICE');

export interface PrincipalService {
  authenticate(
    metadata: Metadata | undefined,
    client?: PoolClient,
    signal?: AbortSignal,
  ): Promise<AuthenticatedPrincipal>;
}

function denied(): never {
  throw new RpcException({
    code: status.UNAUTHENTICATED,
    message: 'Authentication required',
  });
}

function unavailable(): never {
  throw new RpcException({
    code: status.UNAVAILABLE,
    message: 'Authentication unavailable',
  });
}

@Injectable()
export class PostgresPrincipalService
  implements PrincipalService, OnModuleDestroy
{
  private pool?: Pool;

  async authenticate(
    metadata: Metadata | undefined,
    client?: PoolClient,
    signal?: AbortSignal,
  ): Promise<AuthenticatedPrincipal> {
    const headers = metadata?.get('authorization') ?? [];

    if (headers.length !== 1 || typeof headers[0] !== 'string') {
      return denied();
    }

    const match = /^Basic ([A-Za-z0-9+/]+={0,2})$/.exec(headers[0]);

    if (!match || match[1].length > 5464) {
      return denied();
    }

    const decoded = Buffer.from(match[1], 'base64');

    if (decoded.length > 4096 || decoded.toString('base64') !== match[1]) {
      return denied();
    }

    const credential = decoded.toString('utf8');

    if (!Buffer.from(credential, 'utf8').equals(decoded)) {
      return denied();
    }

    const separator = credential.indexOf(':');

    if (separator <= 0) {
      return denied();
    }

    const login = credential.slice(0, separator);
    const password = credential.slice(separator + 1);

    if (
      process.env.EVENT_STORE_BACKEND === 'mongodb' ||
      !process.env.POSTGRES_URL
    ) {
      return unavailable();
    }

    try {
      if (!client) {
        this.pool ??= new Pool({ connectionString: process.env.POSTGRES_URL });
      }

      const db = client ?? this.pool!;
      const result = await db.query<{
        password_salt: Buffer;
        password_hash: Buffer;
        disabled: boolean;
        has_groups: boolean;
        groups: unknown;
        version: string;
      }>(
        `SELECT password_salt, password_hash, disabled, xmin::text AS version,
          to_jsonb(u) ? 'groups' AS has_groups, to_jsonb(u)->'groups' AS groups
          FROM adapter_auth_users u WHERE login_name = $1`,
        [login],
      );
      const user = result.rows[0];

      if (
        !user ||
        user.disabled !== false ||
        !Buffer.isBuffer(user.password_salt) ||
        user.password_salt.length !== 16 ||
        !Buffer.isBuffer(user.password_hash) ||
        user.password_hash.length !== 64
      ) {
        return denied();
      }

      if (
        user.has_groups &&
        (!Array.isArray(user.groups) ||
          !user.groups.every((group: unknown) => typeof group === 'string'))
      ) {
        return unavailable();
      }

      const hash = await derivePrincipalHash(
        password,
        user.password_salt,
        signal,
      );

      if (!timingSafeEqual(hash, user.password_hash)) {
        return denied();
      }

      // Outside a supplied transaction this detects updates during derivation.
      // A repeatable-read caller deliberately observes its original snapshot.
      const current = await db.query(
        'SELECT 1 FROM adapter_auth_users WHERE login_name = $1 AND xmin::text = $2 AND disabled = FALSE',
        [login, user.version],
      );

      if (current.rowCount !== 1) {
        return denied();
      }

      const groups = Object.freeze(
        user.has_groups ? [...(user.groups as string[])] : ([] as string[]),
      );

      return Object.freeze({ login, groups });
    } catch (error) {
      if (error instanceof RpcException) {
        throw error;
      }

      return unavailable();
    }
  }

  async onModuleDestroy(): Promise<void> {
    await this.pool?.end();
  }
}
