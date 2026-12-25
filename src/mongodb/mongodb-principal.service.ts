import { Metadata, status } from '@grpc/grpc-js';
import { RpcException } from '@nestjs/microservices';
import { Binary, ClientSession, MongoClient } from 'mongodb';
import { PoolClient } from 'pg';
import { timingSafeEqual } from 'node:crypto';
import { derivePrincipalHash } from '../security/scrypt-pool';
import {
  AuthenticatedPrincipal,
  PrincipalService,
} from '../security/principal.service';

/** Still an authentication failure; callers may translate its public status. */
export class DisabledMongoPrincipalError extends RpcException {
  constructor() {
    super({ code: status.UNAUTHENTICATED, message: 'Authentication required' });
  }
}

function asBuffer(value: unknown): Buffer | undefined {
  if (Buffer.isBuffer(value)) {
    return value;
  }

  if (value instanceof Binary && value.sub_type === Binary.SUBTYPE_DEFAULT) {
    return Buffer.from(value.value());
  }

  return undefined;
}

function fail(code: status): never {
  throw new RpcException({
    code,
    message:
      code === status.UNAUTHENTICATED
        ? 'Authentication required'
        : 'Authentication unavailable',
  });
}

/** Experimental only; not wired into the public server or MongoDB authorization. */
export class MongoPrincipalService implements PrincipalService {
  private readonly client: MongoClient;
  private readonly ownsClient: boolean;
  constructor(
    uri: string | MongoClient,
    private readonly database: string,
  ) {
    this.ownsClient = typeof uri === 'string';
    this.client =
      typeof uri === 'string'
        ? new MongoClient(uri, {
            promoteBuffers: true,
            readPreference: 'primary',
          })
        : uri;
  }

  async authenticate(
    metadata: Metadata | undefined,
    transaction?: PoolClient,
  ): Promise<AuthenticatedPrincipal> {
    if (transaction) {
      return fail(status.UNAVAILABLE);
    }

    return this.authenticateInternal(metadata);
  }

  async authenticateWithSession(
    metadata: Metadata | undefined,
    session: ClientSession,
    readOne: <T>(work: () => Promise<T>) => Promise<T> = (work) => work(),
  ): Promise<AuthenticatedPrincipal> {
    // The caller must start this transaction with snapshot read concern; the
    // driver's public API does not expose the active transaction options.
    if (!session.inTransaction()) {
      return fail(status.UNAVAILABLE);
    }

    return this.authenticateInternal(metadata, session, readOne);
  }

  private async authenticateInternal(
    metadata: Metadata | undefined,
    session?: ClientSession,
    readOne: <T>(work: () => Promise<T>) => Promise<T> = (work) => work(),
  ): Promise<AuthenticatedPrincipal> {
    const headers = metadata?.get('authorization') ?? [];

    if (headers.length !== 1 || typeof headers[0] !== 'string') {
      return fail(status.UNAUTHENTICATED);
    }

    const match = /^Basic ([A-Za-z0-9+/]+={0,2})$/.exec(headers[0]);

    if (!match || match[1].length > 5464) {
      return fail(status.UNAUTHENTICATED);
    }

    const decoded = Buffer.from(match[1], 'base64');

    if (decoded.length > 4096 || decoded.toString('base64') !== match[1]) {
      return fail(status.UNAUTHENTICATED);
    }

    const credential = decoded.toString('utf8');

    if (!Buffer.from(credential, 'utf8').equals(decoded)) {
      return fail(status.UNAUTHENTICATED);
    }

    const separator = credential.indexOf(':');

    if (separator <= 0) {
      return fail(status.UNAUTHENTICATED);
    }

    const login = credential.slice(0, separator);

    try {
      const users = this.client.db(this.database).collection<{
        _id: string;
        password_salt: unknown;
        password_hash: unknown;
        disabled: unknown;
        groups: unknown;
      }>('adapter_auth_users');
      const user = await readOne(() =>
        users.findOne({ _id: login }, { session }),
      );
      const salt = asBuffer(user?.password_salt);
      const passwordHash = asBuffer(user?.password_hash);

      if (
        !user ||
        (user.disabled !== false && user.disabled !== true) ||
        !salt ||
        salt.length !== 16 ||
        !passwordHash ||
        passwordHash.length !== 64
      ) {
        return fail(status.UNAUTHENTICATED);
      }

      if (
        !Array.isArray(user.groups) ||
        !user.groups.every((group: unknown) => typeof group === 'string')
      ) {
        return fail(status.UNAVAILABLE);
      }

      const groups = user.groups;
      const hash = await derivePrincipalHash(
        credential.slice(separator + 1),
        salt,
      );

      if (!timingSafeEqual(hash, passwordHash)) {
        return fail(status.UNAUTHENTICATED);
      }

      if (user.disabled === true) {
        throw new DisabledMongoPrincipalError();
      }

      const current = await readOne(() =>
        users.findOne({ _id: login }, { session }),
      );
      const currentSalt = asBuffer(current?.password_salt);
      const currentHash = asBuffer(current?.password_hash);

      if (
        !current ||
        current.disabled !== false ||
        !currentSalt ||
        !currentHash ||
        !currentSalt.equals(salt) ||
        !currentHash.equals(passwordHash) ||
        !Array.isArray(current.groups) ||
        current.groups.length !== groups.length ||
        !current.groups.every((group, i) => group === groups[i])
      ) {
        return fail(status.UNAUTHENTICATED);
      }

      return Object.freeze({
        login,
        groups: Object.freeze([...user.groups] as string[]),
      });
    } catch (error) {
      if (error instanceof RpcException) {
        throw error;
      }

      return fail(status.UNAVAILABLE);
    }
  }

  async onModuleDestroy(): Promise<void> {
    if (this.ownsClient) {
      await this.client.close();
    }
  }
}
