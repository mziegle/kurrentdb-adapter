import { Metadata, status } from '@grpc/grpc-js';
import { RpcException } from '@nestjs/microservices';
import { Binary, ClientSession, Db, Document, MongoClient } from 'mongodb';
import { GrpcStatusError } from '../event-store/event-store.errors';
import { evaluateAcl } from '../security/acl';
import { MongoPrincipalService } from './mongodb-principal.service';
import { toBuffer } from './mongodb-values';

/** Must be called inside the same snapshot transaction as the mutation. */
export async function authorizeMongoAppend(
  client: MongoClient,
  db: Db,
  session: ClientSession,
  streamName: string,
  metadata?: Metadata,
  operation: 'append' | 'delete' = 'append',
): Promise<void> {
  const denied = () => {
    const trailers = new Metadata();

    trailers.set('exception', 'access-denied');

    return new GrpcStatusError(
      'Append not authorized',
      status.PERMISSION_DENIED,
      'Append not authorized',
      trailers,
    );
  };

  const meta = streamName.startsWith('$$');
  const stream = meta ? streamName.slice(2) : streamName;

  if (
    !stream ||
    (stream.startsWith('$') && stream !== '$settings') ||
    (meta && stream.startsWith('$'))
  ) {
    throw denied();
  }

  if (!metadata?.get('authorization').length) {
    throw denied();
  }

  let principal: Awaited<
    ReturnType<MongoPrincipalService['authenticateWithSession']>
  >;

  try {
    principal = await new MongoPrincipalService(
      client,
      db.databaseName,
    ).authenticateWithSession(metadata, session);
  } catch (error) {
    if (error instanceof RpcException) {
      const detail = error.getError();
      const code =
        typeof detail === 'object' &&
        'code' in detail &&
        typeof detail.code === 'number'
          ? detail.code
          : status.UNAVAILABLE;

      throw new GrpcStatusError('Authentication failed', code);
    }

    throw error;
  }

  const state = async (name: string): Promise<Record<string, unknown>> => {
    const collection = db.collection('stream_events');
    const streamState = await db
      .collection('streams')
      .findOne({ _id: name } as Document, { session });

    if (streamState?.deleted || streamState?.tombstoned) {
      throw denied();
    }

    const row = await collection.findOne(
      { streamName: name, generation: 0 },
      { session, sort: { revision: -1 } },
    );

    if (!row) {
      if (
        streamState ||
        (await collection.findOne({ streamName: name }, { session }))
      ) {
        throw denied();
      }

      return {};
    }

    if (!streamState || streamState.revision !== row.revision) {
      throw denied();
    }

    const data = toBuffer(row.data as Binary | Buffer);

    if (data.length > 65536) {
      throw denied();
    }

    let value: unknown;

    try {
      value = JSON.parse(data.toString('utf8'));
    } catch {
      throw denied();
    }

    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      throw denied();
    }

    return value as Record<string, unknown>;
  };

  const acl = await state(`$$${stream}`);
  const settings = await state('$settings');

  if (
    !evaluateAcl({
      stream,
      action: operation === 'delete' ? 'delete' : meta ? 'metawrite' : 'write',
      principal: { username: principal.login, groups: [...principal.groups] },
      metadata: acl,
      defaultsKnown: true,
      userDefault: settings.$userStreamAcl,
      systemDefault: settings.$systemStreamAcl,
    })
  ) {
    throw denied();
  }
}
