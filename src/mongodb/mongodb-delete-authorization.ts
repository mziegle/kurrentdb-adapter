import { status } from '@grpc/grpc-js';
import { ClientSession, Db, Document, MongoClient } from 'mongodb';
import { randomUUID } from 'node:crypto';
import { GrpcStatusError } from '../event-store/event-store.errors';
import { WriteRequestContext } from '../event-store/event-store-backend';
import { mongoTestWriteAuthEnabled } from './mongodb-test-write-auth';
import { authorizeMongoAppend } from './mongodb-write-authorization';

export function rejectUnsupportedSecureMutation(): void {
  if (
    !mongoTestWriteAuthEnabled() &&
    ((process.env.MONGODB_TEST_WRITE_AUTH !== undefined &&
      process.env.MONGODB_TEST_WRITE_AUTH !== 'false') ||
      (process.env.EXPERIMENTAL_WRITE_AUTH !== undefined &&
        process.env.EXPERIMENTAL_WRITE_AUTH !== 'false'))
  ) {
    throw new GrpcStatusError(
      'Mongo mutation not authorized',
      status.PERMISSION_DENIED,
    );
  }
}

export async function authorizeDeleteInTransaction(
  client: MongoClient,
  db: Db,
  session: ClientSession,
  streamName: string,
  secured: boolean,
  context?: WriteRequestContext,
): Promise<void> {
  if (!secured) {
    rejectUnsupportedSecureMutation();

    return;
  }

  if (!mongoTestWriteAuthEnabled()) {
    throw new GrpcStatusError(
      'Mongo mutation not authorized',
      status.PERMISSION_DENIED,
    );
  }

  await authorizeMongoAppend(
    client,
    db,
    session,
    streamName,
    context?.authorizationMetadata,
    'delete',
  );
  await db
    .collection('authorization_global_fence')
    .updateOne(
      { _id: 'security' } as Document,
      { $set: { token: randomUUID() } },
      { upsert: true, session },
    );
  await db.collection('authorization_fences').updateOne(
    {
      _id: streamName.startsWith('$$') ? streamName.slice(2) : streamName,
    } as Document,
    { $set: { token: randomUUID() } },
    { upsert: true, session },
  );
}
