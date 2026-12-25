import { Binary, ClientSession, Db, Document } from 'mongodb';
import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { AppendReq, AppendResp } from '../interfaces/streams';
import { StreamDeletedServiceError } from '../event-store/event-store.errors';
import { getEventId } from '../postgres/postgres-value';
import { parseMetadataPolicyUpdate } from '../postgres/postgres-retention';
import {
  canRecognizeInitialAppend,
  getAppendMismatch,
} from './mongodb-append-expectation';
import { safeInteger, toBuffer, toNumber } from './mongodb-values';

export async function appendInTransaction(
  session: ClientSession,
  db: Db,
  options: NonNullable<AppendReq['options']>,
  streamName: string,
  events: NonNullable<AppendReq['proposedMessage']>[],
  policyUpdate: ReturnType<typeof parseMetadataPolicyUpdate>,
  secured = false,
): Promise<AppendResp> {
  // One transactional counter serializes writers before inspecting stream state.
  const counter = await db
    .collection('counters')
    .findOneAndUpdate(
      { _id: 'global' } as Document,
      { $inc: { value: events.length || 1 } },
      { upsert: true, returnDocument: 'after', session },
    );

  // The counter changes even for a mismatch, replay, or empty append.
  if (secured) {
    await db
      .collection('authorization_global_fence')
      .updateOne(
        { _id: 'security' } as Document,
        { $set: { token: randomUUID() } },
        { upsert: true, session },
      );
    const canonical = streamName.startsWith('$$')
      ? streamName.slice(2)
      : streamName;

    await db
      .collection('authorization_fences')
      .updateOne(
        { _id: canonical } as Document,
        { $set: { token: randomUUID() } },
        { upsert: true, session },
      );
  }

  const state = await db
    .collection('streams')
    .findOne({ _id: streamName } as Document, { session });

  if (state?.tombstoned) {
    throw new StreamDeletedServiceError(streamName);
  }

  const current =
    state?.revision === undefined || state.deleted
      ? null
      : safeInteger(state.revision);
  const expected =
    options.revision === undefined ? undefined : toNumber(options.revision);

  if (canRecognizeInitialAppend(options, state, current, events.length)) {
    const replay = await recognizeInitialAppend(
      session,
      db,
      streamName,
      events,
    );

    if (replay) {
      return replay;
    }
  }

  const mismatch = getAppendMismatch(options, current, expected);

  if (mismatch) {
    return mismatch;
  }

  if (!events.length) {
    return {
      success: {
        currentRevision: current ?? undefined,
        noStream: current === null ? {} : undefined,
        noPosition: {},
      },
    };
  }

  // This test-only primitive does not authorize writes or fence all inputs.
  if (
    process.env.NODE_ENV === 'test' &&
    process.env.MONGODB_TEST_WRITE_FENCE === 'true'
  ) {
    await db
      .collection('authorization_global_fence')
      .updateOne(
        { _id: 'security' } as Document,
        { $set: { token: randomUUID() } },
        { upsert: true, session },
      );
    const authorizationStream = streamName.startsWith('$$')
      ? streamName.slice(2)
      : streamName;

    await db
      .collection('authorization_fences')
      .updateOne(
        { _id: authorizationStream } as Document,
        { $set: { token: randomUUID() } },
        { upsert: true, session },
      );
  }

  const lastPosition = safeInteger(counter!.value);
  const revision =
    state?.revision === undefined ? -1 : safeInteger(state.revision);

  await db.collection('stream_events').insertMany(
    events.map((event, i) => ({
      streamName,
      generation: 0,
      revision: safeInteger(revision + i + 1),
      eventId: getEventId(event.id),
      position: lastPosition - events.length + i + 1,
      createdAt: new Date(),
      metadata: event.metadata ?? {},
      customMetadata: Buffer.from(event.customMetadata ?? []),
      data: Buffer.from(event.data ?? []),
    })),
    { session },
  );

  if (policyUpdate) {
    await db
      .collection('retention')
      .updateOne(
        { _id: policyUpdate.streamName } as Document,
        { $set: policyUpdate.policy },
        { upsert: true, session },
      );
  }

  const lastRevision = safeInteger(revision + events.length);

  await db
    .collection('streams')
    .updateOne(
      { _id: streamName } as Document,
      { $set: { revision: lastRevision, deleted: false } },
      { upsert: true, session },
    );

  return {
    success: {
      currentRevision: lastRevision,
      position: {
        commitPosition: lastPosition,
        preparePosition: lastPosition,
      },
    },
  };
}

async function recognizeInitialAppend(
  session: ClientSession,
  db: Db,
  streamName: string,
  events: NonNullable<AppendReq['proposedMessage']>[],
): Promise<AppendResp | undefined> {
  const stored = await db
    .collection('stream_events')
    .find({ streamName, generation: 0 }, { session })
    .sort({ revision: 1 })
    .toArray();

  if (
    stored.length === events.length &&
    stored.every(
      (row, index) =>
        safeInteger(row.revision) === index &&
        row.eventId === getEventId(events[index].id) &&
        isDeepStrictEqual(row.metadata, events[index].metadata ?? {}) &&
        toBuffer(row.data as Binary | Buffer).equals(
          Buffer.from(events[index].data ?? []),
        ) &&
        toBuffer(row.customMetadata as Binary | Buffer).equals(
          Buffer.from(events[index].customMetadata ?? []),
        ),
    )
  ) {
    const position = safeInteger(stored[stored.length - 1].position);

    return {
      success: {
        currentRevision: 0,
        position: {
          commitPosition: position,
          preparePosition: position,
        },
      },
    };
  }
}
