import {
  KurrentDBClient,
  BACKWARDS,
  END,
  START,
  jsonEvent,
  NO_STREAM,
  StreamDeletedError,
  WrongExpectedVersionError,
} from '@kurrent/kurrentdb-client';
import { GenericContainer, Wait } from 'testcontainers';
import { once } from 'node:events';
import { Collection, Document, Long, MongoClient } from 'mongodb';

export function runMongoStreamStateCases(
  getClient: () => KurrentDBClient,
): void {
  let client: KurrentDBClient;

  beforeAll(() => {
    client = getClient();
  });

  it('applies metadata maxCount without removing events from $all', async () => {
    const stream = 'mongo-retention-count';

    await client.appendToStream(stream, [
      jsonEvent({ type: 'count-one', data: {} }),
      jsonEvent({ type: 'count-two', data: {} }),
      jsonEvent({ type: 'count-three', data: {} }),
    ]);
    await client.setStreamMetadata(stream, { maxCount: 2 });
    expect((await client.getStreamMetadata(stream)).metadata?.maxCount).toBe(2);
    const visible: string[] = [];

    for await (const { event } of client.readStream(stream)) {
      if (event) {
        visible.push(event.type);
      }
    }

    expect(visible).toEqual(['count-two', 'count-three']);
    const all: string[] = [];

    for await (const { event } of client.readAll({ fromPosition: START })) {
      if (event?.streamId === stream) {
        all.push(event.type);
      }
    }

    expect(all).toEqual(['count-one', 'count-two', 'count-three']);
  });

  it('applies and replaces truncateBefore and maxAge policies without changing $all', async () => {
    const stream = 'mongo-retention-policy';

    await client.appendToStream(stream, [
      jsonEvent({ type: 'old-one', data: {} }),
      jsonEvent({ type: 'old-two', data: {} }),
      jsonEvent({ type: 'old-three', data: {} }),
    ]);
    await client.setStreamMetadata(stream, { truncateBefore: 2 });

    const read = async () => {
      const types: string[] = [];

      for await (const { event } of client.readStream(stream)) {
        if (event) {
          types.push(event.type);
        }
      }

      return types;
    };

    expect(await read()).toEqual(['old-three']);
    await client.setStreamMetadata(stream, { maxAge: 1 });
    expect(await read()).toEqual(['old-one', 'old-two', 'old-three']);
    await new Promise((resolve) => setTimeout(resolve, 1200));
    await client.appendToStream(stream, jsonEvent({ type: 'fresh', data: {} }));
    expect(await read()).toEqual(['fresh']);
    const all: string[] = [];

    for await (const { event } of client.readAll({ fromPosition: START })) {
      if (event?.streamId === stream) {
        all.push(event.type);
      }
    }

    expect(all).toEqual(['old-one', 'old-two', 'old-three', 'fresh']);
  });

  it('serializes competing metadata writes with the same expected revision', async () => {
    const stream = 'mongo-retention-race';

    await client.setStreamMetadata(stream, { maxCount: 1 });
    const results = await Promise.allSettled([
      client.appendToStream(
        `$$${stream}`,
        jsonEvent({ type: '$metadata', data: { $maxCount: 2 } }),
        { streamState: 0n },
      ),
      client.appendToStream(
        `$$${stream}`,
        jsonEvent({ type: '$metadata', data: { $maxCount: 3 } }),
        { streamState: 0n },
      ),
    ]);

    expect(
      results.filter((result) => result.status === 'fulfilled'),
    ).toHaveLength(1);
    expect(
      results.filter((result) => result.status === 'rejected'),
    ).toHaveLength(1);
    expect([2, 3]).toContain(
      (await client.getStreamMetadata(stream)).metadata?.maxCount,
    );
  });

  it('reads all events in global order across streams', async () => {
    const first = await client.appendToStream(
      'all-first',
      jsonEvent({ type: 'all-one', data: {} }),
    );

    await client.appendToStream(
      'all-second',
      jsonEvent({ type: 'all-two', data: {} }),
    );
    const forward: string[] = [];

    for await (const { event } of client.readAll({
      fromPosition: first.position!,
      maxCount: 2,
    })) {
      if (event) {
        forward.push(event.type);
      }
    }

    expect(forward).toEqual(['all-one', 'all-two']);
    const backward: string[] = [];

    for await (const { event } of client.readAll({
      fromPosition: END,
      direction: BACKWARDS,
      maxCount: 2,
    })) {
      if (event) {
        backward.push(event.type);
      }
    }

    expect(backward).toEqual(['all-two', 'all-one']);
  });

  it('reads ordinary events when link resolution is requested', async () => {
    const stream = 'resolve-ordinary-events';
    const appended = await client.appendToStream(
      stream,
      jsonEvent({ type: 'ordinary', data: { value: 1 } }),
    );
    const named: string[] = [];

    for await (const { event } of client.readStream(stream, {
      resolveLinkTos: true,
    })) {
      if (event) {
        named.push(event.type);
      }
    }

    const all: string[] = [];

    for await (const { event } of client.readAll({
      fromPosition: appended.position!,
      maxCount: 1,
      resolveLinkTos: true,
    })) {
      if (event) {
        all.push(event.type);
      }
    }

    expect(named).toEqual(['ordinary']);
    expect(all).toEqual(['ordinary']);
  });

  it('does not emit a tombstone as a normal event during a subscription race', async () => {
    const stream = 'mongo-subscribe-tombstone-race';

    await client.appendToStream(stream, jsonEvent({ type: 'old', data: {} }));
    let release!: () => void;
    let observed!: () => void;
    const paused = new Promise<void>((resolve) => (observed = resolve));
    const resume = new Promise<void>((resolve) => (release = resolve));
    // Preserve the receiver when invoking the intercepted MongoDB method.
    // eslint-disable-next-line @typescript-eslint/unbound-method
    const original = Collection.prototype.findOne;
    let intercepted = false;
    const spy = jest
      .spyOn(Collection.prototype, 'findOne')
      .mockImplementation(async function (this: Collection, filter, options) {
        const result = (await original.call(
          this,
          filter,
          options,
        )) as Document | null;

        if (
          this.collectionName === 'streams' &&
          filter._id === stream &&
          !intercepted
        ) {
          intercepted = true;
          observed();
          await resume;
        }

        return result;
      });
    const subscription = client.subscribeToStream(stream, {
      fromRevision: START,
    });

    try {
      const iterator = subscription[Symbol.asyncIterator]() as AsyncIterator<
        {
          event?: { type: string };
        },
        void
      >;
      const first = iterator.next();

      await paused;
      await client.tombstoneStream(stream);
      release();
      expect((await first).value).toMatchObject({ event: { type: 'old' } });
      await expect(iterator.next()).rejects.toBeInstanceOf(StreamDeletedError);
    } finally {
      release();
      spy.mockRestore();
      await subscription.unsubscribe();
    }
  });

  it('reads one snapshot across a concurrent delete and recreation', async () => {
    const stream = 'mongo-read-delete-snapshot';

    await client.appendToStream(stream, jsonEvent({ type: 'old', data: {} }));
    let release!: () => void;
    let observed!: () => void;
    const paused = new Promise<void>((resolve) => (observed = resolve));
    const resume = new Promise<void>((resolve) => (release = resolve));
    // Preserve the receiver when invoking the intercepted MongoDB method.
    // eslint-disable-next-line @typescript-eslint/unbound-method
    const original = Collection.prototype.findOne;
    let intercepted = false;
    const spy = jest
      .spyOn(Collection.prototype, 'findOne')
      .mockImplementation(async function (this: Collection, filter, options) {
        const result = (await original.call(
          this,
          filter,
          options,
        )) as Document | null;

        if (
          this.collectionName === 'streams' &&
          filter._id === stream &&
          !intercepted
        ) {
          intercepted = true;
          observed();
          await resume;
        }

        return result;
      });

    try {
      const reading = (async () => {
        const types: string[] = [];

        for await (const { event } of client.readStream(stream)) {
          if (event) {
            types.push(event.type);
          }
        }

        return types;
      })();

      await paused;
      await client.deleteStream(stream);
      await client.appendToStream(stream, jsonEvent({ type: 'new', data: {} }));
      release();
      expect(await reading).toEqual(['old']);
    } finally {
      release();
      spy.mockRestore();
    }
  });

  it('soft deletes and recreates a stream without exposing old events', async () => {
    const stream = 'mongo-soft-delete';

    await client.appendToStream(stream, jsonEvent({ type: 'old', data: {} }));
    await client.deleteStream(stream);
    await client.appendToStream(stream, jsonEvent({ type: 'new', data: {} }), {
      streamState: NO_STREAM,
    });
    const types: string[] = [];

    for await (const { event } of client.readStream(stream)) {
      if (event) {
        types.push(event.type);
      }
    }

    expect(types).toEqual(['new']);
  });

  it('does not replay deleted events when subscribing before recreation', async () => {
    const stream = 'mongo-subscribe-while-deleted';

    await client.appendToStream(stream, jsonEvent({ type: 'old', data: {} }));
    await client.deleteStream(stream);
    const subscription = client.subscribeToStream(stream, {
      fromRevision: START,
    });

    try {
      const caughtUp = once(subscription, 'caughtUp');
      const iterator = subscription[Symbol.asyncIterator]() as AsyncIterator<
        {
          event?: { type: string };
        },
        void
      >;
      const next = iterator.next();

      await caughtUp;
      await client.appendToStream(stream, jsonEvent({ type: 'new', data: {} }));
      expect((await next).value).toMatchObject({ event: { type: 'new' } });
    } finally {
      await subscription.unsubscribe();
    }
  });

  it('starts a recreated stream subscription at its visible events', async () => {
    const stream = 'mongo-recreated-subscription';

    await client.appendToStream(stream, jsonEvent({ type: 'old', data: {} }));
    await client.deleteStream(stream);
    await client.appendToStream(stream, jsonEvent({ type: 'new', data: {} }));
    const subscription = client.subscribeToStream(stream, {
      fromRevision: START,
    });

    try {
      const result = await subscription[Symbol.asyncIterator]().next();

      expect(result.value).toMatchObject({ event: { type: 'new' } });
    } finally {
      await subscription.unsubscribe();
    }
  });

  it('tombstones a stream and rejects subsequent appends', async () => {
    const stream = 'mongo-tombstone';

    await client.appendToStream(
      stream,
      jsonEvent({ type: 'before', data: {} }),
    );
    await client.tombstoneStream(stream);
    await expect(
      client.appendToStream(stream, jsonEvent({ type: 'after', data: {} })),
    ).rejects.toBeInstanceOf(StreamDeletedError);
    const types: string[] = [];

    for await (const { event } of client.readAll({ fromPosition: START })) {
      if (event?.streamId === stream) {
        types.push(event.type);
      }
    }

    expect(types).toEqual(['before', '$streamDeleted']);
  });

  it.each(['delete', 'tombstone'] as const)(
    'rejects stale expected revisions on %s without changing the stream',
    async (operation) => {
      const stream = `mongo-stale-${operation}`;

      await client.appendToStream(stream, [
        jsonEvent({ type: 'one', data: {} }),
        jsonEvent({ type: 'two', data: {} }),
      ]);
      await expect(
        operation === 'delete'
          ? client.deleteStream(stream, { expectedRevision: 0n })
          : client.tombstoneStream(stream, { expectedRevision: 0n }),
      ).rejects.toBeInstanceOf(WrongExpectedVersionError);
      const types: string[] = [];

      for await (const { event } of client.readStream(stream)) {
        if (event) {
          types.push(event.type);
        }
      }

      expect(types).toEqual(['one', 'two']);
    },
  );

  it.each(['delete', 'tombstone'] as const)(
    'serializes %s against an append with the same expected revision',
    async (operation) => {
      for (let n = 0; n < 4; n++) {
        const stream = `mongo-race-${operation}-${n}`;

        await client.appendToStream(
          stream,
          jsonEvent({ type: 'initial', data: {} }),
        );
        const results = await Promise.allSettled([
          operation === 'delete'
            ? client.deleteStream(stream, { expectedRevision: 0n })
            : client.tombstoneStream(stream, { expectedRevision: 0n }),
          client.appendToStream(
            stream,
            jsonEvent({ type: 'racing', data: {} }),
            { streamState: 0n },
          ),
        ]);

        expect(
          results.filter((result) => result.status === 'fulfilled'),
        ).toHaveLength(1);
        expect(
          results.filter((result) => result.status === 'rejected'),
        ).toHaveLength(1);
      }
    },
  );

  it('allows exactly one concurrent NO_STREAM writer', async () => {
    const results = await Promise.allSettled(
      Array.from({ length: 8 }, (_, n) =>
        client.appendToStream(
          'mongo-race',
          jsonEvent({ type: 'race', data: { n } }),
          { streamState: NO_STREAM },
        ),
      ),
    );

    expect(
      results.filter((result) => result.status === 'fulfilled'),
    ).toHaveLength(1);
    expect(
      results.filter((result) => result.status === 'rejected'),
    ).toHaveLength(7);
    const events: unknown[] = [];

    for await (const event of client.readStream('mongo-race')) {
      events.push(event);
    }

    expect(events).toHaveLength(1);
  });

  it('rolls back a tombstone when the global counter exceeds safe precision', async () => {
    const mongo = new MongoClient(process.env.MONGODB_URI!);

    await mongo.connect();
    const counters = mongo
      .db(process.env.MONGODB_DATABASE)
      .collection('counters');
    const original = await counters.findOne({ _id: 'global' } as Document);

    try {
      await counters.updateOne(
        { _id: 'global' } as Document,
        { $set: { value: Long.fromString('9007199254740991') } },
        { upsert: true },
      );
      await expect(
        client.tombstoneStream('mongo-counter-overflow', { deadline: 2000 }),
      ).rejects.toThrow(/safe integer/i);
      const counter = await counters.findOne({ _id: 'global' } as Document);

      expect(String(counter?.value)).toBe('9007199254740991');
    } finally {
      if (original) {
        await counters.replaceOne({ _id: 'global' } as Document, original);
      } else {
        await counters.deleteOne({ _id: 'global' } as Document);
      }

      await mongo.close();
    }
  });

  it('rejects an unsafe prepare position in an $all read', async () => {
    const read = async () => {
      for await (const _event of client.readAll({
        fromPosition: { commit: 1n, prepare: 9007199254740993n },
      })) {
        void _event;
      }
    };

    await expect(read()).rejects.toThrow(/safe integer/i);
  });

  it('rejects an unsafe stream read revision rather than rounding it', async () => {
    const stream = 'mongo-unsafe-read';

    await client.appendToStream(stream, jsonEvent({ type: 'one', data: {} }));

    const read = async () => {
      for await (const _event of client.readStream(stream, {
        fromRevision: 9007199254740993n,
      })) {
        void _event;
      }
    };

    await expect(read()).rejects.toThrow(/safe integer/i);
  });

  it('matches KurrentDB when retrying an exact NO_STREAM append', async () => {
    const reference = await new GenericContainer(
      'docker.kurrent.io/kurrent-latest/kurrentdb:latest',
    )
      .withEnvironment({ KURRENTDB_INSECURE: 'true' })
      .withExposedPorts(2113)
      .withWaitStrategy(Wait.forListeningPorts())
      .start();
    const referenceClient = KurrentDBClient.connectionString`kurrentdb://${reference.getHost()}:${reference.getMappedPort(2113)}?tls=false`;

    try {
      const event = jsonEvent({ type: 'retry', data: { n: 1 } });

      for (const target of [referenceClient, client]) {
        const stream = 'exact-no-stream-retry';
        const first = await target.appendToStream(stream, event, {
          streamState: NO_STREAM,
          deadline: 10000,
        });
        const retry = await target.appendToStream(stream, event, {
          streamState: NO_STREAM,
          deadline: 10000,
        });

        expect(retry.nextExpectedRevision).toBe(first.nextExpectedRevision);
        const events: string[] = [];

        for await (const { event: stored } of target.readStream(stream)) {
          if (stored) {
            events.push(stored.id);
          }
        }

        expect(events).toEqual([event.id]);
        await target.appendToStream('same-id-another-stream', event, {
          streamState: NO_STREAM,
          deadline: 3000,
        });
        const otherIds: string[] = [];

        for await (const { event: stored } of target.readStream(
          'same-id-another-stream',
        )) {
          if (stored) {
            otherIds.push(stored.id);
          }
        }

        expect(otherIds).toEqual([event.id]);
      }
    } finally {
      await referenceClient.dispose();
      await reference.stop();
    }
  });

  it('preserves positions across a wrong revision and an exact retry', async () => {
    const stream = 'mongo-append-position-regression';
    const event = jsonEvent({ type: 'first', data: {} });
    const first = await client.appendToStream(stream, event, {
      streamState: NO_STREAM,
    });

    await expect(
      client.appendToStream(
        stream,
        [
          jsonEvent({ type: 'rejected-one', data: {} }),
          jsonEvent({ type: 'rejected-two', data: {} }),
        ],
        { streamState: NO_STREAM },
      ),
    ).rejects.toBeInstanceOf(WrongExpectedVersionError);
    const retry = await client.appendToStream(stream, event, {
      streamState: NO_STREAM,
    });

    expect(retry.position).toEqual(first.position);
    expect(retry.nextExpectedRevision).toBe(first.nextExpectedRevision);
    const next = await client.appendToStream(
      stream,
      jsonEvent({ type: 'next', data: {} }),
      { streamState: 0n },
    );

    expect(next.position!.commit).toBe(first.position!.commit + 4n);
    expect(next.position!.prepare).toBe(next.position!.commit);
    const types: string[] = [];

    for await (const { event: stored } of client.readStream(stream)) {
      if (stored) {
        types.push(stored.type);
      }
    }

    expect(types).toEqual(['first', 'next']);
  });

  it('does not mistake separately appended events for one retried batch', async () => {
    const first = jsonEvent({ type: 'one', data: {} });
    const second = jsonEvent({ type: 'two', data: {} });
    const stream = 'retry-distinct-batches';

    await client.appendToStream(stream, first, { streamState: NO_STREAM });
    await client.appendToStream(stream, second);
    await expect(
      client.appendToStream(stream, [first, second], {
        streamState: NO_STREAM,
      }),
    ).rejects.toBeInstanceOf(WrongExpectedVersionError);
  });

  it('rejects a retry that reuses an event ID with different content', async () => {
    const original = jsonEvent({ type: 'original', data: { n: 1 } });

    await client.appendToStream('retry-changed-content', original, {
      streamState: NO_STREAM,
    });
    const changed = jsonEvent({
      id: original.id,
      type: 'original',
      data: { n: 2 },
    });

    await expect(
      client.appendToStream('retry-changed-content', changed, {
        streamState: NO_STREAM,
      }),
    ).rejects.toBeInstanceOf(WrongExpectedVersionError);
  });

  it('atomically appends, reads and rejects a stale expected revision', async () => {
    const stream = 'mongo-test';

    await client.appendToStream(
      stream,
      [
        jsonEvent({ type: 'one', data: { n: 1 } }),
        jsonEvent({ type: 'two', data: { n: 2 } }),
      ],
      { streamState: NO_STREAM },
    );
    const types: string[] = [];

    for await (const { event } of client.readStream(stream)) {
      if (event) {
        types.push(event.type);
      }
    }

    expect(types).toEqual(['one', 'two']);
    await expect(
      client.appendToStream(stream, jsonEvent({ type: 'stale', data: {} }), {
        streamState: NO_STREAM,
      }),
    ).rejects.toBeInstanceOf(WrongExpectedVersionError);
  });
}
