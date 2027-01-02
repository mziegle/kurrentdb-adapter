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
import { Collection, Document, Long, MongoClient } from 'mongodb';

export function runMongoStreamStateCases(
  getClient: () => KurrentDBClient,
): void {
  let client: KurrentDBClient;

  beforeAll(() => {
    client = getClient();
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
    // oxlint-disable-next-line typescript/unbound-method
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
    // oxlint-disable-next-line typescript/unbound-method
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

    await expect(read()).rejects.toThrow('UnavailableError');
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

    await expect(read()).rejects.toThrow('UnavailableError');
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
