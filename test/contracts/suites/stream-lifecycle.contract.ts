import {
  START,
  NO_STREAM,
  StreamDeletedError,
  jsonEvent,
} from '@kurrent/kurrentdb-client';
import { once } from 'node:events';
import { StreamsContractContext } from '../contract-test-context';

export function registerStreamLifecycleContractSuite(
  context: StreamsContractContext,
): void {
  describe('Retention and stream lifecycle', () => {
    it('applies metadata maxCount without removing events from $all', async () => {
      const client = context.backend().getClient();
      const stream = context.createStreamName('retention-count');

      await client.appendToStream(stream, [
        jsonEvent({ type: 'count-one', data: {} }),
        jsonEvent({ type: 'count-two', data: {} }),
        jsonEvent({ type: 'count-three', data: {} }),
      ]);
      await client.setStreamMetadata(stream, { maxCount: 2 });
      expect((await client.getStreamMetadata(stream)).metadata?.maxCount).toBe(
        2,
      );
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
      const client = context.backend().getClient();
      const stream = context.createStreamName('retention-policy');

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
      await client.appendToStream(
        stream,
        jsonEvent({ type: 'fresh', data: {} }),
      );
      expect(await read()).toEqual(['fresh']);
      const all: string[] = [];

      for await (const { event } of client.readAll({ fromPosition: START })) {
        if (event?.streamId === stream) {
          all.push(event.type);
        }
      }

      expect(all).toEqual(['old-one', 'old-two', 'old-three', 'fresh']);
    });

    it('soft deletes and recreates a stream without exposing old events', async () => {
      const client = context.backend().getClient();
      const stream = context.createStreamName('soft-delete');

      await client.appendToStream(stream, jsonEvent({ type: 'old', data: {} }));
      await client.deleteStream(stream);
      await client.appendToStream(
        stream,
        jsonEvent({ type: 'new', data: {} }),
        {
          streamState: NO_STREAM,
        },
      );
      await context.backend().awaitRecreation?.(stream);
      const types: string[] = [];

      for await (const { event } of client.readStream(stream)) {
        if (event) {
          types.push(event.type);
        }
      }

      expect(types).toEqual(['new']);
    });

    it('does not replay deleted events when subscribing before recreation', async () => {
      const client = context.backend().getClient();
      const stream = context.createStreamName('subscribe-while-deleted');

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
        await client.appendToStream(
          stream,
          jsonEvent({ type: 'new', data: {} }),
        );
        expect((await next).value).toMatchObject({ event: { type: 'new' } });
      } finally {
        await subscription.unsubscribe();
      }
    });

    it('starts a recreated stream subscription at its visible events', async () => {
      const client = context.backend().getClient();
      const stream = context.createStreamName('recreated-subscription');

      await client.appendToStream(stream, jsonEvent({ type: 'old', data: {} }));
      await client.deleteStream(stream);
      await client.appendToStream(stream, jsonEvent({ type: 'new', data: {} }));
      await context.backend().awaitRecreation?.(stream);
      const subscription = client.subscribeToStream(stream, {
        fromRevision: START,
      });

      try {
        const result = await subscription[Symbol.asyncIterator]().next();

        expect(result.value).toMatchObject({ event: { type: 'new' } });
      } finally {
        await subscription.unsubscribe();
      }
    }, 20_000);

    it('tombstones a stream and rejects subsequent appends', async () => {
      const client = context.backend().getClient();
      const stream = context.createStreamName('tombstone');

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
  });
}
