import {
  START,
  eventTypeFilter,
  jsonEvent,
  streamNameFilter,
} from '@kurrent/kurrentdb-client';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { StreamsContractContext } from '../contract-test-context';
type ObservedEvent = { event?: { type: string; streamId: string } };

export function registerAllFilterContractSuite(
  context: StreamsContractContext,
): void {
  describe('$all filters', () => {
    async function collect(
      subscription: AsyncIterable<ObservedEvent> & {
        unsubscribe(): Promise<void>;
      },
      count: number,
    ): Promise<string[]> {
      const seen: string[] = [];

      try {
        for await (const { event } of subscription) {
          if (!event) {
            continue;
          }

          seen.push(`${event.streamId}:${event.type}`);

          if (seen.length === count) {
            break;
          }
        }
      } finally {
        await subscription.unsubscribe();
      }

      return seen;
    }

    it('delivers events for a stream name regex subscription', async () => {
      const client = context.backend().getClient();
      const id = randomUUID();
      const wanted = `regex-wanted-${id}`;

      await client.appendToStream(
        `regex-other-${id}`,
        jsonEvent({ type: 'ignored', data: {} }),
      );
      await client.appendToStream(wanted, [
        jsonEvent({ type: 'first', data: {} }),
        jsonEvent({ type: 'second', data: {} }),
      ]);
      const subscription = client.subscribeToAll({
        fromPosition: START,
        filter: streamNameFilter({ regex: `^regex-wanted-${id}$` }),
      });

      expect(await collect(subscription, 2)).toEqual([
        `${wanted}:first`,
        `${wanted}:second`,
      ]);
    }, 30_000);

    it('delivers events for an event type regex subscription', async () => {
      const client = context.backend().getClient();
      const id = randomUUID();
      const stream = `regex-type-${id}`;

      await client.appendToStream(stream, [
        jsonEvent({ type: 'noise', data: {} }),
        jsonEvent({ type: `Wanted-${id}-a`, data: {} }),
        jsonEvent({ type: `Wanted-${id}-b`, data: {} }),
      ]);
      const subscription = client.subscribeToAll({
        fromPosition: START,
        filter: eventTypeFilter({ regex: `^Wanted-${id}-` }),
      });

      expect(await collect(subscription, 2)).toEqual([
        `${stream}:Wanted-${id}-a`,
        `${stream}:Wanted-${id}-b`,
      ]);
    }, 30_000);

    it('applies regex filters to $all reads', async () => {
      const client = context.backend().getClient();
      const id = randomUUID();
      const stream = `regex-read-${id}`;

      await client.appendToStream(stream, [
        jsonEvent({ type: 'read-a', data: {} }),
        jsonEvent({ type: 'read-b', data: {} }),
      ]);
      const types: string[] = [];

      for await (const { event } of client.readAll({
        fromPosition: START,
        maxCount: 1000,
        filter: streamNameFilter({ regex: `^${stream}$` }),
      })) {
        if (event) {
          types.push(event.type);
        }
      }

      expect(types).toEqual(['read-a', 'read-b']);
    }, 30_000);

    it('filters $all reads by stream prefix', async () => {
      const client = context.backend().getClient();
      const id = randomUUID();

      await client.appendToStream(
        `${id}-filtered-match-a`,
        jsonEvent({ type: 'wanted', data: {} }),
      );
      await client.appendToStream(
        `${id}-filtered-other`,
        jsonEvent({ type: 'unwanted', data: {} }),
      );
      const types: string[] = [];

      for await (const { event } of client.readAll({
        fromPosition: START,
        filter: streamNameFilter({ prefixes: [`${id}-filtered-match-`] }),
      })) {
        if (event) {
          types.push(event.type);
        }
      }

      expect(types).toEqual(['wanted']);
    });

    it('filters $all subscription history and live events', async () => {
      const client = context.backend().getClient();
      const id = randomUUID();

      await client.appendToStream(
        `${id}-sub-match-one`,
        jsonEvent({ type: 'sub-history', data: {} }),
      );
      const subscription = client.subscribeToAll({
        fromPosition: START,
        filter: streamNameFilter({ prefixes: [`${id}-sub-match-`] }),
      });
      const caughtUp = once(subscription, 'caughtUp');

      try {
        const iterator = subscription[Symbol.asyncIterator]() as AsyncIterator<
          {
            event?: { type: string };
          },
          void
        >;

        expect((await iterator.next()).value?.event?.type).toBe('sub-history');
        await caughtUp;
        await client.appendToStream(
          `${id}-sub-ignore`,
          jsonEvent({ type: 'ignored', data: {} }),
        );
        await client.appendToStream(
          `${id}-sub-match-two`,
          jsonEvent({ type: 'sub-live', data: {} }),
        );
        expect((await iterator.next()).value?.event?.type).toBe('sub-live');
      } finally {
        await subscription.unsubscribe();
      }
    });
  });
}
