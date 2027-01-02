import { END, START, jsonEvent } from '@kurrent/kurrentdb-client';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { StreamsContractContext } from '../contract-test-context';

export function registerSubscriptionCursorContractSuite(
  context: StreamsContractContext,
  supportsRestart = true,
): void {
  describe('stream subscription cursors', () => {
    it.each([
      [0n, 1n],
      [1n, 2n],
    ] as const)(
      'resumes strictly after numeric revision %s',
      async (cursor, expected) => {
        const stream = `cursor-${randomUUID()}`;
        const client = context.backend().getClient();

        await client.appendToStream(
          stream,
          [0, 1, 2].map((n) => jsonEvent({ type: 'item', data: { n } })),
        );
        const read = client.readStream(stream, {
          fromRevision: cursor,
          maxCount: 1,
        });
        const readEvent = await read.next();

        expect(readEvent.value).toMatchObject({
          event: { revision: Number(cursor) },
        });
        const subscription = client.subscribeToStream(stream, {
          fromRevision: cursor,
        });

        try {
          const result = await subscription[Symbol.asyncIterator]().next();

          expect(result.value).toMatchObject({ event: { revision: expected } });
        } finally {
          await subscription.unsubscribe();
        }
      },
      20_000,
    );

    const restartTest = supportsRestart ? it : it.skip;

    restartTest(
      'resumes from a saved revision after server restart',
      async () => {
        const stream = `cursor-${randomUUID()}`;

        await context
          .backend()
          .getClient()
          .appendToStream(
            stream,
            [0, 1, 2].map((n) => jsonEvent({ type: 'item', data: { n } })),
          );
        await context.backend().restart();
        const subscription = context
          .backend()
          .getClient()
          .subscribeToStream(stream, { fromRevision: 1n });

        try {
          expect(
            (await subscription[Symbol.asyncIterator]().next()).value,
          ).toMatchObject({ event: { revision: 2n } });
        } finally {
          await subscription.unsubscribe();
        }
      },
      60_000,
    );

    it('resumes after the cursor while respecting maxCount retention', async () => {
      const stream = `cursor-${randomUUID()}`;
      const client = context.backend().getClient();

      await client.appendToStream(
        stream,
        [0, 1, 2, 3].map((n) => jsonEvent({ type: 'item', data: { n } })),
      );
      await client.setStreamMetadata(stream, { maxCount: 2 });

      for (const cursor of [0n, 2n]) {
        const subscription = client.subscribeToStream(stream, {
          fromRevision: cursor,
        });

        try {
          expect(
            (await subscription[Symbol.asyncIterator]().next()).value,
          ).toMatchObject({ event: { revision: cursor === 0n ? 2n : 3n } });
        } finally {
          await subscription.unsubscribe();
        }
      }
    }, 20_000);

    it('waits past a future numeric cursor before delivering', async () => {
      const stream = `cursor-${randomUUID()}`;
      const client = context.backend().getClient();

      await client.appendToStream(
        stream,
        jsonEvent({ type: 'item', data: { n: 0 } }),
      );
      const subscription = client.subscribeToStream(stream, {
        fromRevision: 3n,
      });

      try {
        await once(subscription, 'caughtUp');
        const next = subscription[Symbol.asyncIterator]().next();

        await client.appendToStream(
          stream,
          [1, 2, 3, 4].map((n) => jsonEvent({ type: 'item', data: { n } })),
        );
        expect((await next).value).toMatchObject({ event: { revision: 4n } });
      } finally {
        await subscription.unsubscribe();
      }
    }, 20_000);

    it('START includes revision zero and END delivers only future events', async () => {
      const stream = `cursor-${randomUUID()}`;
      const client = context.backend().getClient();

      await client.appendToStream(
        stream,
        jsonEvent({ type: 'item', data: { n: 0 } }),
      );
      const start = client.subscribeToStream(stream, { fromRevision: START });

      try {
        expect(
          (await start[Symbol.asyncIterator]().next()).value,
        ).toMatchObject({
          event: { revision: 0n },
        });
      } finally {
        await start.unsubscribe();
      }

      const end = client.subscribeToStream(stream, { fromRevision: END });

      try {
        await once(end, 'caughtUp');
        await client.appendToStream(
          stream,
          jsonEvent({ type: 'item', data: { n: 1 } }),
        );
        expect((await end[Symbol.asyncIterator]().next()).value).toMatchObject({
          event: { revision: 1n },
        });
      } finally {
        await end.unsubscribe();
      }
    }, 20_000);
  });
}
