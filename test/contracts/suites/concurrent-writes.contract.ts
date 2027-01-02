import {
  jsonEvent,
  NO_STREAM,
  WrongExpectedVersionError,
} from '@kurrent/kurrentdb-client';
import { StreamsContractContext } from '../contract-test-context';

export function registerConcurrentWrites(context: StreamsContractContext) {
  describe('Concurrent writes', () => {
    it('serializes competing metadata writes with the same expected revision', async () => {
      const client = context.backend().getClient();
      const stream = context.createStreamName('retention-race');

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

    it.each(['delete', 'tombstone'] as const)(
      'serializes %s against an append with the same expected revision',
      async (operation) => {
        const client = context.backend().getClient();

        for (let n = 0; n < 4; n++) {
          const stream = context.createStreamName(`race-${operation}-${n}`);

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
      const client = context.backend().getClient();
      const stream = context.createStreamName('race');
      const results = await Promise.allSettled(
        Array.from({ length: 8 }, (_, n) =>
          client.appendToStream(
            stream,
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

      for (const result of results) {
        if (result.status === 'rejected') {
          expect(result.reason).toBeInstanceOf(WrongExpectedVersionError);
        }
      }

      const winner = results.findIndex(
        (result) => result.status === 'fulfilled',
      );

      expect(await context.readStreamEvents(stream)).toEqual([
        { type: 'race', data: { n: winner } },
      ]);
    });
  });
}
