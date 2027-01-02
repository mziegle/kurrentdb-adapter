import { randomUUID } from 'node:crypto';
import { jsonEvent, START } from '@kurrent/kurrentdb-client';
import { setupAdapterBackend } from './contracts/adapter-backend';
import { setupMongoDBBackend } from './mongodb/mongodb-backend';
import { mongoSnapshot, postgresSnapshot } from './contracts/scavenge-race';

jest.setTimeout(90000);

for (const [name, setup, overlap] of [
  ['postgres', setupAdapterBackend, postgresSnapshot],
  [
    'mongodb',
    () => setupMongoDBBackend({ unsafeScavenge: true }),
    mongoSnapshot,
  ],
] as const) {
  describe(`Scavenge concurrency: ${name}`, () => {
    it('serializes a concurrent metadata update against a scavenge snapshot', async () => {
      const backend = await setup();

      try {
        const stream = `policy-${randomUUID()}`;
        const client = backend.getClient();
        const events = ['one', 'two'].map((type) =>
          jsonEvent({ type, data: {} }),
        );

        await client.appendToStream(stream, events);
        await overlap(backend, stream, () =>
          client.setStreamMetadata(stream, { maxCount: 1 }),
        );
        expect(
          (await client.getStreamMetadata(stream)).metadata?.maxCount,
        ).toBe(1);
        const history: Array<{ id: string; type: string }> = [];

        for await (const { event } of client.readAll({ fromPosition: START })) {
          if (event?.streamId === stream) {
            history.push({ id: event.id, type: event.type });
          }
        }

        expect(history).toEqual([
          { id: events[0].id, type: 'one' },
          { id: events[1].id, type: 'two' },
        ]);
        const visible = [] as string[];

        for await (const { event } of client.readStream(stream)) {
          if (event) {
            visible.push(event.id);
          }
        }

        expect(visible).toEqual([events[1].id]);
      } finally {
        await backend.dispose();
      }
    });
  });
}
