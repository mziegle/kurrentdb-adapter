import { START, binaryEvent, jsonEvent } from '@kurrent/kurrentdb-client';
import { randomUUID } from 'node:crypto';
import { setupMongoDBBackend } from './mongodb-backend';
import { ScavengeCapableBackend } from '../contracts/contract-test-context';

describe('MongoDB subscriptions with link events', () => {
  let backend: ScavengeCapableBackend;

  beforeAll(async () => {
    backend = await setupMongoDBBackend();
  }, 120_000);
  afterAll(async () => {
    await backend?.dispose();
  });

  it('rejects link events when link resolution is requested', async () => {
    const stream = `link-sub-${randomUUID()}`;
    const client = backend.getClient();

    await client.appendToStream(stream, [
      jsonEvent({ type: 'item', data: {} }),
      binaryLink('0@some-target'),
    ]);
    const subscription = client.subscribeToStream(stream, {
      fromRevision: START,
      resolveLinkTos: true,
    });
    const types: string[] = [];

    await expect(
      (async () => {
        try {
          for await (const { event } of subscription) {
            if (event) {
              types.push(event.type);
            }
          }
        } finally {
          await subscription.unsubscribe();
        }
      })(),
    ).rejects.toThrow();
    expect(types).toEqual(['item']);
  }, 20_000);
});

function binaryLink(target: string) {
  return binaryEvent({ type: '$>', data: Buffer.from(target) });
}
