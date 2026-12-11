import { INestMicroservice } from '@nestjs/common';
import {
  ANY,
  NO_STREAM,
  KurrentDBClient,
  jsonEvent,
  StreamDeletedError,
  UnknownError,
  WrongExpectedVersionError,
} from '@kurrent/kurrentdb-client';
import { MongoClient } from 'mongodb';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { SerialAdmission } from '../serial-admission';
import { Batch } from '../../src/mongodb/group-commit';
import { requestSize } from '../../src/mongodb/request-size';

export type StartGroupApp = (
  enabled: boolean,
  database?: string,
  shared?: boolean,
) => Promise<{
  app: INestMicroservice;
  client: KurrentDBClient;
  mongo: MongoClient;
  shutdownShared: () => Promise<void>;
  port: number;
}>;

export function runGroupAppConcurrencyCases(start: StartGroupApp): void {
  it('orders grouped and ordinary writes across application instances', async () => {
    const first = await start(true, 'group_mixed');
    const second = await start(false, 'group_mixed');

    try {
      const grouped = await Promise.all(
        ['mixed-a', 'mixed-b'].map((stream) =>
          first.client.appendToStream(
            stream,
            jsonEvent({ type: 'group', data: {} }),
            { streamState: ANY },
          ),
        ),
      );
      const ordinary = await second.client.appendToStream(
        'mixed-c',
        jsonEvent({ type: 'ordinary', data: {} }),
        { streamState: ANY },
      );
      const later = await first.client.appendToStream(
        'mixed-d',
        jsonEvent({ type: 'later', data: {} }),
        { streamState: ANY },
      );
      const positions = [...grouped, ordinary, later]
        .map((result) => result.position!.commit)
        .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));

      expect(new Set(positions).size).toBe(4);
      expect(ordinary.position!.commit).toBeGreaterThan(
        grouped[0].position!.commit,
      );
      expect(ordinary.position!.commit).toBeGreaterThan(
        grouped[1].position!.commit,
      );
      expect(later.position!.commit).toBe(ordinary.position!.commit + 1n);
    } finally {
      await first.client.dispose();
      await second.client.dispose();
      await first.app.close();
      await second.app.close();
    }
  });

  it.each(['parallel', 'serial'] as const)(
    'reconciles %s grouped and ordinary instance writes and $all delivery',
    async (mode) => {
      const database = `group_concurrent_${mode}`;
      const first = await start(true, database);
      const second = await start(false, database);
      const admission = new SerialAdmission(3);

      try {
        const attempts: {
          stream: string;
          id: string;
          result: PromiseSettledResult<unknown>;
        }[] = [];
        const latencies: number[] = [];
        const started = performance.now();

        for (let round = 0; round < 20; round++) {
          const writes = [0, 1, 2].map((index) => {
            const stream = `concurrent-${round}-${index}`;
            const event = jsonEvent({
              type: 'concurrent',
              data: { round, index },
            });
            const client = index === 2 ? second.client : first.client;
            const append = () =>
              client.appendToStream(stream, event, {
                streamState: index === 2 ? NO_STREAM : ANY,
                deadline: 5000,
              });
            const submitted = performance.now();
            const promise =
              mode === 'serial' ? admission.run(append) : append();

            return {
              stream,
              event,
              promise: promise.finally(() =>
                latencies.push(performance.now() - submitted),
              ),
            };
          });
          const results = await Promise.allSettled(
            writes.map((write) => write.promise),
          );

          writes.forEach((write, index) =>
            attempts.push({
              stream: write.stream,
              id: write.event.id,
              result: results[index],
            }),
          );
        }

        const elapsed = (performance.now() - started) / 1000;

        expect(attempts).toHaveLength(60);
        const persisted: { id: string; stream: string; position: bigint }[] =
          [];

        for await (const { event } of second.client.readAll()) {
          if (event?.type === 'concurrent') {
            persisted.push({
              id: event.id,
              stream: event.streamId,
              position: event.position.commit,
            });
          }
        }

        expect(new Set(persisted.map((event) => event.id)).size).toBe(
          persisted.length,
        );

        for (const attempt of attempts) {
          const matches = persisted.filter((event) => event.id === attempt.id);

          expect(matches.length).toBeLessThanOrEqual(1);

          if (attempt.result.status === 'fulfilled') {
            expect(matches).toHaveLength(1);
          } else {
            expect(attempt.result.reason).toBeInstanceOf(UnknownError);
          }

          if (matches.length) {
            expect(matches[0].stream).toBe(attempt.stream);
          }
        }

        for (let i = 1; i < persisted.length; i++) {
          expect(persisted[i].position).toBe(persisted[i - 1].position + 1n);
        }

        const subscription = second.client.subscribeToAll();

        try {
          const iterator = subscription[Symbol.asyncIterator]();
          const delivered: string[] = [];

          for (let i = 0; i < persisted.length; i++) {
            const next = await Promise.race([
              iterator.next(),
              new Promise<never>((_, reject) =>
                setTimeout(
                  () => reject(new Error('subscription timed out')),
                  5000,
                ).unref(),
              ),
            ]);

            if (next.done) {
              throw new Error('subscription ended early');
            }

            if (next.value.event) {
              delivered.push(next.value.event.id);
            }
          }

          expect(delivered).toEqual(persisted.map((event) => event.id));
        } finally {
          await subscription.unsubscribe();
        }

        const failures = attempts.filter(
          (attempt) => attempt.result.status === 'rejected',
        ).length;

        expect(
          persisted.every((event) => attempts.some((a) => a.id === event.id)),
        ).toBe(true);
        latencies.sort((a, b) => a - b);
        console.log(
          `latency ${mode}: p95=${latencies[Math.ceil(latencies.length * 0.95) - 1].toFixed(3)}ms; samples=${latencies.length}`,
        );
        console.log(
          `mixed ${mode}: ${failures}/${attempts.length} unknown; ${persisted.length} persisted; ${elapsed.toFixed(3)}s; ${(attempts.length / elapsed).toFixed(1)} attempted/s; ${((attempts.length - failures) / elapsed).toFixed(1)} successful/s (driver transaction retries enabled)`,
        );
      } finally {
        await first.client.dispose();
        await second.client.dispose();
        await first.app.close();
        await second.app.close();
      }
    },
  );

  it.each(['parallel', 'serial', 'shared'] as const)(
    'reconciles single-instance mixed mutations with %s admission',
    async (mode) => {
      const { app, client, shutdownShared } = await start(
        true,
        `single_mixed_${mode}`,
        mode === 'shared',
      );
      const borrow = jest.spyOn(Batch.prototype, 'borrow');
      const admission = new SerialAdmission(8);
      const counts: Record<string, Record<string, number>> = {};
      const attempted = new Map<string, { stream: string; outcome: string }>();

      try {
        for (let round = 0; round < 10; round++) {
          const soft = `soft-${round}`;
          const hard = `hard-${round}`;

          for (const stream of [soft, hard]) {
            await client.appendToStream(
              stream,
              jsonEvent({ type: 'seed', data: {} }),
              {
                streamState: NO_STREAM,
              },
            );
          }

          const writes = [0, 1, 2].map((index) => ({
            stream: `single-${round}-${index}`,
            event: jsonEvent({ type: 'single-mixed', data: { round, index } }),
            index,
          }));
          const actions: { kind: string; run: () => Promise<unknown> }[] = [
            ...writes.map((write) => ({
              kind: write.index === 2 ? 'ordinary' : 'grouped',
              run: () =>
                client.appendToStream(write.stream, write.event, {
                  streamState: write.index === 2 ? NO_STREAM : ANY,
                  deadline: 5000,
                }),
            })),
            { kind: 'delete', run: () => client.deleteStream(soft) },
            { kind: 'tombstone', run: () => client.tombstoneStream(hard) },
          ];
          const results = await Promise.allSettled(
            actions.map(({ run }) =>
              mode === 'serial' ? admission.run(run) : run(),
            ),
          );

          results.forEach((result, index) => {
            const kind = actions[index].kind;
            const outcome =
              result.status === 'fulfilled'
                ? 'success'
                : result.reason instanceof UnknownError
                  ? 'unknown'
                  : 'other';

            counts[kind] ??= { success: 0, unknown: 0, other: 0 };
            counts[kind][outcome]++;

            if (index < writes.length) {
              attempted.set(writes[index].event.id, {
                stream: writes[index].stream,
                outcome,
              });
            }
          });

          if (results[3].status === 'fulfilled') {
            const replacement = jsonEvent({ type: 'replacement', data: {} });

            await client.appendToStream(soft, replacement, {
              streamState: ANY,
            });
            const visible: string[] = [];

            for await (const { event } of client.readStream(soft)) {
              if (event) {
                visible.push(event.id);
              }
            }

            expect(visible).toEqual([replacement.id]);
          }

          if (results[4].status === 'fulfilled') {
            await expect(
              client.appendToStream(
                hard,
                jsonEvent({ type: 'forbidden', data: {} }),
                {
                  streamState: ANY,
                  deadline: 5000,
                },
              ),
            ).rejects.toBeInstanceOf(StreamDeletedError);
          }
        }

        const seen = new Set<string>();
        let previousPosition: bigint | undefined;

        for await (const { event } of client.readAll()) {
          if (!event) {
            continue;
          }

          if (previousPosition !== undefined) {
            expect(event.position.commit).toBeGreaterThan(previousPosition);
          }

          previousPosition = event.position.commit;

          if (event.type !== 'single-mixed') {
            continue;
          }

          expect(seen.has(event.id)).toBe(false);
          seen.add(event.id);
          expect(attempted.get(event.id)?.stream).toBe(event.streamId);
        }

        for (const [id, attempt] of attempted) {
          if (attempt.outcome === 'success') {
            expect(seen.has(id)).toBe(true);
          }
        }

        const unknown = [...attempted].filter(
          ([, value]) => value.outcome === 'unknown',
        );
        const unknownPersisted = unknown.filter(([id]) => seen.has(id)).length;

        console.log(
          `single mixed ${mode}: ${JSON.stringify(counts)}; attempted IDs persisted=${seen.size}/${attempted.size}; unknown append IDs observed=${unknownPersisted}/${unknown.length}`,
        );

        if (mode === 'shared') {
          expect(borrow).toHaveBeenCalled();
        }

        if (mode === 'shared' || mode === 'parallel') {
          expect(counts).toEqual({
            grouped: { success: 20, unknown: 0, other: 0 },
            ordinary: { success: 10, unknown: 0, other: 0 },
            delete: { success: 10, unknown: 0, other: 0 },
            tombstone: { success: 10, unknown: 0, other: 0 },
          });
          expect(seen.size).toBe(30);
        }
      } finally {
        borrow.mockRestore();

        try {
          await client.dispose();
        } finally {
          try {
            await app.close();
          } finally {
            await shutdownShared();
          }
        }
      }
    },
  );

  it('observes delete and tombstone bypassing test-only append admission', async () => {
    const first = await start(true, 'group_mutation_bypass');
    const second = await start(false, 'group_mutation_bypass');
    const admission = new SerialAdmission(3);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });

    try {
      await second.client.appendToStream(
        'soft-target',
        jsonEvent({ type: 'seed', data: {} }),
        { streamState: NO_STREAM },
      );
      await second.client.appendToStream(
        'hard-target',
        jsonEvent({ type: 'seed', data: {} }),
        { streamState: NO_STREAM },
      );
      const blocked = admission.run(async () => {
        await gate;

        return first.client.appendToStream(
          'queued-target',
          jsonEvent({ type: 'queued', data: {} }),
          { streamState: ANY },
        );
      });
      const mutations = await Promise.allSettled([
        second.client.deleteStream('soft-target'),
        second.client.tombstoneStream('hard-target'),
      ]);

      release();
      const append = await blocked;
      const all: { type: string; position: bigint }[] = [];

      for await (const { event } of second.client.readAll()) {
        if (event) {
          all.push({ type: event.type, position: event.position.commit });
        }
      }

      for (let i = 1; i < all.length; i++) {
        expect(all[i].position).toBeGreaterThan(all[i - 1].position);
      }

      expect(all.filter((event) => event.type === 'queued')).toHaveLength(1);
      expect(append.success).toBe(true);
      expect(mutations.every((r) => r.status === 'fulfilled')).toBe(true);
      await expect(
        second.client.appendToStream(
          'hard-target',
          jsonEvent({ type: 'forbidden', data: {} }),
          { streamState: ANY },
        ),
      ).rejects.toBeInstanceOf(StreamDeletedError);
      console.log(
        `mutation bypass: delete=${mutations[0].status} tombstone=${mutations[1].status}; both completed before admission released; $all positions=${all.map((e) => `${e.type}:${e.position}`).join(',')}`,
      );
    } finally {
      release();
      await first.client.dispose();
      await second.client.dispose();
      await first.app.close();
      await second.app.close();
    }
  });

  it('reconciles a grouped append racing an exact-revision append on the same stream', async () => {
    const first = await start(true, 'group_expected_conflicts');
    const second = await start(false, 'group_expected_conflicts');

    try {
      for (let round = 0; round < 10; round++) {
        const stream = `expected-race-${round}`;
        const seed = jsonEvent({ type: 'seed', data: {} });

        await second.client.appendToStream(stream, seed, {
          streamState: NO_STREAM,
        });
        const grouped = jsonEvent({ type: 'grouped', data: {} });
        const exact = jsonEvent({ type: 'exact', data: {} });
        const results = await Promise.allSettled([
          first.client.appendToStream(stream, grouped, {
            streamState: ANY,
            deadline: 5000,
          }),
          second.client.appendToStream(stream, exact, {
            streamState: 0n,
            deadline: 5000,
          }),
        ]);
        const events: { id: string; revision: bigint }[] = [];

        for await (const { event } of second.client.readStream(stream)) {
          if (event) {
            events.push({ id: event.id, revision: BigInt(event.revision) });
          }
        }

        expect(events[0]).toEqual({ id: seed.id, revision: 0n });
        expect(new Set(events.map((event) => event.id)).size).toBe(
          events.length,
        );
        expect(events.map((event) => event.revision)).toEqual(
          events.map((_, index) => BigInt(index)),
        );

        for (const [index, event] of [grouped, exact].entries()) {
          const matches = events.filter((entry) => entry.id === event.id);

          expect(matches.length).toBeLessThanOrEqual(1);

          if (results[index].status === 'fulfilled') {
            expect(matches).toHaveLength(1);
          }
        }

        expect(
          events.every((event) =>
            [seed.id, grouped.id, exact.id].includes(event.id),
          ),
        ).toBe(true);

        if (events.length > 1) {
          await expect(
            second.client.appendToStream(
              stream,
              jsonEvent({ type: 'stale', data: {} }),
              { streamState: 0n, deadline: 5000 },
            ),
          ).rejects.toBeInstanceOf(WrongExpectedVersionError);
        }
      }
    } finally {
      await first.client.dispose();
      await second.client.dispose();
      await first.app.close();
      await second.app.close();
    }
  });

  it('rejects oversized eligible work without affecting its peer', async () => {
    const { app, client } = await start(true);

    try {
      const results = await Promise.allSettled([
        client.appendToStream(
          'actual-oversized',
          jsonEvent({
            type: 'oversized',
            data: { payload: 'x'.repeat(1100000) },
          }),
          { streamState: ANY, deadline: 3000 },
        ),
        client.appendToStream(
          'actual-capacity-peer',
          jsonEvent({ type: 'peer', data: {} }),
          { streamState: ANY, deadline: 3000 },
        ),
      ]);

      expect(results[0].status).toBe('rejected');

      if (results[0].status !== 'rejected') {
        throw new Error('expected capacity error');
      }

      expect(results[0].reason).toBeInstanceOf(UnknownError);
      expect(results[1].status).toBe('fulfilled');
    } finally {
      await client.dispose();
      await app.close();
    }
  });

  // Two real decoded requests exercise per-request charges, not allocator sharing
  // across sessions or saturation of the aggregate queue budget.
  it('charges decoded payload backing for grouped writes from separate client sessions', async () => {
    const { app, client, port } = await start(true, 'group_decoded_budget');
    const backend = app.get<MongoEventStoreService>(EVENT_STORE_BACKEND);
    const second = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;
    const append = jest.spyOn(backend, 'append');
    const enqueue = jest.spyOn(backend['groupDispatcher']!, 'enqueue');

    try {
      const events = [0, 1].map((i) =>
        jsonEvent({ type: 'budget', data: { i, payload: 'x'.repeat(16000) } }),
      );
      const results = await Promise.all(
        events.map((event, i) =>
          (i === 0 ? client : second).appendToStream(`budget-${i}`, event, {
            streamState: ANY,
            deadline: 5000,
          }),
        ),
      );

      expect(results.every((result) => result.success)).toBe(true);
      expect(append).toHaveBeenCalledTimes(2);
      expect(enqueue).toHaveBeenCalledTimes(2);

      for (const [index, [messages]] of append.mock.calls.entries()) {
        const data = messages.find((message) => message.proposedMessage)
          ?.proposedMessage?.data;

        expect(data).toBeInstanceOf(Uint8Array);
        expect(data!.byteLength).toBeGreaterThan(16000);
        expect(data!.buffer.byteLength).toBeGreaterThan(data!.byteLength);
        expect(enqueue.mock.calls[index][2]).toBeGreaterThanOrEqual(
          data!.buffer.byteLength,
        );
        expect(enqueue.mock.calls[index][2]).toBe(
          requestSize(messages, 1024 * 1024, true),
        );
        expect(enqueue.mock.calls[index][2]).toBeGreaterThanOrEqual(
          requestSize(messages, 1024 * 1024),
        );
      }
    } finally {
      enqueue.mockRestore();
      append.mockRestore();
      await second.dispose();
      await client.dispose();
      await app.close();
    }
  });

  // Group-disabled mode has no shared Mongo admission permit: observe the batch
  // session's retained completion, not process-wide transaction serialization.
}
