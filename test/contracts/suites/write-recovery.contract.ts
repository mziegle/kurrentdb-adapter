import { randomUUID } from 'node:crypto';
import {
  jsonEvent,
  NO_STREAM,
  WrongExpectedVersionError,
} from '@kurrent/kurrentdb-client';
import type { setupWriteProcesses } from '../write-processes';

type Fixture = Awaited<ReturnType<typeof setupWriteProcesses>>;

export function registerWriteRecovery(
  name: string,
  setup: () => Promise<Fixture>,
) {
  describe(`Write recovery: ${name}`, () => {
    let fixture: Fixture;

    beforeAll(async () => {
      fixture = await setup();
      // Prime the global counter outside the test streams; do not race its initial upsert.
      await fixture.client.appendToStream(
        `warm-${randomUUID()}`,
        jsonEvent({ type: 'warm', data: {} }),
      );
    });
    afterAll(async () => {
      await fixture?.dispose();
    });

    async function start(mode: string) {
      const stream = `recovery-${randomUUID()}`;
      const seed = jsonEvent({ type: 'seed', data: { amount: 1 } });
      const initial: unknown[] = [];

      if (mode === 'revision 0') {
        const result = await fixture.client.appendToStream(stream, seed, {
          streamState: NO_STREAM,
        });

        initial.push({
          id: seed.id,
          revision: 0n,
          data: { amount: 1 },
          position: result.position,
        });
      }

      return {
        stream,
        initial,
        revision: BigInt(initial.length),
        state: mode === 'revision 0' ? 0n : NO_STREAM,
      } as const;
    }

    async function read(stream: string) {
      const rows: Array<{
        id: string;
        data: unknown;
        revision: bigint;
        position: unknown;
      }> = [];

      for await (const { event } of fixture.client.readStream(stream, {
        maxCount: 4,
      })) {
        if (!event) {
          throw new Error('Empty event');
        }

        rows.push({
          id: event.id,
          revision: BigInt(event.revision),
          position: event.position,
          data: event.data,
        });
      }

      expect(await fixture.stored(stream)).toEqual(rows);

      return rows;
    }

    for (const mode of ['NO_STREAM', 'revision 0']) {
      describe(mode, () => {
        it.each([0, 1])(
          'commits only writer %i while its peer contends',
          async (winner) => {
            const { stream, initial, revision } = await start(mode);
            const events = [100, 200].map((amount) => ({
              id: randomUUID(),
              data: { amount },
            }));
            const { win, lose } = await fixture.race(
              stream,
              events,
              winner,
              mode,
            );

            expect(lose.error?.wrongExpectedVersion).toBe(true);
            expect(lose.value).toBeUndefined();
            expect(win.error).toBeUndefined();
            expect(win.value?.nextExpectedRevision).toBe(String(revision));
            const { commit, prepare } = win.value!.position;

            expect(await read(stream)).toEqual([
              ...initial,
              {
                ...events[winner],
                revision,
                position: { commit: BigInt(commit), prepare: BigInt(prepare) },
              },
            ]);
          },
        );

        it.each([100, 1000])(
          'preserves the original after ACK loss and same-ID retry with amount %i',
          async (amount) => {
            const { stream, initial, revision, state } = await start(mode);
            const original = { id: randomUUID(), data: { amount: 100 } };
            const lost = await fixture.loseReply(stream, original, mode);

            expect(lost.value).toBeUndefined();
            expect(lost.error?.wrongExpectedVersion).toBe(false);
            expect(lost.error?.errorType).toBe('UnavailableError');
            const before = await read(stream);

            expect(before).toEqual([
              ...initial,
              {
                ...original,
                revision,
                position: before.at(-1)!.position,
              },
            ]);
            const retry = fixture.client.appendToStream(
              stream,
              jsonEvent({
                id: original.id,
                type: 'candidate',
                data: { amount },
              }),
              { streamState: state },
            );
            const [reply] = await Promise.allSettled([retry]);

            if (name === 'postgres') {
              const compact = original.id.replaceAll('-', '');
              const replay = (id: string) =>
                fixture.client.appendToStream(
                  stream,
                  jsonEvent({ id, type: 'candidate', data: original.data }),
                  { streamState: state },
                );

              for (const id of [compact, `{${original.id.toUpperCase()}}`]) {
                await expect(replay(id)).resolves.toMatchObject({
                  nextExpectedRevision: revision,
                  position: before.at(-1)!.position,
                });
              }

              await expect(replay(`-${compact}`)).rejects.toBeInstanceOf(
                WrongExpectedVersionError,
              );
            }

            await expect(
              fixture.client.appendToStream(
                stream,
                jsonEvent({ type: 'candidate', data: original.data }),
                { streamState: state },
              ),
            ).rejects.toBeInstanceOf(WrongExpectedVersionError);
            expect(await read(stream)).toEqual(before);

            expect(reply).toMatchObject({
              status: 'fulfilled',
              value: {
                nextExpectedRevision: revision,
                position: before.at(-1)!.position,
              },
            });
          },
        );
      });
    }
  });
}
