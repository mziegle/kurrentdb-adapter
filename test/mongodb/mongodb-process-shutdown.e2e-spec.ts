import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import {
  KurrentDBClient,
  AllStreamResolvedEvent,
  jsonEvent,
  NO_STREAM,
  START,
  streamNameFilter,
} from '@kurrent/kurrentdb-client';
import { getFreePort } from '../util/get-free-port';
import { startMongoElectionFixture } from './mongodb-election-fixture';

async function within<T>(
  operation: Promise<T>,
  label: string,
  milliseconds = 20_000,
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;

  try {
    return await Promise.race([
      operation,
      new Promise<never>((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(`Timed out waiting for ${label}`)),
          milliseconds,
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function readStreamIds(client: KurrentDBClient): Promise<string[]> {
  const ids: string[] = [];

  for await (const { event } of client.readStream('shutdown')) {
    if (event) {
      ids.push(event.id);
    }
  }

  return ids;
}

function trackSubscription(
  subscription: ReturnType<KurrentDBClient['subscribeToAll']>,
): () => void {
  const errors: unknown[] = [];
  let ended = false;

  const end = () => {
    ended = true;
  };

  subscription.on('error', (error: unknown) => errors.push(error));
  subscription.once('end', end);
  subscription.once('close', end);

  return () => {
    expect(errors).toEqual([]);
    expect(ended).toBe(false);
    expect(subscription.destroyed).toBe(false);
  };
}

describe('standalone MongoDB adapter shutdown after election', () => {
  jest.setTimeout(180_000);
  const root = join(__dirname, '../..');
  let replicaSet: Awaited<ReturnType<typeof startMongoElectionFixture>>;

  beforeAll(async () => {
    // Exercise the compiled standalone entry point, not just Nest hooks.
    const build = spawnSync(
      process.execPath,
      ['node_modules/@nestjs/cli/bin/nest.js', 'build'],
      { cwd: root, encoding: 'utf8', timeout: 60_000 },
    );

    if (build.status !== 0) {
      throw new Error(`Adapter build failed: ${build.stdout}${build.stderr}`, {
        cause: build.error,
      });
    }

    replicaSet = await startMongoElectionFixture();
  });

  afterAll(async () => {
    await replicaSet?.stop();
  });

  it.each([false, true, 'unreachable', 'unreachable-resumed'] as const)(
    'exits on SIGTERM with an active subscription (resumed=%s)',
    async (resumed) => {
      const unreachable = typeof resumed === 'string';
      const port = await getFreePort();
      const internalPort = await getFreePort();
      let output = '';
      const server = spawn(process.execPath, ['dist/src/main.js'], {
        cwd: root,
        env: {
          ...process.env,
          EVENT_STORE_BACKEND: 'mongodb',
          MONGODB_URI: replicaSet.uri,
          MONGODB_DATABASE: `process_shutdown_${String(resumed)}`,
          MONGODB_EXPERIMENTAL_GROUP_COMMIT: 'false',
          MONGODB_UNSAFE_ENABLE_SCAVENGE: 'false',
          GRPC_URL: `127.0.0.1:${port}`,
          INTERNAL_GRPC_URL: `127.0.0.1:${internalPort}`,
        },
        stdio: ['ignore', 'pipe', 'pipe'],
      });

      const capture = (chunk: Buffer) => {
        output = (output + chunk.toString()).slice(-16384);
      };

      server.stdout.on('data', capture);
      server.stderr.on('data', capture);
      const exited = new Promise<{
        code: number | null;
        signal: NodeJS.Signals | null;
      }>((resolve, reject) => {
        server.once('error', reject);
        // close follows exit and confirms both output pipes have drained.
        server.once('close', (code, signal) => resolve({ code, signal }));
      });
      let client: KurrentDBClient | undefined;
      let subscription:
        | ReturnType<KurrentDBClient['subscribeToAll']>
        | undefined;
      let paused: number | undefined;

      try {
        const startupDeadline = Date.now() + 30_000;

        while (!output.includes('Probe proxy listening')) {
          const exitedEarly =
            server.exitCode !== null || server.signalCode !== null;

          if (exitedEarly || Date.now() >= startupDeadline) {
            throw new Error(`Standalone startup failed: ${output}`);
          }

          await delay(50);
        }

        client = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;
        const seed = jsonEvent({ type: 'shutdown-seed', data: {} });

        await client.appendToStream('shutdown', seed, {
          streamState: NO_STREAM,
          deadline: 20_000,
        });
        subscription = client.subscribeToAll({
          fromPosition: START,
          filter: streamNameFilter({ prefixes: ['shutdown'] }),
        });
        // Errors/end before SIGTERM are a failure, not a shutdown success.
        const assertSubscriptionActive = trackSubscription(subscription);
        const caughtUp = once(subscription, 'caughtUp');
        const iterator = subscription[Symbol.asyncIterator]() as AsyncIterator<
          AllStreamResolvedEvent,
          void
        >;

        expect(
          (await within(iterator.next(), 'the seed event')).value?.event?.id,
        ).toBe(seed.id);
        await within(caughtUp, 'the active subscription');
        assertSubscriptionActive();
        const oldPrimary = await replicaSet.primary();

        paused = oldPrimary;
        await replicaSet.pause(oldPrimary);
        const nextPrimary = await replicaSet.primary(oldPrimary);

        expect(nextPrimary).not.toBe(oldPrimary);

        if (!unreachable) {
          await replicaSet.unpause(oldPrimary);
          paused = undefined;
        }

        if (resumed === true || resumed === 'unreachable-resumed') {
          const next = jsonEvent({ type: 'shutdown-after-election', data: {} });

          await client.appendToStream('shutdown', next, {
            streamState: 0n,
            deadline: 20_000,
          });
          expect(
            (await within(iterator.next(), 'the post-election event')).value
              ?.event?.id,
          ).toBe(next.id);
          expect(await readStreamIds(client)).toEqual([seed.id, next.id]);
        }

        const started = Date.now();

        assertSubscriptionActive();
        expect(server.kill('SIGTERM')).toBe(true);
        // Do not unsubscribe/dispose first: app.close() alone is not evidence
        // that this process has released every referenced driver timer.
        const result = await within(exited, 'standalone process exit', 45_000);

        console.info(
          JSON.stringify({
            resumed,
            oldPrimary,
            nextPrimary,
            elapsedMs: Date.now() - started,
            ...result,
          }),
        );
        const unconfirmed = output.includes(
          'MongoDB shutdown or client close not confirmed',
        );

        expect(result).toEqual({ code: unconfirmed ? 1 : 0, signal: null });
        expect(output).not.toMatch(
          /cleanup unconfirmed|MongoDB shutdown or client close failed|Application shutdown failed/,
        );

        if (!unreachable) {
          expect(unconfirmed).toBe(false);
        }
      } catch (error) {
        console.error(output);
        throw error;
      } finally {
        if (server.exitCode === null && server.signalCode === null) {
          server.kill('SIGKILL');
          await within(exited, 'test-owned child cleanup', 5000);
        }

        try {
          await subscription?.unsubscribe();
          await client?.dispose();
        } finally {
          if (paused !== undefined) {
            await replicaSet.unpause(paused);
          }
        }
      }
    },
  );
});
