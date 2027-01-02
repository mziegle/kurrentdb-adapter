import { fork, ChildProcess } from 'node:child_process';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { Client } from 'pg';
import { MongoClient } from 'mongodb';
import { getFreePort } from '../util/get-free-port';
import { setupAdapterBackend } from './adapter-backend';
import { setupMongoDBBackend } from '../mongodb/mongodb-backend';

type Candidate = { id: string; data: { amount: number } };
type Reply = {
  value?: {
    nextExpectedRevision: string;
    position: { commit: string; prepare: string };
  };
  error?: { wrongExpectedVersion: boolean; errorType: string };
};

async function until(
  check: () => boolean | Promise<boolean>,
  label: string,
  ms = 12000,
) {
  const end = Date.now() + ms;

  while (!(await check())) {
    if (Date.now() > end) {
      throw new Error(`timeout: ${label}`);
    }

    await delay(15);
  }
}

function childGroup() {
  const children: ChildProcess[] = [];

  function spawn(
    path: string,
    env: NodeJS.ProcessEnv,
    execArgv: string[] = [],
  ) {
    const child = fork(join(__dirname, path), [], {
      env,
      execArgv,
      stdio: ['ignore', 'ignore', 'inherit', 'ipc'],
    });

    children.push(child);
    const messages: unknown[] = [];
    let failure: Error | undefined;

    child.on('error', (error) => {
      failure = error;
    });
    child.on('message', (message) => messages.push(message));

    async function receive(label: string) {
      await until(
        () => {
          if (failure) {
            throw failure;
          }

          if (messages.length) {
            return true;
          }

          if (child.exitCode !== null || child.signalCode) {
            throw new Error(`exited before ${label}: ${child.exitCode}`);
          }

          return false;
        },
        label,
        20000,
      );
      const message = messages.shift();

      if (label !== 'result' && message !== label) {
        throw new Error(`Unexpected IPC while waiting for ${label}`);
      }

      return message;
    }

    return { child, receive };
  }

  async function stop() {
    for (const c of children) {
      if (c.exitCode === null && !c.signalCode) {
        c.kill('SIGKILL');
      }
    }

    await until(
      () =>
        children.every((c) => !c.pid || c.exitCode !== null || !!c.signalCode),
      'worker exit',
    );
  }

  return { spawn, stop };
}

export async function setupWriteProcesses(backend: 'postgres' | 'mongodb') {
  const postgres = backend === 'postgres';
  const reader = postgres
    ? await setupAdapterBackend()
    : await setupMongoDBBackend();
  const env = postgres
    ? { POSTGRES_URL: process.env.POSTGRES_URL }
    : {
        MONGODB_URI: process.env.MONGODB_URI,
        MONGODB_DATABASE: process.env.MONGODB_DATABASE,
      };
  const pg = postgres
    ? new Client({ connectionString: env.POSTGRES_URL })
    : undefined;
  const mongo = postgres ? undefined : new MongoClient(env.MONGODB_URI!);

  async function dispose() {
    try {
      await pg?.end();
      await mongo?.close();
    } finally {
      await reader.dispose();
    }
  }

  try {
    await pg?.connect();
    await mongo?.connect();

    if (mongo) {
      const db = mongo.db(env.MONGODB_DATABASE);

      await mongo.withSession(async (session) => {
        session.startTransaction();
        await db.collection('h4_probe').insertOne({ probe: true }, { session });
        await session.abortTransaction();
      });

      if (await db.collection('h4_probe').countDocuments()) {
        throw new Error('Rollback failed');
      }
    }
  } catch (error) {
    await dispose();
    throw error;
  }

  async function stored(stream: string) {
    const rows: Array<{
      id: string;
      revision: string | number;
      position: string | number;
      data: Buffer;
    }> = pg
      ? (
          await pg.query<{
            id: string;
            revision: string;
            position: string;
            data: Buffer;
          }>(
            'SELECT event_id AS id, stream_revision AS revision, global_position AS position, data FROM stream_events WHERE stream_name=$1 ORDER BY stream_revision',
            [stream],
          )
        ).rows
      : (
          await mongo!
            .db(env.MONGODB_DATABASE)
            .collection<{
              eventId: string;
              streamName: string;
              position: number;
              revision: number;
              data: Buffer;
            }>('stream_events')
            .find(
              { streamName: stream },
              { promoteBuffers: true, readConcern: { level: 'majority' } },
            )
            .sort({ revision: 1 })
            .toArray()
        ).map((row) => ({ ...row, id: row.eventId }));

    return rows.map((row) => ({
      id: row.id,
      revision: BigInt(row.revision),
      data: JSON.parse(row.data.toString()) as unknown,
      position: { commit: BigInt(row.position), prepare: BigInt(row.position) },
    }));
  }

  async function adapter(
    group: ReturnType<typeof childGroup>,
    role: string,
    index: number,
  ) {
    const port = await getFreePort();
    const internal = await getFreePort();
    const url = pg ? new URL(env.POSTGRES_URL!) : undefined;

    url?.searchParams.set('application_name', `h4-${index}`);
    const server = group.spawn(
      'write-adapter-worker.cjs',
      {
        ...env,
        POSTGRES_URL: url?.href,
        EVENT_STORE_BACKEND: backend,
        TEST_ROLE: role,
        GRPC_URL: `127.0.0.1:${port}`,
        INTERNAL_GRPC_URL: `127.0.0.1:${internal}`,
      },
      ['-r', 'ts-node/register/transpile-only'],
    );

    await server.receive('ready');
    const sdk = group.spawn('../mongodb/contention-sdk-worker.cjs', {
      TEST_PORT: String(port),
    });

    function start(stream: string, event: Candidate, mode: string) {
      sdk.child.send({
        kind: 'append',
        id: event.id,
        stream,
        event,
        revision: mode === 'NO_STREAM' ? mode : '0',
      });
    }

    async function result(event: Candidate) {
      const message = (await sdk.receive('result')) as Reply & {
        kind: string;
        id: string;
      };

      if (message.kind !== 'result' || message.id !== event.id) {
        throw new Error('Uncorrelated SDK result');
      }

      return message;
    }

    return { server, start, result };
  }

  async function race(
    stream: string,
    events: Candidate[],
    winner: number,
    mode: string,
  ) {
    const group = childGroup();
    const loser = 1 - winner;

    try {
      const pair = [] as Array<Awaited<ReturnType<typeof adapter>>>;

      for (const i of [0, 1]) {
        pair.push(await adapter(group, i === winner ? 'hold' : 'peer', i));
      }

      const first = pair[winner],
        second = pair[loser];

      first.start(stream, events[winner], mode);
      await first.server.receive('held');
      second.start(stream, events[loser], mode);

      if (pg) {
        await until(
          async () =>
            !!(
              await pg.query(
                'SELECT 1 FROM pg_stat_activity w, pg_stat_activity p WHERE w.application_name=$1 AND p.application_name=$2 AND w.pid=ANY(pg_blocking_pids(p.pid))',
                [`h4-${winner}`, `h4-${loser}`],
              )
            ).rowCount,
          'peer lock',
        );
      } else {
        await second.server.receive('blocked');
      }

      first.server.child.send('release');

      return {
        win: await first.result(events[winner]),
        lose: await second.result(events[loser]),
      };
    } finally {
      await group.stop();
    }
  }

  async function loseReply(stream: string, event: Candidate, mode: string) {
    const group = childGroup();

    try {
      const writer = await adapter(group, 'lose', 0);

      writer.start(stream, event, mode);
      await writer.server.receive('committed');
      await until(
        () => writer.server.child.exitCode === 73,
        'post-commit exit',
      );

      return await writer.result(event);
    } finally {
      await group.stop();
    }
  }

  return { client: reader.getClient(), stored, dispose, race, loseReply };
}
