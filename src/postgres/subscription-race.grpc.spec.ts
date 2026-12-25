import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  PostgreSqlContainer,
  StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import {
  KurrentDBClient,
  jsonEvent,
  START,
  streamNameFilter,
} from '@kurrent/kurrentdb-client';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { join } from 'node:path';
import { AppModule } from '../app.module';
import { EVENT_STORE_BACKEND } from '../event-store/event-store-backend';
import { PostgresEventStoreService } from './postgres-event-store.service';
import { getFreePort } from '../../test/util/get-free-port';

function bounded<T>(promise: Promise<T>, label: string): Promise<T> {
  let timer: NodeJS.Timeout;

  return Promise.race([
    promise,
    new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`Timeout: ${label}`)), 8000);
    }),
  ]).finally(() => clearTimeout(timer));
}

describe('PostgreSQL subscription catch-up race', () => {
  let db: StartedPostgreSqlContainer;
  let app: INestMicroservice;
  let client: KurrentDBClient;
  let backend: PostgresEventStoreService;
  const previous = { ...process.env };

  beforeAll(async () => {
    db = await new PostgreSqlContainer('postgres:16-alpine').start();
    process.env.POSTGRES_URL = db.getConnectionUri();
    process.env.EVENT_STORE_BACKEND = 'postgres';
    delete process.env.EXPERIMENTAL_READ_AUTH;
    const module = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();

    backend = module.get(EVENT_STORE_BACKEND);
    const port = await getFreePort();
    const dir = join(__dirname, '../../proto/Grpc');

    app = module.createNestMicroservice({
      transport: Transport.GRPC,
      options: {
        package: [
          'event_store.client.streams',
          'event_store.client.server_features',
        ],
        protoPath: [
          join(dir, 'streams.proto'),
          join(dir, 'serverfeatures.proto'),
        ],
        loader: { includeDirs: [dir] },
        url: `127.0.0.1:${port}`,
      },
    });
    await app.listen();
    client = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;
  }, 120000);

  afterAll(async () => {
    await client?.dispose();
    await app?.close();
    await db?.stop();
    process.env = previous;
  }, 120000);

  it('delivers an event committed after an empty catch-up query before later live events', async () => {
    const stream = `subscription-race-${randomUUID()}`;

    await client.appendToStream(
      stream,
      jsonEvent({ type: 'step', data: { n: 0 } }),
    );
    const reader = (
      backend as unknown as {
        reader: {
          readStreamSubscriptionRows: (
            ...args: unknown[]
          ) => Promise<unknown[]>;
        };
      }
    ).reader;
    const original = reader.readStreamSubscriptionRows.bind(reader) as (
      ...args: unknown[]
    ) => Promise<unknown[]>;
    let release!: () => void;
    let reached!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const emptyRead = new Promise<void>((resolve) => {
      reached = resolve;
    });
    let gated = false;

    reader.readStreamSubscriptionRows = async (...args) => {
      const rows = await original(...args);

      if (!gated && args[0] === stream && rows.length === 0) {
        gated = true;
        reached();
        await gate;
      }

      return rows;
    };

    const subscription = client.subscribeToStream(stream, {
      fromRevision: START,
    });
    const iterator = subscription[Symbol.asyncIterator]();
    const caughtUp = once(subscription, 'caughtUp');

    try {
      const historical = await bounded(iterator.next(), 'historical');

      expect(historical).toMatchObject({
        value: { event: { data: { n: 0 } } },
      });
      await bounded(emptyRead, 'empty database query');
      await client.appendToStream(
        stream,
        jsonEvent({ type: 'step', data: { n: 1 } }),
      );
      release();
      await bounded(caughtUp, 'caught-up confirmation');
      await client.appendToStream(
        stream,
        jsonEvent({ type: 'step', data: { n: 2 } }),
      );
      const second = await bounded(iterator.next(), 'racing event');

      expect(second).toMatchObject({ value: { event: { data: { n: 1 } } } });
      const third = await bounded(iterator.next(), 'later live event');

      expect(third).toMatchObject({ value: { event: { data: { n: 2 } } } });
    } finally {
      release();
      reader.readStreamSubscriptionRows = original;
      await subscription.unsubscribe();
    }
  }, 30000);

  it('keeps queued events across deletion and recreation', async () => {
    const stream = `subscription-generation-${randomUUID()}`;

    await client.appendToStream(stream, jsonEvent({ type: 'old', data: {} }));
    const reader = (
      backend as unknown as {
        reader: {
          readStreamSubscriptionRows: (
            ...args: unknown[]
          ) => Promise<unknown[]>;
        };
      }
    ).reader;
    const original = reader.readStreamSubscriptionRows.bind(
      reader,
    ) as typeof reader.readStreamSubscriptionRows;
    let release!: () => void;
    let reached!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const blocked = new Promise<void>((resolve) => {
      reached = resolve;
    });
    let gated = false;

    reader.readStreamSubscriptionRows = async (...args: unknown[]) => {
      if (!gated && args[0] === stream) {
        gated = true;
        reached();
        await gate;
      }

      return original(...args);
    };

    const sub = client.subscribeToStream(stream, { fromRevision: START });
    const it = sub[Symbol.asyncIterator]() as AsyncIterator<
      {
        event?: { type: string };
      },
      undefined
    >;

    try {
      await bounded(blocked, 'blocked query');
      await client.appendToStream(
        stream,
        jsonEvent({ type: 'queued', data: {} }),
      );
      await client.deleteStream(stream);
      await client.appendToStream(stream, jsonEvent({ type: 'new', data: {} }));
      release();
      const events: Array<string | undefined> = [];

      for (let i = 0; i < 3; i++) {
        events.push(
          (await bounded(it.next(), 'generation event')).value?.event?.type,
        );
      }

      expect(events).toEqual(['old', 'queued', 'new']);
    } finally {
      release();
      reader.readStreamSubscriptionRows = original;
      await sub.unsubscribe();
    }
  }, 30000);

  it('does not skip a filtered $all event committed after an empty query', async () => {
    const stream = `subscription-all-race-${randomUUID()}`;

    await client.appendToStream(
      stream,
      jsonEvent({ type: 'step', data: { n: 0 } }),
    );
    const reader = (
      backend as unknown as {
        reader: {
          readAllSubscriptionRows: (...args: unknown[]) => Promise<unknown[]>;
        };
      }
    ).reader;
    const original = reader.readAllSubscriptionRows.bind(reader) as (
      ...args: unknown[]
    ) => Promise<unknown[]>;
    let release!: () => void;
    let reached!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const emptyRead = new Promise<void>((resolve) => {
      reached = resolve;
    });
    let gated = false;

    reader.readAllSubscriptionRows = async (...args) => {
      const rows = await original(...args);

      if (!gated && rows.length === 0) {
        gated = true;
        reached();
        await gate;
      }

      return rows;
    };

    const subscription = client.subscribeToAll({
      fromPosition: START,
      filter: streamNameFilter({ prefixes: [stream] }),
    });
    const iterator = subscription[Symbol.asyncIterator]();
    const caughtUp = once(subscription, 'caughtUp');

    try {
      expect(await bounded(iterator.next(), 'all historical')).toMatchObject({
        value: { event: { data: { n: 0 } } },
      });
      await bounded(emptyRead, 'all empty database query');
      await client.appendToStream(
        stream,
        jsonEvent({ type: 'step', data: { n: 1 } }),
      );
      release();
      await bounded(caughtUp, 'caught-up confirmation');
      await client.appendToStream(
        stream,
        jsonEvent({ type: 'step', data: { n: 2 } }),
      );
      expect(await bounded(iterator.next(), 'all racing event')).toMatchObject({
        value: { event: { data: { n: 1 } } },
      });
      expect(await bounded(iterator.next(), 'all later event')).toMatchObject({
        value: { event: { data: { n: 2 } } },
      });
    } finally {
      release();
      reader.readAllSubscriptionRows = original;
      await subscription.unsubscribe();
    }
  }, 30000);
});
