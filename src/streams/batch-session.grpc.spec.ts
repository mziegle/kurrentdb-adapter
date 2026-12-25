import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  Client,
  ClientDuplexStream,
  credentials,
  loadPackageDefinition,
  Metadata,
  status,
} from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { StreamsController } from './streams.controller';
import { EVENT_STORE_BACKEND } from '../event-store/event-store-backend';
import { AdapterStatsService } from '../operations/adapter-stats.service';
import { ReadAuthGuard } from '../security/read-auth.guard';
import { getFreePort } from '../../test/util/get-free-port';

type Call = ClientDuplexStream<object, object>;
type Streams = Client & {
  batchAppend(metadata: Metadata, options: object): Call;
};
type Packages = {
  event_store: {
    client: {
      streams: {
        Streams: new (
          address: string,
          creds: ReturnType<typeof credentials.createInsecure>,
        ) => Streams;
      };
    };
  };
};

describe('BatchAppend session configuration over gRPC', () => {
  let app: INestMicroservice;
  let client: Streams;
  const calls: Call[] = [];
  const previousCap = process.env.BATCH_APPEND_MAX_SESSIONS;
  const previousLifetime = process.env.BATCH_APPEND_MAX_SESSION_MS;
  const previousWriteAuth = process.env.EXPERIMENTAL_WRITE_AUTH;
  const backend = { batchAppend: jest.fn().mockResolvedValue({}) };

  beforeAll(async () => {
    delete process.env.EXPERIMENTAL_WRITE_AUTH;
    const module = await Test.createTestingModule({
      controllers: [StreamsController],
      providers: [
        { provide: EVENT_STORE_BACKEND, useValue: backend },
        AdapterStatsService,
        { provide: ReadAuthGuard, useValue: { canActivate: () => true } },
      ],
    })
      .overrideGuard(ReadAuthGuard)
      .useValue({ canActivate: () => true })
      .compile();
    const port = await getFreePort();
    const dir = join(__dirname, '../../proto/Grpc');
    const proto = join(dir, 'streams.proto');

    app = module.createNestMicroservice({
      transport: Transport.GRPC,
      options: {
        package: 'event_store.client.streams',
        protoPath: proto,
        loader: { includeDirs: [dir] },
        url: `127.0.0.1:${port}`,
      },
    });
    await app.listen();
    const root = loadPackageDefinition(
      loadSync(proto, { includeDirs: [dir] }),
    ) as unknown as Packages;

    client = new root.event_store.client.streams.Streams(
      `127.0.0.1:${port}`,
      credentials.createInsecure(),
    );
  });
  afterEach(async () => {
    for (const call of calls.splice(0)) {
      call.cancel();
    }

    await new Promise((resolve) => setTimeout(resolve, 100));
    delete process.env.BATCH_APPEND_MAX_SESSIONS;
    delete process.env.BATCH_APPEND_MAX_SESSION_MS;
  });
  afterAll(async () => {
    if (previousCap !== undefined) {
      process.env.BATCH_APPEND_MAX_SESSIONS = previousCap;
    }

    if (previousLifetime !== undefined) {
      process.env.BATCH_APPEND_MAX_SESSION_MS = previousLifetime;
    }

    if (previousWriteAuth !== undefined) {
      process.env.EXPERIMENTAL_WRITE_AUTH = previousWriteAuth;
    }

    client.close();
    await app.close();
  });

  function open() {
    const call = client.batchAppend(new Metadata(), {
      deadline: Date.now() + 10000,
    });

    calls.push(call);
    call.on('error', () => {});
    const terminal = new Promise<number>((resolve) =>
      call.on('status', (s) => resolve(s.code)),
    );

    return { call, terminal };
  }

  function request(call: Call) {
    const result = new Promise<void>((resolve, reject) => {
      call.once('data', () => resolve());
      call.once('status', (s) =>
        reject(new Error(`status before response: ${s.code}`)),
      );
    });

    call.write({
      correlationId: { string: randomUUID() },
      options: {
        streamIdentifier: { streamName: Buffer.from('test') },
        any: {},
      },
      isFinal: true,
    });

    return result;
  }

  it('admits more than 64 live sessions by default', async () => {
    delete process.env.BATCH_APPEND_MAX_SESSIONS;
    delete process.env.BATCH_APPEND_MAX_SESSION_MS;
    const sessions = Array.from({ length: 65 }, open);

    await Promise.all(sessions.map(({ call }) => request(call)));
  });

  it.each(['cancel', 'expire'] as const)(
    'enforces an opted-in cap and recovers after %s with backend pending',
    async (mode) => {
      process.env.BATCH_APPEND_MAX_SESSIONS = '1';

      if (mode === 'expire') {
        process.env.BATCH_APPEND_MAX_SESSION_MS = '500';
      }

      let started!: () => void;
      let release!: (response: object) => void;
      const dispatched = new Promise<void>((resolve) => {
        started = resolve;
      });

      backend.batchAppend.mockImplementationOnce(() => {
        started();

        return new Promise<object>((resolve) => {
          release = resolve;
        });
      });
      const active = open();

      active.call.write({
        correlationId: { string: randomUUID() },
        options: {
          streamIdentifier: { streamName: Buffer.from('pending') },
          any: {},
        },
        isFinal: true,
      });
      await dispatched;
      const rejected = open();

      rejected.call.write({});
      expect(await rejected.terminal).toBe(status.RESOURCE_EXHAUSTED);

      if (mode === 'cancel') {
        active.call.cancel();
      }

      expect(await active.terminal).toBe(
        mode === 'cancel' ? status.CANCELLED : status.DEADLINE_EXCEEDED,
      );
      await new Promise((resolve) => setTimeout(resolve, 100));
      const replacement = open();

      await request(replacement.call);
      release({});
    },
  );

  it('rejects invalid configured limits instead of silently enabling defaults', async () => {
    process.env.BATCH_APPEND_MAX_SESSIONS = '0';
    const session = open();

    session.call.write({});
    expect(await session.terminal).toBe(status.UNAVAILABLE);
  });
});
