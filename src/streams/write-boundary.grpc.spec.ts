import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  Client,
  ClientDuplexStream,
  ClientWritableStream,
  credentials,
  loadPackageDefinition,
  Metadata,
  ServiceError,
  status,
} from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { join } from 'node:path';
import { StreamsController } from './streams.controller';
import { EVENT_STORE_BACKEND } from '../event-store/event-store-backend';
import { AdapterStatsService } from '../operations/adapter-stats.service';
import { ReadAuthGuard } from '../security/read-auth.guard';
import { getFreePort } from '../../test/util/get-free-port';
import { MongoEventStoreService } from '../mongodb/mongodb-event-store.service';

type Streams = Client & {
  append(
    metadata: Metadata,
    options: object,
    callback: (error: ServiceError | null) => void,
  ): ClientWritableStream<object>;
  delete(
    request: object,
    metadata: Metadata,
    options: object,
    callback: (error: ServiceError | null) => void,
  ): void;
  tombstone(
    request: object,
    metadata: Metadata,
    options: object,
    callback: (error: ServiceError | null) => void,
  ): void;
  batchAppend(
    metadata: Metadata,
    options: object,
  ): ClientDuplexStream<object, object>;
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

describe('experimental write RPC boundary', () => {
  let app: INestMicroservice;
  let client: Streams;
  const previous = process.env.EXPERIMENTAL_WRITE_AUTH;
  // Real Mongo backend identity, with storage replaced to observe dispatch.
  const backend = Object.assign(
    Object.create(MongoEventStoreService.prototype) as MongoEventStoreService,
    {
      onModuleInit: jest.fn(),
      onModuleDestroy: jest.fn(),
      append: jest.fn().mockResolvedValue({}),
      delete: jest.fn().mockResolvedValue({}),
      tombstone: jest.fn().mockResolvedValue({}),
      batchAppend: jest.fn().mockResolvedValue({}),
    },
  );

  beforeAll(async () => {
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
  afterAll(async () => {
    if (previous === undefined) {
      delete process.env.EXPERIMENTAL_WRITE_AUTH;
    } else {
      process.env.EXPERIMENTAL_WRITE_AUTH = previous;
    }

    client.close();
    await app.close();
  });
  beforeEach(() => jest.clearAllMocks());

  const metadata = () => {
    const value = new Metadata();

    value.set('authorization', 'Basic YWxpY2U6cGFzc3dvcmQ=');

    return value;
  };

  const options = () => ({ deadline: Date.now() + 3000 });

  function unary(method: 'delete' | 'tombstone'): Promise<number> {
    return new Promise((resolve) =>
      client[method](
        {
          options: {
            streamIdentifier: { streamName: Buffer.from('victim') },
            any: {},
          },
        },
        metadata(),
        options(),
        (error) => resolve(error?.code ?? status.OK),
      ),
    );
  }

  function append(): Promise<number> {
    return new Promise((resolve) => {
      const call = client.append(metadata(), options(), (error) =>
        resolve(error?.code ?? status.OK),
      );

      call.end({
        options: {
          streamIdentifier: { streamName: Buffer.from('victim') },
          any: {},
        },
      });
    });
  }

  function batch(): Promise<number> {
    return new Promise((resolve) => {
      const call = client.batchAppend(metadata(), options());

      call.on('error', (error: ServiceError) => resolve(error.code));
      call.on('data', () => {
        resolve(status.OK);
        call.cancel();
      });
      call.end({
        correlationId: { string: '12345678-1234-1234-1234-123456789012' },
        options: {
          streamIdentifier: { streamName: Buffer.from('victim') },
          any: {},
        },
        isFinal: true,
      });
    });
  }

  it('rejects unsupported backend append over gRPC before dispatch', async () => {
    process.env.EXPERIMENTAL_WRITE_AUTH = 'true';
    expect(await append()).toBe(status.PERMISSION_DENIED);
    expect(backend.append).not.toHaveBeenCalled();
  });

  it.each(['delete', 'tombstone'] as const)(
    'rejects %s before dispatch',
    async (method) => {
      process.env.EXPERIMENTAL_WRITE_AUTH = 'true';
      expect(await unary(method)).toBe(status.PERMISSION_DENIED);
      expect(backend[method]).not.toHaveBeenCalled();
    },
  );

  it('rejects batch append before dispatch', async () => {
    process.env.EXPERIMENTAL_WRITE_AUTH = 'true';
    expect(await batch()).toBe(status.PERMISSION_DENIED);
    expect(backend.batchAppend).not.toHaveBeenCalled();
  });

  it('fails closed on an invalid flag value', async () => {
    process.env.EXPERIMENTAL_WRITE_AUTH = 'invalid';
    expect(await append()).toBe(status.PERMISSION_DENIED);
    expect(await unary('delete')).toBe(status.PERMISSION_DENIED);
    expect(await unary('tombstone')).toBe(status.PERMISSION_DENIED);
    expect(await batch()).toBe(status.PERMISSION_DENIED);
    expect(backend.append).not.toHaveBeenCalled();
    expect(backend.delete).not.toHaveBeenCalled();
    expect(backend.tombstone).not.toHaveBeenCalled();
    expect(backend.batchAppend).not.toHaveBeenCalled();
  });

  it('finishes a half-closed stream by default', async () => {
    delete process.env.EXPERIMENTAL_WRITE_AUTH;
    const call = client.batchAppend(metadata(), {});

    call.on('error', () => {});
    const done = new Promise<number>((resolve) =>
      call.on('status', (s) => resolve(s.code)),
    );

    call.end();
    const result = await Promise.race([
      done,
      new Promise<string>((resolve) =>
        setTimeout(() => resolve('timeout'), 500),
      ),
    ]);

    call.cancel();
    expect(result).toBe(status.OK);
  });

  it('expires even a continuously active no-deadline stream', async () => {
    delete process.env.EXPERIMENTAL_WRITE_AUTH;
    process.env.BATCH_APPEND_MAX_SESSION_MS = '700';
    const call = client.batchAppend(metadata(), {});

    call.on('error', () => {});
    let responses = 0;

    call.on('data', () => responses++);
    const done = new Promise<number>((resolve) =>
      call.on('status', (s) => resolve(s.code)),
    );
    const timer = setInterval(
      () =>
        call.write({
          correlationId: { string: crypto.randomUUID() },
          options: {
            streamIdentifier: { streamName: Buffer.from('active') },
            any: {},
          },
          isFinal: true,
        }),
      100,
    );

    try {
      expect(await done).toBe(status.DEADLINE_EXCEEDED);
      expect(responses).toBeGreaterThan(1);
    } finally {
      clearInterval(timer);
      call.cancel();
      delete process.env.BATCH_APPEND_MAX_SESSION_MS;
    }
  }, 5000);

  it('reclaims 64 no-deadline idle sessions after their maximum lifetime', async () => {
    delete process.env.EXPERIMENTAL_WRITE_AUTH;
    process.env.BATCH_APPEND_MAX_SESSION_MS = '500';
    const calls = Array.from({ length: 64 }, () => {
      const call = client.batchAppend(metadata(), {});

      call.on('error', () => {});
      const terminal = new Promise<number>((resolve) =>
        call.on('status', (result) => resolve(result.code)),
      );

      call.write({
        correlationId: { string: '12345678-1234-1234-1234-123456789012' },
        isFinal: false,
      });

      return { call, terminal };
    });

    try {
      const result = await Promise.race([
        Promise.all(calls.map((entry) => entry.terminal)),
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error('sessions not reclaimed')), 3000),
        ),
      ]);

      expect(result).toEqual(Array(64).fill(status.DEADLINE_EXCEEDED));
      expect(await batch()).toBe(status.OK);
    } finally {
      for (const entry of calls) {
        entry.call.cancel();
      }

      delete process.env.BATCH_APPEND_MAX_SESSION_MS;
    }
  }, 10000);

  it('preserves insecure append and destructive calls', async () => {
    delete process.env.EXPERIMENTAL_WRITE_AUTH;
    expect(await append()).toBe(status.OK);
    expect(await unary('delete')).toBe(status.OK);
    expect(await unary('tombstone')).toBe(status.OK);
    expect(await batch()).toBe(status.OK);
    expect(backend.append).toHaveBeenCalledTimes(1);
    expect(backend.delete).toHaveBeenCalledTimes(1);
    expect(backend.tombstone).toHaveBeenCalledTimes(1);
    expect(backend.batchAppend).toHaveBeenCalledTimes(1);
  });
});
