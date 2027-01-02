import { INestMicroservice } from '@nestjs/common';
import { Transport } from '@nestjs/microservices';
import { Test } from '@nestjs/testing';
import {
  Client,
  credentials,
  loadPackageDefinition,
  Metadata,
  ServiceError,
  status,
} from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import {
  PostgreSqlContainer,
  StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import { join } from 'node:path';
import { getFreePort } from '../../test/util/get-free-port';
import { AppModule } from '../app.module';
import { internalGrpcChannelOptions } from '../security-bootstrap';

type Operations = Client & {
  [key in 'shutdown' | 'startScavenge']: (
    request: object,
    metadata: Metadata,
    options: object,
    callback: (error: ServiceError | null) => void,
  ) => void;
};

describe('disposable experimental AppModule internal gRPC boundary', () => {
  let database: StartedPostgreSqlContainer;
  const previous = { ...process.env };

  beforeAll(async () => {
    database = await new PostgreSqlContainer('postgres:16-alpine').start();
    process.env.POSTGRES_URL = database.getConnectionUri();
    process.env.EVENT_STORE_BACKEND = 'postgres';
    process.env.EXPERIMENTAL_READ_AUTH = 'true';
    process.env.EXPERIMENTAL_WRITE_AUTH = 'true';
    process.env.EXPERIMENTAL_USER_MANAGEMENT = 'true';
  }, 120000);

  afterAll(async () => {
    process.env = previous;
    await database?.stop();
  }, 30000);

  it('denies a real registered operation on the internal listener, with an unguarded positive control', async () => {
    const dir = join(__dirname, '../../proto/Grpc');
    const proto = join(dir, 'operations.proto');
    const root = loadPackageDefinition(
      loadSync(proto, { includeDirs: [dir] }),
    ) as unknown as {
      event_store: {
        client: {
          operations: {
            Operations: new (
              address: string,
              channelCredentials: ReturnType<typeof credentials.createInsecure>,
            ) => Operations;
          };
        };
      };
    };

    async function callOperation(
      secured: boolean,
      method: 'shutdown' | 'startScavenge',
    ): Promise<number> {
      const port = await getFreePort();
      const module = await Test.createTestingModule({
        imports: [AppModule],
      }).compile();
      const app: INestMicroservice = module.createNestMicroservice({
        transport: Transport.GRPC,
        options: {
          url: `127.0.0.1:${port}`,
          package: 'event_store.client.operations',
          protoPath: proto,
          loader: { includeDirs: [dir] },
          channelOptions: internalGrpcChannelOptions(secured),
        },
      });
      const client: Operations =
        new root.event_store.client.operations.Operations(
          `127.0.0.1:${port}`,
          credentials.createInsecure(),
        );

      try {
        await app.listen();

        return await new Promise<number>((resolve) =>
          client[method](
            {},
            new Metadata(),
            { deadline: Date.now() + 5000 },
            (error) => resolve(error?.code ?? status.OK),
          ),
        );
      } finally {
        client.close();
        await app.close();
      }
    }

    expect(await callOperation(false, 'startScavenge')).toBe(status.OK);
    expect(await callOperation(true, 'startScavenge')).toBe(
      status.PERMISSION_DENIED,
    );
    expect(await callOperation(false, 'shutdown')).toBe(status.UNIMPLEMENTED);
    expect(await callOperation(true, 'shutdown')).toBe(
      status.PERMISSION_DENIED,
    );
  }, 60000);
});
