import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  credentials,
  loadPackageDefinition,
  status,
  ServiceError,
  Client,
  ClientReadableStream,
  ChannelCredentials,
  Metadata,
} from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { join } from 'node:path';
import { UsersController } from './users.controller';
import { ServerFeaturesController } from '../server-features/server-features.controller';
import { getFreePort } from '../../test/util/get-free-port';

type Request = { options: { loginName: string } };
type Unary = (
  request: Request,
  callback: (error: ServiceError | null) => void,
) => void;
type UserClient = Client &
  Record<
    | 'create'
    | 'update'
    | 'delete'
    | 'disable'
    | 'enable'
    | 'changePassword'
    | 'resetPassword',
    Unary
  > & { details(request: Request): ClientReadableStream<unknown> };
type FeaturesResponse = {
  methods: Array<{ serviceName: string; methodName: string }>;
};
type FeaturesClient = Client & {
  getSupportedMethods(
    request: object,
    callback: (error: ServiceError | null, value: FeaturesResponse) => void,
  ): void;
};
type Constructor<T> = new (
  address: string,
  credentials: ChannelCredentials,
) => T;
type Packages = {
  event_store: {
    client: {
      users: { Users: Constructor<UserClient> };
      server_features: { ServerFeatures: Constructor<FeaturesClient> };
    };
  };
};

describe('user management over gRPC', () => {
  let app: INestMicroservice;
  let users: UserClient;
  let features: FeaturesClient;
  const originalBackend = process.env.EVENT_STORE_BACKEND;

  afterEach(async () => {
    users?.close();
    features?.close();
    await app?.close();

    if (originalBackend === undefined) {
      delete process.env.EVENT_STORE_BACKEND;
    } else {
      process.env.EVENT_STORE_BACKEND = originalBackend;
    }
  });

  async function start(backend: string) {
    process.env.EVENT_STORE_BACKEND = backend;
    const dir = join(__dirname, '../../proto/Grpc');
    const paths = [join(dir, 'users.proto'), join(dir, 'serverfeatures.proto')];
    const module = await Test.createTestingModule({
      controllers: [UsersController, ServerFeaturesController],
    }).compile();
    const port = await getFreePort();

    app = module.createNestMicroservice({
      transport: Transport.GRPC,
      options: {
        package: [
          'event_store.client.users',
          'event_store.client.server_features',
        ],
        protoPath: paths,
        loader: { includeDirs: [dir] },
        url: `127.0.0.1:${port}`,
      },
    });
    await app.listen();
    const root = loadPackageDefinition(
      loadSync(paths, { includeDirs: [dir] }),
    ) as unknown as Packages;
    const address = `127.0.0.1:${port}`;

    users = new root.event_store.client.users.Users(
      address,
      credentials.createInsecure(),
    );
    features = new root.event_store.client.server_features.ServerFeatures(
      address,
      credentials.createInsecure(),
    );
  }

  it.each(['postgres', 'mongodb'])(
    'does not advertise user management on %s',
    async (backend) => {
      await start(backend);
      const response = await new Promise<FeaturesResponse>((resolve, reject) =>
        features.getSupportedMethods(
          {},
          (error: ServiceError | null, value: FeaturesResponse) =>
            error ? reject(error) : resolve(value),
        ),
      );

      expect(
        response.methods.filter(
          (method) => method.serviceName === 'event_store.client.users.users',
        ),
      ).toEqual([]);
      expect(
        response.methods.some(
          (method) =>
            method.serviceName === 'event_store.client.streams.streams' &&
            method.methodName === 'read',
        ),
      ).toBe(true);
    },
  );

  it.each(['postgres', 'mongodb'])(
    'does not accept an unverified admin credential on %s',
    async (backend) => {
      await start(backend);
      const metadata = new Metadata();

      metadata.set(
        'authorization',
        `Basic ${Buffer.from('admin:changeit').toString('base64')}`,
      );
      const create = users.create as unknown as (
        request: object,
        metadata: Metadata,
        callback: (error: ServiceError | null) => void,
      ) => void;
      const error = await new Promise<ServiceError | null>((resolve) => {
        create.call(
          users,
          {
            options: {
              loginName: 'unauthorized',
              password: 'secret',
              fullName: 'Test',
              groups: ['$admins'],
            },
          },
          metadata,
          resolve,
        );
      });

      expect(error?.code).toBe(status.UNIMPLEMENTED);
    },
  );

  it.each(['postgres', 'mongodb'])(
    'rejects every user operation including streaming details on %s',
    async (backend) => {
      await start(backend);
      const methods = [
        'create',
        'update',
        'delete',
        'disable',
        'enable',
        'changePassword',
        'resetPassword',
      ] as const;
      const results: Array<{ method: string; code: number | undefined }> = [];

      for (const method of methods) {
        const error = await new Promise<ServiceError | null>((resolve) =>
          users[method](
            { options: { loginName: 'test' } },
            (err: ServiceError | null) => resolve(err),
          ),
        );

        results.push({ method, code: error?.code });
      }

      const result = await new Promise<{ code?: number; data: unknown[] }>(
        (resolve) => {
          const data: unknown[] = [];
          const call = users.details({ options: { loginName: 'test' } });

          call.on('data', (value: unknown) => data.push(value));
          call.on('error', (err: ServiceError) =>
            resolve({ code: err.code, data }),
          );
          call.on('end', () => resolve({ data }));
        },
      );

      expect({ results, result }).toEqual({
        results: methods.map((method) => ({
          method,
          code: status.UNIMPLEMENTED,
        })),
        result: { code: status.UNIMPLEMENTED, data: [] },
      });
    },
  );
});
