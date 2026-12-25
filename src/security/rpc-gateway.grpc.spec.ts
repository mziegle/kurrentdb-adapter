import {
  Server,
  ServerCredentials,
  credentials,
  loadPackageDefinition,
  Client,
  Metadata,
  status,
  ServiceError,
  ServiceDefinition,
  ChannelCredentials,
  ClientDuplexStream,
  ClientReadableStream,
} from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { join } from 'node:path';
import { experimentalRpcGateway } from './rpc-gateway';
import { startProbeProxy, shutdownProbeProxy } from '../main';
import { AdapterStatsService } from '../operations/adapter-stats.service';
import { AddressInfo } from 'node:net';

type Op = Client & {
  shutdown(
    request: object,
    metadata: Metadata,
    options: object,
    callback: (error: ServiceError | null) => void,
  ): void;
};
type Ps = Client & {
  read(metadata: Metadata, options: object): ClientDuplexStream<object, object>;
};
type Monitor = Client & {
  stats(
    request: object,
    metadata: Metadata,
    options: object,
  ): ClientReadableStream<object>;
};
type Constructor<T> = {
  new (address: string, creds: ChannelCredentials): T;
  service: ServiceDefinition;
};
type Packages = {
  event_store: {
    client: {
      operations: { Operations: Constructor<Op> };
      monitoring: { Monitoring: Constructor<Monitor> };
      persistent_subscriptions: { PersistentSubscriptions: Constructor<Ps> };
    };
  };
};

describe('experimental RPC gateway over gRPC', () => {
  it('blocks unary and bidirectional handlers before they run', async () => {
    const dir = join(__dirname, '../../proto/Grpc');
    const root = loadPackageDefinition(
      loadSync(
        [
          join(dir, 'operations.proto'),
          join(dir, 'persistent.proto'),
          join(dir, 'monitoring.proto'),
        ],
        {
          includeDirs: [dir],
        },
      ),
    ) as unknown as Packages;
    const operations = root.event_store.client.operations.Operations;
    const persistent =
      root.event_store.client.persistent_subscriptions.PersistentSubscriptions;
    const monitoring = root.event_store.client.monitoring.Monitoring;
    let invoked = 0;
    const server = new Server({ interceptors: [experimentalRpcGateway] });

    server.addService(operations.service, {
      shutdown: (
        _call: unknown,
        callback: (error: null, response: object) => void,
      ) => {
        invoked++;
        callback(null, {});
      },
    });
    server.addService(persistent.service, {
      read: () => {
        invoked++;
      },
    });
    server.addService(monitoring.service, {
      stats: () => {
        invoked++;
      },
    });
    const port = await new Promise<number>((resolve, reject) =>
      server.bindAsync(
        '127.0.0.1:0',
        ServerCredentials.createInsecure(),
        (error, value) => (error ? reject(error) : resolve(value)),
      ),
    );
    const op = new operations(
      `127.0.0.1:${port}`,
      credentials.createInsecure(),
    );
    const proxy = await startProbeProxy(
      '127.0.0.1:0',
      `127.0.0.1:${port}`,
      {} as AdapterStatsService,
      undefined,
      'experimental-fail-closed',
    );
    const proxiedOp = new operations(
      `127.0.0.1:${(proxy.address() as AddressInfo).port}`,
      credentials.createInsecure(),
    );
    const ps = new persistent(
      `127.0.0.1:${port}`,
      credentials.createInsecure(),
    );

    const mon = new monitoring(
      `127.0.0.1:${port}`,
      credentials.createInsecure(),
    );

    try {
      const unary = await new Promise<number>((resolve) =>
        op.shutdown(
          {},
          new Metadata(),
          { deadline: Date.now() + 2000 },
          (error: ServiceError | null) => resolve(error?.code ?? status.OK),
        ),
      );
      const proxiedUnary = await new Promise<number>((resolve) =>
        proxiedOp.shutdown(
          {},
          new Metadata(),
          { deadline: Date.now() + 2000 },
          (error: ServiceError | null) => resolve(error?.code ?? status.OK),
        ),
      );
      const stream = await new Promise<number>((resolve) => {
        const call = ps.read(new Metadata(), { deadline: Date.now() + 2000 });

        call.on('error', (error: ServiceError) => resolve(error.code));
        call.end();
      });

      const serverStream = await new Promise<number>((resolve) => {
        const call = mon.stats({}, new Metadata(), {
          deadline: Date.now() + 2000,
        });

        call.on('error', (error: ServiceError) => resolve(error.code));
        call.on('end', () => resolve(status.OK));
        call.resume();
      });

      expect(serverStream).toBe(status.PERMISSION_DENIED);
      expect(unary).toBe(status.PERMISSION_DENIED);
      expect(proxiedUnary).toBe(status.PERMISSION_DENIED);
      expect(stream).toBe(status.PERMISSION_DENIED);
      expect(invoked).toBe(0);
    } finally {
      op.close();
      proxiedOp.close();
      await shutdownProbeProxy(proxy, 50);
      mon.close();
      ps.close();
      server.forceShutdown();
    }
  });
});
