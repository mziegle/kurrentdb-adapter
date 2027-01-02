import { startProbeProxy, shutdownProbeProxy } from '../src/main';
import { grpcPolicy } from '../src/security/security-surface-contract';
import { randomUUID } from 'node:crypto';
import { Client as PgClient } from 'pg';
import { POSTGRES_SCAVENGE_BATCH_SIZE } from '../src/postgres/postgres.constants';
import {
  KurrentDBClient,
  START,
  streamNameFilter,
  jsonEvent,
  StreamNotFoundError,
  StreamDeletedError,
} from '@kurrent/kurrentdb-client';
import { getFreePort } from './util/get-free-port';
import { join } from 'node:path';
import { Client, credentials, status } from '@grpc/grpc-js';
import { loadSync, ServiceDefinition } from '@grpc/proto-loader';
import { setupAdapterBackend } from './contracts/adapter-backend';
import { setupMongoDBBackend } from './mongodb/mongodb-backend';
import { setupKurrentDbBackend } from './contracts/kurrentdb-backend';
import { ScavengeCapableBackend } from './contracts/contract-test-context';

const dir = join(__dirname, '../proto/Grpc');
const definitions = loadSync(
  [
    'streams',
    'users',
    'serverfeatures',
    'persistent',
    'operations',
    'gossip',
    'monitoring',
  ].map((name) => join(dir, name + '.proto')),
  { includeDirs: [dir], arrays: true },
);

function call(
  client: Client,
  service: string,
  method: string,
  request: object = {},
) {
  const rpc = (
    definitions['event_store.client.' + service] as ServiceDefinition
  )[method];
  const options = { deadline: Date.now() + 5000 };

  return new Promise<unknown>((resolve, reject) => {
    if (!rpc.responseStream) {
      client.makeUnaryRequest(
        rpc.path,
        rpc.requestSerialize,
        rpc.responseDeserialize,
        request,
        options,
        (err, response) => (err ? reject(err) : resolve(response)),
      );

      return;
    }

    const duplex = rpc.requestStream
      ? client.makeBidiStreamRequest(
          rpc.path,
          rpc.requestSerialize,
          rpc.responseDeserialize,
          options,
        )
      : undefined;
    const stream =
      duplex ??
      client.makeServerStreamRequest(
        rpc.path,
        rpc.requestSerialize,
        rpc.responseDeserialize,
        request,
        options,
      );

    stream.once('data', (value) => {
      resolve(value);
      stream.cancel();
    });
    stream.once('error', reject);
    stream.once('end', () => reject(new Error('empty stream')));

    duplex?.write(request);
  });
}

const persistent = 'persistent_subscriptions.PersistentSubscriptions';
const options = {
  all: {},
  groupName: 'br01',
  bufferSize: 1,
  uuidOption: { string: {} },
};
const list = { options: { listAllSubscriptions: {} } };

function expectedPaths(backend: string) {
  const paths = [
    'streams.streams/append',
    'streams.streams/batchappend',
    'streams.streams/read',
    'streams.streams/delete',
    'streams.streams/tombstone',
    'gossip.gossip/read',
    'monitoring.monitoring/stats',
    'server_features.serverfeatures/getsupportedmethods',
  ];

  if (backend === 'postgres') {
    paths.push(
      'operations.operations/startscavenge',
      'operations.operations/stopscavenge',
    );
  }

  return paths.map((path) => '/event_store.client.' + path).sort();
}

async function history(client: KurrentDBClient, stream: string) {
  const ids: string[] = [];

  for await (const { event } of client.readAll({
    fromPosition: START,
    maxCount: POSTGRES_SCAVENGE_BATCH_SIZE + 3,
    filter: streamNameFilter({ prefixes: [stream] }),
  })) {
    if (event?.streamId === stream) {
      ids.push(event.id);
    }
  }

  return ids;
}

async function readIds(client: KurrentDBClient, stream: string) {
  const ids: string[] = [];

  for await (const { event } of client.readStream(stream)) {
    if (event) {
      ids.push(event.id);
    }
  }

  return ids;
}

function append(client: Client, stream: string, id: string) {
  const rpc = (
    definitions['event_store.client.streams.Streams'] as ServiceDefinition
  ).Append;

  return new Promise<unknown>((resolve, reject) => {
    const writer = client.makeClientStreamRequest(
      rpc.path,
      rpc.requestSerialize,
      rpc.responseDeserialize,
      { deadline: Date.now() + 5000 },
      (err, res) => (err ? reject(err) : resolve(res)),
    );

    writer.write({
      options: {
        streamIdentifier: { streamName: Buffer.from(stream) },
        noStream: {},
      },
    });
    writer.end({
      proposedMessage: {
        id: { string: id },
        metadata: { type: 'first', 'content-type': 'application/json' },
        data: Buffer.from('{}'),
      },
    });
  });
}

for (const [name, setup] of [
  ['postgres', setupAdapterBackend],
  ['mongodb', setupMongoDBBackend],
  ['reference', setupKurrentDbBackend],
] as const) {
  describe('RPC capabilities: ' + name, () => {
    let backend: ScavengeCapableBackend;
    let client: Client;
    let proxy: Awaited<ReturnType<typeof startProbeProxy>> | undefined;
    let sdk: KurrentDBClient | undefined;

    async function connect() {
      let address = backend.getGrpcAddress();

      if (name !== 'reference') {
        const stats = backend.getStatsService?.();

        if (!stats) {
          throw new Error('Missing backend stats');
        }

        address = `127.0.0.1:${await getFreePort()}`;
        proxy = await startProbeProxy(address, backend.getGrpcAddress(), stats);
        sdk = KurrentDBClient.connectionString`kurrentdb://${address}?tls=false`;
      }

      client = new Client(address, credentials.createInsecure());
    }

    async function disconnect() {
      client?.close();

      try {
        await sdk?.dispose();
      } finally {
        if (proxy) {
          await shutdownProbeProxy(proxy);
        }

        proxy = undefined;
        sdk = undefined;
      }
    }

    beforeAll(async () => {
      backend = await setup();
      await connect();
    }, 120000);
    afterAll(async () => {
      try {
        await disconnect();
      } finally {
        await backend?.dispose();
      }
    }, 60000);

    it('reports the expected persistent subscription capabilities', async () => {
      const { methods } = (await call(
        client,
        'server_features.ServerFeatures',
        'GetSupportedMethods',
      )) as { methods: { serviceName: string; methodName: string }[] };
      const names = methods
        .filter((m) => m.serviceName.endsWith('.persistentsubscriptions'))
        .map((m) => m.methodName);

      if (name === 'reference') {
        expect(names).toContain('list');

        return;
      }

      expect(names).toEqual([]);
      expect(
        methods
          .map((m) => `/${m.serviceName}/${m.methodName}`.toLowerCase())
          .sort(),
      ).toEqual(expectedPaths(name));
    });

    it('lists subscriptions through the SDK only on the reference', async () => {
      const result = (
        sdk ?? backend.getClient()
      ).listAllPersistentSubscriptions();

      if (name === 'reference') {
        await expect(result).resolves.toEqual(expect.any(Array));
      } else {
        await expect(result).rejects.toThrow(/not implemented/i);
      }
    });

    it('checks List on the wire independently of feature discovery', async () => {
      const result = call(client, persistent, 'List', list);

      if (name === 'reference') {
        await expect(result).resolves.toHaveProperty('subscriptions');
      } else {
        await expect(result).rejects.toMatchObject({
          code: status.UNIMPLEMENTED,
        });
      }
    });

    if (name === 'reference') {
      return;
    }

    const rejected = Object.keys(grpcPolicy).filter(
      (path) => !expectedPaths(name).includes(path.toLowerCase()),
    );

    it.each(rejected)('rejects direct %s', async (path) => {
      const [service, method] = path
        .slice('/event_store.client.'.length)
        .split('/');
      const request =
        service === persistent
          ? { options }
          : { options: { scavengeId: 'missing' }, priority: 1 };

      await expect(
        call(client, service, method, request),
      ).rejects.toMatchObject({ code: status.UNIMPLEMENTED });
    });

    it('returns a live gossip member', async () => {
      expect(await call(client, 'gossip.Gossip', 'Read')).toMatchObject({
        members: [{ isAlive: true }],
      });
    });

    it('returns live process statistics', async () => {
      expect(
        await call(client, 'monitoring.Monitoring', 'Stats', {
          refreshTimePeriodInMs: 1000,
        }),
      ).toMatchObject({ stats: { 'proc-id': String(process.pid) } });
    });

    if (name === 'postgres') {
      it('stops a running scavenge after its in-flight batch and preserves the remaining history across restart', async () => {
        if (!sdk || !process.env.POSTGRES_URL) {
          throw new Error('Disposable PostgreSQL backend required');
        }

        const stream = 'cancel-' + randomUUID();
        const events = Array.from(
          { length: POSTGRES_SCAVENGE_BATCH_SIZE + 2 },
          (_, i) => jsonEvent({ type: 'item', data: { i } }),
        );

        await sdk.appendToStream(stream, events);
        await sdk.deleteStream(stream);
        expect(await history(sdk, stream)).toEqual(
          events.map((event) => event.id),
        );
        // Synchronization only: hold the DELETE until cancellation. Assert state via the public SDK.
        const gate = new PgClient({
          connectionString: process.env.POSTGRES_URL,
        });

        await gate.connect();

        try {
          await gate.query('BEGIN');
          await gate.query('LOCK TABLE stream_events IN SHARE MODE');
          const started = (await call(
            client,
            'operations.Operations',
            'StartScavenge',
            { options: { threadCount: 1 } },
          )) as { scavengeId: string };

          expect(started.scavengeId).toBeTruthy();
          await expect(
            call(client, 'operations.Operations', 'StopScavenge', {
              options: { scavengeId: started.scavengeId },
            }),
          ).resolves.toMatchObject({
            scavengeId: started.scavengeId,
            scavengeResult: 2,
          });
        } finally {
          await gate.end();
        }

        await disconnect();
        await backend.restart();
        await connect();
        expect(await history(sdk, stream)).toEqual(
          events.slice(-2).map((event) => event.id),
        );
      }, 60000);
    }

    it('preserves public writes, deletion states and discovery across restart', async () => {
      if (!sdk) {
        throw new Error('Public SDK required');
      }

      const stream = 'br01-' + randomUUID();
      const first = randomUUID();
      const next = jsonEvent({ type: 'second', data: { step: 2 } });
      const removed = stream + '-deleted';
      const tombstone = stream + '-tombstone';

      await expect(append(client, stream, first)).resolves.toHaveProperty(
        'success',
      );
      await sdk.appendToStream(stream, next, { streamState: 0n });

      for (const target of [removed, tombstone]) {
        await sdk.appendToStream(target, jsonEvent({ type: 'seed', data: {} }));
      }

      await sdk.deleteStream(removed);
      await sdk.tombstoneStream(tombstone);
      const discover = () =>
        call(client, 'server_features.ServerFeatures', 'GetSupportedMethods');
      const before = await discover();

      await disconnect();
      await backend.restart();
      await connect();
      expect(await discover()).toEqual(before);
      await expect(readIds(sdk, stream)).resolves.toEqual([first, next.id]);
      await expect(readIds(sdk, removed)).rejects.toBeInstanceOf(
        StreamNotFoundError,
      );
      await expect(readIds(sdk, tombstone)).rejects.toBeInstanceOf(
        StreamDeletedError,
      );
      await expect(
        call(client, persistent, 'Create', { options }),
      ).rejects.toMatchObject({ code: status.UNIMPLEMENTED });
      expect(await call(client, 'gossip.Gossip', 'Read')).toMatchObject({
        members: [{ isAlive: true }],
      });
      expect(
        await call(client, 'monitoring.Monitoring', 'Stats'),
      ).toMatchObject({ stats: { 'proc-id': String(process.pid) } });
      await expect(
        call(client, 'operations.Operations', 'StopScavenge', {
          options: { scavengeId: 'missing' },
        }),
      ).rejects.toMatchObject({
        code: name === 'postgres' ? status.NOT_FOUND : status.UNIMPLEMENTED,
      });
    }, 60000);
  });
}
