import { MongoClient } from 'mongodb';
import {
  GenericContainer,
  getContainerRuntimeClient,
  StartedTestContainer,
  Wait,
} from 'testcontainers';
import { getFreePort } from '../util/get-free-port';

class ReplicaSetNetworkContainer extends GenericContainer {
  publishReplicaSetPorts(ports: number[]): this {
    this.withExposedPorts(
      ...ports.map((port) => ({ container: port, host: port })),
    );
    this.hostConfig.PortBindings = Object.fromEntries(
      ports.map((port) => [
        `${port}/tcp`,
        [{ HostIp: '127.0.0.1', HostPort: String(port) }],
      ]),
    );

    return this;
  }
}

export async function startMongoElectionFixture({
  enableTestCommands = false,
} = {}) {
  const ports: number[] = [];

  while (ports.length < 3) {
    const port = await getFreePort();

    if (!ports.includes(port)) {
      ports.push(port);
    }
  }

  const runtime = await getContainerRuntimeClient();
  const containers: StartedTestContainer[] = [];
  let networkOwner: StartedTestContainer | undefined;
  const addresses = ports.map((port) => `127.0.0.1:${port}`);
  const uri = `mongodb://${addresses.join(',')}/?replicaSet=rs0&serverSelectionTimeoutMS=30000&heartbeatFrequencyMS=500`;

  function directClient(index: number, socketTimeoutMS = 1000) {
    return new MongoClient(
      `mongodb://${addresses[index]}/?directConnection=true&serverSelectionTimeoutMS=1000&connectTimeoutMS=1000&socketTimeoutMS=${socketTimeoutMS}`,
    );
  }

  async function stop() {
    try {
      await Promise.all(containers.map((container) => container.stop()));
    } finally {
      await networkOwner?.stop();
    }
  }

  async function primary(excluded?: number): Promise<number> {
    const deadline = Date.now() + 60_000;
    const observations = new Map<string, string>();

    while (Date.now() < deadline) {
      for (const [index, address] of addresses.entries()) {
        if (index === excluded) {
          continue;
        }

        const probe = directClient(index);

        try {
          const result = await probe.db('admin').command({ hello: 1 });

          if (result.isWritablePrimary === true) {
            return index;
          }

          observations.set(
            address,
            `secondary=${String(result.secondary)}, primary=${String(result.primary)}`,
          );
        } catch (error) {
          observations.set(address, String(error));
        } finally {
          await probe.close();
        }
      }

      await new Promise((resolve) => setTimeout(resolve, 250));
    }

    const details = [...observations].map(
      ([address, state]) => `${address}: ${state}`,
    );

    throw new Error(
      `Timed out waiting for a replica-set primary\n${details.join('\n')}`,
    );
  }

  try {
    // Keep host port forwarding outside the containers that can be paused.
    networkOwner = await new ReplicaSetNetworkContainer('mongo:7')
      .publishReplicaSetPorts(ports)
      .withEntrypoint(['/bin/sh', '-c'])
      .withCommand(['echo "Replica set network ready"; exec sleep infinity'])
      .withWaitStrategy(Wait.forLogMessage('Replica set network ready'))
      .start();

    for (const port of ports) {
      // Members and host clients use the same advertised loopback addresses.
      const container = await new GenericContainer('mongo:7')
        .withNetworkMode(`container:${networkOwner.getId()}`)
        .withCommand([
          'mongod',
          '--replSet',
          'rs0',
          '--bind_ip_all',
          '--port',
          String(port),
          ...(enableTestCommands
            ? ['--setParameter', 'enableTestCommands=1']
            : []),
        ])
        .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
        .start();

      containers.push(container);
    }

    const members = addresses.map((host, _id) => ({ _id, host }));
    const result = await containers[0].exec([
      'mongosh',
      '--quiet',
      '--port',
      String(ports[0]),
      '--eval',
      `const r = rs.initiate(${JSON.stringify({ _id: 'rs0', members })}); if (!r.ok) throw new Error(JSON.stringify(r));`,
    ]);

    if (result.exitCode !== 0) {
      throw new Error(result.output);
    }

    await primary();
  } catch (error) {
    await stop();
    throw error;
  }

  return {
    uri,
    primary,
    async setReplicationPaused(index: number, paused: boolean) {
      const probe = directClient(index, 20_000);

      try {
        const admin = probe.db('admin');
        const result: { count?: unknown } = await admin.command({
          configureFailPoint: 'stopReplProducer',
          mode: paused ? 'alwaysOn' : 'off',
        });

        if (paused) {
          if (typeof result.count !== 'number') {
            throw new Error('MongoDB did not report the failpoint entry count');
          }

          await admin.command({
            waitForFailPoint: 'stopReplProducer',
            timesEntered: result.count + 1,
            maxTimeMS: 15_000,
          });
        }
      } finally {
        await probe.close();
      }
    },
    async rollbackId(index: number) {
      const probe = directClient(index);

      try {
        const { rbid }: { rbid?: unknown } = await probe
          .db('admin')
          .command({ replSetGetRBID: 1 });

        if (typeof rbid !== 'number') {
          throw new Error('MongoDB did not report a rollback ID');
        }

        return rbid;
      } finally {
        await probe.close();
      }
    },
    async pause(index: number) {
      await runtime.container.getById(containers[index].getId()).pause();
    },
    async unpause(index: number) {
      await runtime.container.getById(containers[index].getId()).unpause();
    },
    stop,
  };
}
