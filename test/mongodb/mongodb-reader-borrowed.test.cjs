/* oxlint-disable typescript/no-require-imports -- These executable .cjs tests require CommonJS loading. */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { GenericContainer, Wait } = require('testcontainers');

require('ts-node/register');
const {
  MongoInfrastructureService,
} = require('../../src/mongodb/mongodb-infrastructure.service');
const {
  MongoEventStoreReader,
} = require('../../src/mongodb/mongodb-event-store-reader');

void test(
  'borrowed reader preserves the caller snapshot and session',
  { timeout: 120000 },
  async () => {
    const container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    let infrastructure, session;

    try {
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0, init.output);
      const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;

      infrastructure = new MongoInfrastructureService(uri, 'reader_snapshot');
      await infrastructure.connect();
      const client = infrastructure.getClient();
      const db = client.db('reader_snapshot');

      session = client.startSession();
      const reader = new MongoEventStoreReader(
        infrastructure,
        undefined,
        () => false,
        async (work) => work({ cleanup: 'complete' }),
        async (cursor, _cleanup, work) => {
          try {
            return await work();
          } finally {
            await cursor.close();
          }
        },
        async (_cleanup, work) => work(),
      );
      const request = {
        options: {
          stream: { streamIdentifier: { streamName: Buffer.from('missing') } },
          count: 1,
        },
      };

      await assert.rejects(
        reader.readWithSession(request, session),
        /caller-owned transaction/,
      );
      session.startTransaction({ readConcern: { level: 'snapshot' } });
      await db.collection('streams').findOne({ _id: 'missing' }, { session });
      await db.collection('streams').insertOne({ _id: 'missing' });
      await db.collection('stream_events').insertOne({
        streamName: 'missing',
        generation: 0,
        revision: 0,
        position: 0,
      });
      const responses = await reader.readWithSession(request, session);

      assert.deepEqual(
        await reader.readWithSession(
          { options: { all: { start: {} }, count: 1 } },
          session,
        ),
        [],
      );
      assert.ok(responses[0].streamNotFound);
      assert.equal(session.inTransaction(), true);
      await session.commitTransaction();
      assert.equal(session.hasEnded, false);
      assert.ok(await db.collection('streams').findOne({ _id: 'missing' }));

      const metadataStream = '$$snapshot-metadata';
      /** @param {number} revision */
      const event = (revision) => ({
        streamName: metadataStream,
        generation: 0,
        revision,
        position: revision + 10,
        eventId: `00000000-0000-4000-8000-00000000000${revision}`,
        createdAt: new Date(),
        metadata: { type: '$metadata', 'content-type': 'application/json' },
        customMetadata: Buffer.alloc(0),
        data: Buffer.from('{}'),
      });

      await db
        .collection('streams')
        .insertOne({ _id: metadataStream, revision: 0 });
      await db.collection('stream_events').insertOne(event(0));
      session.startTransaction({ readConcern: { level: 'snapshot' } });
      await db
        .collection('streams')
        .findOne({ _id: metadataStream }, { session });
      await client.withSession((writer) =>
        writer.withTransaction(async () => {
          await db
            .collection('streams')
            .updateOne(
              { _id: metadataStream },
              { $set: { revision: 1 } },
              { session: writer },
            );
          await db
            .collection('stream_events')
            .insertOne(event(1), { session: writer });
        }),
      );
      const metadataRequest = {
        options: {
          stream: {
            streamIdentifier: { streamName: Buffer.from(metadataStream) },
            start: {},
          },
          count: 10,
        },
      };
      const oldSnapshot = await reader.readWithSession(
        metadataRequest,
        session,
      );

      assert.deepEqual(
        oldSnapshot.map((x) => Number(x.event.event.streamRevision)),
        [0],
      );
      await session.commitTransaction();
      const fresh = await reader.read(metadataRequest);

      assert.deepEqual(
        fresh.map((x) => Number(x.event.event.streamRevision)),
        [1],
      );
      assert.equal(
        await db
          .collection('stream_events')
          .countDocuments({ streamName: metadataStream }),
        2,
      );
    } finally {
      await session?.endSession();
      await infrastructure?.close();
      await container.stop();
    }
  },
);
