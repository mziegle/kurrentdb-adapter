import { ServerFeaturesController } from './server-features.controller';

describe('server feature advertisement', () => {
  const originalBackend = process.env.EVENT_STORE_BACKEND;
  const originalScavenge = process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE;

  afterEach(() => {
    if (originalBackend === undefined) {
      delete process.env.EVENT_STORE_BACKEND;
    } else {
      process.env.EVENT_STORE_BACKEND = originalBackend;
    }

    if (originalScavenge === undefined) {
      delete process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE;
    } else {
      process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE = originalScavenge;
    }
  });

  it.each(['postgres', 'mongodb'])(
    'lists only implemented %s methods',
    (backend) => {
      process.env.EVENT_STORE_BACKEND = backend;
      delete process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE;
      const response = new ServerFeaturesController().getSupportedMethods({});
      const methods = response.methods
        .map((m) => `${m.serviceName.split('.').pop()}/${m.methodName}`)
        .sort();

      expect(methods).toEqual(
        [
          'streams/append',
          'streams/batchappend',
          'streams/delete',
          'streams/read',
          'streams/tombstone',
          'serverfeatures/getsupportedmethods',
          'gossip/read',
          'monitoring/stats',
          ...(backend === 'postgres'
            ? ['operations/startscavenge', 'operations/stopscavenge']
            : []),
        ].sort(),
      );
      expect(
        response.methods.find((m) => m.methodName === 'batchappend')?.features,
      ).toEqual(['deadline_duration']);
      expect(response.eventStoreServerVersion).toBe('24.0.0');
    },
  );

  it('includes both scavenge methods with explicit MongoDB opt-in', () => {
    process.env.EVENT_STORE_BACKEND = 'mongodb';
    process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE = 'true';
    expect(
      new ServerFeaturesController()
        .getSupportedMethods({})
        .methods.filter(
          (m) => m.serviceName === 'event_store.client.operations.operations',
        )
        .map((m) => m.methodName)
        .sort(),
    ).toEqual(['startscavenge', 'stopscavenge']);
  });
});
