'use strict';
// Requires fresh isolated disposable databases and the runner's own listeners.
// SECURITY_DISPOSABLE is an operator assertion, not proof of ownership.

async function main() {
  const assert = await import('node:assert/strict');
  const https = await import('node:https');
  const tls = await import('node:tls');
  const fs = await import('node:fs');
  const path = await import('node:path');
  const grpc = await import('@grpc/grpc-js');
  const loader = await import('@grpc/proto-loader');
  const { createFixtureNames, loopbackPort, validateAdapterEndpoint } = await import('./security-matrix-fixtures.cjs');

  assert.equal(process.env.SECURITY_DISPOSABLE, 'yes');
  validateAdapterEndpoint(process.env.SECURITY_ADAPTER_URL ?? '', process.env.GRPC_URL ?? '', process.env.SECURITY_CA_FILE ?? '');
  loopbackPort(process.env.INTERNAL_GRPC_URL ?? '');
  assert.notEqual(process.env.INTERNAL_GRPC_URL, process.env.GRPC_URL);
  const [host, rawPort] = (process.env.GRPC_URL ?? '').split(':');

  assert.equal(host, '127.0.0.1');
  assert.match(process.env.INTERNAL_GRPC_URL ?? '', /^127\.0\.0\.1:[1-9]\d*$/);
  const port = Number(rawPort);
  const ca = fs.readFileSync(process.env.SECURITY_CA_FILE ?? '');
  /** @param {string} method @param {string} route */
  const get = (method, route) => new Promise((resolve, reject) => {
    const req = https.request({ host, port, path: route, method, ca, servername: 'localhost', agent: false, timeout: 3000 }, (res) => {
      res.resume(); res.on('end', () => resolve(res.statusCode));
    });

    req.on('timeout', () => req.destroy(new Error('HTTP timeout')));
    req.on('error', reject); req.end();
  });

  for (const route of ['/info', '/info/options', '/gossip', '/stats', '/metrics', '/ping', '/unknown']) {
    assert.equal(await get('GET', route), 403, route);
    assert.equal(await get('POST', route), 403, route);
  }

  assert.equal(await get('GET', '/health/live'), 204);
  assert.equal(await get('HEAD', '/health/live'), 204);
  assert.equal(await get('POST', '/health/live'), 403);
  const fragmented = await /** @type {Promise<string>} */ (new Promise((resolve, reject) => {
    const socket = tls.connect({host, port, ca, servername: 'localhost'}, () => {
      socket.write('GET /hea');
      setTimeout(() => socket.write('lth/live HTTP/1.1\r\nHost: localhost\r\n\r\n'), 20);
    });
    let data = '';

    socket.setTimeout(3000, () => socket.destroy(new Error('fragment timeout')));
    socket.on('data', chunk => { data += chunk.toString(); }); socket.on('end', () => resolve(data)); socket.on('error', reject);
  }));

  assert.match(fragmented, /^HTTP\/1\.1 204 /);
  const dir = path.join(process.cwd(), 'proto/Grpc');
  const root = grpc.loadPackageDefinition(loader.loadSync(path.join(dir, 'gossip.proto'), {includeDirs: [dir]}));
  const typedRoot = /** @type {{event_store: {client: {gossip: {Gossip: new (address: string, credentials: import('@grpc/grpc-js').ChannelCredentials, options: object) => import('@grpc/grpc-js').Client & {read: (request: object, metadata: import('@grpc/grpc-js').Metadata, options: object, callback: (error: import('@grpc/grpc-js').ServiceError | null) => void) => void}}}}}} */ (/** @type {unknown} */ (root));
  const Gossip = typedRoot.event_store.client.gossip.Gossip;

  for (const [address, creds] of /** @type {[string, import('@grpc/grpc-js').ChannelCredentials][]} */ ([
    [process.env.INTERNAL_GRPC_URL, grpc.credentials.createInsecure()],
    [process.env.GRPC_URL, grpc.credentials.createSsl(ca)],
  ])) {
    const client = new Gossip(address, creds, {'grpc.ssl_target_name_override': 'localhost'});

    try {
      const code = await /** @type {Promise<number>} */ (new Promise(resolve => client.read({}, new grpc.Metadata(), {deadline: Date.now() + 3000}, error => resolve(error?.code ?? 0))));

      assert.equal(code, grpc.status.PERMISSION_DENIED, address);
    } finally { client.close(); }
  }

  // Seed independent, randomly named fixtures; do not rely on another process's names.

  const { KurrentDBClient, jsonEvent } = await import('@kurrent/kurrentdb-client');
  const names = createFixtureNames();
  const password = process.env.SECURITY_PASSWORD;

  assert.ok(password);
  const sdk = KurrentDBClient.connectionString([process.env.SECURITY_ADAPTER_URL]);
  const usersRoot = grpc.loadPackageDefinition(loader.loadSync(path.join(dir, 'users.proto'), {includeDirs: [dir], keepCase: true}));
  const typedUsersRoot = /** @type {{event_store: {client: {users: {Users: new (address: string, credentials: import('@grpc/grpc-js').ChannelCredentials, options: object) => import('@grpc/grpc-js').Client & {create: (request: {options: {login_name: string, password: string, full_name: string, groups: string[]}}, metadata: import('@grpc/grpc-js').Metadata, options: object, callback: (error: import('@grpc/grpc-js').ServiceError | null, result: object) => void) => void}}}}}} */ (/** @type {unknown} */ (usersRoot));
  const users = new typedUsersRoot.event_store.client.users.Users(process.env.GRPC_URL, grpc.credentials.createSsl(ca), {'grpc.ssl_target_name_override': 'localhost'});
  const adminMetadata = new grpc.Metadata();

  adminMetadata.set('authorization', 'Basic ' + Buffer.from(`admin:${password}`).toString('base64'));

  try {
    for (const [login, groups] of /** @type {[string, string[]][]} */ ([[names.alice, [names.readers]], [names.bob, []]])) {
      await new Promise((resolve, reject) => users.create({options: {login_name: login, password, full_name: login, groups}}, adminMetadata, {deadline: Date.now() + 5000}, (error, result) => error ? reject(error) : resolve(result)));
    }

    const options = {credentials: {username: 'admin', password}, deadline: new Date(Date.now() + 5000)};

    await sdk.appendToStream(names.secured, jsonEvent({type: 'security-contract', data: {fixture: true}}), options);
    await sdk.setStreamMetadata(names.secured, {acl: {readRoles: [names.readers]}}, options);
  } finally {
    users.close();
    await sdk.dispose();
  }

  // Check the same valid request at both actual listener addresses.
  const streamRoot = grpc.loadPackageDefinition(loader.loadSync(path.join(dir, 'streams.proto'), {includeDirs: [dir], keepCase: true}));
  const typedStreamRoot = /** @type {{event_store: {client: {streams: {Streams: new (address: string, credentials: import('@grpc/grpc-js').ChannelCredentials, options: object) => import('@grpc/grpc-js').Client & {read: (request: object, metadata: import('@grpc/grpc-js').Metadata, options: object) => import('@grpc/grpc-js').ClientReadableStream<{event?: unknown}>}}}}}} */ (/** @type {unknown} */ (streamRoot));
  const Streams = typedStreamRoot.event_store.client.streams.Streams;

  for (const [address, creds] of /** @type {[string, import('@grpc/grpc-js').ChannelCredentials][]} */ ([
    [process.env.INTERNAL_GRPC_URL, grpc.credentials.createInsecure()],
    [process.env.GRPC_URL, grpc.credentials.createSsl(ca)],
  ])) {
    const client = new Streams(address, creds, {'grpc.ssl_target_name_override': 'localhost'});
    /** @param {string | undefined} user @param {string | undefined} password */
    const read = (user, password) => new Promise(resolve => {
      const metadata = new grpc.Metadata();

      if (user) {
        metadata.set('authorization', 'Basic ' + Buffer.from(`${user}:${password}`).toString('base64'));
      }

      const call = client.read({options: {stream: {stream_identifier: {stream_name: Buffer.from(names.secured)}, start: {}}, count: 1, no_filter: {}, uuid_option: {string: {}}}}, metadata, {deadline: Date.now() + 5000});
      let event = false;

      call.on('data', /** @param {{event?: unknown}} data */ (data) => {
        if (data.event) {
          event = true;
        }
      });
      call.on('error', /** @param {import('@grpc/grpc-js').ServiceError} error */ (error) => resolve({code: error.code, event}));
      call.on('end', () => resolve({code: 0, event}));
    });

    try {
      assert.deepEqual(await read(names.alice, process.env.SECURITY_PASSWORD), {code: 0, event: true}, address);
      assert.deepEqual(await read(names.bob, process.env.SECURITY_PASSWORD), {code: grpc.status.PERMISSION_DENIED, event: false}, address);
      assert.deepEqual(await read(names.alice, process.env.SECURITY_INVALID_PASSWORD), {code: grpc.status.UNAUTHENTICATED, event: false}, address);
      assert.deepEqual(await read(undefined, undefined), {code: grpc.status.PERMISSION_DENIED, event: false}, address);
    } finally { client.close(); }
  }

  console.log('secure proxy network PASS');
}

main().catch(() => { console.error('Secure proxy network test failed'); process.exitCode = 1; });
