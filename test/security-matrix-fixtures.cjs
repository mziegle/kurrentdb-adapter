'use strict';
const { randomBytes } = process.getBuiltinModule('node:crypto');

// Callers cannot select a prefix: reuse could mutate an existing stream or user.
/** @param {...unknown} args */
function createFixtureNames(...args) {
  if (args.length) {
    throw new TypeError('Fixture prefixes cannot be supplied');
  }

  const prefix = `security-matrix-${randomBytes(16).toString('hex')}`;

  return Object.freeze({
    prefix,
    secured: `${prefix}-secured`,
    delete: `${prefix}-delete`,
    deleteAdmin: `${prefix}-delete-admin`,
    tombstone: `${prefix}-tombstone`,
    tombstoneAdmin: `${prefix}-tombstone-admin`,
    alice: `${prefix}-alice`,
    bob: `${prefix}-bob`,
    forbidden: `${prefix}-forbidden`,
    readers: `${prefix}-readers`,
  });
}

/** @param {string} address @returns {number} */
function loopbackPort(address) {
  const match = /^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(address);
  const port = Number(match?.[1]);

  if (!match || port > 65535) {
    throw new TypeError('Expected a loopback listener with a valid port');
  }

  return port;
}

/** @param {string} endpoint @param {string} listener @param {string} caFile */
function validateAdapterEndpoint(endpoint, listener, caFile) {
  const port = loopbackPort(listener);
  const url = new URL(endpoint);

  if (url.protocol !== 'kurrentdb:' || url.hostname !== 'localhost' || Number(url.port) !== port || url.username || url.password || url.pathname || url.hash || !caFile || url.searchParams.size !== 2 || url.searchParams.get('tls') !== 'true' || url.searchParams.get('tlsCaFile') !== caFile) {
    throw new TypeError('Expected the matching loopback TLS adapter endpoint and CA');
  }
}

module.exports = { createFixtureNames, loopbackPort, validateAdapterEndpoint };
