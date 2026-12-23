/* eslint-disable typescript/no-require-imports, typescript/no-unsafe-member-access, typescript/no-unsafe-assignment, typescript/no-unsafe-call, typescript/no-unsafe-return, stylistic/padding-line-between-statements -- This standalone CommonJS harness is untyped. */
'use strict';
// SDK and gRPC diagnostic logging can include sensitive connection details.
for (const name of ['DEBUG', 'NODE_DEBUG', 'GRPC_TRACE', 'GRPC_VERBOSITY']) {
  delete process.env[name];
}
const { KurrentDBClient, START } = require('@kurrent/kurrentdb-client');
const {
  parseConnectionString,
} = require('@kurrent/kurrentdb-client/dist/Client/parseConnectionString');

// Treat transport failures and unsupported RPCs as errors, never as access denial.
function classify(error) {
  return error &&
    (error.code === 16 || error.code === 7 || error.type === 'access-denied')
    ? 'denied'
    : 'error';
}

function verdict(reference, adapter) {
  const expected = { valid: 'ok', invalid: 'denied', anonymous: 'denied' };

  return Object.keys(expected).every(
    (k) => reference[k] === expected[k] && adapter[k] === reference[k],
  );
}

async function probe(url, credential) {
  const client = KurrentDBClient.connectionString([url]);

  try {
    const options = {
      fromPosition: START,
      maxCount: 1,
      deadline: new Date(Date.now() + 5000),
    };

    if (credential) {
      options.credentials = credential;
    }
    for await (const _ignored of client.readAll(options)) {
      break;
    }

    return 'ok';
  } catch (error) {
    return classify(error);
  } finally {
    await client.dispose();
  }
}

function checkedUrl(value) {
  const fail = () => {
    throw new Error('Invalid TLS endpoint');
  };

  if (!value.startsWith('kurrentdb://') || /[\s#@]/.test(value)) {
    fail();
  }
  const parts = value.split('?');

  if (parts.length !== 2) {
    fail();
  }
  const seen = new Set();

  for (const pair of parts[1].split('&')) {
    const match = /^([a-zA-Z_-]+)=([^&?]+)$/.exec(pair);

    if (!match) {
      fail();
    }
    const key = match[1].toLowerCase().replace(/[_-]/g, '');

    if (!['tls', 'tlscafile', 'tlsverifycert'].includes(key) || seen.has(key)) {
      fail();
    }
    if ((key === 'tls' || key === 'tlsverifycert') && match[2] !== 'true') {
      fail();
    }
    seen.add(key);
  }

  if (!seen.has('tls') || !seen.has('tlscafile')) {
    fail();
  }
  const options = parseConnectionString(value);

  if (
    options.tls !== true ||
    !options.tlsCAFile ||
    options.tlsVerifyCert === false ||
    options.defaultCredentials ||
    options.hosts.length !== 1
  ) {
    fail();
  }
  return value;
}

async function main() {
  if (process.env.SECURITY_DISPOSABLE !== 'yes') {
    throw new Error(
      'Set SECURITY_DISPOSABLE=yes only for isolated disposable test systems',
    );
  }
  const urls = [
    checkedUrl(process.env.SECURITY_REFERENCE_URL || ''),
    checkedUrl(process.env.SECURITY_ADAPTER_URL || ''),
  ];
  const {
    SECURITY_USER: username,
    SECURITY_PASSWORD: password,
    SECURITY_INVALID_PASSWORD: invalid,
  } = process.env;

  if (!username || !password || !invalid || password === invalid) {
    throw new Error(
      'Set SECURITY_USER, SECURITY_PASSWORD and distinct SECURITY_INVALID_PASSWORD',
    );
  }
  const results = [];

  for (const url of urls) {
    const valid = await probe(url, { username, password });
    const invalidResult = await probe(url, { username, password: invalid });
    const anonymous = await probe(url);

    results.push({ valid, invalid: invalidResult, anonymous });
  }

  console.log(
    JSON.stringify(
      {
        reference: results[0],
        adapter: results[1],
        match: verdict(...results),
      },
      null,
      2,
    ),
  );

  if (!verdict(...results)) {
    process.exitCode = 1;
  }
}

if (require.main === module) {
  main().catch(() => {
    console.error(
      'Security differential setup failed; check required settings and TLS endpoints.',
    );
    process.exitCode = 2;
  });
}
module.exports = { classify, verdict, checkedUrl };
