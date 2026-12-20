import test from 'node:test';
import assert from 'node:assert/strict';
import { errorDiagnostic } from '../../dist/lab/worker/workload.js';

test('error diagnostics retain bounded constructor and numeric code, never messages or arbitrary fields', () => {
  const error = new TypeError('secret payload');

  error.code = 14;
  error.details = 'secret';
  const bridgeError = new Error('UnavailableError');

  bridgeError.name = 'UnavailableError';
  assert.deepEqual(errorDiagnostic(bridgeError), {
    errorType: 'Error',
    errorName: 'UnavailableError',
  });
  assert.deepEqual(errorDiagnostic(error), {
    errorType: 'TypeError',
    errorName: 'TypeError',
    errorCode: 14,
  });
  assert.deepEqual(
    errorDiagnostic({
      constructor: { name: 'secret / invalid' },
      code: 'secret',
    }),
    { errorType: 'Error' },
  );
});
