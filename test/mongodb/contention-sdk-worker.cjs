// Separate SDK promise bank per writer; no raw gRPC.
// CommonJS is required for this Node worker.
// eslint-disable-next-line @typescript-eslint/no-require-imports
const { KurrentDBClient, jsonEvent, WrongExpectedVersionError, NO_STREAM } = require('@kurrent/kurrentdb-client');
const client = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${process.env.TEST_PORT}?tls=false`;

// No parent remains to receive results; stop this worker and its SDK handles.
process.once('disconnect', () => {
  process.exit(0);
});

/** @param {unknown} message */
function isAppend(message) {
  if (typeof message !== 'object' || message === null || !('kind' in message) || message.kind !== 'append' || !('id' in message) || typeof message.id !== 'string' || !('stream' in message) || typeof message.stream !== 'string' || !('revision' in message) || (typeof message.revision !== 'string' && typeof message.revision !== 'number') || !('event' in message) || typeof message.event !== 'object' || message.event === null || !('id' in message.event) || typeof message.event.id !== 'string' || !('data' in message.event)) {
    return false;
  }

  return true;
}

process.on('message', (message) => {
  if (!isAppend(message)) {
    return;
  }

  void append(message);
});

/** @param {{ id: string, stream: string, revision: string | number, event: { id: string, data: unknown } }} message */
async function append(message) {
  try {
    const event = jsonEvent({
      id: message.event.id,
      type: 'candidate',
      data: message.event.data,
    });
    const result = await client.appendToStream(message.stream, event, {
      streamState: message.revision === 'NO_STREAM' ? NO_STREAM : BigInt(message.revision),
      deadline: 15000,
    });

    process.send({
      kind: 'result',
      id: message.id,
      value: {
        nextExpectedRevision: String(result.nextExpectedRevision),
        position: {
          commit: String(result.position.commit),
          prepare: String(result.position.prepare),
        },
      },
    });
  } catch (error) {
    process.send({
      kind: 'result',
      id: message.id,
      error: {
        name: error instanceof Error ? error.name : undefined,
        errorType: error instanceof Error ? error.constructor.name : undefined,
        message: error instanceof Error ? error.message : undefined,
        wrongExpectedVersion: error instanceof WrongExpectedVersionError,
      },
    });
  }
}
