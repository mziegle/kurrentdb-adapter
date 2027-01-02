/* oxlint-disable typescript/no-require-imports -- CommonJS test worker */
// One instrumented append per disposable process. No production switches.
const { once } = require('node:events');
const { bootstrap } = require('../../src/main');

process.once('disconnect', () => process.exit(1));
const role = process.env.TEST_ROLE;

/** @template T
 * @param {()=>Promise<T>} run */
async function commit(run) {
  if (role === 'hold') {
    const released = once(process, 'message');

    process.send('held');
    const [command] = /** @type {unknown[]} */ (await released);

    if (command !== 'release') {
      throw new Error('Invalid release');
    }
  }

  const result = await run();

  if (role === 'lose') {
    // The driver confirmed COMMIT. Terminate before the service can reply.
    process.send('committed', () => process.exit(73));
    await new Promise(() => {});
  }

  return result;
}

function postgres() {
  const { Client } = require('pg');
  // oxlint-disable-next-line typescript/unbound-method -- forwarded with the original receiver
  const query = Client.prototype.query;

  Client.prototype.query = function (...args) {
    if (args[0] === 'COMMIT') {
      return commit(() => query.apply(this, args));
    }

    return query.apply(this, args);
  };
}

function mongo() {
  const { ClientSession, Collection, MongoServerError } = require('mongodb');
  // oxlint-disable-next-line typescript/unbound-method -- forwarded with the original receiver
  const finish = ClientSession.prototype.commitTransaction;

  ClientSession.prototype.commitTransaction = function (...args) {
    return commit(() => finish.apply(this, args));
  };

  // oxlint-disable-next-line typescript/unbound-method -- forwarded with the original receiver
  const update = Collection.prototype.findOneAndUpdate;
  let reported = false;

  Collection.prototype.findOneAndUpdate = async function (...args) {
    try {
      return /** @type {unknown} */ (await update.apply(this, args));
    } catch (error) {
      if (
        !reported &&
        role === 'peer' &&
        this.collectionName === 'counters' &&
        /** @type {import('mongodb').FindOneAndUpdateOptions} */ (
          args[2]
        )?.session?.inTransaction() &&
        error instanceof MongoServerError &&
        error.code === 112
      ) {
        reported = true;
        process.send('blocked');
      }

      throw error;
    }
  };
}

bootstrap()
  .then(() => {
    if (process.env.EVENT_STORE_BACKEND === 'postgres') {
      postgres();
    } else {
      mongo();
    }

    process.send('ready');
  })
  .catch(() => process.exit(2));
