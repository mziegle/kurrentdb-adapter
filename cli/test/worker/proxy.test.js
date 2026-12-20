import test from 'node:test';
import assert from 'node:assert/strict';
import { cleanup, apply } from '../../dist/lab/worker/proxy.js';

test('cleanup verifies readback and restores on fault-operation errors', async () => {
  const state = {
    name: 'adapter',
    upstream: 'adapter:2113',
    listen: '[::]:2113',
    enabled: false,
    toxics: [{ name: 'fault' }],
  };

  const api = async (path, method, data) => {
    if (method === 'DELETE') {
      state.toxics = [];
    }

    if (method === 'POST') {
      state.enabled = data.enabled;
    }

    return structuredClone(state);
  };

  await cleanup(api);
  assert.equal(state.enabled, true);
  assert.equal(state.toxics.length, 0);
  const lying = async () => ({ ...state, enabled: false });

  await assert.rejects(() => cleanup(lying), /not restored/);
  await assert.rejects(() => apply('external', api), /Unsupported/);
  state.upstream = 'external:1234';
  await assert.rejects(() => cleanup(api), /allowlist/);
});

test('activation verifies enabled state and full toxic configuration', async () => {
  for (const type of ['latency', 'timeout']) {
    const expected = {
      name: `lab-${type}`,
      type,
      stream: 'downstream',
      toxicity: 1,
      attributes:
        type === 'latency' ? { latency: 200, jitter: 50 } : { timeout: 500 },
    };

    const fixture = (mutate) => {
      let activated = false;

      return async (path, method, data) => {
        if (method === 'POST') {
          assert.deepEqual(data, expected);
          activated = true;

          return {};
        }

        const state = {
          name: 'adapter',
          upstream: 'adapter:2113',
          listen: '[::]:2113',
          enabled: true,
          toxics: [],
        };

        if (activated) {
          state.toxics = [structuredClone(expected)];
          mutate(state);
        }

        return state;
      };
    };

    await apply(
      type,
      fixture(() => {}),
    );

    for (const mutate of [
      (s) => {
        s.enabled = false;
      },
      (s) => {
        s.toxics[0].stream = 'upstream';
      },
      (s) => {
        s.toxics[0].toxicity = 0;
      },
      (s) => {
        s.toxics[0].attributes[type === 'latency' ? 'latency' : 'timeout'] = 1;
      },
      (s) => {
        s.toxics[0].attributes = {};
      },
    ]) {
      await assert.rejects(
        () => apply(type, fixture(mutate)),
        /readback mismatch/,
      );
    }

    if (type === 'latency') {
      await assert.rejects(
        () =>
          apply(
            type,
            fixture((s) => {
              s.toxics[0].attributes.jitter = 0;
            }),
          ),
        /readback mismatch/,
      );
    }
  }
});
