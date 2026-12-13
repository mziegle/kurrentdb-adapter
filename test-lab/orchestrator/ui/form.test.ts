import test from 'node:test';
import assert from 'node:assert/strict';
import { JSDOM } from 'jsdom';
import { createServer } from 'vite';
import React, { act } from 'react';
import { createRoot } from 'react-dom/client';

test('coordinated and individual start buttons send their profiles', async () => {
  const dom = new JSDOM('<div id="root"></div>', {
    url: 'http://localhost:3000/',
  });
  const previous = {
    window: globalThis.window,
    document: globalThis.document,
    navigator: Object.getOwnPropertyDescriptor(globalThis, 'navigator'),
    fetch: globalThis.fetch,
    HTMLElement: globalThis.HTMLElement,
    Element: globalThis.Element,
    Node: globalThis.Node,
    act: globalThis.IS_REACT_ACT_ENVIRONMENT,
  };

  globalThis.window = dom.window;
  globalThis.document = dom.window.document;
  globalThis.HTMLElement = dom.window.HTMLElement;
  globalThis.Element = dom.window.Element;
  globalThis.Node = dom.window.Node;
  Object.defineProperty(globalThis, 'navigator', {
    configurable: true,
    value: dom.window.navigator,
  });
  globalThis.IS_REACT_ACT_ENVIRONMENT = true;
  const calls = [];

  globalThis.fetch = async (path, options) => {
    calls.push({ path, options });

    return {
      ok: true,
      json: async () =>
        path === '/api/clients'
          ? {
              clients: Array.from({ length: 6 }, (_, index) => ({
                id: `client-${index + 1}`,
                reachable: true,
                state: 'idle',
              })),
              tests: [],
            }
          : { phase: 'running' },
    };
  };

  const server = await createServer({
    server: { middlewareMode: true },
    appType: 'custom',
  });
  const root = createRoot(document.getElementById('root'));

  try {
    const { default: App } = await server.ssrLoadModule('/src/App.tsx');

    await act(async () => root.render(React.createElement(App)));
    const clientTwoProfile = document.querySelector(
      'select[aria-label="client-2 Profil für nächsten Start"]',
    );

    assert.ok(clientTwoProfile);
    await act(async () => {
      clientTwoProfile.value = 'subscriptions';
      clientTwoProfile.dispatchEvent(
        new dom.window.Event('change', { bubbles: true }),
      );
    });

    const button = [...document.querySelectorAll('button')].find(
      (item) => item.textContent === 'Auswahl starten',
    );

    assert.ok(button);
    assert.equal(button.type, 'submit');
    await act(async () => button.click());
    const request = calls.find((call) => call.path === '/api/tests');

    assert.ok(request);
    assert.equal(request.options.method, 'POST');
    const body = JSON.parse(request.options.body);

    assert.deepEqual(
      body.clients,
      Array.from({ length: 6 }, (_, index) => `client-${index + 1}`),
    );
    assert.deepEqual(Object.keys(body.profiles), body.clients);
    assert.equal(body.profiles['client-1'].name, 'read-heavy');
    assert.equal(body.profiles['client-2'].name, 'subscriptions');
    assert.equal(body.profiles['client-3'].name, 'burst');

    const individual = [...document.querySelectorAll('button')].find(
      (item) => item.textContent === 'Start',
    );

    assert.ok(individual);
    await act(async () => individual.click());
    const individualRequest = calls.find(
      (call) => call.path === '/api/clients/client-1/start',
    );

    assert.ok(individualRequest);
    assert.equal(individualRequest.options.method, 'POST');
    assert.equal(JSON.parse(individualRequest.options.body).name, 'read-heavy');
  } finally {
    await act(async () => root.unmount());
    await server.close();
    dom.window.close();
    globalThis.window = previous.window;
    globalThis.document = previous.document;

    if (previous.navigator) {
      Object.defineProperty(globalThis, 'navigator', previous.navigator);
    }

    globalThis.fetch = previous.fetch;
    globalThis.HTMLElement = previous.HTMLElement;
    globalThis.Element = previous.Element;
    globalThis.Node = previous.Node;
    globalThis.IS_REACT_ACT_ENVIRONMENT = previous.act;
  }
});
