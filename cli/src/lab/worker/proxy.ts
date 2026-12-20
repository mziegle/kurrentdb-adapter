type Toxic = {
  name: string;
  type: string;
  stream: string;
  toxicity: number;
  attributes: Record<string, number>;
};
type ProxyState = {
  name: string;
  upstream: string;
  listen: string;
  enabled: boolean;
  toxics: Toxic[];
};
type ProxyApi = (
  path: string,
  method?: string,
  data?: unknown,
) => Promise<ProxyState | undefined>;

// HTTP semantics: Shopify/toxiproxy v2.12.0 README HTTP API and Toxics.
export async function proxyApi(
  path: string,
  method = 'GET',
  data?: unknown,
): Promise<ProxyState | undefined> {
  const response = await fetch(`http://toxiproxy:8474${path}`, {
    method,
    headers: { 'content-type': 'application/json' },
    body: data === undefined ? undefined : JSON.stringify(data),
    signal: AbortSignal.timeout(2000),
  });

  if (!response.ok) {
    throw new Error('Proxy operation failed');
  }

  if (response.status === 204 || method !== 'GET') {
    return;
  }

  const state = (await response.json()) as ProxyState;

  allowed(state);

  return state;
}

function allowed(state: ProxyState | undefined): asserts state is ProxyState {
  if (
    !state ||
    state.name !== 'adapter' ||
    state.upstream !== 'adapter:2113' ||
    !['[::]:2113', '0.0.0.0:2113'].includes(state.listen)
  ) {
    throw new Error('Proxy allowlist mismatch');
  }
}

export async function cleanup(api: ProxyApi = proxyApi) {
  const state = await api('/proxies/adapter');

  allowed(state);

  for (const toxic of state.toxics) {
    if (!toxic.name.startsWith('lab-') && toxic.name !== 'fault') {
      throw new Error('Unexpected toxic');
    }

    await api(
      `/proxies/adapter/toxics/${encodeURIComponent(toxic.name)}`,
      'DELETE',
    );
  }

  await api('/proxies/adapter', 'POST', { enabled: true });
  const after = await api('/proxies/adapter');

  allowed(after);

  if (!after.enabled || after.toxics.length) {
    throw new Error('Proxy not restored');
  }

  return after;
}

function matchesToxic(actual: Toxic, expected: Toxic) {
  if (
    actual.name !== expected.name ||
    actual.type !== expected.type ||
    actual.stream !== expected.stream ||
    actual.toxicity !== expected.toxicity
  ) {
    return false;
  }

  if (
    !actual.attributes ||
    Object.keys(actual.attributes).length !==
      Object.keys(expected.attributes).length
  ) {
    return false;
  }

  return Object.entries(expected.attributes).every(
    ([key, value]) => actual.attributes[key] === value,
  );
}

export async function apply(
  type: string,
  api: ProxyApi = proxyApi,
  latency = 200,
) {
  if (!['latency', 'timeout', 'disable'].includes(type)) {
    throw new Error('Unsupported fault');
  }

  allowed(await api('/proxies/adapter'));
  const expected: Toxic = {
    name: `lab-${type}`,
    type,
    stream: 'downstream',
    toxicity: 1,
    attributes:
      type === 'latency'
        ? { latency, jitter: Math.min(50, latency) }
        : { timeout: 500 },
  };

  if (type === 'disable') {
    await api('/proxies/adapter', 'POST', { enabled: false });
  } else {
    await api('/proxies/adapter/toxics', 'POST', expected);
  }

  const after = await api('/proxies/adapter');

  allowed(after);
  const active =
    type === 'disable'
      ? after.enabled === false
      : after.enabled === true &&
        after.toxics.some((t) => matchesToxic(t, expected));

  if (!active) {
    throw new Error('Fault readback mismatch');
  }

  return after;
}
