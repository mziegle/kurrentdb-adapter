// HTTP semantics: Shopify/toxiproxy v2.12.0 README HTTP API and Toxics.
export async function proxyApi(path, method = 'GET', data) {
 const response = await fetch(`http://toxiproxy:8474${path}`, { method, headers: { 'content-type': 'application/json' }, body: data === undefined ? undefined : JSON.stringify(data), signal: AbortSignal.timeout(2000) });
 if (!response.ok) throw new Error('Proxy operation failed');
 return response.status === 204 ? undefined : response.json();
}
function allowed(state) {
 if (state.name !== 'adapter' || state.upstream !== 'adapter:2113' || !['[::]:2113', '0.0.0.0:2113'].includes(state.listen)) throw new Error('Proxy allowlist mismatch');
}
export async function cleanup(api = proxyApi) {
 const state = await api('/proxies/adapter'); allowed(state);
 for (const toxic of state.toxics) {
   if (!/^lab-/.test(toxic.name) && toxic.name !== 'fault') throw new Error('Unexpected toxic');
   await api(`/proxies/adapter/toxics/${encodeURIComponent(toxic.name)}`, 'DELETE');
 }
 await api('/proxies/adapter', 'POST', { enabled: true });
 const after = await api('/proxies/adapter'); allowed(after);
 if (!after.enabled || after.toxics.length) throw new Error('Proxy not restored');
 return after;
}
function matchesToxic(actual, expected) {
 if (actual.name !== expected.name || actual.type !== expected.type || actual.stream !== expected.stream || actual.toxicity !== expected.toxicity) return false;
 if (!actual.attributes || Object.keys(actual.attributes).length !== Object.keys(expected.attributes).length) return false;
 return Object.entries(expected.attributes).every(([key, value]) => actual.attributes[key] === value);
}
export async function apply(type, api = proxyApi) {
 if (!['latency', 'timeout', 'disable'].includes(type)) throw new Error('Unsupported fault');
 allowed(await api('/proxies/adapter'));
 const expected = { name: `lab-${type}`, type, stream: 'downstream', toxicity: 1, attributes: type === 'latency' ? { latency: 200, jitter: 50 } : { timeout: 500 } };
 if (type === 'disable') await api('/proxies/adapter', 'POST', { enabled: false });
 else await api('/proxies/adapter/toxics', 'POST', expected);
 const after = await api('/proxies/adapter'); allowed(after);
 const active = type === 'disable' ? after.enabled === false : after.enabled === true && after.toxics.some(t => matchesToxic(t, expected));
 if (!active) throw new Error('Fault readback mismatch');
 return after;
}
