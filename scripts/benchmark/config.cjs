'use strict';
const { parseArgs } = require('node:util');

function integer(value, name, maximum) {
  const n = Number(value);
  if (!Number.isSafeInteger(n) || n < 1 || n > maximum) throw new Error(`Invalid ${name}`);
  return n;
}
function parseOptions(args, env = process.env) {
  const names = ['url', 'count', 'byte-budget', 'batch', 'payload-bytes', 'target', 'prefix',
    'output', 'deadline-ms', 'max-read-events'];
  const options = Object.fromEntries(names.map(name => [name, { type: 'string' }]));
  options['global-read'] = { type: 'boolean' };
  const { values } = parseArgs({ args, options, allowPositionals: false });
  if (values['global-read'] === undefined && env.BURST_GLOBAL_READ !== undefined &&
      !['true', 'false'].includes(env.BURST_GLOBAL_READ)) throw new Error('Invalid BURST_GLOBAL_READ');
  const get = (name, fallback) => values[name] ?? env[`BURST_${name.toUpperCase().replaceAll('-', '_')}`] ?? fallback;
  const url = get('url');
  let parsed;
  try { parsed = new URL(url); } catch { throw new Error('Provide --url or BURST_URL'); }
  if (!['kurrentdb:', 'kurrentdb+discover:', 'esdb:', 'esdb+discover:'].includes(parsed.protocol)) {
    throw new Error('Invalid connection scheme');
  }
  const result = {
    url, endpoint: `${parsed.protocol}//${parsed.host}`, count: integer(get('count', 1000), 'count', 1000000),
    byteBudget: integer(get('byte-budget', 1048576), 'byte-budget', 67108864),
    batch: integer(get('batch', 1000000), 'batch', 1000000),
    payloadBytes: integer(get('payload-bytes', 1024), 'payload-bytes', 16777216),
    deadlineMs: integer(get('deadline-ms', 30000), 'deadline-ms', 600000),
    maxReadEvents: integer(get('max-read-events', 1000000), 'max-read-events', 10000000),
    target: get('target', 'external'), prefix: get('prefix', 'burst'), output: get('output'),
    globalRead: values['global-read'] ?? env.BURST_GLOBAL_READ === 'true',
  };
  for (const value of [result.target, result.prefix]) {
    if (!/^[a-zA-Z0-9_-]{1,80}$/.test(value)) throw new Error('Invalid target or prefix');
  }
  if (result.count * (result.payloadBytes + 128) > 268435456) throw new Error('Pre-generation exceeds 256 MiB data safety budget');
  if (result.maxReadEvents < result.count + 1) throw new Error('max-read-events must exceed count');
  return result;
}
function makeBatches(events, batchLimit, byteBudget) {
  const batches = [];
  let chunk = [], bytes = 0;
  for (const event of events) {
    const size = Buffer.byteLength(JSON.stringify(event.data));
    if (size > byteBudget) throw new Error('Event exceeds data byte budget');
    if (chunk.length && (chunk.length >= batchLimit || bytes + size > byteBudget)) {
      batches.push(chunk); chunk = []; bytes = 0;
    }
    chunk.push(event); bytes += size;
  }
  if (chunk.length) batches.push(chunk);
  return batches;
}
module.exports = { parseOptions, makeBatches };
