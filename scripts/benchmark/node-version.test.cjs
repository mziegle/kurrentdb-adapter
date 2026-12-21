'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { join } = require('node:path');

test('benchmark accepts the supported Node.js major', () => {
  const script = `
    const Module = require('node:module');
    const original = Module._load;
    Module._load = function (id, ...args) {
      if (id === './config.cjs') return { parseOptions: () => ({}) };
      if (id === './run.cjs') return { run: async () => ({ ok: true }) };
      return original.call(this, id, ...args);
    };
    require(${JSON.stringify(join(__dirname, 'burst.cjs'))});
  `;
  const result = spawnSync(process.execPath, ['-e', script], { encoding: 'utf8' });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(JSON.parse(result.stdout).ok, true);
});
