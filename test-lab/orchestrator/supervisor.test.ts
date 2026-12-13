import test from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { supervise } from './dist/supervisor.js';

test('one fatal process terminates its sibling and exits nonzero', async () => {
  const children = [];
  const signals = [];
  const exits = [];

  const spawn = () => {
    const c = new EventEmitter();

    c.pid = 100 + children.length;
    children.push(c);

    return c;
  };

  const control = supervise({
    spawn,
    kill: (pid, signal) => signals.push([pid, signal]),
    exit: (code) => exits.push(code),
    timeoutMs: 100,
  });

  children[0].emit('exit', 1, null);
  assert.ok(signals.some(([pid]) => pid === -101));
  children[1].emit('exit', 0, null);
  assert.deepEqual(exits, [1]);
  control.dispose();
});

test('normal termination forwards signals and waits for both children', () => {
  const children = [];
  const exits = [];
  const signals = [];
  const c = supervise({
    spawn: () => {
      const child = new EventEmitter();

      child.pid = 200 + children.length;
      children.push(child);

      return child;
    },
    kill: (pid, signal) => signals.push([pid, signal]),
    exit: (code) => exits.push(code),
  });

  c.stop();
  children[0].emit('exit', 0, null);
  assert.deepEqual(exits, []);
  children[1].emit('exit', 0, null);
  assert.deepEqual(exits, [0]);
  assert.equal(signals.length, 2);
  c.dispose();
});
