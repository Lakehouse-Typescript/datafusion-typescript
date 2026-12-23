import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Fifo } from '../../src/util/fifo.ts';

test('items come out in the order they went in', () => {
  const q = new Fifo<number | null>(), want: (number | null)[] = [];
  let next = 0;
  for (const [put, take] of [[5, 3], [4000, 1500], [0, 2400], [10, 200], [3, 1]] as const) {
    for (let i = 0; i < put; i++) { const v = next++ % 7 === 0 ? null : next; q.push(v); want.push(v); }
    for (let i = 0; i < take; i++) assert.equal(q.shift(), want.shift());
    assert.equal(q.length, want.length);
  }
  q.push(1);
  q.clear();
  assert.equal(q.length, 0);
  assert.equal(q.shift(), undefined);
});
