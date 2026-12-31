/* node bench/window-ids.ts. Rank revisions of orders whose IDs are too large for JS numbers. */
import assert from 'node:assert/strict';
import { SessionContext } from '../src/index.ts';

const orders = 1 << 18, revisions = [1, 4, 2, 3, 4], n = orders * revisions.length;
const id = new BigInt64Array(n), rev = new Int32Array(n), pos = new Int32Array(n);
for (let i = 0; i < orders; i++) {
  const key = (1n << 53n) + BigInt(Math.imul(i, 0x9e3779b9) & (orders - 1));
  for (let j = 0; j < revisions.length; j++) {
    const row = i * revisions.length + j;
    id[row] = key;
    rev[row] = revisions[j]!;
    pos[row] = row;
  }
}

const ctx = new SessionContext();
const sql = `SELECT COUNT(*) AS orders, SUM(pos) AS total FROM (
  SELECT pos, ROW_NUMBER() OVER (PARTITION BY id ORDER BY rev DESC, pos DESC) AS seq
  FROM ledger
) AS ranked WHERE seq = 1`;
try {
  ctx.register('ledger', ctx.fromColumns({ id, rev, pos }));
  // The last position of each order wins the tie on revision 4.
  const total = orders * ((revisions.length - 1) + (n - 1)) / 2;
  const times: number[] = [];
  for (let i = 0; i < 9; i++) {
    const start = performance.now();
    const rows = await ctx.sql(sql).toRows({ integers: 'bigint' });
    if (i >= 2) { times.push(performance.now() - start); }
    assert.deepEqual(rows, [{ orders: BigInt(orders), total: BigInt(total) }]);
  }
  console.log(n, 'rows, median', times.sort((a, b) => a - b)[3]!.toFixed(2), 'ms');
} finally {
  await ctx.close();
}
