import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SessionContext } from '../../src/index.ts';

test('arg_min, arg_max, mode and variance across groups, batches and nulls', async () => {
  const ctx = new SessionContext({ settings: { 'execution.target_partitions': 3, 'execution.batch_size': 2 } });
  ctx.register('t', ctx.fromRows([
    { g: 1, x: 'z', y: 3 }, { g: 2, x: null, y: null }, { g: 1, x: 'a', y: 4 },
    { g: 1, x: 'z', y: 1 }, { g: 1, x: null, y: 0 }, { g: 1, x: 'b', y: null },
    { g: 3, x: 'z', y: 1 }, { g: 3, x: 'a', y: 2 },
  ]));
  const sql = 'SELECT arg_min(x, y) AS lo, arg_max(x, y) AS hi, mode(x) AS m FROM t';
  assert.deepEqual(await ctx.sql(sql + ' GROUP BY g ORDER BY g').toRows(), [
    { lo: 'z', hi: 'a', m: 'z' }, { lo: null, hi: null, m: null }, { lo: 'z', hi: 'a', m: 'a' },
  ]);
  assert.deepEqual(await ctx.sql(sql + ' WHERE false').toRows(), [{ lo: null, hi: null, m: null }]);
  const [row] = await ctx.sql('SELECT variance(y) AS v, var_samp(y) AS sample FROM t').toRows();
  assert.equal(row!.v, row!.sample);
});
