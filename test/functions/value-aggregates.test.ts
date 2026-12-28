import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SessionContext } from '../../src/index.ts';

test('SQL statistics keep fractional means across batches at large offsets', async () => {
  const ctx = new SessionContext({ settings: { 'execution.target_partitions': 3, 'execution.batch_size': 1 } });
  const q = `SELECT g, covar_samp(x, y) AS xy, covar_samp(y, x) AS yx, var_samp(x) AS v, corr(x, y) AS r
    FROM (VALUES (1,4503599627370496,1),(2,4503599627370496,2),
                 (1,4503599627370497,2),(2,4503599627370497,1)) t(g,x,y) GROUP BY g ORDER BY g`;
  assert.deepEqual(await ctx.sql(q).toRows(), [
    { g: 1, xy: 0.5, yx: 0.5, v: 0.5, r: 1 },
    { g: 2, xy: -0.5, yx: -0.5, v: 0.5, r: -1 },
  ]);
});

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

test('mode counts structs with null fields separately from other structs', async () => {
  const ctx = new SessionContext();
  const q = "SELECT mode(named_struct('a', x)) AS m FROM (VALUES (NULL), (1), (2), (2)) AS t(x)";
  assert.deepEqual(await ctx.sql(q).toRows(), [{ m: { a: 2 } }]);
});

test('value aggregates follow moving window boundaries across batches', async () => {
  const ctx = new SessionContext({ settings: { 'execution.batch_size': 2 } });
  const q = `SELECT arg_min(x, k) OVER w AS lo, arg_max(x, k) OVER w AS hi, mode(x) OVER w AS m
    FROM (VALUES (1, 'c', 3), (2, 'b', 2), (3, 'b', 4), (4, NULL, 0), (5, 'a', NULL)) t(i,x,k)
    WINDOW w AS (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY i`;
  assert.deepEqual(await ctx.sql(q).toRows(), [
    { lo: 'c', hi: 'c', m: 'c' }, { lo: 'b', hi: 'c', m: 'b' }, { lo: 'b', hi: 'b', m: 'b' },
    { lo: 'b', hi: 'b', m: 'b' }, { lo: null, hi: null, m: 'a' },
  ]);
});

test('nested keys have the same order within a batch and across batches', async () => {
  for (const batch of [1, 2]) {
    const ctx = new SessionContext({ settings: { 'execution.target_partitions': 1, 'execution.batch_size': batch } });
    const q = `SELECT arg_max(x, k) AS hi, arg_min(x, k) AS lo, arg_min(x, 1 ORDER BY k DESC NULLS LAST) AS tie
      FROM (VALUES ('a', [NULL::int]), ('b', [1])) t(x, k)`;
    assert.deepEqual(await ctx.sql(q).toRows(), [{ hi: 'b', lo: 'b', tie: 'b' }]);
  }
});

test('variable-width extremes keep the session memory limit usable', async () => {
  const ctx = new SessionContext({ settings: { 'execution.target_partitions': 1, 'runtime.memory_limit': '100K' } });
  const q = "SELECT arg_min(x, k) AS lo, arg_max(x, k) AS hi FROM (VALUES ('a', 1), ('b', 2)) t(x, k)";
  assert.deepEqual(await ctx.sql(q).toRows(), [{ lo: 'a', hi: 'b' }]);
  assert.equal(ctx.state.memory.reserved, 0);
  await assert.rejects(ctx.sql('SELECT array_agg(value) FROM generate_series(1, 50000)').toRows(), /Resources exhausted/);
  assert.equal(ctx.state.memory.reserved, 0);
});
