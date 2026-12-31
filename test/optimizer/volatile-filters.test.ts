import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, SessionContext, asyncUdf, columnUdf, udf } from '../../src/index.ts';

test('HAVING can remove a grand total even when the input is empty', async () => {
  const ctx = new SessionContext();
  ctx.register('t', ctx.fromRows([{ k: 1 }, { k: 2 }]));
  for (const group of ['', 'GROUP BY ROLLUP(k)', 'GROUP BY CUBE(k)', 'GROUP BY GROUPING SETS ((k), ())']) {
    for (const where of ['', 'WHERE k < 0']) {
      const sql = `SELECT count(*) AS n FROM t ${where} ${group} HAVING (SELECT max(k) FROM t) > 2`;
      assert.deepEqual(await ctx.sql(sql).toRows(), [], sql);
    }
  }
  assert.deepEqual(await ctx.sql('SELECT count(*) AS n FROM t WHERE k < 0 HAVING (SELECT max(k) FROM t) = 2').toRows(), [{ n: 0 }]);
  assert.deepEqual(await ctx.sql('SELECT count(*) AS n FROM t HAVING random() < 0').toRows(), []);
});

// Alternating results make the number of evaluations visible without relying on chance or row order.
function fixture() {
  const ctx = new SessionContext({ settings: { 'optimizer.enable_piecewise_merge_join': true } });
  ctx.register('one_row', ctx.fromRows([{ id: 1, xs: [1, 2, 3, 4] }], { id: D.Int64, xs: D.List(D.Int64) }));
  ctx.register('many', ctx.fromRows(Array.from({ length: 4 }, () => ({ k: 1 }))));
  let calls = 0;
  const alternate = () => ++calls % 2 === 1;
  ctx.register(udf({ name: 'pick', args: [], returns: D.Boolean, volatility: 'volatile', run: alternate }));
  ctx.register(udf({ name: 'flip', args: [D.Int64], returns: D.Int64, volatility: 'volatile', run: (k) => alternate() ? k : -k }));
  return async (sql: string, rows: { n: number }[], expectedCalls: number) => {
    calls = 0;
    assert.deepEqual(await ctx.sql(sql).toRows(), rows, sql);
    assert.equal(calls, expectedCalls, sql);
  };
}

test('volatile filters see whole groups, distinct rows and individual list elements', async () => {
  const check = fixture();
  await check('SELECT count(*) AS n FROM many GROUP BY k HAVING k = 1 AND flip(k) > 0', [{ n: 4 }], 1);
  await check('SELECT count(*) AS n FROM (SELECT DISTINCT k FROM many) WHERE NOT pick()', [{ n: 0 }], 1);
  await check('SELECT count(*) AS n FROM (SELECT unnest(xs) AS x FROM one_row) WHERE pick()', [{ n: 2 }], 4);
});

test('volatile join conditions run on pairs and are never copied to either input', async () => {
  const check = fixture();
  await check('SELECT count(*) AS n FROM one_row JOIN many ON id = k WHERE id > 0 AND pick()', [{ n: 2 }], 4);
  await check('SELECT count(*) AS n FROM one_row JOIN many ON id = k WHERE flip(id) > 0', [{ n: 2 }], 4);
  await check('SELECT count(id) AS n FROM many LEFT JOIN one_row ON k = id AND flip(id) > 0', [{ n: 2 }], 4);
  await check('SELECT count(*) AS n FROM one_row JOIN many ON id = k AND pick() CROSS JOIN many m', [{ n: 8 }], 4);
  await check('SELECT count(*) AS n FROM one_row, many WHERE flip(id) = k', [{ n: 2 }], 4);
  await check('SELECT count(k) AS n FROM one_row LEFT JOIN many ON flip(id) = k', [{ n: 2 }], 4);
  await check('SELECT count(k) AS n FROM one_row LEFT JOIN many ON flip(id) >= k', [{ n: 2 }], 4);
});

test('separate volatile calls stay separate when filters are merged or simplified', async () => {
  const check = fixture();
  await check('SELECT count(*) AS n FROM (SELECT * FROM one_row WHERE pick()) WHERE pick()', [{ n: 0 }], 2);
  await check('SELECT count(*) AS n FROM one_row WHERE flip(id) >= 1 AND flip(id) <= 1', [{ n: 1 }], 2);
  await check('SELECT count(*) AS n FROM one_row WHERE flip(id) = 1 AND flip(id) <> -1', [{ n: 0 }], 2);
});

test('outer joins await volatile calls for each candidate pair before filling in nulls', async () => {
  for (const settings of [{}, { 'execution.batch_size': 2, 'execution.target_partitions': 3, 'optimizer.prefer_hash_join': false }]) {
    const ctx = new SessionContext({ settings });
    ctx.register('l', ctx.fromRows([{ k: 1 }, { k: 1 }, { k: 1 }, { k: 1 }, { k: 2 }]));
    ctx.register('r', ctx.fromRows([{ id: 1 }]));
    let calls = 0;
    ctx.register(asyncUdf({ name: 'maybe', args: [D.Int64], returns: D.Int64, run: async (id) => ++calls % 2 === 1 ? id : -id }));
    const counts = 'SELECT count(*) AS rows_out, count(id) AS matched FROM l LEFT JOIN r ON ';
    assert.deepEqual(await ctx.sql(counts + 'k = id AND maybe(id) > 0').toRows(), [{ rows_out: 5, matched: 2 }]);
    assert.equal(calls, 4);
    calls = 0;
    assert.deepEqual(await ctx.sql(counts + 'k = maybe(id) WHERE k = 1').toRows(), [{ rows_out: 4, matched: 2 }]);
    assert.equal(calls, 4);
  }
});

test('identical volatile async calls run separately and nested calls get the previous result', async () => {
  const ctx = new SessionContext();
  let calls = 0;
  ctx.register(asyncUdf({ name: 'step', args: [D.Int64], returns: D.Int64, run: async (x) => x + ++calls }));
  assert.deepEqual(await ctx.sql('SELECT step(1) AS a, step(1) AS b').toRows(), [{ a: 2, b: 3 }]);
  assert.equal(calls, 2);
  calls = 0;
  assert.deepEqual(await ctx.sql('SELECT step(step(1)) AS v').toRows(), [{ v: 4 }]);
  assert.equal(calls, 2);
});

test('a stable async expression on one side of a join can be computed once per input row', async () => {
  const ctx = new SessionContext({ settings: { 'optimizer.enable_piecewise_merge_join': true } });
  ctx.register('l', ctx.fromRows([{ k: 1 }, { k: 2 }, { k: 3 }]));
  ctx.register('r', ctx.fromRows([{ id: 2 }]));
  let calls = 0;
  ctx.register(asyncUdf({ name: 'lookup_id', args: [D.Int64], returns: D.Int64, volatility: 'stable', run: async (id) => { calls++; return id; } }));
  for (const predicate of ['k >= lookup_id(id)', 'k + lookup_id(id) >= 4']) {
    calls = 0;
    const sql = 'SELECT count(*) AS rows_out, count(id) AS matched FROM l LEFT JOIN r ON ' + predicate;
    assert.deepEqual(await ctx.sql(sql).toRows(), [{ rows_out: 3, matched: 2 }], sql);
    assert.equal(calls, 1, sql);
  }
});

test('volatile row and column functions receive every row even with literal arguments', async () => {
  const check = fixture();
  await check('SELECT count(*) AS n FROM many WHERE flip(1) > 0', [{ n: 2 }], 4);
  const ctx = new SessionContext();
  let calls = 0;
  ctx.register(columnUdf({
    name: 'seq', args: [D.Int64], returns: D.Int64, volatility: 'volatile',
    run: ([x], n) => Array.from({ length: n }, (_, i) => Number(x.get(i)) + calls++),
  }));
  assert.deepEqual(await ctx.sql('SELECT seq(5) AS v FROM generate_series(1, 4)').toColumns(), { v: [5, 6, 7, 8] });
});
