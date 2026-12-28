import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SessionContext } from '../../src/index.ts';

const left = '(VALUES (1,10),(2,20)) z(id,v)';
const right = '(VALUES (2,200),(3,300),(4,400)) a(id,w)';
const from = `FROM ${left} FULL JOIN ${right} USING (id)`;

test('USING preserves unmatched keys in grouped reports and bound predicates', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  const grouped = `SELECT id, sum(v) AS vs, sum(w) AS ws ${from} GROUP BY id ORDER BY id`;
  assert.deepEqual(await ctx.sql(grouped).toRows(), [
    { id: 1, vs: 10, ws: null }, { id: 2, vs: 20, ws: 200 },
    { id: 3, vs: null, ws: 300 }, { id: 4, vs: null, ws: 400 },
  ]);
  assert.deepEqual(await ctx.sql(`SELECT (id) ${from} WHERE id > $1 ORDER BY id`, [2]).toRows(), [{ id: 3 }, { id: 4 }]);
  assert.deepEqual(await ctx.sql(`SELECT id, count(id) AS n ${from} GROUP BY id HAVING id >= 3 ORDER BY count(id), id`).toRows(), [{ id: 3, n: 1 }, { id: 4, n: 1 }]);
});

test('the merged value and qualified inputs remain independently accessible', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  assert.deepEqual(await ctx.sql(`SELECT z.id AS l, a.id AS r, id AS k ${from} ORDER BY k`).toRows(), [
    { l: 1, r: null, k: 1 }, { l: 2, r: 2, k: 2 }, { l: null, r: 3, k: 3 }, { l: null, r: 4, k: 4 },
  ]);
  assert.deepEqual(await ctx.sql(`SELECT * FROM (SELECT z.id ${from}) ORDER BY id`).toRows(), [{ id: 1 }, { id: 2 }, { id: null }, { id: null }]);
  assert.deepEqual(await ctx.sql(`SELECT id ${from} WHERE EXISTS (SELECT 1 FROM (VALUES (3)) c(k) WHERE k = id)`).toRows(), [{ id: 3 }]);
  await assert.rejects(ctx.sql(`SELECT id ${from} JOIN (VALUES (1)) c(id) ON true`).toRows(), /Ambiguous reference/);
  await assert.rejects(ctx.sql(`SELECT z.id FROM ${left} JOIN ${right} ON z.id = a.id WHERE id > 0`).toRows(), /Ambiguous reference/);
});

test('wildcards keep input order even when the right alias sorts first', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  const expected = [
    { id: 1, v: 10, w: null }, { id: 2, v: 20, w: 200 }, { id: 3, v: null, w: 300 }, { id: 4, v: null, w: 400 },
  ];
  for (const [type, want] of [['INNER', expected.slice(1, 2)], ['LEFT', expected.slice(0, 2)], ['RIGHT', expected.slice(1)], ['FULL', expected]] as const) {
    const rows = await ctx.sql(`SELECT * FROM ${left} ${type} JOIN ${right} USING (id) ORDER BY id`).toRows();
    assert.deepEqual(Object.keys(rows[0]!), ['id', 'v', 'w']);
    assert.deepEqual(rows, want);
  }
  assert.deepEqual(await ctx.sql(`SELECT * EXCLUDE(id) ${from} WHERE id=3`).toRows(), [{ v: null, w: 300 }]);
  assert.deepEqual(await ctx.sql(`SELECT * REPLACE (id*10 AS id) ${from} WHERE id=3`).toRows(), [{ id: 30, v: null, w: 300 }]);
});

test('chained joins match on the previous merged key', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  for (const clause of ['FULL JOIN (VALUES (3,30),(5,50)) c(id,q) USING (id)', 'NATURAL FULL JOIN (VALUES (3,30),(5,50)) c(id,q)']) {
    assert.deepEqual(await ctx.sql(`SELECT id, w, q ${from} ${clause} WHERE id >= 3 ORDER BY id`).toRows(), [
      { id: 3, w: 300, q: 30 }, { id: 4, w: 400, q: null }, { id: 5, w: null, q: 50 },
    ]);
  }
  assert.deepEqual(await ctx.sql(`SELECT id, q ${from} JOIN (VALUES (3,30)) c(k,q) ON id=k`).toRows(), [{ id: 3, q: 30 }]);
  assert.deepEqual(await ctx.sql(`SELECT id FROM ${left} RIGHT JOIN ${right} USING(id) JOIN (VALUES (4)) c(id) USING(id)`).toRows(), [{ id: 4 }]);
});

test('NATURAL and multi-key joins preserve nulls and resolve each key independently', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  const l = '(VALUES (1,1),(2,3),(NULL,8)) l(id,k)', r = '(VALUES (2,3),(2,4),(NULL,8)) r(id,k)';
  for (const join of [`FULL JOIN ${r} USING (id,k)`, `NATURAL FULL JOIN ${r}`]) {
    assert.deepEqual(await ctx.sql(`SELECT * FROM ${l} ${join} ORDER BY id,k`).toRows(), [
      { id: 1, k: 1 }, { id: 2, k: 3 }, { id: 2, k: 4 }, { id: null, k: 8 }, { id: null, k: 8 },
    ]);
  }
});
