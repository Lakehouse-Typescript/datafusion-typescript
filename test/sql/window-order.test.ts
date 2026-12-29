import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SessionContext } from '../../src/index.ts';

const ids = 'FROM (VALUES (1),(2),(3),(4)) t(id)';

test('ORDER BY and LIMIT use the result left after rows leave a moving frame', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  for (const [expression, order, expected] of [
    ['max(id) OVER (ORDER BY id DESC ROWS 1 PRECEDING)', 'ASC', { id: 1, v: 2 }],
    ['min(id) OVER (ORDER BY id ASC ROWS 1 PRECEDING)', 'DESC NULLS LAST', { id: 4, v: 3 }],
    ['count(*) FILTER (WHERE id < 3) OVER (ORDER BY id ROWS 1 PRECEDING)', 'ASC', { id: 4, v: 0 }],
  ] as const) {
    const sql = `SELECT id, ${expression} AS v ${ids} ORDER BY v ${order} LIMIT 1`;
    assert.deepEqual(await ctx.sql(sql).toRows(), [expected], sql);
  }
});

test('empty prefixes and suffixes respect the requested null placement', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  for (const [expression, order, expected] of [
    ['max(id) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)', 'ASC NULLS LAST', [1, 2, 3, null]],
    ['min(id) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)', 'ASC NULLS FIRST', [null, 2, 3, 4]],
  ] as const) {
    const sql = `SELECT ${expression} AS v ${ids} ORDER BY v ${order}`;
    assert.deepEqual(await ctx.sql(sql).toColumns(), { v: expected }, sql);
  }
});

test('a running maximum starts over in each partition, including all-null prefixes', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  const sql = `SELECT p, max(x) OVER (PARTITION BY p ORDER BY id ROWS UNBOUNDED PRECEDING) AS v
    FROM (VALUES (1,1,NULL),(1,2,9),(2,1,NULL),(2,2,4)) t(p,id,x)`;
  assert.deepEqual(await ctx.sql(`${sql} ORDER BY p, v ASC NULLS LAST`).toColumns(), { p: [1, 1, 2, 2], v: [9, null, 4, null] });
  assert.deepEqual(await ctx.sql(`${sql} ORDER BY v ASC NULLS LAST LIMIT 1`).toRows(), [{ p: 2, v: 4 }]);
});

test('a running unsigned sum can wrap below the previous value', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  const sql = `SELECT id, sum(x::BIGINT UNSIGNED) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) AS v
    FROM (VALUES (1,'18446744073709551615'),(2,'2'),(3,'2')) t(id,x)`;
  for (const nulls of ['FIRST', 'LAST']) {
    const rows = await ctx.sql(`${sql} ORDER BY v ASC NULLS ${nulls} LIMIT 1`).toRows({ integers: 'bigint' });
    assert.deepEqual(rows, [{ id: 2n, v: 1n }]);
  }
});
