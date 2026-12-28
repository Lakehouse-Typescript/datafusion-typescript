import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { SessionContext } from '../../src/index.ts';

function sales(t: TestContext): SessionContext {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  ctx.register('customers', ctx.fromRows([{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }]));
  ctx.register('orders', ctx.fromRows([{ cid: 1, amount: 7 }, { cid: 2, amount: 4 }, { cid: 2, amount: 5 }, { cid: 4, amount: null }]));
  return ctx;
}

test('a correlated HAVING restricts nullable aggregates in both SELECT and WHERE', async (t) => {
  const ctx = sales(t);
  const from = 'FROM orders WHERE cid = customers.id HAVING count(*) < 2';
  assert.deepEqual(await ctx.sql(`SELECT id, (SELECT sum(amount) AS total ${from}) AS small FROM customers ORDER BY id`).toColumns(),
    { id: [1, 2, 3, 4], small: [7, null, null, null] });
  assert.deepEqual(await ctx.sql(`SELECT id FROM customers WHERE (SELECT max(amount) ${from}) IS NOT NULL ORDER BY id`).toRows(), [{ id: 1 }]);
});

test('HAVING keeps an empty aggregate and rejects both false and unknown for matched orders', async (t) => {
  const ctx = sales(t);
  assert.deepEqual(await ctx.sql(`
    SELECT id, (SELECT count(*) FROM orders WHERE cid = customers.id HAVING count(*) = 0 OR sum(amount) > 8) AS n
    FROM customers ORDER BY id`).toColumns(), { id: [1, 2, 3, 4], n: [null, 2, 0, null] });
});

test('each scalar subquery tests its own aggregate even with matching output names', async (t) => {
  const ctx = sales(t);
  assert.deepEqual(await ctx.sql(`
    SELECT id,
      (SELECT count(*) AS n FROM orders WHERE cid = customers.id HAVING count(*) < 2) AS a,
      (SELECT count(*) AS n FROM orders WHERE cid = customers.id HAVING count(*) < 3) AS b
    FROM customers ORDER BY id`).toColumns(), { id: [1, 2, 3, 4], a: [1, null, 0, 1], b: [1, 2, 0, 1] });
});

test('a filter on a derived aggregate follows the join alias for nullable and literal outputs', async (t) => {
  const ctx = sales(t);
  const from = 'FROM (SELECT sum(amount) AS total, count(*) AS n FROM orders WHERE cid = customers.id) x WHERE x.n < 2';
  assert.deepEqual(await ctx.sql(`SELECT id, (SELECT x.total ${from}) AS small, (SELECT 1 ${from}) AS one FROM customers ORDER BY id`).toColumns(),
    { id: [1, 2, 3, 4], small: [7, null, null, null], one: [1, null, 1, 1] });
});
