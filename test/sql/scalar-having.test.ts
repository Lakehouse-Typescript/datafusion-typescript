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

test('ANY, ALL and membership compare the aggregate row for customers without orders', async (t) => {
  const ctx = sales(t);
  const from = 'FROM orders WHERE cid = customers.id';
  assert.deepEqual(await ctx.sql(`
    SELECT id,
      id > ALL (SELECT min(amount) ${from}) AS over_min,
      id > ANY (SELECT count(*) ${from}) AS over_count,
      id IN (SELECT count(*) ${from}) AS matches,
      id NOT IN (SELECT sum(amount) ${from}) AS differs
    FROM customers ORDER BY id`).toColumns(), {
    id: [1, 2, 3, 4], over_min: [false, false, null, null], over_count: [false, false, true, true],
    matches: [true, true, false, false], differs: [true, true, null, null],
  });
  const ids = async (predicate: string) => ctx.sql(`SELECT id FROM customers WHERE ${predicate} ORDER BY id`).toColumns();
  assert.deepEqual(await ids(`10 > ALL (SELECT min(amount) ${from})`), { id: [1, 2] });
  assert.deepEqual(await ids(`1 > ANY (SELECT count(*) ${from})`), { id: [3] });
  assert.deepEqual(await ids(`0 IN (SELECT count(*) ${from})`), { id: [3] });
  assert.deepEqual(await ids(`4 NOT IN (SELECT min(amount) ${from})`), { id: [1] });
});

test('a group or HAVING can leave an empty set instead of a row containing null', async (t) => {
  const ctx = sales(t);
  for (const clause of ['GROUP BY cid', 'HAVING count(*) > 0']) {
    const values = `(SELECT min(amount) FROM orders WHERE cid = customers.id ${clause})`;
    assert.deepEqual(await ctx.sql(`
      SELECT id, id > ALL ${values} AS every_match, id = ANY ${values} AS any_match,
        id IN ${values} AS matches, id NOT IN ${values} AS differs
      FROM customers ORDER BY id`).toColumns(), {
      id: [1, 2, 3, 4], every_match: [false, false, true, null], any_match: [false, false, false, null],
      matches: [false, false, false, null], differs: [true, true, true, null],
    });
  }
});

test('an aggregate alias can share the name of the join key without changing the comparison', async (t) => {
  const ctx = sales(t);
  const count = '(SELECT count(*) AS cid FROM orders WHERE cid = customers.id)';
  assert.deepEqual(await ctx.sql(`
    SELECT ${count}, id IN ${count} AS matches, id > ALL ${count} AS larger
    FROM customers ORDER BY id`).toColumns(), {
    cid: [1, 2, 0, 1], matches: [true, true, false, false], larger: [false, false, true, true],
  });
});

test('outer values combine with the restored aggregate on each payment, including repeated and null keys', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  ctx.register('payments', ctx.fromRows([
    { id: 1, account: 1, amount: 5 }, { id: 2, account: 2, amount: 10 }, { id: 3, account: 2, amount: 20 },
    { id: 4, account: 3, amount: 30 }, { id: 5, account: null, amount: null },
  ]));
  ctx.register('rules', ctx.fromRows([{ account: 1, threshold: 3 }, { account: 1, threshold: 1 }, { account: 3, threshold: null }]));
  const from = 'FROM rules r WHERE r.account = p.account';
  const minimum = `(SELECT p.amount + min(r.threshold) AS adjusted ${from})`;
  const count = `(SELECT count(*) + p.amount AS account ${from})`;
  assert.deepEqual(await ctx.sql(`
    SELECT p.id, ${minimum}, ${count},
      (SELECT coalesce(min(r.threshold), p.amount) ${from}) AS fallback,
      p.amount < ANY ${minimum} AS below, p.amount >= ALL ${count} AS above,
      p.amount IN ${count} AS matches, p.amount NOT IN ${minimum} AS differs
    FROM payments p ORDER BY p.id`).toColumns(), {
    id: [1, 2, 3, 4, 5], adjusted: [6, null, null, null, null], account: [7, 10, 20, 31, null],
    fallback: [1, 10, 20, 30, null], below: [true, null, null, null, null], above: [false, true, true, false, null],
    matches: [false, true, true, false, null], differs: [true, null, null, null, null],
  });
  assert.deepEqual(await ctx.sql(`SELECT p.id FROM payments p WHERE p.amount = ANY ${count} ORDER BY p.id`).toColumns(), { id: [2, 3] });
  assert.deepEqual(await ctx.sql(`SELECT p.id FROM payments p WHERE p.amount NOT IN ${minimum} ORDER BY p.id`).toColumns(), { id: [1] });
});
