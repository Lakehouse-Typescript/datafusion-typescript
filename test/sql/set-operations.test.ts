import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SessionContext } from '../../src/index.ts';
import { TestSession } from '../support/engine.ts';

const left = 'SELECT * FROM (VALUES (1),(1),(1),(2),(NULL),(NULL)) l(x)';
const right = 'SELECT * FROM (VALUES (1),(1),(NULL),(3),(3)) r(y)';

test('INTERSECT ALL and EXCEPT ALL pair one occurrence at a time across batches', async () => {
  const configs: Record<string, number | boolean>[] = [
    { 'execution.target_partitions': 1, 'execution.batch_size': 1 },
    { 'execution.target_partitions': 4, 'execution.batch_size': 2, 'optimizer.filter_null_join_keys': true },
    { 'execution.target_partitions': 3, 'execution.batch_size': 3, 'optimizer.prefer_hash_join': false },
  ];
  for (const settings of configs) {
    const ctx = new TestSession(settings);
    const rows = (op: string) => ctx.rows(`${left} ${op} ${right} ORDER BY x NULLS LAST`);
    assert.deepEqual(await rows('INTERSECT ALL'), [[1], [1], [null]]);
    assert.deepEqual(await rows('EXCEPT ALL'), [[1], [2], [null]]);
    assert.deepEqual(await rows('INTERSECT'), [[1], [null]]);
    assert.deepEqual(await rows('EXCEPT'), [[2]]);
    assert.deepEqual(await ctx.rows(`${right} EXCEPT ALL ${left} ORDER BY y`), [[3], [3]]);
  }
});

test('whole rows determine multiplicity even when the outer query drops a key', async () => {
  const ctx = new TestSession();
  const a = "SELECT * FROM (VALUES (1,'a'), (1,'a'), (1,'b'), (1,NULL), (1,NULL), (NULL,NULL)) a(k,v)";
  const b = "SELECT * FROM (VALUES (1,'a'), (1,'b'), (1,'b'), (1,NULL), (NULL,NULL)) b(x,y)";
  assert.deepEqual(await ctx.rows(`${a} EXCEPT ALL ${b} ORDER BY k,v`), [[1, 'a'], [1, null]]);
  assert.deepEqual(await ctx.rows(`SELECT k, count(*) FROM (${a} INTERSECT ALL ${b}) t GROUP BY k ORDER BY k`), [[1, 3], [null, 1]]);
  assert.deepEqual(await ctx.rows(`SELECT count(*) FROM ((${a} EXCEPT ALL ${b}) INTERSECT ALL ${b}) t`), [[2]]);
});

test('the comparison type determines which copies belong to the same group', async () => {
  const ctx = new TestSession();
  const a = 'SELECT * FROM (VALUES (9007199254740992), (9007199254740993)) a(x)';
  const b = 'SELECT 9007199254740992::DOUBLE AS y';
  for (const op of ['INTERSECT ALL', 'EXCEPT ALL']) {
    assert.deepEqual(await ctx.rows(`SELECT count(*) FROM (${a} ${op} ${b}) t`), [[1]]);
    assert.deepEqual(await ctx.rows(`SELECT count(*) FROM (${b} ${op} ${a}) t`), [[op === 'INTERSECT ALL' ? 1 : 0]]);
  }
});

test('deferred queries keep user aliases and handle empty and all-null inputs', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  const a = ctx.sql('SELECT * FROM (VALUES (NULL),(NULL)) a(__set_left)');
  const b = ctx.sql('SELECT NULL AS __set_right');
  assert.deepEqual(await a.except(b, { all: true }).toRows(), [{ __set_left: null }]);
  assert.deepEqual(await a.intersect(b, { all: true }).toRows(), [{ __set_left: null }]);
  assert.deepEqual(await a.except(b.limit(0), { all: true }).toRows(), [{ __set_left: null }, { __set_left: null }]);
  assert.deepEqual(await a.intersect(b.limit(0), { all: true }).toRows(), []);
});

test('DuckDB resolves a common output type before matching copies', async () => {
  const duck = new TestSession({ 'sql_parser.dialect': 'duckdb' }), standard = new TestSession();
  const left = 'SELECT * FROM (VALUES (1), (1), (2), (NULL)) l(i)';
  const right = "SELECT * FROM (VALUES ('1'), ('01'), ('3'), (NULL)) r(s)";
  assert.deepEqual(await duck.rows(left + ' EXCEPT ALL ' + right + ' ORDER BY i'), [['1'], ['2']]);
  assert.deepEqual(await duck.rows(left + ' INTERSECT ALL ' + right + ' ORDER BY i NULLS LAST'), [['1'], [null]]);
  assert.deepEqual(await duck.rows(right + ' EXCEPT ALL ' + left + ' ORDER BY s'), [['01'], ['3']]);
  assert.deepEqual(await duck.rows("SELECT 1 AS x EXCEPT SELECT '01'"), [['1']]);
  assert.deepEqual(await standard.rows("SELECT 1 AS x EXCEPT ALL SELECT '01'"), []);
  assert.deepEqual(await standard.rows("SELECT 1 AS x INTERSECT ALL SELECT '1'"), [[1]]);
});

test('correlated set operations retain hidden keys and number duplicates per outer value', async () => {
  const ctx = new TestSession();
  const rows = (op: string) => ctx.rows(`SELECT a FROM (VALUES (1),(2),(3)) t(a) WHERE EXISTS (
    SELECT x FROM (VALUES (1,1),(1,2),(1,2)) u(x,b) WHERE b = t.a ${op} SELECT 1
  ) ORDER BY a`);
  assert.deepEqual(await rows('INTERSECT'), [[1], [2]]);
  assert.deepEqual(await rows('INTERSECT ALL'), [[1], [2]]);
  assert.deepEqual(await rows('EXCEPT'), []);
  assert.deepEqual(await rows('EXCEPT ALL'), [[2]]);
});
