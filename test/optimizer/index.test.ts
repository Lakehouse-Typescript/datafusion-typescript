import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType } from '../../src/arrow/datatype.ts';
import { Scalar } from '../../src/arrow/vector.ts';
import { LiteralExpr } from '../../src/logical/expr.ts';
import { replaceParameters } from '../../src/logical/params.ts';
import type { LogicalPlan } from '../../src/logical/plan.ts';
import { analyzePlan, coerceTypes, optimizePlan } from '../../src/optimizer/index.ts';
import type { SessionState } from '../../src/session/state.ts';
import { sessionWith } from '../support/optimize.ts';

const plan = async (state: SessionState, sql: string): Promise<LogicalPlan> => state.plan(state.parse(sql)[0]!);
const table = "CREATE TABLE t AS SELECT 1 AS a, 2 AS b, arrow_cast('x', 'Utf8View') AS v";

test('a plan is analyzed, then optimized until nothing changes', async () => {
  const state = await sessionWith([table]), seen: string[] = [];
  const p = optimizePlan(await plan(state, 'SELECT a FROM (SELECT a, b FROM t) AS s WHERE true LIMIT 5'), state, { observe: (phase, rule) => { seen.push(`${phase} ${rule}`); } });
  assert.equal(p.displayIndent(), 'SubqueryAlias: s\n  Limit: skip=0, fetch=5\n    TableScan: t projection=[a], fetch=5');
  assert.deepEqual(seen.slice(0, 4), ['analyze resolve_grouping_function', 'analyze type_coercion', 'analyze resolve_lambda_variables', 'optimize rewrite_set_comparison']);
  assert.equal(seen.filter((x) => x === 'optimize optimize_projections').length, 2);
});
test('analyzing only inserts casts', async () => {
  const state = await sessionWith([table]);
  assert.equal(analyzePlan(await plan(state, 'SELECT a + 1.5 FROM t WHERE true'), state).displayIndent(), 'Projection: CAST(t.a AS Float64) + Float64(1.5)\n  Filter: Boolean(true)\n    TableScan: t');
});
test('a view ignores how the session wants results', async () => {
  const state = await sessionWith([table, 'SET datafusion.optimizer.expand_views_at_output = true']), p = await plan(state, 'SELECT v FROM t');
  assert.equal(coerceTypes(p, state).displayIndent(), 'Projection: t.v\n  TableScan: t');
  assert.equal(analyzePlan(p, state).displayIndent(), 'Projection: CAST(t.v AS LargeUtf8) AS v\n  TableScan: t');
});
test('a prepared plan keeps now() and its parameters', async () => {
  const state = await sessionWith([table]), p = await plan(state, 'SELECT now() AS n, $1 AS p FROM t WHERE true');
  assert.equal(optimizePlan(p, state, { keepNow: true }).displayIndent(), 'Projection: now() AS n, $1 AS p\n  TableScan: t projection=[]');
});
test('the types of a prepared plan follow the values it is run with', async () => {
  const state = await sessionWith([table]), run = async (sql: string, ...values: readonly Scalar[]): Promise<string> =>
    replaceParameters(optimizePlan(await plan(state, sql), state, { keepNow: true }), values.map((v) => new LiteralExpr(v))).displayIndent(true);
  const one = new Scalar(DataType.Int64, 1n), x = new Scalar(DataType.Utf8, 'x'), half = new Scalar(DataType.Float64, 2.5);
  assert.equal(await run('VALUES ($1), ($2)', one, x), 'Values: (Int64(1) AS $1), (CAST(Utf8("x") AS $2 AS Int64)) [column1:Int64]');
  assert.equal(await run('VALUES ($1), ($2)', one, half), 'Values: (CAST(Int64(1) AS $1 AS Float64)), (Float64(2.5) AS $2) [column1:Float64]');
  assert.equal(await run('SELECT v FROM (SELECT $1 AS v, a FROM t) AS s WHERE a = $2', x, one), 'SubqueryAlias: s [v:Utf8]\n  Projection: Utf8("x") AS v [v:Utf8]\n    Filter: t.a = Int64(1) [a:Int64]\n      TableScan: t projection=[a] [a:Int64]');
});
test('errors name the rule, or skip it when the session says so', async () => {
  const state = await sessionWith([table]), limit = await plan(state, 'SELECT a FROM t LIMIT -1'), mixed = await plan(state, 'SELECT CASE WHEN true THEN a ELSE [1] END FROM t');
  assert.throws(() => optimizePlan(limit, state), { code: 'PLAN', message: "Optimizer rule 'eliminate_limit' failed\ncaused by\nError during planning: LIMIT must be >= 0, '-1' was provided" });
  assert.throws(() => analyzePlan(mixed, state), { code: 'PLAN', message: 'type_coercion\ncaused by\nError during planning: Failed to coerce then (Int64) and else (List(Int64)) to common types in CASE WHEN expression' });
  state.config.set('datafusion.optimizer.skip_failed_rules', 'true');
  assert.equal(optimizePlan(limit, state).displayIndent(), 'Limit: skip=0, fetch=Int64(-1)\n  TableScan: t projection=[a]');
});
