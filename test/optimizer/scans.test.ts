/* What scans take over from the plan, which depends on the table, what nodes keep from round to round, and that long plans do not get slow. */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D, Field, Schema } from '../../src/arrow/datatype.ts';
import type { FilterSupport } from '../../src/catalog/provider.ts';
import { MemTable } from '../../src/catalog/memory.ts';
import { type Expr, columnsOf } from '../../src/logical/expr.ts';
import type { LogicalPlan } from '../../src/logical/plan.ts';
import { TableRef } from '../../src/logical/schema.ts';
import { analyze } from '../../src/optimizer/analyzer.ts';
import { createContext } from '../../src/optimizer/context.ts';
import { optimize } from '../../src/optimizer/optimizer.ts';
import { analyzerRules, optimizerRules } from '../../src/optimizer/rules.ts';
import type { SessionState } from '../../src/session/state.ts';
import { planAfter, sessionWith } from '../support/optimize.ts';

/** Applies filters on `part` fully, on `raw` not at all, others roughly, and can skip rows. */
class PickyTable extends MemTable {
  readonly supportsSkip = true;
  supportsFilters(es: readonly Expr[]): FilterSupport[] {
    return es.map((e) => { const names = new Set(columnsOf(e).map((c) => c.name)); return names.has('raw') ? 'unsupported' : names.size === 1 && names.has('part') ? 'exact' : 'inexact'; });
  }
}
async function session(): Promise<SessionState> {
  const s = await sessionWith(['CREATE TABLE u (x BIGINT)']);
  s.schema(new TableRef('p')).register!('p', new PickyTable(new Schema(['part', 'raw', 'v'].map((n) => new Field(n, D.Int64))), [[]]));
  return s;
}
const check = (rule: string, cases: readonly (readonly [sql: string, plan: string])[]): Promise<void> =>
  test(rule, async () => { const s = await session(); for (const [sql, plan] of cases) assert.equal(await planAfter(s, rule, sql), plan.trim().replace(/^ {6}/gm, ''), sql); });

void check('push_down_filter', [
  ['SELECT * FROM p WHERE part > 1', `
      Projection: p.part, p.raw, p.v
        TableScan: p, full_filters=[p.part > Int64(1)]`],
  ['SELECT * FROM p WHERE part > 1 AND raw > 2 AND v > 3', `
      Projection: p.part, p.raw, p.v
        Filter: p.raw > Int64(2) AND p.v > Int64(3)
          TableScan: p, full_filters=[p.part > Int64(1)], partial_filters=[p.v > Int64(3)]`],
  ['SELECT * FROM p WHERE raw > 2', '(same)'],
  ['SELECT * FROM p WHERE random() > 0.5 AND part > 1', `
      Projection: p.part, p.raw, p.v
        Filter: random() > Float64(0.5)
          TableScan: p, full_filters=[p.part > Int64(1)]`],
]);
void check('push_down_limit', [
  ['SELECT * FROM p LIMIT 5 OFFSET 2', `
      Projection: p.part, p.raw, p.v
        Limit: skip=0, fetch=5
          TableScan: p, fetch=5, skip=2`],
  ['SELECT * FROM p OFFSET 2', '(same)'],
]);

/** The plan after each optimizer rule that changes it. */
async function changes(s: SessionState, sql: string): Promise<{ rule: string; plan: LogicalPlan }[]> {
  const ctx = createContext(s), start = analyze(await s.plan(s.parse(sql)[0]!), analyzerRules, ctx), out = [{ rule: '', plan: start }];
  optimize(start, optimizerRules, ctx, (rule, plan) => { if (plan !== out.at(-1)!.plan) out.push({ rule, plan }); });
  return out;
}

test('nodes keep what they knew of their keys while filters move', async () => {
  // The full join had no keys. Once it is a left join it has some, which the projection at the top only gets to see in the second round.
  const s = await sessionWith(['CREATE TABLE t (a BIGINT, b BIGINT)']);
  const sql = 'SELECT q.s + 1 AS n, q.a AS k, r.a AS z FROM (SELECT a, sum(b) AS s FROM t GROUP BY a) q FULL JOIN t r ON q.s = r.a WHERE q.s = 0 AND (q.a - 9) BETWEEN 3 AND 8';
  const plans = (await changes(s, sql)).filter((c) => c.rule === 'common_sub_expression_eliminate').map((c) => c.plan.displayIndent().split('\n')[0]);
  assert.deepEqual(plans, ['Projection: q.s + Int64(1) AS n, q.a AS k, r.a AS z', 'Projection: n, k, z', 'Projection: q.s + Int64(1) AS n, q.a AS k, r.a AS z']);
});

test('long conditions and wide tables', async () => {
  const cols = Array.from({ length: 1000 }, (_, i) => `c${i}`), some = (n: number, f: (i: number) => string): string => Array.from({ length: n }, (_, i) => f(i)).join(' OR ');
  const s = await sessionWith([`CREATE TABLE w (${cols.map((c) => `${c} BIGINT`).join(', ')})`, 'CREATE TABLE u (x BIGINT, y BIGINT)']);
  const start = performance.now();
  for (const sql of [
    `SELECT x FROM (SELECT x + 1 AS x, y FROM u) t WHERE ${some(2000, (i) => `(x = ${i} AND y = ${i + 1})`)}`,
    `SELECT u.x FROM u, w WHERE u.x = w.c0 AND (${some(2000, (i) => `(u.y = ${i} AND w.c1 = ${i + 1})`)})`,
    `SELECT ${cols.map((c, i) => `${c} + ${i} AS d${i}`).join(', ')} FROM (SELECT * FROM w ORDER BY c1 LIMIT 5) WHERE c5 > 1`,
    `SELECT ${cols.map((c) => `sum(${c})`).join(', ')} FROM w GROUP BY ${cols.slice(0, 500).join(', ')}`,
  ]) assert.ok((await changes(s, sql)).length > 1);
  assert.ok(performance.now() - start < 15_000);
});
test('a scan gets a new filter in the same round in which another one turns out to be there twice', async () => {
  const last = (await changes(await session(), 'SELECT count(*) FROM u, p WHERE (x = raw AND v IN (1, 2, 3) AND x > 5) OR (x = raw AND v IN (4, 5, 6) AND x > 7)')).at(-1)!.plan.toString();
  assert.match(last, /partial_filters=\[p\.v IN \(\[Int64\(1\), .*, Int64\(6\)\]\), p\.v IN \(\[Int64\(1\), Int64\(2\), Int64\(3\)\]\) OR p\.v IN \(\[Int64\(4\), Int64\(5\), Int64\(6\)\]\)\]/);
});
