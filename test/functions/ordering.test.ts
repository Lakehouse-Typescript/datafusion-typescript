import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TestSession } from '../support/engine.ts';
import { oracle, python } from '../support/oracle.ts';

/** Views whose rows are in the order of `v`. */
const VIEWS = [
  'CREATE VIEW ints AS SELECT value AS v FROM generate_series(1, 50)',
  'CREATE VIEW floats AS SELECT value::double AS v FROM generate_series(1, 50)',
  "CREATE VIEW days AS SELECT to_timestamp_seconds(value) AS v FROM generate_series(1, 50)",
];
/** Order in which the real engine knows the results of an expression to be. */
const ORDERS: Record<string, Record<string, readonly string[]>> = {
  ints: {
    ascending: ['v', 'v > 5', 'v::int', 'v::double', 'signum(v)', 'to_timestamp_seconds(v)', 'coalesce(v, 0)', 'from_unixtime(v)', 'v > 5 AND v > 7'],
    none: ['-v', 'v + 1', '1 - v', 'v * 2', 'v * -1', 'v / 2', 'v % 7', 'abs(v)', 'v = 5', 'v::varchar', 'v + v', 'v - v', 'to_timestamp(v)', 'power(v, 2)', 'CASE WHEN v > 5 THEN v END', 'v & 3', 'greatest(v, 3)', 'chr(v)', 'v > 5 OR v > 7'],
    descending: ['5 > v', 'NOT v > 5'],
    constant: ['v IS NULL'],
  },
  floats: {
    ascending: ['v', 'floor(v)', 'ceil(v)', 'round(v)', 'round(v, 2)', 'trunc(v)', 'trunc(v, 1)', 'log(v)', 'log(2, v)', 'exp(v)', 'cbrt(v)', 'atan(v)', 'asinh(v)', 'sinh(v)', 'tanh(v)', 'degrees(v)', 'radians(v)', 'signum(v)'],
    none: ['sqrt(v)', 'ln(v)', 'log2(v)', 'log10(v)', 'log(v, 2)', 'sin(v)', 'cos(v)', 'tan(v)', 'asin(v)', 'acos(v)', 'acosh(v)', 'atanh(v)', 'cosh(v)', 'power(v, 2)', 'atan2(v, 1)', 'isnan(v)', 'nanvl(v, 1)', 'v / 2', '2 / v'],
    constant: ['pi()', 'factorial(3)'],
  },
  days: {
    ascending: ['v', "date_trunc('month', v)", "date_trunc('hour', v)", "date_bin(interval '7 days', v)", "date_bin(interval '7 days', v, timestamp '2024-01-01')", 'to_unixtime(v)', 'v::date', "date_trunc('year', v)", "arrow_cast(v, 'Timestamp(Second, None)')"],
    none: ["date_part('year', v)", "date_part('month', v)", 'extract(epoch FROM v)', "v + interval '1 day'", "v - timestamp '2024-01-01'", "to_char(v, '%Y')", 'to_date(v)', 'to_timestamp_seconds(v)', 'to_timestamp_millis(v)', 'to_local_time(v)'],
  },
};
const queries = (view: string, e: string): string[] => ['', ' DESC'].map((d) => `EXPLAIN SELECT * FROM ${view} ORDER BY ${e}${d}`);
/** What the plans for both directions tell. */
function orderIn([up, down]: readonly string[]): string {
  const asc = !up!.includes('SortExec'), desc = !down!.includes('SortExec');
  return asc ? (desc ? 'constant' : 'ascending') : desc ? 'descending' : 'none';
}
for (const [view, orders] of Object.entries(ORDERS)) {
  test(`order of results from ${view}`, async () => {
    const t = new TestSession({ 'execution.target_partitions': 1 });
    for (const v of VIEWS) await t.rows(v);
    for (const [order, exprs] of Object.entries(orders)) for (const e of exprs) {
      const plans: string[] = [];
      for (const q of queries(view, e)) plans.push(String((await t.rows(q)).at(-1)![1]));
      assert.equal(orderIn(plans), order, e);
    }
  });
}
test('the orders are those of the real engine', { skip: python === '' }, () => {
  const all = Object.entries(ORDERS).flatMap(([view, orders]) => Object.entries(orders).flatMap(([order, exprs]) => exprs.map((e) => ({ view, order, e }))));
  const pre = ['SET datafusion.execution.target_partitions = 1', ...VIEWS], out = oracle([...pre, ...all.flatMap(({ view, e }) => queries(view, e))]).slice(pre.length);
  all.forEach(({ order, e }, i) => { assert.equal(orderIn(out.slice(2 * i, 2 * i + 2).map((r) => ('error' in r ? r.error : String(r.cols[1]!.at(-1))))), order, e); });
});
