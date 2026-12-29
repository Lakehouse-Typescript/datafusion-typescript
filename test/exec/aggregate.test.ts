import { test } from 'node:test';
import assert from 'node:assert/strict';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D } from '../../src/arrow/datatype.ts';
import { AggregateExec } from '../../src/exec/aggregate.ts';
import { TestSession } from '../support/engine.ts';
import { batchOf, collect, context, feed, keysOf, oracleText, schemaOf, text } from '../support/exec.ts';
import { oracle, python } from '../support/oracle.ts';

const TABLE = "CREATE TABLE t AS SELECT value AS id, value % 4 AS g, CASE WHEN value % 5 = 0 THEN NULL ELSE (value * 7) % 11 END AS v, (value % 3)::double / 2 AS f, CASE WHEN value % 6 = 0 THEN NULL ELSE 'n' || (value % 3) END AS s, arrow_cast('d' || (value % 3), 'Dictionary(Int32, Utf8)') AS d, value / 10 AS o, CASE WHEN value % 2 = 0 THEN -0.0 ELSE 0.0 END AS z, 9007199254740993 + value % 2 AS big FROM generate_series(1, 40)";
/** Results of the real engine, or its error. */
const RESULTS: readonly (readonly [sql: string, result: string])[] = [
  ['SELECT count(*), count(v), sum(v), min(v), max(v), avg(v) FROM t', '40,32,168,0,10,5.25'],
  ['SELECT g, count(*), count(v), sum(v), min(v), max(v), avg(v) FROM t GROUP BY g ORDER BY g', '0,10,8,42,1,10,5.25 1,10,8,42,0,9,5.25 2,10,8,42,0,10,5.25 3,10,8,42,0,10,5.25'],
  ['SELECT s, d, sum(v), min(f), max(s) FROM t GROUP BY s, d ORDER BY s, d', 'n0,d0,33,0.0,n0 n1,d1,54,0.5,n1 n2,d2,47,1.0,n2 -,d0,34,0.0,-'],
  ['SELECT d, count(*), min(d), max(d) FROM t GROUP BY d ORDER BY d', 'd0,13,d0,d0 d1,14,d1,d1 d2,13,d2,d2'],
  ['SELECT v, count(*), sum(id) FROM t GROUP BY v ORDER BY v', '0,3,66 1,2,27 2,3,81 3,3,39 4,2,53 5,3,54 6,3,67 7,4,70 8,2,40 9,4,90 10,3,53 -,8,180'],
  ['SELECT z, count(*), sum(z) FROM t GROUP BY z ORDER BY count(*)', '0.0,40,0.0'],
  ['SELECT big::varchar, count(*), max(big)::varchar FROM t GROUP BY big ORDER BY big', 'Error during planning: Projections require unique expression names but the expression "CAST(t.big AS Utf8View)" at position 0 and "t.big" at position 3 have the same name. Consider aliasing ("AS") one of them.'],
  ['SELECT g, count(DISTINCT v), sum(DISTINCT v), count(DISTINCT s), count(DISTINCT d) FROM t GROUP BY g ORDER BY g', '0,8,42,2,3 1,8,42,3,3 2,8,42,2,3 3,8,42,3,3'],
  ['SELECT count(DISTINCT v), count(DISTINCT s), sum(DISTINCT f) FROM t', '11,3,1.5'],
  ['SELECT g, sum(v) FILTER (WHERE id > 20), count(*) FILTER (WHERE v IS NULL), min(s) FILTER (WHERE f > 0.4), sum(id) FILTER (WHERE id < 0) FROM t GROUP BY g ORDER BY g', '0,26,2,n1,- 1,15,2,n1,- 2,15,2,n1,- 3,26,2,n1,-'],
  ["SELECT g, array_to_string(array_agg(id ORDER BY v DESC, id), ' '), first_value(id ORDER BY v, id), last_value(id ORDER BY v, id), nth_value(id, 3 ORDER BY id DESC) FROM t GROUP BY g ORDER BY g", '0,20 40 36 28 12 4 32 24 16 8,8,40,32 1,5 25 17 9 1 37 29 21 13 33,33,25,29 2,10 30 14 6 34 26 18 2 38 22,22,30,30 3,15 35 3 39 31 23 7 27 19 11,11,35,31'],
  ["SELECT g, string_agg(s, '-' ORDER BY id) FROM t GROUP BY g ORDER BY g", '0,n1-n2-n1-n2-n1-n2-n1 1,n1-n2-n0-n1-n2-n0-n1-n2-n0-n1 2,n2-n1-n2-n1-n2-n1-n2 3,n0-n1-n2-n0-n1-n2-n0-n1-n2-n0'],
  ["SELECT g, string_agg(DISTINCT s, '+' ORDER BY s) FROM t GROUP BY g ORDER BY g", '0,n1+n2 1,n0+n1+n2 2,n1+n2 3,n0+n1+n2'],
  ["SELECT g, string_agg(s, '-' ORDER BY id), string_agg(DISTINCT s, '+' ORDER BY s) FROM t GROUP BY g", 'This feature is not implemented: Conflicting ordering requirements in aggregate functions is not supported'],
  ['SELECT g, median(v), approx_distinct(v), bool_and(v > 0), bool_or(v > 9), bit_and(v), bit_or(v), bit_xor(v) FROM t GROUP BY g ORDER BY g', '0,5.0,8,true,true,0,15,6 1,5.5,8,false,false,0,15,2 2,5.5,8,false,true,0,15,6 3,6.0,8,false,true,0,15,10'],
  ['SELECT g, round(stddev(v), 9), round(var_pop(v), 9), round(corr(v, id), 9), round(covar_samp(v, f), 9), round(regr_slope(v, id), 9) FROM t GROUP BY g ORDER BY g', '0,3.284161124,9.4375,0.445730296,-0.696428571,0.125 1,2.915475947,7.4375,-0.465491384,0.517857143,-0.109259259 2,3.453776401,10.4375,-0.261599999,-0.25,-0.071428571 3,3.845219667,12.9375,0.173478613,-0.625,0.053703704'],
  ['SELECT g, s, grouping(g), grouping(s), count(*), sum(v) FROM t GROUP BY ROLLUP(g, s) ORDER BY g, s, 3, 4', '0,n1,0,0,4,17 0,n2,0,0,3,5 0,-,0,0,3,20 0,-,0,1,10,42 1,n0,0,0,3,12 1,n1,0,0,4,16 1,n2,0,0,3,14 1,-,0,1,10,42 2,n1,0,0,3,7 2,n2,0,0,4,21 2,-,0,0,3,14 2,-,0,1,10,42 3,n0,0,0,4,21 3,n1,0,0,3,14 3,n2,0,0,3,7 3,-,0,1,10,42 -,-,1,1,40,168'],
  ['SELECT g, s, sum(v) FROM t GROUP BY GROUPING SETS ((g), (s), ()) ORDER BY g, s, 3', '0,-,42 1,-,42 2,-,42 3,-,42 -,n0,33 -,n1,54 -,n2,47 -,-,34 -,-,168'],
  ['SELECT g, d, count(*) FROM t WHERE id < 12 GROUP BY CUBE(g, d) ORDER BY g, d, 3', '0,d1,1 0,d2,1 0,-,2 1,d0,1 1,d1,1 1,d2,1 1,-,3 2,d0,1 2,d1,1 2,d2,1 2,-,3 3,d0,1 3,d1,1 3,d2,1 3,-,3 -,d0,3 -,d1,4 -,d2,4 -,-,11'],
  ['SELECT o, count(*), sum(v) FROM t GROUP BY o ORDER BY o', '0,9,49 1,10,37 2,10,36 3,10,46 4,1,-'],
  ['SELECT DISTINCT g, f FROM t ORDER BY g, f', '0,0.0 0,0.5 0,1.0 1,0.0 1,0.5 1,1.0 2,0.0 2,0.5 2,1.0 3,0.0 3,0.5 3,1.0'],
  ["SELECT id % 1 AS one, array_to_string(array_agg(DISTINCT g ORDER BY g), ' ') FROM t GROUP BY id % 1", '0,0 1 2 3'],
  ['SELECT g, sum(v) AS x FROM t GROUP BY g HAVING sum(v) > 40 ORDER BY g', '0,42 1,42 2,42 3,42'],
  ['SELECT g, max(v) AS m FROM t GROUP BY g ORDER BY m DESC, g LIMIT 2', '0,10 2,10'],
  ['SELECT s, min(id) FROM t GROUP BY s ORDER BY min(id) LIMIT 2', 'n1,1 n2,2'],
  ['SELECT id, min(v) FROM t GROUP BY id ORDER BY min(v) DESC NULLS LAST, id LIMIT 3', '3,10 14,10 36,10'],
  ["SELECT count(*), count(v), sum(v), min(v), avg(v), array_agg(v) IS NULL, string_agg(s, ','), median(v), bool_or(v > 1), stddev(v) FROM t WHERE id < 0", '0,0,-,-,-,true,-,-,-,-'],
  ['SELECT g, count(*), sum(v) FROM t WHERE id < 0 GROUP BY g', ''],
  ['SELECT g, sum(v), grouping(g) FROM t WHERE id < 0 GROUP BY GROUPING SETS ((g), ())', '-,-,1'],
  ['SELECT count(v), sum(v), min(v), max(s), avg(v), median(v), count(DISTINCT v), approx_distinct(v), first_value(v ORDER BY id) FROM t WHERE v IS NULL AND s IS NULL', '0,-,-,-,-,-,0,0,-'],
  ["SELECT g, count(v), sum(v), avg(v), max(v), array_to_string(array_agg(v), ' ', 'null') FROM t WHERE v IS NULL GROUP BY g ORDER BY g", '0,0,-,-,-,null null 1,0,-,-,-,null null 2,0,-,-,-,null null 3,0,-,-,-,null null'],
  ["SELECT g, sum(v), stddev(v), var_pop(v), median(v), array_to_string(array_agg(s), ' ') FROM t WHERE id = 7 GROUP BY g", '3,5,-,0.0,5.0,n1'],
  ['SELECT sum(x), min(x)::varchar, max(x)::varchar FROM (VALUES (9223372036854775807), (-9223372036854775808), (5)) x(x)', '4,-9223372036854775808,9223372036854775807'],
  ["SELECT sum(x), avg(x), max(x) FROM (VALUES (1.0), ('NaN'::double), ('Infinity'::double)) x(x)", 'NaN,NaN,NaN'],
  ["SELECT x, count(*) FROM (VALUES ('NaN'::double), ('NaN'::double), (1.0), (NULL)) x(x) GROUP BY x ORDER BY x", '1.0,1 NaN,2 -,1'],
  ['SELECT sum(x), avg(x) FROM (VALUES (1.10::decimal(5,2)), (2.25::decimal(5,2)), (NULL)) x(x)', '3.35,1.675000'],
  ['SELECT g, percentile_cont(2.0) WITHIN GROUP (ORDER BY f) FROM t GROUP BY g', 'Error during planning: Percentile value must be between 0.0 and 1.0 inclusive, 2 is invalid'],
];
/** Ways to run the same query. */
const WAYS: Readonly<Record<string, string | number | boolean>>[] = [
  { 'execution.target_partitions': 1 }, { 'execution.target_partitions': 4 }, { 'execution.target_partitions': 3, 'execution.batch_size': 1 }, { 'execution.target_partitions': 2, 'execution.batch_size': 7, 'optimizer.prefer_existing_sort': true },
  { 'execution.target_partitions': 4, 'execution.batch_size': 4, 'execution.skip_partial_aggregation_probe_rows_threshold': 1, 'execution.skip_partial_aggregation_probe_ratio_threshold': 0.1 },
  { 'execution.target_partitions': 4, 'execution.enable_migration_aggregate': false, 'execution.batch_size': 10 }, { 'execution.target_partitions': 2, 'execution.batch_size': 5, 'optimizer.repartition_aggregations': false }, { 'execution.target_partitions': 4, 'execution.batch_size': 16, 'runtime.memory_limit': '100M' },
];
for (const settings of WAYS) {
  test(`results with ${JSON.stringify(settings).replaceAll(/["{}]|execution\.|optimizer\./g, '')}`, async () => {
    const t = new TestSession(settings);
    await t.rows(TABLE);
    for (const [q, want] of RESULTS) assert.equal(await t.batches(q).then(text, (e: Error) => e.message), want, q);
  });
}
test('floating sums and means agree across groups, windows, and batch boundaries', async () => {
  for (const settings of [WAYS[0]!, WAYS[2]!, WAYS[4]!]) {
    const t = new TestSession(settings);
    const source = `(VALUES (1,1e16),(2,1e308),(1,1.0),(2,1e308),(1,-1e16),(2,-1e308),
      (3,NULL),(4,1e308),(4,1e308),(5,'Infinity'::double),(5,'-Infinity'::double),
      (6,'-Infinity'::double),(6,1.0),(7,'NaN'::double),(8,5e-324),(8,5e-324)) t(g,x)`;
    const expected = [[1, 1, 1 / 3], [2, 1e308, 1e308 / 3], [3, null, null], [4, Infinity, 1e308],
      [5, NaN, NaN], [6, -Infinity, -Infinity], [7, NaN, NaN], [8, 1e-323, 5e-324]];
    assert.deepEqual(await t.rows(`SELECT g, sum(x), avg(x) FROM ${source} GROUP BY g ORDER BY g`), expected);
    assert.deepEqual(await t.rows(`SELECT DISTINCT g, sum(x) OVER (PARTITION BY g), avg(x) OVER (PARTITION BY g) FROM ${source} ORDER BY g`), expected);
    assert.deepEqual(await t.rows(`SELECT sum(x), avg(x) FROM ${source} WHERE g = 1`), [[1, 1 / 3]]);
    assert.deepEqual(await t.rows(`SELECT sum(x), avg(x) FROM ${source} WHERE g = 4`), [[Infinity, 1e308]]);
    assert.deepEqual(await t.rows(`SELECT sum(x), avg(x) FROM ${source} WHERE false`), [[null, null]]);
  }
});
test('float aggregation keeps row and final rounding in their original positions', async () => {
  const t = new TestSession({ 'execution.target_partitions': 3, 'execution.batch_size': 1 });
  const rows = '(VALUES (1,1e16),(1,1.0),(2,-1e16),(3,1.0),(4,NULL)) t(k,x)';
  assert.deepEqual(await t.rows(`SELECT count(DISTINCT k), sum(x) FROM ${rows}`), [[4, 2]]);
  assert.deepEqual(await t.rows(`SELECT sum(DISTINCT x), avg(DISTINCT x), sum(x), avg(x) FROM ${rows}`), [[1, 1 / 3, 2, 0.5]]);
  assert.deepEqual(await t.rows(`SELECT sum(x + 1.0), sum(x + 2.0) FROM ${rows} WHERE abs(x) > 1`), [[0, 4]]);
  // 0.1 + 0.2 is exactly halfway between two doubles. The tiny negative term decides the tie.
  const tie = '(VALUES (1,0.1),(2,0.2),(3,-1e-100),(4,1125899906842624.0),(5,-1125899906842624.0)) t(i,x)';
  assert.deepEqual(await t.rows(`SELECT sum(x) FROM ${tie}`), [[0.3]]);
  assert.deepEqual(await t.rows(`SELECT sum(x) OVER (ORDER BY i) FROM ${tie} ORDER BY i DESC LIMIT 1`), [[0.3]]);
  assert.deepEqual(await t.rows('SELECT sum(x) FROM (SELECT 1e16 AS x UNION ALL SELECT 1.0 UNION ALL SELECT -1e16) s'), [[1]]);
});

test('the expected results are those of the real engine', { skip: python === '' }, () => {
  oracle([TABLE, ...RESULTS.map(([q]) => q)]).slice(1).forEach((r, i) => { assert.equal(oracleText(r), RESULTS[i]![1], RESULTS[i]![0]); });
});

const S = schemaOf({ a: D.Int64, b: D.Int64 });
/** Batches of two rows, whose first column counts up every `width` rows. */
const steps = function* (n: number, width: number, fail = false): Iterable<RecordBatch> { for (let i = 0; i < n; i++) yield batchOf(S, [[2 * i, 2 * i + 1].map((x) => BigInt(Math.floor(x / width))), [2 * i, 2 * i + 1].map((x) => BigInt(x % 3))]); if (fail) throw new Error('broken input'); };
/** Puts the operators of a query over another input. */
async function over(sql: string, input: ReturnType<typeof feed>['plan'], settings: Readonly<Record<string, string | number | boolean>> = {}): Promise<AggregateExec> {
  const t = new TestSession({ 'execution.target_partitions': 1, ...settings });
  await t.rows('CREATE TABLE x(a BIGINT, b BIGINT)');
  let p = await t.plan(sql);
  while (!(p instanceof AggregateExec)) p = p.children[0]!;
  return p.withChildren([input]) as AggregateExec;
}
test('groups come out as soon as sorted input has moved on', async () => {
  for (const [sql, order, want] of [
    ['SELECT a, sum(b) FROM x GROUP BY a', ['0'], ['0,4', '1,4']],
    ['SELECT a, b, count(*) FROM x GROUP BY a, b', ['0'], ['0,0,2', '0,1,2']],
  ] as const) {
    const { plan, log } = feed(S, [() => steps(1e9, 5)], { order: keysOf(S, ...order), infinite: true }), { ctx } = context({ 'execution.batch_size': 2 }), rows = (await over(sql, plan)).execute(0, ctx);
    const first = await rows.next();
    assert.ok(text([first.value as RecordBatch]).startsWith(want[0]), text([first.value as RecordBatch]));
    assert.ok(log.read[0]! < 20, String(log.read[0]));
    await rows.return();
    assert.deepEqual(log.closed, [true]);
  }
});
test('input is closed after errors, early ends and cancellation', async () => {
  for (const order of [null, keysOf(S, '0')]) {
    const failing = feed(S, [() => steps(50, 5, true)], { order }), plan = await over('SELECT a, sum(b) FROM x GROUP BY a', failing.plan);
    await assert.rejects(collect(plan.execute(0, context().ctx)), /broken input/);
    const stop = new AbortController(), long = feed(S, [() => steps(1e9, 1e12)], { order, infinite: true }), { ctx } = context({}, stop.signal), run = collect((await over('SELECT a, sum(b) FROM x GROUP BY a', long.plan)).execute(0, ctx));
    setTimeout(() => { stop.abort(new Error('stopped')); }, 20);
    await assert.rejects(run, /stopped/);
    assert.deepEqual([failing.log.closed, long.log.closed], [[true], [true]]);
  }
});
test('DISTINCT with LIMIT reads no more than it needs', async () => {
  const t = new TestSession({ 'execution.target_partitions': 1 });
  await t.rows('CREATE TABLE x(a BIGINT, b BIGINT)');
  const find = (p: Awaited<ReturnType<typeof t.plan>>): AggregateExec => (p instanceof AggregateExec ? p : find(p.children[0]!)), plan = find(await t.plan('SELECT DISTINCT a FROM x LIMIT 4')), { plan: input, log } = feed(S, [() => steps(1000, 1)]);
  assert.deepEqual(plan.limit, { kind: 'any', limit: 4 });
  assert.ok((await collect(plan.withChildren([input]).execute(0, context().ctx))).reduce((n, b) => n + b.numRows, 0) >= 4);
  assert.ok(log.read[0]! < 10);
  assert.deepEqual(log.closed, [true]);
});
test('Top-K groups rank NaN and signed zeros like a full sort', async () => {
  const t = new TestSession({ 'execution.target_partitions': 1 });
  for (const [agg, order, best, worse] of [
    ['min', 'ASC', '1', 'NaN'], ['max', 'DESC', 'NaN', '1'],
    ['min', 'ASC', '-0', '0'], ['max', 'DESC', '0', '-0'],
  ]) {
    // Exercise both the dense numeric loop and a group that starts with a null.
    for (const prefix of ['', '(2, NULL), ']) {
      const values = `${prefix}(1, '${best}'::double), (2, '${worse}'::double)`;
      const sql = `SELECT g, ${agg}(x) AS m FROM (VALUES ${values}) t(g, x) GROUP BY g ORDER BY m ${order} NULLS LAST`;
      assert.deepEqual(await t.rows(`${sql} LIMIT 1`), (await t.rows(sql)).slice(0, 1), sql);
    }
  }
  assert.deepEqual(await t.rows("SELECT DISTINCT x FROM (VALUES (1.0), (1.0), ('NaN'::double)) t(x) ORDER BY x LIMIT 1"), [[1]]);
});
test('EXPLAIN ANALYZE shows what each step did', async () => {
  for (const [settings, sql, want] of [
    [{}, 'SELECT g, sum(v) FROM t GROUP BY g', [/mode=FinalPartitioned.*output_rows=4,.*spill_count=0.*agg_expr_0_merge_time=/, /mode=Partial.*output_rows=4,.*reduction_factor=10% \(4\/40\)/]],
    [{ 'execution.skip_partial_aggregation_probe_rows_threshold': 1, 'execution.skip_partial_aggregation_probe_ratio_threshold': 0.1, 'execution.batch_size': 10 }, 'SELECT (value * 7) % 211, count(*) FROM generate_series(1, 200) GROUP BY 1', [/mode=Partial.*skipped_aggregation_rows=160,/]],
    [{ 'execution.target_partitions': 1 }, 'SELECT o, count(*) FROM (SELECT * FROM t ORDER BY o LIMIT 40) GROUP BY o', [/mode=Single, .*group_clustering_mode=Full.*output_rows=5,/]],
  ] as const) {
    const t = new TestSession({ 'execution.target_partitions': 4, ...settings });
    await t.rows(TABLE);
    const plan = String((await t.rows(`EXPLAIN ANALYZE ${sql}`))[0]![1]);
    for (const w of want) assert.match(plan, w);
  }
});
