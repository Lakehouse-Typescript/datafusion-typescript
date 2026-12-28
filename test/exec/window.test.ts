import { test } from 'node:test';
import assert from 'node:assert/strict';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D } from '../../src/arrow/datatype.ts';
import { StreamingTable } from '../../src/catalog/streaming.ts';
import { TestSession } from '../support/engine.ts';
import { batchOf, collect, oracleText, schemaOf, text } from '../support/exec.ts';
import { oracle, python } from '../support/oracle.ts';

const TABLE = "CREATE TABLE t AS SELECT column1 AS id, column2 AS p, column3 AS o, column4 AS x, column5 AS f, column6 AS s FROM (VALUES (1, 'a', 1, 10, 1.5, 'x'), (2, 'a', 1, NULL, 2.5, 'y'), (3, 'a', 2, 30, NULL, NULL), (4, 'a', 4, 5, -1.0, 'x'), (5, 'a', 7, 20, 0.5, 'z'), (6, 'b', 3, 7, 4.0, NULL), (7, 'b', 3, 7, 4.0, 'w'), (8, 'b', NULL, 1, 2.0, 'v'), (9, NULL, 5, NULL, NULL, 'u'), (10, NULL, 2, 8, 9.5, 'x'))";
/** Window expressions over the table, computed next to `id`. */
const CASES: [exprs: string, rows: string, localRows?: string][] = [
  ['row_number() OVER (PARTITION BY p ORDER BY o, id), rank() OVER (PARTITION BY p ORDER BY o), dense_rank() OVER (PARTITION BY p ORDER BY o)', '1,1,1,1 2,2,1,1 3,3,3,2 4,4,4,3 5,5,5,4 6,1,1,1 7,2,1,1 8,3,3,2 9,2,2,2 10,1,1,1'],
  ['percent_rank() OVER (PARTITION BY p ORDER BY o), cume_dist() OVER (PARTITION BY p ORDER BY o), ntile(2) OVER (PARTITION BY p ORDER BY id)', '1,0.0,0.4,1 2,0.0,0.4,1 3,0.5,0.6,1 4,0.75,0.8,2 5,1.0,1.0,2 6,0.0,0.6666666666666666,1 7,0.0,0.6666666666666666,1 8,1.0,1.0,2 9,1.0,1.0,1 10,0.0,0.5,2'],
  ['lag(x) OVER (PARTITION BY p ORDER BY id), lead(x, 2, -1) OVER (PARTITION BY p ORDER BY id), lag(s, 1) IGNORE NULLS OVER (ORDER BY id)', '1,-,30,- 2,10,5,x 3,-,20,y 4,30,-1,y 5,5,-1,x 6,-,1,z 7,7,-1,z 8,7,-1,w 9,-,-1,v 10,-,-1,u'],
  ['first_value(x) OVER (PARTITION BY p ORDER BY id), last_value(x) OVER (PARTITION BY p ORDER BY o), nth_value(x, 2) OVER (PARTITION BY p ORDER BY id)', '1,10,-,- 2,10,-,- 3,10,30,- 4,10,5,- 5,10,20,- 6,7,7,- 7,7,7,7 8,7,1,7 9,-,-,- 10,-,8,8'],
  ['first_value(x) IGNORE NULLS OVER (ORDER BY id DESC), last_value(s) IGNORE NULLS OVER (ORDER BY id), nth_value(id, -1) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING)', '1,8,x,2 2,8,y,3 3,8,y,4 4,8,x,5 5,8,z,6 6,8,z,7 7,8,w,8 8,8,v,9 9,8,u,10 10,8,x,10'],
  ['sum(x) OVER (ORDER BY id), sum(x) OVER (PARTITION BY p), sum(x) OVER (), sum(x) OVER (PARTITION BY p ORDER BY o)', '1,10,65,88,10 2,10,65,88,10 3,40,65,88,40 4,45,65,88,45 5,65,65,88,65 6,72,15,88,14 7,79,15,88,14 8,80,15,88,15 9,80,8,88,8 10,88,8,88,8'],
  ['sum(x) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), sum(x) OVER (ORDER BY id ROWS 2 PRECEDING), sum(x) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING)', '1,10,10,78 2,40,10,48 3,35,40,43 4,55,35,23 5,32,55,16 6,34,32,9 7,15,34,8 8,8,15,8 9,9,8,- 10,8,9,-'],
  ['sum(x) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 PRECEDING), count(x) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING), count(*) OVER (PARTITION BY p ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)', '1,-,1,5 2,-,2,4 3,10,2,3 4,10,2,2 5,30,2,1 6,35,2,3 7,25,1,2 8,27,1,1 9,14,1,2 10,8,0,1'],
  ['sum(id) OVER (ORDER BY o RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING), sum(id) OVER (ORDER BY o DESC RANGE BETWEEN 2 PRECEDING AND CURRENT ROW), sum(id) OVER (ORDER BY o NULLS FIRST RANGE BETWEEN 3 FOLLOWING AND 5 FOLLOWING)', '1,16,29,13 2,16,29,13 3,29,30,14 4,26,13,5 5,5,5,- 6,30,26,5 7,30,26,5 8,8,8,8 9,13,14,- 10,29,30,14'],
  ['sum(id) OVER (ORDER BY o GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW), sum(id) OVER (ORDER BY o GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING), first_value(id) OVER (ORDER BY o, id GROUPS 1 PRECEDING)', '1,3,26,1 2,3,26,1 3,16,17,2 4,17,14,7 5,14,8,9 6,26,13,10 7,26,13,6 8,13,-,5 9,13,13,4 10,16,17,3'],
  ['sum(id) OVER (ORDER BY f RANGE BETWEEN 1.0 PRECEDING AND 0.5 FOLLOWING), count(*) OVER (ORDER BY f DESC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND 1.5 FOLLOWING)', '1,14,7 2,11,6 3,12,10 4,4,8 5,5,8 6,13,4 7,13,4 8,11,7 9,12,10 10,10,1'],
  ['min(x) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), max(x) OVER (PARTITION BY p ORDER BY id), min(s) OVER (ORDER BY id ROWS 1 PRECEDING), max(s) OVER (ORDER BY id DESC)', '1,10,10,x,z 2,10,10,x,z 3,5,30,y,z 4,5,30,x,z 5,5,30,x,z 6,7,7,z,x 7,1,7,w,x 8,1,7,v,x 9,1,-,u,x 10,8,8,u,x'],
  ['avg(x) OVER (PARTITION BY p ORDER BY id), avg(f) OVER (ORDER BY id ROWS 2 PRECEDING), avg(x::decimal(10,2)) OVER (ORDER BY id ROWS 1 PRECEDING)', '1,10.0,1.5,10.000000 2,10.0,2.0,10.000000 3,20.0,2.0,30.000000 4,15.0,0.75,17.500000 5,16.25,-0.25,12.500000 6,7.0,1.1666666666666667,13.500000 7,7.0,2.8333333333333335,7.000000 8,5.0,3.3333333333333335,4.000000 9,-,3.0,1.000000 10,8.0,5.75,8.000000'],
  ['sum(f) OVER (ORDER BY id), sum(f) OVER (ORDER BY id ROWS 1 PRECEDING), sum(x::decimal(10,2)) OVER (PARTITION BY p ORDER BY id)', '1,1.5,1.5,10.00 2,4.0,4.0,10.00 3,4.0,2.5,40.00 4,3.0,-1.0,45.00 5,3.5,-0.5,65.00 6,7.5,4.5,7.00 7,11.5,8.0,14.00 8,13.5,6.0,15.00 9,13.5,2.0,- 10,23.0,9.5,8.00'],
  ['count(DISTINCT s) OVER (ORDER BY id ROWS 3 PRECEDING), count(DISTINCT x) OVER (PARTITION BY p), sum(DISTINCT x) OVER (ORDER BY id)', '1,1,4,10 2,2,4,10 3,2,4,40 4,2,4,45 5,3,4,65 6,2,2,72 7,3,2,72 8,3,2,73 9,3,1,73 10,4,1,81'],
  ["sum(x) FILTER (WHERE id % 2 = 0) OVER (ORDER BY id), count(*) FILTER (WHERE s = 'x') OVER (ORDER BY id ROWS 2 PRECEDING), max(x) FILTER (WHERE x < 20) OVER (PARTITION BY p)", '1,-,1,10 2,-,1,10 3,-,1,10 4,5,1,10 5,5,1,10 6,12,1,7 7,12,0,7 8,13,0,7 9,13,0,8 10,21,1,8'],
  ['median(f) OVER (ORDER BY id ROWS 2 PRECEDING), percentile_cont(f, 0.25) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING), median(x) OVER (PARTITION BY p ORDER BY id)', '1,1.5,1.75,10.0 2,2.0,1.75,10.0 3,2.0,0.25,20.0 4,0.75,-0.25,10.0 5,-0.25,-0.25,15.0 6,0.5,0.125,7.0 7,4.0,1.625,7.0 8,4.0,3.0,7.0 9,3.0,3.0,- 10,5.75,3.875,8.0'],
  // Subtracting moments in the reference engine and merging them here differ in the last few digits.
  ['var_pop(x) OVER (ORDER BY id ROWS 1 PRECEDING), stddev(x) OVER (PARTITION BY p), var_samp(x) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING), stddev_pop(f) OVER (PARTITION BY p ORDER BY id)', '1,0.0,11.086778913041726,312.5,0.0 2,0.0,11.086778913041726,158.33333333333334,0.5 3,0.0,11.086778913041726,66.33333333333334,0.5 4,156.25,11.086778913041726,56.33333333333334,1.4719601443879744 5,56.25,11.086778913041726,12.000000000000014,1.2930100540985752 6,42.25,3.4641016151377544,18.00000000000003,0.0 7,7.105427357601002e-15,3.4641016151377544,24.50000000000003,0.0 8,9.000000000000009,3.4641016151377544,-,0.9428090415820634 9,0.0,-,-,- 10,0.0,-,-,0.0',
    '1,0.0,11.086778913041726,312.5,0.0 2,0.0,11.086778913041726,158.33333333333334,0.5 3,0.0,11.086778913041726,66.33333333333333,0.5 4,156.25,11.086778913041726,56.333333333333336,1.4719601443879744 5,56.25,11.086778913041726,12.0,1.2930100540985752 6,42.25,3.4641016151377544,18.0,0.0 7,0.0,3.4641016151377544,24.5,0.0 8,9.0,3.4641016151377544,-,0.9428090415820634 9,0.0,-,-,- 10,0.0,-,-,0.0'],
  ["array_agg(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), string_agg(s, '-') OVER (PARTITION BY p ORDER BY id), bool_or(x > 20) OVER (PARTITION BY p ORDER BY id)", '1,[1, 2],x,false 2,[1, 2, 3],x-y,false 3,[2, 3, 4],x-y,true 4,[3, 4, 5],x-y-x,true 5,[4, 5, 6],x-y-x-z,true 6,[5, 6, 7],-,false 7,[6, 7, 8],w,false 8,[7, 8, 9],w-v,false 9,[8, 9, 10],u,- 10,[9, 10],u-x,false'],
  ['corr(x, f) OVER (PARTITION BY p ORDER BY id), covar_samp(x, id) OVER (ORDER BY id ROWS 3 PRECEDING), bit_xor(x) OVER (ORDER BY id ROWS 1 PRECEDING)', '1,-,-,10 2,-,-,10 3,-,20.0,30 4,1.0,-1.7763568394002505e-15,27 5,0.43355498476206006,-5.000000000000002,17 6,-,-9.000000000000002,19 7,-,-1.1666666666666667,0 8,0.9999999999999999,-9.5,6 9,-,-3.0,1 10,-,1.8333333333333337,8',
    '1,-,-,10 2,-,-,10 3,-,20.0,30 4,1.0,-1.7763568394002505e-15,27 5,0.43355498476206006,-5.0,17 6,-,-9.0,19 7,-,-1.1666666666666667,0 8,0.9999999999999999,-9.5,6 9,-,-3.0,1 10,-,1.833333333333333,8'],
];
const QUERIES: [sql: string, rows: string][] = [
  ['SELECT id, row_number() OVER w, sum(x) OVER (w ROWS 1 PRECEDING), count(*) OVER (PARTITION BY p) - 1 FROM t WINDOW w AS (PARTITION BY p ORDER BY id) ORDER BY id', '1,1,10,4 2,2,10,4 3,3,30,4 4,4,35,4 5,5,25,4 6,1,7,2 7,2,14,2 8,3,8,2 9,1,-,1 10,2,8,1'],
  ['SELECT p, sum(sum(x)) OVER (ORDER BY p), rank() OVER (ORDER BY count(*)) FROM t GROUP BY p ORDER BY p', 'a,65,3 b,80,2 -,88,1'],
  ['SELECT id, x FROM t QUALIFY row_number() OVER (PARTITION BY p ORDER BY x DESC NULLS LAST) = 1 ORDER BY id', '3,30 6,7 10,8'],
  ['SELECT id FROM t ORDER BY sum(x) OVER (PARTITION BY p ORDER BY id) NULLS FIRST, id', '9 6 10 1 2 7 8 3 4 5'],
  ['SELECT id, sum(x) OVER (ORDER BY p, o RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t ORDER BY id', '1,88 2,88 3,78 4,48 5,43 6,23 7,23 8,9 9,- 10,8'],
  ['SELECT id, count(*) OVER (ORDER BY 1), sum(id) OVER (ORDER BY id RANGE BETWEEN 0 PRECEDING AND CURRENT ROW) FROM t WHERE id < 4 ORDER BY id', '1,3,1 2,3,2 3,3,3'],
  ['SELECT sum(x) OVER (ORDER BY id) FROM t WHERE id > 100', ''],
  ["SELECT id, sum(id) OVER (ORDER BY to_timestamp(id * 86400) RANGE BETWEEN interval '2 day' PRECEDING AND interval '1 day' FOLLOWING) FROM t ORDER BY id", '1,3 2,6 3,10 4,14 5,18 6,22 7,26 8,30 9,34 10,27'],
  ['SELECT id, sum(id) OVER (PARTITION BY f IS NULL ORDER BY f, id ROWS 1 PRECEDING), dense_rank() OVER (ORDER BY f IS NULL, f) FROM t ORDER BY id', '1,6,3 2,10,5 3,3,8 4,4,1 5,9,2 6,8,6 7,13,6 8,9,4 9,12,8 10,17,7'],
];
// A high key switches the vector to bigint storage. Subtracting an unsigned
// RANGE offset still stops at zero and includes every peer at that boundary.
for (const [offset, expected] of [
  ['1', '1,2,2 2,2,2 3,2,2 4,3,3 5,4,4 6,6,6'],
  ['9007199254740993', '1,2,2 2,2,2 3,2,2 4,2,2 5,3,3 6,6,6'],
] as const) {
  QUERIES.push([`SELECT id,
    count(*) OVER (ORDER BY x RANGE BETWEEN UNBOUNDED PRECEDING AND ${offset} PRECEDING),
    count(*) OVER (ORDER BY x DESC RANGE BETWEEN ${offset} FOLLOWING AND UNBOUNDED FOLLOWING)
    FROM (SELECT id, arrow_cast(a, 'UInt64') x FROM
      (VALUES (1,0),(2,0),(3,1),(4,9007199254740993),(5,9007199254740994),(6,NULL)) t(id,a))
    ORDER BY id`, expected]);
}
// One partition needs more than doubles hold, and those after it do not.
QUERIES.push(
  ["SELECT id, sum(y) OVER (PARTITION BY p), avg(y::decimal(20,2)) OVER (PARTITION BY p), sum(y) OVER (PARTITION BY p ORDER BY id ROWS 1 PRECEDING) FROM (SELECT id, p, CASE p WHEN 'a' THEN 5000000000000000 ELSE id END y FROM t) ORDER BY id", '1,25000000000000000,5000000000000000.000000,5000000000000000 2,25000000000000000,5000000000000000.000000,10000000000000000 3,25000000000000000,5000000000000000.000000,10000000000000000 4,25000000000000000,5000000000000000.000000,10000000000000000 5,25000000000000000,5000000000000000.000000,10000000000000000 6,21,7.000000,6 7,21,7.000000,13 8,21,7.000000,15 9,19,9.500000,9 10,19,9.500000,19'],
  ["SELECT id, sum(y) OVER (PARTITION BY p), sum(y) OVER (ORDER BY id) FROM (SELECT id, p, arrow_cast(CASE p WHEN 'a' THEN 999999999 ELSE id END, 'Decimal32(9, 0)') y FROM t) ORDER BY id", '1,705032699,999999999 2,705032699,1999999998 3,705032699,-1294967299 4,705032699,-294967300 5,705032699,705032699 6,21,705032705 7,21,705032712 8,21,705032720 9,19,705032729 10,19,705032739'],
);
const ERRORS: [sql: string, message: string][] = [
  ['SELECT id, sum(x) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 PRECEDING) FROM t', 'Error during planning: Invalid window frame: start bound (1 FOLLOWING) cannot be larger than end bound (2 PRECEDING)'],
  ['SELECT id, sum(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED FOLLOWING AND CURRENT ROW) FROM t', 'Error during planning: Invalid window frame: start bound cannot be UNBOUNDED FOLLOWING'],
  ['SELECT id, sum(x) OVER (ORDER BY id ROWS -1 PRECEDING) FROM t', 'Error during planning: Invalid window frame: frame offsets for ROWS / GROUPS must be non negative integers'],
  ['SELECT id, sum(x) OVER (ORDER BY id, o RANGE 1 PRECEDING) FROM t', 'Error during planning: RANGE requires exactly one ORDER BY column'],
  ['SELECT id, sum(x) OVER (RANGE 1 PRECEDING) FROM t', 'Error during planning: RANGE requires exactly one ORDER BY column'],
  ['SELECT id, sum(x) OVER (GROUPS 1 PRECEDING) FROM t', 'Error during planning: GROUPS requires an ORDER BY clause'],
  ['SELECT id, avg(DISTINCT f) OVER (ORDER BY id ROWS 1 PRECEDING) FROM t', 'This feature is not implemented: Aggregate can not be used as a sliding accumulator because `retract_batch` is not implemented: avg(DISTINCT t.f) ORDER BY [t.id ASC NULLS LAST] ROWS BETWEEN 1 PRECEDING AND CURRENT ROW'],
  ['SELECT id, sum(DISTINCT f) OVER (ORDER BY id ROWS 1 PRECEDING) FROM t', 'This feature is not implemented: SUM(DISTINCT) over sliding window frames is only supported for Int64, got Float64'],
  ['SELECT id, bool_and(x > 1) OVER (ORDER BY id ROWS 1 PRECEDING) FROM t', 'This feature is not implemented: Aggregate can not be used as a sliding accumulator because `retract_batch` is not implemented: bool_and(t.x > Int64(1)) ORDER BY [t.id ASC NULLS LAST] ROWS BETWEEN 1 PRECEDING AND CURRENT ROW'],
  ['SELECT id, ntile(0) OVER (ORDER BY id) FROM t', 'Execution error: NTILE requires a positive integer'],
  ['SELECT id, nth_value(x) OVER (ORDER BY id) FROM t', 'Execution error: Expected a signed integer literal for the second argument of nth_value'],
  ['SELECT id, count(DISTINCT x, f) OVER (ORDER BY id) FROM t', 'This feature is not implemented: COUNT DISTINCT with multiple arguments'],
  ['SELECT id FROM t WHERE sum(x) OVER () > 1', "Error during planning: Window function calls are not allowed in WHERE: 'sum(t.x) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING'"],
  ['SELECT sum(sum(x) OVER ()) OVER () FROM t', "Error during planning: Window function calls cannot be nested: 'sum(t.x) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING' is nested inside 'sum(sum(t.x) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING'"],
  ['SELECT id, row_number() OVER nope FROM t', 'Error during planning: The window nope is not defined!'],
];
const queryOf = (exprs: string): string => `SELECT id, ${exprs} FROM t ORDER BY id`;
const SETTINGS: Readonly<Record<string, number | boolean>>[] = [{ 'execution.target_partitions': 1 }, { 'execution.target_partitions': 1, 'execution.batch_size': 1 }, { 'execution.target_partitions': 3, 'execution.batch_size': 2 }, { 'execution.target_partitions': 4, 'optimizer.repartition_windows': false, 'execution.batch_size': 3 }];

test('window functions and frames, whatever the batches', async () => {
  for (const settings of SETTINGS) {
    const t = new TestSession(settings);
    await t.rows(TABLE);
    for (const [q, want] of [...CASES.map(([e, r, local]) => [queryOf(e), local ?? r] as const), ...QUERIES]) assert.equal(text(await t.batches(q)), want, q);
  }
});
test('floating sums and averages recover when non-finite values leave the frame', async () => {
  for (const settings of SETTINGS) {
    const t = new TestSession(settings);
    assert.deepEqual(await t.rows(`SELECT sum(x) OVER w, avg(x) OVER w
      FROM (VALUES (1,'NaN'::double), (2,1.5), (3,2.5), (4,'Infinity'::double),
                   (5,'-Infinity'::double), (6,NULL), (7,NULL), (8,6.0)) t(i,x)
      WINDOW w AS (ORDER BY i ROWS 1 PRECEDING) ORDER BY i`), [
      [NaN, NaN], [NaN, NaN], [4, 2], [Infinity, Infinity],
      [NaN, NaN], [-Infinity, -Infinity], [null, null], [6, 6],
    ]);
    assert.deepEqual(await t.rows(`SELECT sum(x) FILTER (WHERE i <> 3) OVER w, avg(x) FILTER (WHERE i <> 3) OVER w
      FROM (VALUES (1,1,1,'Infinity'::double), (2,1,1,'Infinity'::double), (3,1,2,'NaN'::double), (4,1,2,3.0),
                   (5,1,3,5.0), (6,1,3,7.0), (7,1,4,'-Infinity'::double), (8,2,1,2.0)) t(i,p,g,x)
      WINDOW w AS (PARTITION BY p ORDER BY g GROUPS 1 PRECEDING) ORDER BY i`), [
      [Infinity, Infinity], [Infinity, Infinity], [Infinity, Infinity], [Infinity, Infinity],
      [15, 5], [15, 5], [-Infinity, -Infinity], [2, 2],
    ]);
  }
});
test('rolling sums and averages retain finite values as outliers leave or cancel', async () => {
  for (const settings of SETTINGS) {
    const t = new TestSession(settings);
    assert.deepEqual(await t.rows(`SELECT sum(x) OVER w, avg(x) OVER w
      FROM (VALUES (1,1e20), (2,1), (3,2), (4,3), (5,4), (6,NULL), (7,NULL),
                   (8,1e308), (9,1e308), (10,-1e308), (11,2), (12,4)) t(i,x)
      WINDOW w AS (ORDER BY i ROWS 1 PRECEDING) ORDER BY i`), [
      [1e20, 1e20], [1e20, 5e19], [3, 1.5], [5, 2.5], [7, 3.5], [4, 4], [null, null],
      [1e308, 1e308], [Infinity, 1e308], [0, 0], [-1e308, -5e307], [6, 3],
    ]);
    assert.deepEqual(await t.rows(`SELECT sum(x) FILTER (WHERE i <> 3) OVER w, avg(x) FILTER (WHERE i <> 3) OVER w
      FROM (VALUES (1,1,1,1e20), (2,1,1,1), (3,1,2,1e30), (4,1,2,1e-100),
                   (5,1,3,-1e20), (6,1,3,-1), (7,2,1,2)) t(i,p,g,x)
      WINDOW w AS (PARTITION BY p ORDER BY g GROUPS UNBOUNDED PRECEDING) ORDER BY i`), [
      [1e20, 5e19], [1e20, 5e19], [1e20, 1e20 / 3], [1e20, 1e20 / 3],
      [1e-100, 1e-100 / 5], [1e-100, 1e-100 / 5], [2, 2],
    ]);
  }
});
test('dialect overrides retain the sliding implementation when the accumulator is unchanged', async () => {
  const t = new TestSession(), registry = t.state.functions.aggregate;
  for (const name of ['sum', 'avg']) {
    const original = registry.get(name)!;
    registry.replace(original, { ...original, splitConstant: undefined, create: args => original.create(args) });
  }
  assert.deepEqual(await t.rows(`SELECT sum(x) OVER w, avg(x) OVER w, sum(x) OVER (ORDER BY i)
    FROM (VALUES (1,1e20), (2,1), (3,2), (4,-1e20)) t(i,x)
    WINDOW w AS (ORDER BY i ROWS 1 PRECEDING) ORDER BY i`),
    [[1e20, 1e20, 1e20], [1e20, 5e19, 1e20], [3, 1.5, 1e20], [-1e20, -5e19, 3]]);
});
test('a dialect that changes how sum evaluates keeps its own result across partitions', async () => {
  const t = new TestSession(), registry = t.state.functions.aggregate, original = registry.get('sum')!;
  registry.replace(original, { ...original, create(args) {
    const acc = original.create(args), evaluate = acc.evaluate.bind(acc);
    acc.evaluate = n => {
      const v = evaluate(n);
      for (let i = 0; i < n; i++) (v.data as Float64Array)[i]! *= 2;
      return v;
    };
    return acc;
  } });
  assert.deepEqual(await t.rows(`SELECT sum(x) OVER w, sum(x) OVER (PARTITION BY p ORDER BY i)
    FROM (VALUES (1,1,1.0), (2,1,2.0), (3,1,3.0), (4,2,4.0)) t(i,p,x)
    WINDOW w AS (PARTITION BY p ORDER BY i ROWS 1 PRECEDING) ORDER BY i`), [[2, 2], [6, 6], [10, 12], [8, 8]]);
});
test('sliding variance and standard deviation recover as non-finite values and outliers leave', async () => {
  const single = [0, null, 0, null], invalid = [NaN, NaN, NaN, NaN], adjacent = [0.25, 0.5, 0.5, Math.SQRT1_2];
  for (const settings of SETTINGS) {
    const t = new TestSession(settings);
    assert.deepEqual(await t.rows(`SELECT var_pop(x) OVER w, var_samp(x) OVER w, stddev_pop(x) OVER w, stddev(x) OVER w
      FROM (VALUES (1,'NaN'::double), (2,1.0), (3,2.0), (4,'Infinity'::double), (5,'-Infinity'::double),
                   (6,2.0), (7,4.0), (8,NULL), (9,NULL), (10,1e16), (11,1.0), (12,2.0), (13,3.0)) t(i,x)
      WINDOW w AS (ORDER BY i ROWS 1 PRECEDING) ORDER BY i`), [
      single, invalid, adjacent, invalid, invalid, invalid, [1, 2, 1, Math.SQRT2], single, [null, null, null, null],
      single, [2.5e31, 5e31, 5e15, Math.sqrt(5e31)], adjacent, adjacent,
    ]);
    assert.deepEqual(await t.rows(`SELECT var_pop(x) OVER (ORDER BY i ROWS 1 PRECEDING)
      FROM (VALUES (1,1e308), (2,-1e308), (3,1.0), (4,2.0)) t(i,x) ORDER BY i`),
      [[0], [Infinity], [Infinity], [0.25]]);
    const finite = [8 / 3, Math.sqrt(8 / 3)];
    assert.deepEqual(await t.rows(`SELECT var_pop(x) FILTER (WHERE i <> 3) OVER w, stddev_pop(x) FILTER (WHERE i <> 3) OVER w
      FROM (VALUES (1,1,1,'Infinity'::double), (2,1,1,NULL), (3,1,2,'NaN'::double), (4,1,2,3.0),
                   (5,1,3,5.0), (6,1,3,7.0), (7,1,4,'-Infinity'::double), (8,2,1,2.0)) t(i,p,g,x)
      WINDOW w AS (PARTITION BY p ORDER BY g GROUPS 1 PRECEDING) ORDER BY i`), [
      [0, 0], [0, 0], [NaN, NaN], [NaN, NaN], finite, finite, [NaN, NaN], [0, 0],
    ]);
  }
});
const PAIRS = ['corr', 'covar_pop', 'covar_samp', 'regr_count', 'regr_avgx', 'regr_avgy',
  'regr_sxx', 'regr_syy', 'regr_sxy', 'regr_slope', 'regr_intercept', 'regr_r2'];
test('paired statistics recover when either input loses an outlier', async () => {
  const calls = PAIRS.map(f => `${f}(y,x) OVER w`).join(', ');
  for (const settings of SETTINGS) {
    const t = new TestSession(settings);
    const rows = await t.rows(`SELECT ${calls} FROM (VALUES
      (1,'NaN'::double,1), (2,1,3), (3,2,5), (4,3,'Infinity'::double), (5,1,3), (6,2,5),
      (7,'-Infinity'::double,4), (8,1,3), (9,2,5), (10,1e16,-1e300), (11,1,3), (12,2,5),
      (13,NULL,3), (14,4,NULL), (15,2,5), (16,2,5)) t(i,x,y)
      WINDOW w AS (ORDER BY i ROWS 1 PRECEDING) ORDER BY i`);
    for (const i of [3, 6, 9, 12]) assert.deepEqual(rows[i - 1], [1, 0.5, 1, 2, 1.5, 4, 0.5, 2, 1, 2, 1, 1]);
    const single = [null, 0, null, 1, 2, 5, 0, 0, 0, null, null, null];
    assert.deepEqual(rows.slice(12), [
      single, [null, null, null, 0, null, null, null, null, null, null, null, null],
      single, [null, 0, 0, 2, 2, 5, 0, 0, 0, null, null, null],
    ]);
  }
});
test('rolling variance equals self-covariance and preserves a unit regression intercept at 2^52', async () => {
  for (const settings of SETTINGS) {
    const t = new TestSession(settings);
    for (const preceding of [1, 3]) {
      const rows = await t.rows(`SELECT var_samp(x) OVER w, covar_samp(x,x) OVER w,
        stddev_pop(x) OVER w, regr_intercept(y,x) OVER w
        FROM (SELECT value AS i, 4503599627370496 + value AS x, 4503599627370497 + value AS y
              FROM generate_series(0,12))
        WINDOW w AS (ORDER BY i ROWS ${preceding} PRECEDING) ORDER BY i`);
      assert.equal(rows.length, 13);
      for (const [i, row] of rows.entries()) {
        const n = Math.min(i, preceding) + 1;
        const sample = n === 1 ? null : n * (n + 1) / 12;
        assert.deepEqual(row, [sample, sample, Math.sqrt((n * n - 1) / 12), n === 1 ? null : 1]);
      }
    }
  }
});
test('paired windows preserve small variations around a large mean', async () => {
  for (const settings of SETTINGS) {
    const t = new TestSession(settings);
    const rows = await t.rows(`SELECT corr(i,x) OVER w, covar_pop(i,x) OVER w, regr_slope(i,x) OVER w, regr_sxx(i,x) OVER w
      FROM (SELECT value AS i, 1e16 + 2.0 * value AS x FROM generate_series(0,8))
      WINDOW w AS (ORDER BY i ROWS 1 PRECEDING) ORDER BY i`);
    assert.deepEqual(rows.slice(1), Array(8).fill([1, 0.5, 0.5, 2]));
    assert.deepEqual(await t.rows(`SELECT regr_avgx(i,x) OVER w, covar_pop(i,x) OVER w FROM
      (VALUES (0,1e308), (1,-1e308), (2,1e308)) t(i,x) WINDOW w AS (ORDER BY i ROWS 1 PRECEDING) ORDER BY i`),
      [[1e308, 0], [0, -5e307], [0, 5e307]]);
  }
});
test('paired windows match fresh two-pass statistics across partitions, peers and batch boundaries', async () => {
  const data = Array.from({ length: 80 }, (_, i) => ({
    i, p: Math.floor(i / 40), g: Math.floor(i / 3),
    x: i % 7 === 2 ? null : i % 13, y: i % 11 === 3 ? null : (i * i) % 31,
  }));
  const values = data.map(({ i, p, g, x, y }) => `(${i},${p},${g},${x},${y})`).join(',');
  const calls = PAIRS.map(f => `${f}(y,x) FILTER (WHERE i % 5 <> 1) OVER w`).join(', ');
  for (const [order, frame, low, high] of [
    ['i', 'ROWS BETWEEN 7 PRECEDING AND 2 FOLLOWING', -7, 2],
    ['g', 'GROUPS BETWEEN 2 PRECEDING AND CURRENT ROW', -2, 0],
    ['g', 'RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING', 1, 3],
  ] as const) {
    const sql = `SELECT ${calls} FROM (VALUES ${values}) t(i,p,g,x,y)
      WINDOW w AS (PARTITION BY p ORDER BY ${order} ${frame}) ORDER BY i`;
    for (const settings of SETTINGS) {
      const rows = await new TestSession(settings).rows(sql);
      assert.equal(rows.length, data.length);
      for (const current of data) {
        const pairs = data.filter(r => r.p === current.p && r[order] >= current[order] + low &&
          r[order] <= current[order] + high && r.i % 5 !== 1 && r.x !== null && r.y !== null);
        const n = pairs.length, mx = pairs.reduce((sum, r) => sum + r.x!, 0) / n, my = pairs.reduce((sum, r) => sum + r.y!, 0) / n;
        const xx = pairs.reduce((sum, r) => sum + (r.x! - mx) ** 2, 0);
        const yy = pairs.reduce((sum, r) => sum + (r.y! - my) ** 2, 0);
        const xy = pairs.reduce((sum, r) => sum + (r.x! - mx) * (r.y! - my), 0);
        const corr = xx && yy ? xy / Math.sqrt(xx * yy) : null;
        const expected = [corr, n ? xy / n : null, n > 1 ? xy / (n - 1) : null, n,
          n ? mx : null, n ? my : null, n ? xx : null, n ? yy : null, n ? xy : null,
          xx ? xy / xx : null, xx ? my - mx * xy / xx : null, corr === null ? null : corr ** 2];
        expected.forEach((want, k) => {
          const got = rows[current.i]![k];
          assert.ok(got === want || (typeof got === 'number' && want !== null && Math.abs(got - want) < 1e-10),
            `${PAIRS[k]} ${frame} at row ${current.i}: ${got} instead of ${want}`);
        });
      }
    }
  }
});
test('sliding count distinct counts compound keys as a single struct', async () => {
  const t = new TestSession();
  const query = (key: string) => t.rows(`SELECT count(DISTINCT ${key}) OVER (ORDER BY id ROWS 2 PRECEDING)
    FROM (VALUES (1,1,5), (2,1,6), (3,2,6)) t(id,k,v) ORDER BY id`);
  await assert.rejects(query('k, v'), /COUNT DISTINCT with multiple arguments/);
  assert.deepEqual(await query('struct(k, v)'), [[1], [2], [3]]);
});
test('disjoint float frames do not carry rounding errors from previous rows', async () => {
  for (const settings of SETTINGS) {
    const t = new TestSession(settings);
    assert.deepEqual(await t.rows(`SELECT sum(x) OVER w, avg(x) OVER w
      FROM (VALUES (1,1e25), (2,1.25), (3,2.5), (4,NULL), (5,-2.0)) t(i,x)
      WINDOW w AS (ORDER BY i ROWS CURRENT ROW) ORDER BY i`), [
      [1e25, 1e25], [1.25, 1.25], [2.5, 2.5], [null, null], [-2, -2],
    ]);
  }
});
test('what cannot be computed', async () => {
  const t = new TestSession();
  await t.rows(TABLE);
  for (const [q, want] of ERRORS) await assert.rejects(t.rows(q), (e: Error) => { assert.equal(e.message.split('\n')[0], want); return true; });
});
test('the expected values are those of the real engine', { skip: python === '' }, () => {
  const all = [...CASES.map(([e, r]) => [queryOf(e), r] as const), ...QUERIES, ...ERRORS];
  oracle([TABLE, ...all.map(([q]) => q)]).slice(1).forEach((r, i) => { assert.equal(oracleText(r).split('\n')[0], all[i]![1], all[i]![0]); });
});

/** Rows in the order of a, b, c and id. */
const S = schemaOf({ a: D.Int64, b: D.Int64, c: D.Int64, id: D.Int64, v: D.Int64 });
const ROWS = Array.from({ length: 200 }, (_, i) => [(i + 1) % 3, (i + 1) % 4, (i + 1) % 5, i + 1, ((i + 1) * 37) % 11]).sort((x, y) => { for (let k = 0; k < 4; k++) if (x[k] !== y[k]) return x[k]! - y[k]!; return 0; });
const batches = (size: number): RecordBatch[] => Array.from({ length: Math.ceil(ROWS.length / size) }, (_, b) => { const r = ROWS.slice(b * size, (b + 1) * size); return batchOf(S, S.fields.map((_f, c) => r.map((x) => x[c]!))); });
const ORDER = (await new TestSession().engine.sql('SELECT * FROM (SELECT 1 AS a, 2 AS b, 3 AS c, 4 AS id) ORDER BY a, b, c, id'));
const register = (t: TestSession, table: StreamingTable): void => { t.state.catalogs.get('datafusion')!.schema('public')!.register!('o', table); };
/** A session with those rows as an endless table, and whether its stream is still open. */
function endless(size: number, more: () => Iterable<RecordBatch> = () => []): { t: TestSession; state: { open: boolean; read: number } } {
  const t = new TestSession({ 'execution.target_partitions': 1, 'execution.batch_size': size }), state = { open: false, read: 0 };
  assert.equal(ORDER.kind, 'sort');
  const sortOrder = ORDER.kind === 'sort' ? ORDER.keys : [];
  const open = async function* (): AsyncGenerator<RecordBatch, void, undefined> { state.open = true; try { for (const list of [batches(size), more()]) for (const b of list) { state.read++; yield b; } } finally { state.open = false; } };
  register(t, new StreamingTable(S, [{ schema: S, open }], { infinite: true, sortOrder }));
  return { t, state };
}
test('endless input needs no sort, whatever part of the order it has', async () => {
  for (const [call, mode] of [
    ['sum(v) OVER (PARTITION BY a ORDER BY b)', 'Sorted'],
    ['sum(v) OVER (PARTITION BY a, b ORDER BY c ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)', 'Sorted'],
    ['count(*) OVER (PARTITION BY b, a ORDER BY c RANGE 1 PRECEDING)', 'Sorted'],
    ['sum(v) OVER (PARTITION BY v ORDER BY a)', 'Linear'],
    ['row_number() OVER (PARTITION BY v % 5 ORDER BY a, b, c, id)', 'Linear'],
    ['rank() OVER (PARTITION BY a, v ORDER BY b)', 'PartiallySorted([0])'],
    ['max(v) OVER (PARTITION BY v, b, a ORDER BY c)', 'PartiallySorted([2, 1])'],
    ['sum(v) OVER (PARTITION BY a, b, v ORDER BY c, id ROWS 1 PRECEDING)', 'PartiallySorted([0, 1])'],
    ['first_value(v) OVER (PARTITION BY b ORDER BY a)', 'Linear'],
    ['lag(v) OVER (ORDER BY a, b, c, id)', 'Sorted'],
  ] as const) {
    const plain = new TestSession({ 'execution.target_partitions': 1 }), q = `SELECT id, ${call} AS x FROM o`;
    register(plain, new StreamingTable(S, [{ schema: S, async *open() { yield* batches(1000); } }]));
    const want = text(await plain.batches(`${q} ORDER BY id`)).split(' ').sort();
    for (const size of [1, 7, 64, 500]) {
      const { t } = endless(size), plan = await t.explain(q);
      assert.ok(plan.includes(`mode=[${mode}]`) && !plan.includes('SortExec'), plan);
      assert.deepEqual(text(await t.batches(q)).split(' ').sort(), want, `${call} in batches of ${size}`);
    }
  }
});
test('results come out as soon as they are certain', async () => {
  for (const [call, size, first] of [['sum(v) OVER (ORDER BY a, b, c, id)', 10, 1], ['sum(v) OVER (ORDER BY a, b, c, id ROWS BETWEEN CURRENT ROW AND 15 FOLLOWING)', 10, 2], ['count(*) OVER (PARTITION BY a ORDER BY a)', 10, 7], ['row_number() OVER (PARTITION BY v ORDER BY a)', 10, 1]] as const) {
    const { t, state } = endless(size, function* () { for (let i = 0; ; i++) yield batchOf(S, [[9 + i], [0], [0], [500 + i], [1]]); });
    for await (const b of t.engine.stream(await t.plan(`SELECT id, ${call} FROM o`))) { assert.ok(b.numRows > 0); break; }
    assert.ok(state.read >= first && state.read <= first + 2, `${call}: ${state.read} batches`);
    assert.equal(state.open, false);
  }
});
test('large input in many partitions', async () => {
  const t = new TestSession({ 'execution.target_partitions': 3, 'execution.batch_size': 1000 }), n = 30000;
  await t.rows(`CREATE TABLE big AS SELECT value AS id, value % 1000 AS g, value % 13 AS v FROM generate_series(1, ${n})`);
  assert.deepEqual(await t.rows(`SELECT count(*), sum(r), max(r), sum(c) FROM (SELECT row_number() OVER (PARTITION BY g ORDER BY id) AS r, count(*) OVER (PARTITION BY g) AS c FROM big)`), [[n, 465000, 30, 900000]]);
  assert.deepEqual(await t.rows(`SELECT max(s), sum(b) FROM (SELECT sum(v) OVER (ORDER BY id) AS s, count(*) OVER (ORDER BY id ROWS BETWEEN 5000 PRECEDING AND CURRENT ROW) AS b FROM big)`), [[179991, (5001 * 5000) / 2 + 25000 * 5001]]);
  // Every full frame contains 10,000 consecutive integers, with variance (n² - 1) / 12.
  const variance = (10000 ** 2 - 1) / 12;
  assert.deepEqual(await t.rows('SELECT min(v), max(v) FROM (SELECT id, var_pop(id) OVER (ORDER BY id ROWS 9999 PRECEDING) AS v FROM big) WHERE id >= 10000'), [[variance, variance]]);
  const all = await collect(t.engine.stream(await t.plan('SELECT id, lead(id) OVER (ORDER BY id) - id AS d FROM big')));
  assert.equal(all.reduce((s, b) => s + [...b.columns[1]!].filter((x) => x === 1).length, 0), n - 1);
});
