/* Evaluates expressions over the same rows in several memory layouts. With DATAFUSION_PYTHON set, the expected values are compared with the real engine too. */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { negate } from '../../src/arrow/arith.ts';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { castVector } from '../../src/arrow/cast.ts';
import { type CmpOp, compare } from '../../src/arrow/compare.ts';
import { DataType as D } from '../../src/arrow/datatype.ts';
import { type Datum, Scalar, Vector, toVector } from '../../src/arrow/vector.ts';
import { type Expr, LiteralExpr, mapUp } from '../../src/logical/expr.ts';
import type { DFSchema } from '../../src/logical/schema.ts';
import { analyze } from '../../src/optimizer/analyzer.ts';
import { createContext } from '../../src/optimizer/context.ts';
import { analyzerRules } from '../../src/optimizer/rules.ts';
import { evaluateConstant, planExpr } from '../../src/physical/expr-planner.ts';
import { Binary, Literal } from '../../src/physical/expr.ts';
import { DataFusionError } from '../../src/util/errors.ts';
import { sessionWith } from '../support/optimize.ts';
import { oracle, python } from '../support/oracle.ts';

const DIALECT = 'datafusion.sql_parser.dialect';
/** Only some dialects have lambdas, and those lack other operators. */
const dialect = (sql: string): string => (sql.includes('->') ? 'databricks' : 'generic');
const TYPES = { k: 'INT NOT NULL', i: 'INT', j: 'BIGINT', f: 'DOUBLE', d: 'DECIMAL(10,2)', s: 'VARCHAR', t: 'VARCHAR', b: 'BOOLEAN', c: 'BOOLEAN', ts: 'TIMESTAMP', dt: 'DATE' };
const ROWS = [
  '0 | 1          | 3    | 0.5  | 1.50  | foo     | foo  | true  | true  | 2024-01-01T00:00:00     | 2024-01-01',
  '1 | 2          | NULL | -0.0 | -2.25 | Foo%bar | x    | false | true  | 2023-12-31T23:59:59.5   | 2024-01-01',
  '2 | NULL       | 2    | NULL | 0.00  | NULL    | y    | NULL  | true  | NULL                    | 1969-12-31',
  '3 | -3         | 0    | 2.5  | NULL  | b       | NULL | true  | NULL  | 1969-12-31T23:59:59.999 | 1970-01-01',
  '4 | 0          | 5    | 0    | 99.99 | é       | é    | false | NULL  | 1970-01-01T00:00:00     | NULL',
  '5 | 2147483647 | 1    | 1e30 | 10.00 | a_b     | _    | NULL  | false | 2024-02-29T12:00:00     | 2024-02-29',
].map((r) => r.split('|').map((x) => (x.trim() === 'NULL' ? null : x.trim())));
/** One value per row, or an error. The column `a` is the list `[i, j]`. A single row with an error makes all fail together. */
const CASES = `
i + j                                                  : 4 | NULL | NULL | -3 | 5 | 2147483648
i + CAST(1 AS INT)                                     : 2 | 3 | NULL | -2 | 1 | -2147483648
i * 2 - k                                              : 2 | 3 | NULL | -9 | -4 | 4294967289
i / 2                                                  : 0 | 1 | NULL | -1 | 0 | 1073741823
i % 2                                                  : 1 | 0 | NULL | -1 | 0 | 1
k / j                                                  : ! Arrow error: Divide by zero error
k % CAST(0 AS INT)                                     : ! Arrow error: Divide by zero error
f / j                                                  : 0.16666666666666666 | NULL | NULL | inf | 0.0 | 1e30
d * 2                                                  : 3.00 | -4.50 | 0.00 | NULL | 199.98 | 20.00
d / 3                                                  : 0.500000 | -0.750000 | 0.000000 | NULL | 33.330000 | 3.333333
d + i                                                  : 2.50 | -0.25 | NULL | NULL | 99.99 | 2147483657.00
-i                                                     : -1 | -2 | NULL | 3 | 0 | -2147483647
-i - 2 - (i * 0)                                       : -3 | -4 | NULL | 1 | -2 | -2147483649
-f                                                     : -0.5 | 0.0 | NULL | -2.5 | -0.0 | -1e30
-d                                                     : -1.50 | 2.25 | 0.00 | NULL | -99.99 | -10.00
i & 3                                                  : 1 | 2 | NULL | 1 | 0 | 3
i | 4                                                  : 5 | 6 | NULL | -3 | 4 | 2147483647
i ^ j                                                  : 2 | NULL | NULL | -3 | 5 | 2147483646
i << 2                                                 : 4 | 8 | NULL | -12 | 0 | 8589934588
i >> CAST(1 AS INT)                                    : 0 | 1 | NULL | -2 | 0 | 1073741823
1 << 65                                                : 2 | 2 | 2 | 2 | 2 | 2
ts + INTERVAL '1' MONTH                                : 2024-02-01T00:00:00 | 2024-01-31T23:59:59.500 | NULL | 1970-01-31T23:59:59.999 | 1970-02-01T00:00:00 | 2024-03-29T12:00:00
dt - 1                                                 : 2023-12-31 | 2023-12-31 | 1969-12-30 | 1969-12-31 | NULL | 2024-02-28

i < j                                                  : true | NULL | NULL | true | true | false
i = 2                                                  : false | true | NULL | false | false | false
2 >= i                                                 : true | true | NULL | true | true | false
f = 0.0                                                : false | true | NULL | false | true | false
f < 0                                                  : false | false | NULL | false | false | false
d != 1.5                                               : false | true | true | NULL | true | true
s < t                                                  : false | true | NULL | NULL | false | false
s = 'foo'                                              : true | false | NULL | false | false | false
'b' <= s                                               : true | false | NULL | true | true | false
b = c                                                  : true | false | NULL | NULL | NULL | NULL
b < c                                                  : false | true | NULL | NULL | NULL | NULL
ts >= dt                                               : true | false | NULL | false | NULL | true
i = NULL                                               : NULL | NULL | NULL | NULL | NULL | NULL
i IS DISTINCT FROM j                                   : true | true | true | true | true | true
b IS NOT DISTINCT FROM c                               : true | false | false | false | false | false
s IS NOT DISTINCT FROM t                               : true | false | false | false | true | false
i IS DISTINCT FROM NULL                                : true | true | false | true | true | true
make_array(i) = make_array(1)                          : true | false | false | false | false | false
struct(i, s) < struct(1, 'g')                          : true | false | true | true | true | false
make_array(j, i) >= make_array(2)                      : true | false | true | false | true | false
make_array(f) = make_array(-f)                         : false | true | true | false | true | false

b AND c                                                : true | false | NULL | NULL | false | false
b OR c                                                 : true | true | true | true | NULL | NULL
b AND NULL                                             : NULL | false | NULL | NULL | false | NULL
NULL OR b                                              : true | NULL | NULL | true | NULL | NULL
b AND true AND c                                       : true | false | NULL | NULL | false | false
b OR k > 3                                             : true | false | NULL | true | true | true
k < 0 AND 1 / (k - k) > 0                              : false | false | false | false | false | false
k >= 0 OR 1 / (k - k) > 0                              : true | true | true | true | true | true
j <> 0 AND k = 0 AND 10 / j > 2                        : true | false | false | false | false | false
k <> 3 AND k <> 1 AND (k = 5 OR k = 4) AND 10 / j > 2  : ! Arrow error: Divide by zero error
NOT b                                                  : false | true | NULL | false | true | NULL
NOT (b AND c)                                          : false | true | NULL | NULL | true | true
b IS TRUE                                              : true | false | false | true | false | false
b IS NOT TRUE                                          : false | true | true | false | true | true
b IS FALSE                                             : false | true | false | false | true | false
b IS NOT FALSE                                         : true | false | true | true | false | true
b IS UNKNOWN                                           : false | false | true | false | false | true
(i > 1) IS NOT UNKNOWN                                 : true | true | false | true | true | true
s IS NULL                                              : false | false | true | false | false | false
(i + j) IS NOT NULL                                    : true | false | false | true | true | true

s LIKE 'F%'                                            : false | true | NULL | false | false | false
s ILIKE 'f%'                                           : true | true | NULL | false | false | false
s NOT LIKE '%o%'                                       : false | false | NULL | true | true | true
s LIKE t                                               : true | false | NULL | NULL | true | false
s LIKE '_'                                             : false | false | NULL | true | true | false
s LIKE '%\\%%'                                         : false | true | NULL | false | false | false
s LIKE 'a\\_b'                                         : false | false | NULL | false | false | true
s LIKE NULL                                            : NULL | NULL | NULL | NULL | NULL | NULL
'foo' LIKE t                                           : true | false | false | NULL | false | false
s SIMILAR TO '(foo|a_b)'                               : true | false | NULL | false | false | true
s ~ '^[fF]o+'                                          : true | true | NULL | false | false | false
s ~* 'FOO$'                                            : true | false | NULL | false | false | false
s !~ '^.$'                                             : true | true | NULL | false | false | true
s !~* 'B'                                              : true | false | NULL | false | true | false
s ~ t                                                  : true | false | NULL | NULL | true | true
s ~ (t || '(')                                         : ! Execution error: Regular expression did not compile: regex parse error:
s || t                                                 : foofoo | Foo%barx | NULL | NULL | éé | a_b_
'<' || s || '>'                                        : <foo> | <Foo%bar> | NULL | <b> | <é> | <a_b>
i || s                                                 : 1foo | 2Foo%bar | NULL | -3b | 0é | 2147483647a_b

k BETWEEN 1 AND i                                      : false | true | NULL | false | false | true
k NOT BETWEEN 1 AND i                                  : true | false | NULL | true | true | false
s BETWEEN 'a' AND 'c'                                  : false | false | NULL | true | false | true
i IN (1, 2)                                            : true | true | NULL | false | false | false
i NOT IN (1, 2)                                        : false | false | NULL | true | true | true
i IN (1, NULL)                                         : true | NULL | NULL | NULL | NULL | NULL
i NOT IN (1, NULL)                                     : false | NULL | NULL | NULL | NULL | NULL
i IN (j, 0, 2)                                         : false | true | NULL | false | true | false
i IN (j, k)                                            : false | NULL | NULL | false | false | false
f IN (0.0, 2.5, 7.0, 8.0)                              : false | true | NULL | true | true | false
f IN (0.5, -0.0)                                       : true | true | NULL | false | true | false
d IN (1.5, 10)                                         : true | false | false | NULL | false | true
s IN ('foo', 'é', 'x', 'y')                            : true | false | NULL | false | true | false
s IN (t, 'b')                                          : true | false | NULL | true | true | false
b IN (true)                                            : true | false | NULL | true | false | NULL
dt IN (DATE '2024-01-01')                              : true | true | false | false | NULL | false
NULL IN (1, 2)                                         : NULL | NULL | NULL | NULL | NULL | NULL

CASE WHEN j <> 0 THEN 10 / j ELSE -1 END               : 3 | -1 | 5 | -1 | 2 | 10
CASE WHEN b THEN i WHEN c THEN j END                   : 1 | NULL | 2 | -3 | NULL | NULL
CASE WHEN b THEN i WHEN c THEN j ELSE k END            : 1 | NULL | 2 | -3 | 4 | 5
CASE WHEN b THEN 'yes' ELSE 'no' END                   : yes | no | no | yes | no | no
CASE WHEN b THEN s ELSE t END                          : foo | x | y | b | é | _
CASE WHEN b THEN 'yes' END                             : yes | NULL | NULL | yes | NULL | NULL
CASE WHEN s IS NOT NULL THEN s ELSE 'none' END         : foo | Foo%bar | none | b | é | a_b
CASE WHEN j <> 0 THEN k / j END                        : 0 | NULL | 1 | NULL | 0 | 5
CASE WHEN k < 9 THEN k WHEN 1 / (k - k) = 1 THEN 0 END : 0 | 1 | 2 | 3 | 4 | 5
CASE i WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE s END  : one | two | NULL | b | é | a_b
CASE i WHEN 1 THEN 'one' WHEN 2 THEN 'two' END         : one | two | NULL | NULL | NULL | NULL
CASE i WHEN 1 THEN 10 WHEN 2 THEN 20 WHEN 1 THEN 30 ELSE 0 END : 10 | 20 | 0 | 0 | 0 | 0
CASE s WHEN 'foo' THEN 1 WHEN t THEN 2 ELSE 3 END      : 1 | 3 | 3 | 3 | 2 | 3
CASE s WHEN NULL THEN 1 ELSE 2 END                     : 2 | 2 | 2 | 2 | 2 | 2
CASE f WHEN 0.0 THEN 'zero' WHEN 0.5 THEN 'half' END   : half | NULL | NULL | NULL | zero | NULL
CASE f WHEN k - k THEN 'zero' ELSE 'other' END         : other | other | other | other | zero | other
CASE b WHEN true THEN 1 WHEN false THEN 0 END          : 1 | 0 | NULL | 1 | 0 | NULL
CASE WHEN NULL THEN 1 WHEN k > 2 THEN i END            : NULL | NULL | NULL | -3 | 0 | 2147483647
CASE WHEN k > 0 THEN CASE k WHEN 1 THEN 'a' ELSE t END ELSE 'z' END : z | a | y | NULL | é | _

CAST(i AS VARCHAR)                                     : 1 | 2 | NULL | -3 | 0 | 2147483647
CAST(j AS SMALLINT)                                    : 3 | NULL | 2 | 0 | 5 | 1
CAST(i AS SMALLINT)                                    : ! Failed to cast field 'i' from Int32 to Int16
TRY_CAST(i AS SMALLINT)                                : 1 | 2 | NULL | -3 | 0 | NULL
TRY_CAST(t AS INT)                                     : NULL | NULL | NULL | NULL | NULL | NULL
CAST(f AS DECIMAL(10,1))                               : ! Failed to cast field 'f' from Float64 to Decimal128(10, 1)
CAST(d AS INT)                                         : 1 | -2 | 0 | NULL | 99 | 10
CAST(d AS DOUBLE)                                      : 1.5 | -2.25 | 0.0 | NULL | 99.99 | 10.0
CAST(ts AS DATE)                                       : 2024-01-01 | 2023-12-31 | NULL | 1969-12-31 | 1970-01-01 | 2024-02-29
CAST(dt AS TIMESTAMP)                                  : 2024-01-01T00:00:00 | 2024-01-01T00:00:00 | 1969-12-31T00:00:00 | 1970-01-01T00:00:00 | NULL | 2024-02-29T00:00:00
CAST(b AS INT) + 1                                     : 2 | 1 | NULL | 2 | 1 | NULL
CAST(i AS BOOLEAN)                                     : true | true | NULL | true | false | true

coalesce(i, j, 0)                                      : 1 | 2 | 2 | -3 | 0 | 2147483647
coalesce(j, 1 / (k - 1))                               : 3 | ! | 2 | 0 | 5 | 1
nullif(i, 1)                                           : NULL | 2 | NULL | -3 | 0 | 2147483647
upper(s)                                               : FOO | FOO%BAR | NULL | B | É | A_B
concat(s, '-', i)                                      : foo-1 | Foo%bar-2 | - | b--3 | é-0 | a_b-2147483647
greatest(i, j, k)                                      : 3 | 2 | 2 | 3 | 5 | 2147483647
date_trunc('day', ts)                                  : 2024-01-01T00:00:00 | 2023-12-31T00:00:00 | NULL | 1969-12-31T00:00:00 | 1970-01-01T00:00:00 | 2024-02-29T00:00:00

a                                                      : [1, 3] | [2, ] | [, 2] | [-3, 0] | [0, 5] | [2147483647, 1]
a[2]                                                   : 3 | NULL | 2 | 0 | 5 | 1
array_has(a, 2)                                        : false | true | true | false | false | false
array_transform(a, x -> x + 1)                         : [2, 4] | [3, ] | [, 3] | [-2, 1] | [1, 6] | [2147483648, 2]
array_transform(a, x -> x * k + j)                     : [3, 3] | [, ] | [, 6] | [-9, 0] | [5, 25] | [10737418236, 6]
array_transform(a, x -> CASE WHEN x > 1 THEN s ELSE 'low' END) : [low, foo] | [Foo%bar, low] | [low, ] | [low, low] | [low, é] | [a_b, low]
array_filter(a, x -> x > 1)                            : [3] | [2] | [2] | [] | [5] | [2147483647]
array_filter(a, x -> x > k)                            : [1, 3] | [2] | [] | [] | [5] | [2147483647]
array_transform(a, x -> array_length(array_filter(a, y -> y >= x))) : [2, 1] | [1, 0] | [0, 1] | [2, 1] | [2, 1] | [1, 2]
array_transform(array_filter(a, x -> x > 100), x -> 1 / (x - x)) : ! Arrow error: Divide by zero error
`.trim().split('\n').filter((l) => l !== '').map((l) => { const at = l.lastIndexOf(' : '); return [l.slice(0, at).trim(), l.slice(at + 3).trim()] as const; });

const CREATE = `CREATE TABLE t (${Object.entries(TYPES).map(([n, t]) => `${n} ${t}`).join(', ')})`, LIST = 'make_array(CAST(i AS BIGINT), j)', FROM = `FROM (SELECT *, ${LIST} AS a FROM t) t`;
const render = (rows: readonly (string | null)[]): string => rows.map((x) => x ?? 'NULL').join(' | ');
const failure = (message: string): string => `! ${message.split('\n')[0]}`;
const state = await sessionWith([CREATE]), ctx = createContext(state), n = ROWS.length;
/** The expression of a query with one, and the schema it reads. */
async function planned(sql: string): Promise<{ e: Expr; s: DFSchema }> {
  state.config.set(DIALECT, dialect(sql));
  const p = analyze(await state.plan(state.parse(sql)[0]!), analyzerRules, ctx);
  return { e: p.expressions()[0]!, s: p.inputs()[0]!.schema };
}
const base = (await planned('SELECT k FROM t')).s.toArrow();
const stored = new RecordBatch(base, base.fields.map((f, c) => castVector(Vector.from(D.Utf8, ROWS.map((r) => r[c]!)), f.type)), n);
const list = await planned(`SELECT ${LIST} FROM t`), a = toVector(planExpr(list.e, list.s, ctx).evaluate(stored), n);
const schema = (await planned(`SELECT k ${FROM}`)).s.toArrow(), rows = new RecordBatch(schema, [...stored.columns, a], n);

/** Every column as codes into a dictionary whose entries stand in another order. */
function encoded(b: RecordBatch): RecordBatch {
  const codes = Int32Array.from({ length: b.numRows }, (_, i) => b.numRows - 1 - i);
  return new RecordBatch(b.schema, b.columns.map((v) => Vector.encoded(v.type, codes, v.take(codes))), b.numRows);
}
/** The rows out of the middle of a longer batch. */
const middle = (b: RecordBatch): RecordBatch => b.take(Int32Array.from({ length: n + 5 }, (_, i) => (i + n - 3) % n)).slice(3, n);
const LAYOUTS = { plain: rows, sliced: middle(rows), encoded: encoded(rows), 'encoded slice': middle(encoded(rows)) };
const texts = (d: Datum, m: number): (string | null)[] => { const v = castVector(toVector(d, m), D.Utf8); return Array.from({ length: m }, (_, i) => v.get(i) as string | null); };

test('expressions give the same values in every layout', async () => {
  const wrong: string[] = [];
  const check = (what: string, got: string, want: string): void => { if ((want.startsWith('!') ? got.slice(0, want.length) : got) !== want) wrong.push(`${what}\n  is:     ${got}\n  should: ${want}`); };
  if (python !== '') {
    const values = ROWS.map((r) => `(${r.map((x) => (x === null ? 'NULL' : `'${x}'`)).join(', ')})`).join(', ');
    const real = oracle([CREATE, `INSERT INTO t VALUES ${values}`, `CREATE TABLE r AS SELECT *, ${LIST} AS a FROM t`, ...CASES.flatMap(([e]) => [`SET ${DIALECT} = '${dialect(e)}'`, `SELECT arrow_cast(x, 'Utf8') FROM (SELECT ${e} AS x FROM r)`])]);
    for (const [i, [e, want]] of CASES.entries()) { const r = real[2 * i + 4]!; check(`real engine: ${e}`, 'error' in r ? failure(r.error.replace(/^DataFusion error: /, '')) : render(r.cols[0] as (string | null)[]), want.includes('| !') ? '!' : want); }
  }
  const attempt = (f: () => string): string => { try { return f(); } catch (x) { if (!(x instanceof DataFusionError)) throw x; return failure(x.message); } };
  for (const [text, want] of CASES) {
    const { e, s } = await planned(`SELECT ${text} AS x ${FROM}`), p = planExpr(e, s, ctx);
    for (const [name, b] of Object.entries(LAYOUTS)) check(`${name}: ${text}`, attempt(() => render(texts(p.evaluate(b), n))), want.includes('| !') ? '!' : want);
    if (want.startsWith('!')) continue;
    // One row at a time, and with constants in the place of the columns.
    const constant = (k: number): Expr => mapUp(e, (x) => { if (x.kind !== 'column') return x; const v = rows.columns[schema.indexOf(x.name)]!; return new LiteralExpr(new Scalar(v.type, v.get(k))); });
    const each = (name: string, f: (k: number) => Datum): void => ROWS.forEach((_, k) => check(`${name}, row ${k}: ${text}`, attempt(() => render(texts(f(k), 1))), want.split(' | ')[k]!));
    each('alone', (k) => p.evaluate(rows.slice(k, 1)));
    each('constants', (k) => evaluateConstant(constant(k), ctx));
  }
  assert.equal(wrong.length, 0, `${wrong.length} wrong\n${wrong.slice(0, 40).join('\n')}`);
});
test('differences between a column and a single value', () => {
  const least = [[D.Int8, -128], [D.Int32, -2147483648], [D.Int64, -9223372036854775808n]] as const;
  for (const [t, v] of least) {
    const column = negate(Vector.from(t, [v, 1])) as Vector;
    assert.deepEqual([column.get(0), column.get(1)], [v, -1]);
    assert.throws(() => negate(new Scalar(t, v)), { message: `Arrow error: Arithmetic overflow: Overflow happened on: - ${v}` });
  }
});
test('NaN is greater than every number, and -NaN less', () => {
  const v = castVector(Vector.from(D.Utf8, ['NaN', '-NaN', 'inf', '-inf', '0']), D.Float64);
  const row = (op: CmpOp, x: string): string => texts(compare(op, v, castVector(Vector.from(D.Utf8, [x]), D.Float64).take(new Int32Array(5)), 5), 5).map((y) => y![0]).join('');
  assert.deepEqual([row('<', '0'), row('<', '-inf'), row('>', 'inf'), row('=', 'NaN'), row('=', '-NaN'), row('>=', '-NaN')], ['ftftf', 'ftfff', 'tffff', 'tffff', 'ftfff', 'ttttt']);
});
test('values of different types are not compared', () => {
  const dec = (scale: number): Literal => new Literal(new Scalar(D.Decimal128(10, scale), 15)), batch = rows.slice(0, 1);
  assert.throws(() => new Binary(dec(1), '<', dec(2)).evaluate(batch), { message: 'Arrow error: Invalid argument error: Invalid comparison operation: Decimal128(10, 1) < Decimal128(10, 2)' });
  assert.throws(() => new Binary(dec(1), 'IS DISTINCT FROM', dec(2)).evaluate(batch), { message: 'Arrow error: Invalid argument error: Invalid comparison operation: Decimal128(10, 1) IS DISTINCT FROM Decimal128(10, 2)' });
});
