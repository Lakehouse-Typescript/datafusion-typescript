import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Scalar } from '../../src/arrow/vector.ts';
import { cast } from '../../src/arrow/cast.ts';
import { DataType as D, type DataType } from '../../src/arrow/datatype.ts';
import type { Expr } from '../../src/logical/expr.ts';
import { Interval } from '../../src/logical/interval.ts';
import { NullableInterval as N } from '../../src/logical/nullable-interval.ts';
import type { DFSchema } from '../../src/logical/schema.ts';
import { createContext } from '../../src/optimizer/context.ts';
import { foldConstants } from '../../src/optimizer/simplify/constants.ts';
import { applyGuarantees } from '../../src/optimizer/simplify/guarantees.ts';
import { type Guarantees, guarantees, simplifyExpr } from '../../src/optimizer/simplify/index.ts';
import { sessionWith } from '../support/optimize.ts';

const state = await sessionWith(['CREATE TABLE t (x BIGINT, y BIGINT, s VARCHAR, d DATE, b BOOLEAN)']), ctx = createContext(state);
const TYPES: Record<string, DataType> = { x: D.Int64, y: D.Int64, s: D.Utf8, d: D.Date32, b: D.Boolean };
/** The first output expression of a query, as the planner makes it, and the columns it reads. */
async function planned(e: string): Promise<[Expr, DFSchema]> {
  const p = await state.plan(state.parse(`SELECT ${e} FROM t`)[0]!);
  assert.ok(p.kind === 'projection');
  return [p.exprs[0]!, p.input.schema];
}
/** Reads what is known: `x 1..3` for a range, `x 1..` for one with an open end, `x 5` for one value, `x null`; with `?` at the end it may be null too. */
const known = (text: string, columns: ReadonlyMap<string, Expr>): Guarantees => guarantees(text.split(', ').map((g) => {
  const [c, range] = g.split(' ') as [string, string], t = TYPES[c]!, [lo, hi = lo] = range.replace('?', '').split('..') as [string, string?];
  const v = (s: string): Scalar => (s === '' || s === 'null' ? Scalar.null(t) : (cast(Scalar.utf8(s), t) as Scalar)), i = Interval.of(v(lo), v(hi));
  return [columns.get(c)!, lo === 'null' ? N.onlyNull(t) : range.endsWith('?') ? N.maybeNull(i) : N.notNull(i)];
}));

/** Lines of what is known, an expression, and what becomes of it (nothing if it stays). */
const GUARANTEES = `
x 1..3 | x IS NULL | Boolean(false)
x 1..3 | x IS NOT NULL | Boolean(true)
x 1..3? | x IS NULL |
x null | x IS NULL | Int64(NULL) IS NULL
x 1..3 | x BETWEEN 0 AND 10 | Boolean(true)
x 1..3 | x BETWEEN 2 AND 10 |
x 1..3 | x BETWEEN 5 AND 10 | Boolean(false)
x 1..3 | x BETWEEN 1 AND -2 |
x 1..3 | x BETWEEN NULL AND 0 | Boolean(false)
x 1..3 | x BETWEEN NULL AND 1 |
x 1..3 | x BETWEEN NULL AND 2 |
x 1..3 | x BETWEEN NULL AND 3 | Int64(NULL)
x 1..3 | x BETWEEN NULL AND 4 | Int64(NULL)
x 1..3 | x BETWEEN 0 AND NULL | Int64(NULL)
x 1..3 | x BETWEEN 1 AND NULL | Int64(NULL)
x 1..3 | x BETWEEN 2 AND NULL |
x 1..3 | x BETWEEN 3 AND NULL |
x 1..3 | x BETWEEN 4 AND NULL | Boolean(false)
x 1..3 | x NOT BETWEEN NULL AND 0 | Boolean(true)
x 1..3 | x NOT BETWEEN NULL AND 1 |
x 1..3 | x NOT BETWEEN NULL AND 3 | Int64(NULL)
x 1..3 | x NOT BETWEEN 0 AND NULL | Int64(NULL)
x 1..3 | x NOT BETWEEN 2 AND NULL |
x 1..3 | x NOT BETWEEN 4 AND NULL | Boolean(true)
d 2021-01-01.. | d < DATE '2021-01-01' | Boolean(false)
d 2021-01-01.. | d <= DATE '2016-07-18' | Boolean(false)
d 2021-01-01.. | d > DATE '2020-12-31' | Boolean(true)
d 2021-01-01.. | d >= DATE '2021-01-01' | Boolean(true)
d 2021-01-01.. | d = DATE '2016-07-18' | Boolean(false)
d 2021-01-01.. | d != DATE '2016-07-18' | Boolean(true)
d 2021-01-01.. | d BETWEEN DATE '2013-10-22' AND DATE '2016-07-18' | Boolean(false)
d 2021-01-01.. | d NOT BETWEEN DATE '2013-10-22' AND DATE '2016-07-18' | Boolean(true)
d 2021-01-01.. | d IS DISTINCT FROM NULL | Boolean(true)
d 2021-01-01.. | d IS DISTINCT FROM DATE '2016-07-18' | Boolean(true)
d 2021-01-01.. | d < DATE '2022-01-08' |
d 2021-01-01.. | d >= DATE '2022-01-08' |
d 2021-01-01.. | d = DATE '2022-01-08' |
d 2021-01-01.. | d != DATE '2022-01-08' |
d 2021-01-01.. | d BETWEEN DATE '2019-04-14' AND DATE '2022-01-08' |
s abc..def? | s IS DISTINCT FROM 'z' | Boolean(true)
s abc..def? | s IS NOT DISTINCT FROM 'z' | Boolean(false)
s abc..def? | s < 'z' |
s abc..def? | s >= 'a' |
s abc..def? | s = 'abc' |
s abc..def? | s != 'a' |
s abc..def? | s BETWEEN 'a' AND 'z' |
s abc..def? | s IS DISTINCT FROM NULL |
x 1 | x | Int64(1)
x null | x | Int64(NULL)
b true | b | Boolean(true)
s abc | s | Utf8("abc")
d 2021-01-01 | d | Date32("2021-01-01")
x 1..10 | x IN (9, 11) | t.x IN ([Int64(9)])
x 1..10 | x IN (10, 2) |
x 1..10 | x NOT IN (9, 11) | t.x NOT IN ([Int64(9)])
x 1..10 | x NOT IN (0, 22) | t.x NOT IN ([])
x 1..10 | x IN (0, y, 22) | t.x IN ([t.y])
x 1..3, y 5..9 | x < y | Boolean(true)
x 1..5, y 5..9 | x < y |
x 1..5, y 5..9 | x > y | Boolean(false)
x 1..5, y 6 | x < y OR b | Boolean(true) OR t.b
`;
/** The same for a complete simplification. */
const SIMPLIFIED = `
x null, y null, s null | x > 3 AND (y + 2 < 10 OR s NOT IN ('a', 'b')) | Boolean(NULL)
x 0..2, y 9, s a | x > 3 AND (y + 2 < 10 OR s NOT IN ('a', 'b')) | Boolean(false)
x 0..2?, y 9..9?, s d..f | x > 3 AND (y + 2 < 10 OR s NOT IN ('a', 'b')) | t.x > Int64(3)
x 9, y 3 | x > 3 AND (y + 2 < 10 OR s NOT IN ('a', 'b')) | Boolean(true)
y 3 | x > 3 AND (y + 2 < 10 OR s NOT IN ('a', 'b')) | t.x > Int64(3)
x 1..3 | 2 < x + 1 - 1 + 0 OR x IS NULL | Int64(2) < t.x + Int64(1) - Int64(1) + Int64(0)
`;
const each = async (table: string, f: (e: Expr, g: Guarantees, s: DFSchema) => Expr): Promise<void> => {
  const columns = new Map<string, Expr>();
  for (const c of Object.keys(TYPES)) columns.set(c, (await planned(c))[0]);
  for (const line of table.trim().split('\n')) {
    const [g, e, want] = line.split('|').map((x) => x.trim()) as [string, string, string], [raw, s] = await planned(e), x = foldConstants(raw, ctx), y = f(x, known(g, columns), s);
    if (want === '') assert.equal(y, x, line); else assert.equal(String(y), want, line);
  }
};
test('what is known about columns decides conditions', () => each(GUARANTEES, applyGuarantees));
test('simplification with what is known about columns', () => each(SIMPLIFIED, (e, g, s) => simplifyExpr(e, s, ctx, { guarantees: g })));

test('operands keep their order when asked', async () => {
  const [e, s] = await planned('1 < x AND x = y');
  assert.equal(String(simplifyExpr(e, s, ctx)), 't.x > Int64(1) AND t.y = t.x');
  assert.equal(simplifyExpr(e, s, ctx, { canonicalize: false }), e);
});
test('expressions without anything to simplify stay the same object', async () => {
  for (const q of ['x', 'x + y', 'x > 1 AND y < 2', 'CASE WHEN x > 1 THEN y ELSE x END', "s LIKE 'a%'", 'x IN (1, 2, 3, 4)', 'abs(x)', 'CAST(x AS INT)', 'NOT b', 'x IS NULL']) {
    const [e, s] = await planned(q);
    assert.equal(simplifyExpr(e, s, ctx), e, q);
  }
});

test('long conditions and lists take time in proportion to their length', async () => {
  const items = (n: number, f: (i: number) => string, by: string): string => Array.from({ length: n }, (_, i) => f(i)).join(by);
  const queries = (n: number): string[] => [
    items(n, (i) => `x = ${i}`, ' OR '), items(n, (i) => `x != ${i}`, ' AND '), items(n, (i) => `(x = ${i} AND s = 'a${i}')`, ' OR '), items(n, (i) => `x + ${i} > y`, ' AND '),
    `x IN (${items(n, String, ', ')}) AND x NOT IN (${items(n, (i) => String(i * 2), ', ')})`, `CASE ${items(n, (i) => `WHEN x = ${i} THEN ${i}`, ' ')} END = 1`, `concat(${items(n, (i) => (i % 2 ? 's' : "'a'"), ', ')}) = 'a'`,
  ];
  const time = async (q: string): Promise<number> => { const [e, s] = await planned(q), t = performance.now(); simplifyExpr(e, s, ctx); return performance.now() - t; };
  for (const q of queries(100)) await time(q);
  const small = queries(400), large = queries(3200);
  for (const [i, q] of large.entries()) {
    const part = Math.max(await time(small[i]!), 10), all = await time(q);
    assert.ok(all < part * 32, `${q.slice(0, 40)}…: ${part.toFixed()} ms, but ${all.toFixed()} ms for 8 times as much`);
  }
});
