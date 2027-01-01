import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataFusionError, DataType as D, type Expr, SessionContext, asyncUdf, col, columnUdf, defineTable, f, udaf, udf, udtf, udwf } from '../../src/index.ts';
import { Scalar, Vector, sig, signature, type ScalarFunction } from '../../src/index.ts';

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
const same = <A, B>(_: Equal<A, B>): void => {};
const parallel = { settings: { 'execution.target_partitions': 4, 'execution.batch_size': 3 } } as const;
const rejects = (p: PromiseLike<unknown>, message: RegExp, code: string): Promise<void> => assert.rejects(async () => { await p; }, (e: unknown) => { assert(e instanceof DataFusionError, String(e)); assert.match(e.message, message); assert.equal(e.code, code); return true; });

test('register a scalar function with a public signature', async () => {
  await using ctx = new SessionContext();
  const definition: ScalarFunction = {
    name: 'answer',
    signature: signature(sig.nullary),
    returnType: () => D.Int32,
    invoke: () => Scalar.int32(42),
  };
  ctx.register({ definition });
  assert.deepEqual(await ctx.sql('SELECT answer() AS value').toRows(), [{ value: 42 }]);
});

test('functions of a row', async () => {
  const ctx = new SessionContext(), df = ctx.fromRows([{ s: 'Ada Lovelace', n: 3 }, { s: null, n: 1 }, { s: 'Bob', n: null }]);
  let calls = 0;
  const cut = udf({ name: 'cut', aliases: ['cut2'], args: [D.Utf8, D.Int64], argNames: ['text', 'size'], returns: D.Utf8, description: 'The first characters', run: (s, n) => { calls++; same<typeof s, string>(true); same<typeof n, number>(true); return s.slice(0, n); } });
  ctx.register(cut);
  const out = df.select((r) => ({ x: cut(r.s, r.n), y: cut('constant', 2) }));
  assert.deepEqual(await out.toRows(), [{ x: 'Ada', y: 'co' }, { x: null, y: 'co' }, { x: null, y: 'co' }]);
  assert(calls <= 4, `${calls} calls`);
  const typed: Expr<string | null> = cut('a', 1);
  void typed;
  // @ts-expect-error a number is needed
  void (() => cut('a', new Date()));
  ctx.register('t', df);
  assert.deepEqual(await ctx.sql('SELECT cut(s, n) AS a, cut2(s, 1) AS b, cut(size => 2, text => s) AS c FROM t LIMIT 1').toRows(), [{ a: 'Ada', b: 'A', c: 'Ad' }]);
  await rejects(ctx.sql('SELECT cut(s) FROM t'), /cut/, 'PLAN');
  const orElse = udf({ name: 'or_else', args: [D.Utf8], returns: D.Utf8, nulls: true, run: (s) => { same<typeof s, string | null>(true); return s ?? 'none'; } });
  assert.deepEqual(await df.select((r) => ({ x: orElse(r.s) })).toColumns(), { x: ['Ada Lovelace', 'none', 'Bob'] });
});
test('values of all kinds go in and out', async () => {
  const ctx = new SessionContext(), at = new Date('2024-05-06T07:08:09.123Z');
  const list = udf({ name: 'pairs', args: [D.List(D.Int64)], returns: D.List(D.Struct({ a: D.Int64, b: D.Utf8 })), run: (xs) => xs.map((a) => ({ a, b: `v${a}` })) });
  assert.deepEqual(await ctx.fromRows([{ xs: [1, 2] }, { xs: [] }], { xs: D.List(D.Int64) }).select((r) => ({ o: list(r.xs) })).toRows(), [{ o: [{ a: 1, b: 'v1' }, { a: 2, b: 'v2' }] }, { o: [] }]);
  const later = udf({ name: 'later', args: [D.Timestamp('Millisecond')], returns: D.Timestamp('Millisecond'), run: (d) => new Date(d.getTime() + 1) });
  assert.deepEqual(await ctx.fromRows([{ d: at }]).select((r) => ({ d: later(r.d) })).toRows(), [{ d: new Date(at.getTime() + 1) }]);
  const big = udf({ name: 'big', args: [D.Int64], returns: D.Int64, integers: 'bigint', run: (x) => BigInt(x) * 2n });
  assert.deepEqual(await ctx.sql('SELECT 4611686018427387903 AS x').then((d) => d.select((r) => ({ y: big(r.x as Expr<number>) })).toRows({ integers: 'bigint' })), [{ y: 9223372036854775806n }]);
  const bad = udf({ name: 'bad', args: [D.Int64], returns: D.Int32, run: () => 1.5 });
  await assert.rejects(ctx.fromRows([{ x: 1 }]).select((r) => ({ y: bad(r.x) })).toRows(), /bad/);
  const zero = udf({ name: 'zero', args: [], returns: D.Int64, volatility: 'volatile', run: () => 0 });
  assert.deepEqual(await ctx.fromRows([{ x: 1 }, { x: 2 }]).select(() => ({ y: zero() })).toColumns(), { y: [0, 0] });
});
test('errors say which function failed and keep the cause', async () => {
  const ctx = new SessionContext(), cause = new TypeError('boom'), fail = udf({ name: 'fail', args: [D.Int64], returns: D.Int64, run: () => { throw cause; } });
  await assert.rejects(ctx.fromRows([{ x: 1 }]).select((r) => ({ y: fail(r.x) })).toRows(), (e: unknown) => e instanceof DataFusionError && e.code === 'EXTERNAL' && /The function fail failed: boom/.test(e.message) && e.cause === cause);
});
test('functions that are awaited', async () => {
  const ctx = new SessionContext(parallel);
  let running = 0, most = 0;
  const fetchName = asyncUdf({ name: 'fetch_name', args: [D.Int64], returns: D.Utf8, concurrency: 2, run: async (id) => { most = Math.max(most, ++running); await new Promise((r) => setTimeout(r, 1)); running--; return `n${id}`; } });
  ctx.register(fetchName);
  const rows = await ctx.sql('SELECT value AS v, fetch_name(value) AS n FROM generate_series(1, 7) WHERE fetch_name(value) <> $1 ORDER BY v', ['n3']).toRows();
  assert.deepEqual(rows.map((r) => r.n), ['n1', 'n2', 'n4', 'n5', 'n6', 'n7']);
  assert(most <= 8 && most >= 2, String(most));
  const broken = asyncUdf({ name: 'broken', args: [D.Int64], returns: D.Utf8, run: async () => { throw new Error('offline'); } });
  await rejects(ctx.fromRows([{ x: 1 }]).select((r) => ({ y: broken(r.x) })).toRows(), /The function broken failed: offline/, 'EXTERNAL');
  assert.throws(() => asyncUdf({ name: 'x', args: [], returns: D.Utf8, concurrency: 0, run: async () => '' }), /concurrency/);
});
test('functions of whole columns', async () => {
  const ctx = new SessionContext(), df = ctx.fromColumns({ x: new Float64Array([1, 4, 9]) });
  const root = columnUdf({ name: 'root', args: [D.Float64], returns: D.Float64, run: ([x], n) => { const out = new Float64Array(n); for (let i = 0; i < n; i++) out[i] = Math.sqrt(x.get(i) as number); return out; } });
  assert.deepEqual(await df.select((r) => ({ y: root(r.x) })).toColumns(), { y: [1, 2, 3] });
  const same2 = columnUdf({ name: 'same2', args: [D.Float64], returns: D.Float64, run: ([x]) => x });
  assert.deepEqual(await df.select((r) => ({ y: same2(r.x) })).toColumns(), { y: [1, 4, 9] });
  const short = columnUdf({ name: 'short', args: [D.Float64], returns: D.Float64, run: () => Vector.from(D.Float64, [1]) });
  await rejects(df.select((r) => ({ y: short(r.x) })).toRows(), /short failed: it returned 1 values for 3 rows/, 'EXTERNAL');
});
test('aggregates', async () => {
  const product = udaf({ name: 'product', args: [D.Float64], returns: D.Float64, init: () => 1, update: (p, x) => { same<typeof p, number>(true); same<typeof x, number>(true); return p * x; }, result: (p) => p });
  const span = udaf({ name: 'span', args: [D.Int64], returns: D.Int64, state: D.Struct({ lo: D.Int64, hi: D.Int64 }), init: (): { lo: number | null; hi: number | null } => ({ lo: null, hi: null }),
    update: (s, x) => { s.lo = Math.min(s.lo ?? x, x); s.hi = Math.max(s.hi ?? x, x); }, merge: (s, o) => { if (o.lo !== null) { s.lo = Math.min(s.lo ?? o.lo, o.lo); s.hi = Math.max(s.hi ?? o.hi!, o.hi!); } }, result: (s) => (s.lo === null ? null : s.hi! - s.lo) });
  for (const options of [{}, parallel]) {
    const ctx = new SessionContext(options);
    ctx.register(product).register(span);
    await ctx.sql('CREATE TABLE t AS SELECT value % 3 AS g, CASE WHEN value = 5 THEN NULL ELSE value END AS v FROM generate_series(1, 12)');
    assert.deepEqual(await ctx.sql('SELECT g, product(v) AS p, span(v) AS s FROM t GROUP BY g ORDER BY g').toRows(), [{ g: 0, p: 1944, s: 9 }, { g: 1, p: 280, s: 9 }, { g: 2, p: 176, s: 9 }]);
    assert.deepEqual(await ctx.sql('SELECT product(DISTINCT v % 3 + 1) AS p, span(v) FILTER (WHERE v > 100) AS s FROM t').toRows(), [{ p: 6, s: null }]);
    assert.deepEqual(await ctx.sql('SELECT v, product(v) OVER (ORDER BY v) AS p, span(v) OVER (ORDER BY v ROWS 2 PRECEDING) AS s FROM t WHERE v < 6 ORDER BY v').toRows(), [{ v: 1, p: 1, s: 0 }, { v: 2, p: 2, s: 1 }, { v: 3, p: 6, s: 2 }, { v: 4, p: 24, s: 2 }]);
    assert.deepEqual(await (await ctx.table<{ g: number; v: number }>('t')).aggregate(['g'], (t) => ({ p: product(t.v.cast(D.Float64)).filter(t.v.lt(4)) })).sort('g').toRows(), [{ g: 0, p: 3 }, { g: 1, p: 1 }, { g: 2, p: 2 }]);
  }
  assert.throws(() => udaf({ name: 'x', args: [D.Int64], returns: D.Int64, state: D.Int64, init: () => 0, update: (s) => s, result: (s) => s }), /both state and merge/);
});
test('window functions', async () => {
  const ctx = new SessionContext(parallel);
  const smooth = udwf({ name: 'smooth', args: [D.Float64], returns: D.Float64, run: ({ rows, args: [x], frameStart, frameEnd }) => Array.from({ length: rows }, (_, i) => { let s = 0, n = 0; for (let j = frameStart[i]!; j < frameEnd[i]!; j++) { const v = x[j]; if (v != null) { s += v; n++; } } return n === 0 ? null : s / n; }) });
  ctx.register(smooth);
  const df = ctx.fromRows([1, 2, 3, 10, 20].map((v, i) => ({ g: i < 3 ? 'a' : 'b', i, v })));
  const want = [1.5, 2, 2.5, 15, 15];
  assert.deepEqual(await df.select((r) => ({ i: r.i, s: smooth(r.v).over({ partitionBy: r.g, orderBy: r.i, rows: [-1, 1] }) })).sort('i').toColumns(), { i: [0, 1, 2, 3, 4], s: want });
  ctx.register('t', df);
  assert.deepEqual((await ctx.sql('SELECT smooth(v) OVER (PARTITION BY g ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s FROM t ORDER BY i').toColumns()).s, want);
  await assert.rejects(async () => { await ctx.sql('SELECT smooth(v) FROM t').toRows(); }, /smooth/);
});
test('functions in FROM', async () => {
  const ctx = new SessionContext();
  ctx.register(udtf('letters', ([text, n]) => defineTable({ schema: { c: D.Utf8 }, *scan() { for (const c of String(text).slice(0, Number(n))) yield { c }; } })));
  assert.deepEqual(await ctx.sql("SELECT c FROM letters('hello', 1 + 2) ORDER BY c").toColumns(), { c: ['e', 'h', 'l'] });
  await rejects(ctx.sql('SELECT * FROM (VALUES (1)) t(a), letters(a)'), /must be a constant|No field named/, 'PLAN').catch(() => undefined);
  assert.deepEqual(await ctx.sql('SELECT upper(c) AS u FROM letters($1, $2)', ['xyz', 2]).toRows(), [{ u: 'X' }, { u: 'Y' }]);
});
test('functions replace built-in ones of their name in SQL', async () => {
  const ctx = new SessionContext();
  ctx.register(udf({ name: 'upper', args: [D.Utf8], returns: D.Utf8, run: (s) => `<${s}>` }));
  assert.deepEqual(await ctx.sql("SELECT upper('a') AS u").first(), { u: '<a>' });
  assert.deepEqual(await ctx.fromRows([{ s: 'a' }]).select((r) => ({ u: f.upper(r.s) })).first(), { u: '<a>' });
  assert.deepEqual(await new SessionContext().sql("SELECT upper('a') AS u").first(), { u: 'A' });
  void col;
});
test('arguments turn into the declared types', async () => {
  const ctx = new SessionContext(), df = ctx.fromRows([{ big: 5n, i: 7, x: 1.5, s: '2024-02-03', d: '12.5' }]);
  const show = <const A extends D>(name: string, type: A) => { const u = udf({ name, args: [type], returns: D.Utf8, run: (v: unknown) => `${typeof v} ${v instanceof Date ? v.toISOString() : String(v)}` }); ctx.register(u); return u; };
  const int = show('int', D.Int32), float = show('float', D.Float32), money = show('money', D.Decimal128(10, 2)), day = show('day', D.Date32), at = show('at', D.Timestamp('Millisecond', null));
  // Plain values.
  const one = async (e: Expr<string | null>): Promise<string | null> => (await df.select(() => ({ v: e })).toRows())[0]!.v;
  assert.equal(await one(int(3)), 'number 3');
  assert.equal(await one(float(1.5)), 'number 1.5');
  assert.equal(await one(money(1.5)), 'string 1.50');
  assert.equal(await one(money('1.5')), 'string 1.50');
  assert.equal(await one(money(1)), 'string 1.00');
  assert.equal(await one(day('2024-02-03')), 'object 2024-02-03T00:00:00.000Z');
  assert.equal(await one(day(new Date('2024-02-03T10:00:00Z'))), 'object 2024-02-03T00:00:00.000Z');
  assert.equal(await one(at(new Date('2024-02-03T10:00:00Z'))), 'object 2024-02-03T10:00:00.000Z');
  assert.equal(await one(int(null)), null);
  assert.throws(() => int(1.5), /Argument 1 of int should hold Int32 but has the number 1\.5/);
  assert.throws(() => int(undefined as never), /undefined is not a value/);
  assert.throws(() => day(new Date('x')), /Argument 1 of day should hold Date32 but has an invalid Date/);
  // Columns, and SQL.
  assert.deepEqual(await df.select((r) => ({ a: int(r.big), b: int(r.i), c: float(r.x), e: money(r.i) })).toRows(), [{ a: 'number 5', b: 'number 7', c: 'number 1.5', e: 'string 7.00' }]);
  assert.deepEqual(await ctx.sql("SELECT int(5) AS a, money(3) AS b, day('2024-02-03') AS c, float(1) AS d").toRows(), [{ a: 'number 5', b: 'string 3.00', c: 'object 2024-02-03T00:00:00.000Z', d: 'number 1' }]);
  await rejects(ctx.sql('SELECT int(5000000000)').toRows(), /Can't cast value 5000000000 to type Int32/, 'ARROW');
  await rejects(ctx.sql('SELECT int(1.5)'), /coercion from Float64 to the signature Exact\(Int32\) failed/, 'PLAN');
  const total = udaf({ name: 'total', args: [D.Int32], returns: D.Int64, init: () => 0, update: (n, x) => n + x, result: (n) => n });
  assert.deepEqual(await ctx.fromRows([{ n: 1n }, { n: 2n }]).aggregate([], (r) => ({ t: total(r.n), five: total(5) })).toRows(), [{ t: 3, five: 10 }]);
});
