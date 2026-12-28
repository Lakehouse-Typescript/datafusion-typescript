import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, test } from 'node:test';
import { inspect } from 'node:util';
import { type DataFrame, DataFusionError, DataType, SessionContext, col, exists, f, interval, lit, notNull, scalarSubquery, when } from '../../src/index.ts';

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
/** Compiles only if the rows of a frame have exactly the type `R`. */
const typed = <R extends object>() => <T extends object>(df: DataFrame<T>, _: Equal<T, R>): DataFrame<T> => df;
const dir = mkdtempSync(join(tmpdir(), 'df-api-'));
after(() => { rmSync(dir, { recursive: true, force: true }); });
const ctx = new SessionContext(), day = (d: string): Date => new Date(`${d}T00:00:00Z`);
const orders = ctx.fromRows([
  { id: 1, city: 'Oslo', price: 10.5, day: day('2024-01-03'), note: null as string | null },
  { id: 2, city: 'Rome', price: 20, day: day('2024-01-04'), note: 'gift' },
  { id: 3, city: 'Oslo', price: 5, day: day('2024-02-01'), note: null },
  { id: 4, city: 'Lima', price: 7.25, day: day('2024-02-01'), note: '' },
]);
const cities = ctx.fromRows([{ city: 'Oslo', country: 'NO', id: 100 }, { city: 'Paris', country: 'FR', id: 200 }, { city: 'Lima', country: 'PE', id: 300 }]);
const fails = (f: () => unknown, message: RegExp, code = 'PLAN'): void => { assert.throws(f, (e: unknown) => { assert(e instanceof DataFusionError, String(e)); assert.match(e.message, message); assert.equal(e.code, code); return true; }); };
const ids = async (df: DataFrame<any>, name = 'id'): Promise<unknown[]> => (await df.toColumns())[name] as unknown[];

test('select by name, by computed columns and by a list of expressions', async () => {
  assert.deepEqual(await typed<{ city: string; id: number }>()(orders.select('city', 'id'), true).limit(1).toRows(), [{ city: 'Oslo', id: 1 }]);
  const computed = typed<{ id: number; total: number; next: Date; long: boolean; tag: string; label: string | null }>()(orders.select((o) => ({ id: o.id, total: o.price.mul(2), next: o.day.add(interval('1 day')), long: o.city.like('____%'), tag: 'x', label: o.note })), true);
  assert.deepEqual(await computed.first(), { id: 1, total: 21, next: day('2024-01-04'), long: true, tag: 'x', label: null });
  assert.deepEqual(await orders.select([col('id').add(1), f.upper(col('city')).as('up')]).first(), { '?table?.id + Int64(1)': 2, up: 'OSLO' });
  assert.deepEqual(orders.select((o) => ({ ...o })).columns, ['id', 'city', 'price', 'day', 'note']);
  fails(() => orders.select('nope' as 'id'), /No field named nope/, 'SCHEMA');
  fails(() => orders.select((o) => ({ x: (o as any).Price })), /No field named "Price"/, 'SCHEMA');
  fails(() => orders.select((o) => ({ x: f.sum(o.price) })), /computed for groups of rows/);
});
test('columns are listed, spread and shown', () => {
  orders.select((o) => {
    assert.deepEqual(Object.keys(o), ['id', 'city', 'price', 'day', 'note']);
    assert.equal('id' in o, true);
    assert.equal('ID' in o, false);
    assert.equal(inspect(o), 'Columns { id, city, price, day, note }');
    fails(() => { (o as any).id = 1; }, /cannot be changed/);
    return o;
  });
});
test('names keep their capitals and may contain anything', async () => {
  const df = ctx.fromRows([{ customerId: 1, 'a.b': 2, 'x y': 3, '': 4, constructor: 5, __proto__x: 6 }]);
  assert.deepEqual(await df.select((o) => ({ s: o.customerId.add(o['a.b']).add(o['x y']).add(o['']).add(o.constructor).add(o.__proto__x) })).toRows(), [{ s: 21 }]);
  assert.deepEqual(await df.filter(col('a.b').eq(2)).select('a.b', 'customerId').toRows(), [{ 'a.b': 2, customerId: 1 }]);
  assert.deepEqual(await df.drop('a.b', 'x y', '', 'constructor', '__proto__x').rename({ customerId: 'Id' }).toRows(), [{ Id: 1 }]);
});
test('withColumns, drop, rename and fillNull', async () => {
  const more = typed<{ id: number; price: string; day: Date; note: string; cents: number }>()(orders.withColumns((o) => ({ cents: o.price.mul(100), price: o.price.cast(DataType.Utf8) })).drop('city').fillNull({ note: 'none' }).select('id', 'price', 'day', 'note', 'cents'), true);
  assert.deepEqual(await more.first(), { id: 1, price: '10.5', day: day('2024-01-03'), note: 'none', cents: 1050 });
  assert.deepEqual(orders.withColumns((o) => ({ city: f.upper(o.city) })).columns, ['id', 'city', 'price', 'day', 'note']);
  const renamed = typed<{ key: number; city: string }>()(orders.select('id', 'city').rename({ id: 'key' }), true);
  assert.deepEqual(await renamed.first(), { key: 1, city: 'Oslo' });
  fails(() => orders.rename({ nope: 'x' } as never), /No field named nope/, 'SCHEMA');
  const filled = orders.fillNull({ note: 'none', price: 0 });
  assert.equal(filled.schema.fields[4]!.type.kind, 'Utf8');
  assert.deepEqual(await ids(filled, 'note'), ['none', 'gift', 'none', '']);
});
test('filter takes a function, an expression or SQL', async () => {
  assert.deepEqual(await ids(orders.filter((o) => o.price.gt(7).and(o.city.notEq('Rome')))), [1, 4]);
  assert.deepEqual(await ids(orders.filter(col('note').isNull())), [1, 3]);
  assert.deepEqual(await ids(orders.filter(orders.expr("price * 2 > 20 OR note = ''"))), [1, 2, 4]);
  assert.deepEqual(await ids(orders.filter((o) => o.city.in(['Oslo', 'Lima']).and(o.id.between(2, 4)))), [3, 4]);
  assert.deepEqual(await ids(orders.filter((o) => o.day.gtEq(day('2024-02-01')))), [3, 4]);
  assert.deepEqual(await ids(orders.filter((o) => o.day.lt('2024-01-04'))), [1]);
  assert.deepEqual(await ids(orders.filter((o) => o.note.isDistinctFrom(null))), [2, 4]);
  fails(() => orders.filter((o) => o.price.add(1) as any), /Cannot create filter with non-boolean predicate/);
  fails(() => orders.filter((o) => f.sum(o.price).gt(1)), /one row at a time/);
  fails(() => orders.filter(() => f.rowNumber().over().eq(1)), /one row at a time/);
  fails(() => orders.expr('price +'), /SQL error/, 'SQL_PARSE');
});
test('sort, limit and distinct', async () => {
  assert.deepEqual(await ids(orders.sort('city', 'id')), [4, 1, 3, 2]);
  assert.deepEqual(await ids(orders.sort((o) => [o.city.desc(), o.price])), [2, 3, 1, 4]);
  assert.deepEqual(await ids(orders.sort((o) => o.note.asc({ nulls: 'first' }))), [1, 3, 4, 2]);
  assert.deepEqual(await ids(orders.select('id').sort(col('price').desc() as never)), [2, 1, 4, 3]);
  assert.deepEqual(await ids(orders.sort('id').limit(2, 1)), [2, 3]);
  assert.deepEqual(await ids(orders.limit(0)), []);
  fails(() => orders.limit(-1), /whole number of at least 0/);
  fails(() => orders.limit(1.5), /whole number of at least 0/);
  assert.deepEqual((await ids(orders.select('city').distinct(), 'city')).sort(), ['Lima', 'Oslo', 'Rome']);
  assert.deepEqual(await ids(orders.distinctOn(['city'], (o) => o.price)), [4, 3, 2]);
  assert.deepEqual(await ids(orders.distinctOn((o) => [f.length(o.city)], (o) => o.price.desc())), [2]);
});
test('aggregate by columns, by computed groups and over everything', async () => {
  const by = typed<{ city: string; sales: number | null; n: number }>()(orders.aggregate(['city'], (o) => ({ sales: f.sum(o.price), n: f.count() })), true);
  assert.deepEqual(await by.sort('city').toRows(), [{ city: 'Lima', sales: 7.25, n: 1 }, { city: 'Oslo', sales: 15.5, n: 2 }, { city: 'Rome', sales: 20, n: 1 }]);
  const month = typed<{ month: Date; share: number | null }>()(orders.aggregate((o) => ({ month: f.dateTrunc('month', o.day) }), (o) => ({ share: f.max(o.price).sub(f.min(o.price)).div(2) })), true);
  assert.deepEqual(await month.sort('month').toRows(), [{ month: day('2024-01-01'), share: 4.75 }, { month: day('2024-02-01'), share: 1.125 }]);
  assert.deepEqual(await orders.aggregate([], (o) => ({ n: f.count(o.note), d: f.count(o.city).distinct(), big: f.count().filter(o.price.gt(6)), names: f.arrayAgg(o.city).orderBy(o.id.desc()) })).toRows(), [{ n: 2, d: 3, big: 3, names: ['Lima', 'Oslo', 'Rome', 'Oslo'] }]);
  assert.deepEqual(await orders.aggregate(['city'], (o) => ({ rank: f.rank().over({ orderBy: f.sum(o.price).desc() }) })).sort('rank').toRows(), [{ city: 'Rome', rank: 1 }, { city: 'Oslo', rank: 2 }, { city: 'Lima', rank: 3 }]);
  assert.deepEqual((await orders.aggregate(['city'], () => ({}))).columns, ['city']);
  fails(() => orders.aggregate(['city'], (o) => ({ p: o.price })), /neither a group nor inside an aggregate/);
  fails(() => orders.aggregate([], () => ({})), /requires at least one grouping or aggregate expression/);
});
test('window functions', async () => {
  const w = typed<{ id: number; n: number; before: number | null; run: number | null; first: number | null }>()(orders.select((o) => ({
    id: o.id, n: f.rowNumber().over({ partitionBy: [o.city], orderBy: [o.id] }), before: f.lag(o.price).over({ orderBy: o.id }), run: f.sum(o.price).over({ orderBy: [o.id], rows: [-1, 0] }), first: f.firstValue(o.price).over({ orderBy: [o.id] }),
  })), true);
  assert.deepEqual(await w.sort('id').toRows(), [{ id: 1, n: 1, before: null, run: 10.5, first: 10.5 }, { id: 2, n: 1, before: 10.5, run: 30.5, first: 10.5 }, { id: 3, n: 2, before: 20, run: 25, first: 10.5 }, { id: 4, n: 1, before: 5, run: 12.25, first: 10.5 }]);
  assert.deepEqual(await ids(orders.select((o) => ({ x: f.lag(o.id, 1, 0).over({ orderBy: o.id }) })), 'x'), [0, 1, 2, 3]);
});
test('joins on names keep one column for each key', async () => {
  const c = cities.select('city', 'country'), o = orders.select('id', 'city');
  const inner = typed<{ id: number; city: string; country: string }>()(o.join(c, { on: 'city' }), true);
  assert.deepEqual(await inner.sort('id').toRows(), [{ id: 1, city: 'Oslo', country: 'NO' }, { id: 3, city: 'Oslo', country: 'NO' }, { id: 4, city: 'Lima', country: 'PE' }]);
  const left = typed<{ id: number; city: string; country: string | null }>()(o.join(c, { on: ['city'], how: 'left' }), true);
  assert.deepEqual(await ids(left.sort('id'), 'country'), ['NO', null, 'NO', 'PE']);
  assert.deepEqual(await o.join(c, { on: 'city', how: 'right' }).sort('city', 'id').toRows(), [{ id: 4, city: 'Lima', country: 'PE' }, { id: 1, city: 'Oslo', country: 'NO' }, { id: 3, city: 'Oslo', country: 'NO' }, { id: null, city: 'Paris', country: 'FR' }]);
  assert.deepEqual(await o.join(c, { on: 'city', how: 'full' }).sort('city', 'id').toRows(), [{ id: 4, city: 'Lima', country: 'PE' }, { id: 1, city: 'Oslo', country: 'NO' }, { id: 3, city: 'Oslo', country: 'NO' }, { id: null, city: 'Paris', country: 'FR' }, { id: 2, city: 'Rome', country: null }]);
  assert.deepEqual(await ids(typed<{ id: number; city: string }>()(o.join(cities, { on: 'city', how: 'leftSemi' }), true).sort('id')), [1, 3, 4]);
  assert.deepEqual(await ids(o.join(cities, { on: 'city', how: 'leftAnti' })), [2]);
  assert.deepEqual(await ids(typed<{ city: string; country: string; id: number }>()(o.join(cities, { on: 'city', how: 'rightAnti' }), true)), [200]);
  assert.deepEqual(await ids(o.join(cities, { on: 'city', how: 'rightSemi' }).sort('id')), [100, 300]);
});
test('joins on conditions, and names that both sides have', async () => {
  // @ts-expect-error both have an id, so a suffix is needed
  fails(() => orders.join(cities, { on: 'city' }), /Both sides of the join have a column called "id"/, 'SCHEMA');
  const j = typed<{ id: number; city: string; country: string; id_city: number }>()(orders.select('id', 'city').join(cities, { on: 'city', suffix: '_city' }), true);
  assert.deepEqual(await j.sort('id').first(), { id: 1, city: 'Oslo', country: 'NO', id_city: 100 });
  const c = orders.join(cities, { on: (o, c) => o.city.eq(c.city).and(c.id.gt(o.id)), suffix: '2' });
  assert.deepEqual(c.columns, ['id', 'city', 'price', 'day', 'note', 'city2', 'country', 'id2']);
  assert.deepEqual(await ids(c.sort('id'), 'id2'), [100, 100, 300]);
  const self = orders.join(orders, { on: (a, b) => a.city.eq(b.city).and(a.id.lt(b.id)), suffix: '_b' });
  assert.deepEqual(await self.select('id', 'id_b').toRows(), [{ id: 1, id_b: 3 }]);
  assert.deepEqual(await ids(self.join(cities, { on: 'city', suffix: '_c' }), 'id_c'), [100]);
  const range = orders.select('id').join(cities.select('country'), { on: (o, c) => o.id.lt(2).and(c.country.notEq('NO')) });
  assert.equal(await range.count(), 2);
  const cross = orders.select('id').crossJoin(cities.select('country'));
  assert.equal(await cross.count(), 12);
  // @ts-expect-error both have the same names
  fails(() => orders.crossJoin(orders), /Both sides of the join have a column/, 'SCHEMA');
  const twice = typed<{ id: number; id_b: number }>()(orders.select('id').crossJoin(orders.select('id'), { suffix: '_b' }), true);
  assert.deepEqual(await twice.sort('id', 'id_b').limit(2).toRows(), [{ id: 1, id_b: 1 }, { id: 1, id_b: 2 }]);
  fails(() => orders.join(cities, { on: 'price' as never, suffix: '_c' }), /No field named price/, 'SCHEMA');
});
test('joinAsOf finds the closest earlier row', async () => {
  const prices = ctx.fromRows([{ item: 'a', at: 1, price: 10 }, { item: 'a', at: 5, price: 12 }, { item: 'b', at: 2, price: 7 }]), buys = ctx.fromRows([{ item: 'a', at: 4 }, { item: 'a', at: 5 }, { item: 'b', at: 1 }]);
  const r = typed<{ item: string; at: number; at_price: number | null; price: number | null }>()(buys.joinAsOf(prices, { on: ['item'], match: (b, p) => b.at.gtEq(p.at), suffix: '_price' }), true);
  assert.deepEqual(await r.sort('item', 'at').toRows(), [{ item: 'a', at: 4, at_price: 1, price: 10 }, { item: 'a', at: 5, at_price: 5, price: 12 }, { item: 'b', at: 1, at_price: null, price: null }]);
});
test('set operations', async () => {
  const a = ctx.fromRows([{ x: 1 }, { x: 2 }, { x: 2 }]), b = ctx.fromRows([{ x: 2 }, { x: 3 }]);
  assert.deepEqual((await ids(a.union(b), 'x')).sort(), [1, 2, 2, 2, 3]);
  assert.deepEqual((await ids(a.unionDistinct(b), 'x')).sort(), [1, 2, 3]);
  assert.deepEqual(await ids(a.intersect(b), 'x'), [2]);
  assert.deepEqual(await ids(a.except(b), 'x'), [1]);
  // Each copy of 2 in b matches one copy in a, leaving one for EXCEPT ALL.
  assert.deepEqual(await ids(a.except(b, { all: true }).sort('x'), 'x'), [1, 2]);
  assert.deepEqual(await ids(a.intersect(b, { all: true }), 'x'), [2]);
  const named = typed<{ y: number | null; x: number; z: string | null }>()(ctx.fromRows([{ x: 1, y: 2 }]).unionByName(ctx.fromRows([{ z: 'q', x: 5 }])).select('y', 'x', 'z'), true);
  assert.deepEqual(await named.sort('x').toRows(), [{ y: 2, x: 1, z: null }, { y: null, x: 5, z: 'q' }]);
  fails(() => a.union(orders as never), /UNION queries have different number of columns|must have the same number of columns/);
});
test('nested values', async () => {
  const df = ctx.fromRows([{ id: 1, tags: ['a', 'b'], at: { lat: 1.5, name: 'n' as string | null } }, { id: 2, tags: [] as string[], at: { lat: 2, name: null } }]);
  assert.deepEqual(await df.toRows(), [{ id: 1, tags: ['a', 'b'], at: { lat: 1.5, name: 'n' } }, { id: 2, tags: [], at: { lat: 2, name: null } }]);
  assert.deepEqual(await df.unnest('tags').select('id', 'tags').toRows(), [{ id: 1, tags: 'a' }, { id: 1, tags: 'b' }]);
  assert.deepEqual(await df.unnest(['tags'], { keepEmpty: true }).select('id', 'tags').toRows(), [{ id: 1, tags: 'a' }, { id: 1, tags: 'b' }, { id: 2, tags: null }]);
  const x = typed<{ lat: number; up: string[]; long: string[]; n: number | null }>()(df.select((d) => ({ lat: d.at.field('lat'), up: f.arrayTransform(d.tags, (t) => f.upper(t)), long: f.arrayFilter(d.tags, (t) => t.gt('a')), n: f.arrayLength(d.tags) })), true);
  assert.deepEqual(await x.toRows(), [{ lat: 1.5, up: ['A', 'B'], long: ['b'], n: 2 }, { lat: 2, up: [], long: [], n: 0 }]);
  assert.deepEqual(await df.select((d) => ({ s: f.namedStruct({ id: d.id, twice: d.id.mul(2) }), a: f.makeArray(d.id, 7), m: f.map(['k'], [d.id]) })).first(), { s: { id: 1, twice: 2 }, a: [1, 7], m: new Map([['k', 1]]) });
});
test('subqueries', async () => {
  assert.deepEqual(await ids(orders.filter((o) => o.city.in(cities.select('city'))).sort('id')), [1, 3, 4]);
  assert.deepEqual(await ids(orders.filter((o) => o.price.gt(scalarSubquery<number>(orders.aggregate([], (x) => ({ a: f.avg(x.price) })))))), [2]);
  assert.equal(await orders.filter(exists(cities.filter((c) => c.country.eq('XX')))).count(), 0);
});
test('expressions', async () => {
  const one = ctx.fromRows([{ n: 7, s: 'Hello', d: day('2024-03-31'), z: null as number | null }]);
  assert.deepEqual(await one.select((o) => ({
    a: o.n.add(1).sub(2).mul(3).intDiv(2), b: o.n.mod(4), c: o.n.neg(), d: o.n.bitAnd(3).bitOr(8), e: o.s.concat('!'), g: o.s.ilike('hel%'), h: o.s.notLike('x%'), i: when(o.n.gt(5), 'big').when(o.n.gt(2), 'mid').end(),
    j: o.d.add(interval('1 month')), k: o.z.isNull(), l: f.coalesce(o.z, 5), m: lit(1).add(o.n), n: o.n.cast(DataType.Float64).div(2), o: o.s.tryCast(DataType.Int64), p: o.n.gt(1).not(), q: o.n.div(2), r: o.n.intDiv(2),
  })).first(), { a: 9, b: 3, c: -7, d: 11, e: 'Hello!', g: true, h: true, i: 'big', j: day('2024-04-30'), k: true, l: 5, m: 8, n: 3.5, o: null, p: false, q: 3.5, r: 3 });
  await assert.rejects(one.select((o) => ({ x: o.n.intDiv(0) })).toRows(), (e: unknown) => e instanceof DataFusionError && e.code === 'ARROW' && /Divide by zero/.test(e.message));
});
test('values come back as they went in', async () => {
  const rows = [{ i: 1, f: 1.5, s: 'ä€😀', b: true, d: new Date(1234567890123), u: new Uint8Array([0, 255]), n: null, big: 9007199254740991 }, { i: -2, f: -0.25, s: '', b: false, d: new Date(-1), u: new Uint8Array(), n: null, big: -9007199254740991 }];
  assert.deepEqual(await ctx.fromRows(rows).toRows(), rows);
  const big = ctx.fromRows([{ x: 2n ** 60n }], { x: notNull(DataType.Int64) });
  await assert.rejects(big.toRows(), /1152921504606846976, which a JavaScript number cannot hold exactly.*integers: 'bigint'/);
  assert.deepEqual(await big.toRows({ integers: 'bigint' }), [{ x: 2n ** 60n }]);
  const dec = ctx.fromRows([{ p: '12345678901234567890.12' }], { p: DataType.Decimal128(30, 2) });
  assert.deepEqual(await dec.toRows(), [{ p: '12345678901234567890.12' }]);
  assert.deepEqual(await dec.toRows({ decimals: 'number' }), [{ p: 12345678901234567890.12 }]);
  assert.deepEqual(await orders.select('day').limit(1).toRows({ dates: 'string' }), [{ day: '2024-01-03T00:00:00Z' }]);
  fails(() => orders.join(orders, { on: 'id', suffix: '_x' }).select([col('city'), col('city_x').as('city')]), /require unique expression names/);
});
test('running: columns, batches, rows one by one, text, Arrow bytes', async () => {
  assert.deepEqual(await orders.select('id', 'city').toColumns(), { id: [1, 2, 3, 4], city: ['Oslo', 'Rome', 'Oslo', 'Lima'] });
  const seen: number[] = [];
  for await (const o of orders) { seen.push(o.id); if (o.id === 2) break; }
  assert.deepEqual(seen, [1, 2]);
  assert.equal((await orders.collect()).reduce((n, b) => n + b.numRows, 0), 4);
  assert.equal(await orders.filter((o) => o.id.gt(9)).first(), undefined);
  assert.equal(await orders.count(), 4);
  assert.equal(await orders.select('id').toText(2), '+----+\n| id |\n+----+\n| 1  |\n| 2  |\n+----+');
  for (const format of ['stream', 'file'] as const) assert.deepEqual(await (await ctx.fromArrow(await orders.toArrow({ format }))).toRows(), await orders.toRows());
  assert.deepEqual(await (await ctx.fromArrow(await orders.limit(0).toArrow())).toRows(), []);
});
test('cache keeps rows, and names of qualified columns', async () => {
  let runs = 0;
  const { udf } = await import('../../src/index.ts');
  const slow = udf({ name: 'slow', args: [DataType.Int64], returns: DataType.Int64, volatility: 'volatile', run: (x) => { runs++; return x; } });
  const kept = await orders.select((o) => ({ x: slow(o.id) })).cache(), before = runs;
  assert.equal(before, 4);
  assert.deepEqual(await ids(kept, 'x'), [1, 2, 3, 4]);
  assert.deepEqual(await ids(kept.filter((k) => k.x.gt(2)), 'x'), [3, 4]);
  assert.equal(runs, before);
  const q = await orders.alias('o').cache();
  assert.deepEqual(await ids(q.filter(col('o.id').eq(3))), [3]);
});
test('describe and explain', async () => {
  const d = await (await orders.select('id', 'note').describe()).toRows();
  assert.deepEqual(d, [{ describe: 'count', id: 4, note: '2' }, { describe: 'null_count', id: 0, note: '2' }, { describe: 'mean', id: 2.5, note: 'null' }, { describe: 'std', id: Math.sqrt(5 / 3), note: 'null' }, { describe: 'min', id: 1, note: '' }, { describe: 'max', id: 4, note: 'gift' }, { describe: 'median', id: 2.5, note: 'null' }]);
  assert.match(await orders.filter((o) => o.id.gt(1)).explain(), /logical_plan\nFilter: .*\n.*\n\nphysical_plan\nFilterExec: id@0 > 1/);
  assert.match(await orders.filter((o) => o.id.gt(1)).explain({ analyze: true }), /Plan with Metrics\nFilterExec: id@0 > 1, metrics=\[output_rows=3/);
});
test('writing files and reading them back', async () => {
  const some = orders.select('id', 'city', 'price');
  assert.equal(await some.writeParquet(join(dir, 'a.parquet'), { compression: 'snappy' }), 4);
  assert.equal(await some.writeCsv(join(dir, 'a.csv'), { delimiter: ';' }), 4);
  assert.equal(await some.writeJson(join(dir, 'a.json')), 4);
  assert.equal(await some.writeArrow(join(dir, 'a.arrow')), 4);
  assert.equal(readFileSync(join(dir, 'a.csv'), 'utf8'), 'id;city;price\n1;Oslo;10.5\n2;Rome;20.0\n3;Oslo;5.0\n4;Lima;7.25\n');
  const want = await some.toRows();
  assert.deepEqual(await ctx.readParquet(join(dir, 'a.parquet')).toRows(), want);
  assert.deepEqual(await ctx.readCsv(join(dir, 'a.csv'), { delimiter: ';' }).toRows(), want);
  assert.deepEqual(await ctx.readJson(join(dir, 'a.json')).toRows(), want.map(({ id, city, price }) => ({ city, id, price })));
  assert.deepEqual(await ctx.readArrow(join(dir, 'a.arrow')).toRows(), want);
  assert.equal(await some.writeParquet(join(dir, 'parts'), { partitionBy: ['city'] }), 4);
  assert.deepEqual(readdirSync(join(dir, 'parts')).sort(), ['city=Lima', 'city=Oslo', 'city=Rome']);
  assert.deepEqual(await (await ctx.readParquet(join(dir, 'parts'), { partitionedBy: ['city'] })).filter(col('city').eq('Oslo')).sort(col('id') as never).toRows(), [{ id: 1, price: 10.5, city: 'Oslo' }, { id: 3, price: 5, city: 'Oslo' }]);
  const schema = { id: notNull(DataType.Int32), city: DataType.Utf8 };
  const csv = await ctx.readCsv(join(dir, 'a.csv'), { delimiter: ';', schema: { ...schema, price: DataType.Float32 } });
  typed<{ id: number; city: string | null; price: number | null }>()(csv, true);
  assert.equal(csv.schema.fields[0]!.type.kind, 'Int32');
});
test('writeTable appends or replaces', async () => {
  ctx.register('target', ctx.fromRows([{ a: 1, b: 'x' }]));
  assert.equal(await ctx.fromRows([{ p: 2, q: 'y' }]).writeTable('target'), 1);
  assert.deepEqual(await ctx.table('target').toRows(), [{ a: 1, b: 'x' }, { a: 2, b: 'y' }]);
  await ctx.fromRows([{ p: 3, q: 'z' }]).writeTable('target', { mode: 'overwrite' });
  assert.deepEqual(await ctx.table('target').toRows(), [{ a: 3, b: 'z' }]);
  await assert.rejects(ctx.fromRows([{ p: 3 }]).writeTable('target'), /has 1 columns, but the table target has 2/);
  await assert.rejects(ctx.fromRows([{ p: 3 }]).writeTable('nope'), /table 'datafusion.public.nope' not found/);
});
test('many steps on top of each other', async () => {
  const chain = (n: number): DataFrame<{ a: number }> => { let d = ctx.fromRows([{ a: 1 }]); for (let i = 0; i < n; i++) d = d.filter((r) => r.a.gt(-i)); return d; };
  assert.deepEqual(await chain(500).toRows(), [{ a: 1 }]);
  await assert.rejects(chain(6000).toRows(), (e) => e instanceof DataFusionError && e.code === 'RESOURCES' && /too many steps/.test(e.message));
});
test('plans as text', async () => {
  assert.match(await ctx.sql('EXPLAIN SELECT 1 AS a').toText(), /\| logical_plan +\| Projection: Int64\(1\) AS a/);
  assert.equal((await ctx.sql<{ plan_type: string }>('EXPLAIN ANALYZE SELECT 1 AS a').first())?.plan_type, 'Plan with Metrics');
  // Where planning fails, EXPLAIN tells how far it got.
  const failed = await ctx.sql<{ plan_type: string; plan: string }>("EXPLAIN SELECT * FROM (VALUES (1)) t(a) WHERE a + INTERVAL '1 day' > 3").toRows();
  assert.deepEqual(failed.map((r) => r.plan_type), ['initial_logical_plan', 'logical_plan after resolve_grouping_function', 'logical_plan after type_coercion']);
  assert.match(failed[2]!.plan, /Cannot infer common argument type/);
});
