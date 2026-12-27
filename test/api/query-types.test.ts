/* Types of frames and queries. Nothing here runs: tsc checks it. */
import { type Columns, type DataFrame, DataType, type Decimal, type Expr, type Query, type Row, type RowIn, type RowOptions, type SessionContext, and, decimal, defineTable, f, lit, notNull, or, scalarSubquery, udaf, udf, udwf, when } from '../../src/index.ts';

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
const same = <A, B>(_: Equal<A, B>): void => {};
interface Order { id: number; city: string; price: number | null; tags: string[]; at: Date }
interface City { city: string; country: string; id: bigint | number }
declare const ctx: SessionContext, orders: DataFrame<Order>, cities: DataFrame<City>, later: Query<Order>;

export async function frames(): Promise<void> {
  const picked = orders.select('id', 'price'); same<RowIn<typeof picked>, { id: number; price: number | null }>(true);
  const lazy = later.select('id', 'price'); same<RowIn<typeof lazy>, { id: number; price: number | null }>(true);
  // @ts-expect-error no such column
  orders.select('ids');
  // @ts-expect-error no such column
  later.filter((o) => o.ids.gt(1));
  // @ts-expect-error a number is no condition
  later.filter((o) => o.id);

  const made = orders.select((o) => ({ a: o.id.div(2), b: when(o.id.gt(1), 'x').end(), c: { n: o.price, l: [o.id, 5] }, d: null, e: 'text' }));
  same<RowIn<typeof made>, { a: number; b: string | null; c: { n: number | null; l: number[] }; d: null; e: string }>(true);

  const left = later.join(cities, { on: 'city', how: 'left', suffix: '_c' });
  same<RowIn<typeof left>, { id: number; city: string; price: number | null; tags: string[]; at: Date; country: string | null; id_c: number | bigint | null }>(true);
  const semi = orders.join(cities, { on: 'city', how: 'semi' }); same<RowIn<typeof semi>, Order>(true);
  // @ts-expect-error only names that both have
  orders.join(cities, { on: 'country', suffix: '_c' });
  // @ts-expect-error no such kind of join
  orders.join(cities, { on: 'city', how: 'outer', suffix: '_c' });
  // @ts-expect-error both have an id
  orders.join(cities, { on: 'city' });
  // @ts-expect-error both have a city and an id
  orders.crossJoin(cities);
  // @ts-expect-error types that cannot be compared
  orders.join(cities, { on: (o, c) => o.id.eq(c.country), suffix: '_c' });

  const mean: Expr<number | null> = scalarSubquery(orders.aggregate([], (o) => ({ mean: f.avg(o.price) }))), town: Expr<string | null> = scalarSubquery(cities.select('city'));
  // @ts-expect-error a text is no number
  const wrong: Expr<number | null> = scalarSubquery(cities.select('city'));
  void [mean, town, wrong];

  const grouped = later.aggregate('city', (o) => ({ n: f.count(), sum: f.sum(o.price), last: f.max(o.at) }));
  same<RowIn<typeof grouped>, { city: string; n: number; sum: number | null; last: Date | null }>(true);
  // @ts-expect-error a text has no sum
  later.aggregate('city', (o) => ({ s: f.sum(o.city) }));

  const extremes = orders.aggregate([], (o) => ({ cheapest: f.argMin(o.city, o.price), latest: f.argMax(o.at, o.id), usual: f.mode(o.tags) }));
  same<RowIn<typeof extremes>, { cheapest: string | null; latest: Date | null; usual: string[] | null }>(true);
  // @ts-expect-error an extreme needs both a value and a key
  orders.aggregate([], (o) => ({ missing: f.argMin(o.price) }));

  const each = later.unnest('tags'); same<RowIn<typeof each>, { id: number; city: string; price: number | null; tags: string | null; at: Date }>(true);
  // @ts-expect-error not a list
  later.unnest('city');
  const full = later.fillNull({ price: 0 }); same<RowIn<typeof full>, { id: number; city: string; price: number; tags: string[]; at: Date }>(true);
  // @ts-expect-error a text for a number
  later.fillNull({ price: 'none' });
  const less = later.drop('tags', 'at').rename({ id: 'key' }); same<RowIn<typeof less>, { key: number; city: string; price: number | null }>(true);
  const more = later.withColumns(() => ({ price: lit('x'), extra: 1 })); same<RowIn<typeof more>, { id: number; city: string; tags: string[]; at: Date; price: string; extra: number }>(true);

  const rows = await later.toRows({ dates: 'string', integers: 'bigint' }); void rows;
  const [text] = await later.select('at').toRows({ dates: 'string' }); text?.at.slice(1);
  const first = await later.select('at').first(); same<typeof first, { at: Date } | undefined>(true);
  // @ts-expect-error a misspelled option
  await later.toRows({ integer: 'bigint' });
  // @ts-expect-error a misspelled option
  await orders.toRows({ date: 'string' });
  for await (const o of later) same<typeof o, Order>(true);
}
export function sources(): void {
  const csv = ctx.readCsv('a.csv', { schema: { id: DataType.Int64, due: notNull(DataType.Decimal128(10, 2)), xs: DataType.List(DataType.Utf8) } });
  same<RowIn<typeof csv>, { id: number | null; due: Decimal; xs: (string | null)[] | null }>(true);
  ctx.fromRows([{ id: 1, due: '1.50', xs: ['a', null] }], { id: DataType.Int64, due: notNull(DataType.Decimal128(10, 2)), xs: DataType.List(DataType.Utf8) });
  // @ts-expect-error a text for a number
  ctx.fromRows([{ id: 'one' }], { id: DataType.Int64 });
  // @ts-expect-error a missing value for a column without nulls
  ctx.fromRows([{}], { id: notNull(DataType.Int64) });
  const inferred = ctx.fromRows([{ n: 1n }]), explicit = ctx.fromRows([{ n: 1n }], { n: notNull(DataType.Int64) });
  same<RowIn<typeof inferred>, { n: number | Decimal }>(true);
  same<RowIn<typeof explicit>, { n: number }>(true);
  const big = ctx.fromColumns({ wide: [1n], fixed: new BigUint64Array([2n]) });
  same<RowIn<typeof big>, { wide: number | Decimal; fixed: number }>(true);
  const literal = lit(1n); same<typeof literal, Expr<number | Decimal>>(true);
  const plus = explicit.select((r) => ({ n: r.n.add(1n << 64n) }));
  same<RowIn<typeof plus>, { n: number | Decimal }>(true);
  const columns = ctx.fromColumns({ a: [1, 2, null], b: ['x', 'y', 'z'], c: new Float32Array(3) }); same<RowIn<typeof columns>, { a: number | null; b: string; c: number }>(true);
  const table = ctx.fromTable(defineTable({ schema: { id: notNull(DataType.Int64), name: DataType.Utf8 }, *scan() { yield { id: 1, name: null }; yield [{ id: 2 }]; } }));
  same<RowIn<typeof table>, { id: number; name: string | null }>(true);
  // @ts-expect-error rows that do not fit the schema
  defineTable({ schema: { id: DataType.Int64 }, *scan() { yield { id: 'one' }; } });
  const any = ctx.sql('SELECT 1 AS a').select((r) => ({ b: r['a']!.add(1) })); void any;
  const typed = ctx.sql<{ a: number }>`SELECT ${1} AS a`; same<RowIn<typeof typed>, { a: number }>(true);
  // @ts-expect-error a symbol is no value
  void ctx.sql`SELECT ${Symbol('x')}`;
}
export async function options(flag: boolean, open: RowOptions): Promise<void> {
  const o = ctx.fromRows([{ id: 1, at: new Date(0) }]), d = later.select((x) => ({ d: f.sum(x.id.cast(DataType.Decimal128(10, 2))), at: x.at }));
  const a = await o.toRows({ dates: flag ? 'string' : 'date' }); same<typeof a, { id: number; at: Date | string }[]>(true);
  const b = await d.toRows(open); same<typeof b, { d: Decimal | number | null; at: Date | string }[]>(true);
  const c = await d.toRows({ decimals: 'number' }); same<typeof c, { d: number | null; at: Date }[]>(true);
  const e = await d.toRows({ signal: AbortSignal.timeout(1) }); same<typeof e, { d: Decimal | null; at: Date }[]>(true);
  udf({ name: 'a', args: [DataType.Int64, DataType.Decimal128(10, 2), DataType.Date32], returns: DataType.Int64, integers: 'bigint', decimals: 'number', dates: 'string', run: (x, y, z) => { same<typeof x, number | bigint>(true); same<typeof y, number>(true); same<typeof z, string>(true); return 1; } });
  udf({ name: 'a', args: [DataType.Int64, DataType.Decimal128(10, 2), DataType.Date32], returns: DataType.Int64, nulls: true, run: (x, y, z) => { same<typeof x, number | null>(true); same<typeof y, Decimal | null>(true); same<typeof z, Date | null>(true); return 1; } });
  udaf({ name: 'a', args: [DataType.Decimal128(10, 2)], returns: DataType.Float64, decimals: 'number', init: () => 0, update: (s, x) => { same<typeof x, number>(true); return s + x; }, result: (s) => s });
  udwf({ name: 'a', args: [DataType.Date32], returns: DataType.Utf8, dates: 'string', run: ({ args: [x] }) => { void (x satisfies readonly (string | null)[]); return x; } });
}
/** Functions for frames that have some columns, whatever else is in them. */
const total = (df: DataFrame<{ price: number | null }>): DataFrame<{ t: number | null }> => df.aggregate([], (o) => ({ t: f.sum(o.price) }));
const since = <T extends { at: Date }>(df: DataFrame<T>, d: Date): DataFrame<T> => df.filter(({ at }: Columns<{ at: Date }>) => at.gtEq(d));
const print = (df: DataFrame): Promise<string> => df.toText();
export async function helpers(): Promise<void> {
  void total(orders); void print(orders);
  const some = since(orders, new Date()); same<typeof some, DataFrame<Order>>(true);
  const lazy = later.pipe(total); same<typeof lazy, Query<{ t: number | null }>>(true);
  const n = later.pipe((df) => df.columns.length); same<typeof n, Promise<number>>(true);
  const c = later.pipe((df) => df.count()); same<typeof c, Promise<number>>(true);
  const both = orders.join(ctx.table<{ city: string; country: string }>('cities'), { on: 'city' });
  same<typeof both, Query<{ id: number; city: string; price: number | null; tags: string[]; at: Date; country: string }>>(true);
  const names: Record<string, Expr<number>> = {}, wide = orders.select('city', 'id').withColumns(() => names);
  const [r] = await wide.toRows(); const other: Equal<string, NonNullable<typeof r>['other']> = false; void other; same<string | number, NonNullable<typeof r>['city']>(true);
  // @ts-expect-error lacks the price
  total(orders.select('id'));
  // @ts-expect-error an inner join, so nothing is null
  const country: DataFrame<{ id: null }> = orders.select('city').join(cities, { on: 'city' }); void country;
  const rows = ctx.fromRows(JSON.parse('[]')); same<RowIn<typeof rows>, Row>(true);
  const status = ctx.table<{ status: 'open' | 'closed'; note: string }>('t');
  status.filter((x) => and(x.status.eq('open'), x.status.in(['open', 'closed']), x.note.eq('any')));
  // @ts-expect-error not one of the texts that a status can have
  status.filter((x) => x.status.eq('opne'));
  // @ts-expect-error not one of the texts that a status can have
  status.filter((x) => x.status.in(['opne']));
  status.filter((x) => and(x.status.eq('open'), undefined, or(...['a', 'b'].map((w) => x.note.like(w)))));
  // @ts-expect-error `false && condition` would be false for all rows
  status.filter((x) => and(false, x.status.eq('open')));
  await orders.writeParquet('x', { partitionBy: ['city'] });
  // @ts-expect-error no such column
  await orders.writeParquet('x', { partitionBy: ['citty'] });
  // @ts-expect-error no such column
  await later.writeCsv('x', { partitionBy: ['citty'] });
  const want: { price: Decimal }[] = [{ price: decimal('2.50') }]; void want;
}
