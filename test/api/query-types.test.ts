/* Types of frames and queries. Nothing here runs: tsc checks it. */
import { type DataFrame, DataType, type Decimal, type Query, type RowIn, type SessionContext, defineTable, f, lit, notNull, when } from '../../src/index.ts';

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
  orders.join(cities, { on: 'country' });
  // @ts-expect-error no such kind of join
  orders.join(cities, { on: 'city', how: 'outer' });
  // @ts-expect-error types that cannot be compared
  orders.join(cities, { on: (o, c) => o.id.eq(c.country) });

  const grouped = later.aggregate('city', (o) => ({ n: f.count(), sum: f.sum(o.price), last: f.max(o.at) }));
  same<RowIn<typeof grouped>, { city: string; n: number; sum: number | null; last: Date | null }>(true);
  // @ts-expect-error a text has no sum
  later.aggregate('city', (o) => ({ s: f.sum(o.city) }));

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
