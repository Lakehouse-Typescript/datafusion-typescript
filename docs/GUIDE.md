# Guide

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Run the examples below to explore queries, data types and files. Compare your results with the comments in each example.
Use the [API reference](API.md) to look up methods, functions, options and settings.

**Queries**: [How they work](#queries) · [Names](#names) · [Columns and conditions](#columns-and-conditions) ·
[Values in SQL](#values-in-sql) · [Joins](#joins) · [Other ways to combine queries](#other-ways-to-combine-queries) ·
[Groups and windows](#groups-and-windows)<br>
**Values**: [Numbers](#numbers) · [Dates and times](#dates-and-times) · [Nulls](#nulls) · [Arrays, structs and maps](#arrays-structs-and-maps)<br>
**Data**: [Tables](#tables) · [Files](#files) · [Files that are elsewhere](#files-that-are-elsewhere) ·
[Tables made by code](#tables-made-by-code) · [Arrow](#arrow) · [Standalone file access](#standalone-file-access)<br>
**More**: [Your own functions](#your-own-functions) · [Errors](#errors) · [Stopping and closing](#stopping-and-closing) ·
[Memory](#memory) · [Plans](#plans) · [Adding to the engine](#adding-to-the-engine)

## Queries

`ctx.fromRows` and the like give a `DataFrame`: its columns are known, and every step is checked when you write it.
`ctx.sql`, `ctx.table` and `ctx.readCsv` give a `Query`: the table must be looked up first. It has the same methods, and nothing
happens until you wait for a result. Await the `Query` itself to get its `DataFrame`, for example to use it several times.

```ts
import { SessionContext, f, type DataFrame } from 'datafusion-typescript';

const ctx = new SessionContext();
await ctx.sql(`CREATE TABLE sales AS VALUES ('red', 5), ('blue', 7), ('red', 1)`); // a change runs at once
const best = await ctx.sql<{ team: string; points: number }>('SELECT column1 AS team, column2 AS points FROM sales')
  .aggregate('team', (s) => ({ points: f.sum(s.points) }))
  .sort((s) => s.points.desc())
  .first();
console.log(best); // { team: 'blue', points: 7 }

// Frames never change, so they can be shared, and steps can be functions.
const sales = await ctx.table<{ column1: string; column2: number }>('sales');
const top = <T extends { column2: number }>(df: DataFrame<T>) => df.sort((s) => s.column2.desc()).limit(2);
console.log(await sales.pipe(top).toColumns()); // { column1: [ 'blue', 'red' ], column2: [ 7, 5 ] }
console.log(sales.schema.names()); // [ 'column1', 'column2' ]

// Every result is computed anew, unless the rows are kept.
const kept = await sales.filter((s) => s.column2.gt(1)).cache();
console.log(await kept.count()); // 2
```

The type in `ctx.sql<…>` is a promise of yours, as the text of a query is only read when it runs. A schema given to
`readParquet` and the others is checked against the files.

A function that takes frames says which columns it needs, as `top` does. With `<T extends …>` the other columns stay in the type
of its result. A function that takes the columns, for `filter` or `select`, has the type `Columns`:
`const recent = ({ at }: Columns<{ at: Date }>) => at.gt(new Date('2026-01-01'))`, for `orders.filter(recent)`.

## Names

SQL reads unquoted names in lower case, as PostgreSQL does. The methods of frames take names as they are.

```ts
import { SessionContext, col } from 'datafusion-typescript';

const ctx = new SessionContext();
const users = ctx.fromRows([{ userId: 1, 'full name': 'Ada' }]);
ctx.register('users', users);
console.log(await ctx.sql('SELECT "userId", "full name" AS name FROM users').first()); // { userId: 1, name: 'Ada' }
console.log(await ctx.sql('SELECT userId FROM users').toRows().catch((e: Error) => e.message.split('.')[0])); // Schema error: No field named userid
console.log(await users.select((u) => ({ id: u.userId, name: u['full name'] })).first()); // { id: 1, name: 'Ada' }
console.log(await users.select([col('userId')]).toRows()); // [ { userId: 1 } ]
```

Names of tables are different: `ctx.register('Orders', …)` stores `orders`, so that `FROM Orders` and `FROM orders` both find it.
To keep capitals in a name, quote it in both places: `ctx.register('"Orders"', …)` and `FROM "Orders"`.

## Columns and conditions

```ts
import { SessionContext, and, f, when, type Columns, type Expr } from 'datafusion-typescript';

const ctx = new SessionContext();
const orders = ctx.fromRows([{ id: 1, city: 'Oslo', price: 20, paid: true }, { id: 2, city: 'Rome', price: 5, paid: false }]);

// select gives just these columns, withColumns adds to those that are there, or replaces one.
console.log(await orders.select((o) => ({ id: o.id, size: when(o.price.gt(10), 'large').otherwise('small') })).toRows()); // [ { id: 1, size: 'large' }, { id: 2, size: 'small' } ]
console.log(await orders.withColumns((o) => ({ tax: o.price.mul(0.25), city: f.upper(o.city) })).drop('paid').rename({ id: 'order' }).first()); // { order: 1, city: 'OSLO', price: 20, tax: 5 }

// Conditions that depend on what somebody asked for: those that are undefined are left out.
const wanted: { city?: string; least?: number } = { least: 10 };
const matches = (o: Columns<{ city: string; price: number }>) =>
  and(wanted.city === undefined ? undefined : o.city.eq(wanted.city), wanted.least === undefined ? undefined : o.price.gtEq(wanted.least));
console.log(await orders.filter(matches).count()); // 1

// Expressions can be made by functions, and can be written in SQL.
const withTax = (price: Expr<number>) => price.mul(1.25);
console.log(await orders.select((o) => ({ total: withTax(o.price) })).toColumns()); // { total: [ 25, 6.25 ] }
console.log(await orders.filter(orders.expr("price * 2 > 30 AND city LIKE 'O%'")).count()); // 1
```

An expression represents a column. Use `a.gt(5)` and `a.add(1)` for comparisons and arithmetic. JavaScript coercions
such as `a > 5`, `a + 1` and `` `${a}` `` raise an error. JavaScript evaluates `&&`, `||`, `!` and `===` immediately on
the expression objects, so `a && b` gives `b`. Build SQL conditions with `a.and(b)`, `a.or(b)`, `a.not()` and `a.eq(b)`.
The lint rule `@typescript-eslint/no-unnecessary-condition` helps spot accidental JavaScript conditions.

## Values in SQL

Keep data separate from SQL by binding values as parameters. The tagged template binds each interpolation for you. For
SQL strings, use `$1` or `$name`. An array can stand for the list after `IN`.

```ts
import { SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext();
ctx.register('items', ctx.fromRows([{ id: 1, name: "Rock 'n' Roll" }, { id: 2, name: 'Jazz' }, { id: 3, name: 'Pop' }]));
const name = "Rock 'n' Roll", ids = [2, 3];
console.log(await ctx.sql`SELECT id FROM items WHERE name = ${name}`.toRows()); // [ { id: 1 } ]
console.log(await ctx.sql`SELECT id FROM items WHERE id IN (${ids}) ORDER BY id`.toRows()); // [ { id: 2 }, { id: 3 } ]
console.log(await ctx.sql('SELECT id FROM items WHERE id > $1 AND name <> $2', [1, 'Pop']).toRows()); // [ { id: 2 } ]
console.log(await ctx.sql('SELECT count(*) AS n FROM items WHERE id < $most', { most: 3 }).first()); // { n: 2 }
```

## Joins

`on` takes the name of a column that both sides have, several names, or a condition. A column named in `on` is in the result once.
If other names are on both sides, `suffix` is added to those of the right side. `how` is `'inner'`, `'left'`, `'right'`, `'full'`,
`'semi'` (rows with a match) or `'anti'` (unmatched rows).

```ts
import { SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext();
const orders = ctx.fromRows([{ id: 1, city: 'Oslo', hour: 9 }, { id: 2, city: 'Rome', hour: 12 }]);
const cities = ctx.fromRows([{ city: 'Oslo', id: 70 }]);
console.log(await orders.join(cities, { on: 'city', how: 'left', suffix: '_city' }).sort('id').toRows({ integers: 'number' })); // [ { id: 1, city: 'Oslo', hour: 9, id_city: 70 }, { id: 2, city: 'Rome', hour: 12, id_city: null } ]
console.log(await orders.join(cities, { on: 'city', how: 'anti' }).toRows()); // [ { id: 2, city: 'Rome', hour: 12 } ]
console.log(await orders.join(cities, { on: (o, c) => o.city.eq(c.city).and(c.id.gt(50)), suffix: '_c' }).select('id', 'id_c').toRows()); // [ { id: 1, id_c: 70 } ]

// The last price at or before each order.
const prices = ctx.fromRows([{ from: 8, price: 10 }, { from: 11, price: 12 }]);
console.log(await orders.joinAsOf(prices, { match: (o, p) => o.hour.gtEq(p.from) }).select('id', 'price').sort('id').toColumns()); // { id: [ 1, 2 ], price: [ 10, 12 ] }
```

## Other ways to combine queries

```ts
import { SessionContext, f, scalarSubquery } from 'datafusion-typescript';

const ctx = new SessionContext();
const old = ctx.fromRows([{ id: 1, name: 'Ada' }, { id: 2, name: 'Bo' }]), now = ctx.fromRows([{ id: 2, name: 'Bo' }, { id: 3, name: 'Cy' }]);
console.log(await old.union(now).count()); // 4
console.log(await old.unionDistinct(now).count()); // 3
console.log(await old.intersect(now).toRows()); // [ { id: 2, name: 'Bo' } ]
console.log(await old.except(now).toRows()); // [ { id: 1, name: 'Ada' } ]
// Columns that only one of them has.
console.log(await old.unionByName(ctx.fromRows([{ id: 4, age: 30 }])).sort((p) => p.id.desc()).first()); // { id: 4, name: null, age: 30 }

// Every row with every other. Names that both have need a suffix, as in joins.
console.log(await old.crossJoin(now, { suffix: '2' }).filter((p) => p.id.lt(p.id2)).count()); // 3

// Queries as values: a list to look in, or a single number.
const orders = ctx.fromRows([{ customer: 1, price: 20 }, { customer: 1, price: 5 }]);
console.log(await old.filter((p) => p.id.in(orders.select('customer'))).toRows()); // [ { id: 1, name: 'Ada' } ]
const mean = scalarSubquery(orders.aggregate([], (o) => ({ mean: f.avg(o.price) })));
console.log(await orders.filter((o) => o.price.gt(mean)).toRows()); // [ { customer: 1, price: 20 } ]
```

A `Query` must be awaited before it can be such a value: `p.id.in(await ctx.table('orders').select('customer'))`. For rows that have a
match in another query, or none, use a join with `how: 'semi'` or `'anti'`. In SQL, all kinds of subqueries work.

## Groups and windows

```ts
import { SessionContext, f, preceding } from 'datafusion-typescript';

const ctx = new SessionContext();
const runs = ctx.fromRows([{ who: 'Ada', day: 1, km: 5 }, { who: 'Ada', day: 2, km: 8 }, { who: 'Bo', day: 1, km: 3 }, { who: 'Ada', day: 3, km: 2 }]);
console.log(await runs.aggregate('who', (r) => ({ km: f.sum(r.km), long: f.count().filter(r.km.gt(4)), days: f.arrayAgg(r.day).orderBy(r.day) })).sort('who').first()); // { who: 'Ada', km: 15, long: 2, days: [ 1, 2, 3 ] }

// One row for all: group by nothing.
console.log(await runs.aggregate([], (r) => ({ people: f.countDistinct(r.who), longest: f.max(r.km) })).first()); // { people: 2, longest: 8 }

// Over a window every row stays.
const window = await runs.select((r) => ({
  who: r.who,
  day: r.day,
  both: f.sum(r.km).over({ partitionBy: [r.who], orderBy: [r.day], rows: [preceding(1), 0] }),
  before: f.lag(r.km).over({ partitionBy: [r.who], orderBy: [r.day] }),
})).sort('who', 'day').toRows();
console.log(window[1]); // { who: 'Ada', day: 2, both: 13, before: 5 }

// The first row for each value: here, everybody's longest run.
console.log(await runs.distinctOn(['who'], (r) => [r.who, r.km.desc()]).toColumns()); // { who: [ 'Ada', 'Bo' ], day: [ 2, 1 ], km: [ 8, 3 ] }
```

## Numbers

By default, the values determine each column's type. Whole numbers infer `Int64`, and fractions infer
`Float64`. Give a schema for empty inputs or when later rows could contain fractions.

```ts
import { DataType, SessionContext, f, notNull } from 'datafusion-typescript';

const ctx = new SessionContext();
const one = ctx.fromRows([{ a: 7, b: 2 }]);
// div is JavaScript's /, intDiv is the / of SQL.
console.log(await one.select((r) => ({ div: r.a.div(r.b), intDiv: r.a.intDiv(r.b) })).first()); // { div: 3.5, intDiv: 3 }
console.log(await ctx.sql('SELECT 7 / 2 AS x, 7 / 2.0 AS y').first()); // { x: 3, y: 3.5 }

// Decimals are exact, so they are text. The type Decimal marks them: they can be computed with, other text cannot. A value with more
// digits after the point than its type has is rounded.
const bills = ctx.fromRows([{ due: '0.10' }, { due: '0.20' }], { due: notNull(DataType.Decimal128(10, 2)) });
console.log(await bills.aggregate([], (b) => ({ total: f.sum(b.due) })).first()); // { total: '0.30' }
console.log(await bills.aggregate([], (b) => ({ total: f.sum(b.due) })).first({ decimals: 'number' })); // { total: 0.3 }

// Integers beyond 2 ** 53 are never rounded.
const big = ctx.sql<{ x: number }>('SELECT 9007199254740993 AS x');
console.log(await big.toRows().catch((e: Error) => e.message.includes("integers: 'bigint'"))); // true
console.log(await big.toRows({ integers: 'bigint' })); // [ { x: 9007199254740993n } ]
```

Use `bigint` for exact integer inputs beyond JavaScript’s safe range. Each field, including map keys and values,
gets the first type that fits all its integers in order of `Int64`, `UInt64` and `Decimal256(76, 0)`.
The decimal form reads back as text by default, so TypeScript gives inferred `bigint` fields the type
`number | Decimal`. Arithmetic with a `bigint` operand can also produce a decimal when the integer types
have different signs or the operand exceeds 64 bits. An explicit integer schema accepts safe whole numbers and `bigint` values in the range
of its type. For example, `{ id: notNull(DataType.Int64) }` gives `id` the default result type `number`.

## Dates and times

A `Date` is a point in time. As a value it is a timestamp in UTC, and it can be compared with columns of any time zone.
Timestamps default to UTC when the time zone is unspecified. `DATE` columns are a `Date` at midnight UTC.
For dates outside the nanosecond timestamp range, use `DataType.Timestamp('Millisecond', 'UTC')`.
This covers the full range of JavaScript dates and is the default for rows.

```ts
import { DataType, SessionContext, f, interval } from 'datafusion-typescript';

const ctx = new SessionContext();
const visits = ctx.fromRows([{ at: new Date('2026-03-01T09:30:00Z') }, { at: new Date('2026-03-05T18:00:00Z') }]);
console.log(await visits.filter((v) => v.at.gtEq(new Date('2026-03-02'))).count()); // 1
console.log(await visits.select((v) => ({ day: f.dateTrunc('day', v.at), next: v.at.add(interval('1 week')) })).first({ dates: 'string' })); // { day: '2026-03-01T00:00:00Z', next: '2026-03-08T09:30:00Z' }

// Hours of the day in some place: cast to its time zone.
const paris = DataType.Timestamp('Millisecond', 'Europe/Paris');
console.log(await visits.select((v) => ({ hour: f.datePart('hour', v.at.cast(paris)) })).toColumns()); // { hour: [ 10, 19 ] }

// Times of day and spans of time have no JavaScript type, so they are text.
console.log(await visits.aggregate([], (v) => ({ span: f.max(v.at).sub(f.min(v.at)) })).first()); // { span: '4 days 8 hours 30 mins 0.000 secs' }
```

Use `{ dates: 'string' }` to preserve microseconds and nanoseconds. JavaScript `Date` stores milliseconds. SQL uses
`execution.time_zone` for `now()` and for text with an implicit time zone.

## Nulls

A comparison with null is null, and filters only keep rows for which the condition is true. Types say which columns can be null.

```ts
import { SessionContext, f } from 'datafusion-typescript';

const ctx = new SessionContext();
const people = ctx.fromRows([{ name: 'Ada', age: 36 }, { name: 'Bo', age: null }]);
console.log(await people.filter((p) => p.age.notEq(36)).count()); // 0
console.log(await people.filter((p) => p.age.isDistinctFrom(36)).count()); // 1
console.log(await people.filter((p) => p.age.isNull().or(p.age.lt(18))).toRows()); // [ { name: 'Bo', age: null } ]
console.log(await people.select((p) => ({ age: f.coalesce(p.age, 0) })).toColumns()); // { age: [ 36, 0 ] }
console.log(await people.fillNull({ age: -1 }).toColumns()); // { name: [ 'Ada', 'Bo' ], age: [ 36, -1 ] }
console.log(await people.dropNulls('age').count()); // 1
```

For empty input, sum, minimum and average return null, reflected in their `| null` types. `count` returns 0.

## Arrays, structs and maps

Objects in rows become structs and arrays become lists. Their types are known, inside too.

```ts
import { DataType, SessionContext, f } from 'datafusion-typescript';

const ctx = new SessionContext();
const carts = ctx.fromRows([
  { id: 1, tags: ['new', 'gift'], to: { city: 'Oslo', zip: '0150' }, items: [{ sku: 'a', n: 2 }, { sku: 'b', n: 1 }] },
  { id: 2, tags: [], to: { city: 'Rome', zip: '00100' }, items: [] },
]);
console.log(await carts.select((c) => ({ city: c.to.field('city'), many: f.arrayLength(c.items), first: f.arrayElement(c.tags, 1) })).toRows()); // [ { city: 'Oslo', many: 2, first: 'new' }, { city: 'Rome', many: 0, first: null } ]
console.log(await carts.filter((c) => f.arrayHas(c.tags, 'gift')).count()); // 1
console.log(await carts.select((c) => ({ loud: f.arrayTransform(c.tags, (t) => f.upper(t)) })).first()); // { loud: [ 'NEW', 'GIFT' ] }

// One row for each element. Carts without items are left out, unless keepEmpty is set.
console.log(await carts.unnest('items').select((c) => ({ id: c.id, sku: c.items.field('sku') })).toRows()); // [ { id: 1, sku: 'a' }, { id: 1, sku: 'b' } ]
console.log(await carts.unnest('items', { keepEmpty: true }).count()); // 3

// Objects and arrays of expressions make structs and lists.
console.log(await carts.select((c) => ({ place: { cart: c.id, city: c.to.field('city') }, both: [c.id, 0] })).first()); // { place: { cart: 1, city: 'Oslo' }, both: [ 1, 0 ] }

// Maps have keys that differ from row to row. They need a schema, because an object could be either.
const counts = ctx.fromRows([{ seen: new Map([['a', 1], ['b', 2]]) }], { seen: DataType.Map(DataType.Utf8, DataType.Int64) });
console.log(await counts.select((r) => ({ a: r.seen.field('a'), keys: f.mapKeys(r.seen) })).first()); // { a: 1, keys: [ 'a', 'b' ] }
```

As in SQL, the first element of an array has the number 1.

## Tables

`ctx.register` gives a name to a frame or a query, which is computed anew by each query that uses it. `CREATE TABLE` makes a table in
memory that keeps its rows and can change.

```ts
import { SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext();
await ctx.sql('CREATE TABLE log (id BIGINT, note VARCHAR)');
console.log(await ctx.fromRows([{ id: 1, note: 'one' }, { id: 2, note: 'two' }]).writeTable('log')); // 2
console.log(await ctx.sql(`UPDATE log SET note = 'zwei' WHERE id = 2`).first()); // { count: 1 }
await ctx.sql('CREATE VIEW late AS SELECT * FROM log WHERE id > 1');
console.log(await ctx.table('late').toRows()); // [ { id: 2, note: 'zwei' } ]
console.log(await ctx.tableNames()); // [ 'late', 'log' ]
```

`INSERT`, `UPDATE`, `DELETE` and `TRUNCATE` work on tables in memory. Tables of files take `INSERT`, which adds files.

## Files

```ts
import { DataType, SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext();
const events = ctx.fromRows([{ id: 1, kind: 'a', year: 2025 }, { id: 2, kind: 'b', year: 2026 }, { id: 3, kind: 'a', year: 2026 }]);

// One folder for each year. Queries that ask for one year only read its files.
await events.writeParquet('events/', { partitionBy: ['year'] });
const files = ctx.readParquet('events/', { partitionedBy: ['year'], schema: { id: DataType.Int64, kind: DataType.Utf8, year: DataType.Int32 } });
console.log(await files.filter((e) => e.year.eq(2026)).select('id').sort('id').toRows()); // [ { id: 2 }, { id: 3 } ]

// The ending of the name says how a CSV or JSON file is compressed: .gz, .zst, .bz2 or .xz.
await events.writeCsv('events.csv.gz');
console.log(await ctx.readCsv('events.csv.gz').count()); // 3

// SQL can read files by name if you allow it, which you should not if the queries come from somebody else.
const open = new SessionContext({ filesAsTables: true });
console.log(await open.sql(`SELECT max(id) AS id FROM 'events.csv.gz'`).first()); // { id: 3 }
```

- A trailing `/` or an extensionless path selects a folder. Writes create one file per partition there. A path with a file extension selects a single file.
- Reading a folder takes the files with the ending of the format. Files are looked up anew by each query.
- With a schema, columns of Parquet, JSON, Arrow and Avro files are matched by name. The reader fills
  absent columns with null and checks that every `notNull` column is present. For CSV files, match the header
  names and column order to the schema.
- Use an existing file or folder, or a pattern that matches at least one file. An empty match raises an error.
- Writing adds files to an existing folder. The writer cleans up partial output after an error.

## Files that are elsewhere

For a single Parquet object, pass a stable `{ size, readRange }` source directly to `ctx.readParquet` or
`ctx.registerParquet`. This works with OpenDAL's `openRangeSource` and `openSnapshot`. The query reads the footer
and uses its statistics to choose row groups. Adjacent column buffers share requests. The source stays open
for later queries, so keep it available until the last scan finishes.

```ts
import { SessionContext, type RangeSource } from 'datafusion-typescript';
import { MemorySink, writeParquet } from 'datafusion-typescript/files';

const ctx = new SessionContext();
const orders = ctx.fromRows([{ id: 1, city: 'Oslo' }, { id: 2, city: 'Lima' }]);
const sink = new MemorySink();
await writeParquet(sink, orders.schema, await orders.collect());
const bytes = sink.bytes();
const file: RangeSource = {
  size: bytes.length,
  readRange(offset, length) { return bytes.subarray(offset, offset + length); },
};
await ctx.registerParquet('orders', file);
console.log(await ctx.sql("SELECT id FROM orders WHERE city = 'Lima' LIMIT 1").first()); // { id: 2 }
await ctx.close();
```

Return exactly `length` immutable bytes from `offset`. Forward the optional third argument, an `AbortSignal`,
to your storage client. A range source starts with the eight-byte trailer. Set `options.metadata_size_hint`
to request a larger initial range. For bytes already in memory, pass the `Uint8Array` or `ArrayBuffer` directly.

`ctx.registerStore` says who reads and writes the files of a kind of URL. A store has four methods, and `read` is asked only for the
bytes that a query needs: for a Parquet file, its end and the columns of the query.

```ts
import { SessionContext, type FileStore } from 'datafusion-typescript';

// A bucket in memory. For a real one, list and HEAD its objects, and pass the range on: { headers: { range: `bytes=${offset}-${offset + length - 1}` } }.
const objects = new Map<string, Uint8Array>();
const about = (path: string) => ({ path, size: objects.get(path)!.length, modified: 0 });
const store: FileStore = {
  info: async (path) => (objects.has(path) ? about(path) : null),
  list: async (folder) => [...objects.keys()].filter((path) => path.startsWith(folder)).map(about),
  open: async (path) => ({ size: objects.get(path)!.length, read: async (offset, length) => objects.get(path)!.subarray(offset, offset + length) }),
  create(path) {
    const parts: Uint8Array[] = [];
    return { write: (part) => { parts.push(part); }, close: async () => { objects.set(path, Buffer.concat(parts)); } };
  },
};
const ctx = new SessionContext().registerStore('mem://bucket', store);
await ctx.fromRows([{ id: 1 }, { id: 2 }]).writeParquet('mem://bucket/2026/ids.parquet');
console.log(await ctx.readParquet('mem://bucket/2026/*.parquet').count()); // 2
```

Paths are relative to the URL prefix, for example `2026/ids.parquet`. What a store throws reaches you as it is.

## Tables made by code

`defineTable` makes a table of anything that gives rows: a web service, a queue, a log. The query tells `scan` which columns it
needs, which conditions rows must meet and how many are enough. Use that to fetch less, or ignore it.

```ts
import { DataType, SessionContext, defineTable } from 'datafusion-typescript';

const pages = [[{ id: 1, open: true }, { id: 2, open: false }], [{ id: 3, open: true }]];
const tickets = defineTable({
  schema: { id: DataType.Int64, open: DataType.Boolean },
  async *scan({ columns, where, limit, signal }) {
    console.log(columns, where, limit, signal.aborted); // [ 'id' ] [ { column: 'id', op: '>', value: 1 } ] null false
    for (const page of pages) yield await Promise.resolve(page);
  },
});
const ctx = new SessionContext();
console.log(await ctx.fromTable(tickets).filter((t) => t.id.gt(1)).select('id').toRows()); // [ { id: 2 }, { id: 3 } ]
```

The engine captures the requested fields of each row before asking for the next one. A scan can refill the same
row object, date, list, map or byte buffer on each yield. For a page of rows, keep its values stable until the scan
resumes. Arrow record batches pass through directly, so keep their buffers stable for the query.

A numeric `limit` includes any offset. The engine stops after that many rows, even partway through a page.
When a filter still needs checking, `limit` is `null` and the engine applies the filter before counting matches.

Rows move in batches of several thousand. A slow scan flushes available rows after 5 ms. Later operators such as filters
can continue to gather rows. For a continuous stream, set `unbounded: true` so every stage forwards available rows
immediately.

## Arrow

`collect` gives batches of columns, which is the fastest way to large results. `toArrow` gives bytes for other libraries.

```ts
import { SessionContext } from 'datafusion-typescript';
import { DataType, batchRows, vectorOf } from 'datafusion-typescript/arrow';

const ctx = new SessionContext();
const df = ctx.fromColumns({ x: new Float64Array([1, 2, 3]), name: ['a', 'b', 'c'] });
const [batch] = await df.filter((r) => r.x.gt(1)).collect();
console.log(batch?.numRows, batch?.column('x')?.get(0)); // 2 2
console.log(batchRows(batch!)); // [ { x: 2, name: 'b' }, { x: 3, name: 'c' } ]
console.log(vectorOf(DataType.Date32, [new Date('2026-01-02')]).get(0)); // 20455

// With apache-arrow: tableFromIPC(bytes), and ctx.fromArrow(tableToIPC(table)).
const bytes = await df.toArrow();
console.log((await ctx.fromArrow(bytes)).schema.names()); // [ 'x', 'name' ]
```

Use `arrowStream()` on a query or a frame to send Arrow IPC bytes as batches arrive. The first chunk contains
just the framed schema. Asking for the next chunk starts the scan. Each batch travels with its dictionary updates,
and a final chunk marks the end, even for an empty result. Concatenating the chunks gives the same bytes as
`toArrow()` for the same batches.

```ts
import { SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext();
const rows = ctx.sql('SELECT 1 AS id UNION ALL SELECT 2 AS id');
const copy = await ctx.fromArrow(rows.arrowStream());
console.log(await copy.count()); // 2
```

For a network response, await each write in a `for await` loop over `rows.arrowStream({ signal })`.
Breaking out of the loop closes the query. Aborting the signal also stops a pending read.

<a id="files-without-a-session"></a>

## Standalone file access

`datafusion-typescript/files` has the readers and writers by themselves. They work on batches.

```ts
import { DataType, Field, RecordBatch, Schema, batchRows, vectorOf } from 'datafusion-typescript/arrow';
import { FileSink, FileSource, openParquet, writeParquet } from 'datafusion-typescript/files';

const schema = new Schema([new Field('id', DataType.Int32), new Field('name', DataType.Utf8)]);
const batch = new RecordBatch(schema, [vectorOf(DataType.Int32, [1, 2]), vectorOf(DataType.Utf8, ['a', null])]);
await writeParquet(await FileSink.create('names.parquet'), schema, [batch]);

const file = await openParquet(await FileSource.open('names.parquet'));
console.log(file.numRows, file.metadata.rowGroups.length); // 2 1
for await (const b of file.read({ columns: [1] })) console.log(batchRows(b)); // [ { name: 'a' }, { name: null } ]
await file.close();
```

## Your own functions

A function has a name and types, and works in frames at once and in SQL once it is registered. There are six kinds:

| | called with | gives |
| --- | --- | --- |
| `udf` | the values of a row | a value |
| `asyncUdf` | the same, and is awaited | a promise of a value |
| `columnUdf` | whole columns of some thousand rows | a column |
| `udaf` | the rows of a group, one after the other | one value for the group |
| `udwf` | the rows of a window, all together | a value for each of them |
| `udtf` | constants | a table |

```ts
import { DataType, SessionContext, asyncUdf, columnUdf, defineTable, udaf, udf, udtf, udwf } from 'datafusion-typescript';

const ctx = new SessionContext();
const people = ctx.fromRows([{ id: 1, name: 'Ada Lovelace' }, { id: 2, name: null }]);
const { Float64, Int64, Utf8 } = DataType;

// Without nulls: true, a null argument gives null and the function is not called.
const initials = udf({ name: 'initials', args: [Utf8], returns: Utf8, run: (name) => name.split(' ').map((w) => w[0]).join('') });
console.log(await people.select((p) => ({ short: initials(p.name) })).toRows()); // [ { short: 'AL' }, { short: null } ]

// Calls to a service, at most 8 at a time. The signal is aborted when the query stops.
const cities = new Map([[1, 'Oslo'], [2, 'Rome']]);
const cityOf = asyncUdf({ name: 'city_of', args: [Int64], returns: Utf8, concurrency: 8, run: async (id, { signal }) => { signal.throwIfAborted(); return cities.get(id) ?? null; } });
ctx.register(cityOf).register('people', people);
console.log(await ctx.sql('SELECT id, city_of(id) AS city FROM people').toRows()); // [ { id: 1, city: 'Oslo' }, { id: 2, city: 'Rome' } ]

// Columns hold values as Arrow does: see below.
const hypot = columnUdf({ name: 'hypot', args: [Float64, Float64], returns: Float64, run([a, b], rows) {
  const x = a.data as Float64Array, y = b.data as Float64Array, out = new Float64Array(rows);
  for (let i = 0; i < rows; i++) out[i] = Math.hypot(x[i]!, y[i]!);
  return out;
} });
console.log(await ctx.fromRows([{ a: 3, b: 4 }]).select((r) => ({ c: hypot(r.a, r.b) })).first()); // { c: 5 }

// With state and merge, partitions can work at the same time.
const longest = udaf({
  name: 'longest', args: [Utf8], returns: Utf8, init: () => '', result: (best) => best,
  update: (best, s) => (s.length > best.length ? s : best), state: Utf8, merge: (a, b) => (b.length > a.length ? b : a),
});
console.log(await people.aggregate([], (p) => ({ longest: longest(p.name) })).first()); // { longest: 'Ada Lovelace' }

const rank = udwf({ name: 'from_end', args: [], returns: Int64, run: ({ rows }) => Array.from({ length: rows }, (_, i) => rows - i) });
console.log(await people.select((p) => ({ id: p.id, left: rank().over({ orderBy: [p.id] }) })).toRows()); // [ { id: 1, left: 2 }, { id: 2, left: 1 } ]

ctx.register(udtf('letters', ([text]) => defineTable({ schema: { letter: Utf8 }, *scan() { for (const letter of String(text)) yield { letter }; } })));
console.log(await ctx.sql(`SELECT letter FROM letters('abc') WHERE letter <> 'b'`).toRows()); // [ { letter: 'a' }, { letter: 'c' } ]
```

- Arguments become the declared types: `initials('Bo Li')`, whole numbers of any size where `Int32` is declared, a text for a date.
  A number too large for its type fails the query. A type that would lose something, such as `Float64` for `Int64`, needs a cast.
- **Choose how the planner schedules calls.** Use `volatility: 'volatile'` for results that may change from call to call.
  Choose `'stable'` when equal arguments produce equal results during one query. `asyncUdf` defaults to volatile. Marking a
  lookup service as stable lets filters run first and allows the planner to reuse results for equal arguments.
- `columnUdf` gets the values as they are stored, and has to look at nulls itself: `column.isNull(i)`. A decimal `2.50` is `250`, a
  date is the number of days since 1970, and 64-bit integers are numbers in a `Float64Array`, or `bigint` in an array if one of them is large.
  `vectorValues` in `datafusion-typescript/arrow` gives the values that `udf` would get.
- Queries with functions of yours run on the thread of the session, whatever `threads` says.

## Errors

All errors of the engine are a `DataFusionError` with a `code`. Errors of your own functions have the code `EXTERNAL` and your
error as `cause`; those of `scan` in `defineTable` and of file stores arrive as you threw them.

| `code` | What to check |
| --- | --- |
| `SQL_PARSE` | Check SQL syntax near the reported location. |
| `PLAN`, `SCHEMA` | Check the table, column and function names and the types of their inputs. |
| `EXECUTION`, `ARROW`, `PARQUET` | Check divisors, numeric inputs and file integrity. |
| `RESOURCES` | Review the memory budget and query nesting depth. |
| `IO` | Check the file path and read/write permissions. |
| `CANCELLED` | Check the query signal and session lifetime. |
| `EXTERNAL` | Inspect the original exception from your function. |
| `CONFIGURATION` | Check the setting name, value and store registration for the URL. |
| `NOT_IMPLEMENTED` | Choose an operation listed in the [compatibility guide](COMPATIBILITY.md). |
| `INTERNAL`, `OPTIMIZER` | Save the query, plan and inputs to help reproduce the engine error. |

```ts
import { DataFusionError, SessionContext, col } from 'datafusion-typescript';

const ctx = new SessionContext();
const code = async (q: PromiseLike<unknown>): Promise<unknown> => { try { return await q; } catch (e) { return e instanceof DataFusionError ? e.code : e; } };
console.log(await code(ctx.sql('SELEC 1').toRows())); // SQL_PARSE
console.log(await code(ctx.table('nothing').toRows())); // PLAN
console.log(await code(ctx.sql(`SELECT CAST('x' AS INT)`).toRows())); // ARROW

// Conditions made in a loop should be flat: a list instead of thousands of or().
const ids = Array.from({ length: 5000 }, (_, i) => i * 2);
console.log(await ctx.sql('SELECT value AS id FROM generate_series(1, 100)').filter(() => col<number>('id').in(ids)).count()); // 50
```

## Stopping and closing

A query stops when its loop is left, when its signal is aborted, or when the session closes. On cancellation, a query reports its
signal’s abort reason, just like `fetch`.

```ts
import { SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext();
try {
  const endless = ctx.sql('SELECT count(*) FROM generate_series(1, 1000000000000)');
  console.log(await endless.toRows({ signal: AbortSignal.timeout(50) }).catch((e: Error) => e.name)); // TimeoutError
} finally {
  await ctx.close();
}
```

`await using ctx = new SessionContext()` closes the session at the end of the block. On Node.js 22, compile this syntax
with TypeScript or a bundler first. Sessions using `threads` benefit from explicit cleanup. In-memory sessions
release their resources automatically at process exit.

Queries share the session thread with the rest of your program and yield about every 10 ms. Some operations run longer
in one piece, such as sorting millions of numbers. To use more cores and keep the main thread responsive, see
[Threads](../README.md#threads).

## Memory

By default, sorts, joins and groups work in memory. With a memory limit they can spill to temporary files. Reserve
enough memory for the rows kept in place, such as the top results of `ORDER BY … LIMIT`. The `RESOURCES` code indicates
that this working set exceeds the budget.

```ts
import { SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext({ settings: { 'runtime.memory_limit': '32M', 'execution.target_partitions': 1 } });
const hashes = ctx.sql('SELECT value, md5(value::varchar) AS hash FROM generate_series(1, 300000) ORDER BY hash');
console.log(await hashes.writeParquet('sorted.parquet')); // 300000
```

The limit covers the large allocations held by operators. Allow roughly twice that amount for the process, plus the rows
your application collects with `toRows`. Supply your own `memoryPool` to share a limit across sessions.

Temporary files are in the system's folder for them, or in `runtime.temp_directory`. They go away with the query, also when the program
ends early.

## Plans

`explain` shows what a query will do, and with `analyze` what it did: rows and time of each step, files and row groups left out. It is
the first thing to look at when a query is slow.

```ts
import { SessionContext, f } from 'datafusion-typescript';

const ctx = new SessionContext();
ctx.register('sales', ctx.fromRows([{ city: 'Oslo', price: 3 }, { city: 'Rome', price: 4 }]));
const query = await ctx.table<{ city: string; price: number }>('sales').filter((s) => s.price.gt(3)).aggregate('city', (s) => ({ most: f.max(s.price) }));
console.log((await query.explain()).split('physical_plan')[0]); // logical_plan Projection: sales.city, max(sales.price) AS most Aggregate: groupBy=[[sales.city]], aggr=[[max(sales.price)]] Filter: sales.price > Int64(3) TableScan: sales projection=[city, price]
console.log(/FilterExec.*output_rows=(\d+)/.exec(await query.explain({ analyze: true }))?.[1]); // 1
```

Plans have the names and the form of DataFusion's, so its documentation on reading them applies. `EXPLAIN` in SQL has more:
`EXPLAIN VERBOSE` shows every step of the optimizer, `EXPLAIN FORMAT TREE` draws boxes.

## Adding to the engine

`datafusion-typescript/engine` has what the engine is made of: logical plans (`plans`, `exprs`, `nodes`), operators (`ExecutionPlan`),
tables (`TableProvider`, `ListingTable`, `StreamingTable`), catalogs, functions as the engine calls them, and the SQL parser.
`ctx.state` is the inside of a session. [ARCHITECTURE.md](ARCHITECTURE.md) says how the parts work together. `ctx.registerCatalog`
takes a catalog of your own, which looks tables up when a query names them:

```ts
import { DataType, SessionContext, defineTable } from 'datafusion-typescript';
import { MemoryCatalog, type SchemaProvider } from 'datafusion-typescript/engine';

/** Has a table for every name: the letters of the name. */
const letters: SchemaProvider = {
  tableNames: () => [],
  table: async (name) => defineTable({ schema: { letter: DataType.Utf8 }, *scan() { for (const letter of name) yield { letter }; } }),
};
const catalog = new MemoryCatalog();
catalog.registerSchema('letters', letters);
const ctx = new SessionContext().registerCatalog('any', catalog);
console.log(await ctx.sql('SELECT * FROM any.letters.hi').toRows()); // [ { letter: 'h' }, { letter: 'i' } ]
```
