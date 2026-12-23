# Guide

What there is to know beyond the [README](../README.md). All examples run as they are; comments show what they print.

[Queries](#queries) · [Names](#names) · [Values in SQL](#values-in-sql) · [Numbers](#numbers) · [Dates and times](#dates-and-times) ·
[Nulls](#nulls) · [Joins](#joins) · [Groups and windows](#groups-and-windows) · [Files](#files) ·
[Tables made by code](#tables-made-by-code) · [Errors](#errors) · [Stopping and closing](#stopping-and-closing) ·
[Memory](#memory) · [Arrow](#arrow)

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

## Names

SQL reads names without quotes in lower case, as PostgreSQL does. The methods of frames take names as they are.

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

## Values in SQL

Never paste values into the text of a query. In a template they become parameters; otherwise use `$1` or `$name`. An array can
stand for the list after `IN`.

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

## Numbers

Rows without a schema get their types from the values: `Int64` if all numbers in a column are whole, `Float64` otherwise. If
later rows could have fractions, or there may be no rows, give a schema.

```ts
import { DataType, SessionContext, f, notNull } from 'datafusion-typescript';

const ctx = new SessionContext();
const one = ctx.fromRows([{ a: 7, b: 2 }]);
// div is JavaScript's /, intDiv is the / of SQL.
console.log(await one.select((r) => ({ div: r.a.div(r.b), intDiv: r.a.intDiv(r.b) })).first()); // { div: 3.5, intDiv: 3 }
console.log(await ctx.sql('SELECT 7 / 2 AS x, 7 / 2.0 AS y').first()); // { x: 3, y: 3.5 }

// Decimals are exact, so they are text. The type Decimal marks them: they can be computed with, other text cannot.
const bills = ctx.fromRows([{ due: '0.10' }, { due: '0.20' }], { due: notNull(DataType.Decimal128(10, 2)) });
console.log(await bills.aggregate([], (b) => ({ total: f.sum(b.due) })).first()); // { total: '0.30' }
console.log(await bills.aggregate([], (b) => ({ total: f.sum(b.due) })).first({ decimals: 'number' })); // { total: 0.3 }

// Integers beyond 2 ** 53 are never rounded.
const big = ctx.sql<{ x: number }>('SELECT 9007199254740993 AS x');
console.log(await big.toRows().catch((e: Error) => e.message.includes("integers: 'bigint'"))); // true
console.log(await big.toRows({ integers: 'bigint' })); // [ { x: 9007199254740993n } ]
```

## Dates and times

A `Date` is a point in time. As a value it is a timestamp in UTC, and it can be compared with columns of any time zone.
Timestamps without a time zone are read as UTC. `DATE` columns are a `Date` at midnight UTC.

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

`{ dates: 'string' }` keeps microseconds and nanoseconds, which a `Date` does not have. The setting `execution.time_zone` is the
one that SQL uses for `now()` and for text without a time zone.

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

A sum, a minimum or an average of no values is null, which is why their types have `| null`; `count` is 0.

## Joins

`on` takes the name of a column that both sides have, several names, or a condition. A column named in `on` is in the result once.
If other names are on both sides, `suffix` is added to those of the right side. `how` is `'inner'`, `'left'`, `'right'`, `'full'`,
`'semi'` (rows with a match) or `'anti'` (rows without one).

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

- A path that ends with `/`, or has no ending, is a folder: writing gives one file for each partition. Another path is one file.
- Reading a folder takes the files with the ending of the format. Files are looked up anew by each query.
- With a schema, columns of Parquet, JSON, Arrow and Avro files are matched by name. Columns that a file lacks are null, or an
  error if they are `notNull`. CSV files are matched **by position**: the names in their first line are not compared.
- Writing adds files to a folder that has some already. A write that fails leaves none.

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

Rows go on in batches of some thousand. If they come slowly, a scan passes them on after 5 ms, but later steps such as filters
still gather more. For a source that never ends, set `unbounded: true`: then every step passes on what it has.

## Errors

All errors of the engine are a `DataFusionError` with a `code`. Errors of your own functions have the code `EXTERNAL` and your
error as `cause`; those of `scan` in `defineTable` and of file stores arrive as you threw them.

| `code` | |
| --- | --- |
| `SQL_PARSE` | the text is no SQL |
| `PLAN`, `SCHEMA` | the query makes no sense: a table, column or function is missing, or types do not fit |
| `EXECUTION`, `ARROW`, `PARQUET` | a value or a file is wrong: a division by zero, a text that is no number, a damaged file |
| `RESOURCES` | the memory limit is too small, or a query is nested too deeply |
| `IO` | a file cannot be read or written |
| `CANCELLED` | the session was closed |
| `EXTERNAL` | a function of yours failed |
| `NOT_IMPLEMENTED`, `CONFIGURATION`, `INTERNAL`, `OPTIMIZER`, `SUBSTRAIT` | not supported, a wrong setting, or a bug |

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

A query stops when its loop is left, when its signal is aborted, or when the session closes. An aborted query fails with the
reason of the signal, as `fetch` does.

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

`await using ctx = new SessionContext()` closes the session at the end of the block. Node.js 22 can only run that when TypeScript
or a bundler has compiled it. A session holds nothing but memory unless it has `threads`, so programs that end need not close it.

Queries share the thread with the rest of your program and give way about every 10 ms, so a server stays responsive. To use more
cores, see [Threads](../README.md#threads).

## Memory

Without a limit, sorts, joins and groups keep what they need in memory. With one, they move data to temporary files. What cannot
be moved, such as the best rows of `ORDER BY … LIMIT`, must fit, or the query fails with the code `RESOURCES`.

```ts
import { SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext({ settings: { 'runtime.memory_limit': '32M', 'execution.target_partitions': 1 } });
const hashes = ctx.sql('SELECT value, md5(value::varchar) AS hash FROM generate_series(1, 300000) ORDER BY hash');
console.log(await hashes.writeParquet('sorted.parquet')); // 300000
```

The limit covers the large pieces that operators hold, not every small object: leave the process about twice as much. Rows that
you collect with `toRows` are yours and are not counted. A `memoryPool` of your own can share one limit between sessions.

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
