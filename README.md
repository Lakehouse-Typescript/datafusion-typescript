# DataFusion TypeScript — SQL and typed DataFrames

Query Parquet, CSV, JSON, Arrow, and Avro data in Node.js with SQL and typed DataFrames. This TypeScript port of [Apache DataFusion](https://datafusion.apache.org) 56 reads and writes all five formats, streams results, and spills to disk under a memory budget. It uses zero runtime dependencies.

[Quick start](#quick-start) · [DataFrames](#dataframes) · [Features](https://github.com/Lakehouse-Typescript/datafusion-typescript/blob/main/FEATURES.md) · [Guide](docs/GUIDE.md) · [API](docs/API.md) · [Benchmarks](docs/BENCHMARKS.md)

```sh
npm install datafusion-typescript
```

Needs Node.js 22.18 or newer. The package has ES modules and type definitions.

## Quick start

Save the example as `orders.mts` and run `node orders.mts`. The DataFrame
keeps orders above 10, giving Paris 20.50 and Oslo 12. The SQL query uses
all Paris orders, so the running total advances from 20.50 to 27.75.

```ts
import { SessionContext, f } from 'datafusion-typescript';

const ctx = new SessionContext();
const orders = ctx.fromRows([
  { id: 1, city: 'Paris', price: 20.5, day: new Date('2026-01-05') },
  { id: 2, city: 'Oslo', price: 12, day: new Date('2026-01-06') },
  { id: 3, city: 'Paris', price: 7.25, day: new Date('2026-02-01') },
]);

const sales = await orders
  .filter((o) => o.price.gt(10))
  .aggregate(['city'], (o) => ({ total: f.sum(o.price), orders: f.count() }))
  .sort((s) => s.total.desc())
  .toRows();
// sales: { city: string; total: number | null; orders: number }[]
console.log(sales);

// Query the original rows with a bound city parameter.
ctx.register('orders', orders);
const city = 'Paris';
await ctx.sql`SELECT day, sum(price) OVER (ORDER BY day) AS so_far FROM orders WHERE city = ${city}`.show();
```

TypeScript checks column names and comparisons at compile time. Try `o.price.gt(10)` for a numeric filter. The [guide](docs/GUIDE.md) covers names,
numbers, dates, nulls, joins, files and errors.

## Files

Run the next example from a fresh directory with a `data` subdirectory
(`mkdir data`). It writes 1,000 rows to Parquet and exports the first 100 IDs
to CSV. The final query finds three distinct names in that smaller file.

```ts
import { DataType, SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext();
await ctx.sql(`COPY (SELECT value AS id, concat('user ', value % 3) AS name FROM generate_series(1, 1000)) TO 'data/events.parquet'`);

// Types are found in the file. A schema gives rows a TypeScript type too.
const events = ctx.readParquet('data/events.parquet', { schema: { id: DataType.Int64, name: DataType.Utf8 } });
await events.filter((e) => e.id.ltEq(100)).writeCsv('data/first.csv');

await ctx.registerCsv('first', 'data/first.csv');
console.log(await ctx.sql('SELECT count(DISTINCT name) AS names FROM first').first()); // { names: 3 }
```

With `new SessionContext({ filesAsTables: true })`, queries can name files directly: `SELECT * FROM 'data/events.parquet'`.

`readParquet`, `readCsv`, `readJson`, `readArrow` and `readAvro` take a file, a folder, a pattern such as `logs/*.csv`, or a
list of these; compressed files and Hive folders (`year=2026/month=1/…`) work as well. In SQL, `CREATE EXTERNAL TABLE`,
`COPY … TO` and `INSERT INTO` do the same. To read remote files such as S3 objects, register your own store
with `ctx.registerStore('s3://bucket', store)`.

Parquet files can be encrypted, whole or column by column. The options have DataFusion's names:
`OPTIONS ('format.crypto.file_encryption.footer_key_as_hex' '…')`, and `file_decryption` to read them.

## DataFrames

```ts
import { SessionContext, f, when } from 'datafusion-typescript';

const ctx = new SessionContext();
const people = ctx.fromRows([{ id: 1, name: 'Ada', team: 'red' }, { id: 2, name: 'Bo', team: 'blue' }, { id: 3, name: 'Cy', team: 'red' }]);
const scores = ctx.fromRows([{ id: 1, points: 10 }, { id: 1, points: 4 }, { id: 3, points: 7 }]);

const table = people
  .join(scores, { on: 'id', how: 'left' })
  .aggregate(['team', 'name'], (r) => ({ points: f.coalesce(f.sum(r.points), 0) }))
  .select((r) => ({
    team: r.team,
    name: f.upper(r.name),
    level: when(r.points.gtEq(10), 'high').otherwise('low'),
    place: f.rowNumber().over({ partitionBy: [r.team], orderBy: [r.points.desc()] }),
  }))
  .sort('team', 'place');
console.log(await table.toText());
```

Each DataFrame is an immutable query description. `ctx.sql`, `ctx.table` and `ctx.readCsv` have the same methods, so steps can follow at
once: `ctx.readCsv<Order>('orders.csv').filter((o) => o.price.gt(5)).toRows()`. The query runs when you ask for rows: `toRows`, `toColumns`, `first`, `count`,
`collect` (Arrow batches), `toArrow` (bytes that `apache-arrow`, Polars, pandas or DuckDB can read) or a loop:

```ts
import { SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext();
let sum = 0;
for await (const { value } of ctx.sql<{ value: number }>('SELECT value FROM generate_series(1, 1000000000)')) {
  sum += value;
  if (sum > 1e6) break; // stops the query
}
console.log(sum);

// Every method that runs a query takes a signal.
const count = await ctx.sql('SELECT * FROM generate_series(1, 100000)').count({ signal: AbortSignal.timeout(60_000) });
console.log(count);
```

### Value aggregates

- `f.argMin(value, key)` and `f.argMax(value, key)` return the value at the smallest or largest key.
  Both skip pairs containing a null. The first row wins a tie. Use `.orderBy(...)` to choose a tie-breaker,
  as in `f.argMax(o.city, o.price).orderBy(o.city.asc())`. SQL uses `arg_max(city, price ORDER BY city)`.
- `f.mode(value)` returns the most frequent non-null value and chooses the smallest value on ties.
  SQL uses `mode(value)`. Exact counts retain group values, so memory use grows with input size.
- `f.variance(value)` computes sample variance, also available as `variance(value)` and `var_samp(value)` in SQL.

## Values

| SQL type | JavaScript |
| --- | --- |
| all integers | `number`; with `{ integers: 'bigint' }`, those of 64 bits are `bigint` |
| `FLOAT`, `DOUBLE` | `number` |
| `DECIMAL` | exact text such as `'12.50'`; other choices with `{ decimals: … }` |
| `VARCHAR`, `BYTEA`, `BOOLEAN` | `string`, `Uint8Array`, `boolean` |
| `DATE`, `TIMESTAMP` | `Date`; exact text with `{ dates: 'string' }` |
| `TIME`, `INTERVAL` | text such as `'12:30:00'` and `'1 days'` |
| arrays, structs, maps | arrays, objects, `Map` |

Use `{ integers: 'bigint' }` to preserve the full 64-bit integer range. The default reader checks that each integer fits
a safe JavaScript `number`. Whole numbers in input rows become 64-bit integers and dates represent points in time.
SQL integer division gives `7 / 2 = 3`. The DataFrame expression `a.div(b)` uses JavaScript division.

### Exchange exact amounts with Arrow

An explicit decimal schema applies the same rounding to typed and ordinary arrays. This example writes Arrow IPC
bytes that another session or a DuckDB connection can read. Run it with the same Node.js setup as the quick start.

```ts
import { DataType, SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext();
const prices = ctx.fromColumns(
  { amount: Float64Array.of(1.005, 2.675) },
  { amount: DataType.Decimal128(12, 2) },
);
const ipc = await prices.toArrow();
const copy = await ctx.fromArrow(ipc);
console.log(await copy.toColumns()); // { amount: ['1.01', '2.68'] }
await ctx.close();
```

For in-memory exchange, pass a numeric `RecordBatch` directly to consumers
that read `schema.fields`, `numRows` and `getChildAt(index)`. The accessor
returns the existing vector, including its nulls, or `null` for an index
outside the schema. For example, `new DMatrix(batch)` in XGBoost reads the
selected vectors directly.

## Your own functions and tables

```ts
import { DataType, SessionContext, defineTable, udaf, udf } from 'datafusion-typescript';

const ctx = new SessionContext();
const initials = udf({ name: 'initials', args: [DataType.Utf8], returns: DataType.Utf8, run: (s) => s.split(' ').map((w) => w[0]).join('') });
const product = udaf({ name: 'product', args: [DataType.Float64], returns: DataType.Float64, init: () => 1, update: (p, x) => p * x, result: (p) => p });
ctx.register(initials).register(product);

// A table whose rows come from code, such as pages of a web service.
ctx.register('people', defineTable({
  schema: { name: DataType.Utf8, factor: DataType.Float64 },
  *scan() { yield { name: 'Ada Lovelace', factor: 2 }; yield { name: 'Alan Turing', factor: 3 }; },
}));
console.log(await ctx.sql('SELECT product(factor) AS p, min(initials(name)) AS first FROM people').first()); // { p: 6, first: 'AL' }
```

There are also functions that are awaited (`asyncUdf`), functions of whole columns (`columnUdf`), window functions (`udwf`) and
table functions (`udtf`).

## Settings, memory and errors

```ts
import { DataFusionError, SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext({ settings: { 'execution.time_zone': 'Europe/Paris', 'runtime.memory_limit': '256M' } });
try {
  await ctx.sql('SELECT nme FROM (SELECT 1 AS name)').toRows();
} catch (e) {
  if (!(e instanceof DataFusionError)) throw e;
  console.log(e.code); // SCHEMA
  console.log(e.message); // Schema error: No field named nme. Did you mean 'name'? …
}
```

Settings have DataFusion's names. In SQL they begin with `datafusion.`: `SET datafusion.execution.time_zone = 'UTC'`. Sorts, joins and
aggregates that need more than the limit move data to temporary files. Every error of the engine has a `code`.

Use `await ctx.close()` to stop a session’s queries. With `await using ctx = new SessionContext()`, cleanup happens
at block exit. Compile that syntax with TypeScript before running it on Node.js 22.

`new SessionContext({ functions: 'spark' })` adds functions that behave as in Apache Spark. They are strict about types: `date_add` takes
an `INT`, so write `date_add(day, 3::int)`.

## Threads

```ts
import { SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext({ threads: 4 }); // or 'auto', for one per core
const row = await ctx.sql<{ n: number }>('SELECT count(*) AS n FROM generate_series(1, 10) a, generate_series(1, 10) b').first();
console.log(row?.n); // 100
await ctx.close();
```

Queries normally run on the thread that asks for them, and let other work in between. With `threads`, large queries over files
run in worker threads, which all sessions share. Small queries, and those that call functions written in TypeScript, stay on the
thread of the session. It also reads the tables that are in memory or written in TypeScript, while workers may do the rest of the
query. Workers start with the first large query and stop when the last threaded session closes.
The process can exit while workers are idle.

## Command line

```sh
npx datafusion -c "SELECT city, count(*) FROM 'orders.csv' GROUP BY city"
npx datafusion            # a prompt with history and completion
npx datafusion --help
```

The installed command is `datafusion`. Its aliases are `datafusion-ts` and
`datafusion-typescript`. It supports the options and commands of `datafusion-cli`.

## More

- The [guide](docs/GUIDE.md) explains how things fit together, and the [API reference](docs/API.md) lists every method, function,
  option and setting.
- `datafusion-typescript/arrow` has columns, types, casts and other functions on Arrow data, and Arrow's file format.
- `datafusion-typescript/files` reads and writes Parquet, CSV, JSON, Avro and Arrow files directly.
- `datafusion-typescript/engine` has plans, operators and catalogs for those who extend the engine.
- [How close it is to the original](docs/COMPATIBILITY.md), [how fast it is](docs/BENCHMARKS.md), and
  [how it is put together](docs/ARCHITECTURE.md).
- To compare random queries with the Python package `datafusion` 56 (and `pyarrow`), in a checkout of the repository:
  `DATAFUSION_PYTHON=/path/to/python SEEDS=1-1000 node --test test/fuzz/queries.test.ts`.

## Handle errors

Import `DataFusionError` and `isDataFusionError` from `datafusion-typescript`
or `datafusion-typescript/errors`. Use `isDataFusionError(error, 'PLAN')` to
narrow a caught value and its `code` in TypeScript. The guard checks the error
class and the exact code.

## Compare an in-memory sort with a spill

Run the same ordering under a small memory budget. The fixtures compare rows
across merge passes and check temporary file cleanup after cancellation and
early close.

```sh
npm ci
node --experimental-strip-types --test test/exec/sort-spill.test.ts
```

## License

Apache License 2.0. This is a port of parts of Apache DataFusion, Apache Arrow Rust and sqlparser-rs; see `NOTICE` and
`THIRD_PARTY_LICENSES.md`. This project is independent of The Apache Software Foundation.
