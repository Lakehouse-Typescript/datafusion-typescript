# DataFusion files, types and performance

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI quick reference](README.md#command-line) · [Features](FEATURES.md)

[DataFrames](#dataframes) · [SQL values](#values) · [CLI](#command-line) · [Threads](#threads)

## Files

With `new SessionContext({ filesAsTables: true })`, queries can name files directly: `SELECT * FROM 'data/events.parquet'`.

`readParquet`, `readCsv`, `readJson`, `readArrow` and `readAvro` take a file, a folder, a pattern such as `logs/*.csv`, or a
list of these; compressed files and Hive folders (`year=2026/month=1/…`) work as well. In SQL, `CREATE EXTERNAL TABLE`,
`COPY … TO` and `INSERT INTO` do the same. To read remote files such as S3 objects, register your own store
with `ctx.registerStore('s3://bucket', store)`.

Parquet files can be encrypted, whole or column by column. The options have DataFusion's names:
`OPTIONS ('format.crypto.file_encryption.footer_key_as_hex' '…')`, and `file_decryption` to read them.

## DataFrames

Each DataFrame is an immutable query description. `ctx.sql`, `ctx.table` and `ctx.readCsv` have the same methods, so steps can follow at
once: `ctx.readCsv<Order>('orders.csv').filter((o) => o.price.gt(5)).toRows()`. The query runs when you ask for rows: `toRows`, `toColumns`, `first`, `count`,
`collect` (Arrow batches), `toArrow` (bytes that `apache-arrow`, Polars, pandas or DuckDB can read) or an asynchronous loop.

### Value aggregates

- Floating-point `sum` and `avg` keep small contributions through grouping, partition merges and disk spills.
  For example, `SELECT sum(x), avg(x) FROM (VALUES (1e16), (1.0), (-1e16)) t(x)` returns
  `1` and `0.3333333333333333`. Window functions use the same arithmetic.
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

An explicit decimal schema applies the same rounding to typed and ordinary arrays. The [decimal example](README.md#values) writes Arrow IPC bytes that another session or a DuckDB connection can read.

For in-memory exchange, pass a numeric `RecordBatch` directly to consumers
that read `schema.fields`, `numRows` and `getChildAt(index)`. The accessor
returns the existing vector, including its nulls, or `null` for an index
outside the schema. For example, `new DMatrix(batch)` in XGBoost reads the
selected vectors directly.

## Your own functions and tables

Register custom scalars with `udf`, aggregates with `udaf` and tables with `defineTable`. The engine also supports functions that are awaited (`asyncUdf`), functions of whole columns (`columnUdf`), window functions (`udwf`) and
table functions (`udtf`).

## Settings, memory and errors

Settings have DataFusion's names. In SQL they begin with `datafusion.`: `SET datafusion.execution.time_zone = 'UTC'`. Sorts, joins and
aggregates that need more than the limit move data to temporary files. Every error of the engine has a `code`.

Use `await ctx.close()` to stop a session’s queries. With `await using ctx = new SessionContext()`, cleanup happens
at block exit. Compile that syntax with TypeScript before running it on Node.js 22.

`new SessionContext({ functions: 'spark' })` adds functions that behave as in Apache Spark. They are strict about types: `date_add` takes
an `INT`, so write `date_add(day, 3::int)`.

## Threads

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

## API and compatibility

- The [guide](docs/GUIDE.md) explains how things fit together, and the [API reference](docs/API.md) lists every method, function,
  option and setting.
- `datafusion-typescript/arrow` has columns, types, casts and other functions on Arrow data, and Arrow's file format.
- `datafusion-typescript/files` reads and writes Parquet, CSV, JSON, Avro and Arrow files directly.
  Use `writeJson(path, { rejectNonFinite: true })` or pass the same option to
  `JsonWriter` to report NaN and infinities with the column name and row in
  the current batch. The default writes these values as JSON `null`.
- `datafusion-typescript/engine` has plans, operators and catalogs for those who extend the engine.
- [Compatibility](docs/COMPATIBILITY.md) · [Benchmarks](docs/BENCHMARKS.md) · [Architecture](docs/ARCHITECTURE.md).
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
