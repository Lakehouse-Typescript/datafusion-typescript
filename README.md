# DataFusion TypeScript - Query Parquet and Arrow with SQL and DataFrames

Query Parquet, CSV, JSON, Arrow and Avro files with SQL or typed DataFrames in Node.js. This independent TypeScript port of [Apache DataFusion](https://datafusion.apache.org) streams results as they’re ready. With a memory limit set, sorts, joins and aggregations can use temporary files.

Node.js 22.18+ · [`datafusion-typescript` on npm](https://www.npmjs.com/package/datafusion-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/datafusion-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/datafusion-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Use the same three orders for two reports. Group sales by city with a DataFrame, then calculate a running total for Paris with SQL.

```sh
npm install datafusion-typescript
```

Save this as `orders.mts` and run `node orders.mts`.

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

The Paris totals differ because the two reports use different filters.

- The DataFrame keeps orders above `10`. That leaves `20.5` for Paris and `12` for Oslo.
- The SQL query includes both Paris orders. The `7.25` order takes the running total from `20.5` to `27.75`.

TypeScript checks column names and comparisons at compile time. The SQL query binds `city` as a parameter. [The guide](docs/GUIDE.md) walks through joins, file scans and custom expressions.

<details>
<summary>More runnable examples for files, DataFrames, Arrow and worker threads</summary>

### Files

Start in a fresh directory and create a `data` folder. The query writes 1,000 rows to Parquet, copies the rows with IDs 1–100 to CSV and counts three distinct names.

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

### DataFrames

Join people to their scores, total the points for each person and rank them within each team. The left join keeps Bo in the result with zero points.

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

### Stream rows

Read rows until the sum passes one million, then stop the query. The second query counts rows with a 60-second timeout.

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

### Values

Round two prices to two decimal places and read them back from Arrow as exact decimal strings.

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

`fromArrow` accepts bytes, async chunks and seekable `ByteSource` inputs.
Use `await ctx.fromArrow(source, { columns: ['city', 'amount'] })` to load fields by exact name in that order.
A seekable IPC file lets the reader skip large unselected columns. The caller owns the source and can close it after the call.
For a network feed, IPC streams decode as batches arrive. Chunked IPC files buffer through the footer.

### Your own functions and tables

Register a function for initials, an aggregate for multiplication and a table that supplies its rows from code.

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

### Settings, memory and errors

Set a time zone and memory budget. Try a misspelled column to see how the `SCHEMA` diagnostic suggests the correct name.

```ts
import { DataFusionError, SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext({ settings: { 'execution.time_zone': 'Europe/Paris', 'runtime.memory_limit': '256M' } });
try {
  await ctx.sql('SELECT nme FROM (SELECT 1 AS name)').toRows();
} catch (e) {
  if (!(e instanceof DataFusionError)) throw e;
  console.log(e.code); // SCHEMA
  console.log(e.message); // The diagnostic suggests the available field, name.
}
```

### Threads

Use four workers to count the 100 pairs in a cross join. Call `ctx.close()` to release the workers.

```ts
import { SessionContext } from 'datafusion-typescript';

const ctx = new SessionContext({ threads: 4 }); // or 'auto', for one per core
const row = await ctx.sql<{ n: number }>('SELECT count(*) AS n FROM generate_series(1, 10) a, generate_series(1, 10) b').first();
console.log(row?.n); // 100
await ctx.close();
```

</details>

[SQL types and performance](https://github.com/Lakehouse-Typescript/datafusion-typescript/blob/main/GUIDE.md) · [API](docs/API.md) · [Compatibility](docs/COMPATIBILITY.md) · [Benchmarks](docs/BENCHMARKS.md) · [Third-party licenses](THIRD_PARTY_LICENSES.md)

This project is independent of the Apache Software Foundation. See the notices for Apache DataFusion, Apache Arrow Rust and sqlparser-rs.

## Command line

Run `npx datafusion --help` to see available options. Run `npx datafusion --version` to check the installed version.

Try `npx datafusion -q --format json -c "SELECT 42 AS answer"` for a one-row JSON result. To compare two execution engines, run the [same query plan in Velox and DataFusion](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/portable-orders.md).

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/quickstart.mts). The running total for Paris reaches `27.75`.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `datafusion`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `datafusion` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/datafusion" --version
```
