# DataFusion TypeScript — SQL and typed DataFrames for Node.js

Query Parquet, CSV, JSON, Arrow and Avro files with SQL or typed DataFrames. This independent TypeScript port of [Apache DataFusion](https://datafusion.apache.org) streams results and spills to disk under a memory budget.

Node.js 22.18+ · [`datafusion-typescript` on npm](https://www.npmjs.com/package/datafusion-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/datafusion-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/datafusion-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

```sh
npm install datafusion-typescript
```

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

TypeScript checks column names and comparisons at compile time. The SQL query binds `city` as a parameter. Use [the guide](docs/GUIDE.md) to try joins, file scans and custom expressions.

<details>
<summary>More runnable examples for files, DataFrames, Arrow and worker threads</summary>

### Files

Run in a fresh directory with a `data` subdirectory. The example writes Parquet and CSV files there.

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

### Your own functions and tables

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
