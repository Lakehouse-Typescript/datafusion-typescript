# How the engine is put together

`datafusion-typescript` follows Apache DataFusion 56.0.0 closely: same SQL dialect, types, coercion rules, function
names, column names, plan text and error text. When a behaviour is in doubt, DataFusion's source and its `sqllogictest`
suite decide.

| Directory | What is in it |
| --- | --- |
| `src/util` | Errors, number and decimal formatting, dates and time zones, compression, loop specialisation, WebAssembly loops |
| `src/arrow` | Arrow types, `Vector`/`Scalar`/`RecordBatch`, and what works on them: cast, arithmetic, compare, sort, hash tables for keys, display |
| `src/functions` | Scalar, higher-order, aggregate, window and table functions, plus signatures and argument coercion |
| `src/sql` | Lexer, parser (AST) and the planner from SQL to logical plans |
| `src/logical` | Expressions, schemas with table qualifiers, logical plans, type inference |
| `src/optimizer` | Rules on logical plans |
| `src/physical` | From logical to physical plans, physical expressions, orderings and partitionings, rules on physical plans, plan text |
| `src/exec` | The operators: scans, joins, aggregates, sorts, windows, spilling, writing files. `src/exec/parallel` runs them in worker threads |
| `src/datasource` | Readers and writers for CSV, JSON, Parquet, Arrow and Avro, and stores |
| `src/catalog`, `src/session` | Catalogs, listing and memory tables, `information_schema`, settings, the engine that takes a statement to its result |
| `src/api` | What users see: `SessionContext`, `DataFrame`, typed expressions, conversion of rows, functions and tables in TypeScript |
| `src/cli` | The command line |

The package has four entries: `src/index.ts` (the API), `src/arrow/index.ts`, `src/files.ts` and `src/engine.ts`.

## From a query to rows

1. `src/sql/parser.ts` makes an AST, `src/sql/planner-*.ts` turns it into a logical plan with checked types. Frames of the API build
   the same logical plans.
2. The rules in `src/optimizer` rewrite the logical plan.
3. `src/physical/planner.ts` chooses operators, and the rules in `src/physical/rules` add exchanges and sorts where an operator
   needs them, push limits and filters into scans, and so on. The order of the rules is DataFusion's, which is why the plans are, too.
4. `plan.execute(partition, ctx)` gives an async generator of `RecordBatch`es. Plans never change: what an operator learns while
   it runs is in the `TaskContext`, and `ctx.shared(plan, make, key)` holds what its partitions share. Whoever stops reading
   ends the generators, and with them files, memory and temporary folders.

## Conventions

- No runtime dependencies. Node >= 22.18 runs the `.ts` sources directly, so only erasable syntax is allowed: no enums,
  namespaces or parameter properties. Import with the `.ts` extension and use `import type` for types.
- Strict TypeScript; no `any` in the source.
- Errors are `DataFusionError`s made by the helpers in `src/util/errors.ts`, worded exactly like DataFusion's.
- Code ported from Apache DataFusion or arrow-rs says so in a comment at the top of the file.

## Vectors

A `Vector` is one immutable column. How values are stored depends on the type (`storageOf(type)`):

| Types | `data` |
| --- | --- |
| Int8..Int32, UInt8..UInt32, Date32, Time32, Float32/64 | the matching typed array |
| Float16 | `Float32Array` holding rounded values |
| Boolean | `Uint8Array`, one byte per value |
| Int64, UInt64, Date64, Time64, Timestamp, Duration, Decimal* (unscaled) | "wide": `Float64Array` while every value is an exact integer below 2^53, otherwise `BigInt64Array`, `BigUint64Array` or `bigint[]` |
| strings | `string[]` |
| binary | `Uint8Array[]` |
| Interval | `IntervalValue[]` (months, days, nanos; DayTime milliseconds are kept in nanos) |
| lists and maps | `offsets` (n + 1 entries, not necessarily starting at 0) and one child |
| structs | one child per field |
| Dictionary, RunEndEncoded | `codes` into `dict` |

`validity` is one byte per slot (1 = valid) or null when nothing is null. **Any** column, whatever its type, may be stored
as `codes` + `dict` to save work: call `plain()` before touching `data`, or use `get(i)`, which looks through everything.

`get(i)` returns a `Raw`: `null`, `boolean`, `number`, `string`, `Uint8Array`, `IntervalValue`, a child `Vector` for lists
and maps (a map's elements are key/value structs), an array of field values for structs, a `UnionValue`. Wide values are a
`number` when safe and a `bigint` otherwise, always normalised with `norm()`, so equal values are `===`.

Build columns with `Vector.from(type, raws)` or `new Vector(type, length, data, validity)`; `Vector.list`, `Vector.struct`.

A `Datum` is a `Vector` or a `Scalar` that stands for every row.

## Memory limits and spilling

`datafusion.runtime.memory_limit` limits what the operators of a session's queries keep (`src/exec/memory.ts`). Sizes are those of
Arrow's layout (`src/arrow/size.ts`), so that a limit has the same effect as in DataFusion; JavaScript needs somewhat more.

- `ctx.reserve(name, canSpill)` gives a `MemoryReservation`. `tryGrow(bytes)` returns false when there is no more memory;
  `mustGrow(bytes)` throws "Resources exhausted"; `shrink`, `free` and `close` give memory back. The end of the query closes all.
  Check `limited` before working out sizes: without a limit nothing can fail.
- `batchBytes(columns)` counts data like `get_record_batch_memory_size`, `batchSize(columns)` includes the array structs like
  `get_array_memory_size`, and `sliceBytes(column)` is the size of the values alone, like `get_slice_memory_size`.
- `ctx.spiller(plan, schema, partition)` gives a `Spiller` (`src/exec/spill.ts`) that counts `spill_count`, `spilled_bytes` and
  `spilled_rows` for `EXPLAIN ANALYZE`. `write(batches, what)` makes one `SpillFile`; `start(what)` gives a writer with
  `append`, `finish` and `abort`. A file has `read()`, `consume()` (deletes it afterwards) and `largestBatch`.
- `mergeSpills(files, keys, ctx, …)` (`src/exec/merge-spills.ts`) merges sorted files, in several rounds if there is not enough
  memory to read all of them at once.
- Files are Arrow streams in one folder per query, which is deleted when the query ends, fails or is abandoned.
- `state.pool` can be set to a pool that several sessions share.

## Speed

- Operators work on batches of 8192 rows. Loops over typed arrays that see many array types are specialised with `perKey` or
  `compile` (`src/util/specialize.ts`), with a slower way for programs that forbid generated code.
- Dictionaries are kept as long as possible. Numbers and texts of Parquet files stay `codes` + `dict`; filters, casts, hash tables
  and joins then work once per dictionary entry and look up the rest. `src/datasource/parquet/pool.ts` gives columns of
  plain texts a dictionary while they are read. Such a dictionary gets longer from batch to batch: all its versions have the
  same `series`, which is what to compare (`seriesOf`), not the vector.
- `KeyTable` (`src/arrow/intern.ts`) numbers distinct keys, `JoinTable` (`src/exec/join-table.ts`) finds the rows of a key. Both use
  open addressing in typed arrays, with everything that a look-up needs in one place of 16 bytes.
- A few loops over bytes are WebAssembly: Snappy, bit-packed runs, 64-bit integers, and the table of the text pool. Their source is
  `wasm/kernels.ts` (AssemblyScript); `npm run wasm` compiles it into `src/util/wasm-code.ts`, and a test checks that the two
  belong together. Without WebAssembly the same loops run in JavaScript. All kernels of `src/util/kernels.ts` share one memory:
  nothing may be awaited between writing to it and reading the result.
