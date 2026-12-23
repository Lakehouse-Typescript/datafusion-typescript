# How close it is to Apache DataFusion

The yardstick is Apache DataFusion **56.0.0**: its own test suite, and its Python package run side by side with this one.

## DataFusion's test suite

DataFusion checks its SQL with `sqllogictest` files: statements with their expected rows, plans and error messages.
`npm run slt` runs the same files against this engine, unchanged. Results have to be the same text, plans the same plan.

| Records | outside `spark/`, 301 files | `spark/`, 299 files |
| --- | --- | --- |
| Rows of queries | 12,994 of 12,998 | <!-- spark --> |
| Statements | 11,119 of 11,119 | |
| `EXPLAIN` plans | 2,232 of 2,232 | |
| Errors of queries | 889 of 900 | |
| Errors of statements | 716 of 717 | |

What is left:

| Records | Why |
| --- | --- |
| 9 | Text with a wall-clock time that a zone skips or has twice. The suite was recorded with arrow 60.1, the released 56.0.0 is built with 60.2, which behaves differently. This engine does what the release does. |
| 2 | `from_unixtime` of years far outside the calendar, for the same reason. |
| 2 | `ORDER BY … LIMIT` with ties (`clickbench_extended`): other rows of the same rank. |
| 3 | Error messages that print a Rust structure (`array_transform`). |

## Differences you may notice

**Order.** Without `ORDER BY` the order of rows is not defined in either engine. Among rows that `ORDER BY` calls equal, this
engine keeps the order of the input; DataFusion does not promise one.

**Floating point.** `+ - * /`, `sum`, `avg` and `round` give the same bits. `sin`, `exp`, `ln` and the like come from JavaScript's
`Math` and differ from Rust's in the last digit for fewer than 1 in 500 arguments (`asin` of a `FLOAT`: 1 in 30). `var` and
`stddev` with `DISTINCT` can differ in the last digit, because the values are added in another order.

**Files.** A folder is listed anew for every query and its files are read in the order of their paths. A `COPY` or `INSERT`
that fails leaves no files behind. `bytes_scanned` of `EXPLAIN ANALYZE` does not count page indexes.

**`EXPLAIN ANALYZE`.** The same metrics have the same names. Times differ, of course; memory metrics are computed from the same
rules and mostly agree, but not to the byte. The `agg_expr_*_internal_*_time` metrics are missing.

**Settings.** All settings exist with the same names, defaults and checks. `execution.sort_in_place_threshold_bytes` and
settings about Tokio's threads have no effect.

**`SHOW FUNCTIONS`** lists the same functions with descriptions in other words.

**Spark functions** (`functions: 'spark'`): `weekday` of a day outside the calendar of chrono is NULL and not 0, `collect_set`
may give its values in another order.

## Not there

- Parquet: LZO compression, writing `INT96`, intervals with nanoseconds, unions, and content-defined chunking.
- Substrait plans, and the `datafusion-ffi` and protobuf formats, which are about other programs built on the Rust libraries.
- Object stores: there is a store for local files and an interface for your own, but none for S3, Azure or Google Cloud.

## More than the original

- Typed frames, SQL templates with parameters, and functions and tables written in TypeScript.
- Choices for how values become JavaScript, such as `toRows({ integers: 'bigint' })`.
- A `code` on every error next to DataFusion's message, and a signal to stop any query.
- Encrypted Parquet files also with `AES_GCM_CTR_V1`.
