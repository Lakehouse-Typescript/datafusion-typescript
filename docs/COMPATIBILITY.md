# Apache DataFusion compatibility

The yardstick is Apache DataFusion **56.0.0**: its own test suite, and its Python package run side by side with this one.

## DataFusion's test suite

DataFusion checks its SQL with `sqllogictest` files: statements with their expected rows, plans and error messages.
`npm run slt` runs the same files against this engine, unchanged. Results have to be the same text, plans the same plan.

| Records | outside `spark/`, 301 files | `spark/`, 245 files |
| --- | --- | --- |
| Rows of queries | 12,994 of 12,998 | 2,443 of 2,443 |
| Statements | 11,119 of 11,119 | 114 of 114 |
| `EXPLAIN` plans | 2,232 of 2,232 | 2 of 2 |
| Errors of queries | 891 of 900 | 82 of 82 |
| Errors of statements | 716 of 717 | 74 of 74 |

With everything on worker threads (`DATAFUSION_TEST_THREADS=2 npm run slt`), rows and errors are the same. 4 plans differ: tables
that workers fill take another number of bytes, which plans show and which can swap the sides of a join.

Across the 546 files, 30,667 of 30,681 records match the recorded output. The other 14 match the released
DataFusion 56.0.0 Python package when rows tied on every sort key are compared as a group.

| Records | Why |
| --- | --- |
| 9 | Text with a wall-clock time that a zone skips or has twice. The suite was recorded with arrow 60.1, the released 56.0.0 is built with 60.2, which behaves differently. This engine does what the release does. |
| 2 | `from_unixtime` of years far outside the calendar, for the same reason. |
| 2 | `ORDER BY … LIMIT` with ties (`clickbench_extended`): the same rows in a different order within each tie. |
| 1 | A cast of text to `Duration`, which arrow 60.1 refuses. The release allows it, and so does this engine. |

### Running the suite locally

Use an Apache DataFusion 56.0.0 checkout with its test data submodules. Generate the TPC-H tables at scale 0.1
once, then point the runner at the suite. Set `DATAFUSION_SLT` to an absolute path.

```sh
export DATAFUSION_SLT=/path/to/datafusion/datafusion/sqllogictest
uvx tpchgen-cli tbl -s 0.1 --output-dir "$DATAFUSION_SLT/test_files/tpch/data"
npm run slt -- --limit 600 --out differences.txt --summary results.json
```

The runner compares each record with its recorded output and returns exit code 1 for any differences.
To focus on a single file, pass its name as a pattern, for example `npm run slt -- array_transform.slt`.

## Other checks

| What | How | Result |
| --- | --- | --- |
| SQLite's own tests, which DataFusion runs as its extended suite | 189 of the 595 files, 1.8 million queries | rows of all queries the same |
| TPC-DS, 103 statements | random data, four sets, 1 to 4 partitions; rows and plans | rows of all the same, the text of all plans the same |
| Join Order Benchmark, 113 queries with up to 17 tables | random data, 1 and 4 partitions; rows and plans | rows of all the same; plans the same but for the order of cast columns under a join, which is random in DataFusion |
| Random queries, expressions, files and changes to tables | `test/fuzz`, against the Python package | what differed is fixed or listed below |

"Rows the same" allows for another order where the query leaves it open, and compares floating point numbers to 9 digits.

## Query behavior in TypeScript

**Order.** Use `ORDER BY` for a defined order in either engine. This implementation preserves input order for ties. Add
a unique tie-breaker for consistent results across engines.

**Matching duplicates.** `INTERSECT ALL` and `EXCEPT ALL` pair each copy of a row with one copy from the
other input. The DataFrame methods `intersect` and `except` use the same rule with `{ all: true }`.
With three copies on the left and two on the right, the intersection contains two copies and the
difference contains one. Nulls in corresponding columns match. Apache DataFusion 56.0.0 checks
whether a match exists, giving three copies and zero copies for this example.
With the DuckDB SQL dialect, set operations use a common output type before matching rows.
For example, comparing the integer `1` with the text `'01'` uses text and keeps the two values distinct.
The default dialect uses DataFusion's equality rules and returns columns from the left input.

**Outer joins.** In `a FULL JOIN b USING (id)`, the unqualified `id` takes the first available value from
`a.id` and `b.id`. This keeps right-only IDs separate in `GROUP BY id`. A right join uses `b.id`, and
`SELECT *` places each shared key at its first position. The same rules apply to `NATURAL` joins.
DataFusion 56.0.0 uses the left input for an unqualified full join key. Select `a.id` for that behavior
or `COALESCE(a.id, b.id)` for a merged key in both engines.

**Bounded integer windows.** For scores `120, 125, 127, NULL, NULL` sorted ascending with nulls last,
`RANGE BETWEEN CURRENT ROW AND 10 FOLLOWING` counts `3, 2, 1, 2, 2` for both Int8 and Int64 keys.
The numeric range stops at the last numeric key, and the two nulls form a peer group. Apache DataFusion
56.0.0 counts `5, 4, 3, 2, 2` for Int8 when the offset overflows. Cast the scores to BIGINT in that
engine to get the same result for this example.

**Distinct pairs in a window.** Pass one expression to `COUNT(DISTINCT ...)` in each frame. Use
`COUNT(DISTINCT struct(k, v)) OVER (ORDER BY id ROWS 2 PRECEDING)` to count unique pairs across the
current and previous two rows. The struct keeps both fields in the comparison, including null fields.
For multiple arguments, TypeScript reports the same unsupported-call error across frame types.
DataFusion 56.0.0 counts only the first argument in a sliding frame.

**Expressions that always fail**, such as `CAST('x' AS INT)`, fail a query only if a row gets to them. DataFusion sometimes computes them for
a batch without rows too, for example above a join that finds nothing, or while it plans an `EXECUTE`, and then the query fails there.

**`min` and `max` of lists of structs or maps** compare their contents here. For portable moving-window queries, project
a scalar sort key first. The reference engine may report an internal error or retain the first value in the window for
these nested types.

**`date_trunc` of a column without a type**, such as `last_value(NULL)`, is null here, as it is for a plain `NULL` in both engines. DataFusion fails
once the column has rows.

**Dictionaries with small keys.** `Dictionary(Int8, …)` can hold any number of different values while a query runs. DataFusion fails once
there are more than its keys can count, 128 for `Int8`. Here, only writing them as Arrow data does.

**Floating point.** `+ - * /` and `round` give the same bits on one partition. Floating-point `sum` and `avg`
keep the low bits of each contribution across batches, partitions and spills, then round the final result.
For example, `sum` of `1e16, 1.0, -1e16` returns `1`. Apache DataFusion can round intermediate totals
according to batch boundaries and input order. NaN is one value here and sorts last. On x86 processors, DataFusion's arithmetic makes
negative NaNs, which sort first. `sin`, `exp`, `ln` and the like come from JavaScript's
`Math` and differ from Rust's in the last digit for fewer than 1 in 500 arguments (`asin` of a `FLOAT`: 1 in 30). `var` and
`stddev` with `DISTINCT` can differ in the last digit, because the values are added in another order.
Sliding variance, standard deviation, covariance, correlation and regression combine summaries of the
current frame. Results recover as soon as an outlier, infinity or NaN leaves the frame. Paired statistics
use rows where both inputs are present. The order of operations can affect the last few digits.

**Files.** Each query lists the folder afresh and reads files in path order. A `COPY` or `INSERT` cleans up partial
files on error. `EXPLAIN ANALYZE` excludes page indexes from `bytes_scanned`. Parquet lists `RLE` for every column,
following Arrow 60.1 and the suite’s file sizes. Arrow 60.2, bundled with DataFusion 56.0.0, omits `RLE` for required
columns, saving one byte per such column.

**UTF-8 text.** Both engines read Parquet bytes directly with `binary_as_string`. JavaScript replaces malformed UTF-8
sequences with `\ufffd`, so distinct byte sequences can produce identical strings. Read binary columns as bytes when you
need the exact original values.

**Time zones** come from the ICU data of Node, and in DataFusion from tables in the program. They can differ where the rules changed
lately, and for the future where changes are only predicted, as in Morocco.

**`EXPLAIN ANALYZE`.** The same metrics have the same names. Times differ, of course; memory metrics are computed from the same
rules and mostly agree, but not to the byte. Plans with several partitions can swap the sides of a join, as tables in memory have
other sizes in bytes. The `agg_expr_*_internal_*_time` metrics are missing.

**Files that name their compression.** `orders.csv.gz` is read and written as gzip without an option. DataFusion needs
`OPTIONS ('format.compression' 'gzip')`, except in `SELECT … FROM 'orders.csv.gz'`.

**Command line.** The exit code is 1 if a statement of a file or of standard input failed. `datafusion-cli` gives 0.

**Nesting.** SQL can be nested as deeply as in DataFusion. Where that has no limit, as in a sum of thousands of numbers, a query that
is too deep for the stack is an error with the code `RESOURCES`, while DataFusion can end the process.

**Settings.** All settings exist with the same names, defaults and checks. `execution.sort_in_place_threshold_bytes` and
settings about Tokio's threads have no effect.

**`SHOW FUNCTIONS`** lists the same functions with descriptions in other words.

**Spark functions** (`functions: 'spark'`): `weekday` of a day outside the calendar of chrono is NULL and not 0, `collect_set`
may give its values in another order.

## Storage and query interfaces

- Query local files directly. For S3, Azure, or Google Cloud, supply your own object store through the storage interface.
- Use Parquet files with compatible encodings. Convert LZO compression, nanosecond intervals and unions before use. For writes, choose a timestamp type in place of `INT96` and use standard chunking.
- Use SQL or the DataFrame API to express a query. For Substrait plans, `datafusion-ffi` or protobuf exchange, use the Rust integration tools.

## TypeScript features

- Typed frames, SQL templates with parameters, and functions and tables written in TypeScript.
- Choices for how values become JavaScript, such as `toRows({ integers: 'bigint' })`.
- A `code` on every error next to DataFusion's message, and a signal to stop any query.
- Encrypted Parquet files also with `AES_GCM_CTR_V1`.
