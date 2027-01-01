# API reference

<!-- Edit the comments in src, then run scripts/reference.ts to refresh this page. -->

Everything here has types and the same comments in your editor. For how things fit together, read the [guide](GUIDE.md).

[SessionContext](#sessioncontext) · [DataFrame and Query](#dataframe-and-query) · [Expressions](#expressions) ·
[Functions](#functions) · [Your own functions and tables](#your-own-functions-and-tables) · [Options](#options) ·
[Settings](#settings) · [/arrow](#datafusion-typescriptarrow) · [/files](#datafusion-typescriptfiles) · [/engine](#datafusion-typescriptengine)

## SessionContext

`new SessionContext(options)` starts a session. The options:

- **`settings`** Settings by name, as SET takes them: `{ 'execution.time_zone': 'Europe/Paris' }`.
- **`functions`** Whose functions SQL finds. `spark` adds those that behave as in Apache Spark, in place of others of the same name.
- **`filesAsTables`** Lets queries read files by name: `SELECT * FROM 'orders.parquet'`. Leave it off when others write the queries.
- **`memoryPool`** Memory for queries, to share a limit between sessions. The setting `runtime.memory_limit` limits one session.
- **`threads`** How many worker threads run queries; `'auto'` takes one per core. With 1, the default, everything runs on the thread of the session. Small queries and those with functions of your own run there in any case. The setting `execution.target_partitions` is the same number unless it is given.

- **`ctx.state`** What the session consists of, for extensions of the engine.

### SQL

- **`ctx.sql(text, parameters?)`** Runs a statement: ``ctx.sql`SELECT * FROM orders WHERE city = ${city}` `` or `ctx.sql('SELECT * FROM orders WHERE city = $1', [city])`. Both forms bind values as data and keep them separate from the SQL text. A query runs when its rows are asked for. Statements that change something, such as CREATE TABLE, INSERT or SET, run at once. SQL reads unquoted names in lower case. Use `"customerId"` to preserve capitals. Pass an array for a list, as in ``ctx.sql`SELECT * FROM orders WHERE city IN (${cities})` ``.
- **`ctx.script(text)`** Runs statements separated by `;` one after the other, and gives the result of the last.

### Tables

- **`ctx.table(name)`** A table by its name in SQL: `ctx.table('orders')`, `ctx.table('sales.orders')`.
- **`ctx.register(name, table)`** Gives a name in SQL to a table or a query, or makes a function known: `ctx.register('paid', orders.filter((o) => o.paid))`, `ctx.register(initials)`. It replaces what had the name before.
- **`ctx.deregister(name)`** Removes a table or view. Returns whether there was one.
- **`ctx.tableNames(schema?)`** Names of the tables and views in a schema, or in the default one.
- **`ctx.registerCatalog(name, catalog)`** Adds a catalog, which has schemas with tables: `SELECT * FROM catalog.schema.table`.
- **`ctx.registerStore(url, store)`** Says where files of URLs that start with, for example, `s3://bucket` are.

### Rows from JavaScript

- **`ctx.fromRows(rows, schema)`** Creates a table from row objects. For empty input or columns that may be entirely null, supply a schema as in `ctx.fromRows(rows, { id: DataType.Int64, note: DataType.Utf8 })`. By default, the values determine the columns and types. Numeric columns use `Int64` for whole numbers and `Float64` when any value has a fraction. Dates become UTC timestamps.
- **`ctx.fromColumns(columns, schema)`** A table of columns, which can be typed arrays: `ctx.fromColumns({ x: new Float64Array(1000) })`.
- **`ctx.fromTable(table)`** A table of your own as a query: `ctx.fromTable(defineTable({ … }))`. To give it a name in SQL, use `register`.
- **`ctx.fromBatches(batches, schema?)`** Builds a table from Arrow batches with a shared schema. Supply the schema explicitly for an empty batch list.
- **`ctx.fromArrow(data, options?)`** Reads an Arrow IPC file or stream. Seekable sources stay open for the caller.

### Files

- **`ctx.readCsv(paths, options)`** Reads CSV files: a file, a folder, a pattern such as `logs/*.csv`, or a list of these. Columns and types are found in the files, or given by `schema`.
- **`ctx.readJson(paths, options)`** Reads JSON files that have one object in each line, or one array of objects with `{ layout: 'array' }`.
- **`ctx.readParquet(input, options)`** Reads Parquet paths, bytes or a random-access source. Keep the source open until the last query finishes.
- **`ctx.readArrow(paths, options)`** Reads files in Arrow's own format, also called Feather.
- **`ctx.readAvro(paths, options)`** Reads Avro files.
- **`ctx.registerCsv(name, paths, options)`** Makes CSV files a table with a name in SQL. The options are those of `readCsv`.
- **`ctx.registerJson(name, paths, options)`** Makes JSON files a table with a name in SQL. The options are those of `readJson`.
- **`ctx.registerParquet(name, input, options)`** Makes Parquet files a table with a name in SQL.
- **`ctx.registerArrow(name, paths, options)`** Makes Arrow files a table with a name in SQL.
- **`ctx.registerAvro(name, paths, options)`** Makes Avro files a table with a name in SQL.

### Settings

- **`ctx.get(setting)`** Returns the setting as text, or null for an unset value.
- **`ctx.set(setting, value)`** Changes a setting: `ctx.set('execution.time_zone', 'Asia/Tokyo')`.

### End

- **`ctx.close()`** Stops active queries and closes the session to new queries. `await using` calls it at the end of the block.

## DataFrame and Query

A `Query` is a `DataFrame` whose table has to be looked up first. It has the methods that make other frames and those that run it.
Await it for the `DataFrame`.

- **`df.plan`** The query as a logical plan, before optimization.
- **`df.schema`** Names and Arrow types of the columns.
- **`df.columns`** Names of the columns.

### Rows and columns

- **`df.select(columns, ...names)`** Chooses columns by name, or computes new ones: `select('id', 'name')` or `select((o) => ({ id: o.id, total: o.price.mul(o.quantity) }))`. A list of expressions works too, and names columns as SQL does.
- **`df.withColumns(selection)`** Adds columns, or replaces those of the same name.
- **`df.drop(...names)`** Leaves out columns: `drop('note', 'draft')`.
- **`df.rename(names)`** Gives columns new names: `rename({ old: 'new' })`.
- **`df.filter(condition)`** Keeps the rows for which a condition is true: `filter((o) => o.price.gt(10))`.
- **`df.unnest(names, options)`** Produces one row per array element. Set `keepEmpty` to retain rows with empty or null arrays.
- **`df.fillNull(values)`** Replaces nulls: `fillNull({ city: 'unknown' })`.
- **`df.dropNulls(...names)`** Keeps rows with a value in every selected column. By default, it checks all columns.

### Order and number of rows

- **`df.sort(...args)`** Sorts by columns, smallest first, or by any keys: `sort((o) => [o.total.desc(), o.name])`.
- **`df.limit(count, offset?)`** The first `count` rows, after leaving out `offset`.
- **`df.distinct()`** Returns each distinct row once.
- **`df.distinctOn(on, sort?)`** The first row for each value of the given columns, in the order of `sort`.

### Groups

- **`df.aggregate(by, measures)`** One row for each group: `aggregate('city', (o) => ({ sales: f.sum(o.price), orders: f.count() }))`, or `aggregate(['city', 'day'], …)`. Groups can be computed too, `(o) => ({ month: f.dateTrunc('month', o.day) })`. An empty list makes one group of all rows.

### More than one query

- **`df.join(right, options)`** Combines rows of two queries: `orders.join(customers, { on: 'customerId' })`, or with a condition `orders.join(customers, { on: (o, c) => o.customer.eq(c.id), how: 'left' })`.
- **`df.crossJoin(right, ...options)`** Every row of this query with every row of another. `suffix` is the ending for the names of right columns that this query has too.
- **`df.joinAsOf(right, options)`** The closest earlier row of another query for each row, for example the last known price at the time of an order: `orders.joinAsOf(prices, { on: ['item'], match: (o, p) => o.time.gtEq(p.time) })`. Keeps every left row and fills unmatched right columns with nulls.
- **`df.union(other)`** The rows of both queries. Columns are matched by position; if both have the same names, these must be in the same order.
- **`df.unionDistinct(other)`** The rows of both queries, equal ones once.
- **`df.unionByName(other)`** Combines rows by column name. A column unique to one query gets nulls for rows from the other query.
- **`df.intersect(other, options)`** Returns each shared row once. With `all`, each copy matches one copy in the other query.
- **`df.except(other, options)`** Returns distinct rows exclusive to this query. Use `all` to subtract matching occurrences and keep remaining duplicates.

### Details

- **`df.alias(name)`** Gives the query a name that columns can be qualified with: `df.alias('o')` makes `col('o.id')` possible.
- **`df.expr(sql)`** Reads an expression in SQL that uses columns of this query: `df.filter(df.expr('price * 2 > 100'))`. Use trusted SQL text and bind external values separately.
- **`df.pipe(change)`** Changes the query with a function of your own, so that steps can be shared: `orders.pipe(onlyPaid)`.

### Running

- **`df.batches(options?)`** Runs the query and gives its rows in Arrow batches, as they are computed. Leaving the loop stops the query.
- **`df.rows(options?)`** Runs the query and gives its rows one by one, as they are computed. Leaving the loop stops the query.
- **`df.toRows(options?)`** Runs the query and gives all rows.
- **`df.first(options?)`** Returns the first row, or undefined for an empty result.
- **`df.toColumns(options?)`** Runs the query and gives the values of every column.
- **`df.collect(options?)`** Runs the query and gives all rows in Arrow batches.
- **`df.arrowStream(options?)`** Gives Arrow IPC stream bytes. The schema comes first, then each batch with its dictionaries, then the end marker. Leaving the loop stops the query.
- **`df.toArrow(options?)`** Runs the query and gives the rows in Arrow's own format, for other programs and libraries: a stream, or a file with `{ format: 'file' }`.
- **`df.count(options?)`** Runs the query and gives the number of rows.
- **`df.toText(limit?, options?)`** Runs the query and gives the first rows as a table of text.
- **`df.show(limit?, options?)`** Runs the query and prints the first rows, and says so if there are more.
- **`df.cache(options?)`** Runs the query and keeps the rows in memory for queries that build on the result.
- **`df.describe(options?)`** Counts values and nulls in every column, including booleans. Adds the minimum and maximum for non-boolean columns and the mean, standard deviation and median for numeric columns.
- **`df.explain(options?)`** Text of the logical and the physical plan. With `analyze`, the query runs and the plan shows what every step did.
- **`df.optimizedPlan()`** The logical plan after optimization.
- **`df.physicalPlan()`** The operators the query would run as.

### Writing

- **`df.writeParquet(path, options?)`** Writes the rows to Parquet files and gives their number. A path with an ending, such as `out.parquet`, is one file; others are folders.
- **`df.writeCsv(path, options?)`** Writes the rows to CSV files and gives their number.
- **`df.writeJson(path, options?)`** Writes the rows to files with one JSON object in each line and gives their number.
- **`df.writeArrow(path, options?)`** Writes the rows to Arrow files and gives their number.
- **`df.writeTable(name, options?)`** Adds the rows to a table and gives their number. Columns are matched by position. `overwrite` replaces what the table has.
- **`df.toString()`** The query as it stands.

## Expressions

What callbacks such as `(o) => o.price.gt(5)` get and return.

- **`preceding(distance)`** So far before the current row: `preceding(2)`, or `preceding('1 day')` for a frame over dates.
- **`following(distance)`** So far after the current row.
- **`col(name, table?)`** Select a column by its case-sensitive name, as in `col('price')` or `col('price', 'orders')`. For `col('orders.id')`, the lookup checks the full name first, then tries column `id` in table `orders`. DataFrame callbacks give you typed columns, as in `df.filter((r) => r.price.gt(5))`.
- **`lit(value, type)`** Use a constant to start an expression or choose its type. Most expressions also accept plain values directly.
- **`interval(text)`** A span of time, such as `interval('1 month 2 days')`. Add it to a date or timestamp.
- **`when(condition, value)`** `when(o.age.lt(18), 'child').otherwise('adult')`
- **`and(...conditions)`** All of these conditions, for a list that is made at run time: `and(o.paid, city === undefined ? undefined : o.city.eq(city))`. Skips `undefined` conditions. An empty list gives true.
- **`or(...conditions)`** At least one of these conditions: `or(...words.map((w) => o.note.like(`%${w}%`)))`. Skips `undefined` conditions. An empty list gives false.
- **`exists(query)`** Whether a query has any rows.
- **`scalarSubquery(query)`** Returns the value of a single-row, single-column query, or null for an empty result.

- **`e.node`** The expression in terms of a logical plan.
- **`e.as(name)`** Names the column.

### Comparisons

- **`e.eq(other)`** `=`. The result is null when either side is null; see `isNotDistinctFrom`.
- **`e.notEq(other)`** `<>`
- **`e.lt(other)`** `<`
- **`e.ltEq(other)`** `<=`
- **`e.gt(other)`** `>`
- **`e.gtEq(other)`** `>=`
- **`e.isDistinctFrom(other)`** Tests for different values. Two nulls compare equal. The result is always a boolean.
- **`e.isNotDistinctFrom(other)`** Tests for equal values, treating two nulls as equal. The result is always a boolean.
- **`e.between(low, high)`** From `low` to `high`, both included.
- **`e.notBetween(low, high)`** Less than `low` or more than `high`.
- **`e.in(values)`** Tests for membership in a list or a single-column query.
- **`e.notIn(values)`** SQL `NOT IN`. Returns false for a match. An unmatched value gives null when the list includes null, or true otherwise.
- **`e.isNull()`** Tests for null directly. `eq(null)` evaluates to SQL unknown.
- **`e.isNotNull()`** True for any value but null.
- **`e.isTrue()`** True for true, false for false and null.
- **`e.isFalse()`** True for false, false for true and null.

### Logic

- **`e.and(other)`** Combines both conditions with SQL `AND`. JavaScript evaluates `a && b` to the expression object `b`.
- **`e.or(other)`** Accepts either condition or both with SQL `OR`. JavaScript evaluates `a || b` to the expression object `a`.
- **`e.not()`** True for false, false for true, null for null.

### Arithmetic

- **`e.add(other)`** `+`. Dates take `interval('1 day')`. Whole numbers wrap at the end of their range, as in DataFusion.
- **`e.sub(other)`** `-`. The difference of two dates is a span of time.
- **`e.mul(other)`** `*`
- **`e.div(other)`** Divides as in JavaScript, so 7 divided by 2 is 3.5 even for integer columns. Decimals stay decimals. Use `intDiv` for SQL division.
- **`e.intDiv(other)`** Uses SQL `/`. Integer division truncates toward zero, so 7 divided by 2 is 3. A zero integer divisor raises an error.
- **`e.mod(other)`** Remainder of a division, with the sign of the first value.
- **`e.neg()`** The value with the other sign.
- **`e.bitAnd(other)`** `&`: the bits that both whole numbers have.
- **`e.bitOr(other)`** `|`: the bits that at least one of the whole numbers has.
- **`e.bitXor(other)`** The bits that just one of the whole numbers has.
- **`e.shiftLeft(bits)`** `<<`: moves the bits to the left, which doubles the value each time.
- **`e.shiftRight(bits)`** `>>`: moves the bits to the right, which halves the value each time.

### Text

- **`e.concat(other)`** `||`: joins texts, or arrays. Null if one of them is null; `f.concat` leaves nulls out.
- **`e.like(pattern, options?)`** `%` stands for any text and `_` for one character.
- **`e.notLike(pattern, options?)`** True where `like` is false.
- **`e.ilike(pattern, options?)`** A case-insensitive version of `like`.
- **`e.notIlike(pattern, options?)`** True where `ilike` is false.

### Types

- **`e.cast(type)`** Converts to another type and reports conversion errors to the caller. Use `tryCast` for a null fallback.
- **`e.tryCast(type)`** Converts to another type with a null fallback for conversion errors.
- **`e.field(name)`** A member of a struct, or the value for a key of a map.

### Order

- **`e.asc(options)`** Smallest first.
- **`e.desc(options)`** Largest first.

### Aggregates and windows

- **`e.distinct()`** Lets an aggregate count equal values once: `f.count(o.city).distinct()`.
- **`e.filter(condition)`** Aggregates matching rows, as in `f.sum(o.price).filter(o.paid)`.
- **`e.orderBy(...keys)`** Order in which an aggregate such as `f.arrayAgg` or `f.firstValue` sees the rows.
- **`e.ignoreNulls()`** Skips nulls in functions such as `f.lag` and `f.firstValue`.
- **`e.over(options?)`** Computes one result per row using its window of rows.
- **`e.pipe(change)`** Changes the expression with a function of your own, for example `price.pipe(withTax)`.
- **`e.toString()`** How plans print the expression.

## Functions

All are in `f`: `import { f } from 'datafusion-typescript'`. SQL has them under their names with underscores, `f.dateTrunc` is
`date_trunc`, and the comments in your editor say more about each. `new SessionContext({ functions: 'spark' })` adds those of Apache
Spark to SQL.

### Functions of one row

- **`f.abs(value)`** Returns the absolute value of a number.
- **`f.acos(value)`** Returns the arc cosine or inverse cosine of a number.
- **`f.acosh(value)`** Returns the area hyperbolic cosine or inverse hyperbolic cosine of a number.
- **`f.arrayAdd(array, other)`** Returns the element-wise sum of two numeric arrays of equal length, computed as `array1[i] + array2[i]` per position. NULL is propagated per element: if either input element at position `i` is NULL, the corresponding output element is NULL (positions are preserved). Returns NULL if either entire input array is NULL. Errors if the per-row lengths differ. Returns an empty array if both inputs are empty.
- **`f.arrayAnyValue(array)`** Returns the first non-null element in the array. Returns NULL if the array is empty or NULL.
- **`f.arrayAppend(array, element)`** Appends an element to the end of an array.
- **`f.arrayAvg(array)`** Returns the arithmetic mean (sum divided by count) of the elements of the input array. NULL elements are skipped (per SQL aggregate convention) and excluded from the count. Returns NULL if the input row is NULL, every element is NULL, or the array is empty.
- **`f.arrayCompact(array)`** Removes null values from the array.
- **`f.arrayConcat(...arrays)`** Concatenates arrays.
- **`f.arrayDims(array)`** Returns an array of the array's dimensions.
- **`f.arrayDistance(array, other)`** Returns the Euclidean distance between two one-dimensional input arrays of equal length.
- **`f.arrayDistinct(array)`** Returns distinct values from the array after removing duplicates, in the order they first appear.
- **`f.arrayElement(array, index)`** Extracts the element with the index n from the array.
- **`f.arrayExcept(array, other)`** Returns an array of the elements that appear in the first array but not in the second.
- **`f.arrayHas(array, element)`** Returns true if the array contains the element.
- **`f.arrayHasAll(array, other)`** Returns true if all elements of sub_array exist in array.
- **`f.arrayHasAny(array, other)`** Returns true if the arrays have any elements in common.
- **`f.arrayIntersect(array, other)`** Returns an array of elements in the intersection of array1 and array2.
- **`f.arrayLength(array, dimension?)`** Returns the length of the array dimension.
- **`f.arrayMax(array)`** Returns the maximum value in the array.
- **`f.arrayMin(array)`** Returns the minimum value in the array.
- **`f.arrayNdims(array)`** Returns the number of dimensions of the array.
- **`f.arrayNormalize(array)`** Returns the L2-normalized vector for the input numeric array, computed as `array[i] / sqrt(sum(array[i]^2))` per element. Returns NULL if the input is NULL, contains NULL elements, or has zero magnitude (all elements are zero). Returns an empty array for an empty input array.
- **`f.arrayPopBack(array)`** Returns the array without the last element.
- **`f.arrayPopFront(array)`** Returns the array without the first element.
- **`f.arrayPosition(array, element, index?)`** Returns the position of the first occurrence of the specified element in the array, or NULL if not found. Comparisons are done using `IS DISTINCT FROM` semantics, so NULL is considered to match NULL.
- **`f.arrayPositions(array, element)`** Searches for an element in the array, returns all occurrences.
- **`f.arrayPrepend(element, array)`** Prepends an element to the beginning of an array.
- **`f.arrayProduct(array)`** Returns the product of the elements in the input numeric array. NULL elements inside the array are skipped (matching SQL aggregate convention). Returns NULL if the input is NULL, every element is NULL, or the array is empty. The result is always returned as `Float64`.
- **`f.arrayRemove(array, element)`** Removes the first element from the array equal to the given value. NULL elements already in the array are preserved when removing a non-NULL value. If `element` evaluates to NULL, the result is NULL rather than removing NULL entries.
- **`f.arrayRemoveAll(array, element)`** Removes all elements from the array equal to the given value. NULL elements already in the array are preserved when removing a non-NULL value. If `element` evaluates to NULL, the result is NULL rather than removing NULL entries.
- **`f.arrayRemoveN(array, element, max)`** Removes the first `max` elements from the array equal to the given value. NULL elements already in the array are preserved when removing a non-NULL value. If `element` evaluates to NULL, the result is NULL rather than removing NULL entries.
- **`f.arrayRepeat(element, count)`** Returns an array containing element `count` times.
- **`f.arrayReplace(array, from, to)`** Replaces the first occurrence of the specified element with another specified element.
- **`f.arrayReplaceAll(array, from, to)`** Replaces all occurrences of the specified element with another specified element.
- **`f.arrayReplaceN(array, from, to, max)`** Replaces the first `max` occurrences of the specified element with another specified element.
- **`f.arrayResize(array, size, value?)`** Resizes the list to contain size elements.
- **`f.arrayReverse(array)`** Returns the array with the order of the elements reversed.
- **`f.arrayScale(array, factor)`** Returns a new array with each element of the input array multiplied by a scalar value, computed as `array[i] * scalar`. Returns NULL if the input row is NULL or the scalar is NULL. If a NULL element appears in the input array at position `i`, the result element at position `i` is NULL. Returns an empty array for an empty input array.
- **`f.arraySlice(array, begin, end, stride?)`** Returns a slice of the array based on 1-indexed start and end positions.
- **`f.arraySort(array, order?, nullsOrder?)`** Sort array.
- **`f.arraySubtract(array, other)`** Returns the element-wise difference of two numeric arrays of equal length, computed as `array1[i] - array2[i]` per position. NULL is propagated per element: if either input element at position `i` is NULL, the corresponding output element is NULL (positions are preserved). Returns NULL if either entire input array is NULL. Errors if the per-row lengths differ. Returns an empty array if both inputs are empty.
- **`f.arraySum(array)`** Returns the sum of the elements of the input array, computed as `array[0] + array[1] + ...`. NULL elements are skipped (per SQL aggregate convention). Returns NULL if the input row is NULL, every element is NULL, or the array is empty.
- **`f.arrayToString(array, delimiter, nullString?)`** Converts each element to its text representation.
- **`f.arrayUnion(array, other)`** Returns an array of elements that are present in both arrays (all elements from both arrays) without duplicates.
- **`f.arraysZip(...arrays)`** Returns an array of structs created by combining the elements of each input array at the same index. If the arrays have different lengths, shorter arrays are padded with NULLs.
- **`f.arrowCast(value, type)`** Casts a value to a specific Arrow data type.
- **`f.arrowField(value)`** Returns a struct containing the Arrow field information of the expression, including name, data type, nullability, and metadata.
- **`f.arrowMetadata(value, key?)`** Returns the metadata of the input expression. If a key is provided, returns the value for that key. If no key is provided, returns a Map of all metadata.
- **`f.arrowTryCast(value, type)`** Casts a value to a specific Arrow data type, returning NULL if the cast fails.
- **`f.arrowTypeof(value)`** Returns the name of the underlying [Arrow data type](https://docs.rs/arrow/latest/arrow/datatypes/enum.DataType.html) of the expression.
- **`f.ascii(str)`** Returns the first Unicode scalar value of a string.
- **`f.asin(value)`** Returns the arc sine or inverse sine of a number.
- **`f.asinh(value)`** Returns the area hyperbolic sine or inverse hyperbolic sine of a number.
- **`f.atan(value)`** Returns the arc tangent or inverse tangent of a number.
- **`f.atan2(y, value)`** Returns the arc tangent or inverse tangent of `expression_y / expression_x`.
- **`f.atanh(value)`** Returns the area hyperbolic tangent or inverse hyperbolic tangent of a number.
- **`f.bitLength(str)`** Returns the bit length of a string.
- **`f.btrim(str, trimStr?)`** Trims the specified trim string from the start and end of a string. If no trim string is provided, all spaces are removed from the start and end of the input string.
- **`f.cardinality(array)`** Returns the total number of elements in the array.
- **`f.castToType(value, reference)`** Casts the first argument to the data type of the second argument. Only the type of the second argument is used; its value is ignored.
- **`f.cbrt(value)`** Returns the cube root of a number.
- **`f.ceil(value)`** Returns the nearest integer greater than or equal to a number.
- **`f.characterLength(str)`** Returns the number of characters in a string.
- **`f.chr(code)`** Returns a string containing the character with the specified Unicode scalar value.
- **`f.coalesce(...values)`** Returns the first non-null argument, or null when all arguments are null. Put a default value last to provide a fallback.
- **`f.concat(...values)`** Concatenates multiple strings together.
- **`f.concatWs(separator, ...values)`** Concatenates multiple strings together with a specified separator.
- **`f.contains(str, search)`** Return true if search_str is found within string (case-sensitive).
- **`f.cos(value)`** Returns the cosine of a number.
- **`f.cosh(value)`** Returns the hyperbolic cosine of a number.
- **`f.cosineDistance(array, other)`** Returns the cosine distance between two input arrays of equal length. The cosine distance is defined as 1 - cosine_similarity, i.e. `1 - dot(a,b) / (||a|| * ||b||)`. Returns NULL if either array is NULL or contains only zeros.
- **`f.cot(value)`** Returns the cotangent of a number.
- **`f.currentDate()`** Returns the current date in the session time zone. The `current_date()` return value is determined at query time and will return the same date, no matter when in the query plan the function executes.
- **`f.currentTime()`** Returns the current time in the session time zone. The `current_time()` return value is determined at query time and will return the same time, no matter when in the query plan the function executes. The session time zone can be set using the statement 'SET datafusion.execution.time_zone = desired time zone'. The time zone can be a value like +00:00, 'Europe/London' etc.
- **`f.dateBin(width, value, origin?)`** Calculates time intervals and returns the start of the interval nearest to the specified timestamp. Use `date_bin` to downsample time series data by grouping rows into time-based "bins" or "windows" and applying an aggregate or selector function to each window. For example, if you "bin" or "window" data into 15 minute intervals, an input timestamp of `2023-01-01T18:18:18Z` will be updated to the start time of the 15 minute bin it is in: `2023-01-01T18:15:00Z`. For timestamp inputs, binning beyond the supported numeric or calendar range returns an error. A NULL source or interval still produces NULL.
- **`f.datePart(part, value)`** Returns the specified part of the date as an integer.
- **`f.dateTrunc(precision, value)`** Truncates a timestamp or time value to a specified precision.
- **`f.decode(value, format)`** Decode binary data from textual representation in string.
- **`f.degrees(value)`** Converts radians to degrees.
- **`f.digest(value, algorithm)`** Computes the binary hash of an expression using the specified algorithm.
- **`f.empty(array)`** Returns true for an empty array or false for a non-empty array.
- **`f.encode(value, format)`** Encode binary data into a textual representation.
- **`f.endsWith(str, substr)`** Tests if a string ends with a substring.
- **`f.exp(value)`** Returns the base-e exponential of a number.
- **`f.factorial(value)`** Factorial of a non-negative integer. Errors if the argument is negative or the result overflows.
- **`f.fileRowIndex()`** Returns the zero-based row offset within the source file that produced the current row. The value is scoped to one file, so rows from different files in the same scan can have the same row index. Use this function in a file scan. It requires the scanner to supply the row offset. Direct evaluation outside the scan reports an error.
- **`f.findInSet(str, strlist)`** Returns a value in the range of 1 to N if the string str is in the string list strlist consisting of N substrings.
- **`f.flatten(array)`** Combines nested arrays into a single array and preserves inputs that are already flat.
- **`f.floor(value)`** Returns the nearest integer less than or equal to a number.
- **`f.fromUnixtime(seconds, timezone?)`** Converts an integer to a timestamp with second precision (`Timestamp(Second)`). The integer is interpreted as the number of seconds since the unix epoch (`1970-01-01T00:00:00Z`). If the optional `timezone` argument is omitted, the timestamp is returned in the session time zone (`datafusion.execution.time_zone`), which is unset (i.e. timezone-naive) by default.
- **`f.gcd(value, y)`** Returns the greatest common divisor of `expression_x` and `expression_y`. Returns 0 if both inputs are zero.
- **`f.generateSeries(start, stop?, step?)`** Similar to the range function, but it includes the upper bound.
- **`f.getField(value, ...path)`** Returns a field within a map or a struct with the given key. Supports nested field access by providing multiple field names. Note: most users invoke `get_field` indirectly via field access syntax such as `my_struct_col['field_name']` which results in a call to `get_field(my_struct_col, 'field_name')`. Nested access like `my_struct['a']['b']` is optimized to a single call: `get_field(my_struct, 'a', 'b')`.
- **`f.greatest(...values)`** Returns the greatest value in a list of expressions. Returns _null_ if all expressions are _null_.
- **`f.initcap(str)`** Capitalizes the first character in each word in the input string. Words are delimited by non-alphanumeric characters.
- **`f.innerProduct(array, other)`** Returns the inner product (dot product) of two input arrays of equal length, computed as `sum(array1[i] * array2[i])`. Returns NULL if either array is NULL or contains NULL elements. Returns 0.0 for two empty arrays.
- **`f.inputFileName()`** Returns the path of the input file that produced the current row. Note: file paths/URIs may be sensitive metadata depending on your environment. Use this function in a file scan. It requires the scanner to supply the file path. Direct evaluation outside the scan reports an error.
- **`f.isnan(value)`** Returns true if a given number is +NaN or -NaN otherwise returns false.
- **`f.iszero(value)`** Returns true if a given number is +0.0 or -0.0 otherwise returns false.
- **`f.lcm(value, y)`** Returns the least common multiple of `expression_x` and `expression_y`. Returns 0 if either input is zero.
- **`f.least(...values)`** Returns the smallest value in a list of expressions. Returns _null_ if all expressions are _null_.
- **`f.left(str, n)`** Returns a specified number of characters from the left side of a string.
- **`f.levenshtein(array, other)`** Returns the [`Levenshtein distance`](https://en.wikipedia.org/wiki/Levenshtein_distance) between the two given strings.
- **`f.ln(value)`** Returns the natural logarithm of a number.
- **`f.log(base, value?)`** Returns the base-x logarithm of a number. Can either provide a specified base, or if omitted then takes the base-10 of a number.
- **`f.log10(value)`** Returns the base-10 logarithm of a number.
- **`f.log2(value)`** Returns the base-2 logarithm of a number.
- **`f.lower(str)`** Converts a string to lower-case.
- **`f.lpad(str, n, padding?)`** Pads the left side of a string with another string to a specified string length.
- **`f.ltrim(str, trimStr?)`** Trims the specified trim string from the beginning of a string. If no trim string is provided, spaces are removed from the start of the input string.
- **`f.makeArray(...values)`** Returns an array using the specified input expressions.
- **`f.makeDate(year, month, day)`** Make a date from year/month/day component parts.
- **`f.makeTime(hour, minute, second)`** Make a time from hour/minute/second component parts.
- **`f.map(keys, values)`** Returns an Arrow map with the specified key-value pairs. The `make_map` function creates a map from two lists: one for keys and one for values. Each key must be unique and non-null.
- **`f.mapEntries(map)`** Returns a list of all entries in the map.
- **`f.mapExtract(map, key)`** Returns the matching value in a one-element list, or an empty list for an absent key.
- **`f.mapKeys(map)`** Returns a list of all keys in the map.
- **`f.mapValues(map)`** Returns a list of all values in the map.
- **`f.md5(value)`** Computes an MD5 128-bit checksum for a string expression.
- **`f.namedStruct(members)`** Returns an Arrow struct using the specified name and input expressions pairs.
- **`f.nanvl(value, y)`** Returns the first argument if it's not _NaN_. Returns the second argument otherwise.
- **`f.now()`** Returns the current timestamp in the system configured timezone (None by default). The `now()` return value is determined at query time and will return the same timestamp, no matter when in the query plan the function executes.
- **`f.nullif(value, other)`** Returns _null_ if _expression1_ equals _expression2_; otherwise it returns _expression1_.
- **`f.nvl(value, fallback)`** Returns the first expression and evaluates the fallback only when the first expression is null.
- **`f.nvl2(value, ifNotNull, ifNull)`** Returns the third expression for a null input and the second expression otherwise.
- **`f.octetLength(str)`** Returns the length of a string or binary in bytes.
- **`f.overlay(str, replacement, position, count?)`** Returns the string which is replaced by another string from the specified position and specified count length.
- **`f.pi()`** Returns an approximate value of π.
- **`f.power(base, exponent)`** Returns a base expression raised to the power of an exponent.
- **`f.radians(value)`** Converts degrees to radians.
- **`f.random()`** Returns a random float value in the range [0, 1). The random seed is unique to each row.
- **`f.range(start, stop?, step?)`** Builds an Arrow array from start up to, but excluding, stop. Use a positive step for ascending ranges or a negative step for descending ranges. A step of zero raises an error.
- **`f.regexpCount(str, regexp, start?, flags?)`** Returns the number of matches that a [regular expression](https://docs.rs/regex/latest/regex/#syntax) has in a string.
- **`f.regexpInstr(str, regexp, start?, n?, flags?, subexpr?)`** Returns the position in a string where the specified occurrence of a POSIX regular expression is located.
- **`f.regexpLike(str, regexp, flags?)`** Returns true if a [regular expression](https://docs.rs/regex/latest/regex/#syntax) has at least one match in a string, false otherwise.
- **`f.regexpMatch(str, regexp, flags?)`** Returns the first [regular expression](https://docs.rs/regex/latest/regex/#syntax) matches in a string.
- **`f.regexpReplace(str, regexp, replacement, flags?)`** Replaces substrings in a string that match a [regular expression](https://docs.rs/regex/latest/regex/#syntax).
- **`f.repeat(str, n)`** Returns a string with an input string repeated a specified number.
- **`f.replace(str, substr, replacement)`** Replaces all occurrences of a specified substring in a string with a new substring.
- **`f.reverse(str)`** Reverses the character order of a string.
- **`f.right(str, n)`** Returns a specified number of characters from the right side of a string.
- **`f.round(value, decimalPlaces?)`** Rounds a number to the nearest integer.
- **`f.rpad(str, n, padding?)`** Pads the right side of a string with another string to a specified string length.
- **`f.rtrim(str, trimStr?)`** Trims the specified trim string from the end of a string. If no trim string is provided, all spaces are removed from the end of the input string.
- **`f.sha224(value)`** Computes the SHA-224 hash of a binary string.
- **`f.sha256(value)`** Computes the SHA-256 hash of a binary string.
- **`f.sha384(value)`** Computes the SHA-384 hash of a binary string.
- **`f.sha512(value)`** Computes the SHA-512 hash of a binary string.
- **`f.signum(value)`** Returns the sign of a number. Negative numbers return `-1`. Zero returns `0`. Positive numbers return `1`.
- **`f.sin(value)`** Returns the sine of a number.
- **`f.sinh(value)`** Returns the hyperbolic sine of a number.
- **`f.splitPart(str, delimiter, position)`** Splits a string based on a specified delimiter and returns the substring in the specified position.
- **`f.sqrt(value)`** Returns the square root of a number.
- **`f.startsWith(str, substr)`** Tests if a string starts with a substring.
- **`f.stringToArray(str, delimiter, nullStr?)`** Splits a string into an array of substrings based on a delimiter. Any substrings matching the optional `null_str` argument are replaced with NULL.
- **`f.strpos(str, substr)`** Returns the one-based position of the first match, or 0 for an absent substring.
- **`f.struct(...values)`** Returns an Arrow struct using the specified input expressions optionally named. Fields in the returned struct use the optional name or the `cN` naming convention. For example: `c0`, `c1`, `c2`, etc.
- **`f.substr(str, start, length?)`** Extracts a substring of a specified number of characters from a specific starting position in a string.
- **`f.substrIndex(str, delimiter, count)`** Returns the substring from str before count occurrences of the delimiter delim. If count is positive, everything to the left of the final delimiter (counting from the left) is returned. If count is negative, everything to the right of the final delimiter (counting from the right) is returned.
- **`f.tan(value)`** Returns the tangent of a number.
- **`f.tanh(value)`** Returns the hyperbolic tangent of a number.
- **`f.timezone(zone, value)`** Converts a timestamp to another timezone. This is the function form of `expression AT TIME ZONE zone`, and it follows PostgreSQL and DuckDB: - A timestamp **with** a timezone is an instant. The result is the wall-clock time of that instant in `zone`, as a timestamp **without** a timezone. - A timestamp **without** a timezone is a wall-clock time. The result is the instant at which that wall-clock time occurs in `zone`, as a timestamp **with** the timezone `zone`. - Any other type (for example a string) is converted as for a timestamp without a timezone. The result keeps the time unit of a timestamp input.
- **`f.toChar(value, format)`** Returns a string representation of a date, time, timestamp or duration based on a [Chrono format](https://docs.rs/chrono/latest/chrono/format/strftime/index.html). This function works with temporal values. For numeric formatting, use a numeric formatter.
- **`f.toDate(value, ...formats)`** Converts a value to a date (`YYYY-MM-DD`). Supports strings, numeric and timestamp types as input. Strings are parsed as YYYY-MM-DD (e.g. '2023-07-20') if no [Chrono format](https://docs.rs/chrono/latest/chrono/format/strftime/index.html)s are provided. Integers and doubles are interpreted as days since the unix epoch (`1970-01-01T00:00:00Z`). Returns the corresponding date. Note: `to_date` returns Date32, which represents its values as the number of days since unix epoch(`1970-01-01`) stored as signed 32 bit value. The largest supported date value is `9999-12-31`.
- **`f.toHex(value)`** Converts an integer to a hexadecimal string.
- **`f.toLocalTime(value)`** Converts a timestamp with a timezone to a timestamp without a timezone (with no offset or timezone information). This function handles daylight saving time changes. A timestamp that already has no timezone is returned unchanged. `to_local_time` uses the timezone that the value already has. To get the wall-clock time in a timezone that you name in the query, use `timezone(zone, expression)` or `expression AT TIME ZONE zone`: for a timestamp with a timezone, both return the wall-clock time in `zone`, without a timezone.
- **`f.toTime(value, ...formats)`** Converts a value to a time (`HH:MM:SS.nnnnnnnnn`). Supports strings and timestamps as input. Strings are parsed as `HH:MM:SS`, `HH:MM:SS.nnnnnnnnn`, or `HH:MM` if no [Chrono format](https://docs.rs/chrono/latest/chrono/format/strftime/index.html)s are provided. Timestamps will have the time portion extracted. Returns the corresponding time. Note: `to_time` returns Time64(Nanosecond), which represents the time of day in nanoseconds since midnight.
- **`f.toTimestamp(value, ...formats)`** Converts a value to a timestamp (`YYYY-MM-DDT00:00:00.000000<TZ>`) in the session time zone. Supports strings, integer, unsigned integer, and double types as input. Strings are parsed as RFC3339 (e.g. '2023-07-20T05:44:00') if no [Chrono formats](https://docs.rs/chrono/latest/chrono/format/strftime/index.html) are provided. Strings that parse without a time zone are treated as if they are in the session time zone, or UTC if no session time zone is set. Integers, unsigned integers, and doubles are interpreted as seconds since the unix epoch (`1970-01-01T00:00:00Z`). Note: `to_timestamp` returns `Timestamp(ns, TimeZone)` where the time zone is the session time zone. The supported range for integer input is between`-9223372037` and `9223372036`. Supported range for string input is between `1677-09-21T00:12:44.0` and `2262-04-11T23:47:16.0`. Please use `to_timestamp_seconds` for the input outside of supported bounds. The session time zone can be set using the statement `SET TIMEZONE = 'desired time zone'`. The time zone can be a value like +00:00, 'Europe/London' etc.
- **`f.toTimestampMicros(value, ...formats)`** Converts a value to a timestamp (`YYYY-MM-DDT00:00:00.000000<TZ>`) in the session time zone. Supports strings, integer, unsigned integer, and double types as input. Strings are parsed as RFC3339 (e.g. '2023-07-20T05:44:00') if no [Chrono formats](https://docs.rs/chrono/latest/chrono/format/strftime/index.html) are provided. Strings that parse without a time zone are treated as if they are in the session time zone, or UTC if no session time zone is set. Integers, unsigned integers, and doubles are interpreted as microseconds since the unix epoch (`1970-01-01T00:00:00Z`). The session time zone can be set using the statement `SET TIMEZONE = 'desired time zone'`. The time zone can be a value like +00:00, 'Europe/London' etc.
- **`f.toTimestampMillis(value, ...formats)`** Converts a value to a timestamp (`YYYY-MM-DDT00:00:00.000<TZ>`) in the session time zone. Supports strings, integer, unsigned integer, and double types as input. Strings are parsed as RFC3339 (e.g. '2023-07-20T05:44:00') if no [Chrono formats](https://docs.rs/chrono/latest/chrono/format/strftime/index.html) are provided. Strings that parse without a time zone are treated as if they are in the session time zone, or UTC if no session time zone is set. Integers, unsigned integers, and doubles are interpreted as milliseconds since the unix epoch (`1970-01-01T00:00:00Z`). The session time zone can be set using the statement `SET TIMEZONE = 'desired time zone'`. The time zone can be a value like +00:00, 'Europe/London' etc.
- **`f.toTimestampNanos(value, ...formats)`** Converts a value to a timestamp (`YYYY-MM-DDT00:00:00.000000000<TZ>`) in the session time zone. Supports strings, integer, unsigned integer, and double types as input. Strings are parsed as RFC3339 (e.g. '2023-07-20T05:44:00') if no [Chrono formats](https://docs.rs/chrono/latest/chrono/format/strftime/index.html) are provided. Strings that parse without a time zone are treated as if they are in the session time zone. Integers, unsigned integers, and doubles are interpreted as nanoseconds since the unix epoch (`1970-01-01T00:00:00Z`). The session time zone can be set using the statement `SET TIMEZONE = 'desired time zone'`. The time zone can be a value like +00:00, 'Europe/London' etc.
- **`f.toTimestampSeconds(value, ...formats)`** Converts a value to a timestamp (`YYYY-MM-DDT00:00:00<TZ>`) in the session time zone. Supports strings, integer, unsigned integer, and double types as input. Strings are parsed as RFC3339 (e.g. '2023-07-20T05:44:00') if no [Chrono formats](https://docs.rs/chrono/latest/chrono/format/strftime/index.html) are provided. Strings that parse without a time zone are treated as if they are in the session time zone, or UTC if no session time zone is set. Integers, unsigned integers, and doubles are interpreted as seconds since the unix epoch (`1970-01-01T00:00:00Z`). The session time zone can be set using the statement `SET TIMEZONE = 'desired time zone'`. The time zone can be a value like +00:00, 'Europe/London' etc.
- **`f.toUnixtime(value, ...formats)`** Converts a value to seconds since the unix epoch (`1970-01-01T00:00:00`). Supports strings, dates, timestamps, integer, unsigned integer, and float types as input. Strings are parsed as RFC3339 (e.g. '2023-07-20T05:44:00') if no [Chrono formats](https://docs.rs/chrono/latest/chrono/format/strftime/index.html) are provided. Integers, unsigned integers, and floats are interpreted as seconds since the unix epoch (`1970-01-01T00:00:00`).
- **`f.translate(str, from, to)`** Performs character-wise substitution based on a mapping.
- **`f.trunc(value, decimalPlaces?)`** Truncates a number to a whole number or truncated to the specified decimal places.
- **`f.tryCastToType(value, reference)`** Casts the first argument to the data type of the second argument, returning NULL if the cast fails. Only the type of the second argument is used; its value is ignored.
- **`f.unionExtract(union, field)`** Returns the value of the given field in the union when selected, or NULL otherwise.
- **`f.unionTag(union)`** Returns the name of the currently selected field in the union
- **`f.upper(str)`** Converts a string to upper-case.
- **`f.uuid()`** Returns [`UUID v4`](https://en.wikipedia.org/wiki/Universally_unique_identifier#Version_4_%28random%29) string value which is unique per row.
- **`f.version()`** Returns the version of DataFusion.
- **`f.withMetadata(value, ...keysAndValues)`** Attaches Arrow field metadata (key/value pairs) to the input expression. Keys must be non-empty constant strings and values must be constant strings (empty values are allowed). Existing metadata on the input field is preserved; new keys overwrite on collision. This is the inverse of `arrow_metadata`.

### Functions of arrays that take a function

- **`f.arrayAnyMatch(array, test)`** Returns true on the first match. Otherwise, a null predicate result gives null and all-false results give false.
- **`f.arrayFilter(array, keep)`** Keeps the elements of a list for which a lambda gives true.
- **`f.arrayFirst(array, test)`** The first element of a list for which a lambda gives true, or null.
- **`f.arrayTransform(array, change)`** Applies a lambda to every element of a list and lists the results.

### Aggregates

- **`f.anyValue(value)`** Returns an arbitrary non-null value from a group, or NULL if the group contains only NULL values.
- **`f.approxDistinct(value)`** Returns the approximate number of distinct input values calculated using the HyperLogLog algorithm.
- **`f.approxMedian(value)`** Returns the approximate median (50th percentile) of input values. It is an alias of `approx_percentile_cont(0.5) WITHIN GROUP (ORDER BY x)`.
- **`f.approxPercentileCont(x, percentile, centroids?)`** Returns the approximate percentile of input values using the t-digest algorithm.
- **`f.approxPercentileContWithWeight(x, weight, percentile, centroids?)`** Returns the weighted approximate percentile of input values using the t-digest algorithm.
- **`f.argMax(value, key)`** Returns the first value at the largest key, skipping null pairs.
- **`f.argMin(value, key)`** Returns the first value at the smallest key, skipping null pairs.
- **`f.arrayAgg(value)`** Returns an array created from the expression elements. If ordering is required, elements are inserted in the specified order. This aggregation function can only mix DISTINCT and ORDER BY if the ordering expression is exactly the same as the argument expression.
- **`f.avg(value)`** Returns the average of numeric values in the specified column.
- **`f.bitAnd(value)`** Computes the bitwise AND of all non-null input values.
- **`f.bitOr(value)`** Computes the bitwise OR of all non-null input values.
- **`f.bitXor(value)`** Computes the bitwise exclusive OR of all non-null input values.
- **`f.boolAnd(value)`** Returns true if all non-null input values are true, otherwise false.
- **`f.boolOr(value)`** Returns true if any non-null input value is true, otherwise false.
- **`f.corr(y, value)`** Returns the coefficient of correlation between two numeric values.
- **`f.count(x?)`** Returns the number of non-null values in the specified column. To include null values in the total count, use `count(*)`.
- **`f.countDistinct(x)`** Counts distinct non-null values with `count(DISTINCT x)`. The same as `count(x).distinct()`.
- **`f.covarPop(y, value)`** Returns the population covariance of a set of number pairs.
- **`f.covarSamp(y, value)`** Returns the sample covariance of a set of number pairs.
- **`f.firstValue(value)`** Returns the first element in an aggregation group according to the requested ordering. If no ordering is given, returns an arbitrary element from the group.
- **`f.grouping(value)`** Returns 1 for a column aggregated across the group, or 0 for a column in the grouping key.
- **`f.lastValue(value)`** Returns the last element in an aggregation group according to the requested ordering. If no ordering is given, returns an arbitrary element from the group.
- **`f.max(value)`** Returns the maximum value in the specified column.
- **`f.median(value)`** Returns the median value in the specified column.
- **`f.min(value)`** Returns the minimum value in the specified column.
- **`f.mode(value)`** Returns the most frequent non-null value, choosing the smallest value on ties.
- **`f.nthValue(value, n)`** Returns the nth value in a group of values.
- **`f.percentileCont(x, percentile)`** Returns the exact percentile of input values, interpolating between values if needed.
- **`f.regrAvgx(y, value)`** Computes the average of the independent variable (input) expression_x for the non-null paired data points.
- **`f.regrAvgy(y, value)`** Computes the average of the dependent variable (output) expression_y for the non-null paired data points.
- **`f.regrCount(y, value)`** Counts the number of non-null paired data points.
- **`f.regrIntercept(y, value)`** Computes the y-intercept of the linear regression line. For the equation (y = kx + b), this function returns b.
- **`f.regrR2(y, value)`** Computes the square of the correlation coefficient between the independent and dependent variables.
- **`f.regrSlope(y, value)`** Returns the slope of the linear regression line for non-null pairs in aggregate columns. Given input column Y and X: regr_slope(Y, X) returns the slope (k in Y = k*X + b) using minimal RSS fitting.
- **`f.regrSxx(y, value)`** Computes the sum of squares of the independent variable.
- **`f.regrSxy(y, value)`** Computes the sum of products of paired data points.
- **`f.regrSyy(y, value)`** Computes the sum of squares of the dependent variable.
- **`f.stddev(value)`** Returns the standard deviation of a set of numbers.
- **`f.stddevPop(value)`** Returns the population standard deviation of a set of numbers.
- **`f.stringAgg(value, delimiter)`** Concatenates the values of string expressions and places separator values between them. If ordering is required, strings are concatenated in the specified order. This aggregation function can only mix DISTINCT and ORDER BY if the ordering expression is exactly the same as the first argument expression.
- **`f.sum(value)`** Returns the sum of all values in the specified column.
- **`f.variance(value)`** Returns the statistical sample variance of a set of numbers.
- **`f.varPop(value)`** Returns the statistical population variance of a set of numbers.

### Window functions

- **`f.cumeDist()`** Relative rank of the current row: (number of rows preceding or peer with the current row) / (total rows). Needs a window: call `.over(...)` on the result.
- **`f.denseRank()`** Returns the rank of the current row without gaps. This function ranks rows in a dense manner, meaning consecutive ranks are assigned even for identical values. Needs a window: call `.over(...)` on the result.
- **`f.ntile(buckets)`** Integer ranging from 1 to the argument value, dividing the partition as equally as possible Needs a window: call `.over(...)` on the result.
- **`f.percentRank()`** Returns the percentage rank of the current row within its partition. The value ranges from 0 to 1 and is computed as `(rank - 1) / (total_rows - 1)`. Needs a window: call `.over(...)` on the result.
- **`f.rank()`** Returns the rank of the current row within its partition, allowing gaps between ranks. This function provides a ranking similar to `row_number`, but skips ranks for identical values. Needs a window: call `.over(...)` on the result.
- **`f.rowNumber()`** Number of the current row within its partition, counting from 1. Needs a window: call `.over(...)` on the result.

## Your own functions and tables

- **`failed(name, e)`** Says in which function an error happened.
- **`complete(vs, n)`** The rows in which every argument has a value.
- **`udf(options)`** A function of one row.
- **`asyncUdf(options)`** A function of one row that has to be awaited, such as a call to a service.
- **`columnUdf(options)`** A function that gets whole columns. This is the fastest kind, and has to take care of nulls itself.
- **`udaf(options)`** A function of many rows, such as `sum`. It can be called with GROUP BY and as a window function.
- **`udwf(options)`** A window function: one result for each row, computed from its partition. Use it with OVER, or with `.over(...)`.
- **`udtf(name, call)`** A function in FROM: `SELECT * FROM lines('a.txt')`. It gets the values of its arguments and returns a table, for example from `defineTable`.
- **`condition(e)`** Returns a simple filter condition, with null for more complex expressions.
- **`PATIENCE`** How long rows wait for others to make a batch with, in milliseconds.
- **`defineTable(definition)`** A table whose rows come from a function, such as pages of a web service.

**FunctionInfo**: What all kinds of functions have.

- **`name`** Use a lower-case SQL name to match the way SQL reads unquoted identifiers.
- **`args`** Argument types. The engine supports lossless conversions between integer widths and from text to dates. Choose a type large enough for each value. Out-of-range numbers raise an error.
- **`argNames`** Names of the arguments, for calls such as `f(width => 3)`.

**UdfOptions**: Defines a function of single rows, for `udf`.

- **`nulls`** Enable to pass null arguments to `run`. By default, a null argument returns null directly.
- **`volatility`** `immutable` (the default): equal arguments always give equal results, so calls can be computed early or left out. `stable`: that is so within a query. A `volatile` function runs for each row even when all arguments are constants.
- **`run`** Computes the result of one row.

**AsyncUdfOptions**: Defines a function that is awaited, for `asyncUdf`.

- **`volatility`** `volatile` runs every call by default. With `stable`, the planner can reuse equal calls within a query and run independent filters first. Use `immutable` for results that stay constant for the same arguments across queries.
- **`run`** Computes one result per row. Pass the trailing cancellation signal to downstream work, as in `run: (id, { signal }) => fetch(url(id), { signal })`.
- **`concurrency`** Most calls at a time. The default is 16.

**ColumnUdfOptions**: Defines a function of whole columns, for `columnUdf`.

- **`volatility`** A `volatile` function receives the full batch even when all arguments are constants.
- **`run`** Computes the results of `rows` rows from whole columns: a column of the type `returns`, or its values. `column.data` has the values as they are stored: 250 for the decimal 2.50, days since 1970 for a date. `column.isNull(i)` tells which are null.

**UdafOptions**: Defines an aggregate function, for `udaf`. `S` is the state it keeps for each group.

- **`init`** The state of a group before its first row.
- **`update`** Adds a row. Return a new state or update the supplied state in place and return `void`. Enable `nulls` to include rows with null arguments.
- **`result`** Computes the group result. Keep the state intact so windows can reuse it as more rows arrive.
- **`nulls`** Call `update` for nulls too.
- **`state`** By default, the engine processes all rows of a group together. If the state fits in a column, supply its type here and define `merge` so partitions can compute partial states and combine them at the end.
- **`merge`** Adds the rows that went into another state.

**UdwfOptions**: Defines a window function, for `udwf`.

- **`run`** Computes the results of all rows of a partition.

**WindowRowsOf**: The rows a window function sees: one partition, in the order of the window.

- **`args`** Values of each argument.
- **`frameStart`** First row of the window frame of each row, and the one after its last.

**TableDefinition**: A table whose rows are made by code.

- **`scan`** Produces rows each time a query reads the table. The engine closes an async generator as soon as the query has enough rows.
- **`unbounded`** Marks a continuous source. Filters and joins forward available rows immediately. Operators that require a final row, such as a full sort, report a planning error.

**TableScanRequest**: What a query wants from a table made with `defineTable`.

- **`columns`** Names the columns the query uses. Rows can include extra columns, which the engine skips.
- **`where`** You can apply these conditions to read fewer rows. The engine checks every row against them either way.
- **`limit`** Requested row count, or null for all rows. The engine can supply a count once all filter conditions are resolved.
- **`signal`** Signals when to stop producing rows because the query has enough data, was cancelled or ended with an error.

## Options

**RowOptions**: Choose how JavaScript rows represent 64-bit integers, decimals, dates and timestamps.

- **`integers`** Read 64-bit integers as `number` (the default) or `bigint`. The default checks the safe integer range. For `bigint` mode, TypeScript represents numeric columns as `number | bigint` to cover all integer widths.
- **`decimals`** Decimals as text with all their digits (the default) or as the closest `number`.
- **`dates`** Dates and timestamps as `Date` (the default), which counts milliseconds, or as ISO text with all digits. A timestamp without a time zone is taken as UTC.

**ReadOptions**: What all formats have in common when files are read.

- **`schema`** Supply a schema or let the reader infer one. Parquet, JSON, Arrow and Avro match columns by name and fill unmatched schema columns with nulls. CSV uses column positions, so include every column in file order.
- **`partitionedBy`** Columns whose values are in the paths, as in `year=2024/part-0.parquet`. They hold text unless `schema` has another type for them.
- **`sortedBy`** Declare the order of each file to skip sorting. Verify that order before setting this option, since the planner trusts it.

**TextReadOptions**: What CSV and JSON have in common when files are read.

- **`compression`** The default is what the names of the files say: `gzip` for `orders.csv.gz`, for example.
- **`inferRows`** Rows to look at to find the columns. The default is 1000.

**CsvReadOptions**: How CSV files are read.

- **`header`** The first line has the names of the columns. The default is true.
- **`delimiter`** Character between values. The default is a comma.
- **`comment`** Lines that start with this character are left out.
- **`nullRegex`** Texts that match this regular expression are null.
- **`newlinesInValues`** Allows line breaks in quoted values. The reader processes each file as a single stream in this mode.
- **`truncatedRows`** Accepts short rows and fills the remaining columns with nulls.

**JsonReadOptions**: How JSON files are read.

- **`layout`** `lines` for one object in each line (the default), `array` for one array of objects. Array files support indentation and a UTF-8 byte order mark. A session reads each array in order and can read separate files in parallel. Consume the full result to check the entire file. With `datafusion-typescript/files`, pass `{ newlineDelimited: false, strictArray: true }` to both `inferJsonSchema` and `readJson` for the same checks.
- **`wideIntegers`** Set `true` to infer plain integers as `Int64` or, for wider columns, `Decimal256(39, 0)` up to the signed 128-bit limits. This includes fields in lists and structs. For example, `await ctx.readJson('orders.json', { wideIntegers: true }).toRows()` returns `18446744073709551615` as the exact decimal string `'18446744073709551615'`. Columns with fractions or exponent notation use `Float64`. The default follows DataFusion’s `Int64` and `Float64` inference. Choose `inferRows` large enough to include a wide value or supply a `DataType.Decimal256(39, 0)` field. The reader reports overflow when a later integer exceeds the sampled type. With `datafusion-typescript/files`, pass `{ wideIntegers: true }` to both `inferJsonSchema` and `readJson`.

**WriteOptions**: What all formats have in common when files are written. `C` are the names of the columns.

- **`partitionBy`** Columns to divide the files by. Each value gets a folder such as `year=2024`, and the files leave the column out.
- **`singleFile`** Choose a single file or a folder of files. By default, a path with an extension such as `.csv` selects a single file.

**CsvWriteOptions**: How CSV files are written.

- **`compression`** The default is what the name of the file says: `gzip` for `orders.csv.gz`, for example.
- **`nullValue`** Text for null. The default is empty.

**JsonWriteOptions**: How JSON files are written: one object in each line.

- **`rejectNonFinite`** Reject NaN and infinities, including nested values. The default emits JSON null.
- **`compression`** The default is what the name of the file says: `gzip` for `orders.json.gz`, for example.

**ParquetWriteOptions**: How Parquet files are written.

- **`compression`** The default is `zstd(3)`.
- **`rowGroupRows`** Most rows in a row group. The default is 1048576.

## Settings

For `settings` of a session, `ctx.set`, and `SET datafusion.…` in SQL. Names, defaults and descriptions are those of DataFusion.

| Setting | Default | |
| --- | --- | --- |
| `catalog.create_default_catalog_and_schema` | `true` | Whether the default catalog and schema should be created automatically. |
| `catalog.default_catalog` | `datafusion` | The default catalog name - this impacts what SQL queries use if not specified |
| `catalog.default_schema` | `public` | The default schema name - this impacts what SQL queries use if not specified |
| `catalog.format` |  | Type of `TableProvider` to use when loading `default` schema |
| `catalog.has_header` | `true` | Default value for `format.has_header` for `CREATE EXTERNAL TABLE` if not specified explicitly in the statement. |
| `catalog.information_schema` | `false` | Should DataFusion provide access to `information_schema` virtual tables for displaying schema information |
| `catalog.location` |  | Location scanned to load tables for `default` schema |
| `catalog.newlines_in_values` | `false` | Specifies whether newlines in (quoted) CSV values are supported. This is the default value for `format.newlines_in_values` for `CREATE EXTERNAL TABLE` if not specified explicitly in the statement. Parsing newlines in quoted values may be affected by execution behaviour such as parallel file scanning. Setting this to `true` ensures that newlines in values are parsed successfully, which may reduce performance. |
| `catalog.partition_information_schema` | `false` | When set together with `information_schema`, the `information_schema` of each catalog only describes the objects in that catalog. When not set, the `information_schema` of each catalog describes all catalogs. |
| `execution.batch_size` | `8192` | Default batch size while creating new batches, it's especially useful for buffer-in-memory batches since creating tiny batches would result in too much metadata memory consumption |
| `execution.coalesce_batches` | `true` | When set to true, record batches will be examined between each operator and small batches will be coalesced into larger batches. This is helpful when there are highly selective filters or joins that could produce tiny output batches. The target batch size is determined by the configuration setting |
| `execution.collect_statistics` | `true` | Should DataFusion collect statistics when first creating a table. Has no effect after the table is created. Defaults to true. |
| `execution.enable_ansi_mode` | `false` | Whether to enable ANSI SQL mode. The flag is experimental and relevant only for DataFusion Spark built-in functions When `enable_ansi_mode` is set to `true`, the query engine follows ANSI SQL semantics for expressions, casting, and error handling. This means: - **Strict type coercion rules:** implicit casts between incompatible types are disallowed. - **Standard SQL arithmetic behavior:** operations such as division by zero, numeric overflow, or invalid casts raise runtime errors rather than returning `NULL` or adjusted values. - **Consistent ANSI behavior** for string concatenation, comparisons, and `NULL` handling. When `enable_ansi_mode` is `false` (the default), the engine uses a more permissive, non-ANSI mode designed for user convenience and backward compatibility. In this mode: - Implicit casts between types are allowed (e.g., string to integer when possible). - Arithmetic operations are more lenient — for example, `abs()` on the minimum representable integer value returns the input value instead of raising overflow. - Division by zero or invalid casts may return `NULL` instead of failing. # Default `false` — ANSI SQL mode is disabled by default. |
| `execution.enable_file_stream_work_stealing` | `true` | When `true` (the default), DataFusion's built-in file scans dynamically rebalance files across partitions at query execution time: a partition that goes idle reads files (or byte-range morsels) originally assigned to a sibling partition, which keeps all partitions busy in a single process. Executors that depend on the plan-time partition assignment — such as Ballista and datafusion-distributed, which run each partition as an isolated task and never poll the siblings — should set this to `false` so each partition reads only its own file group and no runtime reassignment occurs. |
| `execution.enable_migration_aggregate` | `true` | Whether aggregation uses the implementation from the major refactor completed in the 56.0.0 release. When set to `false`, aggregation falls back to the implementation used before 55.0.0. The fallback exists only as a workaround for bugs in the new implementation and will be removed, together with this option, after the 56.0.0 release. See <https://github.com/apache/datafusion/issues/22710> for details. |
| `execution.enable_nlj_coordinated_fallback` | `true` | Enables the memory-limited fallback for `NestedLoopJoinExec` join types that emit unmatched left rows in the final output (LEFT, LEFT SEMI, LEFT ANTI, LEFT MARK, FULL) when the right side has multiple partitions. This fallback shares left-side state (the current left chunk, the visited bitmap and the probe-thread counter) across all right-side partitions, which assumes every partition runs in the same process. Distributed engines that execute each output partition as an independent task (e.g. Ballista, datafusion-distributed) give each task its own copy of this state and poll only one partition, so the cross-partition counter never reaches zero and the fallback would stall. Such engines should set this to `false`: the coordinated fallback is then disabled for left-emitting multi-partition joins, which instead fail with a resource-exhaustion error under memory pressure rather than deadlocking. Single-partition and non-left-emitting joins are unaffected and always keep the fallback. |
| `execution.enable_recursive_ctes` | `true` | Should DataFusion support recursive CTEs |
| `execution.enforce_batch_size_in_joins` | `false` | Should DataFusion enforce batch size in joins or not. By default, DataFusion will not enforce batch size in joins. Enforcing batch size in joins can reduce memory usage when joining large tables with a highly-selective join filter, but is also slightly slower. Note: this option currently only applies to the symmetric hash join. |
| `execution.hash_join_buffering_capacity` | `0` | How many bytes to buffer in the probe side of hash joins while the build side is concurrently being built. Without this, hash joins will wait until the full materialization of the build side before polling the probe side. This is useful in scenarios where the query is not completely CPU bounded, allowing to do some early work concurrently and reducing the latency of the query. Note that when hash join buffering is enabled, the probe side will start eagerly polling data, not giving time for the producer side of dynamic filters to produce any meaningful predicate. Queries with dynamic filters might see performance degradation. Disabled by default, set to a number greater than 0 for enabling it. |
| `execution.keep_partition_by_columns` | `false` | Should DataFusion keep the columns used for partition_by in the output RecordBatches |
| `execution.listing_table_factory_infer_partitions` | `true` | Should a `ListingTable` created through the `ListingTableFactory` infer table partitions from Hive compliant directories. Defaults to true (partition columns are inferred and will be represented in the table schema). |
| `execution.listing_table_hive_default_partition_name` | `__HIVE_DEFAULT_PARTITION__` | The directory name Hive compliant writers use in place of a null partition value, e.g. `/table/date=__HIVE_DEFAULT_PARTITION__/data.parquet`. Partition values equal to this name are read as NULL, as Hive, Spark and Impala do, and partitioned writes reject them. Corresponds to Hive's `hive.exec.default.partition.name`. Set this to the empty string to read and write such values as the literal directory name instead. |
| `execution.listing_table_ignore_subdirectory` | `true` | Should sub directories be ignored when scanning directories for data files. Defaults to true (ignores subdirectories), consistent with Hive. Note that this setting does not affect reading partitioned tables (e.g. `/table/year=2021/month=01/data.parquet`). |
| `execution.max_buffered_batches_per_output_file` | `2` | This is the maximum number of RecordBatches buffered for each output file being worked. Higher values can potentially give faster write performance at the cost of higher peak memory consumption. This budget is split evenly between two independent points in the write pipeline (see the demuxer diagram in #7791): how many files can be in flight from the demuxer to a writer task, and how many RecordBatches are buffered for a single file's writer. Must be at least 2 so each half gets at least 1 unit of buffering - 0 or 1 would leave one side with a zero-capacity channel and panic at write time. |
| `execution.max_spill_file_size_bytes` | `134217728` | Maximum size in bytes for individual spill files before rotating to a new file. When operators spill data to disk (e.g., RepartitionExec), they write multiple batches to the same file until this size limit is reached, then rotate to a new file. This reduces syscall overhead compared to one-file-per-batch while preventing files from growing too large. A larger value reduces file creation overhead but may hold more disk space. A smaller value creates more files but allows finer-grained space reclamation as files can be deleted once fully consumed. Now only `RepartitionExec` supports this spill file rotation feature, other spilling operators may create spill files larger than the limit. Default: 128 MB |
| `execution.meta_fetch_concurrency` | `32` | Number of files to read in parallel when inferring schema and statistics |
| `execution.minimum_parallel_output_files` | `4` | Guarantees a minimum level of output files running in parallel. RecordBatches will be distributed in round robin fashion to each parallel writer. Each writer is closed and a new file opened once soft_max_rows_per_output_file or soft_max_bytes_per_output_file is reached. |
| `execution.objectstore_writer_buffer_size` | `10485760` | Size (bytes) of data buffer DataFusion uses when writing output files. This affects the size of the data chunks that are uploaded to remote object stores (e.g. AWS S3). If very large (>= 100 GiB) output files are being written, it may be necessary to increase this size to avoid errors from the remote end point. |
| `execution.parquet.allow_single_file_parallelism` | `true` | (writing) Controls whether DataFusion will attempt to speed up writing parquet files by serializing them in parallel. Each column in each row group in each output file are serialized in parallel leveraging a maximum possible core count of n_files\*n_row_groups\*n_columns. |
| `execution.parquet.binary_as_string` | `false` | (reading) If true, parquet reader will read columns of `Binary/LargeBinary` with `Utf8`, and `BinaryView` with `Utf8View`. Parquet files generated by some legacy writers do not correctly set the UTF8 flag for strings, causing string columns to be loaded as BLOB instead. The parquet reader has special optimizations for `Utf8` validation, so reading such columns as strings is significantly faster than reading them as binary and then casting to string. |
| `execution.parquet.bloom_filter_fpp` |  | (writing) Sets bloom filter false positive probability. If NULL, uses default parquet writer setting |
| `execution.parquet.bloom_filter_ndv` |  | (writing) Sets bloom filter number of distinct values. If NULL, uses default parquet writer setting |
| `execution.parquet.bloom_filter_on_read` | `true` | (reading) Use any available bloom filters when reading parquet files |
| `execution.parquet.bloom_filter_on_write` | `false` | (writing) Write bloom filters for all columns when creating parquet files |
| `execution.parquet.coerce_int96` |  | (reading) If set, parquet reader will read columns of physical type int96 as originating from this resolution instead of nanosecond. Valid values are: ns, us, ms, and s. This is useful for reading data from systems like Spark which store microsecond resolution timestamps in an int96, allowing them to write values with a larger date range than 64-bit timestamps with nanosecond resolution. |
| `execution.parquet.coerce_int96_tz` |  | (reading) Optional timezone applied to INT96 columns when `coerce_int96` is set. When `Some`, INT96 columns coerce to `Timestamp(<coerce_int96>, Some(<tz>))` instead of the default `Timestamp(<coerce_int96>, None)`. Spark and other systems write INT96 values as UTC-adjusted instants, so callers that need the resulting Arrow type to be timezone-aware (e.g. for Spark `TimestampType` semantics) should set this to `"UTC"`. No effect when `coerce_int96` is `None`, but the value is still validated when it is set. |
| `execution.parquet.column_index_truncate_length` | `64` | (writing) Sets column index truncate length |
| `execution.parquet.compression` | `zstd(3)` | (writing) Sets default parquet compression codec. Valid values are: uncompressed, snappy, gzip(level), brotli(level), lz4, zstd(level), and lz4_raw. These values are not case sensitive. If NULL, uses default parquet writer setting Note that this default setting is not the same as the default parquet writer setting. |
| `execution.parquet.content_defined_chunking.enabled` | `false` | (writing) EXPERIMENTAL: Enable content-defined chunking (CDC) when writing parquet files. When enabled, parallel writing is automatically disabled since the chunker state must persist across row groups. |
| `execution.parquet.content_defined_chunking.max_chunk_size` | `1048576` | Maximum chunk size in bytes. A split is forced when the accumulated size exceeds this value. Default is 1 MiB. |
| `execution.parquet.content_defined_chunking.min_chunk_size` | `262144` | Minimum chunk size in bytes. The rolling hash will not trigger a split until this many bytes have been accumulated. Default is 256 KiB. |
| `execution.parquet.content_defined_chunking.norm_level` | `0` | Normalization level. Increasing this improves deduplication ratio but increases fragmentation. Recommended range is [-3, 3], default is 0. |
| `execution.parquet.created_by` | `datafusion-typescript` | (writing) Sets "created by" property |
| `execution.parquet.data_page_row_count_limit` | `20000` | (writing) Sets best effort maximum number of rows in data page |
| `execution.parquet.data_pagesize_limit` | `1048576` | (writing) Sets best effort maximum size of data page in bytes |
| `execution.parquet.dictionary_enabled` | `true` | (writing) Sets if dictionary encoding is enabled. If NULL, uses default parquet writer setting |
| `execution.parquet.dictionary_page_size_limit` | `1048576` | (writing) Sets best effort maximum dictionary page size, in bytes |
| `execution.parquet.enable_page_index` | `true` | (reading) If true, reads the Parquet data page level metadata (the Page Index), if present, to reduce the I/O and number of rows decoded. |
| `execution.parquet.enable_rle_to_dictionary` | `false` | (reading) If true, top-level string and binary Parquet columns with dictionary pages are inferred and scanned as `Dictionary<Int32, Utf8>` / `Dictionary<Int32, Binary>` instead of their plain value type. This applies only when DataFusion infers the table schema. Tables with a user-supplied schema are not promoted because the Parquet footer is not read at DDL time, so dictionary pages cannot be detected per column. See <https://github.com/apache/datafusion/issues/24112> |
| `execution.parquet.encoding` |  | (writing) Sets default encoding for any column. Valid values are: plain, plain_dictionary, rle, bit_packed, delta_binary_packed, delta_length_byte_array, delta_byte_array, rle_dictionary, byte_stream_split, and alp. These values are not case sensitive. If NULL, uses default parquet writer setting |
| `execution.parquet.force_filter_selections` | `false` | (reading) Force the use of RowSelections for filter results, when pushdown_filters is enabled. If false, the reader will automatically choose between a RowSelection and a Bitmap based on the number and pattern of selected rows. |
| `execution.parquet.max_in_list_size` | `20` | Maximum number of input values in an `IN (...)` list eligible for min/max pruning. Lists above this cap, or a cap of 0, skip this rewrite; other predicates and Bloom-filter pruning remain available. Within the cap, nonempty lists of at most 20 values use the existing per-value rewrite. Larger literal lists use a compact representation when the column type is string, variable-length binary, integer, decimal, date, time, timestamp, or duration. This applies to both `IN` and `NOT IN`, including lists with NULL members. `NOT IN` with NULL and all-NULL `IN` lists cannot match any rows. Compact lists containing NULL do not use the fully-matched-row-group optimization. Floating-point and other lists retain the existing per-value rewrite, so raising the cap can make those predicates expensive to build and evaluate. Defaults to 20. |
| `execution.parquet.max_predicate_cache_size` |  | (reading) The maximum predicate cache size, in bytes. When `pushdown_filters` is enabled, sets the maximum memory used to cache the results of predicate evaluation between filter evaluation and output generation. Decreasing this value will reduce memory usage, but may increase IO and CPU usage. None means use the default parquet reader setting. 0 means no caching. |
| `execution.parquet.max_row_group_bytes` |  | (writing) Target maximum size of each row group in bytes. When set, the writer flushes whenever either this limit or `max_row_group_size` is reached, whichever comes first. Useful for bounding writer memory on wide schemas where a row-count limit can map to very different byte sizes. Matches the behavior of `parquet.block.size` in parquet-mr. If `None` (the default), only the row-count limit applies. Currently only honored when `allow_single_file_parallelism` is `false`; by default the parallel file writer ignores this limit. |
| `execution.parquet.max_row_group_size` | `1048576` | (writing) Target maximum number of rows in each row group (defaults to 1M rows). Writing larger row groups requires more memory to write, but can get better compression and be faster to read. When `max_row_group_bytes` is also set, the writer flushes a row group when either limit is reached, whichever comes first. |
| `execution.parquet.maximum_buffered_record_batches_per_stream` | `2` | (writing) By default parallel parquet writer is tuned for minimum memory usage in a streaming execution plan. You may see a performance benefit when writing large parquet files by increasing maximum_parallel_row_group_writers and maximum_buffered_record_batches_per_stream if your system has idle cores and can tolerate additional memory usage. Boosting these values is likely worthwhile when writing out already in-memory data, such as from a cached data frame. |
| `execution.parquet.maximum_parallel_row_group_writers` | `1` | (writing) By default parallel parquet writer is tuned for minimum memory usage in a streaming execution plan. You may see a performance benefit when writing large parquet files by increasing maximum_parallel_row_group_writers and maximum_buffered_record_batches_per_stream if your system has idle cores and can tolerate additional memory usage. Boosting these values is likely worthwhile when writing out already in-memory data, such as from a cached data frame. |
| `execution.parquet.metadata_size_hint` | `524288` | (reading) If specified, the parquet reader will try and fetch the last `size_hint` bytes of the parquet file optimistically. If not specified, two reads are required: One read to fetch the 8-byte parquet footer and another to fetch the metadata length encoded in the footer Default setting to 512 KiB, which should be sufficient for most parquet files, it can reduce one I/O operation per parquet file. If the metadata is larger than the hint, two reads will still be performed. |
| `execution.parquet.pruning` | `true` | (reading) If true, the parquet reader attempts to skip entire row groups based on the predicate in the query and the metadata (min/max values) stored in the parquet file |
| `execution.parquet.pushdown_filters` | `false` | (reading) If true, filter expressions are be applied during the parquet decoding operation to reduce the number of rows decoded. This optimization is sometimes called "late materialization". |
| `execution.parquet.reorder_filters` | `false` | (reading) If true, filter expressions evaluated during the parquet decoding operation will be reordered heuristically to minimize the cost of evaluation. If false, the filters are applied in the same order as written in the query |
| `execution.parquet.row_group_range_assignment` | `start_offset` | (reading) Which byte range of a split file reads each row group. `start_offset` picks the range containing the row group's start. `midpoint` picks the range containing its midpoint, as Spark does, which spreads large row groups more evenly across ranges. |
| `execution.parquet.schema_force_view_types` | `true` | (reading) If true, parquet reader will read columns of `Utf8/Utf8Large` with `Utf8View`, and `Binary/BinaryLarge` with `BinaryView`. The parquet reader is optimized for reading `Utf8View` and `BinaryView`, so such queries are significantly faster than reading `Utf8`/`Binary` and then casting to the view types. |
| `execution.parquet.skip_arrow_metadata` | `false` | (writing) Skip encoding the embedded arrow metadata in the KV_meta This is analogous to the `ArrowWriterOptions::with_skip_arrow_metadata`. Refer to <https://docs.rs/parquet/53.3.0/parquet/arrow/arrow_writer/struct.ArrowWriterOptions.html#method.with_skip_arrow_metadata> |
| `execution.parquet.skip_metadata` | `true` | (reading) If true, the parquet reader skip the optional embedded metadata that may be in the file Schema. This setting can help avoid schema conflicts when querying multiple parquet files with schemas containing compatible types but different metadata. Arrow extension types (the `ARROW:extension:name` and `ARROW:extension:metadata` field metadata) are kept, because they are part of the type of a column |
| `execution.parquet.statistics_enabled` | `page` | (writing) Sets if statistics are enabled for any column Valid values are: "none", "chunk", and "page" These values are not case sensitive. If NULL, uses default parquet writer setting |
| `execution.parquet.statistics_truncate_length` | `64` | (writing) Sets statistics truncate length. If NULL, uses default parquet writer setting |
| `execution.parquet.write_batch_size` | `1024` | (writing) Sets write_batch_size in rows |
| `execution.parquet.write_row_group_number_distinct_values` | `false` | (writing) Write the number of distinct values (NDV) for each column in row group statistics when creating parquet files. Enabling this improves NDV-based query optimizations at the cost of hashing every non-null value during write. |
| `execution.parquet.writer_version` | `1.0` | (writing) Sets parquet writer version valid values are "1.0" and "2.0" |
| `execution.perfect_hash_join_min_key_density` | `0.15` | The minimum required density of join keys on the build side to consider a perfect hash join (see `HashJoinExec` for more details). Density is calculated as: `(number of rows) / (max_key - min_key + 1)`. A perfect hash join may be used if the actual key density > this value. Currently only supports cases where build_side.num_rows() < u32::MAX. Support for build_side.num_rows() >= u32::MAX will be added in the future. |
| `execution.perfect_hash_join_small_build_threshold` | `1024` | A perfect hash join (see `HashJoinExec` for more details) will be considered if the range of keys (max - min) on the build side is < this threshold. This provides a fast path for joins with very small key ranges, bypassing the density check. Currently only supports cases where build_side.num_rows() < u32::MAX. Support for build_side.num_rows() >= u32::MAX will be added in the future. |
| `execution.planning_concurrency` | `1` | Fan-out during initial physical planning. This is mostly use to plan `UNION` children in parallel. Defaults to the number of CPU cores on the system |
| `execution.skip_partial_aggregation_probe_ratio_threshold` | `0.8` | Aggregation ratio (number of distinct groups / number of input rows) threshold for skipping partial aggregation. If the value is greater then partial aggregation will skip aggregation for further input |
| `execution.skip_partial_aggregation_probe_rows_threshold` | `100000` | Number of input rows partial aggregation partition should process, before aggregation ratio check and trying to switch to skipping aggregation mode |
| `execution.skip_physical_aggregate_schema_check` | `false` | When set to true, skips verifying that the schema produced by planning the input of `LogicalPlan::Aggregate` exactly matches the schema of the input plan. When set to false, if the schema does not match exactly (including nullability and metadata), a planning error will be raised. This is used to workaround bugs in the planner that are now caught by the new schema verification step. |
| `execution.soft_max_bytes_per_output_file` | `4294967295` | Target encoded size in bytes of output files when writing multiple. Writers asynchronously report the cumulative encoded size as they process RecordBatches. The final file size may exceed this limit due to batches buffered before the limit is observed, the size of a batch, and file metadata written when the file is finalized. |
| `execution.soft_max_rows_per_output_file` | `50000000` | Target number of rows in output files when writing multiple. This is a soft max, so it can be exceeded slightly. There also will be one file smaller than the limit if the total number of rows written is not roughly divisible by the soft max |
| `execution.sort_in_place_threshold_bytes` | `1048576` | When sorting, below what size should data be concatenated and sorted in a single RecordBatch rather than sorted in batches and merged. |
| `execution.sort_pushdown_buffer_capacity` | `1073741824` | Maximum buffer capacity (in bytes) per partition for BufferExec inserted during sort pushdown optimization. When PushdownSort eliminates a SortExec under SortPreservingMergeExec, a BufferExec is inserted to replace SortExec's buffering role. This prevents I/O stalls by allowing the scan to run ahead of the merge. This uses strictly less memory than the SortExec it replaces (which buffers the entire partition). The buffer respects the global memory pool limit. Setting this to a large value is safe — actual memory usage is bounded by partition size and global memory limits. |
| `execution.sort_spill_reservation_bytes` | `10485760` | Specifies the reserved memory for each spillable sort operation to facilitate an in-memory merge. When a sort operation spills to disk, the in-memory data must be sorted and merged before being written to a file. This setting reserves a specific amount of memory for that in-memory sort/merge process. Note: This setting is irrelevant if the sort operation cannot spill (i.e., if there's no `DiskManager` configured). |
| `execution.spill_compression` | `uncompressed` | Sets the compression codec used when spilling data to disk. Since datafusion writes spill files using the Arrow IPC Stream format, only codecs supported by the Arrow IPC Stream Writer are allowed. Valid values are: uncompressed, lz4_frame, zstd. Note: lz4_frame offers faster (de)compression, but typically results in larger spill files. In contrast, zstd achieves higher compression ratios at the cost of slower (de)compression speed. |
| `execution.split_file_groups_by_statistics` | `false` | Attempt to eliminate sorts by packing & sorting files with non-overlapping statistics into the same file groups. Currently experimental |
| `execution.target_partitions` | `1` | Number of partitions for query execution. Increasing partitions can increase concurrency. Defaults to the number of CPU cores on the system |
| `execution.time_zone` |  | The default time zone Some functions, e.g. `now`, return timestamps in this time zone. This is also used to interpret timezone-naive timestamps in comparisons and subtraction with timezone-aware timestamps. |
| `execution.use_row_number_estimates_to_optimize_partitioning` | `false` | Should DataFusion use row number estimates at the input to decide whether increasing parallelism is beneficial or not. By default, only exact row numbers (not estimates) are used for this decision. Setting this flag to `true` will likely produce better plans. if the source of statistics is accurate. We plan to make this the default in the future. |
| `explain.analyze_categories` | `all` | Which metric categories to include in "EXPLAIN ANALYZE" output. Comma-separated list of: "rows", "bytes", "timing", "uncategorized". Use "none" to show plan structure only, or "all" (default) to show everything. Metrics without a declared category are treated as "uncategorized". |
| `explain.analyze_level` | `dev` | Verbosity level for "EXPLAIN ANALYZE". Default is "dev" "summary" shows common metrics for high-level insights. "dev" provides deep operator-level introspection for developers. |
| `explain.format` | `indent` | Display format of explain. Default is "indent". When set to "tree", it will print the plan in a tree-rendered format. |
| `explain.logical_plan_only` | `false` | When set to true, the explain statement will only print logical plans |
| `explain.physical_plan_only` | `false` | When set to true, the explain statement will only print physical plans |
| `explain.show_schema` | `false` | When set to true, the explain statement will print schema information |
| `explain.show_sizes` | `true` | When set to true, the explain statement will print the partition sizes |
| `explain.show_statistics` | `false` | When set to true, the explain statement will print operator statistics for physical plans |
| `explain.tree_maximum_render_width` | `240` | (format=tree only) Maximum total width of the rendered tree. When set to 0, the tree will have no width limit. |
| `format.date_format` | `%Y-%m-%d` | Date format for date arrays |
| `format.datetime_format` | `%Y-%m-%dT%H:%M:%S%.f` | Format for DateTime arrays |
| `format.duration_format` | `pretty` | Duration format. Can be either `"pretty"` or `"ISO8601"` |
| `format.null` |  | Format string for nulls |
| `format.safe` | `true` | If set to `true` any formatting errors will be written to the output instead of being converted into a [`std::fmt::Error`] |
| `format.time_format` | `%H:%M:%S%.f` | Time format for time arrays |
| `format.timestamp_format` | `%Y-%m-%dT%H:%M:%S%.f` | Timestamp format for timestamp arrays |
| `format.timestamp_tz_format` |  | Timestamp format for timestamp with timezone arrays. When `None`, ISO 8601 format is used. |
| `format.types_info` | `false` | Show types in visual representation batches |
| `optimizer.allow_symmetric_joins_without_pruning` | `true` | Should DataFusion allow symmetric hash joins for unbounded data sources even when its inputs do not have any ordering or filtering If the flag is not enabled, the SymmetricHashJoin operator will be unable to prune its internal buffers, resulting in certain join types - such as Full, Left, LeftAnti, LeftSemi, Right, RightAnti, and RightSemi - being produced only at the end of the execution. This is not typical in stream processing. Additionally, without proper design for long runner execution, all types of joins may encounter out-of-memory errors. |
| `optimizer.default_filter_selectivity` | `20` | The default filter selectivity used by Filter Statistics when an exact selectivity cannot be determined. Valid values are between 0 (no selectivity) and 100 (all rows are selected). |
| `optimizer.enable_aggregate_dynamic_filter_pushdown` | `true` | When set to true, the optimizer will attempt to push down Aggregate dynamic filters into the file scan phase. |
| `optimizer.enable_distinct_aggregation_soft_limit` | `true` | When set to true, the optimizer will push a limit operation into grouped aggregations which have no aggregate expressions, as a soft limit, emitting groups once the limit is reached, before all rows in the group are read. |
| `optimizer.enable_dynamic_filter_pushdown` | `true` | When set to true attempts to push down dynamic filters generated by operators (TopK, Join & Aggregate) into the file scan phase. For example, for a query such as `SELECT * FROM t ORDER BY timestamp DESC LIMIT 10`, the optimizer will attempt to push down the current top 10 timestamps that the TopK operator references into the file scans. This means that if we already have 10 timestamps in the year 2025 any files that only have timestamps in the year 2024 can be skipped / pruned at various stages in the scan. The config will suppress `enable_join_dynamic_filter_pushdown`, `enable_topk_dynamic_filter_pushdown` & `enable_aggregate_dynamic_filter_pushdown` So if you disable `enable_topk_dynamic_filter_pushdown`, then enable `enable_dynamic_filter_pushdown`, the `enable_topk_dynamic_filter_pushdown` will be overridden. |
| `optimizer.enable_join_dynamic_filter_pushdown` | `true` | When set to true, the optimizer will attempt to push down Join dynamic filters into the file scan phase. |
| `optimizer.enable_leaf_expression_pushdown` | `true` | When set to true, the optimizer will extract leaf expressions (such as `get_field`) from filter/sort/join nodes into projections closer to the leaf table scans, and push those projections down towards the leaf nodes. |
| `optimizer.enable_physical_uncorrelated_scalar_subquery` | `true` | When set to true, uncorrelated scalar subqueries are left in the logical plan and executed by `ScalarSubqueryExec` during physical execution. When set to false, all scalar subqueries (including uncorrelated ones) are rewritten to left joins by the `ScalarSubqueryToJoin` optimizer rule. Note disabling this option is not recommended. It restores pre <https://github.com/apache/datafusion/pull/21240> behavior, which silently produces incorrect results for multi-row subqueries and does not support scalar subqueries in ORDER BY / JOIN ON / aggregate-function arguments. This option is intended as a temporary escape hatch for distributed execution frameworks and is planned to be removed in a future DataFusion release. |
| `optimizer.enable_piecewise_merge_join` | `false` | When set to true, piecewise merge join is enabled. PiecewiseMergeJoin is currently experimental. Physical planner will opt for PiecewiseMergeJoin when there is only one range filter. |
| `optimizer.enable_round_robin_repartition` | `true` | When set to true, the physical plan optimizer will try to add round robin repartitioning to increase parallelism to leverage more CPU cores |
| `optimizer.enable_sort_pushdown` | `true` | Enable sort pushdown optimization. When enabled, attempts to push sort requirements down to data sources that can natively handle them (e.g., by reversing file/row group read order). Returns **inexact ordering**: Sort operator is kept for correctness, but optimized input enables early termination for TopK queries (ORDER BY ... LIMIT N), providing significant speedup. Memory: No additional overhead (only changes read order). Future: Will add option to detect perfectly sorted data and eliminate Sort completely. Default: true |
| `optimizer.enable_topk_aggregation` | `true` | When set to true, the optimizer will attempt to perform limit operations during aggregations, if possible |
| `optimizer.enable_topk_dynamic_filter_pushdown` | `true` | When set to true, the optimizer will attempt to push down TopK dynamic filters into the file scan phase. |
| `optimizer.enable_topk_repartition` | `true` | When set to true, the optimizer will push TopK (Sort with fetch) below hash repartition when the partition key is a prefix of the sort key, reducing data volume before the shuffle. |
| `optimizer.enable_unions_to_filter` | `false` | When set to true, the logical optimizer will rewrite `UNION DISTINCT` branches that read from the same source and differ only by filter predicates into a single branch with a combined filter. This optimization is conservative and only applies when the branches share the same source and compatible wrapper nodes such as identical projections or aliases. |
| `optimizer.enable_window_limits` | `true` | When set to true, the optimizer will attempt to push limit operations past window functions, if possible |
| `optimizer.enable_window_topn` | `false` | When set to true, the optimizer will replace Filter(rn<=K) → Window(ROW_NUMBER) → Sort patterns with a PartitionedTopKExec that maintains per-partition heaps, avoiding a full sort of the input. When the window partition key has low cardinality, enabling this optimization can improve performance. However, for high cardinality keys, it may cause regressions in both memory usage and runtime. |
| `optimizer.expand_views_at_output` | `false` | When set to true, if the returned type is a view type then the output will be coerced to a non-view. Coerces `Utf8View` to `LargeUtf8`, and `BinaryView` to `LargeBinary`. |
| `optimizer.filter_null_join_keys` | `false` | When set to true, the optimizer will insert filters before a join between a nullable and non-nullable column to filter out nulls on the nullable side. This filter can add additional overhead when the file format does not fully support predicate push down. |
| `optimizer.hash_join_inlist_pushdown_max_distinct_values` | `150` | Maximum number of distinct values (rows) in the build side of a hash join to be pushed down as an InList expression for dynamic filtering. Build sides with more rows than this will use hash table lookups instead. Set to 0 to always use hash table lookups. This provides an additional limit beyond `hash_join_inlist_pushdown_max_size` to prevent very large IN lists that might not provide much benefit over hash table lookups. This uses the deduplicated row count once the build side has been evaluated. The default is 150 values per partition. This is inspired by Trino's `max-filter-keys-per-column` setting. See: <https://trino.io/docs/current/admin/dynamic-filtering.html#dynamic-filter-collection-thresholds> |
| `optimizer.hash_join_inlist_pushdown_max_size` | `131072` | Maximum size in bytes for the build side of a hash join to be pushed down as an InList expression for dynamic filtering. Build sides larger than this will use hash table lookups instead. Set to 0 to always use hash table lookups. InList pushdown can be more efficient for small build sides because it can result in better statistics pruning as well as use any bloom filters present on the scan side. InList expressions are also more transparent and easier to serialize over the network in distributed uses of DataFusion. On the other hand InList pushdown requires making a copy of the data and thus adds some overhead to the build side and uses more memory. This setting is per-partition, so we may end up using `hash_join_inlist_pushdown_max_size` * `target_partitions` memory. The default is 128kB per partition. This should allow point lookup joins (e.g. joining on a unique primary key) to use InList pushdown in most cases but avoids excessive memory usage or overhead for larger joins. |
| `optimizer.hash_join_single_partition_threshold` | `4194304` | The maximum estimated size in bytes for one input side of a HashJoin will be collected into a single partition |
| `optimizer.hash_join_single_partition_threshold_rows` | `131072` | The maximum estimated size in rows for one input side of a HashJoin will be collected into a single partition |
| `optimizer.join_reordering` | `true` | When set to true, the physical plan optimizer may swap join inputs based on statistics. When set to false, statistics-driven join input reordering is disabled and the original join order in the query is used. |
| `optimizer.max_passes` | `3` | The logical optimizer applies rules in order for up to `max_passes` passes, stopping early if a pass leaves the plan unchanged or repeats an earlier plan. The physical optimizer always runs in one pass. |
| `optimizer.prefer_existing_sort` | `false` | When true, DataFusion will opportunistically remove sorts when the data is already sorted, (i.e. setting `preserve_order` to true on `RepartitionExec` and using `SortPreservingMergeExec`) When false, DataFusion will maximize plan parallelism using `RepartitionExec` even if this requires subsequently resorting data using a `SortExec`. |
| `optimizer.prefer_existing_union` | `false` | When set to true, the optimizer will not attempt to convert Union to Interleave |
| `optimizer.prefer_hash_join` | `true` | When set to true, the physical plan optimizer will prefer HashJoin over SortMergeJoin. HashJoin can work more efficiently than SortMergeJoin but consumes more memory |
| `optimizer.preserve_file_partitions` | `0` | Minimum number of distinct partition values required to group files by their Hive partition column values (enabling output partitioning declaration). How the option is used: - preserve_file_partitions=0: Disable it. - preserve_file_partitions=1: Always enable it. - preserve_file_partitions=N, actual file partitions=M: Only enable when M >= N. This threshold preserves I/O parallelism when file partitioning is below it. Note: This may reduce parallelism, rooting from the I/O level, if the number of distinct partitions is less than the target_partitions. |
| `optimizer.repartition_aggregations` | `true` | Should DataFusion repartition data using the aggregate keys to execute aggregates in parallel using the provided `target_partitions` level |
| `optimizer.repartition_file_min_size` | `1048576` | Minimum total file size in bytes for file-group byte-range splitting to fire. Files (or merged file groups) smaller than this stay as one partition. Lower values produce more, smaller partitions — better at filling `target_partitions` worth of cores when files are modestly sized, at the cost of slightly more per-partition open / metadata-load overhead. |
| `optimizer.repartition_file_scans` | `true` | When set to `true`, datasource partitions will be repartitioned to achieve maximum parallelism. This applies to both in-memory partitions and FileSource's file groups (1 group is 1 partition). For FileSources, only Parquet and CSV formats are currently supported. If set to `true` for a FileSource, all files will be repartitioned evenly (i.e., a single large file might be partitioned into smaller chunks) for parallel scanning. If set to `false` for a FileSource, different files will be read in parallel, but repartitioning won't happen within a single file. If set to `true` for an in-memory source, all memtable's partitions will have their batches repartitioned evenly to the desired number of `target_partitions`. Repartitioning can change the total number of partitions and batches per partition, but does not slice the initial record tables provided to the MemTable on creation. |
| `optimizer.repartition_joins` | `true` | Should DataFusion repartition data using the join keys to execute joins in parallel using the provided `target_partitions` level |
| `optimizer.repartition_sorts` | `true` | Should DataFusion execute sorts in a per-partition fashion and merge afterwards instead of coalescing first and sorting globally. With this flag is enabled, plans in the form below ```text "SortExec: [a@0 ASC]", " CoalescePartitionsExec", " RepartitionExec: partitioning=RoundRobinBatch(8), input_partitions=1", ``` would turn into the plan below which performs better in multithreaded environments ```text "SortPreservingMergeExec: [a@0 ASC]", " SortExec: [a@0 ASC]", " RepartitionExec: partitioning=RoundRobinBatch(8), input_partitions=1", ``` |
| `optimizer.repartition_windows` | `true` | Should DataFusion repartition data using the partitions keys to execute window functions in parallel using the provided `target_partitions` level |
| `optimizer.skip_failed_rules` | `false` | When set to true, the logical plan optimizer will produce warning messages if any optimization rules produce errors and then proceed to the next rule. When set to false, any rules that produce errors will cause the query to fail |
| `optimizer.subset_repartition_threshold` | `4` | Partition count threshold for subset satisfaction optimization. When the current partition count is >= this threshold, DataFusion will skip repartitioning if the required partitioning expression is a subset of the current partition expression such as Hash(a) satisfies Hash(a, b). When the current partition count is < this threshold, DataFusion will repartition to increase parallelism even when subset satisfaction applies. Set to 0 to always repartition (disable subset satisfaction optimization). Set to a high value to always use subset satisfaction. Example (subset_repartition_threshold = 4): ```text Hash([a]) satisfies Hash([a, b]) because (Hash([a, b]) is subset of Hash([a]) If current partitions (3) < threshold (4), repartition: AggregateExec: mode=FinalPartitioned, gby=[a, b], aggr=[SUM(x)] RepartitionExec: partitioning=Hash([a, b], 8), input_partitions=3 AggregateExec: mode=Partial, gby=[a, b], aggr=[SUM(x)] DataSourceExec: file_groups={...}, output_partitioning=Hash([a], 3) If current partitions (8) >= threshold (4), use subset satisfaction: AggregateExec: mode=SinglePartitioned, gby=[a, b], aggr=[SUM(x)] DataSourceExec: file_groups={...}, output_partitioning=Hash([a], 8) ``` |
| `optimizer.top_down_join_key_reordering` | `true` | When set to true, the physical plan optimizer will run a top down process to reorder the join keys |
| `optimizer.use_statistics_registry` | `false` | (Deprecated) Ignored: the physical plan optimizer always consults the session's pluggable `StatisticsRegistry` (register providers on the `SessionState`; with none it is a no-op). |
| `runtime.file_statistics_cache_limit` | `20M` | Maximum memory to use for file statistics cache. Supports suffixes K (kilobytes), M (megabytes), and G (gigabytes) or '0' for 0. Example: '2G' for 2 gigabytes. |
| `runtime.list_files_cache_limit` | `1M` | Maximum memory to use for list files cache. Supports suffixes K (kilobytes), M (megabytes), and G (gigabytes) or '0' for 0. Example: '2G' for 2 gigabytes. |
| `runtime.list_files_cache_ttl` |  | TTL (time-to-live) of the entries in the list file cache. Supports units m (minutes), and s (seconds). Example: '2m' for 2 minutes. |
| `runtime.max_spill_merge_fan_in` | `0` | Maximum number of spill files opened by one external merge pass. Use 0 for unlimited. Values below 2 still use 2 so a merge can make progress. |
| `runtime.max_temp_directory_size` | `100G` | Maximum temporary file directory size. Supports suffixes K (kilobytes), M (megabytes), and G (gigabytes) or '0' for 0. Example: '2G' for 2 gigabytes. |
| `runtime.memory_limit` | `unlimited` | Maximum memory limit for query execution. Supports suffixes K (kilobytes), M (megabytes), and G (gigabytes) or '0' for 0. Example: '2G' for 2 gigabytes. |
| `runtime.metadata_cache_limit` | `50M` | Maximum memory to use for file metadata cache such as Parquet metadata. Supports suffixes K (kilobytes), M (megabytes), and G (gigabytes) or '0' for 0. Example: '2G' for 2 gigabytes. |
| `runtime.temp_directory` |  | The path to the temporary file directory. |
| `spark.map_key_dedup_policy` | `EXCEPTION` | Policy for handling duplicate keys in Spark-compatible map-construction functions (`map_from_arrays`, `map_from_entries`, `str_to_map`). Mirrors Spark's [`spark.sql.mapKeyDedupPolicy`](https://github.com/apache/spark/blob/cf3a34e19dfcf70e2d679217ff1ba21302212472/sql/catalyst/src/main/scala/org/apache/spark/sql/internal/SQLConf.scala#L4961): - `EXCEPTION` (default): raise `[DUPLICATED_MAP_KEY]` at runtime on any duplicate key. - `LAST_WIN`: keep the last occurrence of each duplicate key. Values are case-insensitive. |
| `sql_parser.collect_spans` | `false` | When set to true, the source locations relative to the original SQL query (i.e. [`Span`](https://docs.rs/sqlparser/latest/sqlparser/tokenizer/struct.Span.html)) will be collected and recorded in the logical plan nodes. |
| `sql_parser.default_null_ordering` | `nulls_max` | Specifies the default null ordering for query results. There are 4 options: - `nulls_max`: Nulls appear last in ascending order. - `nulls_min`: Nulls appear first in ascending order. - `nulls_first`: Nulls always be first in any order. - `nulls_last`: Nulls always be last in any order. By default, `nulls_max` is used to follow Postgres's behavior. postgres rule: <https://www.postgresql.org/docs/current/queries-order.html> |
| `sql_parser.dialect` | `generic` | Configure the SQL dialect used by DataFusion's parser; supported values include: Generic, MySQL, PostgreSQL, Hive, SQLite, Snowflake, Redshift, MsSQL, ClickHouse, BigQuery, Ansi, DuckDB, Databricks, Spark. |
| `sql_parser.enable_ident_normalization` | `true` | When set to true, SQL parser will normalize ident (convert ident to lowercase when not quoted) |
| `sql_parser.enable_options_value_normalization` | `false` | When set to true, SQL parser will normalize options value (convert value to lowercase). Note that this option is ignored and will be removed in the future. All case-insensitive values are normalized automatically. |
| `sql_parser.enable_subquery_sort_elimination` | `true` | When set to true, DataFusion may remove `ORDER BY` clauses from subqueries or CTEs during SQL planning when their ordering cannot affect the result, such as when no `LIMIT` or other order-sensitive operator depends on them. Disable this option to preserve explicit subquery ordering in the planned query. |
| `sql_parser.map_string_types_to_utf8view` | `true` | If true, string types (VARCHAR, CHAR, Text, and String) are mapped to `Utf8View` during SQL planning. If false, they are mapped to `Utf8`. Default is true. |
| `sql_parser.parse_float_as_decimal` | `false` | When set to true, SQL parser will parse float as decimal type |
| `sql_parser.recursion_limit` | `51` | Specifies the recursion depth limit when parsing complex SQL Queries |
| `sql_parser.support_varchar_with_length` | `true` | If true, permit lengths for `VARCHAR` such as `VARCHAR(20)`, but ignore the length. If false, error if a `VARCHAR` with a length is specified. The Arrow type system does not have a notion of maximum string length and thus DataFusion can not enforce such limits. |

## datafusion-typescript/arrow

- **`and(l, r, n)`** Three-valued AND.
- **`arith(op, l, r, n, checked?)`** Evaluates `l op r`. Both operands must already have types that `arithmeticType` accepts.
- **`batchRows(b, o?)`** The rows of a batch as objects.
- **`cast(d, t, opts?)`** Arrow-compatible cast. Set `safe` to turn conversion errors into nulls. The default reports an error.
- **`castVector(v, t, opts?)`** Converts all values to another type, as `CAST` does. With `safe`, as `TRY_CAST` does.
- **`compare(op, l, r, n)`** `l op r` over two columns or scalars of one type. Null operands give null.
- **`concat(parts, type?)`** Joins vectors of one type end to end.
- **`concatBatches(schema, batches)`** Puts batches of the same schema after each other.
- **`distinctFrom(l, r, n, negated)`** SQL `IS [NOT] DISTINCT FROM` with a boolean result for every pair, including nulls.
- **`Field`** A named, typed column slot.
- **`formatBatches(batches, schema, opts?, types?)`** Prints batches as an ASCII table, the way DataFusion's `show()` does.
- **`formatter(t, opts?)`** Builds a formatter for non-null values of a type; nested nulls print as `opts.null`.
- **`formatValue(t, v, opts?)`** Formats a value using `opts.null` for null. During table rendering, `safe` displays formatting exceptions as `ERROR: ...` and continues.
- **`IntervalValue`** An Arrow interval. DayTime intervals keep their milliseconds in `nanos`.
- **`IpcFileReader`** Reads the file format, which gives access to batches in any order.
- **`IpcStreamReader`** Reads the streaming format.
- **`IpcWriter`** Writes the stream or the file format. The schema goes out with the first call.
- **`isBinary(t)`** Whether a type holds bytes, in any layout.
- **`isDecimal(t)`** Whether a type is a decimal of any width.
- **`isFloat(t)`** Whether a type is a floating-point number.
- **`isInteger(t)`** Whether a type is a signed or unsigned integer.
- **`isList(t)`** Whether a type is a list, in any layout.
- **`isNested(t)`** Whether a type has children: lists, structs, maps and unions.
- **`isNumeric(t)`** Whether a type is an integer, a floating-point number or a decimal.
- **`isString(t)`** Whether a type holds text, in any layout.
- **`isTemporal(t)`** Whether a type is a date, time, timestamp, duration or interval.
- **`negate(v)`** Arithmetic negation. For the minimum signed integer, a column preserves the value and a scalar raises an overflow error.
- **`not(v)`** SQL's `NOT`: null stays null.
- **`or(l, r, n)`** Three-valued OR.
- **`RecordBatch`** A slice of a table: equal-length columns plus their schema.
- **`Scalar`** A single typed value.
- **`Schema`** An ordered list of fields plus metadata.
- **`sortIndices(cols, n)`** Row positions in sorted order. Equal rows keep their input order.
- **`take(v, idx, nullable?)`** The rows of `v` at the positions `idx`. With `nullable`, a negative position gives a null.
- **`typeEquals(a, b)`** Whether two types are the same in all parameters.
- **`typeToString(t)`** Arrow's `Display` for a data type, e.g. `Timestamp(ns, "UTC")` or `List(Int64)`.
- **`UnionValue`** The value of a union slot.
- **`Vector`** An immutable column of values of one Arrow type.
- **`vectorOf(type, values)`** Makes a column of a type from JavaScript values: the same ones that rows have, with dates, objects and arrays.
- **`vectorValues(v, o?, name?)`** The values of a column as rows show them.

Types: `ArithOp`, `CastOptions`, `CmpOp`, `Data`, `DataType`, `Datum`, `FormatOptions`, `IntervalUnit`, `IpcCompression`, `IpcReadOptions`, `IpcWriteOptions`, `Metadata`, `Raw`, `SortColumn`, `SortOptions`, `TimeUnit`, `Typed`, `TypeKind`, `UnionMode`, `ValueOf`.

## datafusion-typescript/files

- **`arrowSchemaOf(meta, o?)`** The Arrow schema of a file and, per top-level field, the tree that describes how to read it.
- **`AvroReader`** Reads an Avro object container file from pieces of its bytes. `AvroReader.open` reads the header.
- **`avroSchemaOf(schema)`** The Avro schema of an Arrow schema, as DataFusion writes it.
- **`AvroWriter`** Writes one block for each batch.
- **`BloomFilter`** A split block Bloom filter that identifies column chunks worth checking and conclusively rules out the rest.
- **`CsvWriter`** Turns batches into the text of a CSV file.
- **`decompress(chunks, kind)`** Decompresses a stream. Files made of several concatenated streams are read to the end.
- **`FileSink`** Writes a file on disk, gathering small chunks.
- **`FileSource`** A file on disk. Close it when done.
- **`inferAvroSchema(chunks)`** The Arrow schema of an Avro file. Reads its header only.
- **`inferCsvSchema(chunks, options?, maxRows?)`** Infers the names and types of the columns from up to `maxRows` records (1000 by default). With 0 every column is text.
- **`inferJsonSchema(chunks, options?, maxRows?)`** Finds the schema of a JSON file from its first `maxRows` objects, and says how many it looked at.
- **`IpcFileReader`** Reads the file format, which gives access to batches in any order.
- **`IpcStreamReader`** Reads the streaming format.
- **`IpcWriter`** Writes the stream or the file format. The schema goes out with the first call.
- **`JsonWriter`** Turns batches into the text of a JSON file.
- **`LocalStore`** The files on the disk of this computer.
- **`MemorySink`** Collects everything in memory.
- **`MemorySource`** A file that is in memory.
- **`openParquet(source, options?)`** Opens a Parquet file: reads its metadata and works out its Arrow schema.
- **`ParquetFile`** A Parquet file that is open, as `openParquet` gives it. `read` gives the rows in batches.
- **`ParquetWriter`** Writes a Parquet file batch by batch. A row group is kept in memory, compressed, until it is complete. Call `write` and `close` one after the other, awaiting each.
- **`RowGroup`** A row group and what its metadata says about its columns.
- **`toParquetSchema(s, name?)`** The Parquet schema that columns of an Arrow schema are written with.
- **`writeParquet(sink, schema, batches, options?)`** Writes batches as a whole Parquet file and closes the sink.

Types: `AvroCodec`, `AvroReadOptions`, `AvroWriteOptions`, `ByteSink`, `ByteSource`, `Codec`, `ColumnChunkMeta`, `ColumnStatistics`, `ColumnWriteOptions`, `Compression`, `CsvInferOptions`, `CsvOptions`, `CsvQuoteStyle`, `CsvReadOptions`, `CsvWriteOptions`, `Encoding`, `EncryptionKey`, `FileDecryption`, `FileEncryption`, `FileInfo`, `FileMeta`, `FileStore`, `IpcCompression`, `IpcReadOptions`, `IpcWriteOptions`, `JsonInputOptions`, `JsonOptions`, `JsonReadOptions`, `JsonWriteOptions`, `LeafColumn`, `LogicalType`, `OpenOptions`, `PageStatistics`, `ParquetWriteOptions`, `PhysicalType`, `RangeSource`, `RowGroupMeta`, `RowRange`, `SchemaNode`.

## datafusion-typescript/engine

For those who extend the engine. These follow the engine's own structure and may change between minor versions.

- **`analyzePlan(plan, state, options)`** Resolves the types of a plan, as every plan needs before it can run.
- **`Config`** The settings of a session, as `SET` and `SHOW` see them.
- **`DataSource`** An immutable source of rows for `DataSourceExec`. It declares the operations it can perform for the plan.
- **`DataSourceExec`** Reads the rows of a `DataSource`: files or batches in memory.
- **`DFSchema`** A schema whose fields may carry the name of the table they come from.
- **`Engine`** Takes a statement through its stages: text, logical plan, optimized plan, operators, rows. `SessionContext` is built on it.
- **`EquivalenceProperties`** Everything known about the output of a plan. Treat it as immutable once a plan holds it; `clone()` before changing it.
- **`ExecutionPlan`** An immutable physical operator. Rules create new plans to update inputs or settings.
- **`FairSpillPool`** Splits what others leave evenly between the operators that can write to disk.
- **`FunctionRegistry`** The functions that a session finds by name.
- **`FunctionTable`** Functions by name and alias.
- **`GreedyMemoryPool`** Gives memory to whoever asks first. This is what `datafusion.runtime.memory_limit` sets up.
- **`ListingTable`** A table made of files in one format. Its folders are listed again for every query.
- **`MemoryCatalog`** A catalog whose schemas are kept in memory.
- **`MemoryReservation`** The memory one operator holds. Get one from `TaskContext.reserve`, which gives it back when the query ends.
- **`MemorySchema`** A schema whose tables are kept in memory.
- **`MemTable`** A table held in memory, in one or more partitions.
- **`optimizePlan(plan, state, options?)`** Makes a plan ready to run and as cheap as possible.
- **`Parser`** Parses SQL statements into the syntax tree.
- **`PlanProperties`** What holds for the output of a plan.
- **`planText(p, verbose?, depth?)`** One line per operator, as EXPLAIN shows them.
- **`SessionState`** Everything a session knows: settings, catalogs, functions and prepared statements.
- **`StreamingTable`** A table whose rows are made when a query reads them.
- **`StreamingTableExec`** Reads rows from code, one stream for each partition.
- **`TableRef`** A possibly qualified table name.
- **`TaskContext`** What a query needs while it runs. Every run of a plan has its own, which also holds the operators' working state.
- **`TrackingPool`** Adds the largest memory consumers to the pool’s allocation error reports.
- **`UnboundedMemoryPool`** Grants every memory reservation.
- **`ViewTable`** A named query. The optimizer replaces scans of it with the query itself.

Types: `Accumulator`, `AggregateArgs`, `AggregateFunction`, `CallContext`, `CatalogProvider`, `ColumnStatistics`, `DisplayFormat`, `Distribution`, `FilterSupport`, `FunctionDoc`, `FunctionSession`, `HigherOrderFunction`, `ListingTableOptions`, `LogicalPlan`, `MemoryPool`, `MemTableOptions`, `Partitioning`, `PartitionStream`, `PhysicalExpr`, `QualifiedField`, `ReturnArgs`, `ScalarFunction`, `ScanRequest`, `SchemaProvider`, `SettingEntry`, `SettingKey`, `Statement`, `Statistics`, `StreamingOptions`, `StreamingTableOptions`, `SyntaxFunctions`, `TableFunction`, `TableProvider`, `VariableProvider`, `WindowArgs`, `WindowEvaluator`, `WindowFunction`, `WindowPartition`, `WindowRows`.
