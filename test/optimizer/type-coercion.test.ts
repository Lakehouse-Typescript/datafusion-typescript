import { testRule } from '../support/optimize.ts';

const TABLES = [
  `CREATE TABLE t AS SELECT arrow_cast(1, 'Int8') AS i8, arrow_cast(1, 'Int32') AS i32, 1 AS i64, arrow_cast(1, 'UInt32') AS u32, arrow_cast(1, 'UInt64') AS u64, arrow_cast(1, 'Float32') AS f32, 1.5 AS f64,
    arrow_cast(1, 'Decimal128(10, 2)') AS dec, 'x' AS s, arrow_cast('x', 'Utf8View') AS sv, arrow_cast('x', 'Dictionary(Int32, Utf8)') AS dict, true AS b, arrow_cast('x', 'Binary') AS bin`,
  `CREATE TABLE d AS SELECT DATE '2024-01-01' AS day, arrow_cast('2024-01-01', 'Date64') AS day64, TIMESTAMP '2024-01-01' AS ts, arrow_cast('2024-01-01', 'Timestamp(Second, Some("UTC"))') AS tz, INTERVAL '1 day' AS iv, TIME '10:00:00' AS tm,
    arrow_cast('10:00:00', 'Time32(Second)') AS tm32, arrow_cast('10:00:00', 'Time32(Millisecond)') AS tm32ms, arrow_cast('10:00:00', 'Time64(Microsecond)') AS tm64us, 1 AS n, arrow_cast(1, 'Int16') AS small, arrow_cast(1, 'Duration(Second)') AS dur`,
  'CREATE TABLE a (x INT, y BIGINT, z VARCHAR)', 'CREATE TABLE l AS SELECT [1, 2] AS xs, arrow_cast([1, 2], \'FixedSizeList(2, Int32)\') AS fixed',
];

testRule('type_coercion', TABLES, `
SELECT i8 + i32, i32 * f64, u64 - i64, dec / i32, s || i32 FROM t
  Projection: CAST(t.i8 AS Int32) + t.i32, CAST(t.i32 AS Float64) * t.f64, CAST(t.u64 AS Decimal128(20, 0)) - CAST(t.i64 AS Decimal128(20, 0)), t.dec / CAST(t.i32 AS Decimal128(10, 0)), t.s || CAST(t.i32 AS Utf8)
    TableScan: t

SELECT i32 = i64, i32 < f32, s = i32, dict = s, sv = s, dec > f64, u32 >= i32 FROM t
  Projection: CAST(t.i32 AS Int64) = t.i64, CAST(t.i32 AS Float32) < t.f32, CAST(t.s AS Int32) = t.i32, t.dict = CAST(t.s AS Dictionary(Int32, Utf8)), t.sv = CAST(t.s AS Utf8View), CAST(t.dec AS Decimal128(30, 15)) > CAST(t.f64 AS Decimal128(30, 15)), CAST(t.u32 AS Int64) >= CAST(t.i32 AS Int64)
    TableScan: t

SELECT b AND NULL, NOT b, NOT (i32 = 1), b IS TRUE, NULL IS NOT FALSE FROM t
  Projection: t.b AND CAST(NULL AS Boolean), NOT t.b, NOT CAST(t.i32 AS Int64) = Int64(1), t.b IS TRUE, CAST(NULL AS Boolean) IS NOT FALSE
    TableScan: t

SELECT i32 AND b FROM t
  ! Error during planning: Cannot infer common argument type for logical boolean operation Int32 AND Boolean

SELECT NOT s FROM t
  ! Error during planning: Unary operator 'NOT' requires a boolean expression, got Utf8

SELECT -i32, -f64 FROM t
  (same)

SELECT -s FROM t
  ! Error during planning: Unary operator '-' only supports signed numeric, interval and timestamp types

SELECT -u32 FROM t
  ! Error during planning: Unary operator '-' only supports signed numeric, interval and timestamp types

SELECT s LIKE sv, dict LIKE 'a%', dict ILIKE sv, s NOT LIKE NULL, s SIMILAR TO 'a', dict SIMILAR TO 'a' FROM t
  Projection: CAST(t.s AS Utf8View) LIKE t.sv, t.dict LIKE Utf8("a%"), t.dict ILIKE t.sv, t.s NOT LIKE CAST(NULL AS Utf8), t.s SIMILAR TO Utf8("a"), CAST(t.dict AS Utf8) SIMILAR TO Utf8("a")
    TableScan: t

SELECT i32 LIKE 'a' FROM t
  ! Error during planning: There isn't a common type to coerce Int32 and Utf8 in LIKE expression

SELECT i32 ILIKE 'a' FROM t
  ! Error during planning: There isn't a common type to coerce Int32 and Utf8 in ILIKE expression

SELECT i32 SIMILAR TO 'a' FROM t
  ! Error during planning: There isn't a common type to coerce Int32 and Utf8 in SIMILAR TO expression

SELECT i32 BETWEEN 1 AND 2.5, s BETWEEN 1 AND 2, i32 NOT BETWEEN NULL AND i64 FROM t
  Projection: CAST(t.i32 AS Float64) BETWEEN CAST(Int64(1) AS Float64) AND Float64(2.5), CAST(t.s AS Int64) BETWEEN Int64(1) AND Int64(2), CAST(t.i32 AS Int64) NOT BETWEEN CAST(NULL AS Int64) AND t.i64
    TableScan: t

SELECT b BETWEEN 1 AND [2] FROM t
  ! Internal error: Failed to coerce types Boolean and Int64 in BETWEEN expression.

SELECT i32 BETWEEN 1 AND [2] FROM t
  ! Internal error: Failed to coerce types Int32, Int64 and List(Int64) in BETWEEN expression.

SELECT i32 IN (1, 2.5, i64), dict IN ('a', NULL), i32 IN (1, 2) FROM t
  Projection: CAST(t.i32 AS Float64) IN ([CAST(Int64(1) AS Float64), Float64(2.5), CAST(t.i64 AS Float64)]), t.dict IN ([CAST(Utf8("a") AS Dictionary(Int32, Utf8)), CAST(NULL AS Dictionary(Int32, Utf8))]), CAST(t.i32 AS Int64) IN ([Int64(1), Int64(2)])
    TableScan: t

SELECT i32 IN (1, [2]) FROM t
  ! Error during planning: Can not find compatible types to compare Int32 with [Int64, List(Int64)]

SELECT NOT (i32 IN (1)), NOT (s LIKE 'a'), NOT EXISTS (SELECT 1) FROM t
  Projection: CAST(t.i32 AS Int64) NOT IN ([Int64(1)]) AS NOT t.i32 IN Int64(1), t.s NOT LIKE Utf8("a") AS NOT t.s LIKE Utf8("a"), NOT EXISTS (<subquery>)
    Subquery:
      Projection: Int64(1)
        EmptyRelation: rows=1
    TableScan: t

SELECT i32 IN (SELECT y FROM a) AS p, i64 IN (SELECT x FROM a) AS q, i64 NOT IN (SELECT y FROM a) FROM t
  Projection: CAST(t.i32 AS Int64) IN (<subquery>) AS p, t.i64 IN (<subquery>) AS q, t.i64 NOT IN (<subquery>)
    Subquery:
      Projection: a.y
        TableScan: a
    Subquery:
      Projection: CAST(a.x AS Int64)
        TableScan: a
    Subquery:
      Projection: a.y
        TableScan: a
    TableScan: t

SELECT (i32, s) IN (SELECT y, z FROM a) FROM t
  Projection: struct(CAST(t.i32 AS Int64), CAST(t.s AS Utf8View)) IN (<subquery>)
    Subquery:
      Projection: a.y, a.z
        TableScan: a
    TableScan: t

SELECT i32 IN (SELECT make_array(x) FROM a) FROM t
  ! Error during planning: expr type Int32 can't cast to List(Int32) in InSubquery

SELECT i32 > ANY (SELECT y FROM a) FROM t
  Projection: CAST(t.i32 AS Int64) > ANY (<subquery>)
    Subquery:
      Projection: a.y
        TableScan: a
    TableScan: t

SELECT s > ALL (SELECT y FROM a) FROM t
  ! Error during planning: expr type Utf8 can't cast to Int64 in SetComparison

SELECT CASE WHEN b THEN i32 ELSE 1.5 END, CASE i32 WHEN 1 THEN 'a' WHEN i64 THEN s END, CASE WHEN NULL THEN 1 END, CASE i32 WHEN '1' THEN NULL END FROM t
  Projection: CASE WHEN t.b THEN CAST(t.i32 AS Float64) ELSE Float64(1.5) END, CASE CAST(t.i32 AS Int64) WHEN Int64(1) THEN Utf8("a") WHEN t.i64 THEN t.s END, CASE WHEN CAST(NULL AS Boolean) THEN Int64(1) END, CASE t.i32 WHEN CAST(Utf8("1") AS Int32) THEN NULL END
    TableScan: t

SELECT CASE WHEN b THEN i32 ELSE [1] END FROM t
  ! Error during planning: Failed to coerce then (Int32) and else (List(Int64)) to common types in CASE WHEN expression

SELECT CASE i32 WHEN [1] THEN 1 END FROM t
  ! Error during planning: Failed to coerce case (Int32) and when (List(Int64)) to common types in CASE WHEN expression

SELECT CASE WHEN s THEN 1 END, CASE WHEN i32 THEN 1 END FROM t
  Projection: CASE WHEN CAST(t.s AS Boolean) THEN Int64(1) END, CASE WHEN CAST(t.i32 AS Boolean) THEN Int64(1) END
    TableScan: t

SELECT abs('1')
  ! Error during planning: Function 'abs' expects Numeric but received String. No function matches the given name and argument types 'abs(Utf8)'. You might need to add explicit type casts.

SELECT sqrt(i32), coalesce(i32, i64, 1.5), concat(s, i32), substr(sv, 1), round(1) FROM t
  Projection: sqrt(CAST(t.i32 AS Float64)), coalesce(CAST(t.i32 AS Float64), CAST(t.i64 AS Float64), Float64(1.5)), concat(t.s, CAST(t.i32 AS Utf8)), substr(t.sv, Int64(1)), round(Int64(1))
    TableScan: t

SELECT nullif(i32, i64), greatest(i8, f32), date_trunc('day', '2024-01-01') FROM t
  Projection: nullif(CAST(t.i32 AS Int64), t.i64), greatest(CAST(t.i8 AS Float32), t.f32), date_trunc(Utf8("day"), TimestampNanosecond(1704067200000000000, None)) AS date_trunc(Utf8("day"),Utf8("2024-01-01"))
    TableScan: t

SELECT sum(i8), avg(i32), max(dict), sum(i32) FILTER (WHERE NULL), count(DISTINCT i32), corr(i32, dec) FROM t
  Projection: sum(t.i8), avg(t.i32), max(t.dict), sum(t.i32) FILTER (WHERE NULL), count(DISTINCT t.i32), corr(t.i32,t.dec)
    Aggregate: groupBy=[[]], aggr=[[sum(CAST(t.i8 AS Int64)), avg(CAST(t.i32 AS Float64)), max(CAST(t.dict AS Utf8)), sum(CAST(t.i32 AS Int64)) FILTER (WHERE CAST(NULL AS Boolean)) AS sum(t.i32) FILTER (WHERE NULL), count(DISTINCT t.i32), corr(CAST(t.i32 AS Float64), CAST(t.dec AS Float64))]]
      TableScan: t

SELECT sum(i32) OVER (ORDER BY i64), lag(i32, 1, 2.5) OVER (ORDER BY i64), avg(i8) OVER (PARTITION BY s) FROM t
  Projection: sum(t.i32) ORDER BY [t.i64 ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, lag(t.i32,Int64(1),Float64(2.5)) ORDER BY [t.i64 ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, avg(t.i8) PARTITION BY [t.s] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    WindowAggr: windowExpr=[[avg(CAST(t.i8 AS Float64)) PARTITION BY [t.s] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
      WindowAggr: windowExpr=[[sum(CAST(t.i32 AS Int64)) ORDER BY [t.i64 ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, lag(t.i32, Int64(1), Float64(2.5)) ORDER BY [t.i64 ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
        TableScan: t

SELECT ntile('2') OVER (ORDER BY i32) FROM t
  ! Error during planning: Failed to coerce arguments to satisfy a call to 'ntile' function: coercion from Utf8 to the signature Uniform(1, [UInt64, UInt32, UInt16, UInt8, Int64, Int32, Int16, Int8]) failed. No function matches the given name and argument types 'ntile(Utf8)'. You might need to add explicit type casts.

SELECT i8, sum(i32) FROM t GROUP BY i8, i32 + i64 HAVING sum(i32) > 1.5
  Projection: t.i8, sum(t.i32)
    Filter: CAST(sum(t.i32) AS Float64) > Float64(1.5)
      Aggregate: groupBy=[[t.i8, CAST(t.i32 AS Int64) + t.i64]], aggr=[[sum(CAST(t.i32 AS Int64))]]
        TableScan: t

SELECT i8 + i32, count(*) FROM t GROUP BY GROUPING SETS ((i8 + i32), ())
  Projection: t.i8 + t.i32, count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[GROUPING SETS ((CAST(t.i8 AS Int32) + t.i32), ())]], aggr=[[count(Int64(1))]]
      TableScan: t

SELECT * FROM t WHERE i32
  ! Error during planning: Cannot create filter with non-boolean predicate 't.i32' returning Int32

SELECT * FROM t WHERE NULL
  Projection: t.i8, t.i32, t.i64, t.u32, t.u64, t.f32, t.f64, t.dec, t.s, t.sv, t.dict, t.b, t.bin
    Filter: CAST(NULL AS Boolean)
      TableScan: t

SELECT * FROM t JOIN a ON t.i32 = a.y AND t.f32 > a.x
  Projection: t.i8, t.i32, t.i64, t.u32, t.u64, t.f32, t.f64, t.dec, t.s, t.sv, t.dict, t.b, t.bin, a.x, a.y, a.z
    Inner Join:  Filter: CAST(t.i32 AS Int64) = a.y AND t.f32 > CAST(a.x AS Float32)
      TableScan: t
      TableScan: a

SELECT * FROM t JOIN a ON t.i32
  ! Error during planning: Join condition must be boolean type, but got Int32

SELECT * FROM t LEFT JOIN a ON t.i64 = a.x + 1
  Projection: t.i8, t.i32, t.i64, t.u32, t.u64, t.f32, t.f64, t.dec, t.s, t.sv, t.dict, t.b, t.bin, a.x, a.y, a.z
    Left Join:  Filter: t.i64 = CAST(a.x AS Int64) + Int64(1)
      TableScan: t
      TableScan: a

SELECT x FROM a LIMIT '2'
  ! Error during planning: Expected LIMIT to be an integer or null, but got Utf8

SELECT x FROM a LIMIT CAST(2 AS INT) OFFSET CAST(1 AS SMALLINT)
  Limit: skip=CAST(CAST(Int64(1) AS Int16) AS Int64), fetch=CAST(CAST(Int64(2) AS Int32) AS Int64)
    Projection: a.x
      TableScan: a

SELECT x FROM a LIMIT NULL
  Limit: skip=0, fetch=CAST(NULL AS Int64)
    Projection: a.x
      TableScan: a

SELECT x FROM a OFFSET 1.5
  ! Error during planning: Expected OFFSET to be an integer or null, but got Float64

SELECT x FROM a UNION ALL SELECT y FROM a UNION ALL SELECT 1.5
  Union
    Projection: CAST(x AS Float64) AS x
      Union
        Projection: CAST(a.x AS Int64) AS x
          TableScan: a
        Projection: a.y AS x
          TableScan: a
    Projection: Float64(1.5) AS x
      EmptyRelation: rows=1

SELECT x, z FROM a UNION SELECT NULL, dict FROM t
  Distinct:
    Union
      Projection: a.x, a.z
        TableScan: a
      Projection: CAST(NULL AS Int32) AS x, CAST(t.dict AS Utf8View) AS z
        TableScan: t

SELECT x FROM a UNION ALL SELECT make_array(x) FROM a
  ! Error during planning: Incompatible inputs for Union: Previous inputs were of type Int32, but got incompatible type List(Int32) on column 'make_array(a.x)'

SELECT x FROM a UNION ALL BY NAME SELECT y AS x, z FROM a
  Union
    Projection: CAST(x AS Int64) AS x, CAST(NULL AS Utf8View) AS z
      Projection: a.x
        TableScan: a
    Projection: x, z
      Projection: a.y AS x, a.z
        TableScan: a
`);

testRule('type_coercion', TABLES, `
SELECT day + 1, day - n, n + day, day64 + small, day + iv, day - day FROM d
  Projection: d.day + CAST(CAST(Int64(1) * Int64(86400) AS Duration(s)) AS Interval(MonthDayNano)) AS d.day + Int64(1), d.day - CAST(CAST(d.n * Int64(86400) AS Duration(s)) AS Interval(MonthDayNano)) AS d.day - d.n, CAST(CAST(d.n * Int64(86400) AS Duration(s)) AS Interval(MonthDayNano)) + d.day AS d.n + d.day, d.day64 + CAST(CAST(CAST(d.small AS Int64) * Int64(86400) AS Duration(s)) AS Interval(MonthDayNano)) AS d.day64 + d.small, d.day + d.iv, d.day - d.day
    TableScan: d

SELECT ts - ts, ts + iv, ts - day, ts = day, day = '2024-01-01', '2024-01-01' < ts, tz = ts, tz > '2024-01-01' FROM d
  Projection: d.ts - d.ts, d.ts + d.iv, d.ts - CAST(d.day AS Timestamp(ns)), d.ts = CAST(d.day AS Timestamp(ns)), d.day = CAST(Utf8("2024-01-01") AS Date32), CAST(Utf8("2024-01-01") AS Timestamp(ns)) < d.ts, CAST(d.tz AS Timestamp(ns, "UTC")) = CAST(d.ts AS Timestamp(ns, "UTC")), CAST(d.tz AS Timestamp(ns, "UTC")) > CAST(Utf8("2024-01-01") AS Timestamp(ns, "UTC"))
    TableScan: d

SELECT ts + tm FROM d
  ! Error during planning: Cannot coerce arithmetic expression Timestamp(ns) + Time64(ns) to valid types

SELECT iv + tm, tm + iv, tm - tm FROM d
  Projection: d.iv + d.tm, d.tm + d.iv, CAST(CAST(CAST(d.tm AS Int64) AS Duration(ns)) AS Interval(MonthDayNano)) - CAST(CAST(CAST(d.tm AS Int64) AS Duration(ns)) AS Interval(MonthDayNano))
    TableScan: d

SELECT day + 1.5 FROM d
  ! Error during planning: Cannot coerce arithmetic expression Date32 + Float64 to valid types

SELECT day * 2 FROM d
  ! Error during planning: Cannot get result type for temporal operation Date32 * Int64: Invalid argument error: Invalid date arithmetic operation: Date32 * Interval(MonthDayNano)

SELECT dur + dur, ts + dur FROM d
  Projection: d.dur + d.dur, d.ts + CAST(d.dur AS Duration(ns))
    TableScan: d
`);

testRule('type_coercion', TABLES, `
SELECT sum(i32) OVER (ORDER BY i32 ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM t
  Projection: sum(t.i32) ORDER BY [t.i32 ASC NULLS LAST] ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING
    WindowAggr: windowExpr=[[sum(CAST(t.i32 AS Int64)) ORDER BY [t.i32 ASC NULLS LAST] ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING]]
      TableScan: t

SELECT sum(i32) OVER (ORDER BY i32 RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING), sum(i32) OVER (ORDER BY f64 RANGE 1.5 PRECEDING), sum(i32) OVER (ORDER BY dec RANGE 1 PRECEDING) FROM t
  Projection: sum(t.i32) ORDER BY [t.i32 ASC NULLS LAST] RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING, sum(t.i32) ORDER BY [t.f64 ASC NULLS LAST] RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW, sum(t.i32) ORDER BY [t.dec ASC NULLS LAST] RANGE BETWEEN 1 PRECEDING AND CURRENT ROW
    WindowAggr: windowExpr=[[sum(CAST(t.i32 AS Int64)) ORDER BY [t.dec ASC NULLS LAST] RANGE BETWEEN 1.00 PRECEDING AND CURRENT ROW AS sum(t.i32) ORDER BY [t.dec ASC NULLS LAST] RANGE BETWEEN 1 PRECEDING AND CURRENT ROW]]
      WindowAggr: windowExpr=[[sum(CAST(t.i32 AS Int64)) ORDER BY [t.f64 ASC NULLS LAST] RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW]]
        WindowAggr: windowExpr=[[sum(CAST(t.i32 AS Int64)) ORDER BY [t.i32 ASC NULLS LAST] RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING]]
          TableScan: t

SELECT sum(i32) OVER (ORDER BY i8 RANGE 1000 PRECEDING) FROM t
  Projection: sum(t.i32) ORDER BY [t.i8 ASC NULLS LAST] RANGE BETWEEN 1000 PRECEDING AND CURRENT ROW
    WindowAggr: windowExpr=[[sum(CAST(t.i32 AS Int64)) ORDER BY [t.i8 ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW AS sum(t.i32) ORDER BY [t.i8 ASC NULLS LAST] RANGE BETWEEN 1000 PRECEDING AND CURRENT ROW]]
      TableScan: t

SELECT sum(i32) OVER (ORDER BY i32 RANGE 'x' PRECEDING) FROM t
  ! Execution error: Cannot cast x to Int32

SELECT sum(n) OVER (ORDER BY day RANGE INTERVAL '1 month' PRECEDING), sum(n) OVER (ORDER BY ts RANGE '1 day' PRECEDING) FROM d
  Projection: sum(d.n) ORDER BY [d.day ASC NULLS LAST] RANGE BETWEEN 1 month PRECEDING AND CURRENT ROW, sum(d.n) ORDER BY [d.ts ASC NULLS LAST] RANGE BETWEEN 1 day PRECEDING AND CURRENT ROW
    WindowAggr: windowExpr=[[sum(d.n) ORDER BY [d.ts ASC NULLS LAST] RANGE BETWEEN IntervalMonthDayNano { months: 0, days: 1, nanoseconds: 0 } PRECEDING AND CURRENT ROW AS sum(d.n) ORDER BY [d.ts ASC NULLS LAST] RANGE BETWEEN 1 day PRECEDING AND CURRENT ROW]]
      WindowAggr: windowExpr=[[sum(d.n) ORDER BY [d.day ASC NULLS LAST] RANGE BETWEEN IntervalMonthDayNano { months: 1, days: 0, nanoseconds: 0 } PRECEDING AND CURRENT ROW AS sum(d.n) ORDER BY [d.day ASC NULLS LAST] RANGE BETWEEN 1 month PRECEDING AND CURRENT ROW]]
        TableScan: d

SELECT sum(n) OVER (ORDER BY iv RANGE UNBOUNDED PRECEDING) FROM d
  (same)

SELECT sum(n) OVER (ORDER BY tm RANGE '1 hour' PRECEDING) FROM d
  ! Error during planning: RANGE with offset PRECEDING/FOLLOWING is not supported for ORDER BY type Time64(ns)

SELECT sum(i32) OVER (ORDER BY s RANGE 1 PRECEDING) FROM t
  ! Error during planning: RANGE with offset PRECEDING/FOLLOWING is not supported for ORDER BY type Utf8

SELECT sum(i32) OVER (ORDER BY s RANGE UNBOUNDED PRECEDING), sum(i32) OVER (ORDER BY dict, bin), sum(i32) OVER (ORDER BY b) FROM t
  Projection: sum(t.i32) ORDER BY [t.s ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, sum(t.i32) ORDER BY [t.dict ASC NULLS LAST, t.bin ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, sum(t.i32) ORDER BY [t.b ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    WindowAggr: windowExpr=[[sum(CAST(t.i32 AS Int64)) ORDER BY [t.b ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
      WindowAggr: windowExpr=[[sum(CAST(t.i32 AS Int64)) ORDER BY [t.dict ASC NULLS LAST, t.bin ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
        WindowAggr: windowExpr=[[sum(CAST(t.i32 AS Int64)) ORDER BY [t.s ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
          TableScan: t

SELECT count(*) OVER (ORDER BY xs) FROM l
  (same)

SELECT count(*) OVER (ORDER BY i32 GROUPS 1 PRECEDING) FROM t
  (same)
`);

testRule('type_coercion', TABLES, `
SELECT * FROM t ASOF JOIN a MATCH_CONDITION (t.i32 >= a.y) ON t.i64 = a.x
  Projection: t.i8, t.i32, t.i64, t.u32, t.u64, t.f32, t.f64, t.dec, t.s, t.sv, t.dict, t.b, t.bin, a.x, a.y, a.z
    AsOf Join: match=[CAST(t.i32 AS Int64) >= a.y], constraint=On, on=[t.i64 = CAST(a.x AS Int64)]
      TableScan: t
      TableScan: a

SELECT * FROM d ASOF JOIN d AS e MATCH_CONDITION (d.day >= e.ts) USING (n)
  Projection: d.day, d.day64, d.ts, d.tz, d.iv, d.tm, d.tm32, d.tm32ms, d.tm64us, d.n, d.small, d.dur, e.day, e.day64, e.ts, e.tz, e.iv, e.tm, e.tm32, e.tm32ms, e.tm64us, e.small, e.dur
    AsOf Join: match=[CAST(d.day AS Timestamp(ns)) >= e.ts], constraint=Using, on=[d.n = e.n]
      TableScan: d
      SubqueryAlias: e
        TableScan: d

MERGE INTO a USING t ON a.x = t.i64 WHEN MATCHED AND t.f64 > a.y THEN UPDATE SET y = t.f64, z = t.i32 WHEN NOT MATCHED THEN INSERT (x, z) VALUES (t.i64, 5)
  Dml: op=[MergeInto] table=[a] on=[CAST(a.x AS Int64) = t.i64] clauses=[WHEN MATCHED AND t.f64 > CAST(a.y AS Float64) THEN UPDATE SET y = CAST(t.f64 AS Int64), z = CAST(t.i32 AS Utf8View), WHEN NOT MATCHED THEN INSERT (x, z) VALUES (CAST(t.i64 AS Int32), CAST(Int64(5) AS Utf8View))]
    TableScan: t

MERGE INTO a USING t ON a.x WHEN MATCHED THEN DELETE
  ! Error during planning: MERGE ON condition must be boolean type, but got Int32

MERGE INTO a USING t ON a.x = 1 WHEN MATCHED AND t.i32 THEN DELETE
  ! Error during planning: MERGE WHEN condition must be boolean type, but got Int32

INSERT INTO a SELECT i64, i32, s FROM t
  (same)
`);

testRule('type_coercion', [...TABLES, 'SET datafusion.optimizer.expand_views_at_output = true'], `
SELECT sv, i32 FROM t
  Projection: CAST(t.sv AS LargeUtf8) AS sv, t.i32
    TableScan: t

SELECT i32 FROM t
  (same)

SELECT arrow_cast(bin, 'BinaryView') AS v FROM t ORDER BY i32
  Projection: CAST(v AS LargeBinary) AS v
    Sort: t.i32 ASC NULLS LAST
      Projection: arrow_cast(t.bin, Utf8("BinaryView")) AS v, t.i32
        TableScan: t
`);

testRule('resolve_grouping_function', TABLES, `
SELECT x, grouping(x) FROM a GROUP BY x
  Projection: a.x, grouping(a.x)
    Projection: a.x, Int32(0) AS grouping(a.x)
      Aggregate: groupBy=[[a.x]], aggr=[[]]
        TableScan: a

SELECT x, y, grouping(x), grouping(y), grouping(x, y), grouping(y, x) FROM a GROUP BY ROLLUP (x, y)
  Projection: a.x, a.y, grouping(a.x), grouping(a.y), grouping(a.x,a.y), grouping(a.y,a.x)
    Projection: a.x, a.y, CAST(__grouping_id & UInt8(2) >> UInt8(1) AS Int32) AS grouping(a.x), CAST(__grouping_id & UInt8(1) AS Int32) AS grouping(a.y), CAST(__grouping_id & UInt8(3) AS Int32) AS grouping(a.x,a.y), CAST(__grouping_id & UInt8(2) >> UInt8(1) | __grouping_id & UInt8(1) << UInt8(1) AS Int32) AS grouping(a.y,a.x)
      Aggregate: groupBy=[[ROLLUP (a.x, a.y)]], aggr=[[]]
        TableScan: a

SELECT x, grouping(x) + 1 FROM a GROUP BY CUBE (x, y) HAVING grouping(y) = 0
  Projection: a.x, grouping(a.x) + Int64(1)
    Filter: grouping(a.y) = Int64(0)
      Projection: a.x, a.y, CAST(__grouping_id & UInt8(2) >> UInt8(1) AS Int32) AS grouping(a.x), CAST(__grouping_id & UInt8(1) AS Int32) AS grouping(a.y)
        Aggregate: groupBy=[[CUBE (a.x, a.y)]], aggr=[[]]
          TableScan: a

SELECT grouping(z) FROM a GROUP BY x
  ! Error during planning: Argument a.z to grouping function is not in grouping columns a.x

SELECT grouping() FROM a GROUP BY x
  ! Error during planning: 'grouping' does not support zero arguments. No function matches the given name and argument types 'grouping()'. You might need to add explicit type casts.

SELECT x, sum(y) FROM a GROUP BY x
  (same)
`);

testRule('type_coercion', [...TABLES, "SET datafusion.sql_parser.dialect = 'postgresql'"], `
WITH c AS MATERIALIZED (SELECT i32 + i64 AS n FROM t) SELECT * FROM c AS p JOIN c AS q ON p.n = q.n
  MaterializedCte: name=c
    SubqueryAlias: c
      Projection: CAST(t.i32 AS Int64) + t.i64 AS n
        TableScan: t
    Projection: p.n, q.n
      Inner Join:  Filter: p.n = q.n
        SubqueryAlias: p
          MaterializedCteScan: name=c
        SubqueryAlias: q
          MaterializedCteScan: name=c
`);

const LAMBDAS = [...TABLES, "SET datafusion.sql_parser.dialect = 'duckdb'"];
testRule('type_coercion', LAMBDAS, `
SELECT array_transform(xs, v -> v + 1), array_transform(fixed, v -> v * 2.5) FROM l
  Projection: array_transform(l.xs, (v) -> v + Int64(1)), array_transform(CAST(l.fixed AS List(Int32)), (v) -> CAST(v AS Float64) * Float64(2.5))
    TableScan: l
`);
testRule('resolve_lambda_variables', LAMBDAS, `
SELECT array_transform(fixed, v -> v + 1) FROM l
  (same)
`);
