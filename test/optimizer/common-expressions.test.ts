import { testRule } from '../support/optimize.ts';

const TABLES = [
  'CREATE TABLE t (a BIGINT, b BIGINT, c VARCHAR, d DOUBLE)',
  'CREATE TABLE u (a BIGINT, x BIGINT, y BIGINT)',
  'CREATE TABLE l (a BIGINT, xs BIGINT[], st STRUCT<p BIGINT, q BIGINT>)',
];

testRule('common_sub_expression_eliminate', TABLES, `
SELECT a + b AS x, a + b AS y FROM t
  Projection: __common_expr_1 AS x, __common_expr_1 AS y
    Projection: t.a + t.b AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT (a + b) * 2, (a + b) * 3 FROM t
  Projection: __common_expr_1 AS t.a + t.b * Int64(2), __common_expr_1 AS t.a + t.b * Int64(3)
    Projection: t.a + t.b AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT a + b AS x, b + a AS y FROM t
  Projection: __common_expr_1 AS x, __common_expr_1 AS y
    Projection: t.a + t.b AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT a - b AS x, b - a AS y FROM t
  (same)

SELECT (a + b) * 2 AS x, 2 * (b + a) AS y FROM t
  Projection: __common_expr_1 AS x, __common_expr_1 AS y
    Projection: (t.a + t.b) * Int64(2) AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT a = b AS x, b = a AS y, a <> b AS z, b <> a AS w FROM t
  Projection: __common_expr_1 AS x, __common_expr_1 AS y, __common_expr_2 AS z, __common_expr_2 AS w
    Projection: t.b = t.a AS __common_expr_1, t.b != t.a AS __common_expr_2, t.a, t.b, t.c, t.d
      TableScan: t

SELECT a < b AS x, b > a AS y FROM t
  Projection: __common_expr_1 AS x, __common_expr_1 AS y
    Projection: t.b > t.a AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT a AS x, a AS y, 1 AS o, 1 AS p FROM t
  (same)

SELECT random() AS x, random() AS y FROM t
  (same)

SELECT random() + a AS x, random() + a AS y FROM t
  Projection: random() + __common_expr_1 AS x, random() + __common_expr_1 AS y
    Projection: CAST(t.a AS Float64) AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT abs(a) + 1 AS z, abs(a) + 2 AS w FROM t
  Projection: __common_expr_1 + Int64(1) AS z, __common_expr_1 + Int64(2) AS w
    Projection: abs(t.a) AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT * FROM t WHERE a + b > 1 AND a + b < 5
  Projection: t.a, t.b, t.c, t.d
    Projection: t.a, t.b, t.c, t.d
      Filter: __common_expr_1 > Int64(1) AND __common_expr_1 < Int64(5)
        Projection: t.a + t.b AS __common_expr_1, t.a, t.b, t.c, t.d
          TableScan: t

SELECT * FROM t WHERE a + b > 1 AND a * b > 2 AND a * b < 9
  (same)

SELECT * FROM t WHERE a > 1 AND (a * b > 2 OR a * b < 0)
  (same)

SELECT a > 1 AND b * 2 > 1 AS x, b * 2 AS y FROM t
  Projection: t.a > Int64(1) AND __common_expr_1 > Int64(1) AS x, __common_expr_1 AS y
    Projection: t.b * Int64(2) AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT a > 1 OR b * 2 > 1 AS x, a > 2 OR b * 2 > 3 AS y FROM t
  (same)

SELECT CASE WHEN a > 1 THEN a * b ELSE a * b + 1 END FROM t
  (same)

SELECT CASE WHEN a * b > 1 THEN a * b ELSE 1 END FROM t
  Projection: CASE WHEN __common_expr_1 AS t.a * t.b > Int64(1) THEN __common_expr_1 AS t.a * t.b ELSE Int64(1) END
    Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT CASE a * b WHEN 1 THEN 2 WHEN a * b THEN 3 END FROM t
  Projection: CASE __common_expr_1 AS t.a * t.b WHEN Int64(1) THEN Int64(2) WHEN __common_expr_1 AS t.a * t.b THEN Int64(3) END
    Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT CASE WHEN a > 1 THEN a * b END AS x, a * b AS y FROM t
  Projection: CASE WHEN t.a > Int64(1) THEN __common_expr_1 END AS x, __common_expr_1 AS y
    Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT coalesce(a * b, a * b + 1), coalesce(1, a - b) FROM t
  Projection: CASE WHEN __common_expr_1 IS NOT NULL THEN __common_expr_1 ELSE __common_expr_1 + Int64(1) END AS coalesce(t.a * t.b,t.a * t.b + Int64(1)), Int64(1) AS coalesce(Int64(1),t.a - t.b)
    Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT sum(a * b), avg(a * b) FROM t
  Projection: sum(t.a * t.b), avg(t.a * t.b)
    Aggregate: groupBy=[[]], aggr=[[sum(__common_expr_1 AS t.a * t.b), avg(CAST(__common_expr_1 AS t.a * t.b AS Float64))]]
      Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
        TableScan: t

SELECT sum(a) + 1, sum(a) + 2 FROM t
  (same)

SELECT a * b, sum(a * b) FROM t GROUP BY a * b
  Projection: t.a * t.b, sum(t.a * t.b)
    Aggregate: groupBy=[[__common_expr_1 AS t.a * t.b]], aggr=[[sum(__common_expr_1 AS t.a * t.b)]]
      Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
        TableScan: t

SELECT a + b, count(*) FROM t GROUP BY a + b, (a + b) * 2
  Projection: t.a + t.b, count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[__common_expr_1 AS t.a + t.b, __common_expr_1 AS t.a + t.b * Int64(2)]], aggr=[[count(Int64(1))]]
      Projection: t.a + t.b AS __common_expr_1, t.a, t.b, t.c, t.d
        TableScan: t

SELECT sum(a) FILTER (WHERE a * b > 1), sum(d) FILTER (WHERE a * b > 1) FROM t
  Projection: sum(t.a) FILTER (WHERE t.a * t.b > Int64(1)), sum(t.d) FILTER (WHERE t.a * t.b > Int64(1))
    Aggregate: groupBy=[[]], aggr=[[sum(t.a) FILTER (WHERE __common_expr_1 AS t.a * t.b > Int64(1)) AS sum(t.a) FILTER (WHERE t.a * t.b > Int64(1)), sum(t.d) FILTER (WHERE __common_expr_1 AS t.a * t.b > Int64(1)) AS sum(t.d) FILTER (WHERE t.a * t.b > Int64(1))]]
      Projection: t.a * t.b > Int64(1) AS __common_expr_1, t.a, t.b, t.c, t.d
        TableScan: t

SELECT sum(a * b) FILTER (WHERE a * b > 1) FROM t
  Projection: sum(t.a * t.b) FILTER (WHERE t.a * t.b > Int64(1))
    Aggregate: groupBy=[[]], aggr=[[sum(__common_expr_1 AS t.a * t.b) FILTER (WHERE __common_expr_1 AS t.a * t.b > Int64(1)) AS sum(t.a * t.b) FILTER (WHERE t.a * t.b > Int64(1))]]
      Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
        TableScan: t

SELECT a, b, sum(a * b), max(a * b) FROM t GROUP BY GROUPING SETS ((a), (b))
  Projection: t.a, t.b, sum(t.a * t.b), max(t.a * t.b)
    Aggregate: groupBy=[[GROUPING SETS ((t.a), (t.b))]], aggr=[[sum(__common_expr_1 AS t.a * t.b), max(__common_expr_1 AS t.a * t.b)]]
      Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
        TableScan: t

SELECT sum(a * b) OVER (ORDER BY c), max(a * b) OVER (ORDER BY d) FROM t
  Projection: sum(t.a * t.b) ORDER BY [t.c ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, max(t.a * t.b) ORDER BY [t.d ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    Projection: t.a, t.b, t.c, t.d, sum(t.a * t.b) ORDER BY [t.c ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, max(t.a * t.b) ORDER BY [t.d ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
      WindowAggr: windowExpr=[[max(__common_expr_1 AS t.a * t.b) ORDER BY [t.d ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
        WindowAggr: windowExpr=[[sum(__common_expr_1 AS t.a * t.b) ORDER BY [t.c ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
          Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
            TableScan: t

SELECT sum(a * b) OVER (ORDER BY c), sum(a * b) OVER (ORDER BY c) + 1 FROM t
  (same)

SELECT sum(d) OVER (PARTITION BY a * b), max(d) OVER (PARTITION BY a * b ORDER BY c) FROM t
  Projection: sum(t.d) PARTITION BY [t.a * t.b] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING, max(t.d) PARTITION BY [t.a * t.b] ORDER BY [t.c ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    Projection: t.a, t.b, t.c, t.d, max(t.d) PARTITION BY [t.a * t.b] ORDER BY [t.c ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, sum(t.d) PARTITION BY [t.a * t.b] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
      WindowAggr: windowExpr=[[sum(t.d) PARTITION BY [__common_expr_1 AS t.a * t.b] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
        WindowAggr: windowExpr=[[max(t.d) PARTITION BY [__common_expr_1 AS t.a * t.b] ORDER BY [t.c ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
          Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
            TableScan: t

SELECT * FROM t ORDER BY a * b, a * b + 1
  Projection: t.a, t.b, t.c, t.d
    Sort: __common_expr_1 AS t.a * t.b ASC NULLS LAST, __common_expr_1 AS t.a * t.b + Int64(1) ASC NULLS LAST
      Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
        Projection: t.a, t.b, t.c, t.d
          TableScan: t

SELECT * FROM t ORDER BY a * b DESC, -(a * b) LIMIT 3
  Projection: t.a, t.b, t.c, t.d
    Sort: __common_expr_1 AS t.a * t.b DESC NULLS FIRST, (- __common_expr_1 AS t.a * t.b) ASC NULLS LAST, fetch=3
      Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
        Projection: t.a, t.b, t.c, t.d
          TableScan: t

SELECT * FROM (SELECT a * b AS x, a * b + 1 AS y FROM t) WHERE x + y > 1 AND x + y < 9
  Projection: x, y
    Projection: __common_expr_1 AS x, __common_expr_1 + Int64(1) AS y
      Projection: t.a * t.b AS __common_expr_1, t.a, t.b, t.c, t.d
        Projection: t.a, t.b, t.c, t.d
          Filter: __common_expr_2 > Int64(1) AND __common_expr_2 < Int64(9)
            Projection: __common_expr_3 + __common_expr_3 + Int64(1) AS __common_expr_2, t.a, t.b, t.c, t.d
              Projection: t.a * t.b AS __common_expr_3, t.a, t.b, t.c, t.d
                TableScan: t

SELECT * FROM t JOIN u ON t.a + 1 = u.x AND t.a + 1 > u.y
  (same)

SELECT get_field(st, 'p') AS x, get_field(st, 'p') + 1 AS y, get_field(st, 'p') + 1 AS z FROM l
  Projection: get_field(l.st, Utf8("p")) AS x, __common_expr_1 AS y, __common_expr_1 AS z
    Projection: get_field(l.st, Utf8("p")) + Int64(1) AS __common_expr_1, l.a, l.xs, l.st
      TableScan: l

SELECT a FROM t WHERE a > (SELECT max(x + y) + min(x + y) FROM u)
  (same)

SELECT CAST(a AS VARCHAR) || 'x', CAST(a AS VARCHAR) || 'y' FROM t
  Projection: __common_expr_1 || Utf8View("x") AS t.a || Utf8("x"), __common_expr_1 || Utf8View("y") AS t.a || Utf8("y")
    Projection: CAST(t.a AS Utf8View) AS __common_expr_1, t.a, t.b, t.c, t.d
      TableScan: t

SELECT a * b IS NULL AS x, a * b IS NULL AS y, a * b IS NOT NULL AS z FROM t
  Projection: __common_expr_1 AS x, __common_expr_1 AS y, __common_expr_2 IS NOT NULL AS z
    Projection: __common_expr_3 IS NULL AS __common_expr_1, __common_expr_3 AS __common_expr_2, t.a, t.b, t.c, t.d
      Projection: t.a * t.b AS __common_expr_3, t.a, t.b, t.c, t.d
        TableScan: t

SELECT upper(c) AS p, upper(c) || 'y' AS q FROM t UNION ALL SELECT c, c AS e FROM t
  Union
    Projection: __common_expr_1 AS p, __common_expr_1 || Utf8View("y") AS q
      Projection: upper(t.c) AS __common_expr_1, t.a, t.b, t.c, t.d
        TableScan: t
    Projection: t.c AS p, t.c AS q
      TableScan: t
`);

testRule('common_sub_expression_eliminate', [...TABLES, "SET datafusion.sql_parser.dialect = 'databricks'"], `
SELECT array_transform(xs, x -> x * 2 + 1) AS p, array_transform(xs, x -> x * 2 + 1) AS q FROM l
  (same)

SELECT array_transform(xs, x -> x * 2 + (a + 1)) AS p, a + 1 AS q FROM l
  Projection: array_transform(l.xs, (x) -> x * Int64(2) + __common_expr_1) AS p, __common_expr_1 AS q
    Projection: l.a + Int64(1) AS __common_expr_1, l.a, l.xs, l.st
      TableScan: l
`);
