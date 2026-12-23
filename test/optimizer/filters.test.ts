import { testRule } from '../support/optimize.ts';

const TABLES = [
  'CREATE TABLE t (a BIGINT, b BIGINT, c VARCHAR, d DOUBLE)',
  'CREATE TABLE u (a BIGINT, x BIGINT, y BIGINT)',
  'CREATE TABLE l (a BIGINT, xs BIGINT[], st STRUCT<p BIGINT, q BIGINT>)',
];

testRule('push_down_filter', TABLES, `
SELECT * FROM t WHERE a > 1
  (same)

SELECT * FROM t WHERE a > 1 AND a > 5
  Projection: t.a, t.b, t.c, t.d
    Filter: t.a > Int64(5)
      TableScan: t

SELECT * FROM t WHERE a > 1 AND a < 0
  Projection: t.a, t.b, t.c, t.d
    EmptyRelation: rows=0

SELECT * FROM t WHERE a = 3 AND a > 1 AND b <> a
  Projection: t.a, t.b, t.c, t.d
    Filter: t.b != t.a AND t.a = Int64(3)
      TableScan: t

SELECT * FROM t WHERE 3 < a AND a <= 9 AND a <> 20 AND a <> 5
  Projection: t.a, t.b, t.c, t.d
    Filter: t.a != Int64(5) AND t.a > Int64(3) AND t.a <= Int64(9)
      TableScan: t

SELECT * FROM t WHERE (a > 5 OR b = 1) AND a < 3
  Projection: t.a, t.b, t.c, t.d
    Filter: t.b = Int64(1) AND t.a < Int64(3)
      TableScan: t

SELECT * FROM t WHERE (a = 1 AND a = 2) OR b = 1
  Projection: t.a, t.b, t.c, t.d
    Filter: t.b = Int64(1)
      TableScan: t

SELECT * FROM t WHERE c LIKE 'a%b' AND a > b
  Projection: t.a, t.b, t.c, t.d
    Filter: t.b < t.a AND t.c LIKE Utf8View("a%b")
      TableScan: t

SELECT * FROM t WHERE abs(a) > 1 AND a > b AND random() > 0.5
  (same)

SELECT * FROM (SELECT * FROM t WHERE a > b) WHERE a > b AND a > 7
  Projection: t.a, t.b, t.c, t.d
    Projection: t.a, t.b, t.c, t.d
      Filter: t.b < t.a AND t.a > Int64(7)
        TableScan: t

SELECT * FROM (SELECT a + 1 AS z, b FROM t) WHERE z > 2 AND b > 3
  Projection: z, t.b
    Projection: t.a + Int64(1) AS z, t.b
      Filter: t.a + Int64(1) > Int64(2) AND t.b > Int64(3)
        TableScan: t

SELECT * FROM (SELECT random() AS r, b FROM t) WHERE r > 0.5 AND b > 3
  Projection: r, t.b
    Filter: r > Float64(0.5)
      Projection: random() AS r, t.b
        Filter: t.b > Int64(3)
          TableScan: t

SELECT * FROM (SELECT a AS z FROM t) s WHERE s.z > 2
  Projection: s.z
    SubqueryAlias: s
      Projection: t.a AS z
        Filter: t.a > Int64(2)
          TableScan: t

SELECT * FROM (SELECT DISTINCT a, b FROM t) WHERE a > 1
  Projection: t.a, t.b
    Aggregate: groupBy=[[t.a, t.b]], aggr=[[]]
      Projection: t.a, t.b
        Filter: t.a > Int64(1)
          TableScan: t

SELECT * FROM (SELECT DISTINCT ON (a) a, b FROM t ORDER BY a, b) WHERE b > 1
  Projection: t.a, t.b
    Projection: first_value(t.a) ORDER BY [t.a ASC NULLS LAST, t.b ASC NULLS LAST] AS a, first_value(t.b) ORDER BY [t.a ASC NULLS LAST, t.b ASC NULLS LAST] AS b
      Sort: t.a ASC NULLS LAST
        Filter: first_value(t.b) ORDER BY [t.a ASC NULLS LAST, t.b ASC NULLS LAST] > Int64(1)
          Aggregate: groupBy=[[t.a]], aggr=[[first_value(t.a) ORDER BY [t.a ASC NULLS LAST, t.b ASC NULLS LAST], first_value(t.b) ORDER BY [t.a ASC NULLS LAST, t.b ASC NULLS LAST]]]
            TableScan: t

SELECT * FROM (SELECT * FROM t ORDER BY a) WHERE a > 1
  Projection: t.a, t.b, t.c, t.d
    Projection: t.a, t.b, t.c, t.d
      Filter: t.a > Int64(1)
        TableScan: t

SELECT * FROM (SELECT * FROM t ORDER BY a LIMIT 3) WHERE a > 1
  (same)

SELECT * FROM (SELECT * FROM t LIMIT 3) WHERE a > 1
  Projection: t.a, t.b, t.c, t.d
    Projection: t.a, t.b, t.c, t.d
      Filter: t.a > Int64(1)
        Limit: skip=0, fetch=3
          TableScan: t, fetch=3

SELECT * FROM (SELECT * FROM t OFFSET 3) WHERE a > 1
  (same)

SELECT * FROM (SELECT a, b FROM t UNION ALL SELECT x, y FROM u) WHERE a > 1
  Projection: a, b
    Union
      Projection: t.a, t.b
        Filter: t.a > Int64(1)
          TableScan: t
      Projection: u.x AS a, u.y AS b
        Filter: u.x > Int64(1)
          TableScan: u

SELECT * FROM (SELECT a, b FROM t UNION ALL SELECT x, y FROM u) s WHERE s.b > 1
  Projection: s.a, s.b
    SubqueryAlias: s
      Union
        Projection: t.a, t.b
          Filter: t.b > Int64(1)
            TableScan: t
        Projection: u.x AS a, u.y AS b
          Filter: u.y > Int64(1)
            TableScan: u

SELECT * FROM (SELECT a, b, sum(d) AS s FROM t GROUP BY a, b) WHERE a > 1 AND s > 2 AND a > b
  Projection: t.a, t.b, s
    Projection: t.a, t.b, sum(t.d) AS s
      Filter: sum(t.d) > Float64(2)
        Aggregate: groupBy=[[t.a, t.b]], aggr=[[sum(t.d)]]
          Filter: t.a > Int64(1) AND t.b < t.a
            TableScan: t

SELECT a + 1, count(*) FROM t GROUP BY a + 1 HAVING a + 1 > 5
  Projection: t.a + Int64(1), count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[t.a + Int64(1)]], aggr=[[count(Int64(1))]]
      Filter: t.a + Int64(1) > Int64(5)
        TableScan: t

SELECT * FROM (SELECT random() AS r, count(*) FROM t GROUP BY random()) WHERE r > 0.5
  Projection: r, count(*)
    Projection: random() AS r, count(Int64(1)) AS count(*)
      Filter: random() > Float64(0.5)
        Aggregate: groupBy=[[random()]], aggr=[[count(Int64(1))]]
          TableScan: t

SELECT * FROM (SELECT a, b, sum(d) FROM t GROUP BY CUBE (a, b)) WHERE a > 1
  Projection: t.a, t.b, sum(t.d)
    Projection: t.a, t.b, sum(t.d)
      Filter: t.a > Int64(1)
        Aggregate: groupBy=[[CUBE (t.a, t.b)]], aggr=[[sum(t.d)]]
          TableScan: t

SELECT * FROM (SELECT a, b, sum(d) OVER (PARTITION BY a) AS s FROM t) WHERE a > 1 AND b > 2 AND s > 3
  Projection: t.a, t.b, s
    Projection: t.a, t.b, sum(t.d) PARTITION BY [t.a] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS s
      Filter: t.b > Int64(2) AND sum(t.d) PARTITION BY [t.a] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING > Float64(3)
        WindowAggr: windowExpr=[[sum(t.d) PARTITION BY [t.a] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
          Filter: t.a > Int64(1)
            TableScan: t

SELECT * FROM (SELECT a, b, sum(d) OVER (PARTITION BY a, b) AS s, count(*) OVER (PARTITION BY a) AS n FROM t) WHERE a > 1 AND b > 2
  Projection: t.a, t.b, s, n
    Projection: t.a, t.b, sum(t.d) PARTITION BY [t.a, t.b] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS s, count(Int64(1)) PARTITION BY [t.a] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS count(*) PARTITION BY [t.a] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS n
      Filter: t.b > Int64(2)
        WindowAggr: windowExpr=[[count(Int64(1)) PARTITION BY [t.a] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
          WindowAggr: windowExpr=[[sum(t.d) PARTITION BY [t.a, t.b] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
            Filter: t.a > Int64(1)
              TableScan: t

SELECT * FROM (SELECT a, b, sum(d) OVER (PARTITION BY a + b) AS s FROM t) WHERE a + b > 1
  Projection: t.a, t.b, s
    Projection: t.a, t.b, sum(t.d) PARTITION BY [t.a + t.b] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS s
      WindowAggr: windowExpr=[[sum(t.d) PARTITION BY [t.a + t.b] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
        Filter: t.a + t.b > Int64(1)
          TableScan: t

SELECT * FROM (SELECT a, unnest(xs) AS x FROM l) WHERE a > 1 AND x > 2
  Projection: l.a, x
    Projection: l.a, __unnest_placeholder(l.xs,depth=1) AS UNNEST(l.xs) AS x
      Filter: __unnest_placeholder(l.xs,depth=1) > Int64(2)
        Unnest: lists[__unnest_placeholder(l.xs)|depth=1] structs[]
          Projection: l.a, l.xs AS __unnest_placeholder(l.xs)
            Filter: l.a > Int64(1)
              TableScan: l

SELECT * FROM (SELECT a, unnest(st) FROM l) WHERE a > 1
  Projection: l.a, l.st.p, l.st.q
    Projection: l.a, __unnest_placeholder(l.st).p AS l.st.p, __unnest_placeholder(l.st).q AS l.st.q
      Unnest: lists[] structs[__unnest_placeholder(l.st)]
        Projection: l.a, l.st AS __unnest_placeholder(l.st)
          Filter: l.a > Int64(1)
            TableScan: l

SELECT * FROM t JOIN u ON t.b = u.x WHERE t.d > 1 AND u.y > 2
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Inner Join: t.b = u.x
      Filter: t.d > Float64(1)
        TableScan: t
      Filter: u.y > Int64(2)
        TableScan: u

SELECT * FROM t JOIN u ON t.b = u.x WHERE t.b > 1
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Inner Join: t.b = u.x
      Filter: t.b > Int64(1)
        TableScan: t
      Filter: u.x > Int64(1)
        TableScan: u

SELECT * FROM t JOIN u ON t.b = u.x AND t.a > 3 AND u.y > t.a
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Inner Join: t.b = u.x Filter: u.y > t.a
      Filter: t.a > Int64(3)
        TableScan: t
      TableScan: u

SELECT * FROM t JOIN u ON t.b = u.x WHERE t.a > u.y
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Inner Join: t.b = u.x Filter: u.y < t.a
      TableScan: t
      TableScan: u

SELECT * FROM t JOIN u ON t.b = u.x WHERE (t.a = 1 AND u.y = 2) OR (t.a = 3 AND u.y = 4)
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Inner Join: t.b = u.x Filter: t.a = Int64(1) AND u.y = Int64(2) OR t.a = Int64(3) AND u.y = Int64(4)
      Filter: t.a = Int64(1) OR t.a = Int64(3)
        TableScan: t
      Filter: u.y = Int64(2) OR u.y = Int64(4)
        TableScan: u

SELECT * FROM t JOIN u ON t.b = u.x WHERE (t.a = 1 AND u.y = 2) OR t.a = 3
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Inner Join: t.b = u.x Filter: t.a = Int64(1) AND u.y = Int64(2) OR t.a = Int64(3)
      Filter: t.a = Int64(1) OR t.a = Int64(3)
        TableScan: t
      TableScan: u

SELECT * FROM t LEFT JOIN u ON t.b = u.x WHERE t.b > 1
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Left Join: t.b = u.x
      Filter: t.b > Int64(1)
        TableScan: t
      Filter: u.x > Int64(1)
        TableScan: u

SELECT * FROM t LEFT JOIN u ON t.b = u.x WHERE t.a > 1 AND u.y IS NULL
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Filter: u.y IS NULL
      Left Join: t.b = u.x
        Filter: t.a > Int64(1)
          TableScan: t
        TableScan: u

SELECT * FROM t LEFT JOIN u ON t.b = u.x AND t.a > 1 AND u.y > 2
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Left Join: t.b = u.x Filter: t.a > Int64(1)
      TableScan: t
      Filter: u.y > Int64(2)
        TableScan: u

SELECT * FROM t LEFT JOIN u ON t.b = u.x AND t.b > 1
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Left Join: t.b = u.x Filter: t.b > Int64(1)
      TableScan: t
      Filter: u.x > Int64(1)
        TableScan: u

SELECT * FROM t LEFT JOIN u ON t.b = u.x WHERE t.b IS NULL OR t.b > 5
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Left Join: t.b = u.x
      Filter: t.b IS NULL OR t.b > Int64(5)
        TableScan: t
      TableScan: u

SELECT * FROM t LEFT JOIN u ON t.b = u.x WHERE (t.a = 1 AND u.y IS NULL) OR (t.a = 3 AND u.x IS NULL)
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Filter: t.a = Int64(1) AND u.y IS NULL OR t.a = Int64(3) AND u.x IS NULL
      Left Join: t.b = u.x
        Filter: t.a = Int64(1) OR t.a = Int64(3)
          TableScan: t
        TableScan: u

SELECT * FROM t RIGHT JOIN u ON t.b = u.x WHERE u.x > 1 AND t.a IS NULL
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Filter: t.a IS NULL
      Right Join: t.b = u.x
        Filter: t.b > Int64(1)
          TableScan: t
        Filter: u.x > Int64(1)
          TableScan: u

SELECT * FROM t RIGHT JOIN u ON t.b = u.x AND t.a > 1 AND u.y > 2 AND u.x > 3
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Right Join: t.b = u.x Filter: u.y > Int64(2) AND u.x > Int64(3)
      Filter: t.b > Int64(3) AND t.a > Int64(1)
        TableScan: t
      TableScan: u

SELECT * FROM t FULL JOIN u ON t.b = u.x AND t.a > 1 AND u.y > 2
  (same)

SELECT * FROM t FULL JOIN u ON t.b = u.x WHERE t.b IS NULL
  (same)

SELECT * FROM t LEFT SEMI JOIN u ON t.b = u.x AND t.b > 1 AND u.y > 2
  Projection: t.a, t.b, t.c, t.d
    LeftSemi Join: t.b = u.x
      Filter: t.b > Int64(1)
        TableScan: t
      Filter: u.x > Int64(1) AND u.y > Int64(2)
        TableScan: u

SELECT * FROM t LEFT ANTI JOIN u ON t.b = u.x AND t.b > 1 AND u.y > 2
  Projection: t.a, t.b, t.c, t.d
    LeftAnti Join: t.b = u.x Filter: t.b > Int64(1)
      TableScan: t
      Filter: u.y > Int64(2)
        TableScan: u

SELECT * FROM t LEFT ANTI JOIN u ON t.b = u.x WHERE t.b > 1
  Projection: t.a, t.b, t.c, t.d
    LeftAnti Join: t.b = u.x
      Filter: t.b > Int64(1)
        TableScan: t
      Filter: u.x > Int64(1)
        TableScan: u

SELECT * FROM t RIGHT SEMI JOIN u ON t.b = u.x WHERE u.x > 1
  Projection: u.a, u.x, u.y
    RightSemi Join: t.b = u.x
      Filter: t.b > Int64(1)
        TableScan: t
      Filter: u.x > Int64(1)
        TableScan: u

SELECT * FROM t RIGHT ANTI JOIN u ON t.b = u.x AND u.x > 1 AND t.a > 1
  Projection: u.a, u.x, u.y
    RightAnti Join: t.b = u.x Filter: u.x > Int64(1)
      Filter: t.a > Int64(1)
        TableScan: t
      TableScan: u

SELECT * FROM t WHERE b NOT IN (SELECT x FROM u WHERE y > 1) AND b > 4
  Projection: t.a, t.b, t.c, t.d
    LeftAnti Join: t.b = __correlated_sq_1.x null_aware
      Filter: t.b > Int64(4)
        TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.x
          Filter: u.y > Int64(1)
            TableScan: u

SELECT * FROM t WHERE b IN (SELECT x FROM u) AND b > 4
  Projection: t.a, t.b, t.c, t.d
    LeftSemi Join: t.b = __correlated_sq_1.x
      Filter: t.b > Int64(4)
        TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.x
          Filter: u.x > Int64(4)
            TableScan: u

SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.x = t.b) OR a > 1
  (same)

SELECT * FROM t, u WHERE t.a > 1 AND t.b < u.x
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Inner Join:  Filter: u.x > t.b
      Filter: t.a > Int64(1)
        TableScan: t
      TableScan: u

SELECT * FROM t WHERE a > (SELECT max(x) FROM u) AND b > 1
  Projection: t.a, t.b, t.c, t.d
    Filter: t.b > Int64(1) AND t.a > (<subquery>)
      Subquery:
        Projection: max(u.x)
          Aggregate: groupBy=[[]], aggr=[[max(u.x)]]
            TableScan: u
      TableScan: t

SELECT * FROM (VALUES (1, 2), (3, 4)) WHERE column1 > 1
  (same)

SELECT * FROM (SELECT get_field(st, 'p') AS p, a FROM l) WHERE p > 1 AND a > 2
  Projection: p, l.a
    Filter: p > Int64(1)
      Projection: get_field(l.st, Utf8("p")) AS p, l.a
        Filter: l.a > Int64(2)
          TableScan: l

WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT * FROM r WHERE n > 2
  Projection: r.n
    SubqueryAlias: r
      Filter: n > Int64(2)
        RecursiveQuery: is_distinct=false
          Projection: Int64(1) AS n
            EmptyRelation: rows=1
          Projection: r.n + Int64(1)
            Filter: r.n < Int64(5)
              TableScan: r
`);
