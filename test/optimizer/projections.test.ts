import { testRule } from '../support/optimize.ts';

const TABLES = [
  'CREATE TABLE t (a INT, b INT, c VARCHAR, d DOUBLE)',
  'CREATE TABLE u (a INT, x INT, y INT)',
  'CREATE TABLE k (id INT NOT NULL, v INT, w INT, PRIMARY KEY (id))',
  'CREATE TABLE l (a INT, xs INT[], st STRUCT<p INT, q INT>)',
];

testRule('optimize_projections', TABLES, `
SELECT a FROM t
  TableScan: t projection=[a]

SELECT * FROM t
  TableScan: t projection=[a, b, c, d]

SELECT a FROM t WHERE b > 1
  Projection: t.a
    Filter: t.b > Int32(1)
      TableScan: t projection=[a, b]

SELECT count(*) FROM t
  Projection: count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
      TableScan: t projection=[]

SELECT a, a AS a2 FROM (SELECT * FROM t)
  Projection: t.a, t.a AS a2
    TableScan: t projection=[a]

SELECT x + 1 FROM (SELECT a + b AS x FROM t)
  Projection: CAST(t.a + t.b AS Int64) + Int64(1) AS x + Int64(1)
    TableScan: t projection=[a, b]

SELECT x + x FROM (SELECT a + b AS x FROM t)
  Projection: x + x
    Projection: t.a + t.b AS x
      TableScan: t projection=[a, b]

SELECT x, x AS y FROM (SELECT a AS x FROM t)
  Projection: t.a AS x, t.a AS y
    TableScan: t projection=[a]

SELECT r + 1 FROM (SELECT random() AS r, a FROM t)
  Projection: random() + Float64(1) AS r + Int64(1)
    TableScan: t projection=[]

SELECT x FROM (SELECT a AS x, b AS y FROM t) WHERE y > 1
  Projection: t.a AS x
    Filter: t.b > Int32(1)
      TableScan: t projection=[a, b]

SELECT a FROM (SELECT a, sum(b) OVER (), count(c) OVER (PARTITION BY d) FROM t)
  TableScan: t projection=[a]

SELECT a, s FROM (SELECT a, sum(b) OVER () AS s, count(c) OVER () FROM t)
  Projection: t.a, sum(t.b) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS s
    WindowAggr: windowExpr=[[sum(CAST(t.b AS Int64)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
      TableScan: t projection=[a, b]

SELECT a, s FROM (SELECT a, sum(b) AS s, count(c) FROM t GROUP BY a)
  Projection: t.a, sum(t.b) AS s
    Aggregate: groupBy=[[t.a]], aggr=[[sum(CAST(t.b AS Int64))]]
      TableScan: t projection=[a, b]

SELECT s FROM (SELECT a, sum(b) AS s FROM t GROUP BY a)
  Projection: sum(t.b) AS s
    Aggregate: groupBy=[[t.a]], aggr=[[sum(CAST(t.b AS Int64))]]
      TableScan: t projection=[a, b]

SELECT 1 FROM (SELECT count(*) FROM t)
  Projection: Int64(1)
    EmptyRelation: rows=1

SELECT id, v, sum(w) FROM k GROUP BY id, v
  Aggregate: groupBy=[[k.id, k.v]], aggr=[[sum(CAST(k.w AS Int64))]]
    TableScan: k projection=[id, v, w]

SELECT id, sum(w) FROM k GROUP BY id, v
  Aggregate: groupBy=[[k.id]], aggr=[[sum(CAST(k.w AS Int64))]]
    TableScan: k projection=[id, w]

SELECT v, sum(w) FROM k GROUP BY v, id
  Projection: k.v, sum(k.w)
    Aggregate: groupBy=[[k.v, k.id]], aggr=[[sum(CAST(k.w AS Int64))]]
      TableScan: k projection=[id, v, w]

SELECT a FROM (SELECT a, b, sum(d) FROM t GROUP BY GROUPING SETS ((a), (b)))
  Projection: t.a
    Aggregate: groupBy=[[GROUPING SETS ((t.a), (t.b))]], aggr=[[]]
      TableScan: t projection=[a, b]

SELECT t.a FROM t JOIN u ON t.b = u.x
  Projection: t.a
    Inner Join: t.b = u.x
      TableScan: t projection=[a, b]
      TableScan: u projection=[x]

SELECT t.a FROM t JOIN u ON t.b = u.x AND t.d < u.y
  Projection: t.a
    Inner Join: t.b = u.x Filter: t.d < CAST(u.y AS Float64)
      TableScan: t projection=[a, b, d]
      TableScan: u projection=[x, y]

SELECT a + 1 FROM t WHERE b IN (SELECT x FROM u WHERE y > 1)
  Projection: CAST(t.a AS Int64) + Int64(1)
    LeftSemi Join: t.b = __correlated_sq_1.x
      TableScan: t projection=[a, b]
      SubqueryAlias: __correlated_sq_1
        Projection: u.x
          Filter: u.y > Int32(1)
            TableScan: u projection=[x, y]

SELECT t.a FROM t LEFT JOIN u ON t.b = u.x ORDER BY u.y
  Projection: t.a
    Sort: u.y ASC NULLS LAST
      Projection: t.a, u.y
        Left Join: t.b = u.x
          TableScan: t projection=[a, b]
          TableScan: u projection=[x, y]

SELECT 1 FROM t, u
  Projection: Int64(1)
    Cross Join:
      TableScan: t projection=[]
      TableScan: u projection=[]

SELECT a FROM (SELECT a, b FROM t UNION ALL SELECT x, y FROM u)
  Union
    TableScan: t projection=[a]
    Projection: u.x AS a
      TableScan: u projection=[x]

SELECT a FROM (SELECT DISTINCT a, b FROM t)
  Projection: t.a
    Aggregate: groupBy=[[t.a, t.b]], aggr=[[]]
      TableScan: t projection=[a, b]

SELECT DISTINCT ON (a) a, b FROM t ORDER BY a, d
  Projection: first_value(t.a) ORDER BY [t.a ASC NULLS LAST, t.d ASC NULLS LAST] AS a, first_value(t.b) ORDER BY [t.a ASC NULLS LAST, t.d ASC NULLS LAST] AS b
    Sort: t.a ASC NULLS LAST
      Aggregate: groupBy=[[t.a]], aggr=[[first_value(t.a) ORDER BY [t.a ASC NULLS LAST, t.d ASC NULLS LAST], first_value(t.b) ORDER BY [t.a ASC NULLS LAST, t.d ASC NULLS LAST]]]
        TableScan: t projection=[a, b, d]

SELECT a FROM t ORDER BY b
  Projection: t.a
    Sort: t.b ASC NULLS LAST
      TableScan: t projection=[a, b]

SELECT a FROM (SELECT * FROM t ORDER BY b LIMIT 3)
  Projection: t.a
    Sort: t.b ASC NULLS LAST, fetch=3
      TableScan: t projection=[a, b]

SELECT a FROM (SELECT * FROM t LIMIT 3)
  Limit: skip=0, fetch=3
    TableScan: t projection=[a], fetch=3

SELECT a FROM (SELECT a, unnest(xs) AS x FROM l)
  Projection: l.a
    Unnest: lists[__unnest_placeholder(l.xs)|depth=1] structs[]
      Projection: l.a, l.xs AS __unnest_placeholder(l.xs)
        TableScan: l projection=[a, xs]

SELECT x FROM (SELECT a, unnest(xs) AS x FROM l)
  Projection: __unnest_placeholder(l.xs,depth=1) AS x
    Unnest: lists[__unnest_placeholder(l.xs)|depth=1] structs[]
      Projection: l.xs AS __unnest_placeholder(l.xs)
        TableScan: l projection=[xs]

SELECT unnest(st) FROM l
  Projection: __unnest_placeholder(l.st).p AS l.st.p, __unnest_placeholder(l.st).q AS l.st.q
    Unnest: lists[] structs[__unnest_placeholder(l.st)]
      Projection: l.st AS __unnest_placeholder(l.st)
        TableScan: l projection=[st]

SELECT column1 FROM (VALUES (1, 2), (3, 4))
  (same)

SELECT n FROM (WITH RECURSIVE r AS (SELECT 1 AS n, 2 AS m UNION ALL SELECT n + 1, m FROM r WHERE n < 5) SELECT * FROM r)
  SubqueryAlias: r
    Projection: n
      RecursiveQuery: is_distinct=false
        Projection: Int64(1) AS n, Int64(2) AS m
          EmptyRelation: rows=1
        Projection: r.n + Int64(1), r.m
          Filter: r.n < Int64(5)
            TableScan: r projection=[n, m]

SELECT s.a FROM t AS s
  SubqueryAlias: s
    TableScan: t projection=[a]

SELECT a FROM t EXCEPT SELECT x FROM u
  LeftAnti Join: t.a = u.x
    Aggregate: groupBy=[[t.a]], aggr=[[]]
      TableScan: t projection=[a]
    TableScan: u projection=[x]

SELECT b, a FROM (SELECT a, b FROM t)
  Projection: t.b, t.a
    TableScan: t projection=[a, b]

SELECT (SELECT max(x) FROM u WHERE u.a = t.a) FROM t
  Projection: __scalar_sq_1.max(u.x) AS max(u.x)
    Left Join: t.a = __scalar_sq_1.a
      TableScan: t projection=[a]
      SubqueryAlias: __scalar_sq_1
        Projection: max(u.x), u.a
          Aggregate: groupBy=[[u.a]], aggr=[[max(u.x)]]
            TableScan: u projection=[a, x]
`);
