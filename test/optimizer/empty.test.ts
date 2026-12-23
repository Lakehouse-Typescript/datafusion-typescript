import { testRule } from '../support/optimize.ts';

const TABLES = ['CREATE TABLE t (a INT, b INT)', 'CREATE TABLE u (a INT, d VARCHAR)'];

testRule('propagate_empty_relation', TABLES, `
SELECT a + 1 FROM t WHERE false ORDER BY a
  EmptyRelation: rows=0

SELECT a FROM (SELECT a FROM t LIMIT 0) AS s
  EmptyRelation: rows=0

SELECT a, sum(b) OVER () FROM t WHERE false
  EmptyRelation: rows=0

SELECT count(*) FROM t WHERE false
  Projection: count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
      EmptyRelation: rows=0

SELECT a, count(*) FROM t WHERE false GROUP BY a
  EmptyRelation: rows=0

SELECT a, count(*) FROM t WHERE false GROUP BY ROLLUP (a)
  Projection: t.a, count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[ROLLUP (t.a)]], aggr=[[count(Int64(1))]]
      EmptyRelation: rows=0

SELECT a, count(*) FROM t WHERE false GROUP BY CUBE (a)
  Projection: t.a, count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[CUBE (t.a)]], aggr=[[count(Int64(1))]]
      EmptyRelation: rows=0

SELECT a, b, count(*) FROM t WHERE false GROUP BY GROUPING SETS ((a), (b))
  EmptyRelation: rows=0

SELECT a, count(*) FROM t WHERE false GROUP BY GROUPING SETS ((a), ())
  Projection: t.a, count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[GROUPING SETS ((t.a), ())]], aggr=[[count(Int64(1))]]
      EmptyRelation: rows=0

SELECT * FROM t JOIN (SELECT * FROM u WHERE false) AS e ON t.a = e.a
  EmptyRelation: rows=0

SELECT * FROM (SELECT * FROM u WHERE false) AS e JOIN t ON t.a = e.a
  EmptyRelation: rows=0

SELECT * FROM t LEFT JOIN (SELECT * FROM u WHERE false) AS e ON t.a = e.a
  Projection: t.a, t.b, e.a, e.d
    Projection: t.a, t.b, CAST(NULL AS Int32) AS a, CAST(NULL AS Utf8View) AS d
      TableScan: t

SELECT * FROM (SELECT * FROM u WHERE false) AS e LEFT JOIN t ON t.a = e.a
  EmptyRelation: rows=0

SELECT * FROM t RIGHT JOIN (SELECT * FROM u WHERE false) AS e ON t.a = e.a
  EmptyRelation: rows=0

SELECT * FROM (SELECT * FROM u WHERE false) AS e RIGHT JOIN t ON t.a = e.a
  Projection: e.a, e.d, t.a, t.b
    Projection: CAST(NULL AS Int32) AS a, CAST(NULL AS Utf8View) AS d, t.a, t.b
      TableScan: t

SELECT * FROM t FULL JOIN (SELECT * FROM u WHERE false) AS e ON t.a = e.a
  Projection: t.a, t.b, e.a, e.d
    Projection: t.a, t.b, CAST(NULL AS Int32) AS a, CAST(NULL AS Utf8View) AS d
      TableScan: t

SELECT * FROM (SELECT * FROM u WHERE false) AS e FULL JOIN t ON t.a = e.a
  Projection: e.a, e.d, t.a, t.b
    Projection: CAST(NULL AS Int32) AS a, CAST(NULL AS Utf8View) AS d, t.a, t.b
      TableScan: t

SELECT * FROM (SELECT * FROM t WHERE false) AS x FULL JOIN (SELECT * FROM u WHERE false) AS e ON x.a = e.a
  EmptyRelation: rows=0

SELECT * FROM t LEFT SEMI JOIN (SELECT * FROM u WHERE false) AS e ON t.a = e.a
  EmptyRelation: rows=0

SELECT * FROM t RIGHT SEMI JOIN (SELECT * FROM u WHERE false) AS e ON t.a = e.a
  EmptyRelation: rows=0

SELECT * FROM t LEFT ANTI JOIN (SELECT * FROM u WHERE false) AS e ON t.a = e.a
  Projection: t.a, t.b
    TableScan: t

SELECT * FROM (SELECT * FROM u WHERE false) AS e LEFT ANTI JOIN t ON t.a = e.a
  EmptyRelation: rows=0

SELECT * FROM t RIGHT ANTI JOIN (SELECT * FROM u WHERE false) AS e ON t.a = e.a
  EmptyRelation: rows=0

SELECT * FROM (SELECT * FROM u WHERE false) AS e RIGHT ANTI JOIN t ON t.a = e.a
  Projection: t.a, t.b
    TableScan: t

SELECT * FROM t JOIN u ON t.a = u.a
  (same)

SELECT a FROM t WHERE false UNION ALL SELECT a FROM u
  Projection: u.a AS a
    Projection: u.a
      TableScan: u

SELECT a FROM t WHERE false UNION ALL SELECT a FROM u WHERE false
  EmptyRelation: rows=0

SELECT a FROM t UNION ALL SELECT a FROM u WHERE false UNION ALL SELECT b FROM t
  Union
    Projection: t.a
      TableScan: t
    Projection: t.b AS a
      TableScan: t

SELECT a, b AS n FROM t WHERE false UNION ALL SELECT a, a + 1 FROM u
  Projection: u.a AS a, n AS n
    Projection: u.a, CAST(u.a AS Int64) + Int64(1) AS n
      TableScan: u

SELECT 1 AS x UNION ALL SELECT a FROM t WHERE false
  Projection: x AS x
    Projection: Int64(1) AS x
      EmptyRelation: rows=1
`);
