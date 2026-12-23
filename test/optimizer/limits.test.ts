import { testRule } from '../support/optimize.ts';

const TABLES = [
  'CREATE TABLE t (a INT, b INT, c VARCHAR, d DOUBLE)',
  'CREATE TABLE u (a INT, x INT, y INT)',
];

testRule('push_down_limit', TABLES, `
SELECT * FROM t LIMIT 5
  Projection: t.a, t.b, t.c, t.d
    Limit: skip=0, fetch=5
      TableScan: t, fetch=5

SELECT * FROM t LIMIT 5 OFFSET 3
  Projection: t.a, t.b, t.c, t.d
    Limit: skip=3, fetch=5
      TableScan: t, fetch=8

SELECT * FROM t OFFSET 3
  (same)

SELECT * FROM t LIMIT 0
  (same)

SELECT * FROM t LIMIT 1 + 2
  Projection: t.a, t.b, t.c, t.d
    Limit: skip=0, fetch=3
      TableScan: t, fetch=3

SELECT a + 1 FROM t LIMIT 5
  Projection: CAST(t.a AS Int64) + Int64(1)
    Limit: skip=0, fetch=5
      TableScan: t, fetch=5

SELECT a FROM t WHERE b > 1 LIMIT 5
  Projection: t.a
    Limit: skip=0, fetch=5
      Filter: t.b > Int32(1)
        TableScan: t

SELECT * FROM (SELECT * FROM t LIMIT 10 OFFSET 2) LIMIT 5 OFFSET 3
  Projection: t.a, t.b, t.c, t.d
    Projection: t.a, t.b, t.c, t.d
      Limit: skip=5, fetch=5
        TableScan: t, fetch=10

SELECT * FROM (SELECT * FROM t LIMIT 3) LIMIT 5 OFFSET 4
  Projection: t.a, t.b, t.c, t.d
    Projection: t.a, t.b, t.c, t.d
      Limit: skip=4, fetch=0
        TableScan: t, fetch=0

SELECT * FROM (SELECT * FROM t OFFSET 2) OFFSET 3
  Limit: skip=5, fetch=None
    TableScan: t projection=[a, b, c, d]

SELECT * FROM (SELECT * FROM t LIMIT 5) OFFSET 3
  Limit: skip=3, fetch=None
    Projection: t.a, t.b, t.c, t.d
      Projection: t.a, t.b, t.c, t.d
        Limit: skip=0, fetch=5
          TableScan: t, fetch=5

SELECT * FROM (SELECT a FROM t UNION ALL SELECT x FROM u) LIMIT 5
  Projection: a
    Limit: skip=0, fetch=5
      Union
        Projection: t.a
          Limit: skip=0, fetch=5
            TableScan: t, fetch=5
        Projection: u.x AS a
          Limit: skip=0, fetch=5
            TableScan: u, fetch=5

SELECT * FROM (SELECT a FROM t UNION ALL SELECT x FROM u) LIMIT 5 OFFSET 2
  Projection: a
    Limit: skip=2, fetch=5
      Union
        Projection: t.a
          Limit: skip=0, fetch=7
            TableScan: t, fetch=7
        Projection: u.x AS a
          Limit: skip=0, fetch=7
            TableScan: u, fetch=7

SELECT * FROM (SELECT a FROM t UNION SELECT x FROM u) LIMIT 5
  Projection: a
    Limit: skip=0, fetch=5
      Aggregate: groupBy=[[a]], aggr=[[]]
        Union
          Projection: t.a
            TableScan: t
          Projection: u.x AS a
            TableScan: u

SELECT * FROM t ORDER BY a LIMIT 5
  Sort: t.a ASC NULLS LAST, fetch=5
    Projection: t.a, t.b, t.c, t.d
      TableScan: t

SELECT * FROM t ORDER BY a LIMIT 5 OFFSET 2
  Limit: skip=2, fetch=5
    Sort: t.a ASC NULLS LAST, fetch=7
      Projection: t.a, t.b, t.c, t.d
        TableScan: t

SELECT * FROM t ORDER BY a OFFSET 2
  (same)

SELECT * FROM (SELECT * FROM t ORDER BY a LIMIT 3) LIMIT 5
  Projection: t.a, t.b, t.c, t.d
    Sort: t.a ASC NULLS LAST, fetch=3
      Projection: t.a, t.b, t.c, t.d
        TableScan: t

SELECT * FROM (SELECT * FROM t ORDER BY a LIMIT 9) LIMIT 5
  Projection: t.a, t.b, t.c, t.d
    Sort: t.a ASC NULLS LAST, fetch=5
      Projection: t.a, t.b, t.c, t.d
        TableScan: t

SELECT * FROM t, u LIMIT 5
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Limit: skip=0, fetch=5
      Cross Join:
        Limit: skip=0, fetch=5
          TableScan: t, fetch=5
        Limit: skip=0, fetch=5
          TableScan: u, fetch=5

SELECT * FROM t LEFT JOIN u ON t.a = u.a LIMIT 5
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Limit: skip=0, fetch=5
      Left Join: t.a = u.a
        Limit: skip=0, fetch=5
          TableScan: t, fetch=5
        TableScan: u

SELECT * FROM t RIGHT JOIN u ON t.a = u.a LIMIT 5 OFFSET 1
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Limit: skip=1, fetch=5
      Right Join: t.a = u.a
        TableScan: t
        Limit: skip=0, fetch=6
          TableScan: u, fetch=6

SELECT * FROM t FULL JOIN u ON t.a = u.a LIMIT 5
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Limit: skip=0, fetch=5
      Full Join: t.a = u.a
        TableScan: t
        TableScan: u

SELECT * FROM t JOIN u ON t.a = u.a LIMIT 5
  Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
    Limit: skip=0, fetch=5
      Inner Join: t.a = u.a
        TableScan: t
        TableScan: u

SELECT * FROM t LEFT SEMI JOIN u ON t.a < u.a LIMIT 5
  Projection: t.a, t.b, t.c, t.d
    Limit: skip=0, fetch=5
      LeftSemi Join:  Filter: t.a < u.a
        TableScan: t
        TableScan: u

SELECT * FROM t s LIMIT 5
  Projection: s.a, s.b, s.c, s.d
    SubqueryAlias: s
      Limit: skip=0, fetch=5
        TableScan: t, fetch=5

SELECT DISTINCT a FROM t LIMIT 5
  (same)

SELECT a, count(*) FROM t GROUP BY a LIMIT 5
  Projection: t.a, count(Int64(1)) AS count(*)
    Limit: skip=0, fetch=5
      Aggregate: groupBy=[[t.a]], aggr=[[count(Int64(1))]]
        TableScan: t

SELECT * FROM t LEFT JOIN u ON t.a = u.a ORDER BY t.b LIMIT 5
  Sort: t.b ASC NULLS LAST, fetch=5
    Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
      Left Join: t.a = u.a
        Sort: t.b ASC NULLS LAST, fetch=5
          TableScan: t
        TableScan: u

SELECT * FROM t LEFT JOIN u ON t.a = u.a ORDER BY t.b LIMIT 5 OFFSET 2
  Limit: skip=2, fetch=5
    Sort: t.b ASC NULLS LAST, fetch=7
      Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
        Left Join: t.a = u.a
          Sort: t.b ASC NULLS LAST, fetch=7
            TableScan: t
          TableScan: u

SELECT * FROM t LEFT JOIN u ON t.a = u.a ORDER BY u.x LIMIT 5
  Sort: u.x ASC NULLS LAST, fetch=5
    Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
      Left Join: t.a = u.a
        TableScan: t
        TableScan: u

SELECT * FROM t RIGHT JOIN u ON t.a = u.a ORDER BY u.x DESC LIMIT 5
  Sort: u.x DESC NULLS FIRST, fetch=5
    Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
      Right Join: t.a = u.a
        TableScan: t
        Sort: u.x DESC NULLS FIRST, fetch=5
          TableScan: u

SELECT * FROM t LEFT JOIN u ON t.a = u.a AND t.d > 1 ORDER BY t.b LIMIT 5
  Sort: t.b ASC NULLS LAST, fetch=5
    Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
      Left Join: t.a = u.a Filter: t.d > Float64(1)
        Sort: t.b ASC NULLS LAST, fetch=5
          TableScan: t
        TableScan: u

SELECT * FROM t LEFT JOIN u ON t.a = u.a ORDER BY t.b + t.a LIMIT 5
  Sort: t.b + t.a ASC NULLS LAST, fetch=5
    Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
      Left Join: t.a = u.a
        Sort: t.b + t.a ASC NULLS LAST, fetch=5
          TableScan: t
        TableScan: u

SELECT * FROM t LEFT JOIN u ON t.a = u.a ORDER BY random() LIMIT 5
  Sort: random() ASC NULLS LAST, fetch=5
    Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
      Left Join: t.a = u.a
        TableScan: t
        TableScan: u

SELECT * FROM t LEFT JOIN u ON t.a = u.a ORDER BY t.b
  (same)

SELECT * FROM (SELECT * FROM t LIMIT 3) t LEFT JOIN u ON t.a = u.a ORDER BY t.b LIMIT 5
  Sort: t.b ASC NULLS LAST, fetch=5
    Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
      Left Join: t.a = u.a
        SubqueryAlias: t
          Projection: t.a, t.b, t.c, t.d
            Limit: skip=0, fetch=3
              TableScan: t, fetch=3
        TableScan: u

SELECT z, x FROM (SELECT t.b AS z, u.x FROM t LEFT JOIN u ON t.a = u.a) ORDER BY z LIMIT 5
  Sort: z ASC NULLS LAST, fetch=5
    Projection: z, u.x
      Projection: t.b AS z, u.x
        Left Join: t.a = u.a
          Sort: t.b ASC NULLS LAST, fetch=5
            TableScan: t
          TableScan: u

SELECT * FROM (SELECT * FROM t ORDER BY b LIMIT 2) t LEFT JOIN u ON t.a = u.a ORDER BY t.b LIMIT 5
  Sort: t.b ASC NULLS LAST, fetch=5
    Projection: t.a, t.b, t.c, t.d, u.a, u.x, u.y
      Left Join: t.a = u.a
        SubqueryAlias: t
          Sort: t.b ASC NULLS LAST, fetch=2
            Projection: t.a, t.b, t.c, t.d
              TableScan: t
        TableScan: u
`);
