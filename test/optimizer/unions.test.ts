import { testRule } from '../support/optimize.ts';

const TABLES = ['CREATE TABLE t (a INT, b INT, c VARCHAR)', 'CREATE TABLE u (a BIGINT, d INT)', 'CREATE TABLE v (a INT, d VARCHAR)'];

testRule('optimize_unions', TABLES, `
SELECT a FROM t UNION ALL SELECT b FROM t
  (same)

SELECT a FROM t UNION ALL SELECT a FROM u
  (same)

SELECT a FROM t UNION ALL SELECT a FROM t UNION ALL SELECT d FROM u
  Union
    Projection: t.a
      TableScan: t
    Projection: t.a
      TableScan: t
    Projection: u.d AS a
      TableScan: u

SELECT a FROM t UNION ALL (SELECT a FROM u UNION ALL SELECT b FROM t)
  Union
    Projection: CAST(t.a AS Int64) AS a
      TableScan: t
    Projection: u.a
      TableScan: u
    Projection: CAST(t.b AS Int64) AS a
      TableScan: t

SELECT a FROM t UNION SELECT a FROM t UNION SELECT a FROM u
  (same)

SELECT a FROM t UNION (SELECT a FROM t UNION ALL SELECT a FROM u)
  Distinct:
    Union
      Projection: CAST(t.a AS Int64) AS a
        TableScan: t
      Projection: CAST(t.a AS Int64) AS a
        TableScan: t
      Projection: u.a
        TableScan: u

SELECT a FROM t UNION ALL (SELECT a FROM t UNION SELECT a FROM u)
  (same)

SELECT x + 1 FROM (SELECT a AS x FROM t UNION ALL SELECT b FROM t) UNION ALL SELECT a FROM u
  Union
    Projection: CAST(x AS Int64) + Int64(1) AS x + Int64(1)
      Projection: t.a AS x
        TableScan: t
    Projection: CAST(x AS Int64) + Int64(1) AS x + Int64(1)
      Projection: t.b AS x
        TableScan: t
    Projection: u.a AS x + Int64(1)
      TableScan: u

SELECT DISTINCT a FROM t
  (same)

SELECT a, d FROM u UNION ALL BY NAME SELECT a, d AS e FROM u UNION ALL BY NAME SELECT a FROM t
  Union
    Projection: a, d, e
      Projection: a, d, CAST(NULL AS Int32) AS e
        Projection: u.a, u.d
          TableScan: u
    Projection: a, d, e
      Projection: a, CAST(NULL AS Int32) AS d, e
        Projection: u.a, u.d AS e
          TableScan: u
    Projection: CAST(a AS Int64) AS a, CAST(NULL AS Int32) AS d, CAST(NULL AS Int32) AS e
      Projection: t.a
        TableScan: t

SELECT * FROM t WHERE a IN (SELECT a FROM t UNION ALL SELECT a FROM u UNION ALL SELECT d FROM u)
  Projection: t.a, t.b, t.c
    Filter: CAST(t.a AS Int64) IN (<subquery>)
      Subquery:
        Union
          Projection: CAST(t.a AS Int64) AS a
            TableScan: t
          Projection: u.a
            TableScan: u
          Projection: CAST(u.d AS Int64) AS a
            TableScan: u
      TableScan: t
`);

const FILTERED = [...TABLES, 'SET datafusion.optimizer.enable_unions_to_filter = true'];
testRule('unions_to_filter', TABLES, `
SELECT a FROM t WHERE a = 1 UNION SELECT a FROM t WHERE b = 2
  (same)
`);
testRule('unions_to_filter', FILTERED, `
SELECT a FROM t WHERE a = 1 UNION SELECT a FROM t WHERE b = 2
  Distinct:
    Projection: t.a
      Projection: t.a
        Filter: CAST(t.a AS Int64) = Int64(1) OR CAST(t.b AS Int64) = Int64(2)
          TableScan: t

SELECT a FROM t WHERE a = 1 UNION SELECT a FROM t
  Distinct:
    Projection: t.a
      Projection: t.a
        Filter: CAST(t.a AS Int64) = Int64(1) OR Boolean(true)
          TableScan: t

SELECT a FROM t WHERE a = 1 UNION SELECT a FROM v WHERE a = 2 UNION SELECT a FROM t WHERE a = 3
  Distinct:
    Union
      Projection: t.a
        Projection: t.a
          Filter: CAST(t.a AS Int64) = Int64(1) OR CAST(t.a AS Int64) = Int64(3)
            TableScan: t
      Projection: v.a
        Projection: v.a
          Filter: CAST(v.a AS Int64) = Int64(2)
            TableScan: v

SELECT a FROM t WHERE a = 1 UNION ALL SELECT a FROM t WHERE b = 2
  (same)

SELECT a FROM t WHERE a = 1 UNION SELECT b FROM t WHERE b = 2
  (same)

SELECT a FROM t WHERE a = 1 UNION SELECT a FROM v WHERE a = 2
  (same)

SELECT x FROM (SELECT a AS x, b FROM t) AS s WHERE x = 1 UNION SELECT x FROM (SELECT a AS x, b FROM t) AS s WHERE b = 2
  Distinct:
    Projection: s.x
      Projection: s.x
        Filter: CAST(s.x AS Int64) = Int64(1) OR CAST(s.b AS Int64) = Int64(2)
          SubqueryAlias: s
            Projection: t.a AS x, t.b
              TableScan: t

SELECT a FROM t WHERE random() > 0.5 UNION SELECT a FROM t WHERE b = 2
  (same)

SELECT a + random() FROM t WHERE a = 1 UNION SELECT a + random() FROM t WHERE b = 2
  (same)

SELECT a FROM t WHERE a IN (SELECT a FROM v) UNION SELECT a FROM t WHERE b = 2
  (same)

(SELECT a FROM t WHERE a = 1 LIMIT 3) UNION SELECT a FROM t WHERE b = 2
  (same)

SELECT a FROM (SELECT a FROM t ORDER BY b) UNION SELECT a FROM t WHERE b = 2
  (same)

SELECT a FROM t AS x WHERE a = 1 UNION SELECT a FROM t AS y WHERE b = 2
  (same)

SELECT d FROM v WHERE d IN (SELECT c FROM t WHERE a = 1 UNION SELECT c FROM t WHERE a = 2)
  (same)

SELECT DISTINCT d FROM v WHERE d IN (SELECT c FROM t WHERE a = 1 UNION SELECT c FROM t WHERE a = 2)
  Distinct:
    Projection: v.d
      Filter: v.d IN (<subquery>)
        Subquery:
          Distinct:
            Projection: t.c
              Projection: t.c
                Filter: CAST(t.a AS Int64) = Int64(1) OR CAST(t.a AS Int64) = Int64(2)
                  TableScan: t
        TableScan: v

SELECT count(*) AS n FROM t WHERE a = 1 UNION SELECT count(*) AS n FROM t WHERE a = 1
  Distinct:
    Projection: count(Int64(1)) AS count(*) AS n
      Filter: Boolean(true) OR Boolean(true)
        Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
          Filter: CAST(t.a AS Int64) = Int64(1)
            TableScan: t
`);
