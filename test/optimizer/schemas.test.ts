/* What rules know of keys and nullable columns when a rule before them, or the same one further down, has changed a plan. */
import { testRule } from '../support/optimize.ts';

const TABLES = ['CREATE TABLE t (a BIGINT, b BIGINT)', 'CREATE TABLE u (a BIGINT, d BIGINT)', 'CREATE TABLE k (id BIGINT NOT NULL, v BIGINT, w DOUBLE, PRIMARY KEY (id))'];

testRule('replace_distinct_aggregate', TABLES, `
SELECT a FROM t INTERSECT SELECT a FROM u INTERSECT SELECT v FROM k
  LeftSemi Join: t.a = k.v
    LeftSemi Join: t.a = u.a
      Aggregate: groupBy=[[t.a]], aggr=[[]]
        Projection: t.a
          TableScan: t
      Projection: u.a
        TableScan: u
    Projection: k.v
      TableScan: k

SELECT a FROM t INTERSECT SELECT a FROM u INTERSECT SELECT v FROM k WHERE v IN (SELECT d FROM u)
  LeftSemi Join: t.a = k.v
    Aggregate: groupBy=[[t.a]], aggr=[[]]
      LeftSemi Join: t.a = u.a
        Aggregate: groupBy=[[t.a]], aggr=[[]]
          Projection: t.a
            TableScan: t
        Projection: u.a
          TableScan: u
    Projection: k.v
      Filter: k.v IN (<subquery>)
        Subquery:
          Projection: u.d
            TableScan: u
        TableScan: k

SELECT DISTINCT a FROM (SELECT DISTINCT a FROM t)
  Projection: t.a
    Aggregate: groupBy=[[t.a]], aggr=[[]]
      Projection: t.a
        TableScan: t

SELECT DISTINCT a FROM (SELECT DISTINCT a FROM t) WHERE a IN (SELECT d FROM u)
  Aggregate: groupBy=[[t.a]], aggr=[[]]
    Projection: t.a
      Filter: t.a IN (<subquery>)
        Subquery:
          Projection: u.d
            TableScan: u
        Aggregate: groupBy=[[t.a]], aggr=[[]]
          Projection: t.a
            TableScan: t
`);

testRule('eliminate_duplicated_expr', TABLES, `
SELECT CASE WHEN id = id THEN id ELSE 3 END AS x, v FROM k ORDER BY x, v
  Sort: x ASC NULLS LAST
    Projection: k.id AS x, k.v
      TableScan: k

SELECT CASE WHEN id = id THEN id ELSE 3 END AS x, v FROM k WHERE v IN (SELECT a FROM t) ORDER BY x, v
  Sort: x ASC NULLS LAST
    Projection: k.id AS x, k.v
      LeftSemi Join: k.v = __correlated_sq_1.a
        TableScan: k
        SubqueryAlias: __correlated_sq_1
          Projection: t.a
            TableScan: t

SELECT * FROM (SELECT CASE WHEN id = id THEN id ELSE 3 END AS x, v FROM k WHERE v IN (SELECT a FROM t)) ORDER BY x, v
  Sort: x ASC NULLS LAST
    Projection: k.id AS x, k.v
      LeftSemi Join: k.v = __correlated_sq_1.a
        TableScan: k projection=[id, v]
        SubqueryAlias: __correlated_sq_1
          TableScan: t projection=[a]

SELECT * FROM (SELECT DISTINCT a FROM t) AS s JOIN u ON s.a = u.a ORDER BY s.a, u.a, u.d, s.a
  Sort: s.a ASC NULLS LAST, u.a ASC NULLS LAST, u.d ASC NULLS LAST
    Projection: s.a, u.a, u.d
      Inner Join: s.a = u.a
        SubqueryAlias: s
          Aggregate: groupBy=[[t.a]], aggr=[[]]
            Projection: t.a
              TableScan: t
        TableScan: u
`);

testRule('eliminate_cross_join', TABLES, `
SELECT * FROM (SELECT DISTINCT a FROM t) AS s JOIN k ON s.a = k.id
  (same)

SELECT * FROM (SELECT DISTINCT a FROM t) AS s JOIN k ON s.a = k.id WHERE EXISTS (SELECT 1 FROM u WHERE u.a = k.v)
  Projection: s.a, k.id, k.v, k.w
    LeftSemi Join: k.v = __correlated_sq_1.a
      Projection: s.a, k.id, k.v, k.w
        Inner Join: s.a = k.id
          SubqueryAlias: s
            Aggregate: groupBy=[[t.a]], aggr=[[]]
              Projection: t.a
                TableScan: t
          TableScan: k
      SubqueryAlias: __correlated_sq_1
        Projection: Int64(1), u.a
          TableScan: u
`);

testRule('eliminate_join', TABLES, `
SELECT id FROM k WHERE id > (SELECT sum(DISTINCT q.v) FROM k AS q WHERE q.v = k.v)
  Projection: k.id
    LeftSemi Join: k.v = __scalar_sq_1.v Filter: k.id > __scalar_sq_1.sum(DISTINCT q.v)
      TableScan: k projection=[id, v]
      SubqueryAlias: __scalar_sq_1
        Projection: sum(alias1) AS sum(DISTINCT q.v), q.v
          Aggregate: groupBy=[[q.v]], aggr=[[sum(alias1)]]
            Projection: q.v, q.v AS alias1
              Aggregate: groupBy=[[q.v]], aggr=[[]]
                SubqueryAlias: q
                  TableScan: k projection=[v]

SELECT DISTINCT id FROM k WHERE id > (SELECT sum(DISTINCT q.v) FROM k AS q WHERE q.v = k.v) AND 1 > (SELECT count(*) FROM t)
  Projection: k.id
    LeftSemi Join: k.v = __scalar_sq_1.v Filter: k.id > __scalar_sq_1.sum(DISTINCT q.v)
      Filter: Int64(1) > (<subquery>)
        Subquery:
          Projection: count(Int64(1)) AS count(*)
            Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
              TableScan: t projection=[]
        TableScan: k projection=[id, v]
      SubqueryAlias: __scalar_sq_1
        Projection: sum(alias1) AS sum(DISTINCT q.v), q.v
          Aggregate: groupBy=[[q.v]], aggr=[[sum(alias1)]]
            Projection: q.v, q.v AS alias1
              Aggregate: groupBy=[[q.v]], aggr=[[]]
                SubqueryAlias: q
                  TableScan: k projection=[v]
`);

testRule('common_sub_expression_eliminate', TABLES, `
SELECT a, grouping(a) AS g, grouping(a, b) AS h, grouping(b, a) AS i FROM t GROUP BY ROLLUP (a, b)
  Projection: t.a, grouping(t.a) AS g, grouping(t.a,t.b) AS h, grouping(t.b,t.a) AS i
    Projection: t.a, t.b, CAST(__common_expr_1 AS Int32) AS grouping(t.a), CAST(__grouping_id & UInt8(3) AS Int32) AS grouping(t.a,t.b), CAST(__common_expr_1 | __grouping_id & UInt8(1) << UInt8(1) AS Int32) AS grouping(t.b,t.a)
      Projection: __grouping_id & UInt8(2) >> UInt8(1) AS __common_expr_1, t.a, t.b, __grouping_id
        Aggregate: groupBy=[[ROLLUP (t.a, t.b)]], aggr=[[]]
          TableScan: t

SELECT s.a, count(*) FROM (SELECT DISTINCT a FROM t) AS s CROSS JOIN (SELECT abs(id) AS x, id AS y, abs(id) AS z FROM k WHERE v NOT IN (SELECT a FROM t)) AS r GROUP BY s.a
  Projection: s.a, count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[s.a]], aggr=[[count(Int64(1))]]
      Projection: s.a, r.x, r.y, r.z
        Projection: s.a, r.x, r.y, r.z
          Cross Join:
            SubqueryAlias: s
              Aggregate: groupBy=[[t.a]], aggr=[[]]
                Projection: t.a
                  TableScan: t
            SubqueryAlias: r
              Projection: __common_expr_2 AS x, k.id AS y, __common_expr_2 AS z
                Projection: abs(k.id) AS __common_expr_2, k.id, k.v, k.w
                  LeftAnti Join: k.v = __correlated_sq_1.a null_aware
                    TableScan: k
                    SubqueryAlias: __correlated_sq_1
                      Projection: t.a
                        TableScan: t
`);

testRule('propagate_empty_relation', TABLES, `
SELECT a FROM t EXCEPT SELECT v FROM k UNION ALL SELECT d FROM u WHERE false
  Projection: t.a AS a
    LeftAnti Join: t.a = k.v
      Aggregate: groupBy=[[t.a]], aggr=[[]]
        Projection: t.a
          TableScan: t
      Projection: k.v
        TableScan: k

SELECT a, b FROM t EXCEPT SELECT r.id, r.v FROM u CROSS JOIN k AS r UNION SELECT a, d FROM u WHERE 1 IN (2, 3) AND EXISTS (SELECT 1 FROM t)
  Aggregate: groupBy=[[a, b]], aggr=[[]]
    Projection: t.a AS a, t.b AS b
      LeftAnti Join: t.a = r.id, t.b = r.v
        Aggregate: groupBy=[[t.a, t.b]], aggr=[[]]
          Projection: t.a, t.b
            TableScan: t
        Projection: r.id, r.v
          Cross Join:
            TableScan: u
            SubqueryAlias: r
              TableScan: k
`);
