import { testRule } from '../support/optimize.ts';

const TABLES = [
  'CREATE TABLE t (a INT, b INT, c VARCHAR, f DOUBLE)', 'CREATE TABLE u (a INT, d INT)', 'CREATE TABLE k (id INT NOT NULL, v INT, PRIMARY KEY (id))', 'CREATE TABLE q (id INT, v INT, UNIQUE (id))',
];

testRule('replace_distinct_aggregate', TABLES, `
SELECT DISTINCT a, b FROM t
  Aggregate: groupBy=[[t.a, t.b]], aggr=[[]]
    Projection: t.a, t.b
      TableScan: t

SELECT DISTINCT * FROM t JOIN u USING (a)
  Aggregate: groupBy=[[t.a, t.b, t.c, t.f, u.d]], aggr=[[]]
    Projection: t.a, t.b, t.c, t.f, u.d
      Inner Join: Using t.a = u.a
        TableScan: t
        TableScan: u

SELECT DISTINCT id FROM k
  Projection: k.id
    TableScan: k

SELECT DISTINCT id, v FROM k
  Aggregate: groupBy=[[k.id, k.v]], aggr=[[]]
    Projection: k.id, k.v
      TableScan: k

SELECT DISTINCT v, id FROM k
  Aggregate: groupBy=[[k.v, k.id]], aggr=[[]]
    Projection: k.v, k.id
      TableScan: k

SELECT DISTINCT id FROM q
  Aggregate: groupBy=[[q.id]], aggr=[[]]
    Projection: q.id
      TableScan: q

SELECT DISTINCT a FROM (SELECT a, count(*) FROM t GROUP BY a)
  Projection: t.a
    Projection: t.a, count(Int64(1)) AS count(*)
      Aggregate: groupBy=[[t.a]], aggr=[[count(Int64(1))]]
        TableScan: t

SELECT DISTINCT 1
  Aggregate: groupBy=[[Int64(1)]], aggr=[[]]
    Projection: Int64(1)
      EmptyRelation: rows=1

SELECT a FROM t UNION SELECT a FROM u
  Aggregate: groupBy=[[a]], aggr=[[]]
    Union
      Projection: t.a
        TableScan: t
      Projection: u.a
        TableScan: u

SELECT DISTINCT ON (a) a, b FROM t
  Projection: first_value(t.a) AS a, first_value(t.b) AS b
    Aggregate: groupBy=[[t.a]], aggr=[[first_value(t.a), first_value(t.b)]]
      TableScan: t

SELECT DISTINCT ON (a) b AS x, c FROM t ORDER BY a, b DESC
  Projection: first_value(x) ORDER BY [t.a ASC NULLS LAST, t.b DESC NULLS FIRST] AS x, first_value(t.c) ORDER BY [t.a ASC NULLS LAST, t.b DESC NULLS FIRST] AS c
    Sort: t.a ASC NULLS LAST
      Aggregate: groupBy=[[t.a]], aggr=[[first_value(t.b AS x) ORDER BY [t.a ASC NULLS LAST, t.b DESC NULLS FIRST], first_value(t.c) ORDER BY [t.a ASC NULLS LAST, t.b DESC NULLS FIRST]]]
        TableScan: t

SELECT DISTINCT ON (a + 1, b) c, a FROM t AS s ORDER BY a + 1, b, c
  Projection: first_value(s.c) ORDER BY [CAST(s.a AS Int64) + Int64(1) ASC NULLS LAST, s.b ASC NULLS LAST, s.c ASC NULLS LAST] AS c, first_value(s.a) ORDER BY [CAST(s.a AS Int64) + Int64(1) ASC NULLS LAST, s.b ASC NULLS LAST, s.c ASC NULLS LAST] AS a
    Sort: s.a + Int64(1) ASC NULLS LAST, s.b ASC NULLS LAST
      Aggregate: groupBy=[[CAST(s.a AS Int64) + Int64(1), s.b]], aggr=[[first_value(s.c) ORDER BY [CAST(s.a AS Int64) + Int64(1) ASC NULLS LAST, s.b ASC NULLS LAST, s.c ASC NULLS LAST], first_value(s.a) ORDER BY [CAST(s.a AS Int64) + Int64(1) ASC NULLS LAST, s.b ASC NULLS LAST, s.c ASC NULLS LAST]]]
        SubqueryAlias: s
          TableScan: t

SELECT a FROM t WHERE EXISTS (SELECT DISTINCT d FROM u WHERE u.a = t.a)
  Projection: t.a
    Filter: EXISTS (<subquery>)
      Subquery:
        Aggregate: groupBy=[[u.d]], aggr=[[]]
          Projection: u.d
            Filter: u.a = outer_ref(t.a)
              TableScan: u
      TableScan: t
`);

testRule('eliminate_aggregate_distinct', TABLES, `
SELECT max(DISTINCT a) FROM t
  Projection: max(DISTINCT t.a)
    Aggregate: groupBy=[[]], aggr=[[max(t.a) AS max(DISTINCT t.a)]]
      TableScan: t

SELECT b, min(DISTINCT a) + 1, max(b) FROM t GROUP BY b
  Projection: t.b, CAST(min(DISTINCT t.a) AS Int64) + Int64(1), max(t.b)
    Aggregate: groupBy=[[t.b]], aggr=[[min(t.a) AS min(DISTINCT t.a), max(t.b)]]
      TableScan: t

SELECT max(DISTINCT a), count(DISTINCT a) FROM t
  (same)

SELECT max(DISTINCT a) FILTER (WHERE b > 1) AS m, sum(b) FROM t
  Projection: max(DISTINCT t.a) FILTER (WHERE t.b > Int64(1)) AS m, sum(t.b)
    Aggregate: groupBy=[[]], aggr=[[max(t.a) FILTER (WHERE t.b > Int32(1)) AS max(DISTINCT t.a) FILTER (WHERE t.b > Int64(1)), sum(CAST(t.b AS Int64))]]
      TableScan: t

SELECT max(a) FROM t
  (same)

SELECT bit_and(DISTINCT a), bit_or(DISTINCT b), bool_and(DISTINCT a > 1) FROM t
  Projection: bit_and(DISTINCT t.a), bit_or(DISTINCT t.b), bool_and(DISTINCT t.a > Int64(1))
    Aggregate: groupBy=[[]], aggr=[[bit_and(t.a) AS bit_and(DISTINCT t.a), bit_or(t.b) AS bit_or(DISTINCT t.b), bool_and(t.a > Int32(1)) AS bool_and(DISTINCT t.a > Int64(1))]]
      TableScan: t

SELECT bit_xor(DISTINCT a) FROM t
  (same)

SELECT approx_distinct(DISTINCT a) FROM t
  Projection: approx_distinct(DISTINCT t.a)
    Aggregate: groupBy=[[]], aggr=[[approx_distinct(t.a) AS approx_distinct(DISTINCT t.a)]]
      TableScan: t
`);

testRule('single_distinct_aggregation_to_group_by', TABLES, `
SELECT count(DISTINCT a) FROM t
  Projection: count(DISTINCT t.a)
    Projection: count(alias1) AS count(DISTINCT t.a)
      Aggregate: groupBy=[[]], aggr=[[count(alias1)]]
        Aggregate: groupBy=[[t.a AS alias1]], aggr=[[]]
          TableScan: t

SELECT b, count(DISTINCT a) FROM t GROUP BY b
  Projection: t.b, count(DISTINCT t.a)
    Projection: t.b, count(alias1) AS count(DISTINCT t.a)
      Aggregate: groupBy=[[t.b]], aggr=[[count(alias1)]]
        Aggregate: groupBy=[[t.b, t.a AS alias1]], aggr=[[]]
          TableScan: t

SELECT b + 1 AS n, c, count(DISTINCT a) FROM t GROUP BY b + 1, c
  Projection: t.b + Int64(1) AS n, t.c, count(DISTINCT t.a)
    Projection: group_alias_0 AS t.b + Int64(1), t.c, count(alias1) AS count(DISTINCT t.a)
      Aggregate: groupBy=[[group_alias_0, t.c]], aggr=[[count(alias1)]]
        Aggregate: groupBy=[[CAST(t.b AS Int64) + Int64(1) AS group_alias_0, t.c, t.a AS alias1]], aggr=[[]]
          TableScan: t

SELECT count(DISTINCT a), max(DISTINCT a) FROM t
  Projection: count(DISTINCT t.a), max(DISTINCT t.a)
    Projection: count(alias1) AS count(DISTINCT t.a), max(alias1) AS max(DISTINCT t.a)
      Aggregate: groupBy=[[]], aggr=[[count(alias1), max(alias1)]]
        Aggregate: groupBy=[[t.a AS alias1]], aggr=[[]]
          TableScan: t

SELECT count(DISTINCT a), count(DISTINCT b) FROM t
  (same)

SELECT count(DISTINCT a), sum(b), min(b), max(f) FROM t
  Projection: count(DISTINCT t.a), sum(t.b), min(t.b), max(t.f)
    Projection: count(alias1) AS count(DISTINCT t.a), sum(alias2) AS sum(t.b), min(alias3) AS min(t.b), max(alias4) AS max(t.f)
      Aggregate: groupBy=[[]], aggr=[[count(alias1), sum(alias2), min(alias3), max(alias4)]]
        Aggregate: groupBy=[[t.a AS alias1]], aggr=[[sum(CAST(t.b AS Int64)) AS alias2, min(t.b) AS alias3, max(t.f) AS alias4]]
          TableScan: t

SELECT count(DISTINCT a), sum(DISTINCT a), sum(a) FROM t
  (same)

SELECT count(DISTINCT a), avg(b) FROM t
  (same)

SELECT count(DISTINCT a), count(b) FROM t
  (same)

SELECT count(DISTINCT c), count(b), count(*) FROM t
  Projection: count(DISTINCT t.c), count(t.b), count(Int64(1)) AS count(*)
    Projection: count(alias1) AS count(DISTINCT t.c), CASE WHEN sum(alias2) IS NOT NULL THEN sum(alias2) ELSE Int64(0) END AS count(t.b), CASE WHEN sum(alias3) IS NOT NULL THEN sum(alias3) ELSE Int64(0) END AS count(Int64(1))
      Aggregate: groupBy=[[]], aggr=[[count(alias1), sum(alias2), sum(alias3)]]
        Aggregate: groupBy=[[t.c AS alias1]], aggr=[[count(t.b) AS alias2, count(Int64(1)) AS alias3]]
          TableScan: t

SELECT b, count(DISTINCT f), count(a) FROM t GROUP BY b
  Projection: t.b, count(DISTINCT t.f), count(t.a)
    Projection: t.b, count(alias1) AS count(DISTINCT t.f), CASE WHEN sum(alias2) IS NOT NULL THEN sum(alias2) ELSE Int64(0) END AS count(t.a)
      Aggregate: groupBy=[[t.b]], aggr=[[count(alias1), sum(alias2)]]
        Aggregate: groupBy=[[t.b, t.f AS alias1]], aggr=[[count(t.a) AS alias2]]
          TableScan: t

SELECT count(DISTINCT a + b) FROM t
  Projection: count(DISTINCT t.a + t.b)
    Projection: count(alias1) AS count(DISTINCT t.a + t.b)
      Aggregate: groupBy=[[]], aggr=[[count(alias1)]]
        Aggregate: groupBy=[[t.a + t.b AS alias1]], aggr=[[]]
          TableScan: t

SELECT count(DISTINCT a) FILTER (WHERE b > 1) FROM t
  (same)

SELECT count(DISTINCT a), sum(b) FILTER (WHERE a > 1) FROM t
  (same)

SELECT array_agg(DISTINCT a ORDER BY a) FROM t
  (same)

SELECT b, count(DISTINCT a) FROM t GROUP BY CUBE (b)
  (same)

SELECT corr(DISTINCT f, f) FROM t
  Projection: corr(DISTINCT t.f,t.f)
    Projection: corr(alias1,alias1) AS corr(DISTINCT t.f,t.f)
      Aggregate: groupBy=[[]], aggr=[[corr(alias1, alias1)]]
        Aggregate: groupBy=[[t.f AS alias1]], aggr=[[]]
          TableScan: t

SELECT sum(DISTINCT a), sum(b) FROM t
  Projection: sum(DISTINCT t.a), sum(t.b)
    Projection: sum(alias1) AS sum(DISTINCT t.a), sum(alias2) AS sum(t.b)
      Aggregate: groupBy=[[]], aggr=[[sum(alias1), sum(alias2)]]
        Aggregate: groupBy=[[CAST(t.a AS Int64) AS alias1]], aggr=[[sum(CAST(t.b AS Int64)) AS alias2]]
          TableScan: t

SELECT count(a) FROM t
  (same)

SELECT a FROM t WHERE a = (SELECT count(DISTINCT d) FROM u)
  Projection: t.a
    Filter: CAST(t.a AS Int64) = (<subquery>)
      Subquery:
        Projection: count(DISTINCT u.d)
          Projection: count(alias1) AS count(DISTINCT u.d)
            Aggregate: groupBy=[[]], aggr=[[count(alias1)]]
              Aggregate: groupBy=[[u.d AS alias1]], aggr=[[]]
                TableScan: u
      TableScan: t
`);
