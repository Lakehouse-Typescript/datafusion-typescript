import { testRule } from '../support/optimize.ts';

testRule('rewrite_set_comparison', ['CREATE TABLE t (a INT, b INT)', 'CREATE TABLE u (a INT, d BIGINT)'], `
SELECT a FROM t WHERE a > ANY (SELECT a FROM u)
  Projection: t.a
    Filter: CASE WHEN EXISTS (<subquery>) THEN Boolean(true) WHEN EXISTS (<subquery>) THEN Boolean(NULL) ELSE Boolean(false) END
      Subquery:
        Filter: outer_ref(t.a) > u.a IS TRUE
          Projection: u.a
            TableScan: u
      Subquery:
        Filter: outer_ref(t.a) > u.a IS NULL
          Projection: u.a
            TableScan: u
      TableScan: t

SELECT a FROM t WHERE a + b <= ALL (SELECT d FROM u WHERE u.a = t.a)
  Projection: t.a
    Filter: CASE WHEN EXISTS (<subquery>) THEN Boolean(false) WHEN EXISTS (<subquery>) THEN Boolean(NULL) ELSE Boolean(true) END
      Subquery:
        Filter: CAST(outer_ref(t.a) + outer_ref(t.b) AS Int64) <= u.d IS FALSE
          Projection: u.d
            Filter: u.a = outer_ref(t.a)
              TableScan: u
      Subquery:
        Filter: CAST(outer_ref(t.a) + outer_ref(t.b) AS Int64) <= u.d IS NULL
          Projection: u.d
            Filter: u.a = outer_ref(t.a)
              TableScan: u
      TableScan: t

SELECT a < ANY (SELECT d FROM u) FROM t
  Projection: CASE WHEN EXISTS (<subquery>) THEN Boolean(true) WHEN EXISTS (<subquery>) THEN Boolean(NULL) ELSE Boolean(false) END AS t.a < ANY
    Subquery:
      Filter: CAST(outer_ref(t.a) AS Int64) < u.d IS TRUE
        Projection: u.d
          TableScan: u
    Subquery:
      Filter: CAST(outer_ref(t.a) AS Int64) < u.d IS NULL
        Projection: u.d
          TableScan: u
    TableScan: t

SELECT a FROM t WHERE a IN (SELECT a FROM u WHERE d <> ALL (SELECT b FROM t))
  Projection: t.a
    Filter: t.a IN (<subquery>)
      Subquery:
        Projection: u.a
          Filter: CASE WHEN EXISTS (<subquery>) THEN Boolean(false) WHEN EXISTS (<subquery>) THEN Boolean(NULL) ELSE Boolean(true) END
            Subquery:
              Filter: outer_ref(u.d) != t.b IS FALSE
                Projection: CAST(t.b AS Int64)
                  TableScan: t
            Subquery:
              Filter: outer_ref(u.d) != t.b IS NULL
                Projection: CAST(t.b AS Int64)
                  TableScan: t
            TableScan: u
      TableScan: t

SELECT a FROM t WHERE a = ANY (SELECT a FROM u)
  Projection: t.a
    Filter: CASE WHEN EXISTS (<subquery>) THEN Boolean(true) WHEN EXISTS (<subquery>) THEN Boolean(NULL) ELSE Boolean(false) END
      Subquery:
        Filter: outer_ref(t.a) = u.a IS TRUE
          Projection: u.a
            TableScan: u
      Subquery:
        Filter: outer_ref(t.a) = u.a IS NULL
          Projection: u.a
            TableScan: u
      TableScan: t

SELECT a FROM t WHERE a > 1
  (same)
`);
