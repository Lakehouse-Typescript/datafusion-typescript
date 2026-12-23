import { testRule } from '../support/optimize.ts';

const TABLES = [
  'CREATE TABLE t (a INT, b INT, c VARCHAR, f DOUBLE)', 'CREATE TABLE u (a INT, d INT)', 'CREATE TABLE k (id INT NOT NULL, v INT, w INT, PRIMARY KEY (id))',
];

testRule('eliminate_duplicated_expr', TABLES, `
SELECT * FROM t ORDER BY a, b, a DESC
  Sort: t.a ASC NULLS LAST, t.b ASC NULLS LAST
    Projection: t.a, t.b, t.c, t.f
      TableScan: t

SELECT * FROM t ORDER BY a, b
  (same)

SELECT * FROM k ORDER BY id, v, w
  Sort: k.id ASC NULLS LAST
    Projection: k.id, k.v, k.w
      TableScan: k

SELECT * FROM k ORDER BY v, id, w
  Sort: k.v ASC NULLS LAST, k.id ASC NULLS LAST
    Projection: k.id, k.v, k.w
      TableScan: k

SELECT * FROM k ORDER BY id + 1, id, v + 1
  (same)

SELECT count(*) FROM t GROUP BY a, b, a
  Projection: count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[t.a, t.b]], aggr=[[count(Int64(1))]]
      TableScan: t

SELECT count(*) FROM t GROUP BY a, a
  Projection: count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[t.a]], aggr=[[count(Int64(1))]]
      TableScan: t

SELECT count(*) FROM t GROUP BY a, b
  (same)
`);

testRule('eliminate_filter', TABLES, `
SELECT a FROM t WHERE true
  Projection: t.a
    TableScan: t

SELECT a FROM t WHERE false
  Projection: t.a
    EmptyRelation: rows=0

SELECT a FROM t WHERE NULL
  Projection: t.a
    EmptyRelation: rows=0

SELECT a FROM t WHERE a = 1 AND false
  Projection: t.a
    EmptyRelation: rows=0

SELECT a FROM t WHERE a = 1 AND NULL
  Projection: t.a
    EmptyRelation: rows=0

SELECT a FROM t WHERE a IS NULL AND NULL
  Projection: t.a
    EmptyRelation: rows=0

SELECT a FROM t WHERE NULL AND (a = 1 OR b IS NOT NULL)
  Projection: t.a
    EmptyRelation: rows=0

SELECT a FROM t WHERE 1 / a = 1 AND NULL
  (same)

SELECT a FROM t WHERE NULL AND abs(a) = 1
  (same)

SELECT a FROM t WHERE -a = 1 AND NULL
  (same)

SELECT a FROM t WHERE a = 1 OR NULL
  Projection: t.a
    Filter: t.a = Int32(1)
      TableScan: t

SELECT a FROM t WHERE NULL OR a = 1
  Projection: t.a
    Filter: t.a = Int32(1)
      TableScan: t

SELECT a FROM t WHERE abs(a) = 1 AND (b = 2 OR NULL)
  Projection: t.a
    Filter: abs(t.a) = Int32(1) AND t.b = Int32(2)
      TableScan: t

SELECT a FROM t WHERE a IN (1, NULL, 2)
  Projection: t.a
    Filter: t.a IN ([Int32(1), Int32(2)])
      TableScan: t

SELECT a FROM t WHERE a IN (b, NULL)
  Projection: t.a
    Filter: t.b = t.a
      TableScan: t projection=[a, b]

SELECT a FROM t WHERE a NOT IN (1, NULL, 2)
  Projection: t.a
    EmptyRelation: rows=0

SELECT a FROM t WHERE a IN (1, 2, 5, 7)
  (same)

SELECT a FROM t WHERE a > 1
  (same)

SELECT a FROM t WHERE a IN (SELECT a FROM u WHERE d IN (1, NULL, 3))
  Projection: t.a
    LeftSemi Join: t.a = __correlated_sq_1.a
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.a
          Filter: u.d IN ([Int32(1), Int32(3)])
            TableScan: u

SELECT count(*) FROM t WHERE NULL
  Projection: count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
      EmptyRelation: rows=0
`);

testRule('eliminate_limit', TABLES, `
SELECT a FROM t LIMIT 0
  EmptyRelation: rows=0

SELECT a FROM t LIMIT 0 OFFSET 5
  EmptyRelation: rows=0

SELECT a FROM t OFFSET 0
  Projection: t.a
    TableScan: t

SELECT a FROM t OFFSET 1
  (same)

SELECT a FROM t LIMIT ALL
  (same)

SELECT a FROM t LIMIT 5
  (same)

SELECT a FROM t LIMIT -1
  ! Error during planning: LIMIT must be >= 0, '-1' was provided

SELECT a FROM t OFFSET -1
  ! Error during planning: OFFSET must be >=0, '-1' was provided

SELECT a FROM t WHERE a IN (SELECT a FROM u LIMIT 0)
  Projection: t.a
    LeftSemi Join: t.a = __correlated_sq_1.a
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        EmptyRelation: rows=0
`);

testRule('eliminate_group_by_constant', TABLES, `
SELECT a, 'x', count(c) FROM t GROUP BY a, 'x'
  Projection: t.a, Utf8("x"), count(t.c)
    Projection: t.a, Utf8("x"), count(t.c)
      Aggregate: groupBy=[[t.a]], aggr=[[count(t.c)]]
        TableScan: t

SELECT 'x', count(c) FROM t GROUP BY 'x'
  (same)

SELECT a, 'x' AS x, a + 1 AS n FROM t GROUP BY a, 'x', a + 1
  Projection: t.a, Utf8("x") AS x, t.a + Int64(1) AS n
    Projection: t.a, Utf8("x"), CAST(t.a AS Int64) + Int64(1)
      Aggregate: groupBy=[[t.a]], aggr=[[]]
        TableScan: t

SELECT a, a + b, sum(f) FROM t GROUP BY a, a + b
  (same)

SELECT b + a, b, a, sum(f) FROM t GROUP BY b + a, b, a
  Projection: t.b + t.a, t.b, t.a, sum(t.f)
    Projection: t.b + t.a, t.b, t.a, sum(t.f)
      Aggregate: groupBy=[[t.b, t.a]], aggr=[[sum(t.f)]]
        TableScan: t

SELECT a, abs(a), -a, CAST(a AS VARCHAR) AS v, TRY_CAST(a AS BIGINT) AS w, sum(f) FROM t GROUP BY a, abs(a), -a, CAST(a AS VARCHAR), TRY_CAST(a AS BIGINT)
  ! Schema error: Schema contains duplicate unqualified field name "t.a"

SELECT a, random() FROM t GROUP BY a, random()
  (same)

SELECT a, a IS NULL FROM t GROUP BY a, a IS NULL
  (same)

SELECT a + 1, a + 2 FROM t GROUP BY a + 1, a + 2
  (same)

SELECT a, 'x', count(c) FROM t GROUP BY ROLLUP (a, 'x')
  (same)

SELECT a FROM t GROUP BY a
  (same)
`);
