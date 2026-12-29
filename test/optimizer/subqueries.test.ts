import assert from 'node:assert/strict';
import { test } from 'node:test';
import { planAfter, sessionWith, testRule } from '../support/optimize.ts';

const TABLES = [
  'CREATE TABLE t (a BIGINT, b BIGINT, c VARCHAR)', 'CREATE TABLE u (a BIGINT, b BIGINT, c VARCHAR)', 'CREATE TABLE v (a BIGINT, b BIGINT, d DOUBLE)',
  'CREATE TABLE n (a BIGINT NOT NULL, b BIGINT NOT NULL)', 'CREATE TABLE m (a BIGINT NOT NULL, b BIGINT NOT NULL)',
];

test('lifting an outer expression requires one deterministic aggregate row', async () => {
  const state = await sessionWith(TABLES);
  for (const inner of [
    't.a + count(*) FROM u WHERE u.b = t.b GROUP BY u.b',
    't.a + count(*) FROM u WHERE u.b = t.b HAVING count(*) > 0',
    't.a + count(*) + sum(u.a) FROM u WHERE u.b = t.b',
    'sum(u.a + t.a) FROM u WHERE u.b = t.b',
    't.a + count(*) + random() FROM u WHERE u.b = t.b',
  ]) {
    const sql = `SELECT (SELECT ${inner}) AS v FROM t`;
    assert.equal(await planAfter(state, 'scalar_subquery_to_join', sql), '(same)', sql);
  }
});

testRule('decorrelate_predicate_subquery', TABLES, `
select a from t where a in (select a from u)
  Projection: t.a
    LeftSemi Join:  Filter: t.a = __correlated_sq_1.a
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.a
          TableScan: u

select a from t where a not in (select a from u)
  Projection: t.a
    LeftAnti Join:  Filter: t.a = __correlated_sq_1.a null_aware
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.a
          TableScan: u

select a from n where a not in (select a from m)
  Projection: n.a
    LeftAnti Join:  Filter: n.a = __correlated_sq_1.a
      TableScan: n
      SubqueryAlias: __correlated_sq_1
        Projection: m.a
          TableScan: m

select a from t where a not in (select a from u where u.b = t.b)
  Projection: t.a
    LeftAnti Join:  Filter: t.a = __correlated_sq_1.a AND __correlated_sq_1.b = t.b null_aware
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.a, u.b
          TableScan: u

select a from t where a not in (select a from u where u.a = t.a)
  Projection: t.a
    LeftAnti Join:  Filter: t.a = __correlated_sq_1.a
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.a
          TableScan: u

select a from t where a not in (select a from u where a is not null)
  Projection: t.a
    LeftAnti Join:  Filter: t.a = __correlated_sq_1.a null_aware
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.a
          Filter: u.a IS NOT NULL
            TableScan: u

select a from t where a + b not in (select a - b from u where u.b > t.b)
  Projection: t.a
    LeftAnti Join:  Filter: t.a + t.b = __correlated_sq_1.u.a - u.b AND __correlated_sq_1.b > t.b null_aware
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.a - u.b, u.b
          TableScan: u

select a from t where (a, b) not in (select a, b from u where u.c = t.c)
  Projection: t.a
    LeftAnti Join:  Filter: t.a = __correlated_sq_1.a AND t.b = __correlated_sq_1.b AND __correlated_sq_1.c = t.c null_aware(value_keys=2)
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.a, u.b, u.c
          TableScan: u

select a from t where 1 not in (select a from u)
  Projection: t.a
    Projection: t.a, t.b, t.c
      LeftAnti Join:  Filter: __correlated_sq_1_value = __correlated_sq_1.a null_aware
        Projection: t.a, t.b, t.c, Int64(1) AS __correlated_sq_1_value
          TableScan: t
        SubqueryAlias: __correlated_sq_1
          Projection: u.a
            TableScan: u

select a from t where (1, a) not in (select a, b from u)
  Projection: t.a
    Projection: t.a, t.b, t.c
      LeftAnti Join:  Filter: __correlated_sq_1_value_0 = __correlated_sq_1.a AND t.a = __correlated_sq_1.b null_aware(value_keys=2)
        Projection: t.a, t.b, t.c, Int64(1) AS __correlated_sq_1_value_0
          TableScan: t
        SubqueryAlias: __correlated_sq_1
          Projection: u.a, u.b
            TableScan: u

select a from t where exists (select 1 from u)
  Projection: t.a
    LeftSemi Join:  Filter: Boolean(true)
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: Int64(1)
          TableScan: u

select a from t where not exists (select 1 from u where u.b = t.b)
  Projection: t.a
    LeftAnti Join:  Filter: __correlated_sq_1.b = t.b
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: Int64(1), u.b
          TableScan: u

select a from t where a not in (select a from u) or b > a
  Projection: t.a
    Projection: t.a, t.b, t.c
      Filter: NOT __correlated_sq_1.mark OR t.b > t.a
        LeftMark Join:  Filter: t.a = __correlated_sq_1.a null_aware
          TableScan: t
          Projection: __correlated_sq_1.a
            SubqueryAlias: __correlated_sq_1
              Projection: u.a
                TableScan: u

select a from t where not exists (select a from u where u.b = t.b) or b > a
  Projection: t.a
    Projection: t.a, t.b, t.c
      Filter: NOT __correlated_sq_1.mark OR t.b > t.a
        LeftMark Join:  Filter: __correlated_sq_1.b = t.b
          TableScan: t
          Projection: __correlated_sq_1.b
            SubqueryAlias: __correlated_sq_1
              Projection: u.a, u.b
                TableScan: u

select a, a in (select a from u) from t
  Projection: t.a, __correlated_sq_1.mark AS IN
    LeftMark Join:  Filter: t.a = __correlated_sq_1.a null_aware
      TableScan: t
      Projection: __correlated_sq_1.a
        SubqueryAlias: __correlated_sq_1
          Projection: u.a
            TableScan: u

select a, a not in (select a from u where u.b = t.b) as q from t
  Projection: t.a, NOT __correlated_sq_1.mark AS q
    LeftMark Join:  Filter: t.a = __correlated_sq_1.a AND __correlated_sq_1.b = t.b null_aware
      TableScan: t
      Projection: __correlated_sq_1.a, __correlated_sq_1.b
        SubqueryAlias: __correlated_sq_1
          Projection: u.a, u.b
            TableScan: u

select a, a in (select a from u where u.b > t.b) as q from t
  Projection: t.a, __correlated_sq_1.mark AS q
    LeftMark Join:  Filter: t.a = __correlated_sq_1.a AND __correlated_sq_1.b > t.b null_aware
      TableScan: t
      Projection: __correlated_sq_1.a, __correlated_sq_1.b
        SubqueryAlias: __correlated_sq_1
          Projection: u.a, u.b
            TableScan: u

select a, a in (select b from m) as q from n
  Projection: n.a, __correlated_sq_1.mark AS q
    LeftMark Join:  Filter: n.a = __correlated_sq_1.b
      TableScan: n
      Projection: __correlated_sq_1.b
        SubqueryAlias: __correlated_sq_1
          Projection: m.b
            TableScan: m

select a, (a, b) in (select a, b from u) from t
  Projection: t.a, __correlated_sq_1.mark AS IN
    LeftMark Join:  Filter: t.a = __correlated_sq_1.a AND t.b = __correlated_sq_1.b null_aware(value_keys=2)
      TableScan: t
      Projection: __correlated_sq_1.a, __correlated_sq_1.b
        SubqueryAlias: __correlated_sq_1
          Projection: u.a, u.b
            TableScan: u

select a from t where exists (select count(*) from u where u.b = t.b)
  Projection: t.a
    Projection: t.a, t.b, t.c
      Filter: Boolean(true)
        Left Join:  Filter: __correlated_sq_1.b = t.b
          TableScan: t
          SubqueryAlias: __correlated_sq_1
            Projection: count(Int64(1)) AS count(*), u.b, __always_true
              Aggregate: groupBy=[[u.b, Boolean(true) AS __always_true]], aggr=[[count(Int64(1))]]
                TableScan: u

select a from t where exists (select count(*) from u where u.b = t.b having count(*) > 1)
  Projection: t.a
    LeftSemi Join:  Filter: __correlated_sq_1.b = t.b
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: count(Int64(1)) AS count(*), u.b
          Filter: count(Int64(1)) > Int64(1)
            Aggregate: groupBy=[[u.b, Boolean(true) AS __always_true]], aggr=[[count(Int64(1))]]
              TableScan: u

select a from t where exists (select max(a) from u where u.b = t.b having max(a) > 1)
  Projection: t.a
    LeftSemi Join:  Filter: __correlated_sq_1.b = t.b
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: max(u.a), u.b
          Filter: max(u.a) > Int64(1)
            Aggregate: groupBy=[[u.b, Boolean(true) AS __always_true]], aggr=[[max(u.a)]]
              TableScan: u

select a from t where a in (select max(a) from u where u.b = t.b)
  Projection: t.a
    LeftSemi Join:  Filter: t.a = __correlated_sq_1.max(u.a) AND __correlated_sq_1.b = t.b
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: max(u.a), u.b
          Aggregate: groupBy=[[u.b]], aggr=[[max(u.a)]]
            TableScan: u

select a from t where a not in (select max(a) from u where u.b = t.b)
  (same)

select a from t where a in (select count(*) from u where u.b = t.b)
  (same)

select a from t where exists (select a from u where u.b = t.b limit 1)
  Projection: t.a
    LeftSemi Join:  Filter: __correlated_sq_1.b = t.b
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.a, u.b
          TableScan: u

select a from t where not exists (select a from u where u.b = t.b limit 0)
  Projection: t.a
    LeftAnti Join:  Filter: Boolean(true)
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        EmptyRelation: rows=0

select a from t where exists (select a from u where u.b = t.b limit 1 offset 1)
  (same)

select a from t where exists (select a from (select a from u where u.b = t.b limit 3) x where x.a > 5)
  (same)

select a from t where exists (select count(*) from (select a from u where u.b = t.b limit 3) x)
  Projection: t.a
    Projection: t.a, t.b, t.c
      Filter: Boolean(true)
        Left Join:  Filter: __correlated_sq_1.b = t.b
          TableScan: t
          SubqueryAlias: __correlated_sq_1
            Projection: count(Int64(1)) AS count(*), x.b, __always_true
              Aggregate: groupBy=[[x.b, Boolean(true) AS __always_true]], aggr=[[count(Int64(1))]]
                SubqueryAlias: x
                  Projection: u.a, u.b
                    TableScan: u

select a from t where a in (select a from u where u.b = t.b limit 1)
  (same)

select a from t where a in (select row_number() over (partition by c order by a) from u where u.b = t.b)
  Projection: t.a
    LeftSemi Join:  Filter: CAST(t.a AS Decimal128(20, 0)) = __correlated_sq_1.row_number() PARTITION BY [u.c] ORDER BY [u.a ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW AND __correlated_sq_1.b = t.b
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: CAST(row_number() PARTITION BY [u.c] ORDER BY [u.a ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW AS Decimal128(20, 0)), u.b
          WindowAggr: windowExpr=[[row_number() PARTITION BY [u.c, u.b] ORDER BY [u.a ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW AS row_number() PARTITION BY [u.c] ORDER BY [u.a ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
            TableScan: u

select a from t where a in (select row_number() over (order by a) from u where u.b > t.b)
  (same)

select a from t where a in (select a from u where u.b = t.b group by grouping sets ((a, b), (b)))
  Projection: t.a
    LeftSemi Join:  Filter: t.a = __correlated_sq_1.a AND __correlated_sq_1.b = t.b
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.a, u.b
          Aggregate: groupBy=[[GROUPING SETS ((u.a, u.b), (u.b))]], aggr=[[]]
            TableScan: u

select a from t where a in (select a from u where u.b = t.b group by grouping sets ((a), (c)))
  Projection: t.a
    LeftSemi Join:  Filter: t.a = __correlated_sq_1.a AND __correlated_sq_1.b = t.b
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.a, u.b
          Aggregate: groupBy=[[GROUPING SETS ((u.a, u.b), (u.c, u.b))]], aggr=[[]]
            TableScan: u

select a from t where a in (select a from u where u.b = t.b group by rollup (a, b))
  (same)

select a from t where a in (select a from u where u.b in (select b from v where v.a = u.a))
  Projection: t.a
    LeftSemi Join:  Filter: t.a = __correlated_sq_2.a
      TableScan: t
      SubqueryAlias: __correlated_sq_2
        Projection: u.a
          LeftSemi Join:  Filter: u.b = __correlated_sq_1.b AND __correlated_sq_1.a = u.a
            TableScan: u
            SubqueryAlias: __correlated_sq_1
              Projection: v.b, v.a
                TableScan: v

select a from t where exists (select 1 from u where exists (select 1 from v where v.a = t.a and v.b = u.b))
  Projection: t.a
    LeftSemi Join:  Filter: Boolean(true)
      TableScan: t
      SubqueryAlias: __correlated_sq_2
        Projection: Int64(1)
          LeftSemi Join:  Filter: __correlated_sq_1.a = t.a AND __correlated_sq_1.b = u.b
            TableScan: u
            SubqueryAlias: __correlated_sq_1
              Projection: Int64(1), v.a, v.b
                TableScan: v

select a from t where a in (select a from u where u.b = t.b union all select a from v)
  (same)

select a from t where a in (select u.a from u left join (select * from v where v.b = t.b) w on u.a = w.a)
  (same)

select a from t where a in (select unnest([u.a, u.b]) from u where u.b = t.b)
  Projection: t.a
    LeftSemi Join:  Filter: t.a = __correlated_sq_1.UNNEST(make_array(u.a,u.b)) AND __correlated_sq_1.b = t.b
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: __unnest_placeholder(make_array(u.a,u.b),depth=1) AS UNNEST(make_array(u.a,u.b)), u.b
          Unnest: lists[__unnest_placeholder(make_array(u.a,u.b))|depth=1] structs[]
            Projection: make_array(u.a, u.b) AS __unnest_placeholder(make_array(u.a,u.b)), u.b
              TableScan: u

select a from t where a in (select t.a from u)
  (same)

select a from t where a in (select unnest(arr) from (select [a, b] as arr from u where u.b = t.b) x)
  Projection: t.a
    LeftSemi Join:  Filter: t.a = __correlated_sq_1.UNNEST(x.arr) AND __correlated_sq_1.b = t.b
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: __unnest_placeholder(x.arr,depth=1) AS UNNEST(x.arr), x.b
          Unnest: lists[__unnest_placeholder(x.arr)|depth=1] structs[]
            Projection: x.arr AS __unnest_placeholder(x.arr), x.b
              SubqueryAlias: x
                Projection: make_array(u.a, u.b) AS arr, u.b
                  TableScan: u

select a from t where exists (select 1 from (select a, b from u where u.b = t.b) x join v on x.a = v.a)
  Projection: t.a
    LeftSemi Join:  Filter: __correlated_sq_1.b = t.b
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: Int64(1), x.b
          Inner Join:  Filter: x.a = v.a
            SubqueryAlias: x
              Projection: u.a, u.b
                TableScan: u
            TableScan: v

select a from t where exists (select 1 from (select a from u where u.b = t.b) x join v on x.a = v.a group by x.a)
  ! Schema error: No field named x.b. Did you mean 'v.b'?
`);

testRule('scalar_subquery_to_join', TABLES, `
select a from t where b > (select max(b) from u)
  (same)

select a from t where b > (select max(b) from u where u.a = t.a)
  Projection: t.a
    Projection: t.a, t.b, t.c
      Filter: t.b > __scalar_sq_1.max(u.b)
        Left Join:  Filter: __scalar_sq_1.a = t.a
          TableScan: t
          SubqueryAlias: __scalar_sq_1
            Projection: max(u.b), u.a, __always_true
              Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[max(u.b)]]
                TableScan: u

select a, (select count(*) from u where u.a = t.a) from t
  Projection: t.a, CASE WHEN __scalar_sq_1.__always_true IS NULL THEN Int64(0) ELSE __scalar_sq_1.count(*) END AS count(*)
    Left Join:  Filter: __scalar_sq_1.a = t.a
      TableScan: t
      SubqueryAlias: __scalar_sq_1
        Projection: count(Int64(1)) AS count(*), u.a, __always_true
          Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[count(Int64(1))]]
            TableScan: u

select a, (select count(b) + max(b) from u where u.a = t.a) as q from t
  Projection: t.a, __scalar_sq_1.count(u.b) + max(u.b) AS q
    Left Join:  Filter: __scalar_sq_1.a = t.a
      TableScan: t
      SubqueryAlias: __scalar_sq_1
        Projection: count(u.b) + max(u.b), u.a, __always_true
          Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[count(u.b), max(u.b)]]
            TableScan: u

select a, (select count(*) as n from u where u.a = t.a having count(*) > 1) as q from t
  Projection: t.a, __scalar_sq_1.n AS q
    Left Join:  Filter: __scalar_sq_1.a = t.a
      TableScan: t
      SubqueryAlias: __scalar_sq_1
        Projection: count(Int64(1)) AS count(*) AS n, u.a
          Filter: count(Int64(1)) > Int64(1)
            Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[count(Int64(1))]]
              TableScan: u

select a, (select n from (select count(*) as n from u where u.a = t.a) x where n > 1) as q from t
  Projection: t.a, __scalar_sq_1.n AS q
    Left Join:  Filter: __scalar_sq_1.a = t.a
      TableScan: t
      SubqueryAlias: __scalar_sq_1
        Projection: x.n, x.a
          Filter: x.n > Int64(1)
            SubqueryAlias: x
              Projection: count(Int64(1)) AS count(*) AS n, u.a, __always_true
                Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[count(Int64(1))]]
                  TableScan: u

select a, (select n * n from (select count(*) as n from u where u.a = t.a) x) as q from t
  Projection: t.a, CASE WHEN __scalar_sq_1.__always_true IS NULL THEN Int64(0) ELSE __scalar_sq_1.x.n * x.n END AS q
    Left Join:  Filter: __scalar_sq_1.a = t.a
      TableScan: t
      SubqueryAlias: __scalar_sq_1
        Projection: x.n * x.n, x.a, x.__always_true
          SubqueryAlias: x
            Projection: count(Int64(1)) AS count(*) AS n, u.a, __always_true
              Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[count(Int64(1))]]
                TableScan: u

select a, (select count(*) as n from u where u.a = t.a having 1 / count(*) > 1) as q from t
  Projection: t.a, __scalar_sq_1.n AS q
    Left Join:  Filter: __scalar_sq_1.a = t.a
      TableScan: t
      SubqueryAlias: __scalar_sq_1
        Projection: count(Int64(1)) AS count(*) AS n, u.a
          Filter: Int64(1) / count(Int64(1)) > Int64(1)
            Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[count(Int64(1))]]
              TableScan: u

select a, (select 1 / count(*) from u where u.a = t.a) as q from t
  ! Arrow error: Divide by zero error

select a, (select case when max(b) is null then 7 else max(b) end from u where u.a = t.a) as q from t
  Projection: t.a, CASE WHEN __scalar_sq_1.__always_true IS NULL THEN Int64(7) ELSE __scalar_sq_1.CASE WHEN max(u.b) IS NULL THEN Int64(7) ELSE max(u.b) END END AS q
    Left Join:  Filter: __scalar_sq_1.a = t.a
      TableScan: t
      SubqueryAlias: __scalar_sq_1
        Projection: CASE WHEN max(u.b) IS NULL THEN Int64(7) ELSE max(u.b) END, u.a, __always_true
          Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[max(u.b)]]
            TableScan: u

select a, (select max(b) from u where u.a = t.a + t.b) as q from t
  Projection: t.a, __scalar_sq_1.max(u.b) AS q
    Left Join:  Filter: __scalar_sq_1.a = t.a + t.b
      TableScan: t
      SubqueryAlias: __scalar_sq_1
        Projection: max(u.b), u.a, __always_true
          Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[max(u.b)]]
            TableScan: u

select a, (select max(b) from u x where x.a = t.a) - (select min(b) from u x where x.a = t.a) from t
  Projection: t.a, __scalar_sq_1.max(x.b) - __scalar_sq_2.min(x.b) AS max(x.b) - min(x.b)
    Left Join:  Filter: __scalar_sq_2.a = t.a
      Left Join:  Filter: __scalar_sq_1.a = t.a
        TableScan: t
        SubqueryAlias: __scalar_sq_1
          Projection: max(x.b), x.a, __always_true
            Aggregate: groupBy=[[x.a, Boolean(true) AS __always_true]], aggr=[[max(x.b)]]
              SubqueryAlias: x
                TableScan: u
      SubqueryAlias: __scalar_sq_2
        Projection: min(x.b), x.a, __always_true
          Aggregate: groupBy=[[x.a, Boolean(true) AS __always_true]], aggr=[[min(x.b)]]
            SubqueryAlias: x
              TableScan: u

select a, (select max(x.b) from (select a as z, b from u) x where x.z = t.a) as q from t
  Projection: t.a, __scalar_sq_1.max(x.b) AS q
    Left Join:  Filter: __scalar_sq_1.z = t.a
      TableScan: t
      SubqueryAlias: __scalar_sq_1
        Projection: max(x.b), x.z, __always_true
          Aggregate: groupBy=[[x.z, Boolean(true) AS __always_true]], aggr=[[max(x.b)]]
            SubqueryAlias: x
              Projection: u.a AS z, u.b
                TableScan: u

select a, (select b from u where u.a = t.a order by b limit 1) as q from t
  (same)
`);

testRule('scalar_subquery_to_join', [...TABLES, 'SET datafusion.optimizer.enable_physical_uncorrelated_scalar_subquery = false'], `
select a, (select max(b) from u) as q from t
  Projection: t.a, __scalar_sq_1.max(u.b) AS q
    Left Join:  Filter: Boolean(true)
      TableScan: t
      SubqueryAlias: __scalar_sq_1
        Projection: max(u.b)
          Aggregate: groupBy=[[]], aggr=[[max(u.b)]]
            TableScan: u

select a from t where b > (select count(*) from u)
  Projection: t.a
    Projection: t.a, t.b, t.c
      Filter: t.b > __scalar_sq_1.count(*)
        Left Join:  Filter: Boolean(true)
          TableScan: t
          SubqueryAlias: __scalar_sq_1
            Projection: count(Int64(1)) AS count(*)
              Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
                TableScan: u

select a, (select count(*) from u) + (select count(*) from v where v.a = t.a) as q from t
  Projection: t.a, __scalar_sq_1.count(*) + CASE WHEN __scalar_sq_2.__always_true IS NULL THEN Int64(0) ELSE __scalar_sq_2.count(*) END AS q
    Left Join:  Filter: __scalar_sq_2.a = t.a
      Left Join:  Filter: Boolean(true)
        TableScan: t
        SubqueryAlias: __scalar_sq_1
          Projection: count(Int64(1)) AS count(*)
            Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
              TableScan: u
      SubqueryAlias: __scalar_sq_2
        Projection: count(Int64(1)) AS count(*), v.a, __always_true
          Aggregate: groupBy=[[v.a, Boolean(true) AS __always_true]], aggr=[[count(Int64(1))]]
            TableScan: v
`);

testRule('decorrelate_lateral_join', TABLES, `
select * from t, lateral (select * from u where u.a = t.a) x
  Projection: t.a, t.b, t.c, x.a, x.b, x.c
    Inner Join:  Filter: x.a = t.a
      TableScan: t
      SubqueryAlias: x
        Projection: u.a, u.b, u.c
          TableScan: u

select * from t, lateral (select a from u) x
  (same)

select * from t, lateral (select count(*) as n, max(b) as m from u where u.a = t.a) x
  Projection: t.a, t.b, t.c, x.n, x.m
    Projection: t.a, t.b, t.c, CASE WHEN x.__always_true IS NULL THEN Int64(0) ELSE x.n END AS n, x.m, x.a, x.__always_true
      Left Join:  Filter: x.a = t.a
        TableScan: t
        SubqueryAlias: x
          Projection: count(Int64(1)) AS count(*) AS n, max(u.b) AS m, u.a, __always_true
            Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[count(Int64(1)), max(u.b)]]
              TableScan: u

select * from t left join lateral (select * from u where u.a = t.a) x on x.b = t.b
  Projection: t.a, t.b, t.c, x.a, x.b, x.c
    Left Join:  Filter: x.a = t.a AND x.b = t.b
      TableScan: t
      SubqueryAlias: x
        Projection: u.a, u.b, u.c
          TableScan: u

select * from t left join lateral (select count(*) as n, max(b) as m from u where u.a = t.a) x on x.n > t.b
  Projection: t.a, t.b, t.c, x.n, x.m
    Projection: t.a, t.b, t.c, CASE WHEN x.n > t.b IS NOT TRUE THEN Int64(NULL) ELSE x.n END AS n, CASE WHEN x.n > t.b IS NOT TRUE THEN Int64(NULL) ELSE x.m END AS m, CASE WHEN x.n > t.b IS NOT TRUE THEN Int64(NULL) ELSE x.a END AS a, CASE WHEN x.n > t.b IS NOT TRUE THEN Boolean(NULL) ELSE x.__always_true END AS __always_true
      Projection: t.a, t.b, t.c, CASE WHEN x.__always_true IS NULL THEN Int64(0) ELSE x.n END AS n, x.m, x.a, x.__always_true
        Left Join:  Filter: x.a = t.a
          TableScan: t
          SubqueryAlias: x
            Projection: count(Int64(1)) AS count(*) AS n, max(u.b) AS m, u.a, __always_true
              Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[count(Int64(1)), max(u.b)]]
                TableScan: u

select * from t join lateral (select count(*) as n, max(b) as m from u where u.a = t.a) x on x.n > t.b
  Projection: t.a, t.b, t.c, x.n, x.m
    Filter: x.n > t.b
      Projection: t.a, t.b, t.c, CASE WHEN x.__always_true IS NULL THEN Int64(0) ELSE x.n END AS n, x.m, x.a, x.__always_true
        Left Join:  Filter: x.a = t.a
          TableScan: t
          SubqueryAlias: x
            Projection: count(Int64(1)) AS count(*) AS n, max(u.b) AS m, u.a, __always_true
              Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[count(Int64(1)), max(u.b)]]
                TableScan: u

select * from t cross join lateral (select max(b) as m from u where u.a = t.a having count(*) > 1) x
  Projection: t.a, t.b, t.c, x.m
    Left Join:  Filter: x.a = t.a
      TableScan: t
      SubqueryAlias: x
        Projection: max(u.b) AS m, u.a
          Filter: count(Int64(1)) > Int64(1)
            Aggregate: groupBy=[[u.a, Boolean(true) AS __always_true]], aggr=[[max(u.b), count(Int64(1))]]
              TableScan: u

select * from t, lateral (select b from u where u.a = t.a) x, lateral (select b from v where v.a = x.b) y
  Projection: t.a, t.b, t.c, x.b, y.b
    Inner Join:  Filter: y.a = x.b
      Inner Join:  Filter: x.a = t.a
        TableScan: t
        SubqueryAlias: x
          Projection: u.b, u.a
            TableScan: u
      SubqueryAlias: y
        Projection: v.b, v.a
          TableScan: v

select * from t, lateral (select u.b from u, lateral (select b from v where v.a = u.a) z where u.a = t.a) y
  Projection: t.a, t.b, t.c, y.b
    Inner Join:  Filter: y.a = t.a
      TableScan: t
      SubqueryAlias: y
        Projection: u.b, u.a
          Inner Join:  Filter: z.a = u.a
            TableScan: u
            SubqueryAlias: z
              Projection: v.b, v.a
                TableScan: v

select * from t, lateral (select u.b from u, lateral (select b from v where v.a = t.a) z where u.a = t.a) y
  Projection: t.a, t.b, t.c, y.b
    Inner Join:  Filter: y.a = t.a
      TableScan: t
      SubqueryAlias: y
        Projection: u.b, u.a
          Inner Join:  Filter: z.a = t.a
            TableScan: u
            SubqueryAlias: z
              Projection: v.b, v.a
                TableScan: v

select * from t, lateral (select b from u where u.a = t.a) x where t.a in (select a from v)
  Projection: t.a, t.b, t.c, x.b
    LeftSemi Join:  Filter: t.a = __correlated_sq_1.a
      Inner Join:  Filter: x.a = t.a
        TableScan: t
        SubqueryAlias: x
          Projection: u.b, u.a
            TableScan: u
      SubqueryAlias: __correlated_sq_1
        Projection: v.a
          TableScan: v

select a, exists (select 1 from u, lateral (select b from v where v.a = u.a) z where u.a = t.a) from t
  Projection: t.a, __correlated_sq_1.mark AS EXISTS
    LeftMark Join:  Filter: __correlated_sq_1.a = t.a
      TableScan: t
      Projection: __correlated_sq_1.a
        SubqueryAlias: __correlated_sq_1
          Projection: Int64(1), u.a
            Inner Join:  Filter: z.a = u.a
              TableScan: u
              SubqueryAlias: z
                Projection: v.b, v.a
                  TableScan: v

select * from t, lateral (select sum(b) over (partition by c) as r from u where u.a = t.a) x(r)
  Projection: t.a, t.b, t.c, x.r
    Inner Join:  Filter: x.a = t.a
      TableScan: t
      SubqueryAlias: x
        Projection: r AS r, u.a
          Projection: sum(u.b) PARTITION BY [u.c] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS r, u.a
            WindowAggr: windowExpr=[[sum(u.b) PARTITION BY [u.c, u.a] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS sum(u.b) PARTITION BY [u.c] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
              TableScan: u
`);
