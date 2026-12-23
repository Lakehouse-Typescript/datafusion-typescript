import { testRule } from '../support/optimize.ts';

const TABLES = [
  'CREATE TABLE t (a BIGINT, b BIGINT, c VARCHAR)', 'CREATE TABLE u (a BIGINT, b BIGINT, c VARCHAR)', 'CREATE TABLE v (a BIGINT, b BIGINT, d DOUBLE)',
  'CREATE TABLE n (a BIGINT NOT NULL, b BIGINT NOT NULL)', 'CREATE TABLE m (a BIGINT NOT NULL, b BIGINT NOT NULL)',
];

testRule('extract_equijoin_predicate', TABLES, `
select t.a from t join u on t.a = u.a and t.b = u.b + 1
  Projection: t.a
    Inner Join: t.a = u.a, t.b = u.b + Int64(1)
      TableScan: t
      TableScan: u

select t.a from t join u on t.a = u.a and u.b = t.b and t.b > u.a
  Projection: t.a
    Inner Join: t.a = u.a, t.b = u.b Filter: t.b > u.a
      TableScan: t
      TableScan: u

select t.a from t join u on t.a > u.a
  (same)

select t.a from t join u on t.a = 1 and u.a = t.b
  Projection: t.a
    Inner Join: t.b = u.a Filter: t.a = Int64(1)
      TableScan: t
      TableScan: u

select t.a from t join u on t.a is not distinct from u.a and t.b is not distinct from u.b
  Projection: t.a
    Inner Join: t.a = u.a, t.b = u.b
      TableScan: t
      TableScan: u

select t.a from t join u on t.a is not distinct from u.a and t.b = u.b
  Projection: t.a
    Inner Join: t.b = u.b Filter: t.a IS NOT DISTINCT FROM u.a
      TableScan: t
      TableScan: u

select a from t where a not in (select a from u where u.b = t.b)
  Projection: t.a
    LeftAnti Join: t.a = __correlated_sq_1.a, t.b = __correlated_sq_1.b null_aware
      TableScan: t
      SubqueryAlias: __correlated_sq_1
        Projection: u.a, u.b
          TableScan: u
`);

testRule('eliminate_cross_join', TABLES, `
select t.a from t, u where u.a = t.a
  Projection: t.a
    Inner Join: t.a = u.a
      TableScan: t
      TableScan: u

select t.a from t, u, v where v.a = t.a and v.b = u.b
  Projection: t.a
    Projection: t.a, t.b, t.c, u.a, u.b, u.c, v.a, v.b, v.d
      Inner Join: v.b = u.b
        Inner Join: t.a = v.a
          TableScan: t
          TableScan: v
        TableScan: u

select t.a from t, u where (u.a = t.a and u.b < t.b) or (u.a = t.a and u.b > t.b)
  Projection: t.a
    Filter: u.b < t.b OR u.b > t.b
      Inner Join: t.a = u.a
        TableScan: t
        TableScan: u

select t.a from t, u where u.a = t.a or u.b = t.b
  Projection: t.a
    Filter: u.a = t.a OR u.b = t.b
      Cross Join:
        TableScan: t projection=[a, b]
        TableScan: u projection=[a, b]

select t.a from t, u, v where u.a = t.a + 1 and v.b = u.b and v.a = t.a
  Projection: t.a
    Inner Join: u.b = v.b, t.a = v.a
      Inner Join: t.a + Int64(1) = u.a
        TableScan: t
        TableScan: u
      TableScan: v
`);

testRule('filter_null_join_keys', [...TABLES, 'SET datafusion.optimizer.filter_null_join_keys = true'], `
select t.a from t join u on t.a = u.a
  Projection: t.a
    Inner Join: t.a = u.a
      Filter: t.a IS NOT NULL
        TableScan: t
      Filter: u.a IS NOT NULL
        TableScan: u

select t.a from t left join u on t.a = u.a
  Projection: t.a
    Left Join: t.a = u.a
      TableScan: t
      Filter: u.a IS NOT NULL
        TableScan: u

select t.a, u.b from t right join u on t.a = u.a
  Projection: t.a, u.b
    Right Join: t.a = u.a
      Filter: t.a IS NOT NULL
        TableScan: t
      TableScan: u

select t.a, u.b from t full join u on t.a = u.a
  (same)

select t.a from t join n on t.a = n.a
  Projection: t.a
    Inner Join: t.a = n.a
      Filter: t.a IS NOT NULL
        TableScan: t
      TableScan: n

select n.a from n join m on n.a = m.a
  (same)

select t.a from t join u on t.a is not distinct from u.a
  (same)

select a from t where a not in (select a from u)
  (same)
`);

testRule('eliminate_outer_join', TABLES, `
select t.a from t left join u on t.a = u.a where u.b > t.b
  Projection: t.a
    Filter: u.b > t.b
      Inner Join: t.a = u.a
        TableScan: t
        TableScan: u

select t.a from t left join u on t.a = u.a where u.b is null
  (same)

select t.a from t left join u on t.a = u.a where u.b is not null
  Projection: t.a
    Filter: u.b IS NOT NULL
      Inner Join: t.a = u.a
        TableScan: t
        TableScan: u

select t.a from t left join u on t.a = u.a where u.b > t.b or u.a = t.b
  Projection: t.a
    Filter: u.b > t.b OR u.a = t.b
      Inner Join: t.a = u.a
        TableScan: t
        TableScan: u

select t.a from t left join u on t.a = u.a where u.b > t.b or t.b = t.a
  (same)

select t.a from t left join u on t.a = u.a where abs(u.b) > t.b
  Projection: t.a
    Filter: abs(u.b) > t.b
      Inner Join: t.a = u.a
        TableScan: t
        TableScan: u

select t.a from t left join u on t.a = u.a where case when u.b is null then t.a else u.b end > t.b
  (same)

select t.a from t left join u on t.a = u.a where (u.b > t.b) is not true
  (same)

select t.a, u.b from t full join u on t.a = u.a where t.b > t.a
  Projection: t.a, u.b
    Filter: t.b > t.a
      Left Join: t.a = u.a
        TableScan: t
        TableScan: u

select t.a, u.b from t full join u on t.a = u.a where u.b > u.a
  Projection: t.a, u.b
    Filter: u.b > u.a
      Right Join: t.a = u.a
        TableScan: t
        TableScan: u

select t.a, u.b from t full join u on t.a = u.a where u.a < t.b
  Projection: t.a, u.b
    Filter: u.a < t.b
      Inner Join: t.a = u.a
        TableScan: t
        TableScan: u

select t.a, u.b from t full join u on t.a = u.a where u.a < t.b or u.b = t.a
  Projection: t.a, u.b
    Filter: u.a < t.b OR u.b = t.a
      Inner Join: t.a = u.a
        TableScan: t
        TableScan: u

select t.a from t left join u on t.a = u.a left join v on u.b = v.b where v.a > t.a
  Projection: t.a
    Filter: v.a > t.a
      Inner Join: u.b = v.b
        Left Join: t.a = u.a
          TableScan: t
          TableScan: u
        TableScan: v

select x.a from (select t.a, u.b + 1 as w from t left join u on t.a = u.a) x where x.w > x.a
  SubqueryAlias: x
    Projection: t.a
      Filter: u.b + Int64(1) > t.a
        Projection: t.a, u.b
          Inner Join: t.a = u.a
            TableScan: t projection=[a]
            TableScan: u projection=[a, b]

select x.a, x.w is null as q from (select t.a, n.b as w from t left join n on t.a = n.a) x where x.w > 1
  Projection: x.a, x.w IS NULL AS q
    SubqueryAlias: x
      Projection: t.a, n.b AS w
        Filter: n.b > Int64(1)
          Projection: t.a, n.b
            Inner Join: t.a = n.a
              TableScan: t projection=[a]
              TableScan: n projection=[a, b]
`);

testRule('eliminate_join', TABLES, `
select distinct t.a from t join u on t.a = u.a
  Aggregate: groupBy=[[t.a]], aggr=[[]]
    Projection: t.a
      LeftSemi Join: t.a = u.a
        TableScan: t projection=[a]
        TableScan: u projection=[a]

select distinct t.a from t left join u on t.a = u.a
  Aggregate: groupBy=[[t.a]], aggr=[[]]
    Projection: t.a
      TableScan: t

select distinct t.a from t left join u on t.a = u.a and t.b > u.b
  Aggregate: groupBy=[[t.a]], aggr=[[]]
    Projection: t.a
      TableScan: t

select t.a, max(t.b) from t join u on t.a = u.a group by t.a
  Aggregate: groupBy=[[t.a]], aggr=[[max(t.b)]]
    Projection: t.a, t.b
      LeftSemi Join: t.a = u.a
        TableScan: t projection=[a, b]
        TableScan: u projection=[a]

select t.a, count(*) from t join u on t.a = u.a group by t.a
  (same)

select t.a, count(distinct t.b) from t join u on t.a = u.a group by t.a
  Projection: t.a, count(alias1) AS count(DISTINCT t.b)
    Aggregate: groupBy=[[t.a]], aggr=[[count(alias1)]]
      Aggregate: groupBy=[[t.a, t.b AS alias1]], aggr=[[]]
        Projection: t.a, t.b
          LeftSemi Join: t.a = u.a
            TableScan: t projection=[a, b]
            TableScan: u projection=[a]

select t.a from t join u on false
  Projection: t.a
    EmptyRelation: rows=0

select t.a from t left join u on true
  (same)
`);
