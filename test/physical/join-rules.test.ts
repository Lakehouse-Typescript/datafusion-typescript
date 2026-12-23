import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TestSession } from '../support/engine.ts';

type Case = readonly [settings: Readonly<Record<string, string | number | boolean>>, sql: string, plan: string];
const TABLES = [
  "CREATE TABLE l(id INT, k BIGINT, v INT, s VARCHAR) AS VALUES (1,1,10,'a'), (2,2,20,'b'), (3,2,5,'b'), (4,NULL,7,'x'), (5,3,1,NULL), (6,5,30,'c'), (7,1,NULL,'a')",
  "CREATE TABLE r(id INT, k BIGINT, v INT, s VARCHAR) AS VALUES (1,2,15,'b'), (2,2,25,'c'), (3,3,0,'c'), (4,NULL,7,'x'), (5,4,2,'a'), (6,1,10,NULL)",
];
/** Physical plans of the real engine over these tables. */
const PLANS: Readonly<Record<string, readonly Case[]>> = {
  'the choice of the operator': [
    [{}, 'SELECT l.id FROM l JOIN r ON l.k = r.k', `
HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(k@0, k@1)], projection=[id@1]
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'optimizer.hash_join_single_partition_threshold': 0, 'optimizer.hash_join_single_partition_threshold_rows': 0 }, 'SELECT l.id FROM l JOIN r ON l.k = r.k', `
HashJoinExec: mode=Partitioned, join_type=Inner, on=[(k@0, k@1)], projection=[id@1]
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'optimizer.repartition_joins': false }, 'SELECT l.id FROM l JOIN r ON l.k = r.k', `
HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(k@0, k@1)], projection=[id@1]
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'optimizer.prefer_hash_join': false }, 'SELECT l.id, r.v FROM l RIGHT JOIN r ON l.k = r.k', `
SortMergeJoinExec: join_type=Right, on=[(k@1, k@0)], projection=[id@0, v@3]
  SortExec: expr=[k@1 ASC], preserve_partitioning=[false]
    DataSourceExec: partitions=1, partition_sizes=[1]
  SortExec: expr=[k@0 ASC], preserve_partitioning=[false]
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'optimizer.prefer_hash_join': false, 'execution.target_partitions': 1 }, 'SELECT l.id, r.v FROM l RIGHT JOIN r ON l.k = r.k', `
HashJoinExec: mode=CollectLeft, join_type=Right, on=[(k@1, k@0)], projection=[id@0, v@3]
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'optimizer.prefer_hash_join': false, 'optimizer.repartition_joins': false }, 'SELECT l.id, r.v FROM l RIGHT JOIN r ON l.k = r.k', `
HashJoinExec: mode=CollectLeft, join_type=Right, on=[(k@1, k@0)], projection=[id@0, v@3]
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'optimizer.prefer_hash_join': false }, 'SELECT l.id FROM l WHERE k NOT IN (SELECT k FROM r)', `
HashJoinExec: mode=CollectLeft, join_type=RightAnti, on=[(k@0, k@1)], projection=[id@0], null_aware
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT * FROM l LEFT JOIN r ON l.v < r.v', `
NestedLoopJoinExec: join_type=Right, filter=v@0 < v@1, projection=[id@4, k@5, v@6, s@7, id@0, k@1, v@2, s@3]
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'optimizer.enable_piecewise_merge_join': true }, 'SELECT l.id, r.id FROM l JOIN r ON l.v < r.v', `
ProjectionExec: expr=[id@0 as id, id@2 as id]
  PiecewiseMergeJoin: operator=Lt, join_type=Inner, on=(v < v)
    SortExec: expr=[v@1 DESC NULLS LAST], preserve_partitioning=[false]
      DataSourceExec: partitions=1, partition_sizes=[1]
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'optimizer.enable_piecewise_merge_join': true }, 'SELECT l.id, r.id FROM l LEFT JOIN r ON r.v >= l.v', `
ProjectionExec: expr=[id@0 as id, id@2 as id]
  PiecewiseMergeJoin: operator=LtEq, join_type=Left, on=(v <= v)
    SortExec: expr=[v@1 DESC NULLS LAST], preserve_partitioning=[false]
      DataSourceExec: partitions=1, partition_sizes=[1]
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'optimizer.enable_piecewise_merge_join': true }, 'SELECT l.id, r.id FROM l JOIN r ON l.v < r.v AND l.k <> r.k', `
NestedLoopJoinExec: join_type=Inner, filter=v@1 < v@3 AND k@0 != k@2, projection=[id@3, id@0]
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'optimizer.enable_piecewise_merge_join': true }, 'SELECT l.id FROM l LEFT SEMI JOIN r ON l.v < r.v', `
ProjectionExec: expr=[id@0 as id]
  PiecewiseMergeJoin: operator=Lt, join_type=LeftSemi, on=(v < v)
    SortExec: expr=[v@1 DESC NULLS LAST], preserve_partitioning=[false]
      DataSourceExec: partitions=1, partition_sizes=[1]
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT * FROM l, r', `
ProjectionExec: expr=[id@4 as id, k@5 as k, v@6 as v, s@7 as s, id@0 as id, k@1 as k, v@2 as v, s@3 as s]
  CrossJoinExec
    DataSourceExec: partitions=1, partition_sizes=[1]
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT l.id, r.id FROM l ASOF JOIN r MATCH_CONDITION (l.v >= r.v) ON l.k = r.k', `
AsOfJoinExec: on=[(k = k)], match=[v >= v], projection=[id@0, id@3]
  SortExec: expr=[k@1 ASC, v@2 ASC], preserve_partitioning=[false]
    DataSourceExec: partitions=1, partition_sizes=[1]
  SortExec: expr=[k@1 ASC, v@2 ASC], preserve_partitioning=[false]
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT * FROM l WHERE k NOT IN (SELECT k FROM r)', `
HashJoinExec: mode=CollectLeft, join_type=RightAnti, on=[(k@0, k@1)], null_aware
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT * FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k) OR v > 5', `
FilterExec: mark@4 OR v@2 > 5, projection=[id@0, k@1, v@2, s@3]
  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
    HashJoinExec: mode=CollectLeft, join_type=RightMark, on=[(k@0, k@1)]
      DataSourceExec: partitions=1, partition_sizes=[1]
      DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT l.id FROM l JOIN r ON l.k + 1 = r.v * 2 AND l.s IS NOT DISTINCT FROM r.s', `
HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(r.v * Int64(2)@2, l.k + Int64(1)@3)], filter=s@0 IS NOT DISTINCT FROM s@1, projection=[id@3]
  ProjectionExec: expr=[v@0 as v, s@1 as s, CAST(v@0 AS Int64) * 2 as r.v * Int64(2)]
    DataSourceExec: partitions=1, partition_sizes=[1]
  ProjectionExec: expr=[id@0 as id, k@1 as k, s@2 as s, k@1 + 1 as l.k + Int64(1)]
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT l.id FROM l JOIN r ON l.s IS NOT DISTINCT FROM r.s', `
HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(s@0, s@1)], projection=[id@1], NullsEqual: true
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
  ],
  'the smaller input is collected': [
    [{}, 'SELECT big.value FROM generate_series(1, 100000) big JOIN r ON big.value = r.k', `
HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(k@0, value@0)], projection=[value@1]
  DataSourceExec: partitions=1, partition_sizes=[1]
  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
    LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=100000, batch_size=8192]`],
    [{ 'optimizer.join_reordering': false }, 'SELECT big.value FROM generate_series(1, 100000) big JOIN r ON big.value = r.k', `
HashJoinExec: mode=Partitioned, join_type=Inner, on=[(value@0, k@0)], projection=[value@0]
  RepartitionExec: partitioning=Hash([value@0], 4), input_partitions=1
    LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=100000, batch_size=8192]
  RepartitionExec: partitioning=Hash([k@0], 4), input_partitions=1
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT big.value, r.v FROM generate_series(1, 100000) big LEFT JOIN r ON big.value = r.k AND big.value > r.v', `
HashJoinExec: mode=CollectLeft, join_type=Right, on=[(k@0, value@0)], filter=value@0 > CAST(v@1 AS Int64), projection=[value@2, v@1]
  DataSourceExec: partitions=1, partition_sizes=[1]
  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
    LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=100000, batch_size=8192]`],
    [{}, 'SELECT big.value, r.v FROM generate_series(1, 100000) big FULL JOIN r ON big.value = r.k', `
HashJoinExec: mode=CollectLeft, join_type=Full, on=[(k@0, value@0)], projection=[value@2, v@1]
  DataSourceExec: partitions=1, partition_sizes=[1]
  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
    LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=100000, batch_size=8192]`],
    [{}, 'SELECT big.value FROM generate_series(1, 100000) big WHERE EXISTS (SELECT 1 FROM r WHERE big.value = r.k)', `
HashJoinExec: mode=CollectLeft, join_type=RightSemi, on=[(k@0, value@0)]
  DataSourceExec: partitions=1, partition_sizes=[1]
  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
    LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=100000, batch_size=8192]`],
    [{}, 'SELECT big.value FROM generate_series(1, 100000) big WHERE NOT EXISTS (SELECT 1 FROM r WHERE big.value = r.k)', `
HashJoinExec: mode=CollectLeft, join_type=RightAnti, on=[(k@0, value@0)]
  DataSourceExec: partitions=1, partition_sizes=[1]
  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
    LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=100000, batch_size=8192]`],
    [{}, 'SELECT * FROM generate_series(1, 100000) big CROSS JOIN r', `
CrossJoinExec
  LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=100000, batch_size=8192]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT big.value, r.id FROM generate_series(1, 100000) big JOIN r ON big.value < r.k', `
NestedLoopJoinExec: join_type=Inner, filter=value@0 < k@1, projection=[value@0, id@1]
  LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=100000, batch_size=8192]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT big.value FROM generate_series(1, 100000) big WHERE EXISTS (SELECT 1 FROM r WHERE big.value < r.k)', `
NestedLoopJoinExec: join_type=LeftSemi, filter=value@0 < k@1
  LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=100000, batch_size=8192]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT l.id, r.id, big.value FROM generate_series(1, 100000) big JOIN l ON big.value = l.k JOIN r ON r.k = l.k', `
HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(k@1, k@2)], projection=[id@3, id@0, value@2]
  DataSourceExec: partitions=1, partition_sizes=[1]
  HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(k@1, value@0)], projection=[value@2, id@0, k@1]
    DataSourceExec: partitions=1, partition_sizes=[1]
    RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
      LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=100000, batch_size=8192]`],
  ],
  'a join with one row of constants is a filter': [
    [{}, 'SELECT l.id FROM l JOIN (SELECT 1 AS one) o ON l.k = o.one', `
HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(one@0, k@1)], projection=[id@1]
  ProjectionExec: expr=[1 as one]
    PlaceholderRowExec
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT l.id, o.one FROM l JOIN (SELECT 5 AS one) o ON l.v < o.one', `
ProjectionExec: expr=[id@0 as id, 5 as one]
  FilterExec: CAST(v@1 AS Int64) < 5, projection=[id@0]
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT l.id, o.* FROM l CROSS JOIN (SELECT 5 AS one, \'x\' AS t) o', `
ProjectionExec: expr=[id@0 as id, 5 as one, x as t]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT l.id, o.one FROM (SELECT 5 AS one) o JOIN l ON l.v < o.one', `
ProjectionExec: expr=[id@0 as id, 5 as one]
  FilterExec: CAST(v@1 AS Int64) < 5, projection=[id@0]
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT l.id, o.one FROM l LEFT JOIN (SELECT 5 AS one) o ON l.v < o.one', `
ProjectionExec: expr=[id@1 as id, one@0 as one]
  NestedLoopJoinExec: join_type=Right, filter=join_proj_push_down_1@1 < one@0, projection=[one@0, id@1, v@2]
    ProjectionExec: expr=[5 as one]
      PlaceholderRowExec
    ProjectionExec: expr=[id@0 as id, v@1 as v, CAST(v@1 AS Int64) as join_proj_push_down_1]
      DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT l.id FROM l WHERE l.id <= (SELECT count(*) FROM r)', `
ScalarSubqueryExec: subqueries=1
  FilterExec: CAST(id@0 AS Int64) <= scalar_subquery(<pending>)
    DataSourceExec: partitions=1, partition_sizes=[1]
  ProjectionExec: expr=[6 as count(*)]
    PlaceholderRowExec`],
    [{}, 'SELECT l.id, c.n FROM l JOIN (SELECT count(*) AS n FROM r) c ON l.id < c.n', `
ProjectionExec: expr=[id@0 as id, 6 as n]
  FilterExec: CAST(id@0 AS Int64) < 6
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT l.id, c.n FROM l CROSS JOIN (SELECT count(*) AS n FROM r) c', `
ProjectionExec: expr=[id@0 as id, 6 as n]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
  ],
  'the probed input of a hash join is buffered': [
    [{ 'execution.hash_join_buffering_capacity': 1024 }, 'SELECT l.id FROM l JOIN r ON l.k = r.k', `
HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(k@0, k@1)], projection=[id@1]
  DataSourceExec: partitions=1, partition_sizes=[1]
  BufferExec: capacity=1024
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'optimizer.hash_join_single_partition_threshold': 0, 'optimizer.hash_join_single_partition_threshold_rows': 0, 'execution.hash_join_buffering_capacity': 1024 }, 'SELECT l.id FROM l JOIN r ON l.k = r.k', `
HashJoinExec: mode=Partitioned, join_type=Inner, on=[(k@0, k@1)], projection=[id@1]
  DataSourceExec: partitions=1, partition_sizes=[1]
  BufferExec: capacity=1024
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'execution.hash_join_buffering_capacity': 1024 }, 'SELECT l.id FROM l JOIN r ON l.v < r.v', `
NestedLoopJoinExec: join_type=Inner, filter=v@0 < v@1, projection=[id@1]
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
  ],
  'projections go below joins': [
    [{}, 'SELECT r.v, l.id FROM l JOIN r ON l.k = r.k WHERE l.v > 5', `
HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(k@1, k@0)], projection=[v@3, id@0]
  FilterExec: v@2 > 5, projection=[id@0, k@1]
    DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT l.id + r.id AS s FROM l JOIN r ON l.k = r.k', `
ProjectionExec: expr=[id@0 + id@2 as s]
  RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
    HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(k@1, k@1)]
      DataSourceExec: partitions=1, partition_sizes=[1]
      DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT r.id, l.id FROM l JOIN r ON l.v < r.v', `
NestedLoopJoinExec: join_type=Inner, filter=v@0 < v@1, projection=[id@0, id@2]
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'optimizer.prefer_hash_join': false }, 'SELECT r.id, l.v FROM l JOIN r ON l.k = r.k AND l.v < r.v', `
SortMergeJoinExec: join_type=Inner, on=[(k@0, k@1)], filter=v@0 < v@1, projection=[id@2, v@1]
  SortExec: expr=[k@0 ASC], preserve_partitioning=[false]
    DataSourceExec: partitions=1, partition_sizes=[1]
  SortExec: expr=[k@1 ASC], preserve_partitioning=[false]
    DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT r.id FROM l CROSS JOIN r', `
CrossJoinExec
  DataSourceExec: partitions=1, partition_sizes=[1]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT l.id FROM l JOIN r USING (k) ORDER BY l.id LIMIT 2', `
SortExec: TopK(fetch=2), expr=[id@0 ASC NULLS LAST], preserve_partitioning=[false]
  HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(k@0, k@1)], projection=[id@1]
    DataSourceExec: partitions=1, partition_sizes=[1]
    DataSourceExec: partitions=1, partition_sizes=[1]`],
  ],
};
for (const [name, cases] of Object.entries(PLANS)) test(name, async () => {
  for (const [settings, sql, plan] of cases) {
    const t = new TestSession({ 'execution.target_partitions': 4, 'explain.physical_plan_only': true, ...settings });
    for (const q of TABLES) await t.rows(q);
    assert.equal(String((await t.rows(`EXPLAIN ${sql}`)).at(-1)![1]).trim(), plan.trim(), `${JSON.stringify(settings)} ${sql}`);
  }
});
