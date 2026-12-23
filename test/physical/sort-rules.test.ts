import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TestSession } from '../support/engine.ts';
import { oracle, python } from '../support/oracle.ts';

const TABLE = "CREATE TABLE t AS SELECT value AS id, value % 7 AS g, (value * 31) % 100 AS v, 'str' || value AS s FROM generate_series(1, 1000)";
/** Plans as the real engine shows them. */
const PLANS: Record<string, [settings: Readonly<Record<string, boolean>>, sql: string, plan: string][]> = {
  'first rows of each group (window_topn)': [
    [{ 'optimizer.enable_window_topn': true }, 'SELECT * FROM (SELECT id, g, row_number() OVER (PARTITION BY g ORDER BY v) AS r FROM t) WHERE r <= 3', `
ProjectionExec: expr=[id@0 as id, g@1 as g, row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@3 as r]
  PartitionedTopKExec: fn=row_number, fetch=3, partition=[g@1], order=[v@2 ASC NULLS LAST], emit=[row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]
    RepartitionExec: partitioning=Hash([g@1], 4), input_partitions=4
      DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.enable_window_topn': true }, 'SELECT id FROM (SELECT id, g, rank() OVER (PARTITION BY g ORDER BY v DESC) AS r FROM t) WHERE 3 > r', `
ProjectionExec: expr=[id@0 as id]
  PartitionedTopKExec: fn=rank, fetch=2, partition=[g@1], order=[v@2 DESC], emit=[rank() PARTITION BY [t.g] ORDER BY [t.v DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]
    RepartitionExec: partitioning=Hash([g@1], 4), input_partitions=4
      DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.enable_window_topn': true }, 'SELECT * FROM (SELECT id, dense_rank() OVER (PARTITION BY g ORDER BY v) AS r FROM t) WHERE r < 2 AND id > 5', `
ProjectionExec: expr=[id@0 as id, dense_rank() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@1 as r]
  FilterExec: dense_rank() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@1 < 2 AND id@0 > 5
    ProjectionExec: expr=[id@0 as id, dense_rank() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@3 as dense_rank() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]
      BoundedWindowAggExec: wdw=[dense_rank() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "dense_rank() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": UInt64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
        SortExec: expr=[g@1 ASC NULLS LAST, v@2 ASC NULLS LAST], preserve_partitioning=[true]
          RepartitionExec: partitioning=Hash([g@1], 4), input_partitions=4
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.enable_window_topn': true }, 'SELECT * FROM (SELECT id, row_number() OVER (ORDER BY v) AS r FROM t) WHERE r <= 3', `
ProjectionExec: expr=[id@0 as id, row_number() ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@1 as r]
  FilterExec: row_number() ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@1 <= 3
    ProjectionExec: expr=[id@0 as id, row_number() ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@2 as row_number() ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]
      BoundedWindowAggExec: wdw=[row_number() ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "row_number() ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": UInt64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
        SortPreservingMergeExec: [v@1 ASC NULLS LAST]
          SortExec: expr=[v@1 ASC NULLS LAST], preserve_partitioning=[true]
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.enable_window_topn': true }, 'SELECT * FROM (SELECT id, row_number() OVER (PARTITION BY g ORDER BY v) AS r, sum(v) OVER (PARTITION BY g ORDER BY v) AS x FROM t) WHERE r <= 3', `
ProjectionExec: expr=[id@0 as id, row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@1 as r, sum(t.v) PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@2 as x]
  FilterExec: row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@1 <= 3
    ProjectionExec: expr=[id@0 as id, row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@3 as row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, sum(t.v) PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@4 as sum(t.v) PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]
      BoundedWindowAggExec: wdw=[row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": UInt64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, sum(t.v) PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "sum(t.v) PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": nullable Int64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
        SortExec: expr=[g@1 ASC NULLS LAST, v@2 ASC NULLS LAST], preserve_partitioning=[true]
          RepartitionExec: partitioning=Hash([g@1], 4), input_partitions=4
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT * FROM (SELECT id, g, row_number() OVER (PARTITION BY g ORDER BY v) AS r FROM t) WHERE r <= 3', `
ProjectionExec: expr=[id@0 as id, g@1 as g, row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@2 as r]
  FilterExec: row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@2 <= 3
    ProjectionExec: expr=[id@0 as id, g@1 as g, row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@3 as row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]
      BoundedWindowAggExec: wdw=[row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "row_number() PARTITION BY [t.g] ORDER BY [t.v ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": UInt64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
        SortExec: expr=[g@1 ASC NULLS LAST, v@2 ASC NULLS LAST], preserve_partitioning=[true]
          RepartitionExec: partitioning=Hash([g@1], 4), input_partitions=4
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
  ],
  'limits above windows (limit_push_past_windows)': [
    [{}, 'SELECT id, sum(v) OVER (ORDER BY id) AS x FROM t ORDER BY id LIMIT 5', `
ProjectionExec: expr=[id@0 as id, sum(t.v) ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@2 as x]
  GlobalLimitExec: skip=0, fetch=5
    BoundedWindowAggExec: wdw=[sum(t.v) ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "sum(t.v) ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": nullable Int64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
      SortPreservingMergeExec: [id@0 ASC NULLS LAST]
        SortExec: expr=[id@0 ASC NULLS LAST], preserve_partitioning=[true]
          DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING) AS x FROM t LIMIT 5', `
ProjectionExec: expr=[id@0 as id, sum(t.v) ORDER BY [t.id ASC NULLS LAST] ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING@2 as x]
  GlobalLimitExec: skip=0, fetch=5
    BoundedWindowAggExec: wdw=[sum(t.v) ORDER BY [t.id ASC NULLS LAST] ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING: Field { "sum(t.v) ORDER BY [t.id ASC NULLS LAST] ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING": nullable Int64 }, frame: ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING], mode=[Sorted]
      SortPreservingMergeExec: [id@0 ASC NULLS LAST], fetch=7
        SortExec: TopK(fetch=7), expr=[id@0 ASC NULLS LAST], preserve_partitioning=[true]
          DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT id, lead(v, 4) OVER (ORDER BY id) AS x FROM t LIMIT 5', `
ProjectionExec: expr=[id@0 as id, lead(t.v,Int64(4)) ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@2 as x]
  GlobalLimitExec: skip=0, fetch=5
    BoundedWindowAggExec: wdw=[lead(t.v,Int64(4)) ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "lead(t.v,Int64(4)) ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": nullable Int64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
      SortPreservingMergeExec: [id@0 ASC NULLS LAST]
        SortExec: expr=[id@0 ASC NULLS LAST], preserve_partitioning=[true]
          DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS x FROM t LIMIT 5', `
ProjectionExec: expr=[id@0 as id, sum(t.v) ORDER BY [t.id ASC NULLS LAST] ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING@2 as x]
  GlobalLimitExec: skip=0, fetch=5
    WindowAggExec: wdw=[sum(t.v) ORDER BY [t.id ASC NULLS LAST] ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING: Ok(Field { name: "sum(t.v) ORDER BY [t.id ASC NULLS LAST] ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING", data_type: Int64, nullable: true }), frame: WindowFrame { units: Rows, start_bound: CurrentRow, end_bound: Following(UInt64(NULL)), is_causal: false }]
      SortPreservingMergeExec: [id@0 ASC NULLS LAST]
        SortExec: expr=[id@0 ASC NULLS LAST], preserve_partitioning=[true]
          DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.enable_window_limits': false }, 'SELECT id, sum(v) OVER (ORDER BY id) AS x FROM t ORDER BY id LIMIT 5', `
ProjectionExec: expr=[id@0 as id, sum(t.v) ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@2 as x]
  GlobalLimitExec: skip=0, fetch=5
    BoundedWindowAggExec: wdw=[sum(t.v) ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "sum(t.v) ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": nullable Int64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
      SortPreservingMergeExec: [id@0 ASC NULLS LAST]
        SortExec: expr=[id@0 ASC NULLS LAST], preserve_partitioning=[true]
          DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
  ],
  'sorting where the data is (topk_repartition, enforce_sorting)': [
    [{}, 'SELECT * FROM t ORDER BY v DESC, s LIMIT 7', `
SortPreservingMergeExec: [v@2 DESC, s@3 ASC NULLS LAST], fetch=7
  SortExec: TopK(fetch=7), expr=[v@2 DESC, s@3 ASC NULLS LAST], preserve_partitioning=[true]
    DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.repartition_sorts': false }, 'SELECT * FROM t ORDER BY v DESC', `
SortExec: expr=[v@2 DESC], preserve_partitioning=[false]
  CoalescePartitionsExec
    DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, max(v) OVER (PARTITION BY g ORDER BY id) AS m FROM t ORDER BY g, id LIMIT 3', `
ProjectionExec: expr=[g@0 as g, m@1 as m]
  SortPreservingMergeExec: [g@0 ASC NULLS LAST, id@2 ASC NULLS LAST], fetch=3
    ProjectionExec: expr=[g@1 as g, max(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@3 as m, id@0 as id]
      BoundedWindowAggExec: wdw=[max(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "max(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": nullable Int64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
        SortExec: expr=[g@1 ASC NULLS LAST, id@0 ASC NULLS LAST], preserve_partitioning=[true]
          RepartitionExec: partitioning=Hash([g@1], 4), input_partitions=4
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.enable_topk_repartition': false }, 'SELECT g, max(v) OVER (PARTITION BY g ORDER BY id) AS m FROM t ORDER BY g, id LIMIT 3', `
ProjectionExec: expr=[g@0 as g, m@1 as m]
  SortPreservingMergeExec: [g@0 ASC NULLS LAST, id@2 ASC NULLS LAST], fetch=3
    ProjectionExec: expr=[g@1 as g, max(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@3 as m, id@0 as id]
      BoundedWindowAggExec: wdw=[max(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "max(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": nullable Int64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
        SortExec: expr=[g@1 ASC NULLS LAST, id@0 ASC NULLS LAST], preserve_partitioning=[true]
          RepartitionExec: partitioning=Hash([g@1], 4), input_partitions=4
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT * FROM (SELECT * FROM t ORDER BY id LIMIT 100) ORDER BY id, v LIMIT 20', `
SortExec: TopK(fetch=20), expr=[id@0 ASC NULLS LAST, v@2 ASC NULLS LAST], preserve_partitioning=[false], sort_prefix=[id@0 ASC NULLS LAST]
  SortPreservingMergeExec: [id@0 ASC NULLS LAST], fetch=100
    SortExec: TopK(fetch=100), expr=[id@0 ASC NULLS LAST], preserve_partitioning=[true]
      DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT id, sum(v) OVER (PARTITION BY g ORDER BY id) AS a, sum(v) OVER (PARTITION BY g ORDER BY id DESC) AS b, count(*) OVER (PARTITION BY g) AS c FROM t', `
ProjectionExec: expr=[id@0 as id, sum(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@3 as a, sum(t.v) PARTITION BY [t.g] ORDER BY [t.id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@2 as b, count(Int64(1)) PARTITION BY [t.g] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING@4 as c]
  WindowAggExec: wdw=[count(Int64(1)) PARTITION BY [t.g] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING: Ok(Field { name: "count(Int64(1)) PARTITION BY [t.g] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", data_type: Int64 }), frame: WindowFrame { units: Rows, start_bound: Preceding(UInt64(NULL)), end_bound: Following(UInt64(NULL)), is_causal: false }]
    ProjectionExec: expr=[id@0 as id, g@1 as g, sum(t.v) PARTITION BY [t.g] ORDER BY [t.id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@3 as sum(t.v) PARTITION BY [t.g] ORDER BY [t.id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, sum(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@4 as sum(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]
      WindowAggExec: wdw=[sum(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Ok(Field { name: "sum(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", data_type: Int64, nullable: true }), frame: WindowFrame { units: Range, start_bound: CurrentRow, end_bound: Following(Int64(NULL)), is_causal: false }]
        BoundedWindowAggExec: wdw=[sum(t.v) PARTITION BY [t.g] ORDER BY [t.id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "sum(t.v) PARTITION BY [t.g] ORDER BY [t.id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": nullable Int64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
          SortExec: expr=[g@1 ASC NULLS LAST, id@0 DESC], preserve_partitioning=[true]
            RepartitionExec: partitioning=Hash([g@1], 4), input_partitions=4
              DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.repartition_windows': false }, 'SELECT id, sum(v) OVER (PARTITION BY g ORDER BY id) AS a FROM t', `
ProjectionExec: expr=[id@0 as id, sum(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW@3 as a]
  BoundedWindowAggExec: wdw=[sum(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW: Field { "sum(t.v) PARTITION BY [t.g] ORDER BY [t.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW": nullable Int64 }, frame: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], mode=[Sorted]
    SortPreservingMergeExec: [g@1 ASC NULLS LAST, id@0 ASC NULLS LAST]
      SortExec: expr=[g@1 ASC NULLS LAST, id@0 ASC NULLS LAST], preserve_partitioning=[true]
        DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
  ],
};
for (const [name, cases] of Object.entries(PLANS)) {
  test(name, async () => {
    for (const [settings, q, want] of cases) {
      const t = new TestSession({ 'execution.target_partitions': 4, ...settings });
      await t.rows(TABLE);
      assert.equal(await t.explain(q), want.slice(1), q);
    }
  });
}
test('the expected plans are those of the real engine', { skip: python === '' }, () => {
  for (const [settings, q, want] of Object.values(PLANS).flat()) {
    const r = oracle([...Object.entries({ 'execution.target_partitions': 4, ...settings }).map(([k, v]) => `SET datafusion.${k} = '${v}'`), TABLE, `EXPLAIN ${q}`]).at(-1)!;
    assert.equal('error' in r ? r.error : String(r.cols[1]![1]).trimEnd(), want.slice(1), q);
  }
});
