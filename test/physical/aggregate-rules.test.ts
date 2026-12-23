import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TestSession } from '../support/engine.ts';
import { oracle, python } from '../support/oracle.ts';

const TABLE = "CREATE TABLE t AS SELECT value AS id, value % 7 AS g, (value * 31) % 100 AS v, 'str' || value AS s, CASE WHEN value % 5 > 0 THEN value END AS n FROM generate_series(1, 1000)";
const explain = (q: string): string => (q.startsWith('EXPLAIN') ? q : `EXPLAIN ${q}`);
/** Plans as the real engine shows them. */
const PLANS: Record<string, [settings: Readonly<Record<string, string | number | boolean>>, sql: string, plan: string][]> = {
  'results known from statistics': [
    [{}, 'SELECT count(*), count(n), count(1) AS one FROM t', `
ProjectionExec: expr=[count(Int64(1))@0 as count(*), count(t.n)@1 as count(t.n), count(Int64(1))@0 as one]
  ProjectionExec: expr=[1000 as count(Int64(1)), 800 as count(t.n)]
    PlaceholderRowExec`],
    [{}, 'SELECT count(*) + 1 FROM t', `
ProjectionExec: expr=[1000 + 1 as count(*) + Int64(1)]
  PlaceholderRowExec`],
    [{}, 'SELECT count(*), sum(v) FROM t', `
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(t.v)@1 as sum(t.v)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(t.v)]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(t.v)]
        DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT count(*) FILTER (WHERE v > 5) FROM t', `
ProjectionExec: expr=[count(Int64(1)) FILTER (WHERE t.v > Int64(5))@0 as count(*) FILTER (WHERE t.v > Int64(5))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)) FILTER (WHERE t.v > Int64(5))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)) FILTER (WHERE t.v > Int64(5))]
        DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT count(*) FROM t WHERE id > 5', `
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        FilterExec: id@0 > 5, projection=[]
          DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT count(*) FROM (SELECT id FROM t LIMIT 10)', `
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
          CoalescePartitionsExec: fetch=10
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0], fetch=10`],
    [{}, 'SELECT count(*) FROM t UNION ALL SELECT count(*) FROM t WHERE v = 1', `
UnionExec
  ProjectionExec: expr=[1000 as count(*)]
    PlaceholderRowExec
  ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
    AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
      CoalescePartitionsExec
        AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
          FilterExec: v@0 = 1, projection=[]
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, count(*) FROM t GROUP BY g', `
ProjectionExec: expr=[g@0 as g, count(Int64(1))@1 as count(*)]
  AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[count(Int64(1))]
    RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
      AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[count(Int64(1))]
        DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.enable_aggregate_dynamic_filter_pushdown': false }, 'SELECT min(id), max(id) FROM t', `
AggregateExec: mode=Final, gby=[], aggr=[min(t.id), max(t.id)]
  CoalescePartitionsExec
    AggregateExec: mode=Partial, gby=[], aggr=[min(t.id), max(t.id)]
      DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
  ],
  'DISTINCT below a limit': [
    [{}, 'SELECT DISTINCT g FROM t LIMIT 3', `
CoalescePartitionsExec: fetch=3
  LocalLimitExec: fetch=3
    AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[], lim=[3]
      RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
        AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[], lim=[3]
          DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT DISTINCT g, v FROM t LIMIT 3 OFFSET 2', `
GlobalLimitExec: skip=2, fetch=3
  CoalescePartitionsExec: fetch=5
    LocalLimitExec: fetch=5
      AggregateExec: mode=FinalPartitioned, gby=[g@0 as g, v@1 as v], aggr=[], lim=[5]
        RepartitionExec: partitioning=Hash([g@0, v@1], 4), input_partitions=4
          AggregateExec: mode=Partial, gby=[g@0 as g, v@1 as v], aggr=[], lim=[5]
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g FROM t GROUP BY g HAVING g > 1 LIMIT 3', `
CoalescePartitionsExec: fetch=3
  LocalLimitExec: fetch=3
    AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[], lim=[3]
      RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
        AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[], lim=[3]
          FilterExec: g@0 > 1
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, count(*) FROM t GROUP BY g LIMIT 3', `
ProjectionExec: expr=[g@0 as g, count(Int64(1))@1 as count(*)]
  CoalescePartitionsExec: fetch=3
    LocalLimitExec: fetch=3
      AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
          AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[count(Int64(1))]
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT DISTINCT g FROM t ORDER BY g LIMIT 3', `
SortPreservingMergeExec: [g@0 ASC NULLS LAST], fetch=3
  SortExec: TopK(fetch=3), expr=[g@0 ASC NULLS LAST], preserve_partitioning=[true]
    AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[], lim=[3]
      RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
        AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[], lim=[3]
          DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.enable_distinct_aggregation_soft_limit': false }, 'SELECT DISTINCT g FROM t LIMIT 3', `
CoalescePartitionsExec: fetch=3
  LocalLimitExec: fetch=3
    AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[]
      RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
        AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[]
          DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'execution.target_partitions': 1 }, 'SELECT DISTINCT g FROM t LIMIT 3', `
GlobalLimitExec: skip=0, fetch=3
  AggregateExec: mode=Single, gby=[g@0 as g], aggr=[], lim=[3]
    DataSourceExec: partitions=1, partition_sizes=[1]`],
  ],
  'two steps in one': [
    [{ 'execution.target_partitions': 1 }, 'SELECT g, sum(v), count(DISTINCT s) FROM t GROUP BY g', `
ProjectionExec: expr=[g@0 as g, sum(alias2)@1 as sum(t.v), count(alias1)@2 as count(DISTINCT t.s)]
  AggregateExec: mode=Single, gby=[g@0 as g], aggr=[sum(alias2), count(alias1)]
    AggregateExec: mode=Single, gby=[g@0 as g, s@2 as alias1], aggr=[sum(t.v) as alias2]
      DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{ 'execution.target_partitions': 1 }, 'SELECT sum(v) FILTER (WHERE id > 5) FROM t', `
AggregateExec: mode=Single, gby=[], aggr=[sum(t.v) FILTER (WHERE t.id > Int64(5))]
  DataSourceExec: partitions=1, partition_sizes=[1]`],
    [{}, 'SELECT g, sum(v) FROM t GROUP BY g', `
AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[sum(t.v)]
  RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
    AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[sum(t.v)]
      DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.repartition_aggregations': false }, 'SELECT g, sum(v) FROM t GROUP BY g', `
AggregateExec: mode=Final, gby=[g@0 as g], aggr=[sum(t.v)]
  CoalescePartitionsExec
    AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[sum(t.v)]
      DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT id, sum(x) FROM (SELECT id, g, sum(v) AS x FROM t GROUP BY id, g) GROUP BY id, x', `
ProjectionExec: expr=[id@0 as id, sum(x)@2 as sum(x)]
  AggregateExec: mode=FinalPartitioned, gby=[id@0 as id, x@1 as x], aggr=[sum(x)]
    RepartitionExec: partitioning=Hash([id@0, x@1], 4), input_partitions=4
      AggregateExec: mode=Partial, gby=[id@0 as id, x@1 as x], aggr=[sum(x)]
        ProjectionExec: expr=[id@0 as id, sum(t.v)@2 as x]
          AggregateExec: mode=FinalPartitioned, gby=[id@0 as id, g@1 as g], aggr=[sum(t.v)]
            RepartitionExec: partitioning=Hash([id@0, g@1], 4), input_partitions=4
              AggregateExec: mode=Partial, gby=[id@0 as id, g@1 as g], aggr=[sum(t.v)]
                DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
  ],
  'aggregates whose rows arrive in order': [
    [{}, 'SELECT first_value(value ORDER BY value), last_value(value ORDER BY value) FROM generate_series(1, 1000)', `
AggregateExec: mode=Final, gby=[], aggr=[first_value(generate_series().value) ORDER BY [generate_series().value ASC NULLS LAST], last_value(generate_series().value) ORDER BY [generate_series().value ASC NULLS LAST]]
  CoalescePartitionsExec
    AggregateExec: mode=Partial, gby=[], aggr=[first_value(generate_series().value) ORDER BY [generate_series().value ASC NULLS LAST], last_value(generate_series().value) ORDER BY [generate_series().value ASC NULLS LAST]]
      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
        LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=1000, batch_size=8192]`],
    [{}, 'SELECT first_value(value ORDER BY value DESC), last_value(value ORDER BY value DESC) FROM generate_series(1, 1000)', `
AggregateExec: mode=Final, gby=[], aggr=[first_value(generate_series().value) ORDER BY [generate_series().value DESC NULLS FIRST], last_value(generate_series().value) ORDER BY [generate_series().value DESC NULLS FIRST]]
  CoalescePartitionsExec
    AggregateExec: mode=Partial, gby=[], aggr=[last_value(generate_series().value) ORDER BY [generate_series().value ASC NULLS LAST], first_value(generate_series().value) ORDER BY [generate_series().value ASC NULLS LAST]]
      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
        LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=1000, batch_size=8192]`],
    [{}, 'SELECT value, first_value(value ORDER BY value) FROM generate_series(1, 1000) GROUP BY value', `
AggregateExec: mode=FinalPartitioned, gby=[value@0 as value], aggr=[first_value(generate_series().value) ORDER BY [generate_series().value ASC NULLS LAST]], group_clustering_mode=Full
  RepartitionExec: partitioning=Hash([value@0], 4), input_partitions=4, preserve_order=true, sort_exprs=value@0 ASC NULLS LAST
    AggregateExec: mode=Partial, gby=[value@0 as value], aggr=[first_value(generate_series().value) ORDER BY [generate_series().value ASC NULLS LAST]], group_clustering_mode=Full
      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
        LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=1000, batch_size=8192]`],
    [{}, 'SELECT value % 3, first_value(value ORDER BY value), nth_value(value, 2 ORDER BY value DESC) FROM generate_series(1, 1000) GROUP BY 1', `
AggregateExec: mode=FinalPartitioned, gby=[generate_series().value % Int64(3)@0 as generate_series().value % Int64(3)], aggr=[first_value(generate_series().value) ORDER BY [generate_series().value ASC NULLS LAST], nth_value(generate_series().value,Int64(2)) ORDER BY [generate_series().value DESC NULLS FIRST]]
  RepartitionExec: partitioning=Hash([generate_series().value % Int64(3)@0], 4), input_partitions=4
    AggregateExec: mode=Partial, gby=[value@0 % 3 as generate_series().value % Int64(3)], aggr=[first_value(generate_series().value) ORDER BY [generate_series().value ASC NULLS LAST], nth_value(generate_series().value,Int64(2)) ORDER BY [generate_series().value DESC NULLS FIRST]]
      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
        LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=1000, batch_size=8192]`],
    [{}, 'SELECT array_agg(value ORDER BY value), sum(value) FROM generate_series(1, 1000)', `
AggregateExec: mode=Final, gby=[], aggr=[array_agg(generate_series().value) ORDER BY [generate_series().value ASC NULLS LAST], sum(generate_series().value)]
  CoalescePartitionsExec
    AggregateExec: mode=Partial, gby=[], aggr=[array_agg(generate_series().value) ORDER BY [generate_series().value ASC NULLS LAST], sum(generate_series().value)]
      RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
        LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=1000, batch_size=8192]`],
    [{}, 'SELECT g, array_agg(v ORDER BY v DESC), first_value(id ORDER BY v DESC) FROM t GROUP BY g', `
AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[array_agg(t.v) ORDER BY [t.v DESC NULLS FIRST], first_value(t.id) ORDER BY [t.v DESC NULLS FIRST]]
  RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
    AggregateExec: mode=Partial, gby=[g@1 as g], aggr=[array_agg(t.v) ORDER BY [t.v DESC NULLS FIRST], first_value(t.id) ORDER BY [t.v DESC NULLS FIRST]]
      SortExec: expr=[v@2 DESC], preserve_partitioning=[true]
        DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, first_value(id ORDER BY v), last_value(id ORDER BY id) FROM t GROUP BY g', `
AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[first_value(t.id) ORDER BY [t.v ASC NULLS LAST], last_value(t.id) ORDER BY [t.id ASC NULLS LAST]]
  RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
    AggregateExec: mode=Partial, gby=[g@1 as g], aggr=[first_value(t.id) ORDER BY [t.v ASC NULLS LAST], last_value(t.id) ORDER BY [t.id ASC NULLS LAST]]
      DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.prefer_existing_sort': true }, 'SELECT value, count(*) FROM generate_series(1, 1000) GROUP BY value ORDER BY value', `
SortPreservingMergeExec: [value@0 ASC NULLS LAST]
  ProjectionExec: expr=[value@0 as value, count(Int64(1))@1 as count(*)]
    AggregateExec: mode=FinalPartitioned, gby=[value@0 as value], aggr=[count(Int64(1))], group_clustering_mode=Full
      RepartitionExec: partitioning=Hash([value@0], 4), input_partitions=4, preserve_order=true, sort_exprs=value@0 ASC NULLS LAST
        AggregateExec: mode=Partial, gby=[value@0 as value], aggr=[count(Int64(1))], group_clustering_mode=Full
          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
            LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=1000, batch_size=8192]`],
  ],
  'only the first groups': [
    [{}, 'SELECT g, max(v) FROM t GROUP BY g ORDER BY max(v) DESC LIMIT 3', `
SortPreservingMergeExec: [max(t.v)@1 DESC], fetch=3
  SortExec: TopK(fetch=3), expr=[max(t.v)@1 DESC], preserve_partitioning=[true]
    AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[max(t.v)], lim=[3]
      RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
        AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[max(t.v)], lim=[3]
          DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, min(v) AS m FROM t GROUP BY g ORDER BY m LIMIT 3', `
SortPreservingMergeExec: [m@1 ASC NULLS LAST], fetch=3
  ProjectionExec: expr=[g@0 as g, min(t.v)@1 as m]
    SortExec: TopK(fetch=3), expr=[min(t.v)@1 ASC NULLS LAST], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[min(t.v)], lim=[3]
        RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
          AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[min(t.v)], lim=[3]
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, min(v) AS m FROM t GROUP BY g ORDER BY m DESC LIMIT 3', `
SortPreservingMergeExec: [m@1 DESC], fetch=3
  ProjectionExec: expr=[g@0 as g, min(t.v)@1 as m]
    SortExec: TopK(fetch=3), expr=[min(t.v)@1 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[min(t.v)]
        RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
          AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[min(t.v)]
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, max(v) AS m FROM t GROUP BY g ORDER BY m DESC NULLS LAST LIMIT 3', `
SortPreservingMergeExec: [m@1 DESC NULLS LAST], fetch=3
  ProjectionExec: expr=[g@0 as g, max(t.v)@1 as m]
    SortExec: TopK(fetch=3), expr=[max(t.v)@1 DESC NULLS LAST], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[max(t.v)], lim=[3]
        RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
          AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[max(t.v)], lim=[3]
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT s, max(v) AS m FROM t GROUP BY s ORDER BY m DESC LIMIT 3', `
SortPreservingMergeExec: [m@1 DESC], fetch=3
  ProjectionExec: expr=[s@0 as s, max(t.v)@1 as m]
    SortExec: TopK(fetch=3), expr=[max(t.v)@1 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[s@0 as s], aggr=[max(t.v)], lim=[3]
        RepartitionExec: partitioning=Hash([s@0], 4), input_partitions=4
          AggregateExec: mode=Partial, gby=[s@1 as s], aggr=[max(t.v)], lim=[3]
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, max(v) AS m, min(v) FROM t GROUP BY g ORDER BY m DESC LIMIT 3', `
SortPreservingMergeExec: [m@1 DESC], fetch=3
  ProjectionExec: expr=[g@0 as g, max(t.v)@1 as m, min(t.v)@2 as min(t.v)]
    SortExec: TopK(fetch=3), expr=[max(t.v)@1 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[max(t.v), min(t.v)]
        RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
          AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[max(t.v), min(t.v)]
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, id, max(v) AS m FROM t GROUP BY g, id ORDER BY m DESC LIMIT 3', `
SortPreservingMergeExec: [m@2 DESC], fetch=3
  ProjectionExec: expr=[g@0 as g, id@1 as id, max(t.v)@2 as m]
    SortExec: TopK(fetch=3), expr=[max(t.v)@2 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[g@0 as g, id@1 as id], aggr=[max(t.v)]
        RepartitionExec: partitioning=Hash([g@0, id@1], 4), input_partitions=4
          AggregateExec: mode=Partial, gby=[g@1 as g, id@0 as id], aggr=[max(t.v)]
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g FROM t GROUP BY g ORDER BY g DESC LIMIT 3', `
SortPreservingMergeExec: [g@0 DESC], fetch=3
  SortExec: TopK(fetch=3), expr=[g@0 DESC], preserve_partitioning=[true]
    AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[], lim=[3]
      RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
        AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[], lim=[3]
          DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, max(v) AS m FROM t GROUP BY g HAVING max(v) > 5 ORDER BY m DESC LIMIT 3', `
SortPreservingMergeExec: [m@1 DESC], fetch=3
  ProjectionExec: expr=[g@0 as g, max(t.v)@1 as m]
    SortExec: TopK(fetch=3), expr=[max(t.v)@1 DESC], preserve_partitioning=[true]
      FilterExec: max(t.v)@1 > 5
        AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[max(t.v)]
          RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
            AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[max(t.v)]
              DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, max(n) FILTER (WHERE v > 5) AS m FROM t GROUP BY g ORDER BY m DESC LIMIT 3', `
SortPreservingMergeExec: [m@1 DESC], fetch=3
  ProjectionExec: expr=[g@0 as g, max(t.n) FILTER (WHERE t.v > Int64(5))@1 as m]
    SortExec: TopK(fetch=3), expr=[max(t.n) FILTER (WHERE t.v > Int64(5))@1 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[max(t.n) FILTER (WHERE t.v > Int64(5))]
        RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
          AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[max(t.n) FILTER (WHERE t.v > Int64(5))]
            DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.enable_topk_aggregation': false }, 'SELECT g, max(v) FROM t GROUP BY g ORDER BY max(v) DESC LIMIT 3', `
SortPreservingMergeExec: [max(t.v)@1 DESC], fetch=3
  SortExec: TopK(fetch=3), expr=[max(t.v)@1 DESC], preserve_partitioning=[true]
    AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[max(t.v)]
      RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
        AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[max(t.v)]
          DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
  ],
  'grouping sets, and settings of the steps': [
    [{}, 'SELECT g, v, sum(id) FROM t GROUP BY CUBE(g, v)', `
ProjectionExec: expr=[g@0 as g, v@1 as v, sum(t.id)@3 as sum(t.id)]
  AggregateExec: mode=FinalPartitioned, gby=[g@0 as g, v@1 as v, __grouping_id@2 as __grouping_id], aggr=[sum(t.id)]
    RepartitionExec: partitioning=Hash([g@0, v@1, __grouping_id@2], 4), input_partitions=4
      AggregateExec: mode=Partial, gby=[(g@1 as g, v@2 as v), (NULL as g, v@2 as v), (g@1 as g, NULL as v), (NULL as g, NULL as v)], aggr=[sum(t.id)]
        DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, v, count(*) FROM t GROUP BY GROUPING SETS ((g), (v), ())', `
ProjectionExec: expr=[g@0 as g, v@1 as v, count(Int64(1))@3 as count(*)]
  AggregateExec: mode=FinalPartitioned, gby=[g@0 as g, v@1 as v, __grouping_id@2 as __grouping_id], aggr=[count(Int64(1))]
    RepartitionExec: partitioning=Hash([g@0, v@1, __grouping_id@2], 4), input_partitions=4
      AggregateExec: mode=Partial, gby=[(g@0 as g, NULL as v), (NULL as g, v@1 as v), (NULL as g, NULL as v)], aggr=[count(Int64(1))]
        DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT count(DISTINCT v), sum(id) FROM t', `
ProjectionExec: expr=[count(alias1)@0 as count(DISTINCT t.v), sum(alias2)@1 as sum(t.id)]
  AggregateExec: mode=Final, gby=[], aggr=[count(alias1), sum(alias2)]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(alias1), sum(alias2)]
        AggregateExec: mode=FinalPartitioned, gby=[alias1@0 as alias1], aggr=[sum(t.id) as alias2]
          RepartitionExec: partitioning=Hash([alias1@0], 4), input_partitions=4
            AggregateExec: mode=Partial, gby=[v@1 as alias1], aggr=[sum(t.id) as alias2]
              DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{}, 'SELECT g, count(DISTINCT v) FROM t GROUP BY g', `
ProjectionExec: expr=[g@0 as g, count(alias1)@1 as count(DISTINCT t.v)]
  AggregateExec: mode=FinalPartitioned, gby=[g@0 as g], aggr=[count(alias1)]
    RepartitionExec: partitioning=Hash([g@0], 4), input_partitions=4
      AggregateExec: mode=Partial, gby=[g@0 as g], aggr=[count(alias1)]
        AggregateExec: mode=FinalPartitioned, gby=[g@0 as g, alias1@1 as alias1], aggr=[]
          RepartitionExec: partitioning=Hash([g@0, alias1@1], 4), input_partitions=4
            AggregateExec: mode=Partial, gby=[g@0 as g, v@1 as alias1], aggr=[]
              DataSourceExec: partitions=4, partition_sizes=[1, 0, 0, 0]`],
    [{ 'optimizer.enable_round_robin_repartition': false }, 'SELECT value, count(*) FROM generate_series(1, 1000) GROUP BY value', `
ProjectionExec: expr=[value@0 as value, count(Int64(1))@1 as count(*)]
  AggregateExec: mode=FinalPartitioned, gby=[value@0 as value], aggr=[count(Int64(1))], group_clustering_mode=Full
    RepartitionExec: partitioning=Hash([value@0], 4), input_partitions=1, maintains_sort_order=true
      AggregateExec: mode=Partial, gby=[value@0 as value], aggr=[count(Int64(1))], group_clustering_mode=Full
        LazyMemoryExec: partitions=1, batch_generators=[generate_series: start=1, end=1000, batch_size=8192]`],
    [{ 'execution.target_partitions': 1 }, 'EXPLAIN FORMAT TREE SELECT value % 3 AS g, sum(value) FILTER (WHERE value > 5), array_agg(value ORDER BY value DESC) FROM generate_series(1, 1000) GROUP BY 1', `
┌───────────────────────────┐
│       ProjectionExec      │
│    --------------------   │
│ array_agg(generate_series(│
│     ).value) ORDER BY     │
│     [generate_series()    │
│ .value DESC NULLS FIRST]: │
│ array_agg(generate_series(│
│     ).value) ORDER BY     │
│     [generate_series()    │
│  .value DESC NULLS FIRST] │
│                           │
│             g:            │
│ generate_series().value % │
│          Int64(3)         │
│                           │
│   sum(generate_series()   │
│      .value) FILTER       │
│   (WHERE generate_serie   │
│   s().value > Int64(5)):  │
│   sum(generate_series()   │
│      .value) FILTER       │
│   (WHERE generate_serie   │
│   s().value > Int64(5))   │
└─────────────┬─────────────┘
┌─────────────┴─────────────┐
│       AggregateExec       │
│    --------------------   │
│           aggr:           │
│   sum(generate_series()   │
│      .value) FILTER       │
│   (WHERE generate_serie   │
│   s().value > Int64(5)),  │
│          array_agg        │
│      (generate_serie      │
│    s().value) ORDER BY    │
│     [generate_series()    │
│  .value DESC NULLS FIRST] │
│                           │
│         group_by:         │
│        value % 3 as       │
│         generate_se       │
│  ries().value % Int64(3)  │
│                           │
│        mode: Single       │
└─────────────┬─────────────┘
┌─────────────┴─────────────┐
│       LazyMemoryExec      │
│    --------------------   │
│     batch_generators:     │
│ generate_series: start=1, │
│    end=1000, batch_size   │
│           =8192           │
└───────────────────────────┘`],
    [{ 'execution.target_partitions': 1 }, 'EXPLAIN FORMAT TREE SELECT value, count(DISTINCT value % 3) AS c FROM generate_series(1, 1000) GROUP BY ROLLUP(value)', `
┌───────────────────────────┐
│       ProjectionExec      │
│    --------------------   │
│             c:            │
│       count(DISTINCT      │
│        generate_seri      │
│   es().value % Int64(3))  │
│                           │
│        value: value       │
└─────────────┬─────────────┘
┌─────────────┴─────────────┐
│       AggregateExec       │
│    --------------------   │
│           aggr:           │
│       count(DISTINCT      │
│        generate_seri      │
│      es().value % 3)      │
│                           │
│         group_by:         │
│    value, __grouping_id   │
│                           │
│        mode: Final        │
└─────────────┬─────────────┘
┌─────────────┴─────────────┐
│       AggregateExec       │
│    --------------------   │
│           aggr:           │
│       count(DISTINCT      │
│        generate_seri      │
│      es().value % 3)      │
│                           │
│         group_by:         │
│  (NULL as value), (value) │
│                           │
│       mode: Partial       │
└─────────────┬─────────────┘
┌─────────────┴─────────────┐
│       LazyMemoryExec      │
│    --------------------   │
│     batch_generators:     │
│ generate_series: start=1, │
│    end=1000, batch_size   │
│           =8192           │
└───────────────────────────┘`],
  ],
};
for (const [name, cases] of Object.entries(PLANS)) {
  test(name, async () => {
    for (const [settings, q, want] of cases) {
      const t = new TestSession({ 'execution.target_partitions': 4, ...settings });
      await t.rows(TABLE);
      assert.equal(String((await t.rows(explain(q))).at(-1)![1]).trimEnd(), want.slice(1), q);
    }
  });
}
test('the expected plans are those of the real engine', { skip: python === '' }, () => {
  for (const [settings, q, want] of Object.values(PLANS).flat()) {
    const r = oracle([...Object.entries({ 'execution.target_partitions': 4, ...settings }).map(([k, v]) => `SET datafusion.${k} = '${v}'`), TABLE, explain(q)]).at(-1)!;
    assert.equal('error' in r ? r.error : String(r.cols[1]!.at(-1)).trimEnd(), want.slice(1), q);
  }
});
