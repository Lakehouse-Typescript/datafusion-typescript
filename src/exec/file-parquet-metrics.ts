// Ported from Apache DataFusion's datasource-parquet/metrics.rs (Apache-2.0).
/* What EXPLAIN ANALYZE shows about reading a Parquet file. */
import type { Metric, MetricOptions, MetricSet } from '../physical/metrics.ts';

export class ParquetMetrics {
  readonly blooms: Metric; readonly limited: Metric; readonly groups: Metric; readonly pages: Metric; readonly files: Metric; readonly pageRows: Metric;
  readonly scanned: Metric; readonly processed: Metric; readonly efficiency: Metric;
  readonly metadataTime: Metric; readonly filterTime: Metric; readonly statisticsTime: Metric; readonly bloomTime: Metric; readonly pageTime: Metric;
  readonly evaluationErrors: Metric; readonly creationErrors: Metric; readonly rowsPruned: Metric; readonly rowsMatched: Metric; readonly dynamic: Metric;
  /** Values decoded for filters that the output needs too, and how many of them it took. */
  readonly kept: Metric; readonly reused: Metric;
  private readonly all: MetricSet;
  private readonly partition: number;
  private readonly summary: MetricOptions;
  constructor(m: MetricSet, partition: number, filename: string) {
    const dev: MetricOptions = { labels: { filename } }, rows: MetricOptions = { ...dev, category: 'rows' }, summary = (this.summary = { ...dev, level: 'summary' });
    this.all = m; this.partition = partition;
    this.blooms = m.pruning('row_groups_pruned_bloom_filter', partition, summary);
    this.limited = m.pruning('limit_pruned_row_groups', partition, summary);
    this.groups = m.pruning('row_groups_pruned_statistics', partition, summary);
    this.pages = m.pruning('page_index_pages_pruned', partition, summary);
    this.scanned = m.bytes('bytes_scanned', partition, summary);
    this.metadataTime = m.time('metadata_load_time', partition, summary);
    this.files = m.pruning('files_ranges_pruned_statistics', partition, { level: 'summary' });
    this.efficiency = m.ratio('scan_efficiency_ratio', partition, { ...summary, merge: 'setTotal' });
    this.evaluationErrors = m.count('predicate_evaluation_errors', partition, rows);
    this.rowsPruned = m.count('pushdown_rows_pruned', partition, rows);
    this.rowsMatched = m.count('pushdown_rows_matched', partition, rows);
    this.filterTime = m.time('row_pushdown_eval_time', partition, dev);
    this.statisticsTime = m.time('statistics_eval_time', partition, dev);
    this.bloomTime = m.time('bloom_filter_eval_time', partition, dev);
    this.pageTime = m.time('page_index_eval_time', partition, dev);
    this.pageRows = m.pruning('page_index_rows_pruned', partition, dev);
    this.kept = m.gauge('predicate_cache_inner_records', partition, rows);
    this.reused = m.gauge('predicate_cache_records', partition, rows);
    this.dynamic = m.count('row_groups_pruned_dynamic_filter', partition, summary);
    this.creationErrors = m.count('num_predicate_creation_errors', null, { category: 'rows' });
    this.processed = m.bytes('bytes_processed', partition, summary);
  }
  /** Metrics that only show up when there is something to count. */
  private some(name: string, n: number, o: MetricOptions = {}): void { if (n > 0) this.all.count(name, this.partition, { ...this.summary, ...o }).add(n); }
  pagesOfFullGroups(n: number): void { this.some('page_index_pages_skipped_by_fully_matched', n, { category: 'rows' }); }
  rowsBeyondLimit(n: number): void { this.some('limit_pruned_rows', n, { category: 'rows' }); }
  filterSkipped(n: number): void { this.some('row_filter_skipped_fully_matched', n, { category: 'rows' }); }
  noPageIndex(): void { this.some('page_index_load_skipped', 1); }
}
