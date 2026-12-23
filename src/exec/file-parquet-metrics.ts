// Ported from Apache DataFusion's datasource-parquet/metrics.rs (Apache-2.0).
/* What EXPLAIN ANALYZE shows about reading a Parquet file. */
import type { ParquetFile, RowGroup, RowRange } from '../datasource/parquet/index.ts';
import type { Metric, MetricOptions, MetricSet } from '../physical/metrics.ts';
import { type ReadPlan, leavesOf } from './file-parquet-columns.ts';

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

/**
 * Counts the values that filters decode for the output and how many of them are used again. The numbers are those of a
 * reader that decodes and keeps such columns in batches of fixed size, and skips pages without any wanted rows.
 */
export class CachedReads {
  decoded = 0;
  served = 0;
  private readonly kept = new Set<string>();
  private readonly file: ParquetFile;
  private readonly group: RowGroup;
  private readonly batchSize: number;
  private readonly exactRuns: boolean;
  constructor(file: ParquetFile, group: RowGroup, batchSize: number, exactRuns: boolean) { this.file = file; this.group = group; this.batchSize = batchSize; this.exactRuns = exactRuns; }
  /** Some columns are read together with the others of a plan, for the given rows or all. */
  async read(columns: readonly number[], plan: ReadPlan, rows: Int32Array | null): Promise<void> {
    const { batchSize } = this, total = this.group.numRows, runs = rows === null ? [[0, total] as const] : await this.runs(rows, plan);
    for (const c of columns) {
      let got = 0;
      for (const [start, end] of runs) {
        for (let at = start; at < end; ) {
          const batch = Math.floor(at / batchSize), stop = Math.min(end, (batch + 1) * batchSize, at + batchSize - got), key = `${c}/${batch}`;
          if (this.kept.has(key)) this.served += stop - at; else { this.kept.add(key); this.decoded += Math.min(batchSize, total - batch * batchSize); }
          got = (got + stop - at) % batchSize;
          at = stop;
        }
      }
    }
  }
  /** Runs of rows that are read together: single runs, or whole stretches when there are many short ones. */
  private async runs(rows: Int32Array, plan: ReadPlan): Promise<readonly RowRange[]> {
    const out: [number, number][] = [], total = this.group.numRows;
    for (const r of rows) { const last = out.at(-1); if (last !== undefined && last[1] === r) last[1]++; else out.push([r, r + 1]); }
    if (out.length === 0) return out;
    const count = 2 * out.length - 1 + (out[0]![0] > 0 ? 1 : 0) + (out.at(-1)![1] < total ? 1 : 0), enough = Math.floor(total / 32) + 1;
    if (this.exactRuns || enough > total || count < enough) return out;
    const leaves = plan.leaves ?? plan.columns.flatMap((c) => leavesOf(this.file.nodes[c]!)), pages = (await Promise.all(leaves.map((l) => this.file.pageStarts(this.group.index, l)))).filter((p) => p.length > 0);
    const spans: [number, number][] = [];
    let taken = 0;
    for (const [start, end] of out) {
      const last = spans.at(-1), n = end - start;
      if (last === undefined || taken + n > this.batchSize || pages.some((p) => skipsPage(p, last[1] - 1, start))) { spans.push([start, end]); taken = n % this.batchSize; } else { last[1] = end; taken += n; }
    }
    return spans;
  }
}
/** Whether a whole page lies between two rows. */
function skipsPage(starts: readonly number[], a: number, b: number): boolean { const next = starts.findIndex((s) => s > a); return next >= 0 && (starts[next + 1] ?? Infinity) <= b; }
