// Ported from Apache DataFusion's physical-expr-common/metrics (Apache-2.0).
/* Counts and times that operators record while they run, shown by EXPLAIN ANALYZE. */
import type { RecordBatch } from '../arrow/batch.ts';
import { batchBytes } from '../arrow/size.ts';

export type { MetricCategory } from '../logical/explain-options.ts';
import type { MetricCategory } from '../logical/explain-options.ts';
/** `summary` metrics give the overview; `dev` ones are for looking into an operator. */
export type MetricLevel = 'summary' | 'dev';
export type MetricKind = 'rows' | 'time' | 'bytes' | 'batches' | 'spills' | 'spilledBytes' | 'spilledRows' | 'memory' | 'count' | 'gauge' | 'peak' | 'subset' | 'pruning' | 'ratio' | 'start' | 'end';
const ORDER: Record<MetricKind, number> = { rows: 0, time: 1, bytes: 2, batches: 3, pruning: 9, spills: 10, spilledBytes: 11, spilledRows: 12, memory: 13, peak: 13, count: 14, gauge: 15, subset: 16, ratio: 17, start: 18, end: 19 };
const PRUNING = ['files_ranges_pruned_statistics', 'row_groups_pruned_statistics', 'row_groups_pruned_bloom_filter', 'page_index_pages_pruned', 'page_index_rows_pruned'];

/** A number with so many decimals. Halves go to the even digit, where `toFixed` rounds them up. */
function fixed(x: number, digits: number): string {
  const s = x.toFixed(digits), last = Number(s.at(-1));
  return (x * 2 ** (digits + 1)) % 2 === 1 && last % 2 === 1 ? s.slice(0, -1) + String(last - 1) : s;
}
export function readableSize(n: number): string {
  for (const [unit, size] of [['TB', 2 ** 40], ['GB', 2 ** 30], ['MB', 2 ** 20], ['KB', 1024]] as const) if (n >= 2 * size) return `${fixed(n / size, 1)} ${unit}`;
  return `${n.toFixed(1)} B`;
}
export function readableCount(n: number): string {
  for (const [unit, size] of [['T', 1e12], ['B', 1e9], ['M', 1e6], ['K', 1e3]] as const) if (n >= size) { const v = n / size; return `${fixed(v, v >= 100 ? 1 : 2)} ${unit}`; }
  return String(n);
}
export function readableDuration(ns: number): string {
  for (const [unit, size] of [['s', 1e9], ['ms', 1e6], ['µs', 1e3]] as const) if (ns >= size) return `${fixed(ns / size, 2)}${unit}`;
  return `${Math.round(ns)}ns`;
}

export interface MetricOptions {
  readonly partition?: number | null;
  readonly labels?: Readonly<Record<string, string>>;
  readonly level?: MetricLevel;
  readonly category?: MetricCategory;
  /** How ratios of several partitions combine. The default adds both sides up. */
  readonly merge?: 'add' | 'setTotal' | 'setPart';
  /** Ratios: leave out the two numbers behind the percentage. */
  readonly plain?: boolean;
}
export class Metric {
  readonly name: string;
  readonly kind: MetricKind;
  readonly options: MetricOptions;
  /** The number itself. Nanoseconds for times, the rows or files kept for pruning, the upper part for ratios. */
  value = 0;
  /** What pruning took away, or the lower part of a ratio. */
  other = 0;
  /** Pruning: what matched so well that no filter is needed. */
  full = 0;
  constructor(name: string, kind: MetricKind, options: MetricOptions = {}) { this.name = name; this.kind = kind; this.options = options; }
  add(n: number): void { this.value += n; }
  /** Raises the value to at least `n`. */
  max(n: number): void { if (n > this.value) this.value = n; }
  addPruned(pruned: number, kept: number, full = 0): void { this.other += pruned; this.value += kept; this.full += full; }
  addRatio(part: number, total: number): void { this.value += part; this.other += total; }
  /** Starts a timer; the function returned stops it. */
  time(): () => void { const t = performance.now(); return () => { this.value += (performance.now() - t) * 1e6; }; }
  get category(): MetricCategory { return this.options.category ?? 'uncategorized'; }
  get level(): MetricLevel { return this.options.level ?? 'dev'; }
  get order(): number { const p = this.kind === 'pruning' ? PRUNING.indexOf(this.name) : -1; return p >= 0 ? 4 + p : this.name === 'page_index_pages_skipped_by_fully_matched' || this.name === 'limit_pruned_rows' ? 8 : ORDER[this.kind]; }
  merge(o: Metric): void {
    if (this.kind === 'start' || this.kind === 'end') { this.value = this.value === 0 || o.value === 0 ? this.value + o.value : this.kind === 'start' ? Math.min(this.value, o.value) : Math.max(this.value, o.value); return; }
    // Even a step that took no measurable time shows that it ran.
    if (this.kind === 'time' || this.kind === 'subset') { this.value += Math.max(1, o.value); return; }
    const how = this.options.merge ?? 'add';
    this.value = how === 'setPart' ? o.value : this.value + o.value;
    this.other = how === 'setTotal' ? o.other : this.other + o.other;
    this.full += o.full;
  }
  get text(): string {
    const v = this.value;
    switch (this.kind) {
      case 'count': case 'gauge': return this.category === 'bytes' ? readableSize(v) : readableCount(v);
      case 'rows': case 'batches': case 'spills': case 'spilledRows': return readableCount(v);
      case 'bytes': case 'spilledBytes': case 'memory': case 'peak': return readableSize(v);
      case 'time': case 'subset': return v > 0 ? readableDuration(v) : 'NOT RECORDED';
      case 'start': case 'end': return v === 0 ? 'NONE' : new Date(v).toISOString().replace('T', ' ').replace('Z', ' UTC');
      case 'pruning': return `${readableCount(v + this.other)} total → ${readableCount(v)} matched${this.full === 0 ? '' : ` -> ${readableCount(this.full)} fully matched`}`;
      case 'ratio': {
        const points = this.other === 0 ? 0 : Math.floor((v * 10_000 + Math.floor(this.other / 2)) / this.other), rest = points % 100;
        const percent = this.other === 0 ? 'N/A' : `${Math.floor(points / 100)}${rest === 0 ? '' : rest % 10 === 0 ? `.${rest / 10}` : `.${String(rest).padStart(2, '0')}`}%`;
        return this.options.plain === true ? percent : `${percent} (${readableCount(v)}/${readableCount(this.other)})`;
      }
    }
  }
  toString(): string {
    const { partition = null, labels = {} } = this.options, l = [...(partition === null ? [] : [`partition=${partition}`]), ...Object.entries(labels).map(([k, v]) => `${k}=${v}`)];
    return `${this.name}${l.length === 0 ? '' : `{${l.join(', ')}}`}=${this.text}`;
  }
}

/** The metrics of one operator, over all its partitions. */
export class MetricSet {
  readonly all: Metric[];
  constructor(all: Metric[] = []) { this.all = all; }
  private make(name: string, kind: MetricKind, options: MetricOptions): Metric { const m = new Metric(name, kind, options); this.all.push(m); return m; }
  count(name: string, partition: number | null, o: MetricOptions = {}): Metric { return this.make(name, 'count', { partition, ...o }); }
  gauge(name: string, partition: number | null, o: MetricOptions = {}): Metric { return this.make(name, 'gauge', { partition, ...o }); }
  time(name: string, partition: number | null, o: MetricOptions = {}): Metric { return this.make(name, 'subset', { partition, category: 'timing', ...o }); }
  /** For operators that have no other baseline metrics. */
  elapsed(partition: number): Metric { return this.make('elapsed_compute', 'time', { partition, category: 'timing' }); }
  bytes(name: string, partition: number | null, o: MetricOptions = {}): Metric { return this.make(name, 'count', { partition, category: 'bytes', ...o }); }
  peak(name: string, partition: number | null, o: MetricOptions = {}): Metric { return this.make(name, 'peak', { partition, category: 'bytes', ...o }); }
  memory(partition: number | null, o: MetricOptions = {}): Metric { return this.make('mem_used', 'memory', { partition, category: 'bytes', ...o }); }
  pruning(name: string, partition: number | null, o: MetricOptions = {}): Metric { return this.make(name, 'pruning', { partition, category: 'rows', ...o }); }
  ratio(name: string, partition: number | null, o: MetricOptions = {}): Metric { return this.make(name, 'ratio', { partition, category: 'rows', ...o }); }
  spills(partition: number | null, o: MetricOptions = {}): { readonly count: Metric; readonly bytes: Metric; readonly rows: Metric } {
    return { count: this.make('spill_count', 'spills', { partition, category: 'rows', ...o }), bytes: this.make('spilled_bytes', 'spilledBytes', { partition, category: 'bytes', ...o }), rows: this.make('spilled_rows', 'spilledRows', { partition, category: 'rows', ...o }) };
  }
  baseline(partition: number): Baseline { return new Baseline((n, k, o) => this.make(n, k, { partition, ...o })); }
  private keep(f: (m: Metric) => boolean): MetricSet { return new MetricSet(this.all.filter(f)); }
  /** Adds how unevenly rows are spread over partitions: 0% if all have the same number, 100% if one has them all. */
  withRowsSkew(): MetricSet {
    const rows = new Map<number, number>();
    for (const { kind, value, options: { partition } } of this.all) if (kind === 'rows' && partition != null) rows.set(partition, (rows.get(partition) ?? 0) + value);
    if (rows.size === 0) return this;
    let total = 0, squares = 0;
    for (const n of rows.values()) { total += n; squares += n * n; }
    const m = new Metric('output_rows_skew', 'ratio', { plain: true });
    if (rows.size === 1) m.other = 10_000;
    else if (total > 0) m.addRatio(Math.round(Math.min(1, Math.max(0, 1 - ((total * total) / squares - 1) / (rows.size - 1))) * 10_000), 10_000);
    return new MetricSet([...this.all, m]);
  }
  /** One metric per name, for all partitions together. */
  aggregated(): MetricSet {
    const by = new Map<string, Metric>();
    for (const m of this.all) {
      let a = by.get(m.name);
      if (a === undefined) by.set(m.name, (a = new Metric(m.name, m.kind, { ...m.options, partition: null, labels: {} })));
      a.merge(m);
    }
    return new MetricSet([...by.values()]);
  }
  levels(allowed: readonly MetricLevel[]): MetricSet { return this.keep((m) => allowed.includes(m.level)); }
  categories(allowed: readonly MetricCategory[] | null): MetricSet { return allowed === null ? this : this.keep((m) => allowed.includes(m.category)); }
  named(names: readonly string[] | null): MetricSet { return names === null ? this : this.keep((m) => names.includes(m.name)); }
  /** Without bloom filter pruning that had nothing to do. */
  withoutIdle(): MetricSet { return this.keep((m) => !(m.kind === 'pruning' && m.name === 'row_groups_pruned_bloom_filter' && m.value + m.other + m.full === 0)); }
  forDisplay(): MetricSet { return new MetricSet(this.all.filter((m) => m.kind !== 'start' && m.kind !== 'end').sort((a, b) => a.order - b.order || (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))); }
  toString(): string { return this.all.join(', '); }
}
/** What every operator records about its output. */
export class Baseline {
  readonly rows: Metric; readonly elapsed: Metric; readonly bytes: Metric; readonly batches: Metric;
  private readonly start: Metric; private readonly end: Metric;
  constructor(make: (name: string, kind: MetricKind, o: MetricOptions) => Metric) {
    this.start = make('start_timestamp', 'start', { category: 'timing' });
    this.end = make('end_timestamp', 'end', { level: 'summary', category: 'timing' });
    this.elapsed = make('elapsed_compute', 'time', { level: 'summary', category: 'timing' });
    this.rows = make('output_rows', 'rows', { level: 'summary', category: 'rows' });
    this.bytes = make('output_bytes', 'bytes', { level: 'summary', category: 'bytes' });
    this.batches = make('output_batches', 'batches', { category: 'rows' });
    this.start.value = Date.now();
  }
  record(b: RecordBatch): void { this.rows.value += b.numRows; this.batches.value++; this.bytes.value += batchBytes(b.columns); }
  done(): void { if (this.end.value === 0) this.end.value = Date.now(); }
}
