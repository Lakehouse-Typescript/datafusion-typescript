// Ported from Apache DataFusion's datasource-parquet/{source,row_filter}.rs (Apache-2.0).
/* Scans of Parquet files. */
import type { RecordBatch } from '../arrow/batch.ts';
import { DataType as D, Field } from '../arrow/datatype.ts';
import { type EquivalenceProperties, type Ordering, ordering, orderingText } from '../physical/equivalence.ts';
import { Cast, Column, type PhysicalExpr, type PhysicalSortKey, conjoin, conjunctsOf, mapUp, some } from '../physical/expr.ts';
import type { DisplayFormat } from '../physical/plan.ts';
import type { ProjectionExpr } from '../physical/projection.ts';
import { PruningPredicate, hasDynamicFilter } from '../physical/pruning.ts';
import type { CryptoSettings } from '../datasource/parquet/crypto-options.ts';
import type { Config } from '../session/config.ts';
import { type PartitionedFile, sortByStart } from './file-group.ts';
import { canFilterRows } from './file-parquet-columns.ts';
import { parquetReader } from './file-parquet-read.ts';
import { type FileRun, FormatSource, type PushedFilters, TableSchema } from './file-scan.ts';

export interface ParquetScanOptions {
  readonly projection?: readonly ProjectionExpr[] | null;
  readonly predicate?: PhysicalExpr | null;
  /** Row filters are used even if the session has them off. */
  readonly pushdown?: boolean;
  /** Read row groups in the order of their statistics for these keys. */
  readonly startWith?: Ordering | null;
  readonly reversed?: boolean;
  /** Where the keys of encrypted files come from. */
  readonly crypto?: CryptoSettings | null;
}
/** Name of the column that holds each row's position in its file, unless the table has one of that name. */
const ROW_INDEX = '__datafusion_file_row_index';

export class ParquetSource extends FormatSource {
  readonly type = 'parquet';
  /** The table's options, under the names the session has for them. */
  readonly options: Config;
  readonly predicate: PhysicalExpr | null;
  readonly pushdown: boolean;
  readonly startWith: Ordering | null;
  readonly reversed: boolean;
  readonly crypto: CryptoSettings | null;
  constructor(table: TableSchema, options: Config, { projection = null, predicate = null, pushdown = options.bool('execution.parquet.pushdown_filters'), startWith = null, reversed = false, crypto = null }: ParquetScanOptions = {}) {
    super(table, projection);
    this.options = options; this.predicate = predicate; this.pushdown = pushdown; this.startWith = startWith; this.reversed = reversed; this.crypto = crypto;
  }
  private with(o: ParquetScanOptions, table = this.table): ParquetSource { return new ParquetSource(table, this.options, { ...this, ...o }); }
  override get filter(): PhysicalExpr | null { return this.predicate; }
  override get exactFilter(): PhysicalExpr | null { return this.pushdown && this.predicate !== null ? conjoin(conjunctsOf(this.predicate).filter((c) => this.filters(c))) : null; }
  /** Whether rows can be tested while the columns are decoded. */
  private filters(e: PhysicalExpr): boolean { return canFilterRows(e, this.table.stored); }
  get maxInList(): number { return this.options.num('execution.parquet.max_in_list_size'); }
  override detail(format: DisplayFormat): string {
    const { predicate: p, startWith, reversed } = this;
    if (format === 'tree') return p === null ? '' : `predicate=${p.sql()}\n`;
    const pruning = p === null ? null : PruningPredicate.build(p, this.table.all, null, this.maxInList);
    return `${p === null ? '' : `, predicate=${p}`}${startWith === null ? '' : `, sort_order_for_reorder=[${orderingText(startWith)}]`}${reversed ? ', reverse_row_groups=true' : ''}`
      + `${p !== null && hasDynamicFilter(p) ? ', dynamic_rg_pruning=eligible' : ''}${pruning === null ? '' : `, pruning_predicate=${pruning.expr}, required_guarantees=[${pruning.guarantees.map(String).sort().join(', ')}]`}`;
  }
  withProjection(ps: readonly ProjectionExpr[]): FormatSource {
    if (!ps.some((p) => some(p.expr, isRowIndex))) return this.with({ projection: ps });
    const { file, partition, virtual, all } = this.table;
    let i = file.fields.length + partition.length, table = this.table;
    if (virtual.length === 0) {
      let name = ROW_INDEX;
      for (let n = 1; all.indexOf(name) >= 0; n++) name = `${ROW_INDEX}_${n}`;
      table = new TableSchema(file, partition, [new Field(name, D.Int64)]);
      i = all.fields.length;
    }
    const column = new Cast(new Column(table.all.fields[i]!.name, i), new Field('file_row_index', D.Int64), true, false);
    return this.with({ projection: ps.map((p) => ({ expr: mapUp(p.expr, (x) => (isRowIndex(x) ? column : x)), name: p.name })) }, table);
  }
  override withFilters(filters: readonly PhysicalExpr[], config: Config): PushedFilters {
    const can = filters.map((f) => this.filters(f)), pushdown = this.pushdown || config.bool('execution.parquet.pushdown_filters');
    if (!can.includes(true)) return { handled: can, source: null };
    const predicate = conjoin([...(this.predicate === null ? [] : [this.predicate]), ...filters.filter((_, i) => can[i])]);
    return { handled: pushdown ? can : can.map(() => false), source: this.with({ predicate, pushdown }) };
  }
  override sortedBy(keys: readonly PhysicalSortKey[], eq: EquivalenceProperties): { readonly source: FormatSource; readonly exact: boolean } | null {
    const wanted = ordering(keys), first = wanted?.[0];
    if (wanted === null || first === undefined) return null;
    if (eq.satisfies(keys)) return { source: this, exact: true };
    for (let n = 1; n < keys.length; n++) if (eq.satisfies(keys.slice(0, n))) return null;
    const stored = first.expr.kind === 'column' && this.table.file.indexOf(first.expr.name) >= 0;
    if (!stored) {
      const back = eq.clone(), orders = eq.orderings;
      back.clearOrderings();
      back.addOrderings(orders.map((o) => o.map((k) => k.reversed())));
      if (!back.satisfies(keys)) return null;
    }
    return { source: this.with({ startWith: wanted, reversed: stored ? first.descending : true }), exact: false };
  }
  override arrange(files: readonly PartitionedFile[]): readonly PartitionedFile[] { return this.startWith === null ? files : sortByStart(files, this.startWith, this.reversed, this.table.all); }
  reader(run: FileRun): (file: PartitionedFile) => AsyncGenerator<RecordBatch, void, undefined> { return parquetReader(this, run); }
}
const isRowIndex = (e: PhysicalExpr): boolean => e.kind === 'call' && e.name === 'file_row_index';

