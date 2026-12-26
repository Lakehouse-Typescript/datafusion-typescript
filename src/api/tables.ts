/* Tables of your own: rows that are made when a query reads them. */
import { RecordBatch } from '../arrow/batch.ts';
import type { Schema, Typed } from '../arrow/datatype.ts';
import type { FilterSupport, ScanRequest, TableProvider } from '../catalog/provider.ts';
import { type PartitionStream, StreamingTableExec } from '../exec/stream.ts';
import type { Expr as Node } from '../logical/expr.ts';
import type { ExecutionPlan, SessionState, TaskContext } from '../physical/plan.ts';
import { DataFusionError, execErr } from '../util/errors.ts';
import { rowsToBatches, vectorValues } from './rows.ts';
import { type InputRow, type Row, type RowOf, type SchemaLike, toSchema } from './types.ts';

/** What a column must be like in the rows that a query wants. */
export type Condition =
  | { readonly column: string; readonly op: '=' | '!=' | '<' | '<=' | '>' | '>='; readonly value: unknown }
  | { readonly column: string; readonly op: 'in' | 'not in'; readonly values: readonly unknown[] }
  | { readonly column: string; readonly op: 'is null' | 'is not null' };
/** What a query wants from a table made with `defineTable`. */
export interface TableScanRequest {
  /** Names of the columns the query uses. Rows may have more; those are ignored. */
  readonly columns: readonly string[];
  /** Conditions that all rows of the result meet. Use them to read less, or ignore them: the engine checks every row again. */
  readonly where: readonly Condition[];
  /** Enough rows, or null if all are needed. It is only set when no condition remains to be checked. */
  readonly limit: number | null;
  /** Aborted when nobody wants the rows any more: the query was aborted, failed or has all it needs. */
  readonly signal: AbortSignal;
}
/** Rows of a table, one by one or many at a time. */
export type TableRows<T> = AsyncIterable<T | readonly T[] | RecordBatch> | Iterable<T | readonly T[] | RecordBatch>;
/** A table whose rows are made by code. */
export interface TableDefinition<S extends SchemaLike> {
  readonly schema: S;
  /** Makes the rows, every time a query reads the table. An async generator is stopped when the query needs no more. */
  readonly scan: (request: TableScanRequest) => TableRows<Partial<InputRow<S>>>;
  /**
   * The rows may never end. Queries that would wait for the last one, such as a sort, are then an error. Filters and joins pass
   * rows on at once, where they otherwise gather some thousand first.
   */
  readonly unbounded?: boolean | undefined;
}
/** A table whose rows are of type `T`. */
export interface Table<T extends object = Row> extends TableProvider { readonly rowType?: Typed<T> }

const OPS = new Set(['=', '!=', '<', '<=', '>', '>=']);
const FLIP: Record<string, '=' | '!=' | '<' | '<=' | '>' | '>='> = { '=': '=', '!=': '!=', '<': '>', '<=': '>=', '>': '<', '>=': '<=' };
const constant = (e: Node): { readonly value: unknown } | null => (e.kind === 'literal' && e.value.value !== null ? { value: vectorValues(e.value.toVector(1))[0] } : null);
/** A filter as a condition, or null if it is not that simple. */
function condition(e: Node): Condition | null {
  try {
    if (e.kind === 'binary' && OPS.has(e.op)) {
      const { left: l, right: r } = e, op = e.op as keyof typeof FLIP;
      if (l.kind === 'column') { const c = constant(r); return c && { column: l.name, op: FLIP[FLIP[op]!]!, value: c.value }; }
      if (r.kind === 'column') { const c = constant(l); return c && { column: r.name, op: FLIP[op]!, value: c.value }; }
    }
    if (e.kind === 'inList' && e.expr.kind === 'column') { const values = e.list.map(constant); return values.includes(null) ? null : { column: e.expr.name, op: e.negated ? 'not in' : 'in', values: values.map((v) => v!.value) }; }
    if (e.kind === 'unary' && (e.op === 'isNull' || e.op === 'isNotNull') && e.expr.kind === 'column') return { column: e.expr.name, op: e.op === 'isNull' ? 'is null' : 'is not null' };
  } catch (x) { if (!(x instanceof DataFusionError)) throw x; }
  return null;
}
const isAsync = <T>(x: AsyncIterable<T> | Iterable<T>): x is AsyncIterable<T> => Symbol.asyncIterator in x;

class DefinedTable implements TableProvider {
  readonly schema: Schema;
  private readonly rows: TableDefinition<SchemaLike>;
  constructor(d: TableDefinition<SchemaLike>) { this.schema = toSchema(d.schema); this.rows = d; }
  supportsFilters(filters: readonly Node[]): FilterSupport[] { return filters.map((f) => (condition(f) === null ? 'unsupported' : 'inexact')); }
  scan(_: SessionState, { projection, filters, limit }: ScanRequest): Promise<ExecutionPlan> {
    const out = projection === null ? this.schema : this.schema.project(projection), { scan, unbounded = false } = this.rows;
    const request = { columns: out.names(), where: filters.flatMap((f) => condition(f) ?? []), limit };
    const stream: PartitionStream = { schema: out, open: (ctx) => batches(out, ctx, (signal) => scan({ ...request, signal })) };
    return Promise.resolve(new StreamingTableExec(out, [stream], { infinite: unbounded, fetch: limit }));
  }
}
/** How long rows wait for others to make a batch with, in milliseconds. */
const PATIENCE = 5;
/** Gathers rows into batches: full ones if rows come quickly, and otherwise what there is, so that no row waits for the next page of a slow source. */
async function* batches(schema: Schema, ctx: TaskContext, scan: (signal: AbortSignal) => TableRows<object>): AsyncGenerator<RecordBatch, void, undefined> {
  let held: object[] = [], done = false;
  const flush = (): RecordBatch[] => { const all = held; held = []; return all.length === 0 ? [] : rowsToBatches(all, schema).batches; };
  const add = function* (x: object | readonly object[] | RecordBatch): Generator<RecordBatch, void, undefined> {
    if (x instanceof RecordBatch) {
      yield* flush();
      x.checked();
      yield schema.fields.length === x.schema.fields.length && schema.equals(x.schema) ? x : x.project(schema.fields.map((f) => { const i = x.schema.indexOf(f.name); if (i < 0) throw execErr(`A batch of the table lacks the column ${JSON.stringify(f.name)}`); return i; })).withSchema(schema).checked();
      return;
    }
    if (Array.isArray(x)) for (const r of x as readonly object[]) held.push(r); else held.push(x);
    if (held.length >= ctx.batchSize) yield* flush();
  };
  // The source learns when nobody wants its rows any more, also while it waits for the next ones.
  const stop = new AbortController();
  ctx.atEnd(() => { if (!done) stop.abort(); });
  const signal = ctx.signal === null ? stop.signal : AbortSignal.any([ctx.signal, stop.signal]), rows = scan(signal);
  if (!isAsync(rows)) { for (const x of rows) yield* add(x); yield* flush(); done = true; return; }
  const it = rows[Symbol.asyncIterator]();
  let timer: NodeJS.Timeout | undefined, late: Promise<null> | null = null, waiting = false, giveUp: ((why: Error) => void) | null = null;
  // Not every source listens to the signal. The query does not wait for those that do not.
  const abandon = (): void => { giveUp?.(signal.reason as Error); };
  signal.addEventListener('abort', abandon, { once: true });
  try {
    for (;;) {
      signal.throwIfAborted();
      const next = it.next();
      waiting = true;
      if (held.length > 0) {
        late ??= new Promise((resolve) => { timer = setTimeout(resolve, PATIENCE, null); });
        if (await Promise.race([next, late]) === null) yield* flush();
      }
      if (held.length === 0) { clearTimeout(timer); late = null; }
      const r = await new Promise<Awaited<typeof next>>((resolve, reject) => { giveUp = reject; next.then(resolve, reject); if (signal.aborted) abandon(); });
      waiting = false;
      if (r.done === true) { done = true; break; }
      yield* add(r.value);
    }
    yield* flush();
  } finally {
    clearTimeout(timer);
    signal.removeEventListener('abort', abandon);
    if (!done) {
      if (waiting) stop.abort();
      const end = it.return?.();
      if (waiting) void end?.catch(() => undefined); else await end;
    }
  }
}
/**
 * A table whose rows come from a function, such as pages of a web service.
 *
 * ```ts
 * const tickets = defineTable({
 *   schema: { id: DataType.Int64, status: DataType.Utf8 },
 *   async *scan({ signal }) { for (let page = 1; ; page++) { const rows = await fetchPage(page, signal); if (rows.length === 0) return; yield rows; } },
 * });
 * await ctx.fromTable(tickets).filter((t) => t.status.eq('open')).count();
 * ctx.register('tickets', tickets); // then in SQL: SELECT * FROM tickets
 * ```
 */
export const defineTable = <const S extends SchemaLike>(definition: TableDefinition<S>): Table<RowOf<S>> => new DefinedTable(definition as unknown as TableDefinition<SchemaLike>);
