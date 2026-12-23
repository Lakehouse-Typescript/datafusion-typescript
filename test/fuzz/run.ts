/* Runs a query here, in several ways, and compares the results with those of the real engine. */
import { MemTable } from '../../src/catalog/memory.ts';
import { TableRef } from '../../src/logical/schema.ts';
import { Config } from '../../src/session/config.ts';
import { Engine } from '../../src/session/engine.ts';
import { SessionState } from '../../src/session/state.ts';
import { DataFusionError } from '../../src/util/errors.ts';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { arrowSize, sizeExact, sizeKnown } from '../../src/arrow/size.ts';
import { Schema } from '../../src/arrow/datatype.ts';
import { type Vector, storageOf } from '../../src/arrow/vector.ts';
import { compareRows, compareSchemas, rowsOf } from './compare.ts';
import { type Answer, type Oracle, type Settings, type TableData, ipcBytes, readIpc } from './oracle.ts';

export const CONFIGS: readonly Settings[] = [
  { 'execution.target_partitions': 4 },
  { 'execution.target_partitions': 1 },
  { 'execution.target_partitions': 4, 'execution.batch_size': 7, 'optimizer.prefer_hash_join': false, 'optimizer.enable_window_topn': true, 'optimizer.prefer_existing_sort': true, 'optimizer.filter_null_join_keys': true },
  { 'execution.target_partitions': 2, 'execution.batch_size': 3, 'optimizer.enable_round_robin_repartition': false, 'optimizer.repartition_joins': false, 'optimizer.enable_dynamic_filter_pushdown': false, 'optimizer.enable_physical_uncorrelated_scalar_subquery': false, 'optimizer.enable_piecewise_merge_join': true, 'optimizer.enable_topk_aggregation': false, 'execution.coalesce_batches': false, 'optimizer.enable_unions_to_filter': true },
];
export class Ours {
  readonly engine: Engine;
  private ready: Promise<void> | null = null;
  private readonly setup: readonly string[];
  private readonly tables: readonly TableData[];
  /** The statements in `setup` run before the first query. */
  constructor(tables: readonly TableData[], cfg: Settings, setup: readonly string[] = []) {
    this.setup = setup; this.tables = tables;
    const config = new Config();
    for (const [k, v] of Object.entries(cfg)) config.set(`datafusion.${k}`, String(v));
    this.engine = new Engine(new SessionState(config));
    for (const t of tables) this.engine.state.schema(new TableRef(t.name)).register!(t.name, new MemTable(t.schema, t.partitions));
  }
  /** The real engine gets the rows packed, and which side of a join it keeps in memory depends on their size. */
  private async measure(): Promise<void> {
    for (const t of this.tables) for (const b of t.partitions.flat()) {
      const packed = (await readIpc(ipcBytes(t.schema, [b]))).batches[0]!.columns;
      sizeExact(packed);
      b.columns.forEach((c, i) => sizeKnown(c, arrowSize(packed[i]!)));
    }
  }
  private async prepare(): Promise<void> { await this.measure(); for (const s of this.setup) await this.engine.collect(await this.engine.sql(s)); }
  async query(sql: string, before: readonly string[] = [], after: readonly string[] = [], limit = 6_000): Promise<Answer> {
    const abort = new AbortController(), timer = setTimeout(() => abort.abort(), limit), { engine: e } = this;
    const late = new Promise<Answer>((r) => { setTimeout(() => r({ error: '!!timeout' }), limit + 2000).unref(); });
    const run = async (): Promise<Answer> => {
      try {
        await (this.ready ??= this.prepare());
        for (const s of before) await e.collect(await e.sql(s));
        const p = await e.sql(sql), schema = new Schema(p.schema.fields.map((f) => f.field)), x = await e.physical(p), batches: RecordBatch[] = [];
        for await (const b of e.stream(x, { signal: abort.signal })) { check(b); if (b.numRows > 0) batches.push(b); }
        return { schema, batches };
      } catch (x) { return { error: x instanceof DataFusionError ? x.message : (x as Error).name === 'AbortError' ? '!!timeout' : `!!crash: ${(x as Error).stack ?? String(x)}` }; } finally { for (const s of after) try { await e.collect(await e.sql(s)); } catch { /* It may not exist. */ } }
    };
    try { return await Promise.race([run(), late]); } finally { clearTimeout(timer); }
  }
}
function check(b: RecordBatch): void {
  for (const [i, c] of b.columns.entries()) { if (c.length !== b.numRows) throw new Error(`column ${i} has ${c.length} rows of ${b.numRows}`); checkWide(c, `column ${i}`); }
}
/** Doubles that stand for 64-bit integers and decimals must be whole numbers, under nulls too. */
function checkWide(v: Vector, where: string): void {
  if (storageOf(v.type) === 'wide' && v.codes === null && v.data instanceof Float64Array) {
    for (let i = 0; i < v.length; i++) if (!Number.isInteger(v.data[i])) throw new Error(`${where} has ${v.data[i]} as ${v.type.kind}${v.isNull(i) ? ' under a null' : ''}`);
  }
  for (const c of v.children) checkWide(c, where);
  if (v.dict !== null) checkWide(v.dict, where);
}
export interface Finding { kind: string; detail: string; cfg: number }
/** Where the real engine fails for lack of support for a combination of types, and ours gives the right rows. */
const UPSTREAM = /Internal error|Dictionary key bigger than the key type|likely caused by a bug|Empty iterator passed to ScalarValue::iter_to_array|Invalid string\/binary operation: \w+ N?I?LIKE|run_ends array should be strictly positive|CASE expression 'then' values had multiple data types|panicked with message/;
/** How an answer of ours differs from the real one, if at all. */
export function differ(ours: Answer, theirs: Answer, ordered: boolean, cfg: number): Finding | null {
  const f = (kind: string, detail: string): Finding => ({ kind, detail, cfg });
  if ('error' in ours && ours.error.startsWith('!!')) return 'error' in theirs && theirs.error.startsWith('!!') ? null : f(ours.error.startsWith('!!timeout') ? 'timeout' : 'crash', ours.error.slice(0, 700));
  if ('error' in theirs) {
    if (theirs.error.startsWith('!!')) return null;
    if (!('error' in ours)) return UPSTREAM.test(theirs.error) ? null : f('no-error', `theirs: ${theirs.error.slice(0, 400)}`);
    return null; // the text depends on which row fails first
  }
  if ('error' in ours) return f('error', ours.error.slice(0, 500));
  const s = compareSchemas(ours.schema, theirs.schema);
  if (s !== null) return f('schema', s);
  for (const b of ours.batches) { const x = compareSchemas(b.schema, theirs.batches[0]?.schema ?? ours.schema); if (x !== null) return f('batch-schema', x); }
  const v = compareRows(rowsOf(ours.batches), rowsOf(theirs.batches), ordered);
  if (v.kind !== 'same') return f(v.kind, v.detail);
  return null;
}
/** The findings of a query that the real engine does not have too when its settings or the order of its rows change. */
export async function examine(real: Oracle, ours: (c: Settings) => Ours, g: { sql: string; before: readonly string[]; after: readonly string[]; ordered: boolean; cfg: Settings }, only: readonly number[] = [0, 1, 2, 3], limit?: number): Promise<{ theirs: Answer; found: Finding[]; varies: boolean }> {
  const ask = async (c: Settings): Promise<Answer> => { const a = await real.query(g.sql, c, g.before); if (g.after.length > 0) await real.query(g.after[0]!, c); return a; };
  const theirs = await ask({ ...CONFIGS[0]!, ...g.cfg }), found: Finding[] = [];
  let varies = false;
  const size = 'error' in theirs ? 0 : theirs.batches.reduce((n, x) => n + x.numRows, 0);
  for (const i of only) {
    if (size > 50_000 && Number(CONFIGS[i]!['execution.batch_size'] ?? 1000) < 1000) continue; // tiny batches would take too long
    const c = { ...CONFIGS[i]!, ...g.cfg }, a = await ours(c).query(g.sql, g.before, g.after, limit), d = differ(a, theirs, g.ordered, i);
    if (d === null) continue;
    if (d.kind === 'crash' || d.kind === 'timeout') { found.push(d); continue; }
    const again = i === 0 ? d : differ(a, await ask(c), g.ordered, i);
    if (again === null) { varies = true; continue; }
    found.push(again);
  }
  if (found.some((f) => ['rows', 'float', 'error', 'no-error'].includes(f.kind))) {
    const b = await ask({ ...CONFIGS[0]!, ...g.cfg, shuffle: 1 });
    if ('error' in b !== 'error' in theirs || (!('error' in b) && differ(b, theirs, g.ordered, 0) !== null)) { varies = true; return { theirs, found: found.filter((f) => !['rows', 'float', 'error', 'no-error'].includes(f.kind)), varies }; }
  }
  return { theirs, found, varies };
}
