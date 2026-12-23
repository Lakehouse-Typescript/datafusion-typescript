// Ported from Apache DataFusion's physical-plan/unnest.rs (Apache-2.0).
/* Turns lists into rows and structs into columns. */
import { RecordBatch } from '../arrow/batch.ts';
import { type Schema, isList, typeToString } from '../arrow/datatype.ts';
import type { Vector } from '../arrow/vector.ts';
import type { ListColumn, UnnestNulls } from '../logical/plan.ts';
import { execErr, internalErr } from '../util/errors.ts';
import { Column } from '../physical/expr.ts';
import { projectPartitioning } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, PlanProperties, type TaskContext } from '../physical/plan.ts';
import { ProjectionMapping } from '../physical/projection.ts';
import { splitBatch } from './batches.ts';

export interface UnnestColumns {
  /** Lists to unnest, each to its depth. A column can occur several times with different depths. */
  readonly lists: readonly Pick<ListColumn, 'index' | 'depth'>[];
  readonly structs: readonly number[];
  readonly nulls: UnnestNulls;
}
export class UnnestExec extends ExecutionPlan {
  readonly name = 'UnnestExec';
  readonly input: ExecutionPlan;
  readonly columns: UnnestColumns;
  private readonly out: Schema;
  constructor(input: ExecutionPlan, columns: UnnestColumns, schema: Schema) { super(); this.input = input; this.columns = columns; this.out = schema; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new UnnestExec(c[0]!, this.columns, this.out); }
  protected computeProperties(): PlanProperties {
    const { schema, properties: p, equivalence, partitioning } = this.input, { lists, structs } = this.columns, changed = new Set([...lists.map((l) => l.index), ...structs]);
    const m = new ProjectionMapping(schema.fields.flatMap((f, i) => {
      if (changed.has(i)) return [];
      const index = this.out.fields.findIndex((o) => o.name === f.name);
      if (index < 0) throw execErr(`Non-unnested column '${f.name}' must exist in output schema`);
      return [[new Column(f.name, i), [{ expr: new Column(f.name, index), index }]] as const];
    }));
    const eq = equivalence.project(m, this.out);
    eq.constraints = [];
    return new PlanProperties(eq, projectPartitioning(partitioning, m, eq), { emission: p.emission, boundedness: p.boundedness });
  }
  display(format: DisplayFormat): string { return format === 'tree' ? '' : 'UnnestExec'; }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { columns, out } = this, { lists } = columns, m = ctx.analyze ? ctx.metrics(this) : null, batches = m?.count('input_batches', partition, { category: 'rows' }), rows = m?.count('input_rows', partition, { category: 'rows' });
    const flat = lists.length > 0 && lists.every((l) => l.depth === 1);
    for await (const b of this.input.execute(partition, ctx)) {
      batches?.add(1);
      rows?.add(b.numRows);
      // Rows are taken so many at a time that the output stays near the batch size, however long the lists are.
      const lengths = flat ? longest(lists.map((l) => plainList(b.columns[l.index]!)), b.numRows, columns.nulls) : null;
      for (let at = 0; at < b.numRows;) {
        let n = b.numRows - at;
        if (lengths !== null) { let total = 0; for (let k = 0; k < n; k++) { if (k > 0 && total + lengths[at + k]! > ctx.batchSize) { n = k; break; } total += lengths[at + k]!; } }
        const r = unnest(b.slice(at, n), columns, out);
        at += n;
        if (r !== null) yield* splitBatch(r, ctx.batchSize);
        await ctx.breathe();
      }
    }
  }
}
function plainList(v: Vector): Vector { if (!isList(v.type)) throw execErr(`Invalid unnest datatype ${typeToString(v.type)}`); return v.plain(); }
/** Output rows for each input row: the length of its longest list. */
function longest(lists: readonly Vector[], n: number, nulls: UnnestNulls): Int32Array {
  const out = new Int32Array(n), ofNull = nulls === 'drop' ? 0 : 1, ofEmpty = nulls === 'expandEmpty' ? 1 : 0;
  for (const { offsets, validity } of lists) {
    for (let i = 0; i < n; i++) {
      const len = validity !== null && validity[i] === 0 ? ofNull : offsets![i + 1]! - offsets![i]! || ofEmpty;
      if (len > out[i]!) out[i] = len;
    }
  }
  return out;
}
/** The elements of a list column, padded with nulls to the given lengths. */
function elements({ offsets, validity, children }: Vector, lengths: Int32Array, total: number): Vector {
  const idx = new Int32Array(total);
  let at = 0, padded = false;
  for (let i = 0; i < lengths.length; i++) {
    const end = at + lengths[i]!;
    if (validity === null || validity[i] !== 0) for (let k = offsets![i]!; k < offsets![i + 1]!; k++) idx[at++] = k;
    if (at < end) { idx.fill(-1, at, end); at = end; padded = true; }
  }
  return children[0]!.take(idx, padded);
}
/** Null if no rows come out. */
function unnest(b: RecordBatch, { lists, structs, nulls }: UnnestColumns, out: Schema): RecordBatch | null {
  let columns: readonly Vector[] = b.columns, n = b.numRows;
  if (lists.length > 0) {
    // Deepest lists first. What has been unnested so far is repeated for the levels that remain.
    const done = new Map<(typeof lists)[number], Vector>();
    for (let depth = Math.max(...lists.map((l) => l.depth)); depth >= 1; depth--) {
      const open = lists.filter((l) => l.depth >= depth), sources = open.map((l) => plainList(l.depth === depth ? columns[l.index]! : done.get(l)!));
      const lengths = longest(sources, n, nulls), total = lengths.reduce((a, x) => a + x, 0);
      if (total === 0) return null;
      const from = new Int32Array(total);
      for (let i = 0, at = 0; i < n; i++) { from.fill(i, at, at + lengths[i]!); at += lengths[i]!; }
      open.forEach((l, k) => { done.set(l, elements(sources[k]!, lengths, total)); });
      columns = columns.map((c, i) => (lists.some((l) => l.index === i && l.depth >= depth) && !lists.some((l) => l.index === i && l.depth < depth) ? c : c.take(from)));
      n = total;
    }
    columns = columns.flatMap((c, i) => { const mine = lists.filter((l) => l.index === i); return mine.length === 0 ? [c] : mine.map((l) => done.get(l)!); });
  }
  if (structs.length > 0) {
    columns = columns.flatMap((c, i) => {
      if (!structs.includes(i)) return [c];
      if (c.type.kind !== 'Struct') throw internalErr(`expecting column ${i} from input plan to be a struct, got ${typeToString(c.type)}`);
      const s = c.plain(), { validity } = s;
      return s.children.map((x) => (validity === null ? x : x.withValidity(x.validity === null ? validity : x.validity.map((v, k) => v & validity[k]!))));
    });
  }
  return new RecordBatch(out, columns, n);
}
