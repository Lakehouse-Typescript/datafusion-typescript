// Ported from Apache DataFusion's physical-plan/async_func.rs (Apache-2.0).
/* Functions whose results have to be awaited, such as calls to a service. */
import { RecordBatch } from '../arrow/batch.ts';
import { Field, Schema } from '../arrow/datatype.ts';
import { toVector } from '../arrow/vector.ts';
import { AsyncCall, Column, type PhysicalExpr, type ScalarCall, mapUp, walk } from '../physical/expr.ts';
import { projectPartitioning } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, PlanProperties, type TaskContext } from '../physical/plan.ts';
import { ProjectionMapping } from '../physical/projection.ts';
import { Coalescer } from './batches.ts';
import { queryOver } from './spill.ts';

/** Appends one column per call to its input. */
export class AsyncFuncExec extends ExecutionPlan {
  readonly name = 'AsyncFuncExec';
  readonly calls: readonly AsyncCall[];
  readonly input: ExecutionPlan;
  private readonly out: Schema;
  constructor(calls: readonly AsyncCall[], input: ExecutionPlan) {
    super();
    this.calls = calls;
    this.input = input;
    this.out = new Schema([...input.schema.fields, ...calls.map((c) => { const f = c.field(input.schema); return new Field(c.name, f.type, f.nullable, f.metadata); })]);
  }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new AsyncFuncExec(this.calls, c[0]!); }
  protected computeProperties(): PlanProperties {
    const { equivalence, partitioning, properties: p, schema } = this.input;
    const all = [...schema.fields.map((f, i) => ({ expr: new Column(f.name, i) as PhysicalExpr, name: f.name })), ...this.calls.map((c) => ({ expr: c.call as PhysicalExpr, name: c.name }))];
    return new PlanProperties(equivalence.project(ProjectionMapping.of(all, schema), this.out), projectPartitioning(partitioning, ProjectionMapping.of(all, schema), equivalence), { emission: p.emission, boundedness: p.boundedness });
  }
  display(format: DisplayFormat): string { const e = this.calls.join(', '); return format === 'tree' ? `format=async_expr\nasync_expr=${e}\n` : `AsyncFuncExec: async_expr=[${e}]`; }
  override expressions(): readonly PhysicalExpr[] { return this.calls; }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { input, calls, out } = this, ready = new Coalescer(input.schema, ctx.batchSize);
    const stop = new AbortController(), signal = ctx.signal === null ? stop.signal : AbortSignal.any([ctx.signal, stop.signal]);
    let working = false;
    ctx.atEnd(() => { if (working) stop.abort(queryOver()); });
    const compute = async (b: RecordBatch): Promise<RecordBatch> => {
      const extra = [];
      working = true;
      for (const c of calls) extra.push(toVector(await c.call.evaluateAsync(b, signal), b.numRows));
      working = false;
      return new RecordBatch(out, [...b.columns, ...extra], b.numRows);
    };
    for await (const b of input.execute(partition, ctx)) { ready.push(b); if (input.isUnbounded) ready.finish(); for (let r = ready.take(); r !== null; r = ready.take()) yield await compute(r); }
    ready.finish();
    for (let r = ready.take(); r !== null; r = ready.take()) yield await compute(r);
  }
}
/** Moves async calls out of expressions into an operator below, and refers to its columns instead. Null if there are none. */
export function extractAsync(exprs: readonly PhysicalExpr[], input: ExecutionPlan, before: readonly AsyncCall[] = []): { readonly exprs: readonly PhysicalExpr[]; readonly calls: readonly AsyncCall[] } | null {
  const calls = [...before], at = new Map(before.map((c, i) => [c.call.key, i])), width = input.schema.fields.length;
  for (const e of exprs) walk(e, (x) => { if (x.kind === 'call' && x.func.invokeAsync !== undefined && !at.has(x.key)) { at.set(x.key, calls.length); calls.push(new AsyncCall(`__async_fn_${calls.length}`, x as ScalarCall)); } });
  if (calls.length === before.length && before.length === 0) return null;
  return { exprs: exprs.map((e) => mapUp(e, (x) => { const i = x.kind === 'call' ? at.get(x.key) : undefined; return i === undefined ? x : new Column(calls[i]!.name, width + i); })), calls };
}
