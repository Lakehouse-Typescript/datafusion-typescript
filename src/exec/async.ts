// Ported from Apache DataFusion's physical-plan/async_func.rs (Apache-2.0).
/* Functions whose results have to be awaited, such as calls to a service. */
import { RecordBatch } from '../arrow/batch.ts';
import { Field, Schema } from '../arrow/datatype.ts';
import { type Datum, toVector } from '../arrow/vector.ts';
import { AsyncCall, Column, type PhysicalExpr, isVolatile, mapUp, some } from '../physical/expr.ts';
import { projectPartitioning } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, PlanProperties, type TaskContext } from '../physical/plan.ts';
import { type ProjectionExpr, ProjectionMapping } from '../physical/projection.ts';
import { Coalescer } from './batches.ts';
import { ProjectionExec } from './project.ts';
import { queryOver } from './spill.ts';

function withCalls(schema: Schema, calls: readonly AsyncCall[]): Schema {
  return new Schema([...schema.fields, ...calls.map((c) => {
    const f = c.call.returnField;
    return new Field(c.name, f.type, f.nullable, f.metadata);
  })]);
}

/** Evaluates one batch at a time, including calls that depend on earlier results. */
function evaluator(calls: readonly AsyncCall[], out: Schema, ctx: TaskContext) {
  const stop = new AbortController(), signal = ctx.signal === null ? stop.signal : AbortSignal.any([ctx.signal, stop.signal]);
  let active = 0;
  ctx.atEnd(() => { if (active > 0) { stop.abort(queryOver()); } });
  return async (b: RecordBatch): Promise<RecordBatch> => {
    const columns = [...b.columns], result = new RecordBatch(out, columns, b.numRows);
    active++;
    try {
      for (const c of calls) { columns.push(toVector(await c.call.evaluateAsync(result, signal), b.numRows)); }
      return result;
    } finally { active--; }
  };
}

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
    this.out = withCalls(input.schema, calls);
  }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new AsyncFuncExec(this.calls, c[0]!); }
  protected computeProperties(): PlanProperties {
    const { equivalence, partitioning, properties: p, schema } = this.input;
    // Only the original columns come from the input. Later calls may read other appended columns.
    const mapping = ProjectionMapping.ofIndices(schema.fields.map((_, i) => i), schema);
    return new PlanProperties(equivalence.project(mapping, this.out), projectPartitioning(partitioning, mapping, equivalence), { emission: p.emission, boundedness: p.boundedness });
  }
  display(format: DisplayFormat): string { const e = this.calls.join(', '); return format === 'tree' ? `format=async_expr\nasync_expr=${e}\n` : `AsyncFuncExec: async_expr=[${e}]`; }
  override expressions(): readonly PhysicalExpr[] { return this.calls; }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { input, calls, out } = this, ready = new Coalescer(input.schema, ctx.batchSize);
    const compute = evaluator(calls, out, ctx);
    for await (const b of input.execute(partition, ctx)) { ready.push(b); if (input.isUnbounded) ready.finish(); for (let r = ready.take(); r !== null; r = ready.take()) yield await compute(r); }
    ready.finish();
    for (let r = ready.take(); r !== null; r = ready.take()) yield await compute(r);
  }
}
/** Moves async calls out of expressions into an operator below, and refers to its columns instead. Null if there are none. */
export function extractAsync(exprs: readonly PhysicalExpr[], input: Pick<ExecutionPlan, 'schema'>, before: readonly AsyncCall[] = []): { readonly exprs: readonly PhysicalExpr[]; readonly calls: readonly AsyncCall[] } | null {
  if (before.length === 0 && !exprs.some((e) => some(e, (x) => x.kind === 'call' && x.func.invokeAsync !== undefined))) { return null; }
  const calls = [...before], at = new Map(before.map((c, i) => [c.call.key, i])), width = input.schema.fields.length;
  const rewritten = exprs.map((e) => mapUp(e, (x) => {
    if (x.kind !== 'call' || x.func.invokeAsync === undefined) { return x; }
    let i = isVolatile(x) ? undefined : at.get(x.key);
    if (i === undefined) {
      i = calls.length;
      at.set(x.key, i);
      calls.push(new AsyncCall(`__async_fn_${i}`, x));
    }
    return new Column(calls[i]!.name, width + i);
  }));
  return { exprs: rewritten, calls };
}

/** Project expressions after computing any asynchronous calls they need. */
export function projectWithAsync(exprs: readonly ProjectionExpr[], input: ExecutionPlan, like: Schema | null = null): ProjectionExec {
  const later = extractAsync(exprs.map((e) => e.expr), input);
  if (later === null) { return new ProjectionExec(exprs, input, like); }
  const computed = new AsyncFuncExec(later.calls, input);
  return new ProjectionExec(exprs.map((e, i) => ({ expr: later.exprs[i]!, name: e.name })), computed, like);
}

/** A join must await its predicate on candidate pairs before it can emit unmatched rows. */
export function asyncPredicate(expr: PhysicalExpr, schema: Schema): ((batch: RecordBatch, ctx: TaskContext) => Promise<Datum>) | null {
  const later = extractAsync([expr], { schema });
  if (later === null) { return null; }
  const out = withCalls(schema, later.calls), tasks = new WeakMap<TaskContext, ReturnType<typeof evaluator>>();
  return async (batch, ctx) => {
    let compute = tasks.get(ctx);
    if (compute === undefined) {
      compute = evaluator(later.calls, out, ctx);
      tasks.set(ctx, compute);
    }
    return later.exprs[0]!.evaluate(await compute(batch));
  };
}
