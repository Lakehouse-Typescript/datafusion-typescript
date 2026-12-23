/* Operators the optimizer does not know, for sort_pushdown.slt (sqllogictest/src/test_context/custom_sort_pushdown.rs). */
import { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D, Field, Schema } from '../../src/arrow/datatype.ts';
import { Scalar, Vector } from '../../src/arrow/vector.ts';
import type { ScanRequest, TableProvider } from '../../src/catalog/provider.ts';
import { FilterExec } from '../../src/exec/filter.ts';
import { GlobalLimitExec, LocalLimitExec } from '../../src/exec/limit.ts';
import { ProjectionExec } from '../../src/exec/project.ts';
import { SortExec } from '../../src/exec/sort.ts';
import { DataSourceExec, MemorySource } from '../../src/exec/source.ts';
import { Binary, Column, Literal, Negative, type PhysicalExpr, PhysicalSortKey } from '../../src/physical/expr.ts';
import { type DisplayFormat, ExecutionPlan, type PlanProperties, type TaskContext, transformUp } from '../../src/physical/plan.ts';
import { physicalRules } from '../../src/physical/optimizer.ts';
import { ensureRequirements } from '../../src/physical/rules/ensure-requirements.ts';
import type { PhysicalRule } from '../../src/physical/rules/rule.ts';
import type { SessionState } from '../../src/session/state.ts';

/** Passes on the inputs and properties of another operator, under a type of its own. */
class CustomExec extends ExecutionPlan {
  readonly name = 'CustomExec';
  readonly plan: ExecutionPlan;
  override readonly fetch: number | null;
  constructor(plan: ExecutionPlan) { super(); this.plan = plan; this.fetch = plan.fetch; }
  get children(): readonly ExecutionPlan[] { return this.plan.children; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new CustomExec(this.plan.withChildren(c)); }
  protected computeProperties(): PlanProperties { return this.plan.properties; }
  display(format: DisplayFormat): string { return `Custom${this.plan.display(format)}`; }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { return this.plan.execute(partition, ctx); }
  override maintainsOrder(): readonly boolean[] { return this.plan.maintainsOrder(); }
  override inputDistribution(): ReturnType<ExecutionPlan['inputDistribution']> { return this.plan.inputDistribution(); }
  override expressions(): readonly PhysicalExpr[] { return this.plan.expressions(); }
}
const provider = (plan: ExecutionPlan): TableProvider => ({
  schema: plan.schema, type: 'base',
  async scan(_: SessionState, { projection }: ScanRequest): Promise<ExecutionPlan> {
    const own = new CustomExec(plan), { fields } = plan.schema;
    return projection === null || (projection.length === fields.length && projection.every((c, i) => c === i)) ? own : new ProjectionExec(projection.map((i) => ({ expr: new Column(fields[i]!.name, i), name: fields[i]!.name })), own);
  },
});
/** Never makes room for other work by itself. */
class SelfishSource extends MemorySource { override readonly cooperative = false as true; }
const memory = (columns: Readonly<Record<string, readonly number[]>>, order: readonly PhysicalSortKey[] = []): DataSourceExec => {
  const s = new Schema(Object.keys(columns).map((n) => new Field(n, D.Int32))), vs = Object.values(columns);
  return new DataSourceExec(new SelfishSource([[new RecordBatch(s, vs.map((v) => Vector.from(D.Int32, v)), vs[0]!.length)]], s, { orderings: order.length === 0 ? [] : [order] }));
};
const up = (name: string, index: number): PhysicalSortKey => new PhysicalSortKey(new Column(name, index));

/** Puts a custom limit in place of a sort that the ordered test table makes needless. */
const customLimit: PhysicalRule = {
  name: 'CustomLimitRule',
  optimize: (plan) => transformUp(plan, (p) => {
    if (!(p instanceof SortExec) || p.fetch === null) return p;
    const { input } = p, source = input instanceof ProjectionExec ? input.input : input;
    return source instanceof CustomExec && source.plan instanceof DataSourceExec && input.partitioning.count === 1 && input.equivalence.satisfies(p.keys) ? new CustomExec(new LocalLimitExec(input, p.fetch)) : p;
  }),
};
export function sortTables(state: SessionState, add: (name: string, t: TableProvider) => void): void {
  const at = physicalRules.indexOf(ensureRequirements);
  state.physicalRules = [...physicalRules.slice(0, at), customLimit, ...physicalRules.slice(at)];
  const [a, b] = [new Column('a', 0), new Column('b', 1)];
  add('custom_negated_projection', provider(new ProjectionExec([{ expr: new Negative(a), name: 'a' }], memory({ a: [2, 1, 3] }))));
  add('custom_reordered_projection', provider(new ProjectionExec([{ expr: b, name: 'a' }, { expr: a, name: 'b' }], memory({ a: [2, 1, 3], b: [10, 30, 20] }))));
  add('custom_filtered_input', provider(new FilterExec(new Binary(new Column('x', 1), '!=', new Literal(new Scalar(D.Int32, 0))), memory({ t: [1, 2, 3], x: [0, 2, 4] }))));
  add('custom_ordered_input', provider(memory({ a: [1, 2, 3], b: [30, 20, 10] }, [up('a', 0)])));
  add('custom_projected_limit', provider(new FilterExec(new Literal(Scalar.bool(true)), new SortExec([up('a', 0), up('b', 2)], memory({ a: [1, 1], c: [10, 20], b: [2, 1] }), { fetch: 2 }), { projection: [0, 1], fetch: 1 })));
  add('custom_offset_limit', provider(new GlobalLimitExec(new SortExec([up('a', 0)], memory({ a: [2, 1, 3], b: [20, 30, 10] }), { fetch: 3 }), 1, 1)));
}
