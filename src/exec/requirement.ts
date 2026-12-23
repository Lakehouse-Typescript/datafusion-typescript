// Ported from Apache DataFusion's physical-optimizer/output_requirements.rs (Apache-2.0).
/* A note at the top of a plan while it is optimized: the order and partitioning that the query asked for. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { OrderingRequirements, Requirement, SortRequirement } from '../physical/equivalence.ts';
import type { PhysicalExpr } from '../physical/expr.ts';
import { type Distribution, type InputDistributions, distributionText } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, type PlanProperties } from '../physical/plan.ts';
import { throughProjection } from '../physical/projection.ts';
import type { Statistics, StatisticsOf } from '../physical/statistics.ts';
import { internalErr } from '../util/errors.ts';
import { type ProjectionExec, projectionOver } from './project.ts';

export class OutputRequirementExec extends ExecutionPlan {
  readonly name = 'OutputRequirementExec';
  readonly input: ExecutionPlan;
  readonly order: OrderingRequirements | null;
  readonly distribution: Distribution;
  override readonly fetch: number | null;
  constructor(input: ExecutionPlan, order: OrderingRequirements | null, distribution: Distribution, fetch: number | null) { super(); this.input = input; this.order = order; this.distribution = distribution; this.fetch = fetch; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new OutputRequirementExec(c[0]!, this.order, this.distribution, this.fetch); }
  protected computeProperties(): PlanProperties { const { properties: p } = this.input; return p.with({ boundedness: this.fetch === null ? p.boundedness : 'bounded', eager: false, cooperative: false }); }
  display(format: DisplayFormat): string {
    if (format === 'tree') return '';
    const keys = this.order === null ? [] : this.order.alternatives[0]!.map((k) => `(${k.expr}, ${k.options === null ? 'unspecified' : k.options.descending ? 'desc' : 'asc'})`);
    return `OutputRequirementExec: order_by=[${keys.join(', ')}], dist_by=${distributionText(this.distribution)}`;
  }
  override inputDistribution(): InputDistributions { return { each: [this.distribution] }; }
  override inputOrdering(): readonly (OrderingRequirements | null)[] { return [this.order]; }
  override maintainsOrder(): readonly boolean[] { return [true]; }
  override benefitsFromPartitioning(): readonly boolean[] { return [false]; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics { return of(this.input, partition); }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null {
    if (p.exprs.length >= p.input.schema.fields.length) return null;
    const move = (e: PhysicalExpr): PhysicalExpr | null => throughProjection(e, p.exprs, false);
    let order = this.order, distribution = this.distribution;
    if (order !== null) {
      const alternatives: Requirement[] = [];
      for (const r of order.alternatives) {
        const keys: SortRequirement[] = [];
        for (const k of r) { const expr = move(k.expr); if (expr === null) return null; keys.push({ expr, options: k.options }); }
        alternatives.push(keys);
      }
      order = { alternatives, soft: order.soft };
    }
    if (typeof distribution === 'object') {
      const keys = distribution.keys.map(move);
      if (keys.includes(null)) return null;
      distribution = { keys: keys as PhysicalExpr[] };
    }
    return new OutputRequirementExec(projectionOver(p, this.input), order, distribution, this.fetch);
  }
  protected run(): AsyncGenerator<RecordBatch, void, undefined> { throw internalErr('OutputRequirementExec only exists while a plan is optimized'); }
}
