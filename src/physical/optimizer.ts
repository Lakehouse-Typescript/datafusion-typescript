// Ported from Apache DataFusion's core/physical_planner.rs and physical-optimizer/{optimizer,sanity_checker}.rs (Apache-2.0).
/* The physical optimizer: its rules in order, and the checks on their work. */
import { type Field, type Schema, debugMeta, metaEquals, typeEquals } from '../arrow/datatype.ts';
import { AggregateExec } from '../exec/aggregate.ts';
import { describeCtes } from '../exec/cte.ts';
import { SymmetricHashJoinExec } from '../exec/join-symmetric.ts';
import type { Config } from '../session/config.ts';
import { DataFusionError, internalErr, planErr } from '../util/errors.ts';
import type { ExecutionPlan } from './plan.ts';
import { checkRequirements, requirementsHold } from './requirements.ts';
import { aggregateStatistics } from './rules/aggregate-statistics.ts';
import { combinePartialFinalAggregate } from './rules/combine-partial-final-agg.ts';
import { ensureCooperative } from './rules/cooperative.ts';
import { eliminateConstantJoin } from './rules/eliminate-constant-join.ts';
import { ensureRequirements } from './rules/ensure-requirements.ts';
import { filterPushdown, filterPushdownPost } from './rules/filter-pushdown.ts';
import { hashJoinBuffering } from './rules/hash-join-buffering.ts';
import { joinSelection } from './rules/join-selection.ts';
import { limitPushPastWindows } from './rules/limit-push-past-windows.ts';
import { limitPushdown } from './rules/limit-pushdown.ts';
import { limitedDistinctAggregation } from './rules/limited-distinct-aggregation.ts';
import { addOutputRequirements, removeOutputRequirements } from './rules/output-requirements.ts';
import { projectionPushdown } from './rules/projection-pushdown.ts';
import { pushdownSort } from './rules/pushdown-sort.ts';
import type { PhysicalContext, PhysicalRule } from './rules/rule.ts';
import { topKAggregation } from './rules/topk-aggregation.ts';
import { topKRepartition } from './rules/topk-repartition.ts';
import { optimizeAggregateOrder } from './rules/update-aggr-exprs.ts';
import { windowTopN } from './rules/window-topn.ts';

export const physicalRules: readonly PhysicalRule[] = [
  addOutputRequirements, aggregateStatistics, eliminateConstantJoin, joinSelection, limitedDistinctAggregation, filterPushdown, windowTopN, ensureRequirements,
  combinePartialFinalAggregate, optimizeAggregateOrder, projectionPushdown, removeOutputRequirements, topKAggregation, limitPushPastWindows, hashJoinBuffering, limitPushdown,
  topKRepartition, projectionPushdown, pushdownSort, ensureCooperative, filterPushdownPost,
];

const fieldText = (f: Field): string => `${f.name}: ${f.type.kind}${f.nullable ? '' : ' non-null'}`;
/** A rule may only find out that a column has no nulls; everything else about the result stays. */
function checkSchema(rule: string, before: Schema, after: Schema): void {
  if (before === after) return;
  const fail = (why: string): DataFusionError => internalErr(why).context(`PhysicalOptimizer rule '${rule}' failed. Schema mismatch.`);
  if (!metaEquals(before.metadata, after.metadata)) throw fail(`Schema metadata mismatch: Expected original metadata: ${debugMeta(before.metadata)}, got metadata: ${debugMeta(after.metadata)}`);
  if (before.fields.length !== after.fields.length) throw fail(`Schema field mismatch: Expected original field count: ${before.fields.length}, got field count: ${after.fields.length}`);
  before.fields.forEach((a, i) => {
    const b = after.fields[i]!;
    if (a.name !== b.name || !typeEquals(a.type, b.type) || !metaEquals(a.metadata, b.metadata) || (b.nullable && !a.nullable)) throw fail(`Schema field unallowed change: old field: ${fieldText(a)}, new field: ${fieldText(b)}`);
  });
}

const accepts = (p: ExecutionPlan, child: ExecutionPlan): boolean => p instanceof AggregateExec && p.keepsGroupsLocal(child, true);
/** Whether a plan can finish, and gets its input in the order and partitions it needs. */
function checkSanity(p: ExecutionPlan, config: Config): void {
  for (const c of p.children) checkSanity(c, config);
  if (p instanceof SymmetricHashJoinExec && !config.bool('optimizer.allow_symmetric_joins_without_pruning') && !p.canPrune) throw planErr("Join operation cannot operate on a non-prunable stream without enabling the 'allow_symmetric_joins_without_pruning' configuration flag");
  const { boundedness, emission } = p.properties;
  if (boundedness === 'unboundedMemory' || (boundedness === 'unbounded' && emission === 'final')) throw planErr(`Cannot execute pipeline breaking queries, operator: ${p.display('default')}`);
  checkRequirements(p, (c) => accepts(p, c));
}
const holds = (p: ExecutionPlan): boolean => requirementsHold(p, accepts);

export interface PhysicalObserver { (rule: string, plan: ExecutionPlan): void }
/** Runs all rules. An error is given the name of the rule it came from. */
export function optimizePhysical(plan: ExecutionPlan, ctx: PhysicalContext, observe?: PhysicalObserver, rules: readonly PhysicalRule[] = physicalRules): ExecutionPlan {
  const start = describeCtes(plan, ctx.statistics);
  const apply = (p: ExecutionPlan, r: PhysicalRule): ExecutionPlan => {
    let next: ExecutionPlan;
    try { next = r.optimize(p, ctx); } catch (e) { throw e instanceof DataFusionError ? e.context(r.name) : e; }
    checkSchema(r.name, p.schema, next.schema);
    return next;
  };
  let p = start;
  for (const r of rules) { p = apply(p, r); observe?.(r.name, p); }
  try { checkSanity(p, ctx.config); } catch (e) { throw e instanceof DataFusionError ? e.context(blame(p, start, rules, ctx)) : e; }
  return p;
}
/** Names the rule after which a plan stopped getting what its operators need. */
function blame(final: ExecutionPlan, start: ExecutionPlan, rules: readonly PhysicalRule[], ctx: PhysicalContext): string {
  const plain = 'SanityCheckPlan', enforced = rules.lastIndexOf(ensureRequirements);
  if (holds(final)) return plain;
  let held = enforced < 0 && holds(start), broken: PhysicalRule | null = null, p = start;
  for (const [i, r] of rules.entries()) {
    try { p = r.optimize(p, ctx); } catch { return plain; }
    if (i < enforced) continue;
    const now = holds(p);
    if (held && !now) broken = r;
    held = now;
  }
  if (broken !== null) return `${plain}: order and distribution requirements stopped holding after physical optimizer rule '${broken.name}'`;
  return enforced < 0 ? `${plain}: no physical optimizer rule produced a plan that satisfies the order and distribution requirements`
    : `${plain}: the plan produced by physical optimizer rule '${ensureRequirements.name}' does not satisfy the order and distribution requirements`;
}
