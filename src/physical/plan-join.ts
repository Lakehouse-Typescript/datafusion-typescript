// Ported from Apache DataFusion's core/physical_planner.rs (Apache-2.0).
/* Chooses the operator for a join. */
import { Schema } from '../arrow/datatype.ts';
import type { Config } from '../session/config.ts';
import { projectWithAsync } from '../exec/async.ts';
import { AsOfJoinExec } from '../exec/join-asof.ts';
import { CrossJoinExec } from '../exec/join-cross.ts';
import { HashJoinExec } from '../exec/join-hash.ts';
import { SortMergeJoinExec } from '../exec/join-merge.ts';
import { NestedLoopJoinExec } from '../exec/join-nested.ts';
import { PiecewiseMergeJoinExec, type RangeOp } from '../exec/join-piecewise.ts';
import { type ColumnIndex, JoinFilter } from '../exec/join-utils.ts';
import { ProjectionExec } from '../exec/project.ts';
import { type ColumnExpr, type Expr, columnsOf, conjuncts, dedupe, exprKey, isVolatile, unalias } from '../logical/expr.ts';
import type { AsOfJoin, Join, JoinType } from '../logical/plan.ts';
import { DFSchema } from '../logical/schema.ts';
import { fieldOf } from '../logical/types.ts';
import { planErr } from '../util/errors.ts';
import { type ExprContext, planExpr } from './expr-planner.ts';
import { Column, type PhysicalExpr } from './expr.ts';
import type { ExecutionPlan } from './plan.ts';
import type { ProjectionExpr } from './projection.ts';

/** One input of a join: the plan, its columns with qualifiers, and what to join by. */
interface JoinInput { readonly plan: ExecutionPlan; readonly schema: DFSchema; readonly keys: readonly PhysicalExpr[]; readonly added: number }
const find = (s: DFSchema, c: ColumnExpr): number => { try { return s.tryIndexOf(c.relation, c.name); } catch { return -1; } };
const passOn = (s: Schema): ProjectionExpr[] => s.fields.map((f, i) => ({ expr: new Column(f.name, i), name: f.name }));

/** Computes keys that are more than a column below the join, once per row. */
function withKeys(plan: ExecutionPlan, s: DFSchema, keys: readonly Expr[], ctx: ExprContext): JoinInput {
  if (keys.every((k) => k.kind === 'column')) return { plan, schema: s, keys: keys.map((k) => planExpr(k, s, ctx)), added: 0 };
  // Casts have no name of their own.
  const named = keys.map((k) => (k.kind === 'cast' ? k.alias(k.toString()) : k)), added = dedupe(named.filter((k) => k.kind !== 'column'));
  const schema = new DFSchema([...s.fields, ...added.map((e) => ({ qualifier: null, field: fieldOf(e, s) }))], s.metadata);
  const exprs = [...passOn(plan.schema), ...added.map((e) => ({ expr: planExpr(e, s, ctx), name: e.outName }))];
  const below = projectWithAsync(exprs, plan, schema.toArrow());
  return { plan: below, schema, keys: named.map((k) => (k.kind === 'column' ? planExpr(k, s, ctx) : new Column(k.outName, s.length + added.findIndex((a) => exprKey(a) === exprKey(k))))), added: added.length };
}
function joinFilter(e: Expr, l: JoinInput, r: JoinInput, ctx: ExprContext): JoinFilter {
  const refs = columnsOf(e), used = (s: DFSchema): number[] => refs.map((c) => find(s, c)).filter((i) => i >= 0).sort((a, b) => a - b), li = used(l.schema), ri = used(r.schema);
  const metadata = { ...l.schema.metadata, ...r.schema.metadata };
  const both = new DFSchema([...li.map((i) => l.schema.fields[i]!), ...ri.map((i) => r.schema.fields[i]!)], metadata);
  const columns: ColumnIndex[] = [...li.map((index) => ({ side: 'left' as const, index })), ...ri.map((index) => ({ side: 'right' as const, index }))];
  return new JoinFilter(planExpr(e, both, ctx), columns, new Schema([...li.map((i) => l.plan.schema.fields[i]!), ...ri.map((i) => r.plan.schema.fields[i]!)], metadata));
}

const REVERSED: Record<RangeOp, RangeOp> = { '<': '>', '<=': '>=', '>': '<', '>=': '<=' };
const isRange = (op: string): op is RangeOp => op in REVERSED;
/** The comparison of a column on the left with one on the right, if the whole condition is that. */
function rangeCondition(e: Expr, l: DFSchema, r: DFSchema): { readonly left: Expr; readonly op: RangeOp; readonly right: Expr } | null {
  if (e.kind !== 'binary' || !isRange(e.op) || isVolatile(e)) { return null; }
  const reads = (x: Expr, s: DFSchema): boolean => columnsOf(x).some((c) => find(s, c) >= 0), side = (x: Expr): string => (reads(x, l) ? 'l' : '') + (reads(x, r) ? 'r' : '');
  const a = side(e.left), b = side(e.right);
  return a === 'l' && b === 'r' ? { left: e.left, op: e.op, right: e.right } : a === 'r' && b === 'l' ? { left: e.right, op: REVERSED[e.op], right: e.left } : null;
}

/** The operator for a logical join whose inputs are planned already. */
export function planJoin(join: Join, left: ExecutionPlan, right: ExecutionPlan, config: Config, ctx: ExprContext): ExecutionPlan {
  const l = withKeys(left, join.left.schema, join.on.map((p) => p[0]), ctx), r = withKeys(right, join.right.schema, join.on.map((p) => p[1]), ctx);
  const p = operator(join, l, r, config, ctx);
  if (l.added + r.added === 0) return p;
  // Take out the computed keys again.
  const { fields } = p.schema, n = join.left.schema.length, kept = (t: JoinType): number[] => (t === 'Inner' || t === 'Left' || t === 'Right' || t === 'Full' ? [...Array.from({ length: n }, (_, i) => i), ...Array.from({ length: join.right.schema.length }, (_, i) => n + l.added + i)] : [...Array.from({ length: join.schema.length - (t.endsWith('Mark') ? 1 : 0) }, (_, i) => i), ...(t.endsWith('Mark') ? [fields.length - 1] : [])]);
  return new ProjectionExec(kept(join.type).map((i) => ({ expr: new Column(fields[i]!.name, i), name: fields[i]!.name })), p, join.schema.toArrow());
}
function operator(join: Join, l: JoinInput, r: JoinInput, config: Config, ctx: ExprContext): ExecutionPlan {
  const { type, nullEqualsNull, nullAware, nullAwareKeys } = join, filter = join.filter === null ? null : joinFilter(join.filter, l, r, ctx), on = l.keys.map((k, i) => [k, r.keys[i]!] as const);
  const partitions = config.num('execution.target_partitions'), split = partitions > 1 && config.bool('optimizer.repartition_joins') && !nullAware;
  if (on.length > 0) {
    // Sort-merge filters are synchronous. Hash joins can await each batch of candidate pairs.
    if (split && !config.bool('optimizer.prefer_hash_join') && (filter === null || filter.evaluateAsync === null)) {
      return new SortMergeJoinExec(l.plan, r.plan, on, { filter, type, nullEqualsNull });
    }
    return new HashJoinExec(l.plan, r.plan, on, { filter, type, mode: split ? 'Auto' : 'CollectLeft', nullEqualsNull, nullAware, nullAwareKeys });
  }
  if (nullAware) throw planErr(`null_aware ${type} join requires equi-join keys, but the join has none`);
  if (filter === null && type === 'Inner') return new CrossJoinExec(l.plan, r.plan);
  const parts = join.filter === null ? [] : conjuncts(join.filter), range = parts.length === 1 && config.bool('optimizer.enable_piecewise_merge_join') ? rangeCondition(unalias(parts[0]!), l.schema, r.schema) : null;
  if (range === null || (filter !== null && filter.evaluateAsync !== null)) { return new NestedLoopJoinExec(l.plan, r.plan, filter, type); }
  return new PiecewiseMergeJoinExec(l.plan, r.plan, [planExpr(range.left, l.schema, ctx), planExpr(range.right, r.schema, ctx)], range.op, type, partitions);
}
export function planAsOfJoin(join: AsOfJoin, left: ExecutionPlan, right: ExecutionPlan, ctx: ExprContext): ExecutionPlan {
  const l = join.left.schema, r = join.right.schema, { match } = join;
  return new AsOfJoinExec(left, right, join.on.map(([a, b]) => [planExpr(a, l, ctx), planExpr(b, r, ctx)] as const), { left: planExpr(match.left, l, ctx), op: match.op, right: planExpr(match.right, r, ctx) });
}
