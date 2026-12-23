// Ported from Apache DataFusion's physical-optimizer/limit_pushdown.rs (Apache-2.0).
/* Moves limits to where they save the most work. */
import { EmptyExec, PlaceholderRowExec } from '../../exec/basic.ts';
import { ProjectionExec } from '../../exec/project.ts';
import type { ExecutionPlan } from '../plan.ts';
import type { StatisticsOf } from '../statistics.ts';
import { NO_BOUND, type RowBound, boundOver, inputRows, limitNode, placeBound } from './row-bound.ts';
import type { PhysicalRule } from './rule.ts';

/** Rows needed by what is above. `done`: something above already stops there, so this only saves work. */
interface Above { readonly bound: RowBound; readonly done: boolean }
const NOTHING: Above = { bound: NO_BOUND, done: true };
const open = (bound: RowBound): Above => (bound.skip === 0 && bound.fetch === null ? NOTHING : { bound, done: false });
const enforced = (fetch: number | null): Above => ({ bound: { skip: 0, fetch }, done: true });

type Step = { readonly limit: RowBound } | 'pass' | 'merge' | 'stop';
function stepOf(p: ExecutionPlan): Step {
  const b = p.limitBehavior;
  if (typeof b === 'object') return 'limit' in b ? b : 'stop';
  if (b === 'stops') return 'stop';
  return b === 'merge' || p.children.reduce((n, c) => n + c.partitioning.count, 0) > p.partitioning.count ? 'merge' : 'pass';
}
/** Whether the input certainly has no more rows than the limit allows. */
function needless(p: ExecutionPlan, b: RowBound, of: StatisticsOf): boolean {
  if (b.skip !== 0 || b.fetch === null || p.partitioning.count !== 1) return false;
  while (p instanceof ProjectionExec) p = p.input;
  if (p instanceof PlaceholderRowExec) return b.fetch >= 1;
  if (p instanceof EmptyExec) return true;
  const { rows } = of(p);
  return rows !== null && rows.exact && rows.value === 0;
}
function apply(p: ExecutionPlan, above: Above): readonly [ExecutionPlan, Above] {
  if (p.fetch !== null) { const b = boundOver(above.bound, { skip: 0, fetch: p.fetch }); above = b.skip > 0 ? { bound: b, done: false } : enforced(b.fetch); }
  const { bound, done } = above, step = stepOf(p);
  if (bound.fetch === null) return done ? [p, NOTHING] : [limitNode(p, bound), NOTHING];
  if (step === 'pass') return [p, above];
  const below = step === 'merge' ? enforced(inputRows(bound)) : NOTHING;
  return done ? [p.withFetch(bound.fetch) ?? p, below] : [placeBound(p, bound), below];
}
function push(p: ExecutionPlan, above: Above, of: StatisticsOf): ExecutionPlan {
  for (let s = stepOf(p); typeof s === 'object'; s = stepOf(p)) {
    const bound = boundOver(above.bound, s.limit);
    p = p.children[0]!;
    above = needless(p, bound, of) ? enforced(bound.fetch) : open(bound);
  }
  const [plan, below] = apply(p, above);
  return plan.rebuild(plan.children.map((c) => push(c, below, of)));
}
export const limitPushdown: PhysicalRule = { name: 'LimitPushdown', optimize: (p, { statistics }) => push(p, NOTHING, statistics) };
