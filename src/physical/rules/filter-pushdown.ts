// Ported from Apache DataFusion's physical-optimizer/filter_pushdown.rs (Apache-2.0).
/* Moves filters towards the scans, which may skip data with them. */
import type { Config } from '../../session/config.ts';
import { internalErr } from '../../util/errors.ts';
import { type PhysicalExpr, isVolatile } from '../expr.ts';
import type { ExecutionPlan, FilterPhase, PushedFilter } from '../plan.ts';
import type { PhysicalRule } from './rule.ts';

function push(node: ExecutionPlan, parent: readonly PhysicalExpr[], config: Config, phase: FilterPhase): { readonly handled: readonly boolean[]; readonly plan: ExecutionPlan } {
  const kids = node.children, movable = parent.flatMap((f, i) => (isVolatile(f) ? [] : [i]));
  const wanted = node.filtersForChildren(phase, movable.map((i) => parent[i]!), config);
  if (wanted.length !== kids.length) throw internalErr(`Assertion failed: Filter pushdown expected parent filters count to match number of children for node ${node.name}`);
  const by = parent.map(() => kids.map(() => false)), own: PushedFilter[][] = [];
  const children = kids.map((child, c) => {
    const w = wanted[c]!;
    if (w.parent.length !== movable.length) throw internalErr(`Assertion failed: Filter pushdown expected ${node.name} to return one parent filter result per input filter for child ${c}`);
    const mine = w.own.flatMap((f, i) => (isVolatile(f) ? [] : [i])), theirs = w.parent.flatMap((f, i) => (f.supported ? [i] : []));
    const r = push(child, [...mine.map((i) => w.own[i]!), ...theirs.map((i) => w.parent[i]!.filter)], config, phase);
    const done = new Set(mine.filter((_, k) => r.handled[k]!));
    own.push(w.own.map((filter, i) => ({ filter, supported: done.has(i) })));
    theirs.forEach((i, k) => { by[movable[i]!]![c] = r.handled[mine.length + k]!; });
    return r.plan;
  });
  const now = node.rebuild(children);
  const a = now.acceptFilters(phase, { parent: parent.map((filter, i) => ({ filter, by: by[i]! })), own }, config);
  return { handled: a.handled, plan: a.plan ?? now };
}
export const filterPushdown: PhysicalRule = { name: 'FilterPushdown', optimize: (p, { config }) => push(p, [], config, 'pre').plan };
export const filterPushdownPost: PhysicalRule = { name: 'FilterPushdown(Post)', optimize: (p, { config }) => push(p, [], config, 'post').plan };
