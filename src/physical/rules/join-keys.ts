// Ported from Apache DataFusion's physical-optimizer/ensure_requirements/enforce_distribution.rs (Apache-2.0).
/* Puts join keys and group keys into the order in which inputs are partitioned already, so that no repartitioning is needed. */
import { AggregateExec } from '../../exec/aggregate.ts';
import { CrossJoinExec } from '../../exec/join-cross.ts';
import { HashJoinExec } from '../../exec/join-hash.ts';
import type { JoinOn } from '../../exec/join-utils.ts';
import { CoalescePartitionsExec, RepartitionExec } from '../../exec/partition.ts';
import { ProjectionExec } from '../../exec/project.ts';
import { SortMergeJoinExec } from '../../exec/join-merge.ts';
import { WindowAggExec } from '../../exec/window.ts';
import type { EquivalenceProperties } from '../equivalence.ts';
import { Column, type PhysicalExpr, PhysicalSortKey } from '../expr.ts';
import type { SortOptions } from '../order.ts';
import type { Partitioning } from '../partitioning.ts';
import type { ExecutionPlan } from '../plan.ts';
import type { ProjectionExpr } from '../projection.ts';
import { PlanNode } from './tree.ts';

type Keys = readonly PhysicalExpr[];
export const sameKeys = (a: Keys, b: Keys): boolean => a.length === b.length && a.every((e, i) => e.equals(b[i]!));

/** Where each wanted key is among the current ones, or null if one is missing. */
function positionsOf(current: Keys, wanted: Keys): number[] | null {
  if (current.length === 0 || wanted.length === 0) return null;
  const used = new Set<number>(), out: number[] = [];
  for (const w of wanted) {
    const i = current.findIndex((c, k) => !used.has(k) && c.equals(w));
    if (i < 0) return null;
    used.add(i);
    out.push(i);
  }
  return out;
}
/** The order of join pairs that matches the wanted keys. `[]`: they match already. Null: they cannot. */
function reorder(on: JoinOn, wanted: Keys, eq: EquivalenceProperties): number[] | null {
  const left = on.map((p) => p[0]), right = on.map((p) => p[1]), { group } = eq;
  if (on.length !== wanted.length) return null;
  if (sameKeys(wanted, left) || sameKeys(wanted, right)) return [];
  const n = (es: Keys): PhysicalExpr[] => (group.isEmpty ? [] : es.map((e) => group.normalize(e)));
  const w = n(wanted), l = n(left), r = n(right);
  if (!group.isEmpty && (sameKeys(w, l) || sameKeys(w, r))) return [];
  return positionsOf(left, wanted) ?? positionsOf(right, wanted) ?? positionsOf(l, w) ?? positionsOf(r, w);
}
const pickAll = <T>(xs: readonly T[], at: readonly number[]): T[] => at.map((i) => xs[i]!);

/** Follows the partitioning of the join's inputs. */
export function reorderToInputs(p: ExecutionPlan): ExecutionPlan {
  if (!(p instanceof SortMergeJoinExec || (p instanceof HashJoinExec && p.mode === 'Partitioned'))) return p;
  const { left, right, on } = p;
  const by = (x: ExecutionPlan): number[] | null => (x.partitioning.kind === 'hash' ? reorder(on, x.partitioning.exprs, x.equivalence) : null);
  const at = by(left) ?? by(right);
  return at === null || at.length === 0 ? p : p instanceof HashJoinExec ? p.with({ on: pickAll(on, at) }) : p.with({ on: pickAll(on, at), sortOptions: pickAll(p.sortOptions, at) });
}

function rangePositions(input: ExecutionPlan, keys: Keys): number[] | null {
  const p: Partitioning = input.partitioning;
  if (p.kind !== 'range' || p.count <= 1 || keys.length !== p.ordering.length) return null;
  const wanted = p.ordering.map((k) => k.expr), { group } = input.equivalence;
  return positionsOf(keys, wanted) ?? (group.isEmpty ? null : positionsOf(keys.map((e) => group.normalize(e)), wanted.map((e) => group.normalize(e))));
}
function needsEndlessSort(input: ExecutionPlan, keys: Keys, options: readonly SortOptions[]): boolean {
  if (!input.isUnbounded) return false;
  let eq = input.equivalence;
  if (input.partitioning.count > 1) { eq = eq.clone(); eq.clearPerPartitionConstants(); }
  return !eq.satisfies(keys.map((e, i) => new PhysicalSortKey(e, options[i]!.descending, options[i]!.nullsFirst)));
}
/** Follows inputs that are split into ranges. */
export function reorderToRanges(p: ExecutionPlan): ExecutionPlan {
  if (!(p instanceof SortMergeJoinExec || (p instanceof HashJoinExec && p.mode === 'Partitioned'))) return p;
  const { left, right, on } = p, at = rangePositions(left, on.map((x) => x[0])) ?? rangePositions(right, on.map((x) => x[1]));
  if (at === null || at.every((x, i) => x === i)) return p;
  const next = pickAll(on, at);
  if (p instanceof HashJoinExec) return p.with({ on: next });
  const sortOptions = pickAll(p.sortOptions, at);
  return needsEndlessSort(left, next.map((x) => x[0]), sortOptions) || needsEndlessSort(right, next.map((x) => x[1]), sortOptions) ? p : p.with({ on: next, sortOptions });
}

/** The keys as columns of a join's right input, or none if one is not from there. */
function shiftRight(keys: Keys, left: number): Keys {
  const out = keys.flatMap((k) => (k.kind === 'column' && k.index >= left ? [new Column(k.name, k.index - left)] : []));
  return out.length === keys.length ? out : [];
}
function beforeProjection(keys: Keys, exprs: readonly ProjectionExpr[]): PhysicalExpr[] {
  return keys.flatMap((k) => { const e = k.kind === 'column' ? exprs.findLast((x) => x.expr.kind === 'column' && x.name === k.name)?.expr : undefined; return e === undefined ? [] : [e]; });
}
/** Notes on each operator the keys by which something above wants rows partitioned, and orders join and group keys accordingly. */
export function reorderTopDown(n: PlanNode<Keys>): PlanNode<Keys> {
  const p = n.plan, wanted = n.data;
  if (p instanceof SortMergeJoinExec || (p instanceof HashJoinExec && p.mode === 'Partitioned')) {
    const at = reorder(p.on, wanted, p.equivalence), on = at === null || at.length === 0 ? p.on : pickAll(p.on, at);
    if (at !== null && at.length > 0) n.plan = p instanceof HashJoinExec ? p.with({ on }) : p.with({ on, sortOptions: pickAll(p.sortOptions, at) });
    n.children[0]!.data = on.map((x) => x[0]);
    n.children[1]!.data = on.map((x) => x[1]);
    return n;
  }
  if (p instanceof HashJoinExec) {
    if (p.mode === 'Auto') n.data = [];
    else n.children[1]!.data = p.type === 'Inner' || p.type === 'Right' ? shiftRight(wanted, p.left.schema.fields.length) : p.type === 'RightSemi' || p.type === 'RightAnti' || p.type === 'RightMark' ? wanted : [];
    return n;
  }
  if (p instanceof CrossJoinExec) { n.children[1]!.data = shiftRight(wanted, p.left.schema.fields.length); return n; }
  if (p instanceof AggregateExec) {
    if (wanted.length === 0) return n;
    if (p.mode === 'FinalPartitioned') return reorderGroups(n, p);
    n.data = [];
    return n;
  }
  if (p instanceof ProjectionExec) {
    const below = beforeProjection(wanted, p.exprs);
    if (below.length === wanted.length) n.children[0]!.data = below;
    else n.data = [];
    return n;
  }
  if (p instanceof RepartitionExec || p instanceof CoalescePartitionsExec || p instanceof WindowAggExec) { n.data = []; return n; }
  if (wanted.length > 0) for (const c of n.children) c.data = wanted;
  return n;
}
function reorderGroups(n: PlanNode<Keys>, p: AggregateExec): PlanNode<Keys> {
  const wanted = n.data, names = p.groupBy.exprs.map((g) => g.name), out = names.map((name, i) => new Column(name, i));
  const partial = p.input, at = wanted.length === out.length && p.groupBy.nulls.length === 0 && !sameKeys(out, wanted) ? positionsOf(out, wanted) : null;
  if (at === null || !(partial instanceof AggregateExec) || partial.mode !== 'Partial') return n;
  const below = partial.withGroups(pickAll(partial.groupBy.exprs, at), partial.input);
  const above = p.withGroups(at.map((from, i) => ({ expr: new Column(partial.groupBy.exprs[from]!.name, i), name: partial.groupBy.exprs[from]!.name })), below);
  const fields = above.schema.fields;
  const exprs = fields.map((_, i): ProjectionExpr => { const name = i < names.length ? names[i]! : fields[i]!.name; return { expr: new Column(name, i < names.length ? fields.findIndex((f) => f.name === name) : i), name }; });
  const node = new PlanNode<Keys>(above, [], [new PlanNode<Keys>(below, [], n.children[0]!.children)]);
  return new PlanNode<Keys>(new ProjectionExec(exprs, above), [], [node]);
}
