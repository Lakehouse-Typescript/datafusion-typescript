// Ported from Apache DataFusion's functional_dependencies.rs (Apache-2.0).
import type { DFSchema, FunctionalDependency } from './schema.ts';
import type { JoinType } from './plan.ts';

export type Constraint = { readonly kind: 'primaryKey' | 'unique'; readonly columns: readonly number[] };
type Deps = readonly FunctionalDependency[];
const range = (n: number): number[] => Array.from({ length: n }, (_, i) => i);

export const depsFromConstraints = (cs: readonly Constraint[], n: number): Deps =>
  cs.map((c) => ({ source: c.columns, target: range(n), nullable: c.kind === 'unique', single: true }));
/** Whether the rule also holds for rows with nulls in the source columns. */
export const validAcrossNulls = (d: FunctionalDependency, s: DFSchema): boolean => d.nullsEqual === true || !d.nullable || d.source.every((i) => !s.field(i).nullable);

const remap = (xs: readonly number[], proj: readonly number[]): number[] => xs.map((x) => proj.indexOf(x)).filter((i) => i >= 0);
export function projectDeps(deps: Deps, proj: readonly number[], nOut: number): Deps {
  const out: FunctionalDependency[] = [];
  for (const d of deps) {
    const source = remap(d.source, proj);
    if (source.length === d.source.length) out.push({ ...d, source, target: d.single ? range(nOut) : remap(d.target, proj) });
  }
  return out;
}
export const extendTargets = (deps: Deps, n: number): Deps => deps.map((d) => (d.single ? { ...d, target: range(n) } : d));
export function joinDeps(l: Deps, r: Deps, t: JoinType, nLeft: number): Deps {
  const down = (ds: Deps): Deps => ds.filter((d) => !d.nullable).map((d) => ({ ...d, nullable: true, nullsEqual: true }));
  switch (t) {
    case 'Inner': case 'Left': case 'Right': {
      let right: Deps = r.map((d) => ({ ...d, source: d.source.map((i) => i + nLeft), target: d.target.map((i) => i + nLeft), single: false })), left: Deps = l.map((d) => ({ ...d, single: false }));
      if (t === 'Left') right = down(right); else if (t === 'Right') left = down(left);
      return [...left, ...right];
    }
    case 'LeftSemi': case 'LeftAnti': case 'LeftMark': return l;
    case 'RightSemi': case 'RightAnti': case 'RightMark': return r;
    case 'Full': return [];
  }
}
type Idx = readonly (number | null)[];
function targets(deps: Deps, groups: Idx): number[] | null {
  const out = new Set<number>();
  for (const d of deps) if (d.source.every((s) => groups.includes(s))) for (const t of d.target) out.add(t);
  return out.size === 0 ? null : [...out].sort((a, b) => a - b);
}
export function aggregateDeps(input: DFSchema, groups: Idx, out: DFSchema): Deps {
  const res: FunctionalDependency[] = [], target = range(out.length), deps = input.deps;
  if (deps.length > 0) {
    const existing = targets(deps, groups);
    for (const d of deps) {
      const source: number[] = [], inputs: number[] = [];
      groups.forEach((g, i) => { if (g !== null && d.source.includes(g) && !inputs.includes(g)) { source.push(i); inputs.push(g); } });
      const mine = targets(deps, inputs);
      const single = mine !== null && existing !== null && mine.length === existing.length && mine.every((x, i) => x === existing[i]) ? true : d.single;
      if (source.length === d.source.length) res.push({ source, target, nullable: d.nullable, single, nullsEqual: source.length === groups.length ? true : d.nullsEqual === true });
    }
  }
  if (groups.length > 0) {
    const n = groups.length;
    if (!res.some((d) => d.source.every((i) => i < n) && validAcrossNulls(d, out))) res.push({ source: range(n), target, nullable: range(n).some((i) => out.field(i).nullable), single: true, nullsEqual: true });
  }
  return res;
}
/** Columns fixed by the grouping columns, or null when none are known. */
export const determinedBy = (s: DFSchema, groups: Idx): number[] | null => (s.deps.length === 0 ? null : targets(s.deps.filter((d) => validAcrossNulls(d, s)), groups));
/** Positions in `groups` that are enough to form the same groups, or null when unknown. */
export function requiredGroupKeys(s: DFSchema, groups: Idx): number[] | null {
  if (groups.some((g) => g === null)) return null;
  let keys = (groups as number[]).slice().sort((a, b) => a - b);
  for (const d of s.deps) {
    if (d.source.every((x) => keys.includes(x)) && validAcrossNulls(d, s)) keys = [...new Set([...keys.filter((x) => !d.target.includes(x)), ...d.source])].sort((a, b) => a - b);
  }
  return keys.map((k) => groups.indexOf(k));
}
/** Positions of sort keys that still matter once earlier keys determine the others. */
export function requiredSortKeys(s: DFSchema, keys: Idx): number[] {
  const known = new Set<number>(), out: number[] = [];
  keys.forEach((k, i) => {
    if (k === null) { out.push(i); return; }
    if (s.deps.some((d) => d.target.includes(k) && d.source.every((x) => known.has(x)) && validAcrossNulls(d, s))) return;
    known.add(k);
    out.push(i);
  });
  return out;
}
