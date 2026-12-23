// Ported from Apache DataFusion's physical-expr/equivalence (Apache-2.0).
/* What a plan knows about its output: which expressions are equal, which are constant, and how rows are sorted. */
import { type Schema, typeEquals } from '../arrow/datatype.ts';
import { cast } from '../arrow/cast.ts';
import { Scalar } from '../arrow/vector.ts';
import type { Constraint } from '../logical/deps.ts';
import { scalarText } from '../logical/expr.ts';
import type { JoinType } from '../logical/plan.ts';
import { internalErr, planErr } from '../util/errors.ts';
import { Column, type PhysicalExpr, PhysicalSortKey, isVolatile, isVolatileNode, mapDown, reindex, scalarKey } from './expr.ts';
import { type ExprProperties, type SortOptions, ASC, anyValue, compatibleOptions, isOrdered, propertiesGiven, propertiesOf, refers, sameOptions, unknownProperties } from './order.ts';
import type { ProjectionMapping, ProjectionTarget } from './projection.ts';

/** A non-empty list of sort keys in which no expression appears twice. */
export type Ordering = readonly PhysicalSortKey[];
/** A sort key a plan asks of its input; null options accept either direction. */
export interface SortRequirement { readonly expr: PhysicalExpr; readonly options: SortOptions | null }
export type Requirement = readonly SortRequirement[];
/** Orderings of which any one will do. `soft` requirements are only wishes: an unsorted input also works. */
export interface OrderingRequirements { readonly alternatives: readonly Requirement[]; readonly soft: boolean }

function dedupeKeys<T extends { readonly expr: PhysicalExpr }>(keys: Iterable<T>): readonly T[] | null {
  const seen = new Set<string>(), out: T[] = [];
  for (const k of keys) if (!seen.has(k.expr.key)) { seen.add(k.expr.key); out.push(k); }
  return out.length === 0 ? null : out;
}
export const ordering: (keys: Iterable<PhysicalSortKey>) => Ordering | null = dedupeKeys;
export const requirement: (keys: Iterable<SortRequirement>) => Requirement | null = dedupeKeys;
export const requirementOf = (o: Ordering): Requirement => o.map((k) => ({ expr: k.expr, options: { descending: k.descending, nullsFirst: k.nullsFirst } }));
export const orderingOf = (r: Requirement): Ordering => ordering(r.map((k) => new PhysicalSortKey(k.expr, k.options?.descending ?? false, k.options?.nullsFirst ?? false)))!;
export const hardRequirement = (o: Ordering): OrderingRequirements => ({ alternatives: [requirementOf(o)], soft: false });
export const orderingEquals = (a: Ordering, b: Ordering): boolean => a.length === b.length && a.every((k, i) => k.equals(b[i]!));
export const orderingText = (o: Ordering): string => o.join(', ');
/** The end of a scan's line in EXPLAIN: the orders its rows come in. */
export function outputOrderText(list: readonly Ordering[]): string {
  const each = list.map((o) => `[${orderingText(o)}]`);
  return each.length === 0 ? '' : each.length === 1 ? `, output_ordering=${each[0]}` : `, output_orderings=[${each.join(', ')}]`;
}
export const requirementText = (r: Requirement): string => `[${r.map((k) => `${k.expr} ${k.options === null ? 'NA' : `${k.options.descending ? 'DESC' : 'ASC'}${k.options.nullsFirst ? '' : ' NULLS LAST'}`}`).join(', ')}]`;
/** Whether sorting by `a` backwards gives the order `b`. */
export const isReverse = (a: Ordering, b: Ordering): boolean => b.length <= a.length && b.every((k, i) => k.expr.equals(a[i]!.expr) && k.descending !== a[i]!.descending && k.nullsFirst !== a[i]!.nullsFirst);
const shift = (o: Ordering, by: number): Ordering => o.map((k) => k.withExpr(reindex(k.expr, (i) => i + by)));

/** A constant's value: the same in every partition (`uniform`, with the value if known), or one per partition. */
export type Constant = 'perPartition' | { readonly uniform: Scalar | null };
export interface ConstantExpr { readonly expr: PhysicalExpr; readonly constant: Constant }
const sameConstant = (a: Constant, b: Constant): boolean => (a === 'perPartition' || b === 'perPartition' ? a === b : a.uniform === null || b.uniform === null ? a.uniform === b.uniform : scalarKey(a.uniform) === scalarKey(b.uniform));
const constantText = (c: Constant): string => (c === 'perPartition' ? '(heterogeneous)' : c.uniform === null ? '(uniform: unknown)' : `(uniform: ${scalarText(c.uniform)})`);

export class EquivalenceClass {
  readonly exprs = new Map<string, PhysicalExpr>();
  constant: Constant | null = null;
  constructor(es: Iterable<PhysicalExpr> = []) { for (const e of es) this.push(e); }
  get first(): PhysicalExpr { return this.exprs.values().next().value!; }
  get isTrivial(): boolean { return this.exprs.size === 0 || (this.exprs.size === 1 && this.constant === null); }
  push(e: PhysicalExpr): void {
    if (e.kind === 'literal' && (this.constant === null || this.constant === 'perPartition')) this.constant = { uniform: e.value };
    if (!this.exprs.has(e.key)) this.exprs.set(e.key, e);
  }
  extend(o: EquivalenceClass): void {
    for (const [k, e] of o.exprs) if (!this.exprs.has(k)) this.exprs.set(k, e);
    if (o.constant !== null && (this.constant === null || this.constant === 'perPartition')) this.constant = o.constant;
  }
  clone(): EquivalenceClass { const c = new EquivalenceClass(this.exprs.values()); c.constant = this.constant; return c; }
  shifted(by: number): EquivalenceClass { const c = new EquivalenceClass([...this.exprs.values()].map((e) => reindex(e, (i) => i + by))); c.constant = this.constant; return c; }
  /** What still holds after an outer join filled in nulls. */
  padded(): EquivalenceClass { return new EquivalenceClass([...this.exprs.values()].filter((e) => e.kind === 'column')); }
  equals(o: EquivalenceClass): boolean {
    return this.exprs.size === o.exprs.size && [...this.exprs.keys()].every((k) => o.exprs.has(k)) && (this.constant === null || o.constant === null ? this.constant === o.constant : sameConstant(this.constant, o.constant));
  }
  toString(): string { return `{members: [${[...this.exprs.values()].join(', ')}]${this.constant === null ? '' : `, constant: ${constantText(this.constant)}`}}`; }
}
type Augmented = ReadonlyMap<string, { readonly targets: readonly ProjectionTarget[]; readonly cls: EquivalenceClass | null }>;

/** Sets of expressions with equal values. */
export class EquivalenceGroup {
  readonly classes: EquivalenceClass[];
  private readonly at = new Map<string, number>();
  constructor(classes: EquivalenceClass[] = []) {
    this.classes = classes;
    classes.forEach((c, i) => this.point(c, i));
    if (classes.length > 0) this.tidy();
  }
  clone(): EquivalenceGroup { return new EquivalenceGroup(this.classes.map((c) => c.clone())); }
  get isEmpty(): boolean { return this.classes.length === 0; }
  equals(o: EquivalenceGroup): boolean { return this.classes.length === o.classes.length && this.classes.every((c, i) => c.equals(o.classes[i]!)); }
  private point(c: EquivalenceClass, i: number): void { for (const k of c.exprs.keys()) this.at.set(k, i); }
  /** Takes a class out; the last one moves into its place. */
  private remove(i: number): EquivalenceClass {
    const c = this.classes[i]!, last = this.classes.pop()!;
    for (const k of c.exprs.keys()) this.at.delete(k);
    if (last !== c) { this.classes[i] = last; this.point(last, i); }
    return c;
  }
  private tidy(): void {
    for (let i = this.classes.length - 1; i >= 0; i--) if (this.classes[i]!.isTrivial) this.remove(i);
    this.bridge();
  }
  /** Merges classes that share a member. */
  private bridge(): void {
    for (let i = 0; i < this.classes.length; i++) {
      for (let j = this.classes.length - 1; j > i; j--) {
        const a = this.classes[i]!;
        if (![...this.classes[j]!.exprs.keys()].some((k) => a.exprs.has(k))) continue;
        const b = this.remove(j);
        this.point(b, i);
        a.extend(b);
        j = this.classes.length;
      }
      this.point(this.classes[i]!, i);
    }
  }
  classOf(e: PhysicalExpr): EquivalenceClass | null { const i = this.at.get(e.key); return i === undefined ? null : this.classes[i]!; }
  addConstant({ expr, constant }: ConstantExpr): void {
    const c = this.classOf(expr);
    if (c !== null) { if (c.constant === null || c.constant === 'perPartition') c.constant = constant; return; }
    if (constant !== 'perPartition' && constant.uniform !== null) {
      const i = this.classes.findIndex((x) => x.constant !== null && sameConstant(x.constant, constant));
      if (i >= 0) { this.at.set(expr.key, i); this.classes[i]!.push(expr); return; }
    }
    const n = new EquivalenceClass([expr]);
    n.constant ??= constant;
    this.point(n, this.classes.length);
    this.classes.push(n);
  }
  /** Forgets what is only constant within a partition. */
  clearPerPartition(): boolean {
    let changed = false;
    for (let i = 0; i < this.classes.length;) {
      const c = this.classes[i]!;
      if (c.constant === 'perPartition') {
        changed = true;
        if (c.exprs.size === 1) { this.remove(i); continue; }
        c.constant = null;
      }
      i++;
    }
    return changed;
  }
  addEqual(l: PhysicalExpr, r: PhysicalExpr): void {
    const a = this.at.get(l.key), b = this.at.get(r.key);
    if (a !== undefined && b !== undefined) {
      if (a === b) return;
      const [lo, hi] = a < b ? [a, b] : [b, a], c = this.remove(hi);
      this.point(c, lo);
      this.classes[lo]!.extend(c);
    } else if (a !== undefined) { this.at.set(r.key, a); this.classes[a]!.push(r); }
    else if (b !== undefined) { this.at.set(l.key, b); this.classes[b]!.push(l); }
    else { const c = new EquivalenceClass([l, r]); this.point(c, this.classes.length); this.classes.push(c); }
  }
  extend(o: EquivalenceGroup): void { for (const c of o.classes) this.classes.push(c.clone()); this.bridge(); }
  /** The expression with every part replaced by the first member of its class. */
  normalize(e: PhysicalExpr): PhysicalExpr { return this.isEmpty ? e : mapDown(e, (x) => this.classOf(x)?.first ?? null); }
  private isUniform(e: PhysicalExpr): boolean { const c = this.constantOf(e); return c !== null && c !== 'perPartition'; }
  normalizeKeys(o: Ordering): PhysicalSortKey[] { return o.map((k) => k.withExpr(this.normalize(k.expr))).filter((k) => !this.isUniform(k.expr)); }
  normalizeRequirement(r: Requirement): SortRequirement[] { return r.map((k) => ({ expr: this.normalize(k.expr), options: k.options })).filter((k) => !this.isUniform(k.expr)); }
  constantOf(e: PhysicalExpr): Constant | null {
    if (e.kind === 'literal') return { uniform: e.value };
    const c = this.classOf(e)?.constant ?? null;
    if (c !== null) return c;
    if (isVolatileNode(e)) return null;
    const kids = e.children();
    if (kids.length === 0) return e.kind !== 'column' && propertiesOf(e, []).order === 'constant' ? { uniform: null } : null;
    return kids.every((k) => this.constantOf(k) !== null) ? 'perPartition' : null;
  }
  private augment(m: ProjectionMapping): Augmented {
    return new Map([...m.entries].map(([k, { source, targets }]) => [k, { targets, cls: this.classOf(source) ?? (source.children().length === 0 ? null : this.classOf(this.normalize(source))) }]));
  }
  /** Projects expressions; null where the projection dropped what they need. */
  project(m: ProjectionMapping): (e: PhysicalExpr) => PhysicalExpr | null {
    let aug: Augmented | null = null;
    return (e) => m.get(e)?.[0]!.expr ?? indirect((aug ??= this.augment(m)), e);
  }
  projected(m: ProjectionMapping): EquivalenceGroup {
    const project = this.project(m), out: EquivalenceClass[] = [];
    for (const c of this.classes) {
      const n = new EquivalenceClass([...c.exprs.values()].map(project).filter((e) => e !== null));
      n.constant ??= c.constant;
      out.push(n);
    }
    const fresh = new Map<string, EquivalenceClass>(), constants: ConstantExpr[] = [];
    let aug: Augmented | null = null;
    for (const { source, targets } of m.entries.values()) {
      const key = this.normalize(source).key;
      let c = fresh.get(key);
      if (c === undefined) fresh.set(key, (c = new EquivalenceClass()));
      for (const t of targets) c.push(t.expr);
      if (source.children().length > 0 && !isVolatile(source)) { const p = indirect((aug ??= this.augment(m)), source); if (p !== null) c.push(p); }
      const k = this.constantOf(source);
      if (k !== null) for (const t of targets) constants.push({ expr: t.expr, constant: k });
    }
    const g = new EquivalenceGroup([...out, ...fresh.values()].filter((c) => !c.isTrivial));
    for (const c of constants) g.addConstant(c);
    return g;
  }
  join(right: EquivalenceGroup, type: JoinType, nLeft: number, on: readonly (readonly [PhysicalExpr, PhysicalExpr])[]): EquivalenceGroup {
    switch (type) {
      case 'LeftSemi': case 'LeftAnti': case 'LeftMark': return this.clone();
      case 'RightSemi': case 'RightAnti': case 'RightMark': return right.clone();
    }
    const l = this.classes.map((c) => (type === 'Right' || type === 'Full' ? c.padded() : c.clone()));
    const r = right.classes.map((c) => { const s = c.shifted(nLeft); return type === 'Left' || type === 'Full' ? s.padded() : s; });
    const g = new EquivalenceGroup([...l, ...r]);
    if (type === 'Inner') for (const [a, b] of on) g.addEqual(a, reindex(b, (i) => i + nLeft));
    return g;
  }
  exprsEqual(l: PhysicalExpr, r: PhysicalExpr): boolean {
    if (l.equals(r) || this.classOf(l)?.exprs.has(r.key) === true) return true;
    const a = l.children(), b = r.children();
    return a.length > 0 && a.length === b.length && l.kind === r.kind && a.every((x, i) => this.exprsEqual(x, b[i]!));
  }
  toString(): string { return `[${this.classes.join(', ')}]`; }
}
function indirect(aug: Augmented, e: PhysicalExpr): PhysicalExpr | null {
  if (e.kind === 'literal' || e.kind === 'subquery') return e;
  const kids = e.children();
  if (kids.length > 0) {
    const to = kids.map((k) => aug.get(k.key)?.targets[0]!.expr ?? indirect(aug, k));
    if (to.every((x) => x !== null)) return e.withChildren(to);
  }
  for (const { targets, cls } of aug.values()) if (cls?.exprs.has(e.key)) return targets[0]!.expr;
  return null;
}

/** Orderings that all hold at the same time, without those that others imply. */
function tidyOrderings(list: readonly Ordering[]): Ordering[] {
  const o = list.slice();
  const removeAt = (i: number): void => { const last = o.pop()!; if (i < o.length) o[i] = last; };
  /** Cuts off a suffix of `o[i]` with which `o[j]` starts. True when nothing is left of it. */
  const overlap = (i: number, j: number): boolean | null => {
    const a = o[i]!, b = o[j]!;
    for (let n = 1; n <= Math.min(a.length, b.length); n++) {
      if (!orderingEquals(a.slice(a.length - n), b.slice(0, n))) continue;
      if (n === a.length) return true;
      o[i] = a.slice(0, a.length - n);
      return false;
    }
    return null;
  };
  for (let work = o.length > 1; work;) {
    work = false;
    outer: for (let i = 0; i < o.length;) {
      for (let j = i + 1; j < o.length;) {
        const a = overlap(i, j);
        if (a !== null) { work = true; if (a) { removeAt(i); continue outer; } }
        const b = overlap(j, i);
        if (b !== null) { work = true; if (b) { removeAt(j); continue; } }
        j++;
      }
      i++;
    }
  }
  return o;
}
const isSome = <T>(x: T | null): x is T => x !== null;
const toOrderings = (lists: Iterable<Iterable<PhysicalSortKey>>): Ordering[] => [...lists].map(ordering).filter(isSome);
/** `a` then `b`, without repeating an expression. */
export const extendOrdering = (a: Ordering, b: Ordering): Ordering => ordering([...a, ...b])!;
const NO_CONSTRAINTS: readonly Constraint[] = [];

/** Everything known about the output of a plan. Treat it as immutable once a plan holds it; `clone()` before changing it. */
export class EquivalenceProperties {
  schema: Schema;
  group: EquivalenceGroup;
  /** Known orderings, as they were given. */
  orderings: Ordering[] = [];
  /** The same, in terms of the first member of each class and without constants. */
  normal: Ordering[] = [];
  constraints: readonly Constraint[];
  constructor(schema: Schema, orderings: readonly Ordering[] = [], constraints: readonly Constraint[] = NO_CONSTRAINTS) {
    this.schema = schema;
    this.group = new EquivalenceGroup();
    this.constraints = constraints;
    if (orderings.length > 0) { this.orderings = tidyOrderings(orderings); this.normal = tidyOrderings(toOrderings(this.orderings.map((o) => o.filter((k) => this.group.constantOf(k.expr) === null)))); }
  }
  clone(): EquivalenceProperties { const p = new EquivalenceProperties(this.schema, [], this.constraints); p.group = this.group.clone(); p.orderings = this.orderings; p.normal = this.normal; return p; }
  get constants(): ConstantExpr[] { return this.group.classes.flatMap((c) => (c.constant === null ? [] : [...c.exprs.values()].map((expr): ConstantExpr => ({ expr, constant: expr.kind === 'literal' ? { uniform: expr.value } : c.constant! })))); }
  /** One ordering that includes all known ones. */
  get outputOrdering(): Ordering | null { return this.normalizeOrdering(this.orderings.flat()); }
  clearOrderings(): void { this.orderings = []; this.normal = []; }
  clearPerPartitionConstants(): void { if (this.group.clearPerPartition()) this.normal = tidyOrderings(toOrderings(this.orderings.map((o) => this.group.normalizeKeys(o)))); }
  addOrderings(list: Iterable<Iterable<PhysicalSortKey>>): void {
    const given = toOrderings(list), normal = given.map((o) => this.normalizeOrdering(o)).filter(isSome);
    if (normal.length === 0) return;
    const implied: Ordering[] = [];
    for (const o of normal) for (const x of this.impliedBy(o)) if (!implied.some((y) => orderingEquals(x, y))) implied.push(x);
    this.orderings = tidyOrderings([...this.orderings, ...given]);
    this.normal = tidyOrderings([...this.normal, ...normal]);
    this.addOrderings(implied);
  }
  addOrdering(o: Iterable<PhysicalSortKey>): void { this.addOrderings([o]); }
  private refresh(): void {
    this.normal = tidyOrderings(toOrderings(this.normal.map((o) => this.group.normalizeKeys(o))));
    this.discover();
  }
  private discover(): void {
    const leading = new Set(this.normal.map((o) => o[0]!.expr.key));
    for (const key of leading) this.addOrderings(this.normal.filter((o) => o[0]!.expr.key === key).flatMap((o) => this.impliedBy(o)));
  }
  addGroup(g: EquivalenceGroup): void { if (!g.isEmpty) { this.group.extend(g); this.refresh(); } }
  addEqual(l: PhysicalExpr, r: PhysicalExpr): void { this.group.addEqual(l, r); this.refresh(); }
  addConstants(cs: Iterable<ConstantExpr>): void {
    for (const c of cs) this.group.addConstant(c);
    this.normal = tidyOrderings(toOrderings(this.normal.map((o) => o.filter((k) => this.group.constantOf(k.expr) === null))));
    this.discover();
  }
  extend(o: EquivalenceProperties): void { this.constraints = [...this.constraints, ...o.constraints]; this.addGroup(o.group); this.addOrderings(o.orderings); }
  /** Orderings that follow because a key is a function of the keys after it, as in `[date_trunc('day', ts), ts]`. */
  private impliedBy(o: Ordering): Ordering[] {
    const keys = o.filter((k) => this.group.constantOf(k.expr) === null), out: Ordering[] = [];
    keys.forEach((k, i) => { const rest = this.impliedOrdering(k, keys.slice(i + 1)); const x = rest === null ? null : ordering([...keys.slice(0, i), ...rest]); if (x !== null) out.push(x); });
    return out;
  }
  /** `rest`, when being sorted by it already means being sorted by `lead` first. */
  impliedOrdering(lead: PhysicalSortKey, rest: readonly PhysicalSortKey[]): readonly PhysicalSortKey[] | null {
    const cls = this.group.classOf(lead.expr);
    for (const m of cls === null ? [lead.expr] : cls.exprs.values()) {
      const args = m.children();
      if (args.length === 0) continue;
      if (!args.every((a, i) => rest[i] !== undefined && rest[i]!.expr.equals(a))) return null;
      let p: ExprProperties;
      try { p = propertiesOf(m, args.map((a, i) => ({ order: rest[i]!, range: anyValue(a, this.schema), lexicographic: true, strict: true }))); } catch { continue; }
      if (p.lexicographic && isOrdered(p.order) && sameOptions(p.order, lead)) return rest;
    }
    return null;
  }
  /** Takes over a new ordering, unless the present one already covers it. */
  reorder(o: Ordering): boolean {
    const n = this.normalizeOrdering(o);
    if (n === null || this.prefixLength(n) === n.length) return false;
    this.clearOrderings();
    this.addOrdering(o);
    return true;
  }
  normalizeOrdering(o: Ordering): Ordering | null { return ordering(this.group.normalizeKeys(o)); }
  normalizeRequirement(r: Requirement): Requirement | null { return requirement(this.group.normalizeRequirement(r)); }
  /** Whether rows are certain to come in this order. */
  satisfies(o: Ordering): boolean { const n = this.normalizeOrdering(o); return n === null || this.prefixLength(n) === n.length; }
  satisfiesRequirement(r: Requirement): boolean {
    const n = this.normalizeRequirement(r);
    return n === null || this.byConstraints(n) || new SortWalk(this).prefixLength(n) === n.length;
  }
  private prefixLength(n: Ordering): number { const r = requirementOf(n); return this.byConstraints(r) ? n.length : new SortWalk(this).prefixLength(r); }
  /** The part of an ordering that already holds, and whether that is all of it. */
  commonPrefix(o: Ordering): { prefix: Ordering; whole: boolean } {
    const n = this.normalizeOrdering(o);
    if (n === null) return { prefix: [], whole: true };
    const len = this.prefixLength(n);
    return { prefix: n.slice(0, len), whole: len === n.length };
  }
  /** Sorted by a unique key, rows are sorted by anything after it too. */
  private byConstraints(r: Requirement): boolean {
    return this.constraints.some(({ kind, columns }) => columns.length <= r.length && this.orderings.some((o) => {
      if (columns.length > o.length || r.length < o.length) return false;
      const at = new Map<number, { pos: number; nullable: boolean }>();
      o.forEach((k, pos) => { if (k.expr.kind === 'column') at.set(k.expr.index, { pos, nullable: k.expr.nullable(this.schema) }); });
      if (!columns.every((c) => { const p = at.get(c); return p !== undefined && (kind !== 'unique' || !p.nullable || (p.pos !== 0 && p.pos !== o.length - 1)); })) return false;
      return o.every((k, i) => { const q = r[i]!; return k.expr.equals(q.expr) && (q.options === null || compatibleOptions(k, q.options, k.expr.nullable(this.schema))); });
    }));
  }
  /** Whether anything that meets `given` also meets `reference`. */
  compatible(given: Requirement, reference: Requirement): boolean {
    const g = this.normalizeRequirement(given);
    if (g === null) return true;
    const r = this.normalizeRequirement(reference);
    if (r === null) return true;
    return r.length <= g.length && r.every((k, i) => g[i]!.expr.equals(k.expr) && (k.options === null || (g[i]!.options !== null && sameOptions(g[i]!.options!, k.options))));
  }
  projectExprs(es: readonly PhysicalExpr[], m: ProjectionMapping): (PhysicalExpr | null)[] { return es.map(this.group.project(m)); }
  /** The properties after a projection. With the same classes as `before` they keep the group that gave, and with it the member that stands for each class, which may be another one than a new projection would put first. */
  project(m: ProjectionMapping, out: Schema, before: { readonly input: EquivalenceProperties; readonly output: EquivalenceProperties } | null = null): EquivalenceProperties {
    const p = new EquivalenceProperties(out, [], this.projectConstraints(m));
    p.group = before !== null && this.group.equals(before.input.group) ? before.output.group.clone() : this.group.projected(m);
    const orderings = this.projectOrderings(m);
    p.orderings = tidyOrderings(orderings);
    p.normal = tidyOrderings(toOrderings(orderings.map((o) => p.group.normalizeKeys(o))));
    return p;
  }
  private projectConstraints(m: ProjectionMapping): readonly Constraint[] {
    if (this.constraints.length === 0) return NO_CONSTRAINTS;
    const at = [...m.entries.values()].flatMap((e) => e.targets.flatMap((t) => (t.expr.kind === 'column' ? [t.expr.index] : [])));
    return this.constraints.flatMap((c) => { const columns = c.columns.map((x) => at.indexOf(x)).filter((i) => i >= 0); return columns.length === c.columns.length ? [{ kind: c.kind, columns }] : []; });
  }
  private projectOrderings(m0: ProjectionMapping): Ordering[] {
    if (this.normal.length === 0) return [];
    const m = m0.mapSources((e) => this.group.normalize(e)), s = this.schema, sources = [...m.entries.values()].map((e) => e.source);
    // Columns may be replaced by strictly increasing functions of them that the projection keeps.
    const wide = tidyOrderings(toOrderings(this.normal.flatMap((o) => product(o.map((k) => [
      ...sources.filter((e) => !e.equals(k.expr) && refers(e, k.expr)).flatMap((e) => { const p = propertiesGiven(e, [k], s); return p !== null && p.strict && isOrdered(p.order) && sameOptions(p.order, k) ? [k.withExpr(e)] : []; }), k,
    ])))));
    const deps = new Dependencies(), project = this.group.project(m);
    const insert = (k: PhysicalSortKey, before: PhysicalSortKey | null): boolean => {
      const e = project(k.expr);
      if (e !== null || sources.some((x) => refers(x, k.expr))) deps.add(k, e === null ? null : k.withExpr(e), before);
      return e !== null;
    };
    for (const o of wide) for (let i = 0; i < o.length; i++) if (!insert(o[i]!, i === 0 ? null : o[i - 1]!)) break;
    const out: Ordering[] = [];
    for (const { source, targets } of m.entries.values()) {
      for (const used of deps.referredBy(source)) {
        const p = propertiesGiven(source, used, s);
        if (p === null || !isOrdered(p.order)) continue;
        const options = p.order, prefixes = deps.orderingsOf(used);
        for (const t of targets) { const k = new PhysicalSortKey(t.expr, options.descending, options.nullsFirst); for (const o of prefixes.length === 0 ? [[]] : prefixes) out.push(ordering([...o, k])!); }
      }
    }
    for (const [k, node] of deps.entries()) {
      const prefixes = deps.prefixesOf(k);
      if (prefixes.length === 0) { if (node.target !== null) out.push([node.target]); }
      else for (const o of prefixes) out.push(node.target === null ? o : extendOrdering(o, [node.target]));
    }
    return out;
  }
  /** As many of the expressions as possible, arranged so that rows are sorted by them. Constants come with any direction. */
  longestPermutation(es: readonly PhysicalExpr[]): { ordering: PhysicalSortKey[]; indices: number[] } {
    const walk = new SortWalk(this), left = new Set(es.keys()), out: PhysicalSortKey[] = [], indices: number[] = [];
    while (left.size > 0) {
      const found: [PhysicalSortKey, number][] = [];
      for (const i of left) { const o = walk.properties(es[i]!).order; if (o !== 'none') found.push([new PhysicalSortKey(es[i]!, o === 'constant' ? false : o.descending, o === 'constant' ? true : o.nullsFirst), i]); }
      if (found.length === 0) break;
      for (const [, i] of found) left.delete(i);
      if (left.size > 0) for (const [k] of found) walk.pin(this.group.normalize(k.expr));
      for (const [k, i] of found) { out.push(k); indices.push(i); }
    }
    return { ordering: out, indices };
  }
  constantOf(e: PhysicalExpr): Constant | null { return this.group.constantOf(e); }
  propertiesOf(e: PhysicalExpr): ExprProperties { return new SortWalk(this).properties(e); }
  /** Whether `e` rises when `source` rises. */
  increasesWith(e: PhysicalExpr, source: PhysicalExpr): boolean {
    if (e.equals(source)) return false;
    const p = propertiesGiven(e, [new PhysicalSortKey(source, false, true)], this.schema);
    return p !== null && isOrdered(p.order) && sameOptions(p.order, ASC);
  }
  /** The same properties for a schema with the same types but other names. */
  withSchema(s: Schema): EquivalenceProperties {
    if (s === this.schema) return this;
    if (s.fields.length !== this.schema.fields.length || !s.fields.every((f, i) => typeEquals(f.type, this.schema.fields[i]!.type))) throw planErr(`Schemas have to be aligned to rewrite equivalences:\n Old schema: ${this.schema}\n New schema: ${s}`);
    const rename = (e: PhysicalExpr): PhysicalExpr => mapDown(e, (x) => (x.kind === 'column' ? new Column(s.fields[x.index]!.name, x.index) : null)), renameAll = (os: Ordering[]): Ordering[] => os.map((o) => o.map((k) => k.withExpr(rename(k.expr))));
    const p = new EquivalenceProperties(s, [], this.constraints), classes: EquivalenceClass[] = [];
    for (const c of this.group.classes) {
      const n = new EquivalenceClass([...c.exprs.values()].map(rename));
      n.constant = c.constant;
      if (n.constant !== null && n.constant !== 'perPartition' && n.constant.uniform !== null) { try { n.constant = { uniform: cast(n.constant.uniform, n.first.typeOf(s)) as Scalar }; } catch { n.constant = null; } }
      if (!n.isTrivial) classes.push(n);
    }
    p.group = new EquivalenceGroup(classes);
    p.orderings = renameAll(this.orderings);
    p.normal = renameAll(this.normal);
    return p;
  }
  toString(): string {
    const o = this.orderings.length === 0 ? '' : `order: [${this.orderings.map((x) => `[${orderingText(x)}]`).join(', ')}]`, e = this.group.isEmpty ? '' : `eq: ${this.group}`;
    return o === '' && e === '' ? 'No properties' : [o, e].filter((x) => x !== '').join(', ');
  }
}

/** All ways to pick one item of each list, the last list varying fastest. */
function product<T>(lists: readonly (readonly T[])[]): T[][] {
  let out: T[][] = [[]];
  for (const l of lists) out = out.flatMap((o) => l.map((x) => [...o, x]));
  return out;
}
function permutations<T>(xs: readonly T[]): T[][] { return xs.length <= 1 ? [xs.slice()] : xs.flatMap((x, i) => permutations([...xs.slice(0, i), ...xs.slice(i + 1)]).map((p) => [x, ...p])); }

/** For each sort key, what it becomes after a projection and which keys may come before it. */
class Dependencies {
  private readonly map = new Map<string, { key: PhysicalSortKey; target: PhysicalSortKey | null; before: Map<string, PhysicalSortKey> }>();
  add(key: PhysicalSortKey, target: PhysicalSortKey | null, before: PhysicalSortKey | null): void {
    let n = this.map.get(key.key);
    if (n === undefined) this.map.set(key.key, (n = { key, target, before: new Map() }));
    if (before !== null) n.before.set(before.key, before);
  }
  *entries(): Iterable<[PhysicalSortKey, { readonly target: PhysicalSortKey | null }]> { for (const n of this.map.values()) yield [n.key, n]; }
  /** Sets of known keys that the expression is made of. */
  referredBy(e: PhysicalExpr): PhysicalSortKey[][] {
    const by = new Map<string, PhysicalSortKey[]>();
    for (const { key } of this.map.values()) if (refers(e, key.expr)) { const l = by.get(key.expr.key); if (l === undefined) by.set(key.expr.key, [key]); else l.push(key); }
    return product([...by.values()]);
  }
  private chains(k: PhysicalSortKey, seen: Set<string>): Ordering[] {
    const n = this.map.get(k.key)!, target = n.target!;
    if (n.before.size === 0) return [[target]];
    return [...n.before.values()].flatMap((b) => {
      const link = `${target.key}|${b.key}`;
      if (seen.has(link)) return [];
      seen.add(link);
      return this.chains(b, seen).map((o) => extendOrdering(o, [target]));
    });
  }
  prefixesOf(k: PhysicalSortKey): Ordering[] { const seen = new Set<string>(); return [...this.map.get(k.key)!.before.values()].flatMap((b) => this.chains(b, seen)); }
  orderingsOf(keys: readonly PhysicalSortKey[]): Ordering[] {
    const lists = keys.map((k) => this.prefixesOf(k)).filter((l) => l.length > 0);
    return lists.length === 0 ? [] : product(lists).flatMap((p) => permutations(p).map((o) => o.reduce(extendOrdering)));
  }
}

/** Walks along a list of sort keys, holding those passed fixed to see how the rest is sorted within equal values of them. */
class SortWalk {
  private readonly p: EquivalenceProperties;
  private readonly pinned = new Set<string>();
  private readonly implied: Ordering[] = [];
  /** Per ordering, the position of the first key that is not fixed. */
  private heads: number[] = [];
  constructor(p: EquivalenceProperties) {
    this.p = p;
    if (p.normal.some((o) => this.isFixed(o[0]!.expr))) this.heads = p.normal.map((o) => this.skip(o, 0));
  }
  /** How many leading keys hold. */
  prefixLength(keys: Requirement): number {
    const { schema } = this.p;
    for (let i = 0; i < keys.length; i++) {
      const { expr, options } = keys[i]!, o = this.properties(expr).order;
      if (o === 'none') return i;
      if (o !== 'constant' && options !== null) {
        const nullable = expr.nullable(schema);
        if (!compatibleOptions(o, options, nullable) && !this.leading().some((h) => compatibleOptions(h, options, nullable) && h.expr.equals(expr))) return i;
      }
      if (i + 1 < keys.length) this.pinKey(expr);
    }
    return keys.length;
  }
  private pinKey(key: PhysicalExpr): void {
    const stack = [key], visited = new Set<string>();
    for (let e = stack.pop(); e !== undefined; e = stack.pop()) {
      const c = this.p.group.classOf(e);
      if (c !== null) for (const x of c.exprs.values()) if (x.children().length > 0 && !visited.has(x.key)) { visited.add(x.key); stack.push(x); }
      if (this.properties(e).strict) for (const k of e.children()) if (isOrdered(this.properties(k).order)) stack.push(k);
      this.pin(e);
    }
  }
  /** Holds an expression, and everything equal to it, fixed. */
  pin(e: PhysicalExpr): void {
    const c = this.p.group.classOf(e);
    if (c === null) this.pinned.add(e.key); else for (const k of c.exprs.keys()) this.pinned.add(k);
    while (this.heads.length < this.p.normal.length + this.implied.length) this.heads.push(0);
    for (let first = 0; ;) {
      const count = this.heads.length, found: Ordering[] = [];
      for (let i = first; i < count; i++) {
        const o = this.at(i), h = this.skip(o, this.heads[i]!);
        if (h < o.length) { const rest = this.p.impliedOrdering(o[h]!, o.slice(h + 1).filter((k) => !this.isFixed(k.expr))); const x = rest === null ? null : ordering(rest); if (x !== null) found.push(x); }
        this.heads[i] = h;
      }
      for (const o of found) if (!this.heads.some((_, i) => orderingEquals(this.at(i), o))) { this.implied.push(o); this.heads.push(0); }
      if (this.heads.length === count) return;
      first = count;
    }
  }
  properties(e: PhysicalExpr): ExprProperties {
    const p = this.fromTree(e);
    if (p.order !== 'none') return p;
    const c = this.p.group.classOf(e);
    if (c !== null) for (const x of c.exprs.values()) { const { order } = this.fromTree(x); if (order !== 'none') return { ...p, order }; }
    return p;
  }
  private fromTree(e: PhysicalExpr): ExprProperties {
    let p: ExprProperties;
    const kids = e.children();
    if (kids.length > 0) { const c = kids.map((k) => this.fromTree(k)); try { p = propertiesOf(e, c); } catch { p = unknownProperties(anyValue(e, this.p.schema)); } }
    else if (e.kind === 'literal') p = propertiesOf(e, []);
    else if (e.kind === 'column') p = { ...unknownProperties(anyValue(e, this.p.schema)), strict: true };
    else p = unknownProperties();
    const n = this.p.group.normalize(e), leading = this.leading().filter((h) => h.expr.equals(n));
    const both = (nullsFirst: boolean): boolean => leading.some((h) => !h.descending && h.nullsFirst === nullsFirst) && leading.some((h) => h.descending && h.nullsFirst !== nullsFirst);
    if (this.isFixed(n) || (leading.length > 1 && (both(true) || both(false)))) return { ...p, order: 'constant' };
    return leading.length > 0 ? { ...p, order: leading[0]! } : p;
  }
  private skip(o: Ordering, from: number): number { let i = from; while (i < o.length && this.isFixed(o[i]!.expr)) i++; return i; }
  private isFixed(e: PhysicalExpr): boolean {
    if (e.kind === 'literal' || this.pinned.has(e.key) || (this.p.group.classOf(e)?.constant ?? null) !== null) return true;
    if (e.kind === 'column' || isVolatileNode(e)) return false;
    const kids = e.children();
    return kids.length === 0 ? propertiesOf(e, []).order === 'constant' : kids.every((k) => this.isFixed(k));
  }
  private at(i: number): Ordering { const n = this.p.normal; return i < n.length ? n[i]! : this.implied[i - n.length]!; }
  private leading(): PhysicalSortKey[] {
    const out: PhysicalSortKey[] = [];
    for (let i = 0; i < this.p.normal.length + this.implied.length; i++) { const k = this.at(i)[this.heads[i] ?? 0]; if (k !== undefined) out.push(k); }
    return out;
  }
}

/** Properties of a join's output. At most one side keeps its order. */
export function joinProperties(left: EquivalenceProperties, right: EquivalenceProperties, type: JoinType, out: Schema, keeps: readonly [boolean, boolean], probe: 'left' | 'right' | null, on: readonly (readonly [PhysicalExpr, PhysicalExpr])[]): EquivalenceProperties {
  const n = left.schema.fields.length, p = new EquivalenceProperties(out);
  p.addGroup(left.group.join(right.group, type, n, on));
  const both = type === 'Inner' || type === 'Left' || type === 'Right' || type === 'Full';
  const r = (): Ordering[] => (both ? right.orderings.map((o) => shift(o, n)) : right.orderings);
  const suffix = (a: readonly Ordering[], b: readonly Ordering[]): readonly Ordering[] => (b.length === 0 ? a : b.flatMap((y) => a.map((x) => extendOrdering(x, y))));
  if (keeps[0] && keeps[1]) throw internalErr('Cannot maintain ordering of both sides');
  if (keeps[0]) p.addOrderings((type === 'Inner' || type === 'Left') && probe === 'left' ? suffix(left.orderings, r()) : left.orderings);
  else if (keeps[1]) p.addOrderings((type === 'Inner' || type === 'Right') && probe === 'right' ? suffix(r(), left.orderings) : r());
  return p;
}

/** What holds for every one of several inputs whose rows are put together. */
export function unionProperties(inputs: readonly EquivalenceProperties[], schema: Schema): EquivalenceProperties {
  if (inputs.length === 0) throw internalErr('Cannot calculate EquivalenceProperties for a union with no inputs');
  return inputs.slice(1).reduce(unionTwo, inputs[0]!.schema.equals(schema) ? inputs[0]! : inputs[0]!.withSchema(schema));
}
function unionTwo(l: EquivalenceProperties, r0: EquivalenceProperties): EquivalenceProperties {
  const r = r0.schema.equals(l.schema) ? r0 : r0.withSchema(l.schema), lc = l.constants, rc = r.constants, constants: ConstantExpr[] = [];
  for (const c of lc) {
    const d = rc.find((x) => x.expr.equals(c.expr));
    if (d !== undefined) constants.push({ expr: c.expr, constant: !sameConstant(c.constant, d.constant) || (c.constant !== 'perPartition' && c.constant.uniform === null) ? 'perPartition' : c.constant });
  }
  const found: Ordering[] = [];
  const collect = (a: EquivalenceProperties, ac: readonly ConstantExpr[], b: EquivalenceProperties, bc: readonly ConstantExpr[]): void => {
    for (const whole of a.normal) {
      for (let n = whole.length; n > 0; n--) {
        const o = whole.slice(0, n);
        if (b.satisfies(o)) { found.push(o); break; }
        const more = ac.length === 0 ? [] : b.orderings.map((x) => interleave(o, ac, x, bc)).filter(isSome);
        if (more.length > 0) { found.push(...more); break; }
      }
    }
  };
  collect(l, lc, r, rc);
  collect(r, rc, l, lc);
  const p = new EquivalenceProperties(l.schema);
  p.addConstants(constants);
  p.addOrderings(found);
  return p;
}
/** An ordering both inputs have, using that a key which is constant in one of them can stand anywhere there. */
function interleave(a: Ordering, ac: readonly ConstantExpr[], b: Ordering, bc: readonly ConstantExpr[]): Ordering | null {
  const out: PhysicalSortKey[] = [], has = (cs: readonly ConstantExpr[], k: PhysicalSortKey | undefined): k is PhysicalSortKey => k !== undefined && cs.some((c) => c.expr.equals(k.expr));
  for (let i = 0, j = 0; i < a.length || j < b.length;) {
    const x = a[i], y = b[j];
    if (x !== undefined && y !== undefined && x.equals(y)) { out.push(x); i++; j++; }
    else if (has(bc, x)) { out.push(x); i++; }
    else if (has(ac, y)) { out.push(y); j++; }
    else break;
  }
  return ordering(out);
}
