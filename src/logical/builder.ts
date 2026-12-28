// Ported from Apache DataFusion's logical_plan/builder.rs, expr_rewriter and utils.rs (Apache-2.0).
import { binarySignature, typeUnionCoercion } from '../arrow/coercion.ts';
import { type DataType, type DecimalType, isDecimal, isFloat, isInteger, isNumeric, typeEquals, typeToString } from '../arrow/datatype.ts';
import type { TableProvider } from '../catalog/provider.ts';
import { DataFusionError, planErr, schemaErr } from '../util/errors.ts';
import { coalesce } from '../functions/core.ts';
import { rowNumber } from '../functions/window.ts';
import { determinedBy } from './deps.ts';
import {
  AliasExpr, type AggregateExpr, BetweenExpr, BinaryExpr, ColumnExpr, type Expr, InListExpr, InSubqueryExpr, LikeExpr, PlaceholderExpr, ScalarFnExpr, SetComparisonExpr, type SortKey, type SubqueryPlan, SortKey as Key,
  type WildcardExpr, WindowExpr, type WildcardOptions, columnsOf, conjuncts, exprEquals, exprKey, mapDown, mapUp, some, walk,
} from './expr.ts';
import {
  Aggregate, type AsOfMatch, AsOfJoin, Distinct, DistinctOn, Filter, Join, type JoinPair, type JoinType, type LogicalPlan, Projection, RecursiveQuery, Sort, SubqueryAlias, TableScan, Union, Window, passthrough,
} from './plan.ts';
import { type DFSchema, type QualifiedField, TableRef, columnText, fieldNotFound, quoteIdent, refEquals } from './schema.ts';
import { castTo, fieldOf, outputColumn, tupleValues, typeOf } from './types.ts';

export const columnAt = (s: DFSchema, i: number): ColumnExpr => { const f = s.fields[i]!; return new ColumnExpr(f.qualifier, f.field.name); };
export const columnsIn = (s: DFSchema): ColumnExpr[] => s.fields.map((_, i) => columnAt(s, i));
const ofField = (f: QualifiedField): ColumnExpr => new ColumnExpr(f.qualifier, f.field.name);
const hasColumn = (s: DFSchema, c: ColumnExpr): boolean => (c.relation === null ? s.has(null, c.name) : s.hasExact(c.relation, c.name));

// ---- resolving unqualified columns ----
type UsingSet = ReadonlySet<string>;
/** A USING key has one public value, while qualified references still name the individual inputs. */
class UsingKey extends Set<string> {
  readonly value: Expr;
  readonly first: ColumnExpr;
  constructor(left: Expr, right: Expr, type: JoinType, inherited: readonly UsingKey[]) {
    const cols = columnsOf([left, right]);
    super(cols.map(exprKey));
    // An earlier LEFT or RIGHT join can expose a single side of a wider group.
    for (const group of inherited) if (cols.some((c) => group.has(exprKey(c)))) {
      for (const key of group) this.add(key);
    }
    this.first = cols[0]!;
    this.value = type === 'Full' ? new ScalarFnExpr(coalesce, [left, right]) : type === 'Right' ? right : left;
  }
}
const usingCache = new WeakMap<LogicalPlan, readonly UsingKey[]>();
function usingKeys(p: LogicalPlan): readonly UsingKey[] {
  const hit = usingCache.get(p);
  if (hit !== undefined) return hit;
  // A projection or alias starts a fresh namespace. Semi and anti joins expose only one input.
  let out: readonly UsingKey[];
  if (p.kind === 'subqueryAlias' || p.kind === 'projection' || p.kind === 'aggregate' || p.kind === 'union') out = [];
  else if (p.kind === 'join' && (p.type === 'LeftAnti' || p.type === 'LeftSemi')) out = usingKeys(p.left);
  else if (p.kind === 'join' && (p.type === 'RightAnti' || p.type === 'RightSemi')) out = usingKeys(p.right);
  else out = p.inputs().flatMap(usingKeys);
  if ((p.kind === 'join' || p.kind === 'asofJoin') && p.using) {
    const type = p.kind === 'asofJoin' ? 'Left' : p.type;
    if (type === 'Inner' || type === 'Left' || type === 'Right' || type === 'Full') {
      const groups = p.on.map(([l, r]) => new UsingKey(l, r, type, out));
      out = [...groups, ...out.filter((u) => !groups.some((g) => g.has(exprKey(u.first))))];
    }
  }
  usingCache.set(p, out);
  return out;
}
/** The physical columns belonging to each merged USING or NATURAL key. */
export function usingColumns(p: LogicalPlan): readonly UsingSet[] { return usingKeys(p); }
function resolveColumn(c: ColumnExpr, levels: readonly (readonly DFSchema[])[], using: readonly UsingSet[]): ColumnExpr | UsingKey {
  if (c.relation !== null) return c;
  for (const level of levels) {
    const found = level.flatMap((s) => s.matching(null, c.name).map((i) => s.fields[i]!));
    if (found.length === 0) continue;
    if (found.length === 1) return ofField(found[0]!);
    const cols = found.map(ofField), keys = cols.map(exprKey);
    const group = using.find((u) => keys.every((k) => u.has(k)));
    if (group) return group instanceof UsingKey ? group : cols[0]!;
    throw ambiguous(c.name);
  }
  const seen = new Set<string>(), valid: { q: TableRef | null; name: string }[] = [];
  for (const level of levels) for (const s of level) for (const f of s.fields) { const k = exprKey(ofField(f)); if (!seen.has(k)) { seen.add(k); valid.push({ q: f.qualifier, name: f.field.name }); } }
  throw fieldNotFound(null, c.name, valid);
}
/** A physical column for callers that need an input field rather than a computed expression. */
export function normalizeColumn(c: ColumnExpr, levels: readonly (readonly DFSchema[])[], using: readonly UsingSet[] = []): ColumnExpr {
  const result = resolveColumn(c, levels, using);
  return result instanceof UsingKey ? (result.value.kind === 'column' ? result.value : result.first) : result;
}
export const ambiguous = (name: string): Error => schemaErr(`Ambiguous reference to unqualified field ${quoteIdent(name)}`);
const mapColumns = (e: Expr, f: (c: ColumnExpr) => Expr): Expr => mapUp(e, (x) => (x.kind === 'column' ? f(x) : x));
export const normalizeWith = (e: Expr, levels: readonly (readonly DFSchema[])[], using: readonly UsingSet[] = []): Expr => mapColumns(e, (c) => {
  const result = resolveColumn(c, levels, using);
  return result instanceof UsingKey ? result.value : result;
});
/** Adds table names to unqualified columns, as seen from the output of a plan. */
export class Normalizer {
  private readonly plan: LogicalPlan;
  private levels: readonly (readonly DFSchema[])[] | null = null;
  constructor(plan: LogicalPlan) { this.plan = plan; }
  private seen(): readonly (readonly DFSchema[])[] {
    const p = this.plan, inner = p.kind === 'window' || p.kind === 'projection' || p.kind === 'aggregate' || p.kind === 'unnest' || p.kind === 'join' || p.kind === 'asofJoin';
    return (this.levels ??= [[p.schema], inner ? p.inputs().map((i) => i.schema) : []]);
  }
  /** Whether all columns of an expression can be found. */
  finds(e: Expr): boolean { return !some(e, (c) => c.kind === 'column' && c.relation === null && !this.seen().some((l) => l.some((s) => s.matching(null, c.name).length > 0))); }
  column(c: ColumnExpr): ColumnExpr { return c.relation !== null ? c : normalizeColumn(c, this.seen(), usingColumns(this.plan)); }
  expr(e: Expr): Expr {
    const p = this.plan;
    return normalizeWith(e, this.seen(), usingKeys(p.kind === 'projection' ? p.input : p));
  }
  sort(k: SortKey): SortKey { return k.withExpr(this.expr(k.expr)); }
}
export const normalize = (e: Expr, p: LogicalPlan): Expr => new Normalizer(p).expr(e);
export const normalizeAll = (es: readonly Expr[], p: LogicalPlan): Expr[] => { const n = new Normalizer(p); return es.map((e) => n.expr(e)); };
export const normalizeSorts = (ks: readonly SortKey[], p: LogicalPlan): SortKey[] => { const n = new Normalizer(p); return ks.map((k) => n.sort(k)); };

// ---- wildcards ----
const cmp = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0);
const rank = (r: TableRef | null): number => (r === null ? 0 : r.catalog !== null ? 3 : r.schema !== null ? 2 : 1);
/** Order of columns: by table (names with fewer parts first), then by name. */
export const compareColumns = (a: ColumnExpr, b: ColumnExpr): number => rank(a.relation) - rank(b.relation) || cmp(String(a.relation), String(b.relation)) || cmp(a.name, b.name);
function wildcardColumns(s: DFSchema, q: TableRef | null, o: WildcardOptions | null, groups: readonly UsingKey[]): Expr[] {
  const cols = columnsIn(s).filter((c) => q === null || refEquals(c.relation, q));
  if (q !== null && cols.length === 0) throw planErr(`Invalid qualifier ${q}`);
  const names = [...(o?.except ?? []), ...(o?.exclude ?? [])], skip = new Set(names);
  if (skip.size !== names.length) throw planErr('EXCLUDE or EXCEPT contains duplicate column names');
  for (const name of skip) {
    if (q === null) normalizeColumn(new ColumnExpr(null, name), [[s]], groups);
    else s.indexOf(q, name);
  }
  // Emit each merged key once at its first position, even when its value comes from the right.
  const emitted = new Set<UsingKey>(), out: Expr[] = [];
  for (const c of cols) {
    if (skip.has(c.name)) continue;
    const group = groups.find((g) => g.has(exprKey(c)));
    if (group && emitted.has(group)) continue;
    if (group) emitted.add(group);
    const replacement = o?.replace.find((r) => r.name === c.name);
    const value = group?.value ?? c;
    out.push(replacement ? replacement.expr.alias(c.name) : value.kind === 'column' ? value : value.alias(c.name));
  }
  return out;
}
export function expandWildcard(p: LogicalPlan, o: WildcardOptions | null = null): Expr[] {
  return wildcardColumns(p.schema, null, o, usingKeys(p));
}
export function expandQualifiedWildcard(q: TableRef, s: DFSchema, o: WildcardOptions | null = null): Expr[] {
  return wildcardColumns(s, q, o, []);
}
export const expand = (w: WildcardExpr, p: LogicalPlan): Expr[] => (w.qualifier === null ? expandWildcard(p, w.options) : expandQualifiedWildcard(w.qualifier, p.schema, w.options));

// ---- projection ----
function outputExprs(p: LogicalPlan): [Expr, ColumnExpr][] {
  if (p.kind === 'aggregate') return p.outputExprs().map((e, i) => [e, columnAt(p.schema, i)]);
  if (p.kind === 'window') return [...outputExprs(p.input), ...p.exprs.map((e, i): [Expr, ColumnExpr] => [e, columnAt(p.schema, p.input.schema.length + i)])];
  return [];
}
/** Replaces whole expressions that an aggregate or window below already computed by its column. */
export function columnizer(p: LogicalPlan): (e: Expr) => Expr {
  const m = new Map(outputExprs(p).map(([e, c]) => [exprKey(e), c]));
  if (m.size === 0) return (e) => e;
  return (e) => mapDown(e, (x) => { const c = m.get(exprKey(x)); return c === undefined ? x : { stop: c }; });
}
export const columnize = (e: Expr, p: LogicalPlan): Expr => columnizer(p)(e);
export function checkUnique(node: string, es: readonly Expr[]): void {
  const seen = new Map<string, number>();
  es.forEach((e, i) => {
    const j = seen.get(e.schemaName());
    if (j !== undefined) throw planErr(`${node} require unique expression names but the expression "${es[j]}" at position ${j} and "${e}" at position ${i} have the same name. Consider aliasing ("AS") one of them.`);
    seen.set(e.schemaName(), i);
  });
}
/** SELECT over a plan. `names` renames computed columns, for the right side of a set operation. */
export function project(p: LogicalPlan, exprs: readonly Expr[], names: DFSchema | null = null): Projection {
  const n = new Normalizer(p), col = columnizer(p);
  let wild = false, out: Expr[] = [];
  for (const e of exprs) {
    if (e.kind === 'wildcard') { wild = true; for (const x of expand(e, p)) out.push(col(n.expr(x))); } else out.push(col(n.expr(e)));
  }
  if (wild && out.length === 0 && p.schema.length > 0) throw planErr('SELECT list is empty after resolving * expressions, the wildcard expanded to zero columns');
  if (names !== null) out = out.map((e, i) => (e.kind === 'column' || e.kind === 'alias' || i >= names.length ? e : new AliasExpr(e, names.field(i).name)));
  checkUnique('Projections', out);
  return new Projection(out, p);
}
export const filter = (p: LogicalPlan, e: Expr): Filter => new Filter(normalize(e, p), p);
export const alias = (p: LogicalPlan, name: string | TableRef): SubqueryAlias => new SubqueryAlias(p, typeof name === 'string' ? new TableRef(name) : name);

// ---- aggregates and windows ----
/** Adds the columns that a grouped key determines, so that they may be selected. */
export function impliedGroups(group: readonly Expr[], s: DFSchema): readonly Expr[] {
  if (s.deps.length === 0) return group;
  const idx = group.map((e) => passthrough(e, s)), more = determinedBy(s, idx);
  return more === null ? group : [...group, ...more.filter((i) => !idx.includes(i)).map((i) => columnAt(s, i))];
}
export function aggregate(p: LogicalPlan, group: readonly Expr[], aggs: readonly Expr[], implied = false): Aggregate {
  let g: readonly Expr[] = normalizeAll(group, p);
  if (implied) g = impliedGroups(g, p.schema);
  return new Aggregate(p, g, normalizeAll(aggs, p));
}
export function window(p: LogicalPlan, exprs: readonly Expr[]): Window {
  const es = normalizeAll(exprs, p);
  checkUnique('Windows', es);
  return new Window(es, p);
}
export const sameKey = (a: SortKey, b: SortKey): boolean => a.asc === b.asc && a.nullsFirst === b.nullsFirst && exprEquals(a.expr, b.expr);
type FlaggedKey = readonly [key: SortKey, partition: boolean];
export function windowSortKey(partition: readonly Expr[], order: readonly SortKey[]): FlaggedKey[] {
  const out: FlaggedKey[] = [], add = (k: SortKey, p: boolean): void => { if (!out.some((x) => sameKey(x[0], k))) out.push([k, p]); };
  for (const e of partition) add(order.find((k) => exprEquals(k.expr, e)) ?? new Key(e, true, false), true);
  for (const k of order) add(k, false);
  return out;
}
function compareKeys(a: SortKey, b: SortKey, s: DFSchema): number {
  const refs = (e: Expr): number[] => { const r: number[] = []; walk(e, (x) => { if (x.kind === 'literal') r.push(Infinity); else if (x.kind === 'column') { let i = -1; try { i = s.tryIndexOf(x.relation, x.name); } catch { /* ambiguous: ignored */ } if (i >= 0) r.push(i); } }); return r; };
  const x = refs(a.expr), y = refs(b.expr);
  for (let i = 0; i < Math.min(x.length, y.length); i++) if (x[i] !== y[i]) return x[i]! < y[i]! ? -1 : 1;
  if (x.length !== y.length) return x.length < y.length ? 1 : -1;
  if (a.asc !== b.asc) return a.asc ? 1 : -1;
  return a.nullsFirst === b.nullsFirst ? 0 : a.nullsFirst ? -1 : 1;
}
export const windowOf = (e: Expr): WindowExpr => { const w = e.kind === 'alias' ? e.expr : e; if (w.kind !== 'window') throw planErr(`Impossibly got non-window expr ${e}`); return w; };
/** Stacks one Window node for each distinct ordering, so that every node needs a single sort. */
export function windowPlan(p: LogicalPlan, exprs: readonly Expr[]): LogicalPlan {
  const groups: { key: FlaggedKey[]; exprs: Expr[] }[] = [];
  for (const e of exprs) {
    const w = windowOf(e), key = windowSortKey(w.partitionBy, w.orderBy);
    const g = groups.find((x) => x.key.length === key.length && x.key.every((k, i) => k[1] === key[i]![1] && sameKey(k[0], key[i]![0])));
    if (g) g.exprs.push(e); else groups.push({ key, exprs: [e] });
  }
  const s = p.schema;
  groups.sort((a, b) => { for (let i = 0; i < Math.min(a.key.length, b.key.length); i++) { const c = compareKeys(a.key[i]![0], b.key[i]![0], s); if (c !== 0) return c; } return b.key.length - a.key.length; });
  let out = p;
  for (const g of groups) out = window(out, g.exprs);
  return out;
}

// ---- ORDER BY ----
/** Rewrites sort keys to the columns that the plan computes from the same expressions. */
function sortsByOutput(keys: readonly SortKey[], p: LogicalPlan): SortKey[] {
  const inputs = p.inputs();
  if (inputs.length !== 1) return [...keys];
  const input = inputs[0]!, exprs = p.expressions(), n = new Normalizer(input);
  const byKey = new Map<string, Expr>();
  for (const e of exprs) { const k = exprKey(e.kind === 'alias' ? e.expr : e); if (!byKey.has(k)) byKey.set(k, e); }
  return keys.map((k) => k.withExpr(mapUp(k.expr, (e) => {
    const hit = byKey.get(exprKey(e));
    if (hit !== undefined) return outputColumn(hit);
    if (!n.finds(e)) return e;
    let m: Expr;
    try { m = n.expr(e); } catch { return e; }
    const found = byKey.get(exprKey(new ColumnExpr(null, m.schemaName())));
    if (found === undefined) return e;
    const c = outputColumn(found);
    return m.kind === 'cast' ? m.withChildren([c]) : c;
  })));
}
const flatName = (c: ColumnExpr): string => (c.relation === null ? c.name : `${c.relation}.${c.name}`);
function addMissing(p: LogicalPlan, missing: readonly ColumnExpr[], distinct: boolean): LogicalPlan {
  if (p.kind === 'projection' && missing.every((c) => hasColumn(p.input.schema, c))) {
    const more = missing.map((c) => normalize(c, p.input)).filter((e) => !p.exprs.some((x) => exprEquals(x, e)));
    if (distinct && more.length > 0 && !more.every((e) => p.exprs.some((x) => x.kind === 'alias' && exprEquals(x.expr, e)))) throw planErr(`For SELECT DISTINCT, ORDER BY expressions ${missing.map(flatName).join('')} must appear in select list`);
    return project(p.input, [...p.exprs, ...more]);
  }
  const d = distinct || p.kind === 'distinct', inputs = p.inputs();
  return inputs.length === 0 ? p : p.rebuild(p.expressions(), inputs.map((i) => addMissing(i, missing, d)));
}
export function sort(p: LogicalPlan, keys: readonly SortKey[], fetch: number | null = null): LogicalPlan {
  const ks = sortsByOutput(keys, p), s = p.schema, seen = new Set<string>(), missing: ColumnExpr[] = [];
  for (const k of ks) for (const c of columnsOf(k.expr)) if (!hasColumn(s, c) && !seen.has(exprKey(c))) { seen.add(exprKey(c)); missing.push(c); }
  if (missing.length === 0) return new Sort(normalizeSorts(ks, p), p, fetch);
  const wide = addMissing(p, missing, false);
  return new Projection(columnsIn(s), new Sort(normalizeSorts(ks, wide), wide, fetch));
}
export const distinctOn = (p: LogicalPlan, on: readonly Expr[], select: readonly Expr[], keys: readonly SortKey[] | null): DistinctOn =>
  new DistinctOn(normalizeAll(on, p), select, keys === null ? null : normalizeSorts(keys, p), p);

// ---- joins ----
export function canHash(t: DataType): boolean {
  switch (t.kind) {
    case 'ListView': case 'LargeListView': case 'Union': case 'RunEndEncoded': return false;
    case 'Dictionary': return canHash(t.value);
    case 'List': case 'LargeList': case 'FixedSizeList': return canHash(t.item.type);
    case 'Map': return canHash(t.entries.type);
    case 'Struct': return t.fields.every((f) => canHash(f.type));
    default: return true;
  }
}
const belongs = (cols: readonly ColumnExpr[], s: DFSchema): boolean => cols.every((c) => s.has(c.relation, c.name));
/** Orders the two sides of an equality as (left input, right input), or null when either side mixes inputs or has no columns. */
export function equiPair(a: Expr, b: Expr, l: DFSchema, r: DFSchema): JoinPair | null {
  const ca = columnsOf(a), cb = columnsOf(b);
  if (ca.length === 0 || cb.length === 0) return null;
  if (belongs(ca, l) && belongs(cb, r)) return [a, b];
  return belongs(cb, l) && belongs(ca, r) ? [b, a] : null;
}
/** Joins on any condition. */
export function joinOn(l: LogicalPlan, r: LogicalPlan, type: JoinType, on: Expr | null): Join {
  const f = on === null ? null : normalizeWith(on, [[l.schema, r.schema]], [...usingKeys(l), ...usingKeys(r)]);
  if (type !== 'Inner' && f === null) throw planErr('join condition should not be empty');
  return new Join(l, r, { type, filter: f });
}
const normalizeKey = (p: LogicalPlan, c: ColumnExpr): ColumnExpr => new Normalizer(p).column(c);
/** Joins on pairs of columns, written in either order. */
export function joinColumns(l: LogicalPlan, r: LogicalPlan, type: JoinType, pairs: readonly (readonly [ColumnExpr, ColumnExpr])[], filterExpr: Expr | null = null, nullEqualsNull = false): Join {
  const f = filterExpr === null ? null : normalizeWith(filterExpr, [[l.schema, r.schema]]);
  const inL = (c: ColumnExpr): boolean => l.schema.hasExact(c.relation, c.name), inR = (c: ColumnExpr): boolean => r.schema.hasExact(c.relation, c.name);
  const on = pairs.map(([a, b]): JoinPair => {
    if (a.relation !== null && b.relation !== null) return inR(a) && inL(b) ? [b, a] : inL(a) && inR(b) ? [a, b] : [normalizeKey(l, a), normalizeKey(r, b)];
    if (a.relation !== null) return inL(a) ? [a, normalizeKey(r, b)] : inR(a) ? [normalizeKey(l, b), a] : [normalizeKey(l, a), normalizeKey(r, b)];
    if (b.relation !== null) return inL(b) ? [b, normalizeKey(r, a)] : [normalizeKey(l, a), b];
    try { return [normalizeKey(l, a), normalizeKey(r, b)]; } catch { return [normalizeKey(l, b), normalizeKey(r, a)]; }
  });
  if (type !== 'Inner' && on.length === 0 && f === null) throw planErr('join condition should not be empty');
  return new Join(l, r, { type, on, filter: f, nullEqualsNull });
}
export function joinUsing(l: LogicalPlan, r: LogicalPlan, type: JoinType, keys: readonly ColumnExpr[]): LogicalPlan {
  const on: JoinPair[] = [];
  let f: Expr | null = null;
  const pairs = keys.map((k) => [normalize(k, l), normalize(k, r)] as const);
  for (const [a, b] of pairs) {
    if (canHash(typeOf(a, l.schema))) on.push([a, b]);
    else { const e = new BinaryExpr(a, '=', b); f = f === null ? e : new BinaryExpr(e, 'AND', f); }
  }
  if (on.length === 0) { if (f === null) throw planErr('filters should not be None here'); return filter(new Join(l, r), f); }
  return new Join(l, r, { type, on, filter: f, using: true });
}
export const crossJoin = (l: LogicalPlan, r: LogicalPlan): Join => new Join(l, r);

const MIRROR: Record<string, true> = { '<': true, '<=': true, '>': true, '>=': true };
function asofMatch(e: Expr): AsOfMatch {
  if (e.kind !== 'binary') throw planErr('ASOF MATCH_CONDITION must be a single comparison');
  if (!MIRROR[e.op]) throw planErr(`ASOF MATCH_CONDITION requires <, <=, >, or >=, found ${e.op}`);
  return { left: e.left, op: e.op, right: e.right };
}
function asof(l: LogicalPlan, r: LogicalPlan, on: readonly JoinPair[], m: AsOfMatch, using: boolean): AsOfJoin {
  const a = columnsOf(m.left), b = columnsOf(m.right);
  if (a.length === 0 || b.length === 0 || !belongs(a, l.schema) || !belongs(b, r.schema)) throw planErr('ASOF MATCH_CONDITION left operand must reference only the left input and right operand only the right input');
  const L = (e: Expr): Expr => normalizeWith(e, [[l.schema]]), R = (e: Expr): Expr => normalizeWith(e, [[r.schema]]);
  return new AsOfJoin(l, r, on.map(([x, y]): JoinPair => [L(x), R(y)]), { left: L(m.left), op: m.op, right: R(m.right) }, using);
}
export function asofOn(l: LogicalPlan, r: LogicalPlan, on: Expr | null, match: Expr): AsOfJoin {
  const pairs = on === null ? [] : conjuncts(on).map((e) => {
    if (e.kind !== 'binary' || e.op !== '=') throw planErr('ASOF ON accepts only equality conditions combined with AND');
    const p = equiPair(e.left, e.right, l.schema, r.schema);
    if (p === null) throw planErr('Each ASOF equality condition must compare one left expression with one right expression');
    return p;
  });
  return asof(l, r, pairs, asofMatch(match), false);
}
export const asofUsing = (l: LogicalPlan, r: LogicalPlan, keys: readonly ColumnExpr[], match: Expr): AsOfJoin =>
  asof(l, r, keys.map((k): JoinPair => [normalize(k, l), normalize(k, r)]), asofMatch(match), true);

// ---- set operations ----
export const union = (l: LogicalPlan, r: LogicalPlan, distinct: boolean, byName = false): LogicalPlan => {
  const u = byName ? Union.byName([l, r]) : new Union([l, r]);
  return distinct ? new Distinct(u) : u;
};
/** Gives both sides an alias when a column could not be told apart after joining them. */
export function requalify(l: LogicalPlan, r: LogicalPlan): [LogicalPlan, LogicalPlan] {
  for (const a of l.schema.fields) for (const b of r.schema.fields) {
    if (a.field.name === b.field.name && (a.qualifier === null || b.qualifier === null || a.qualifier.equals(b.qualifier))) return [alias(l, 'left'), alias(r, 'right')];
  }
  return [l, r];
}
export function intersectOrExcept(l: LogicalPlan, r: LogicalPlan, type: 'LeftSemi' | 'LeftAnti', all: boolean): LogicalPlan {
  if (l.schema.length !== r.schema.length) throw planErr(`INTERSECT/EXCEPT query must have the same number of columns. Left is ${l.schema.length} and right is ${r.schema.length}.`);
  const [a, b] = requalify(l, r);
  const columns = columnsIn(a.schema), keys = columns.map((c, i) => [c, columnAt(b.schema, i)] as const);
  if (!all) return joinColumns(new Distinct(a), b, type, keys, null, true);

  // Match the nth copy on the left to the nth copy on the right. Number rows
  // in the join's comparison types so values that become equal share a counter.
  const types = columns.map((_, i) => binarySignature(a.schema.field(i).type, '=', b.schema.field(i).type).lhs);
  const numbered = (p: LogicalPlan, name: string): Window => {
    while (a.schema.has(null, name) || b.schema.has(null, name)) name += '_';
    const by = columnsIn(p.schema).map((c, i) => castTo(c, types[i]!, p.schema));
    return window(p, [new WindowExpr({ window: rowNumber }, [], by).alias(name)]);
  };
  const left = numbered(a, '__set_left'), right = numbered(b, '__set_right'), n = columns.length;
  keys.push([columnAt(left.schema, n), columnAt(right.schema, n)]);
  return new Projection(columns, joinColumns(left, right, type, keys, null, true));
}

// ---- recursion ----
const digits = (t: DataType): readonly [number, number] | null => {
  switch (t.kind) {
    case 'Int8': case 'UInt8': return [3, 0]; case 'Int16': case 'UInt16': return [5, 0]; case 'Int32': case 'UInt32': return [10, 0]; case 'Int64': return [19, 0]; case 'UInt64': return [20, 0];
    default: return isDecimal(t) ? [(t as DecimalType).precision, (t as DecimalType).scale] : null;
  }
};
const WIDENS: Record<string, readonly string[]> = { Date32: ['Date64'], Utf8: ['LargeUtf8', 'Utf8View'], LargeUtf8: ['Utf8View'], Binary: ['LargeBinary', 'BinaryView'], LargeBinary: ['BinaryView'], FixedSizeBinary: ['Binary', 'BinaryView'] };
function recursiveTypeFits(from: DataType, into: DataType): boolean {
  if (typeEquals(from, into) || from.kind === 'Null') return true;
  if (isInteger(from) && isInteger(into)) return true;
  if (WIDENS[from.kind]?.includes(into.kind)) return true;
  if (!isNumeric(from) || !isNumeric(into)) return false;
  if (!isDecimal(into)) { const u = typeUnionCoercion(into, from); if (u === null || !typeEquals(u, into)) return false; }
  if (isDecimal(from) && isFloat(into)) return false;
  if (isDecimal(into)) {
    const a = digits(from), b = digits(into)!;
    return a !== null && b[1] >= a[1] && b[0] - b[1] >= a[0] - a[1];
  }
  const w = /^U?Int(\d+)$/.exec(from.kind), bits = w === null ? 0 : Number(w[1]);
  return !(bits >= 16 && into.kind === 'Float16') && !(bits >= 32 && into.kind === 'Float32') && !(bits >= 64 && into.kind === 'Float64');
}
/** Casts the columns of a plan to the types of a schema, keeping their names. */
export function coercePlan(p: LogicalPlan, to: DFSchema): LogicalPlan {
  const conv = (es: readonly Expr[], s: DFSchema): Expr[] => es.map((e, i) => {
    const t = to.field(i).type;
    if (typeEquals(typeOf(e, s), t)) return e;
    if (e.kind === 'alias') return new AliasExpr(castTo(e.expr, t, s), e.name);
    return e.kind === 'column' ? new AliasExpr(castTo(e, t, s), e.name) : castTo(e, t, s);
  });
  if (p.kind === 'projection') return new Projection(conv(p.exprs, p.input.schema), p.input);
  const es = conv(columnsIn(p.schema), p.schema);
  return es.every((e) => e.kind === 'column') ? p : new Projection(es, p);
}
export function recursive(name: string, start: LogicalPlan, step: LogicalPlan, distinct: boolean): RecursiveQuery {
  const a = start.schema, b = step.schema;
  if (a.length !== b.length) throw planErr(`Non-recursive term and recursive term must have the same number of columns (${a.length} != ${b.length})`);
  a.fields.forEach((f, i) => {
    const s = f.field.type, r = b.field(i).type;
    if (!recursiveTypeFits(r, s)) throw planErr(`Recursive CTE '${name}' column ${i + 1} has type ${typeToString(s)} in the non-recursive term but ${typeToString(r)} in the recursive term; cast the non-recursive term to the intended type`);
  });
  return new RecursiveQuery(name, start, coercePlan(step, a), distinct);
}

/** Reads a table; a view is replaced by its query. */
export function scan(table: TableRef, source: TableProvider, projection: readonly number[] | null = null, filters: readonly Expr[] = [], fetch: number | null = null): LogicalPlan {
  if (filters.length === 0 && source.logicalPlan !== undefined) {
    const p = source.logicalPlan;
    return alias(projection === null ? p : project(p, projection.map((i) => columnAt(p.schema, i))), table);
  }
  return new TableScan(table, source, projection, filters, fetch);
}

// ---- placeholders and names ----
/** Gives untyped placeholders the type of what they are compared with. */
export function inferPlaceholders(e: Expr, s: DFSchema): Expr {
  const fill = (x: Expr, other: Expr, os: DFSchema): Expr => {
    if (x.kind !== 'placeholder' || x.field !== null) return x;
    let f;
    try { f = fieldOf(other, os); } catch (err) { throw err instanceof DataFusionError ? err.context(`Can not find type of ${other} needed to infer type of ${x}`) : err; }
    return new PlaceholderExpr(x.id, f.withNullable(true));
  };
  const fromSubquery = (kind: string, x: Expr, q: SubqueryPlan): Expr => {
    const qs = q.plan.schema;
    if (qs.length !== 1) throw planErr(`${kind} should only return one column, but found ${qs.length}: ${qs.qualifiedNames().join(', ')}`);
    return fill(x, new ColumnExpr(null, qs.field(0).name), qs);
  };
  return mapUp(e, (x) => {
    switch (x.kind) {
      case 'binary': { const l = fill(x.left, x.right, s), r = fill(x.right, l, s); return l === x.left && r === x.right ? x : new BinaryExpr(l, x.op, r); }
      case 'between': { const l = fill(x.low, x.expr, s), h = fill(x.high, x.expr, s); return l === x.low && h === x.high ? x : new BetweenExpr(x.expr, x.negated, l, h); }
      case 'inList': return x.list.some((y) => y.kind === 'placeholder') ? new InListExpr(x.expr, x.list.map((y) => fill(y, x.expr, s)), x.negated) : x;
      case 'like': { const p = fill(x.pattern, x.expr, s); return p === x.pattern ? x : new LikeExpr(x.expr, p, x.negated, x.escape, x.caseInsensitive, x.similar); }
      case 'inSubquery': {
        const qs = x.subquery.plan.schema;
        if (tupleValues(x.expr, qs.length) !== null) return x.expr.kind === 'scalarFn' ? new InSubqueryExpr(new ScalarFnExpr(x.expr.func, x.expr.args.map((a, i) => fill(a, columnAt(qs, i), qs))), x.subquery, x.negated) : x;
        const y = fromSubquery('InSubquery', x.expr, x.subquery);
        return y === x.expr ? x : new InSubqueryExpr(y, x.subquery, x.negated);
      }
      case 'setComparison': { const y = fromSubquery('SetComparison', x.expr, x.subquery); return y === x.expr ? x : new SetComparisonExpr(y, x.op, x.quantifier, x.subquery); }
      default: return x;
    }
  });
}
/** Whether a node's expressions name its output columns, so that rewriting one must keep its name. */
export const namesOutput = (p: LogicalPlan): boolean => !(p.kind === 'filter' || p.kind === 'join' || p.kind === 'tableScan' || p.kind === 'limit' || p.kind === 'statement');
/** `after` under the name `before` had. */
export function keepName(before: Expr, after: Expr): Expr {
  if (before === after) return after;
  const a = outputColumn(before), b = outputColumn(after);
  return a.name === b.name && refEquals(a.relation, b.relation) ? after : new AliasExpr(after, a.name, a.relation);
}
export type { AggregateExpr };
export { columnText };
