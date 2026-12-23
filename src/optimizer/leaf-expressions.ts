// Ported from Apache DataFusion's extract_leaf_expressions.rs (Apache-2.0).
import { columnAt, columnsIn } from '../logical/builder.ts';
import { AliasExpr, ColumnExpr, type Expr, columnsOf, exprKey, isVolatile, mapDown, some, unalias, walk } from '../logical/expr.ts';
import { type LogicalPlan, Projection, Union, mapInputs, mapPlanExprs, mapSubqueries, subqueriesOf, visitPlan, withSchema } from '../logical/plan.ts';
import type { DFSchema } from '../logical/schema.ts';
import type { OptimizeContext, OptimizerRule } from './rule.ts';
import { nameMap, placementOf, readsOnly, replaceNames } from './utils.ts';

const PREFIX = '__datafusion_extracted';
const isExtracted = (e: Expr): e is AliasExpr => e.kind === 'alias' && e.name.startsWith(PREFIX);
/** Whether a projection only passes columns on and computes extracted expressions. */
export const isExtraction = (es: readonly Expr[]): boolean => es.some(isExtracted) && es.every((e) => e.kind === 'column' || isExtracted(e));
const hasLeaf = (es: readonly Expr[]): boolean => es.some((e) => some(e, (x) => placementOf(x) === 'leaf'));
/** The column that an output column passes on under its own name. */
const passedOn = (e: Expr): ColumnExpr | null => (e.kind === 'column' ? e : e.kind === 'alias' && e.expr.kind === 'column' && e.expr.name === e.name ? e.expr : null);

/** What a projection near the scan has to compute, and the columns it has to pass on besides. */
interface Pull { readonly pairs: readonly AliasExpr[]; readonly columns: readonly ColumnExpr[] }
/** Collects what is taken out of expressions over one input. */
class Extractor {
  readonly input: DFSchema;
  private readonly ctx: OptimizeContext;
  private readonly taken = new Map<string, AliasExpr>();
  private readonly needed = new Map<string, ColumnExpr>();
  constructor(input: DFSchema, ctx: OptimizeContext) { this.input = input; this.ctx = ctx; }
  need(c: ColumnExpr): void { const k = exprKey(c); if (!this.needed.has(k)) this.needed.set(k, c); }
  /** Keeps an expression that was extracted before, under its name. */
  keep(e: AliasExpr): void { columnsOf(e).forEach((c) => this.need(c)); this.taken.set(exprKey(e), e); }
  take(e: Expr): ColumnExpr {
    const k = exprKey(e);
    let a = this.taken.get(k);
    if (a === undefined) { columnsOf(e).forEach((c) => this.need(c)); this.taken.set(k, (a = new AliasExpr(e, this.ctx.alias(PREFIX)))); }
    return new ColumnExpr(null, a.name);
  }
  get pull(): Pull { return { pairs: [...this.taken.values()], columns: [...this.needed.values()] }; }
}
/** The one schema that has all columns of an expression, or -1. */
function owner(e: Expr, inputs: readonly DFSchema[]): number {
  let found = -1;
  for (let i = 0; i < inputs.length; i++) if (readsOnly(e, inputs[i]!)) { if (found >= 0) return -1; found = i; }
  return found;
}
/** Replaces leaf expressions by columns and notes which other columns are read. */
function extract(e: Expr, from: readonly Extractor[]): Expr {
  const inputs = from.map((x) => x.input);
  return mapDown(e, (x) => {
    if (x.kind === 'alias') return isExtracted(x) ? { stop: x } : x;
    const leaf = x.kind !== 'column' && placementOf(x) === 'leaf', i = leaf || x.kind === 'column' ? owner(x, inputs) : -1;
    if (i < 0) return x;
    if (leaf) return { stop: from[i]!.take(x) };
    from[i]!.need(x as ColumnExpr);
    return x;
  });
}
const namesWhere = (p: Projection, f: (e: Expr) => boolean): Set<string> => new Set(p.exprs.flatMap((e, i) => (f(e) ? [String(columnAt(p.schema, i))] : [])));
/** Whether merging expressions into a projection would compute one of its volatile columns again. */
function repeatsVolatile(es: readonly Expr[], input: LogicalPlan): boolean {
  if (input.kind !== 'projection') return false;
  const names = namesWhere(input, isVolatile);
  return names.size > 0 && es.some((e) => some(e, (x) => x.kind === 'column' && names.has(String(x))));
}
/** Whether merging into a projection would compute one of its costly columns more than once. */
function repeatsWork({ pairs, columns }: Pull, input: LogicalPlan): boolean {
  if (input.kind !== 'projection') return false;
  const names = namesWhere(input, (e) => placementOf(e) === 'keep'), used = new Set<string>();
  const again = (c: ColumnExpr): boolean => { const n = String(c); if (used.has(n)) return true; if (names.has(n)) used.add(n); return false; };
  return names.size > 0 && [...pairs, ...columns].some((e) => columnsOf(e).some(again));
}
/** A projection that computes the pairs and passes on what its input has. One on top of a projection is merged into it. */
function project({ pairs, columns }: Pull, p: LogicalPlan): Projection {
  if (p.kind !== 'projection') return new Projection([...pairs, ...columnsIn(p.schema)], p);
  const out = [...p.exprs], had = new Map(p.exprs.filter(isExtracted).map((e) => [exprKey(e.expr), e.name])), by = nameMap(p.schema, p.exprs.map(unalias));
  for (const a of pairs) { const e = replaceNames(a.expr, by); if (had.get(exprKey(e)) !== a.name) out.push(new AliasExpr(e, a.name)); }
  const below = p.input.schema, names = new Set(p.schema.fields.map((f) => f.field.name));
  const passed = new Set(p.exprs.flatMap((e) => { const c = passedOn(e), b = c && resolve(below, c); return b ? [exprKey(b)] : []; }));
  for (const c of columns) {
    if (names.has(c.name)) continue;
    const e = by.get(String(c)) ?? c, b = e.kind === 'column' ? resolve(below, e) : null;
    if (b !== null && !passed.has(exprKey(b)) && !names.has(b.name)) out.push(b);
  }
  return new Projection(out, p.input);
}
/** The column of a schema that a reference means, or null when there is none or it is not clear which. */
function resolve(s: DFSchema, c: ColumnExpr): ColumnExpr | null {
  const all = s.matching(c.relation, c.name), bare = all.length > 1 && c.relation === null ? all.filter((i) => s.fields[i]!.qualifier === null) : null;
  const i = bare === null ? all[0] : bare.length === 1 ? bare[0] : undefined;
  return i === undefined ? null : columnAt(s, i);
}

// ---- extract_leaf_expressions ----
function extractFrom(p: LogicalPlan, ctx: OptimizeContext): LogicalPlan {
  if (p.kind !== 'aggregate' && p.kind !== 'filter' && p.kind !== 'sort' && p.kind !== 'limit' && p.kind !== 'join') return p;
  const es = p.expressions(), inputs = p.inputs();
  if (!hasLeaf(es) || inputs.some((x) => repeatsVolatile(es, x))) return p;
  const from = inputs.map((x) => new Extractor(x.schema, ctx)), now = es.map((e) => extract(e, from));
  if (now.every((e, i) => e === es[i])) return p;
  return restore(p.schema, p.rebuild(now, inputs.map((x, i) => { const { pull } = from[i]!; return pull.pairs.length === 0 ? x : project(pull, x); })));
}
function extractAll(p: LogicalPlan, ctx: OptimizeContext): LogicalPlan {
  const q = extractFrom(p, ctx), r = subqueriesOf(q).length === 0 ? q : mapPlanExprs(q, (e) => mapSubqueries(e, (s) => s.withPlan(extractAll(s.plan, ctx))));
  return withSchema(mapInputs(r, (x) => extractAll(x, ctx)), q.schema);
}
/** Gives a plan the columns and names of the original schema again. */
function restore(s: DFSchema, p: LogicalPlan): LogicalPlan {
  if (s.length !== p.schema.length) return new Projection(columnsIn(s), p);
  const old = columnsIn(s), now = columnsIn(p.schema), same = old.map((c, i) => exprKey(c) === exprKey(now[i]!));
  return same.every(Boolean) ? p : new Projection(old.map((c, i) => (same[i] ? c : new AliasExpr(now[i]!, c.name, c.relation))), p);
}
/** Makes sure that new names differ from those that earlier passes gave. */
function skipUsedNames(p: LogicalPlan, ctx: OptimizeContext): void {
  visitPlan(p, (x) => { for (const e of x.expressions()) walk(e, (y) => { if (isExtracted(y)) { const id = /^_(\d+)$/.exec(y.name.slice(PREFIX.length)); if (id) ctx.reserveAlias(Number(id[1])); } }); });
}

// ---- push_down_leaf_projections ----
/** Splits a projection into one that computes leaf expressions as far down as possible and one for the rest. Null when nothing moves. */
function pushProjection(p: Projection, ctx: OptimizeContext): LogicalPlan | null {
  if (!p.exprs.some(isExtracted) && !hasLeaf(p.exprs)) return null;
  const { input, schema } = p, from = new Extractor(input.schema, ctx);
  let found = false, whole = true;
  const top = p.exprs.map((e, i): Expr => {
    const c = passedOn(e);
    if (c !== null) { from.need(c); return e; }
    if (isExtracted(e)) { from.keep(e); return new ColumnExpr(null, e.name); }
    const x = extract(e, [from]), { qualifier, field: { name } } = schema.fields[i]!;
    whole = false;
    found ||= x !== e;
    return (x.kind === 'column' ? x.name : x.outName) === name ? x : new AliasExpr(x, name, qualifier);
  });
  const { pull } = from;
  if (pull.pairs.length === 0 || repeatsVolatile(pull.pairs, input) || repeatsWork(pull, input)) return null;
  const moved = input.kind === 'projection' && whole ? merge(pull, input, ctx) : pushInto(pull, input, ctx);
  // An extraction by itself gets through nodes that the whole projection cannot pass. If it does not, all stays as it was.
  const base = moved ?? (found ? pushProjection(project(pull, input), ctx) : null);
  if (base === null) return null;
  const names = new Set(base.schema.fields.map((f) => f.field.name)), wanted = new Set(schema.fields.map((f) => f.field.name));
  const same = names.size === wanted.size && [...wanted].every((n) => names.has(n)) && top.every((e) => passedOn(e) !== null);
  return same ? base : new Projection(top, base);
}
function merge(pull: Pull, input: Projection, ctx: OptimizeContext): LogicalPlan {
  const p = project(pull, input);
  return (isExtraction(p.exprs) ? pushProjection(p, ctx) : null) ?? p;
}
/** Computes the pairs in the inputs of a node, if its output then has them. */
function pushInto(pull: Pull, p: LogicalPlan, ctx: OptimizeContext): LogicalPlan | null {
  const inputs = p.inputs();
  // UNNEST may give a column another value under the same name.
  if (inputs.length === 0 || p.kind === 'unnest') return null;
  const parts = p.kind === 'union' ? inputs.map((x) => renamed(pull, p.schema, x.schema)) : route(p.kind === 'subqueryAlias' ? renamed(pull, p.schema, p.input.schema) : pull, inputs.map((x) => x.schema));
  if (parts === null || parts.every((x) => x.pairs.length === 0)) return null;
  const now: LogicalPlan[] = [];
  for (const [i, x] of inputs.entries()) {
    const part = parts[i]!;
    if (part.pairs.length === 0) { now.push(x); continue; }
    if (repeatsVolatile(part.pairs, x)) return null;
    const q = project(part, x);
    if (!hasAll(q.schema, part.pairs)) return null;
    const pushed = pushProjection(q, ctx) ?? q;
    now.push(p.kind === 'union' ? inOrder(pushed, part) : pushed);
  }
  const first = now[0]!.schema, q = p.kind === 'union' ? new Union(now, first.length === p.schema.length ? p.schema : first) : p.rebuild(p.expressions(), now);
  return hasAll(q.schema, pull.pairs) ? q : null;
}
const hasAll = (s: DFSchema, pairs: readonly AliasExpr[]): boolean => pairs.every((a) => s.has(null, a.name));
/** Which input computes and passes on what. Null when something needs several inputs or could come from more than one. */
function route(pull: Pull, inputs: readonly DFSchema[]): Pull[] | null {
  const parts = inputs.map(() => ({ pairs: [] as AliasExpr[], columns: [] as ColumnExpr[] }));
  for (const a of pull.pairs) { const i = owner(a.expr, inputs); if (i < 0) return null; parts[i]!.pairs.push(a); }
  for (const c of pull.columns) { const i = owner(c, inputs); if (i < 0) return null; parts[i]!.columns.push(c); }
  return parts;
}
/** The same in terms of another schema with the same column positions. */
function renamed({ pairs, columns }: Pull, s: DFSchema, to: DFSchema): Pull {
  const by = nameMap(s, to);
  return { pairs: pairs.map((a) => new AliasExpr(replaceNames(a.expr, by), a.name)), columns: columnsOf(columns.map((c) => by.get(String(c)) ?? c)) };
}
/** All inputs of a UNION must have the extracted columns at the same positions. */
function inOrder(p: LogicalPlan, { pairs, columns }: Pull): LogicalPlan {
  const out = [...pairs.map((a) => new ColumnExpr(null, a.name)), ...columns], f = p.schema.fields;
  return f.length === out.length && out.every((c, i) => f[i]!.field.name === c.name) ? p : new Projection(out, p);
}

const enabled = (ctx: OptimizeContext): boolean => ctx.config.bool('optimizer.enable_leaf_expression_pushdown');
/** Moves cheap expressions that reduce data, such as reading a struct field, out of filters, joins and sorts into projections below them. */
export const extractLeafExpressions: OptimizerRule = {
  name: 'extract_leaf_expressions',
  order: null,
  rewrite(p, ctx) {
    if (!enabled(ctx)) return p;
    skipUsedNames(p, ctx);
    return extractAll(p, ctx);
  },
};
/** Moves such projections towards the scans. */
export const pushDownLeafProjections: OptimizerRule = {
  name: 'push_down_leaf_projections',
  order: 'topDown',
  rewrite: (p, ctx) => (p.kind === 'projection' && enabled(ctx) ? (pushProjection(p, ctx) ?? p) : p),
};
