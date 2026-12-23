// Ported from Apache DataFusion's cse.rs and common_subexpr_eliminate.rs (Apache-2.0).
import type { Operator } from '../arrow/coercion.ts';
import { columnAt, columnsIn, keepName } from '../logical/builder.ts';
import { AliasExpr, ColumnExpr, type Expr, nodeKey } from '../logical/expr.ts';
import { Aggregate, Filter, GROUPING_ID, type LogicalPlan, Projection, Sort, Window, mapInputs, mapPlanExprs, mapSubqueries, refreshDeps, samePlan, subqueriesOf, withSchema } from '../logical/plan.ts';
import { outputColumn } from '../logical/types.ts';
import type { OptimizeContext, OptimizerRule } from './rule.ts';
import { placementOf } from './utils.ts';

const PREFIX = '__common_expr';
const COMMUTES: ReadonlySet<Operator> = new Set<Operator>(['+', '*', '&', '|', 'BIT_XOR', '=', '!=']);
/** What is known of a subtree: a name that equal subtrees share, and whether it may be computed once for all of them. */
interface Tree { readonly id: string; readonly pure: boolean }
type Seen = 'once' | 'maybe' | 'common';
interface Shared { readonly expr: Expr; readonly alias: string }

/** Which children may not be evaluated for a row, by position. Null when all of them always are. */
function lazyChildren(e: Expr): ((i: number) => boolean) | null {
  switch (e.kind) {
    case 'scalarFn': { const s = e.func.shortCircuits; return s ? (i) => s === true || i > 0 : null; }
    case 'binary': return e.op === 'AND' || e.op === 'OR' ? (i) => i === 1 : null;
    case 'case': { const n = e.operand ? 2 : 1; return (i) => i >= n; }
    case 'aggregate': return e.filter ? (i) => i !== e.args.length : null;
    case 'window': return e.filter ? (i) => i < e.args.length : null;
    default: return null;
  }
}
const impure = (e: Expr): boolean => e.kind === 'lambda' || e.kind === 'lambdaVar' || (e.kind === 'scalarFn' && e.func.signature.volatility === 'volatile') || (e.kind === 'higherOrder' && e.func.volatility === 'volatile');
/** Kinds that cost nothing to repeat, or that this rule cannot move into a projection. */
const SKIPPED: ReadonlySet<Expr['kind']> = new Set<Expr['kind']>(['literal', 'column', 'variable', 'alias', 'wildcard', 'lambda', 'lambdaVar', 'window']);

/**
 * Finds subtrees that occur more than once and are surely evaluated for a row at least once, and replaces them by
 * columns. Returns null when there are none.
 */
function share(lists: readonly (readonly Expr[])[], ctx: OptimizeContext, aggregates = false): { shared: Shared[]; lists: Expr[][] } | null {
  const trees = new Map<Expr, Tree>(), names = new Map<string, string>(), seen = new Map<string, Seen>();
  let found = false;
  const counts = (e: Expr): boolean => trees.get(e)!.pure && !SKIPPED.has(e.kind) && (aggregates || e.kind !== 'aggregate') && placementOf(e) !== 'leaf';
  const describe = (e: Expr): void => {
    if (trees.has(e)) return;
    const id = (x: Expr): string => trees.get(x)!.id;
    const swap = e.kind === 'binary' && COMMUTES.has(e.op) && id(e.left) > id(e.right), key = swap ? `(${id(e.right)} ${e.op} ${id(e.left)})` : nodeKey(e, id);
    let name = names.get(key);
    if (name === undefined) names.set(key, (name = String(names.size)));
    trees.set(e, { id: name, pure: !impure(e) && e.children().every((c) => trees.get(c)!.pure) });
  };
  const visit = (e: Expr, lazy: boolean): void => {
    const some = lazy ? null : lazyChildren(e);
    const c = e.children();
    for (let i = 0; i < c.length; i++) visit(c[i]!, lazy || some?.(i) === true);
    describe(e);
    if (!counts(e)) return;
    const { id } = trees.get(e)!, s = seen.get(id);
    if (s === undefined) seen.set(id, lazy ? 'maybe' : 'once');
    else if (s === 'once' || (s === 'maybe' && !lazy)) { seen.set(id, 'common'); found = true; }
  };
  for (const l of lists) for (const e of l) visit(e, false);
  if (!found) return null;

  const shared = new Map<string, Shared>();
  const replace = (e: Expr, named: boolean): Expr => {
    if (counts(e)) {
      const { id } = trees.get(e)!;
      if (seen.get(id) === 'common') {
        let s = shared.get(id);
        if (s === undefined) shared.set(id, (s = { expr: e, alias: ctx.alias(PREFIX) }));
        const c = new ColumnExpr(null, s.alias);
        return named ? c : new AliasExpr(c, e.outName);
      }
    }
    const old = e.children();
    let changed = false;
    const now: Expr[] = [];
    for (const c of old) { const x = replace(c, named || e.kind === 'alias'); if (x !== c) changed = true; now.push(x); }
    return changed ? e.withChildren(now) : e;
  };
  const out = lists.map((l) => l.map((e) => replace(e, false)));
  return { shared: [...shared.values()], lists: out };
}
/** The input with a column for each shared expression in front of its own columns. */
function withShared(input: LogicalPlan, shared: readonly Shared[]): Projection {
  const used = new Set(shared.map((s) => s.alias)), out: Expr[] = shared.map((s) => new AliasExpr(s.expr, s.alias));
  input.schema.fields.forEach((_, i) => { const c = columnAt(input.schema, i), n = String(c); if (!used.has(n)) { used.add(n); out.push(c); } });
  return new Projection(out, input);
}

function eliminate(p: LogicalPlan, ctx: OptimizeContext): LogicalPlan {
  const q = eliminateNode(p, ctx);
  return q.schema.equals(p.schema) || samePlan(p, q) ? q : new Projection(columnsIn(p.schema), q);
}
function eliminateNode(p: LogicalPlan, ctx: OptimizeContext): LogicalPlan {
  switch (p.kind) {
    case 'projection': return unary(p.exprs, p.input, ctx, p, (es, input) => new Projection(es, input));
    case 'sort': return unary(p.expressions(), p.input, ctx, p, (es, input) => new Sort(p.keys.map((k, i) => k.withExpr(es[i]!)), input, p.fetch));
    case 'filter': return unary([p.predicate], p.input, ctx, p, ([e], input) => new Filter(e!, input));
    case 'window': return windows(p, ctx);
    case 'aggregate': return aggregate(p, ctx);
    default: {
      const q = subqueriesOf(p).length === 0 ? p : mapPlanExprs(p, (e) => mapSubqueries(e, (s) => (s.outerRefs.length > 0 ? s : s.withPlan(eliminate(s.plan, ctx)))));
      return mapInputs(q, (x) => eliminate(x, ctx));
    }
  }
}
function unary(es: readonly Expr[], input: LogicalPlan, ctx: OptimizeContext, old: LogicalPlan, make: (es: readonly Expr[], input: LogicalPlan) => LogicalPlan): LogicalPlan {
  const r = share([es], ctx), below = eliminate(r === null ? input : withShared(input, r.shared), ctx);
  return r === null && samePlan(below, input) ? mapInputs(old, () => below) : make(r === null ? es : r.lists[0]!, below);
}
/** Windows on top of each other are one group: what they share is computed below all of them. */
function windows(w: Window, ctx: OptimizeContext): LogicalPlan {
  const group: Window[] = [];
  let input: LogicalPlan = w;
  while (input.kind === 'window') { group.push(input); input = input.input; }
  const r = share(group.map((x) => x.exprs), ctx), below = eliminate(r === null ? input : withShared(input, r.shared), ctx);
  if (r === null && below === input) return w;
  return group.reduceRight<LogicalPlan>((p, x, i) => (r === null ? withSchema(new Window(x.exprs, p), x.schema) : new Window(r.lists[i]!.map((e, j) => keepName(x.exprs[j]!, e)), p)), below);
}
/** First shares what goes into group keys and aggregates, then aggregates that are computed twice. */
function aggregate(a: Aggregate, ctx: OptimizeContext): LogicalPlan {
  const r = share([a.group, a.aggs], ctx), input = eliminate(r === null ? a.input : withShared(a.input, r.shared), ctx), group = r === null ? a.group : r.lists[0]!, aggs = r === null ? a.aggs : r.lists[1]!;
  const named = (e: Expr, i: number): Expr => (r === null ? e : keepName(a.aggs[i]!, e));
  const twice = share([aggs], ctx, true);
  if (twice === null) return r !== null ? new Aggregate(input, group, aggs.map(named)) : input === a.input ? refreshDeps(a) : new Aggregate(input, group, aggs, a.schema);
  const computed: Expr[] = twice.shared.map((s) => new AliasExpr(s.expr, s.alias)), out: Expr[] = [];
  for (const g of group) {
    if (g.kind === 'groupingSet') out.push(...g.distinct().map(outputColumn), new ColumnExpr(null, GROUPING_ID));
    else out.push(outputColumn(g));
  }
  twice.lists[0]!.forEach((e, i) => {
    if (e !== aggs[i]) { out.push(e); return; }
    const x = named(e, i);
    if (x.kind === 'alias') { computed.push(new AliasExpr(x.expr, x.name)); out.push(new ColumnExpr(null, x.name)); return; }
    const alias = ctx.alias(PREFIX);
    computed.push(new AliasExpr(x, alias));
    out.push(new AliasExpr(new ColumnExpr(null, alias), String(outputColumn(x))));
  });
  return new Projection(out, new Aggregate(input, group, computed));
}

/** Computes expressions that a node uses several times once, in a projection below it. */
export const eliminateCommonExpressions: OptimizerRule = { name: 'common_sub_expression_eliminate', order: null, rewrite: eliminate };
