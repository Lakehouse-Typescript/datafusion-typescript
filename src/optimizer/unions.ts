// Ported from Apache DataFusion's optimize_unions.rs and unions_to_filter.rs (Apache-2.0).
import { typeEquals } from '../arrow/datatype.ts';
import type { TableProvider } from '../catalog/provider.ts';
import { coercePlan, columnsIn, filter, union } from '../logical/builder.ts';
import { type Expr, literal, orAll } from '../logical/expr.ts';
import { Distinct, type LogicalPlan, Projection, SubqueryAlias, Union, planSome, planUpAll } from '../logical/plan.ts';
import type { DFSchema } from '../logical/schema.ts';
import type { OptimizerRule } from './rule.ts';
import { isRepeatable } from './utils.ts';

/** The inputs of a nested UNION ALL, each below the projection that was on top of it; any other plan alone. */
function branches(p: LogicalPlan): readonly LogicalPlan[] {
  if (p.kind === 'union') return p.plans;
  if (p.kind === 'projection' && p.input.kind === 'union') return p.input.plans.map((i) => new Projection(p.exprs, i, p.schema));
  return [p];
}
/** The plan with the types of the union. Its columns get back their own names, which type coercion replaced by the union's. */
function coerced(p: LogicalPlan, to: DFSchema): LogicalPlan {
  const q = coercePlan(p, to);
  return p.kind === 'projection' && q.kind === 'projection' && q.exprs.every((e, i) => e === p.exprs[i]) && q.schema.equals(p.schema) ? p : q;
}
function flatten(u: Union, inputs: readonly LogicalPlan[]): Union {
  const s = u.schema, sameTypes = (p: LogicalPlan): boolean => p.schema.fields.every((f, i) => typeEquals(f.field.type, s.field(i).type));
  // Inputs of a union of the same types went through this already. Without the shortcut a long chain would take quadratic time.
  const plans = inputs.flatMap((p) => (p.kind === 'union' && sameTypes(p) ? p.plans : branches(p).map((x) => coerced(x, s))));
  return plans.length === u.plans.length && plans.every((p, i) => p === u.plans[i]) ? u : new Union(plans, s);
}
/** Merges nested unions into one, and drops a union of one input. */
export const optimizeUnions: OptimizerRule = {
  name: 'optimize_unions',
  order: 'bottomUp',
  rewrite(p) {
    if (p.kind === 'union') return p.plans.length === 1 ? p.plans[0]! : flatten(p, p.plans);
    if (p.kind !== 'distinct' || p.input.kind !== 'union') return p;
    const u = flatten(p.input, p.input.plans.map((i) => (i.kind === 'distinct' ? i.input : i)));
    return u === p.input ? p : new Distinct(u);
  },
};

type Wrapper = Projection | SubqueryAlias;
/** One input of a union: a source, the rows it takes from it, and the projections and aliases around that, outermost first. */
interface Branch { readonly source: LogicalPlan; readonly predicate: Expr; readonly wrappers: readonly Wrapper[] }

function branchOf(p: LogicalPlan): Branch | null {
  const wrappers: Wrapper[] = [];
  while (p.kind === 'projection' || p.kind === 'subqueryAlias') { wrappers.push(p); p = p.input; }
  if (!wrappers.every((w) => w.expressions().every(isRepeatable)) || p.kind === 'limit' || p.kind === 'sort') return null;
  if (p.kind === 'filter' && !isRepeatable(p.predicate)) return null;
  const [source, predicate] = p.kind === 'filter' ? [p.input, p.predicate] : [p, literal(true)];
  return planSome(source, (x) => !x.expressions().every(isRepeatable)) ? null : { source, predicate, wrappers };
}
const wrap = (p: LogicalPlan, ws: readonly Wrapper[]): LogicalPlan =>
  ws.reduceRight<LogicalPlan>((q, w) => (w.kind === 'projection' ? new Projection(w.exprs, q, w.schema) : new SubqueryAlias(q, w.alias)), p);
const tablesOf = (p: LogicalPlan): readonly TableProvider[] => (p.kind === 'tableScan' ? [p.source] : p.inputs().flatMap(tablesOf));

/** Reads each source once, with the conditions of its branches joined by OR. Null when no two branches share a source. */
function mergeBranches(u: Union): LogicalPlan | null {
  interface Group { readonly first: Branch; readonly tables: readonly TableProvider[]; readonly predicates: Expr[] }
  const groups: Group[] = [], byKey = new Map<string, Group[]>();
  for (const input of u.plans) {
    const b = branchOf(input);
    if (b === null) return null;
    const key = wrap(b.source, b.wrappers).fingerprint(), tables = tablesOf(b.source);
    let same = byKey.get(key);
    if (same === undefined) byKey.set(key, (same = []));
    const g = same.find((x) => x.tables.every((t, i) => t === tables[i]));
    if (g !== undefined) { g.predicates.push(b.predicate); continue; }
    const added = { first: b, tables, predicates: [b.predicate] };
    same.push(added); groups.push(added);
  }
  if (groups.length === u.plans.length) return null;
  return groups.map(({ first, predicates }) => {
    const p = coercePlan(wrap(filter(first.source, orAll(predicates)!), first.wrappers), u.schema);
    return p.schema.equals(u.schema) ? p : new Projection(columnsIn(p.schema), p, u.schema);
  }).reduce((l, r) => union(l, r, false));
}
const hasDistinct = (p: LogicalPlan): boolean => p.kind === 'distinct' || p.inputs().some(hasDistinct);
/** `SELECT .. WHERE a UNION SELECT .. WHERE b` over the same rows reads them once `WHERE a OR b`. */
export const unionsToFilter: OptimizerRule = {
  name: 'unions_to_filter',
  order: null,
  rewrite(plan, { config }) {
    if (!config.bool('optimizer.enable_unions_to_filter') || !hasDistinct(plan)) return plan;
    return planUpAll(plan, (p) => {
      const merged = p.kind === 'distinct' && p.input.kind === 'union' ? mergeBranches(p.input) : null;
      return merged === null ? p : new Distinct(merged);
    });
  },
};
