import { typeUnionResolution } from '../arrow/coercion.ts';
import { planErr } from '../util/errors.ts';
import { inferPlaceholders, keepName, namesOutput } from './builder.ts';
import { DFSchema } from './schema.ts';
import { type Expr, type LiteralExpr, mapUp, some } from './expr.ts';
import { type LogicalPlan, mapPlanExprs, planUpAll, recompute, valuesPlan } from './plan.ts';

/** Values for `$1`, `$2`, ... in order, or by name for `$name`. */
export type Parameters = readonly LiteralExpr[] | ReadonlyMap<string, LiteralExpr>;
function valueOf(id: string, params: Parameters): LiteralExpr {
  const name = id.slice(1);
  if (!Array.isArray(params)) {
    const v = (params as ReadonlyMap<string, LiteralExpr>).get(name);
    if (v === undefined) throw planErr(`No value found for placeholder with name ${id}`);
    return v;
  }
  if (id === '') throw planErr('Empty placeholder id');
  if (!/^\+?\d+$/.test(name)) throw planErr(`Failed to parse placeholder id: ${name === '' ? 'cannot parse integer from empty string' : 'invalid digit found in string'}`);
  const v = (params as readonly LiteralExpr[])[Number(name) - 1];
  if (v === undefined) throw planErr(`No value found for placeholder with id ${id}`);
  return v;
}
/** Puts values in place of the parameters of a plan and works out its types again. */
export function replaceParameters(plan: LogicalPlan, params: Parameters): LogicalPlan {
  return planUpAll(plan, (p) => {
    const ins = p.inputs(), schema = ins.length === 0 ? p.schema : ins.length === 1 ? ins[0]!.schema : ins.reduce((s, i) => (s.length === 0 ? i.schema : s.merge(i.schema)), DFSchema.empty());
    const q = mapPlanExprs(p, (e: Expr) => {
      if (!some(e, (x) => x.kind === 'placeholder')) return e;
      const typed = inferPlaceholders(e, schema);
      const out = mapUp(typed, (x) => (x.kind === 'placeholder' ? valueOf(x.id, params) : x));
      return namesOutput(p) ? keepName(typed, out) : out;
    });
    return q.kind === 'values' ? valuesPlan(q.rows, typeUnionResolution) : recompute(q);
  });
}
