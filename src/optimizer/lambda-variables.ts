// Ported from Apache DataFusion's higher_order_function.rs (Apache-2.0).
import { Field } from '../arrow/datatype.ts';
import { type Expr, HigherOrderExpr, LambdaExpr, LambdaVarExpr, mapChildren, some } from '../logical/expr.ts';
import { mapPlanExprs, planUpAll } from '../logical/plan.ts';
import type { DFSchema } from '../logical/schema.ts';
import { coerceHigherOrder, fieldOf } from '../logical/types.ts';
import type { FieldOrLambda } from '../functions/types.ts';
import { planErr } from '../util/errors.ts';
import type { AnalyzerRule } from './analyzer.ts';
import { exprSchema } from './utils.ts';

type Scope = ReadonlyMap<string, Field>;
const MAX_STEPS = 256;
/** Gives every lambda variable the field its function passes, which changes when the arguments are cast. */
export function bindLambdas(e: Expr, s: DFSchema): Expr { return some(e, (x) => x.kind === 'higherOrder') ? bind(e, s, new Map()) : e; }
function bind(e: Expr, s: DFSchema, vars: Scope): Expr {
  if (e.kind === 'lambdaVar') {
    const f = vars.get(e.name)?.withName(e.name);
    if (f === undefined) throw planErr(`missing field of lambda variable ${e.name} while resolving`);
    return e.field !== null && e.field.equals(f) ? e : new LambdaVarExpr(e.name, f);
  }
  return e.kind === 'higherOrder' ? bindCall(e, s, vars) : mapChildren(e, (c) => bind(c, s, vars));
}
function bindCall(e: HigherOrderExpr, s: DFSchema, vars: Scope): Expr {
  const args = e.args.map((a) => (a.kind === 'lambda' ? a : bind(a, s, vars)));
  const fields = coerceHigherOrder(e.func, args.map((a): FieldOrLambda => (a.kind === 'lambda' ? { lambda: new Field('', { kind: 'Null' }, true) } : { field: fieldOf(a, s) })));
  const values = fields.flatMap((f) => ('field' in f ? [f.field] : [])), lambdas = args.filter((a) => a.kind === 'lambda');
  // What a body returns can decide the fields of its own parameters, so go on until nothing changes.
  let returns: readonly (Field | null)[] = lambdas.map(() => null), bound: readonly LambdaExpr[] = lambdas;
  for (let step = 0; ; step++) {
    if (step > MAX_STEPS) throw planErr(`${e.func.name} lambda_parameters called ${MAX_STEPS} times without completion`);
    const params = e.func.lambdaParameters(values, step, returns);
    bound = lambdas.map((l, i) => {
      const ps = params[i]!;
      if (l.params.length > ps.length) throw planErr(`${e.func.name} lambda defined ${l.params.length} params (${l.params.join(', ')}), but only ${ps.length} supported`);
      const body = bind(l.body, s, new Map([...vars, ...l.params.map((n, j) => [n, ps[j]!] as const)]));
      return body === l.body ? l : new LambdaExpr(l.params, body);
    });
    const next = bound.map((l) => fieldOf(l.body, s)), same = next.every((n, i) => returns[i]?.equals(n) === true);
    returns = next;
    if (same) break;
  }
  let k = 0;
  const out = args.map((a) => (a.kind === 'lambda' ? bound[k++]! : a));
  return out.every((a, i) => a === e.args[i]) ? e : new HigherOrderExpr(e.func, out);
}
/** Works out the fields of lambda variables again after arguments were cast. */
export const resolveLambdaVariables: AnalyzerRule = {
  name: 'resolve_lambda_variables',
  analyze: (plan) => planUpAll(plan, (p) => mapPlanExprs(p, (e) => bindLambdas(e, exprSchema(p)))),
};
