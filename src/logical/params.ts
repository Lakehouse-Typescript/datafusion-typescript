import { typeUnionResolution } from '../arrow/coercion.ts';
import { type DataType, type ListType, isList } from '../arrow/datatype.ts';
import { Scalar, type Vector } from '../arrow/vector.ts';
import { planErr } from '../util/errors.ts';
import { inferPlaceholders, keepName, namesOutput } from './builder.ts';
import { DFSchema } from './schema.ts';
import { type Expr, InListExpr, LiteralExpr, literal, mapUp, some } from './expr.ts';
import { type LogicalPlan, mapPlanExprs, planUpAll, recompute, valuesPlan } from './plan.ts';
import { typeOf } from './types.ts';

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
/** Values that come with one statement, and which of them it uses. */
export class Bindings {
  private readonly values: Parameters;
  private readonly fit: (v: LiteralExpr, t: DataType) => LiteralExpr;
  private readonly used = new Set<LiteralExpr>();
  /** `fit` can change a value for the type that its place in the statement has. */
  constructor(values: Parameters, fit: (v: LiteralExpr, t: DataType) => LiteralExpr) { this.values = values; this.fit = fit; }
  get(id: string, t: DataType | null): LiteralExpr { const v = valueOf(id, this.values); this.used.add(v); return t === null ? v : this.fit(v, t); }
  /** `x IN ($1)` with an array for `$1` looks for `x` in the array. */
  members(e: InListExpr, schema: DFSchema): Expr {
    const isArray = (x: Expr): x is LiteralExpr => x.kind === 'literal' && isList(x.value.type);
    if (!e.list.some(isArray)) return e;
    const t = typeOf(e.expr, schema);
    if (isList(t)) return e;
    const list = e.list.flatMap((x): Expr[] => {
      if (!isArray(x)) return [x];
      const v = x.value.value as Vector | null, { type } = (x.value.type as ListType).item;
      return v === null ? [literal(null)] : Array.from({ length: v.length }, (_, i) => this.fit(new LiteralExpr(new Scalar(type, v.get(i))), t));
    });
    return list.length === 0 ? literal(e.negated) : new InListExpr(e.expr, list, e.negated);
  }
  /** An expression with the values in place of its parameters. */
  into(e: Expr): Expr { return mapUp(e, (x) => (x.kind === 'placeholder' ? this.get(x.id, null) : x)); }
  /** Fails if there is a value that the statement has no place for. */
  checkUsed(): void {
    const all: readonly (readonly [string | number, LiteralExpr])[] = Array.isArray(this.values) ? (this.values as readonly LiteralExpr[]).map((v, i) => [i + 1, v]) : [...(this.values as ReadonlyMap<string, LiteralExpr>)];
    const unused = all.filter(([, v]) => !this.used.has(v)).map(([k]) => '$' + String(k));
    if (unused.length === 1) throw planErr(`There is a value for ${unused[0]!}, which the query does not have`);
    if (unused.length > 1) throw planErr(`There are values for ${unused.join(', ')}, which the query does not have`);
  }
}
/** Puts values in place of the parameters of a plan and works out its types again. */
export function replaceParameters(plan: LogicalPlan, params: Parameters | Bindings): LogicalPlan {
  const own = params instanceof Bindings ? params : null, get = (id: string, t: DataType | null): LiteralExpr => (own === null ? valueOf(id, params as Parameters) : own.get(id, t));
  return planUpAll(plan, (p) => {
    const ins = p.inputs(), schema = ins.length === 0 ? p.schema : ins.length === 1 ? ins[0]!.schema : ins.reduce((s, i) => (s.length === 0 ? i.schema : s.merge(i.schema)), DFSchema.empty());
    const q = mapPlanExprs(p, (e: Expr) => {
      if (!some(e, (x) => x.kind === 'placeholder')) return e;
      const typed = inferPlaceholders(e, schema);
      const out = mapUp(typed, (x) => (x.kind === 'placeholder' ? get(x.id, x.field?.type ?? null) : own !== null && x.kind === 'inList' ? own.members(x, schema) : x));
      return namesOutput(p) ? keepName(typed, out) : out;
    });
    return q.kind === 'values' ? valuesPlan(q.rows, typeUnionResolution) : recompute(q);
  });
}
