/* Fits expressions made by the API to the columns of a plan and the functions of a session. */
import { DataType, Field, isInteger, isTemporal } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import { BinaryExpr, CastExpr, ColumnExpr, type Expr as Node, HigherOrderExpr, LambdaExpr, LambdaVarExpr, LiteralExpr, AggregateExpr, OuterRefExpr, ScalarFnExpr, WindowExpr, mapChildren, parseColumn, some } from '../logical/expr.ts';
import type { DFSchema } from '../logical/schema.ts';
import { bindLambdas, typeOf } from '../logical/types.ts';
import type { FunctionRegistry } from '../functions/registry.ts';
import { DataFusionError, planErr, tooDeep } from '../util/errors.ts';
import { builtIn } from './calls.ts';
import { divisions } from './expr.ts';

/**
 * A point in time in the time zone of the column it is compared with. The answer is the same in any zone, but the engine can then
 * compare the values as they are stored, and leave out parts of files.
 */
export function inZoneOf(e: Node, t: DataType): Node {
  if (e.kind !== 'literal' || e.value.type.kind !== 'Timestamp' || e.value.type.tz !== 'UTC') return e;
  const tz = t.kind === 'Timestamp' ? t.tz : t.kind === 'Date32' || t.kind === 'Date64' ? null : 'UTC';
  return tz === 'UTC' ? e : new LiteralExpr(new Scalar(DataType.Timestamp(e.value.type.unit, tz), e.value.value));
}
const COMPARISONS = new Set(['=', '!=', '<', '<=', '>', '>=', 'IS DISTINCT FROM', 'IS NOT DISTINCT FROM']);
const isTime = (e: Node): boolean => e.kind === 'literal' && e.value.type.kind === 'Timestamp';

export class Resolver {
  private readonly schemas: readonly DFSchema[];
  private readonly functions: FunctionRegistry;
  constructor(schemas: readonly DFSchema[], functions: FunctionRegistry) { this.schemas = schemas; this.functions = functions; }
  private column(c: ColumnExpr): Node {
    if (c.relation !== null || !c.name.includes('.') || this.schemas.some((s) => s.has(null, c.name))) return c;
    const parts = parseColumn(c.name), exact = c.name.split('.'), named = parts.relation === null ? c : new ColumnExpr(parts.relation, exact.at(-1)!);
    return this.schemas.some((s) => s.has(named.relation, named.name)) ? named : parts;
  }
  /** The function of this name in the session, where the expression means a built-in one that the session replaced. */
  private own<F extends { readonly name: string }>(f: F, table: { get(name: string): F | undefined }, all: { get(name: string): F | undefined }): F { return all.get(f.name) === f ? table.get(f.name) ?? f : f; }
  private type(e: Node): DataType | null {
    try { return typeOf(e, this.schemas.length === 1 ? this.schemas[0]! : this.schemas.reduce((a, b) => a.merge(b))); } catch (x) { if (x instanceof DataFusionError) return null; throw x; }
  }
  /** What depends on the types of the operands. */
  private fit(e: Node, given: Node): Node {
    if (e.kind === 'binary') {
      const { left: l, right: r, op } = e;
      if (op === '/' && divisions.has(given)) { const a = this.type(l), b = this.type(r); return a !== null && b !== null && isInteger(a) && isInteger(b) ? new BinaryExpr(new CastExpr(l, new Field('', DataType.Float64), false), op, r) : e; }
      if (!COMPARISONS.has(op) || isTime(l) === isTime(r)) return e;
      const t = this.type(isTime(l) ? r : l);
      return t === null ? e : new BinaryExpr(inZoneOf(l, t), op, inZoneOf(r, t));
    }
    if (((e.kind === 'between' && (isTime(e.low) || isTime(e.high))) || (e.kind === 'inList' && e.list.some(isTime))) && !isTime(e.expr)) { const t = this.type(e.expr); return t === null ? e : mapChildren(e, (c) => inZoneOf(c, t)); }
    return e;
  }
  /** Fits an expression to the columns and functions. */
  resolve(e: Node): Node { try { return this.expr(e); } catch (x) { throw tooDeep(x); } }
  private expr(e: Node, lambdas: ReadonlyMap<string, Field> = new Map()): Node {
    switch (e.kind) {
      case 'column': return this.column(e);
      case 'literal': return e;
      case 'lambdaVar': { const f = lambdas.get(e.name); return f === undefined ? e : new LambdaVarExpr(e.name, f); }
      case 'higherOrder': {
        const f = this.own(e.func, this.functions.higherOrder, builtIn.higherOrder);
        const parts = e.args.map((a) => (a.kind === 'lambda' ? { lambda: a } : { value: this.expr(a, lambdas) }));
        const schema = this.schemas.length === 1 ? this.schemas[0]! : this.schemas.reduce((a, b) => a.merge(b));
        return new HigherOrderExpr(f, bindLambdas<LambdaExpr>(f, parts, schema, (l, fields) => {
          const params = l.params.slice(0, fields.length);
          return new LambdaExpr(params, this.expr(l.body, new Map([...lambdas, ...params.map((p, i) => [p, fields[i]!.withName(p)] as const)])));
        }));
      }
      default: {
        const x = this.fit(mapChildren(e, (c) => this.expr(c, lambdas)), e);
        if (x.kind === 'scalarFn') { const f = this.own(x.func, this.functions.scalar, builtIn.scalar); return f === x.func ? x : new ScalarFnExpr(f, x.args); }
        if (x.kind === 'aggregate') { const f = this.own(x.func, this.functions.aggregate, builtIn.aggregate); return f === x.func ? x : new AggregateExpr(f, x.args, x.distinct, x.filter, x.orderBy, x.nullTreatment); }
        if (x.kind === 'window') {
          if (x.frame.units === 'RANGE' && x.orderBy.length === 1) {
            const n = [x.frame.start, x.frame.end].map((b) => (b.kind === 'current' ? null : b.value.value)).find((v) => typeof v === 'string' && /^[\d.]+$/.test(v)), t = n === undefined ? null : this.type(x.orderBy[0]!.expr);
            if (t !== null && isTemporal(t)) throw planErr(`A range over ${x.orderBy[0]!.expr} needs a span of time such as preceding('${String(n)} days'), as ${String(n)} alone has no unit`);
          }
          const func = 'window' in x.func ? { window: this.own(x.func.window, this.functions.window, builtIn.window) } : { aggregate: this.own(x.func.aggregate, this.functions.aggregate, builtIn.aggregate) };
          return new WindowExpr(func, x.args, x.partitionBy, x.orderBy, x.frame, x.filter, x.nullTreatment, x.distinct);
        }
        return x;
      }
    }
  }
}
export const hasOuter = (e: Node): boolean => some(e, (x) => x instanceof OuterRefExpr);
