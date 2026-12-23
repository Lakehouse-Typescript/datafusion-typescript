/* Fits expressions made by the API to the columns of a plan and the functions of a session. */
import type { Field } from '../arrow/datatype.ts';
import { ColumnExpr, type Expr as Node, HigherOrderExpr, LambdaExpr, LambdaVarExpr, AggregateExpr, OuterRefExpr, ScalarFnExpr, WindowExpr, mapChildren, parseColumn, some } from '../logical/expr.ts';
import type { DFSchema } from '../logical/schema.ts';
import { bindLambdas } from '../logical/types.ts';
import type { FunctionRegistry } from '../functions/registry.ts';
import { builtIn } from './calls.ts';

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
  expr(e: Node, lambdas: ReadonlyMap<string, Field> = new Map()): Node {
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
        const x = mapChildren(e, (c) => this.expr(c, lambdas));
        if (x.kind === 'scalarFn') { const f = this.own(x.func, this.functions.scalar, builtIn.scalar); return f === x.func ? x : new ScalarFnExpr(f, x.args); }
        if (x.kind === 'aggregate') { const f = this.own(x.func, this.functions.aggregate, builtIn.aggregate); return f === x.func ? x : new AggregateExpr(f, x.args, x.distinct, x.filter, x.orderBy, x.nullTreatment); }
        if (x.kind === 'window') {
          const func = 'window' in x.func ? { window: this.own(x.func.window, this.functions.window, builtIn.window) } : { aggregate: this.own(x.func.aggregate, this.functions.aggregate, builtIn.aggregate) };
          return new WindowExpr(func, x.args, x.partitionBy, x.orderBy, x.frame, x.filter, x.nullTreatment, x.distinct);
        }
        return x;
      }
    }
  }
}
export const hasOuter = (e: Node): boolean => some(e, (x) => x instanceof OuterRefExpr);
