/* What the functions in `functions.ts` have in common. */
import type { Field } from '../arrow/datatype.ts';
import { DataType, Field as ArrowField } from '../arrow/datatype.ts';
import { FunctionRegistry } from '../functions/registry.ts';
import { AggregateExpr, type Expr as Node, HigherOrderExpr, LambdaExpr, LambdaVarExpr, ScalarFnExpr, SortKey, WindowExpr } from '../logical/expr.ts';
import { internalErr } from '../util/errors.ts';
import { Expr, toNode } from './expr.ts';

/** The functions every session starts with. */
export const builtIn = new FunctionRegistry();
const found = <F>(f: F | undefined, name: string): F => { if (f === undefined) throw internalErr(`There is no function ${name}`); return f; };
/** Arguments without the optional ones that were left out. */
function given(args: readonly unknown[]): Node[] {
  let n = args.length;
  while (n > 0 && args[n - 1] === undefined) n--;
  return args.slice(0, n).map(toNode);
}
export const call = (name: string, args: readonly unknown[]): Expr => new Expr(new ScalarFnExpr(found(builtIn.scalar.get(name), name), given(args)));
export const aggregate = (name: string, args: readonly unknown[]): Expr => new Expr(new AggregateExpr(found(builtIn.aggregate.get(name), name), given(args)));
export const window = (name: string, args: readonly unknown[]): Expr => new Expr(new WindowExpr({ window: found(builtIn.window.get(name), name) }, given(args)));
/** `name(args) WITHIN GROUP (ORDER BY x)` */
export const within = (name: string, x: unknown, args: readonly unknown[]): Expr => { const n = toNode(x); return new Expr(new AggregateExpr(found(builtIn.aggregate.get(name), name), [n, ...given(args)], false, null, [new SortKey(n)])); };
/** An array of values or expressions as one expression. */
export const arrayOf = (v: unknown): unknown => (Array.isArray(v) ? call('make_array', v) : v);

/** Stands for the type of a lambda's parameter until the DataFrame that uses the lambda finds it. */
export const UNKNOWN: Field = new ArrowField('', DataType.Null);
let names = 0;
export function higher(name: string, array: unknown, f: (...params: Expr[]) => unknown): Expr {
  const params = Array.from({ length: Math.max(1, f.length) }, () => `x${++names}`);
  return new Expr(new HigherOrderExpr(found(builtIn.higherOrder.get(name), name), [toNode(array), new LambdaExpr(params, toNode(f(...params.map((p) => new Expr(new LambdaVarExpr(p, UNKNOWN))))))]));
}
