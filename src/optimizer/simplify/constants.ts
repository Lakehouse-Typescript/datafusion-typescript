/* Replaces the parts of an expression that read no data by their value. */
import { type Expr, LiteralExpr, mapUp } from '../../logical/expr.ts';
import { DFSchema } from '../../logical/schema.ts';
import { fieldOf, typeOf } from '../../logical/types.ts';
import { DataFusionError } from '../../util/errors.ts';
import type { OptimizeContext } from '../rule.ts';
import { Coercer } from '../type-coercion.ts';
import { isCostlyPattern, isRegexOp } from './regex.ts';

const NOWHERE = DFSchema.empty();
/** Whether a node, with constant operands, has a value that planning may compute. */
function isComputable(e: Expr, ctx: OptimizeContext): boolean {
  switch (e.kind) {
    case 'aggregate': case 'variable': case 'column': case 'outerRef': case 'exists': case 'inSubquery': case 'setComparison': case 'scalarSubquery':
    case 'window': case 'groupingSet': case 'wildcard': case 'placeholder': return false;
    case 'scalarFn': return e.func.signature.volatility !== 'volatile' && (ctx.foldNow || e.args.length > 0 || e.func.signature.volatility !== 'stable');
    case 'higherOrder': return e.func.volatility !== 'volatile';
    case 'cast': {
      const to = e.type;
      if (to.kind !== 'Struct') return true;
      const from = orNull(() => typeOf(e.expr, NOWHERE));
      return from?.kind !== 'Struct' || (from.fields.length === to.fields.length && from.fields.some((f) => to.fields.some((g) => g.name === f.name)));
    }
    default: return true;
  }
}
function orNull<T>(f: () => T): T | null { try { return f(); } catch (x) { if (x instanceof DataFusionError) return null; throw x; } }
/** Whether a call with constant arguments stays, for the execution or for another rule. */
const isKept = (e: Expr): boolean =>
  (e.kind === 'scalarFn' && e.func.keepCall !== undefined && e.args.every((a) => a.kind === 'literal') && e.func.keepCall(e.args.map((a) => (a as LiteralExpr).value)))
  || (e.kind === 'binary' && isRegexOp(e.op) && isCostlyPattern(e.op, e.right));

/** An expression that fails stays as it is, so that the error comes only when the value is needed; a cast of a literal fails at once. */
export function foldConstants(e: Expr, ctx: OptimizeContext): Expr {
  const failed = new Set<Expr>(); // what is around them may still have a value
  // A prepared statement gets here before its operands have been cast to what functions and operators take.
  const types = ctx.foldNow ? null : new Coercer(NOWHERE, ctx.config.get('execution.time_zone'));
  return mapUp(e, (x) => {
    if (x.kind === 'literal' || x.kind === 'column' || !x.children().every((c) => c.kind === 'literal' || failed.has(c)) || !isComputable(x, ctx) || isKept(x)) return x;
    try {
      if (types !== null && types.expr(x) !== x) { failed.add(x); return x; }
      const v = ctx.evaluate(x), meta = orNull(() => fieldOf(x, NOWHERE).metadata);
      return new LiteralExpr(v, meta === null || Object.keys(meta).length === 0 ? null : meta);
    } catch (error) {
      if (!(error instanceof DataFusionError) || (x.kind === 'cast' && x.expr.kind === 'literal')) throw error;
      failed.add(x);
      return x;
    }
  });
}
