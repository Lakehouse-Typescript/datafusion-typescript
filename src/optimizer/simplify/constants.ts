/* Replaces the parts of an expression that read no data by their value. */
import { DataType as D, isString, typeEquals, type DataType } from '../../arrow/datatype.ts';
import { Scalar } from '../../arrow/vector.ts';
import { type CaseExpr, type Expr, LiteralExpr, mapUp } from '../../logical/expr.ts';
import { DFSchema } from '../../logical/schema.ts';
import { fieldOf, typeOf } from '../../logical/types.ts';
import { DataFusionError } from '../../util/errors.ts';
import type { OptimizeContext } from '../rule.ts';
import { Coercer } from '../type-coercion.ts';
import { isCostlyPattern, isRegexOp } from './regex.ts';
import { isLit } from './utils.ts';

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

/** The value of a CASE whose parts were not cast to common types: a branch keeps its own type, ELSE gets that of the first branch. Null if it takes more than constants. */
function valueOfCase(e: CaseExpr, ctx: OptimizeContext): Scalar | null {
  const base = e.operand === null ? Scalar.bool(true) : valueOf(e.operand);
  if (base === null) return null;
  if (!base.isNull) for (const [when, then] of e.branches) {
    const x = valueOf(when);
    if (x === null || !typeEquals(x.type, base.type)) return null;
    if (ctx.evaluate(e.operand === null ? when : e.operand.eq(when)).value === true) return valueOf(then);
  }
  const type = [...e.branches.map(([, then]) => then), ...(e.otherwise === null ? [] : [e.otherwise])].map((x) => orNull(() => typeOf(x, NOWHERE)) ?? D.Null).find((t) => t.kind !== 'Null') ?? D.Null;
  if (e.otherwise === null) return Scalar.null(type);
  const other = valueOf(e.otherwise);
  return other === null || typeEquals(other.type, type) ? other : ctx.evaluate(e.otherwise.tryCast(type));
}
const isNullIf = (e: Expr): boolean => e.kind === 'scalarFn' && e.func.name === 'nullif';
const valueOf = (e: Expr): Scalar | null => (isLit(e) ? e.value : null);
/** What takes a NULL without a type next to operands of one type, and gives the value that it has after they were cast. */
const TAKE_NULLS = new Set(['array_resize', 'btrim', 'date_bin', 'decode', 'encode', 'factorial', 'greatest', 'inList', 'lcm', 'least', 'ltrim', 'make_array', 'nanvl', 'nullif', 'repeat', 'rtrim', 'signum', 'to_char']);
/** What is NULL as soon as an operand is, before it looks at the types. */
const NULL_FIRST = new Set(['atan2', 'make_date', 'round']);
/** Whether a node whose operands were not cast has a value all the same. */
function takesUncast(e: Expr): boolean {
  const operands = e.children();
  if (!operands.every(isLit)) return false;
  const types = operands.map((x) => x.value.type), known = types.filter((t) => t.kind !== 'Null'), [a, b] = types, name = e.kind === 'scalarFn' ? e.func.name : e.kind;
  if (e.kind === 'binary' && e.op === '-') return a!.kind === 'Timestamp' && b!.kind === 'Timestamp' && a!.unit === b!.unit;
  if (e.kind === 'unary') return e.op === 'not' && known.length === 0;
  if (name === 'array_resize') return types[2]?.kind === 'Null';
  if (name === 'concat') return operands.every((x) => x.value.isNull || isString(x.value.type));
  if (NULL_FIRST.has(name) && operands.some((x) => x.value.isNull)) return true;
  return TAKE_NULLS.has(name) && known.length < types.length && (name !== 'nullif' || known.length > 0) && known.every((t) => typeEquals(t, known[0]!));
}

/** An expression that fails stays as it is, so that the error comes only when the value is needed; a cast of a literal fails at once. */
export function foldConstants(e: Expr, ctx: OptimizeContext): Expr {
  const failed = new Set<Expr>(); // what is around them may still have a value
  // A prepared statement gets here before its operands have been cast to what functions and operators take.
  const types = ctx.foldNow ? null : new Coercer(NOWHERE, ctx.config.get('execution.time_zone'));
  return mapUp(e, (x) => {
    if (x.kind === 'literal' || x.kind === 'column' || !x.children().every((c) => c.kind === 'literal' || failed.has(c)) || !isComputable(x, ctx) || isKept(x)) return x;
    try {
      const typed = types === null ? x : types.expr(x);
      const chosen = types === null ? null : x.kind === 'case' ? valueOfCase(x, ctx) : isNullIf(x) && typed !== x && x.children().every(isLit) && !ctx.evaluate(typed).isNull ? valueOf(x.children()[0]!) : null;
      if (chosen === null && ((typed !== x && !takesUncast(x)) || (types !== null && !x.children().every(isLit)))) { failed.add(x); return x; }
      const v = chosen ?? ctx.evaluate(x.kind === 'binary' ? x : typed), meta = orNull(() => fieldOf(x, NOWHERE).metadata);
      return new LiteralExpr(v, meta === null || Object.keys(meta).length === 0 ? null : meta);
    } catch (error) {
      if (!(error instanceof DataFusionError) || (x.kind === 'cast' && x.expr.kind === 'literal')) throw error;
      failed.add(x);
      return x;
    }
  });
}
