/* Turns logical expressions into physical ones. */
import { DataType as D, Field, NO_META, Schema, debugField, debugStr, typeEquals, typeToString } from '../arrow/datatype.ts';
import { RecordBatch } from '../arrow/batch.ts';
import { type Datum, Scalar, Vector } from '../arrow/vector.ts';
import type { FunctionSession } from '../functions/types.ts';
import { type ColumnExpr, type Expr, type HigherOrderExpr, type SubqueryPlan, scalarDebug } from '../logical/expr.ts';
import { refDebug } from '../logical/plan.ts';
import { DFSchema } from '../logical/schema.ts';
import { fieldOf } from '../logical/types.ts';
import { execErr, internalErr, notImpl, planErr } from '../util/errors.ts';
import {
  Binary, Case, Column, HigherOrderCall, InList, IsNull, Lambda, LambdaVariable, Like, Literal, Negative, Not, type PhysicalExpr, PhysicalSortKey, ScalarCall, SimilarPattern, SubqueryResults, SubqueryValue,
  castExpr, similarPattern, walk,
} from './expr.ts';
import type { SortKey } from '../logical/expr.ts';

/** What planning an expression may need besides the columns. */
export interface ExprContext {
  readonly session: FunctionSession;
  /** Value of `@name` or `@@name`. */
  variable?(names: readonly string[]): Scalar | null;
  /** Scalar subqueries that run before the plan, each with the slot its result goes to. */
  readonly subqueries?: { slot(q: SubqueryPlan): number | null; readonly results: SubqueryResults };
}
type Scope = ReadonlyMap<string, number>;
const NO_LAMBDAS: Scope = new Map();
const lit = (v: Scalar): Literal => new Literal(v);

export function planExpr(e: Expr, s: DFSchema, ctx: ExprContext): PhysicalExpr { return plan(e, s, s.toArrow(), ctx, NO_LAMBDAS); }
export const planExprs = (es: readonly Expr[], s: DFSchema, ctx: ExprContext): PhysicalExpr[] => es.map((e) => planExpr(e, s, ctx));
export const planSortKey = (k: SortKey, s: DFSchema, ctx: ExprContext): PhysicalSortKey => new PhysicalSortKey(planExpr(k.expr, s, ctx), !k.asc, k.nullsFirst);

/** `lambdas` gives the position of each lambda parameter in scope; `arrow` has the input's columns followed by those parameters. */
function plan(e: Expr, s: DFSchema, arrow: Schema, ctx: ExprContext, lambdas: Scope): PhysicalExpr {
  const go = (x: Expr): PhysicalExpr => plan(x, s, arrow, ctx, lambdas);
  switch (e.kind) {
    case 'alias': return e.expr.kind === 'literal' && (e.metadata !== null || e.expr.metadata !== null) ? new Literal(e.expr.value, { ...e.expr.metadata, ...e.metadata }) : go(e.expr);
    case 'column': return new Column(e.name, s.indexOf(e.relation, e.name));
    case 'literal': return new Literal(e.value, e.metadata ?? NO_META);
    case 'variable': {
      const v = ctx.variable?.(e.names) ?? null;
      if (v === null) throw planErr(e.names[0]?.startsWith('@@') ? 'No system variable provider found' : 'No user defined variable provider found');
      return lit(v);
    }
    case 'unary': {
      const x = go(e.expr);
      switch (e.op) {
        case 'not': return new Not(x);
        case 'negative': return negative(x, arrow);
        case 'isNull': return new IsNull(x);
        case 'isNotNull': return new IsNull(x, true);
        case 'isTrue': return new Binary(x, 'IS NOT DISTINCT FROM', lit(Scalar.bool(true)));
        case 'isNotTrue': return new Binary(x, 'IS DISTINCT FROM', lit(Scalar.bool(true)));
        case 'isFalse': return new Binary(x, 'IS NOT DISTINCT FROM', lit(Scalar.bool(false)));
        case 'isNotFalse': return new Binary(x, 'IS DISTINCT FROM', lit(Scalar.bool(false)));
        case 'isUnknown': return new Binary(x, 'IS NOT DISTINCT FROM', lit(Scalar.bool(null)));
        case 'isNotUnknown': return new Binary(x, 'IS DISTINCT FROM', lit(Scalar.bool(null)));
      }
      break;
    }
    case 'binary': return new Binary(go(e.left), e.op, go(e.right));
    case 'like': {
      if (e.similar) {
        if (e.escape !== null) throw execErr('SIMILAR TO does not support escape_char yet');
        const x = go(e.expr), p = go(e.pattern);
        return new Binary(x, e.negated ? (e.caseInsensitive ? '!~*' : '!~') : e.caseInsensitive ? '~*' : '~', p.kind === 'literal' ? lit(similarPattern(p.value) as Scalar) : new SimilarPattern(p));
      }
      if ((e.escape ?? '\\') !== '\\') throw execErr('LIKE does not support escape_char other than the backslash (\\)');
      const x = go(e.expr), p = go(e.pattern), a = x.typeOf(arrow), b = p.typeOf(arrow);
      if (!typeEquals(a, b) && !(a.kind === 'Dictionary' && a.value.kind === 'Utf8')) throw internalErr(`Assertion failed: expr_type.eq(pattern_type) || can_like_type(expr_type): The type of ${typeToString(a)} AND ${typeToString(b)} of like physical should be same`);
      return new Like(e.negated, e.caseInsensitive, x, p);
    }
    case 'case': return new Case(e.operand ? go(e.operand) : null, e.branches.map(([w, t]) => [go(w), go(t)] as const), e.otherwise ? go(e.otherwise) : null);
    case 'cast': return castExpr(go(e.expr), arrow, e.field, e.safe);
    case 'scalarFn': return ScalarCall.of(e.func, e.args.map(go), arrow, ctx.session);
    case 'between': {
      const x = go(e.expr), r = new Binary(new Binary(x, '>=', go(e.low)), 'AND', new Binary(x, '<=', go(e.high)));
      return e.negated ? new Not(r) : r;
    }
    case 'inList': {
      if (e.expr.kind === 'literal' && e.expr.value.type.kind === 'Utf8' && e.expr.value.isNull) return lit(Scalar.bool(null));
      const x = go(e.expr), list = e.list.map(go), t = x.typeOf(arrow);
      for (const l of list) { const u = l.typeOf(arrow); if (u.kind !== 'Null' && !sameLogical(t, u)) throw internalErr(`Assertion failed: DFSchema::datatype_is_logically_equal(expr_data_type, list_data_type): The data type inlist should be same, the value type is ${typeToString(t)}, one of list expr type is ${typeToString(u)}`); }
      return new InList(x, list, e.negated);
    }
    case 'scalarSubquery': {
      const slot = ctx.subqueries?.slot(e.subquery) ?? null, inner = e.subquery.plan.schema;
      if (slot === null) break;
      if (inner.length !== 1) throw planErr(`Scalar subquery must return exactly one column, got ${inner.length}`);
      const f = inner.field(0);
      return new SubqueryValue(slot, new Field('scalar_subquery', f.type, fieldOf(e, s).nullable, f.metadata), ctx.subqueries!.results);
    }
    case 'placeholder': throw execErr(`Placeholder '${e.id}' was not provided a value for execution.`);
    case 'higherOrder': {
      const params = lambdaFields(e, s);
      let k = 0;
      const args = e.args.map((a) => {
        if (a.kind !== 'lambda') return go(a);
        const fields = params[k++];
        if (fields === undefined) throw planErr(`${e.func.name} lambda_parameters returned only ${params.length} values for ${e.args.filter((x) => x.kind === 'lambda').length} lambdas`);
        const mine = a.params.map((name, i) => fields[i]!.withName(name)), at = arrow.fields.length;
        const inner = new Schema([...arrow.fields, ...mine], arrow.metadata);
        const body = plan(a.body, s, inner, ctx, new Map([...lambdas, ...a.params.map((p, i) => [p, at + i] as const)]));
        walk(body, (x) => { if (x.kind === 'call' && x.func.invokeAsync !== undefined) throw planErr("Async functions in lambdas aren't supported, see https://github.com/apache/datafusion/issues/22091"); });
        return new Lambda(mine, body);
      });
      return HigherOrderCall.of(e.func, args, arrow, ctx.session);
    }
    case 'lambda': throw planErr('a lambda is only allowed as an argument of a higher-order function');
    case 'lambdaVar': {
      if (e.field === null) throw planErr(`unresolved LambdaVariable ${e.name}`);
      const i = lambdas.get(e.name);
      if (i === undefined) throw planErr(`qualifier for lambda variable ${e.name} not found`);
      const f = arrow.fields[i]!, want = e.field.withName(e.name);
      if (!want.equals(f)) throw planErr(`LambdaVariable field and schema field mismatch ${want} != ${f}`);
      return new LambdaVariable(i, f);
    }
    case 'window': throw planErr(`Window function '${e}' is not supported in this position. Window functions are supported in the SELECT list, ORDER BY, DISTINCT ON and QUALIFY`);
    case 'aggregate': throw planErr(`Aggregate function '${e}' is not supported in this position. Aggregate functions are supported in the SELECT list, HAVING and ORDER BY of a query with GROUP BY`);
  }
  throw notImpl(`Physical plan does not support logical expression ${debugExpr(e)}`);
}
/** Dictionary-encoded and plain columns of the same values count as one type. */
function sameLogical(a: Field['type'], b: Field['type']): boolean {
  if (typeEquals(a, b)) return true;
  if (a.kind === 'Dictionary') return sameLogical(a.value, b);
  if (b.kind === 'Dictionary') return sameLogical(a, b.value);
  if (a.kind === 'Utf8' || a.kind === 'Utf8View') return b.kind === 'Utf8' || b.kind === 'Utf8View';
  if (a.kind.startsWith('Decimal') && a.kind === b.kind) return true;
  return a.kind === b.kind && ['List', 'LargeList', 'FixedSizeList', 'Struct', 'Map', 'Timestamp', 'Union'].includes(a.kind);
}
function negative(x: PhysicalExpr, s: Schema): PhysicalExpr {
  const t = x.typeOf(s);
  if (t.kind === 'Null') return x;
  if (t.kind.startsWith('UInt') || !/^(Int|Float|Decimal|Interval|Timestamp)/.test(t.kind)) throw planErr(`Negation only supports numeric, interval and timestamp types`);
  return new Negative(x);
}
const debugColumn = (c: ColumnExpr): string => `Column { relation: ${c.relation === null ? 'None' : `Some(${refDebug(c.relation)})`}, name: ${debugStr(c.name)} }`;
const debugExpr = (e: Expr): string => {
  switch (e.kind) {
    case 'column': return `Column(${debugColumn(e)})`;
    case 'literal': return `Literal(${scalarDebug(e.value)}, None)`;
    case 'scalarSubquery': return 'ScalarSubquery(<subquery>)';
    case 'exists': return `Exists(Exists { subquery: <subquery>, negated: ${e.negated} })`;
    case 'inSubquery': return `InSubquery(InSubquery { expr: ${debugExpr(e.expr)}, subquery: <subquery>, negated: ${e.negated} })`;
    case 'outerRef': return `OuterReferenceColumn(${debugField(e.field)}, ${debugColumn(e.column)})`;
    default: return String(e);
  }
};
/** Fields that each lambda argument of a call can bind. */
export function lambdaFields(e: HigherOrderExpr, s: DFSchema): Field[][] {
  const values = e.args.filter((a) => a.kind !== 'lambda').map((a) => fieldOf(a, s));
  const returns = e.args.filter((a) => a.kind === 'lambda').map((a) => fieldOf(a.body, s));
  return e.func.lambdaParameters(values, 0, returns);
}

const ONE_ROW = new RecordBatch(new Schema([new Field('.', D.Null)]), [Vector.nulls(D.Null, 1)], 1), ONE_SCHEMA = new DFSchema([{ qualifier: null, field: new Field('.', D.Null) }]);
/** The value of an expression that reads no column. */
export function evaluateConstant(e: Expr, ctx: ExprContext, input: DFSchema = ONE_SCHEMA): Scalar {
  const p = planExpr(e, input, ctx), v: Datum = p.evaluate(ONE_ROW);
  if (v instanceof Scalar) return v;
  if (v.length !== 1) throw execErr(`Could not evaluate the expression, found a result of length ${v.length}`);
  return Scalar.fromVector(v, 0);
}
