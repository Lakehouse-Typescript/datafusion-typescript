// Ported from Apache DataFusion's analyzer/type_coercion.rs (Apache-2.0).
import { DataType as D, type DataType, Field, isBinary, isDecimal, isFloat, isInteger, isList, isNumeric, isSigned, isString, metaEquals, typeEquals, typeToString } from '../arrow/datatype.ts';
import { type Operator, binarySignature, canCast, likeCoercion, regexCoercion, typeUnionCoercion } from '../arrow/coercion.ts';
import { cast } from '../arrow/cast.ts';
import { Scalar } from '../arrow/vector.ts';
import { type Callable, coerceArguments } from '../functions/signature.ts';
import type { FieldOrLambda } from '../functions/types.ts';
import { coercePlan, keepName, namesOutput } from '../logical/builder.ts';
import {
  AggregateExpr, AliasExpr, BetweenExpr, BinaryExpr, type Bound, CaseExpr, CastExpr, type Expr, GroupingSetExpr, HigherOrderExpr, InListExpr, InSubqueryExpr, LikeExpr, LiteralExpr, PlaceholderExpr, ScalarFnExpr,
  SetComparisonExpr, type SortKey, type SubqueryPlan, UnaryExpr, WindowExpr, WindowFrame, mapUp, notExpr, scalarText,
} from '../logical/expr.ts';
import {
  type AsOfJoin, type Dml, type Join, type JoinPair, Limit, type LogicalPlan, MaterializedCte, MaterializedCteScan, type MergeActionPlan, Projection, Union, AsOfJoin as AsOfJoinNode, Dml as DmlNode, mapInputs, mapPlanExprs, mapSubqueries, mergeMeta,
  planSome, planUpAll, refresh, subqueriesOf,
} from '../logical/plan.ts';
import { DFSchema } from '../logical/schema.ts';
import { caseType, castSubquery, castTo, coerceHigherOrder, fieldOf, tupleValues, typeOf } from '../logical/types.ts';
import { parameterFields } from '../sql/planner-stmt.ts';
import { DataFusionError, execErr, internalErr, notImpl, planErr } from '../util/errors.ts';
import type { AnalyzerRule } from './analyzer.ts';
import { bindLambdas } from './lambda-variables.ts';
import { exprSchema } from './utils.ts';

const MDN = D.Interval('MonthDayNano'), NANOS = D.Duration('Nanosecond'), SECONDS_IN_DAY = 86400;
const to = (e: Expr, t: DataType): CastExpr => new CastExpr(e, new Field('', t, true), false);
const names = (ts: readonly DataType[]): string => ts.map(typeToString).join(', ');

/** Casts the operands of every expression to the types the operation works on. */
export const typeCoercion: AnalyzerRule = {
  name: 'type_coercion',
  analyze(plan, { config }) {
    const p = coercePlans(typedLimits(plan), config.get('execution.time_zone'));
    if (!config.bool('optimizer.expand_views_at_output') || p.expressions().length === 0) return p;
    const s = withoutViews(p.schema);
    return s === null ? p : coercePlan(p, s);
  },
};
/** Types the parameters of LIMIT and OFFSET. */
function typedLimits(plan: LogicalPlan): LogicalPlan {
  const untyped = (e: Expr): e is PlaceholderExpr => e.kind === 'placeholder' && e.field === null;
  if (!planSome(plan, (p) => p.kind === 'limit' && p.expressions().some(untyped))) return plan;
  const fields = parameterFields(plan);
  return planUpAll(plan, (p) => (p.kind === 'limit' ? mapPlanExprs(p, (e) => (untyped(e) ? new PlaceholderExpr(e.id, fields.get(e.id) ?? null) : e)) : p));
}
function coercePlans(plan: LogicalPlan, tz: string | null): LogicalPlan {
  const go = (p: LogicalPlan): LogicalPlan => {
    if (p.kind === 'materializedCte') {
      const cte = go(p.cte), body = go(retypeScans(p.body, p.id, cte.schema));
      return cte === p.cte && body === p.body ? p : new MaterializedCte(p.id, p.name, cte, body);
    }
    const q = mapInputs(subqueriesOf(p).length > 0 ? mapPlanExprs(p, (e) => mapSubqueries(e, (s) => s.withPlan(go(s.plan)))) : p, go);
    return refresh(coerceNode(q, tz));
  };
  return go(plan);
}
/** Gives the scans of a CTE the column types its query has now. */
function retypeScans(p: LogicalPlan, id: number, s: DFSchema): LogicalPlan {
  if (p.kind === 'materializedCte' && p.id === id) return p;
  if (p.kind === 'materializedCteScan') {
    if (p.id !== id || (p.schema.length === s.length && p.schema.fields.every((f, i) => f.field.equals(s.field(i))) && metaEquals(p.schema.metadata, s.metadata))) return p;
    return new MaterializedCteScan(p.id, p.name, new DFSchema(s.fields.map((f, i) => ({ qualifier: p.schema.fields[i]!.qualifier, field: f.field })), s.metadata, s.deps));
  }
  const go = (x: LogicalPlan): LogicalPlan => retypeScans(x, id, s);
  return mapInputs(subqueriesOf(p).length > 0 ? mapPlanExprs(p, (e) => mapSubqueries(e, (q) => q.withPlan(go(q.plan)))) : p, go);
}
function withoutViews(s: DFSchema): DFSchema | null {
  let changed = false;
  const fields = s.fields.map((x) => {
    const { field: f } = x, t = f.type.kind === 'Utf8View' ? D.LargeUtf8 : f.type.kind === 'BinaryView' ? D.LargeBinary : null;
    if (t === null) return x;
    changed = true;
    return { qualifier: x.qualifier, field: new Field(f.name, t, f.nullable) };
  });
  return changed ? new DFSchema(fields, s.metadata) : null;
}

function coerceNode(p: LogicalPlan, tz: string | null): LogicalPlan {
  if (p.kind === 'union') return coerceUnion(p);
  if (p.expressions().length === 0) return p;
  const s = exprSchema(p), c = new Coercer(s, tz), named = namesOutput(p), filter = p.kind === 'filter';
  const one = (e: Expr): Expr => { const x = c.expr(bindLambdas(filter ? castTo(e, D.Boolean, s) : e, s)); return named ? keepName(e, x) : x; };
  const q = mapPlanExprs(p, (e) => {
    if (e.kind !== 'groupingSet') return one(e);
    const sets = e.sets.map((x) => x.map(one));
    return sets.every((x, i) => x.every((y, j) => y === e.sets[i]![j])) ? e : new GroupingSetExpr(e.type, sets);
  });
  switch (q.kind) {
    case 'join': return coerceJoin(q, c);
    case 'asofJoin': return coerceAsOf(q, c);
    case 'limit': return coerceLimit(q);
    case 'dml': return coerceMerge(q, c);
    default: return q;
  }
}
function coerceUnion(p: Union): LogicalPlan {
  const base = p.schema;
  p.plans.forEach((x, i) => { if (x.schema.length !== base.length) throw planErr(`Union schemas have different number of fields: query 1 has ${base.length} fields whereas query ${i + 1} has ${x.schema.length} fields`); });
  const s = new DFSchema(base.fields.map(({ field }, i) => {
    const fs = p.plans.map((x) => x.schema.field(i));
    let t = fs[0]!.type;
    for (const f of fs.slice(1)) {
      const n = typeUnionCoercion(t, f.type);
      if (n === null) throw planErr(`Incompatible inputs for Union: Previous inputs were of type ${typeToString(t)}, but got incompatible type ${typeToString(f.type)} on column '${f.name}'`);
      t = n;
    }
    return { qualifier: null, field: new Field(field.name, t, field.nullable || fs.some((f) => f.nullable), mergeMeta([field.metadata, ...fs.map((f) => f.metadata)])) };
  }), mergeMeta([base.metadata, ...p.plans.map((x) => x.schema.metadata)]));
  return new Union(p.plans.map((x) => {
    const q = coercePlan(x, s);
    if (q.kind !== 'projection') return q;
    return new Projection(q.exprs.map((e, i) => {
      const { name } = s.field(i);
      if (e.kind === 'wildcard') throw planErr('Wildcard should be expanded before type coercion');
      return (e.kind === 'alias' || e.kind === 'column') && e.name === name ? e : new AliasExpr(e.kind === 'alias' ? e.expr : e, name);
    }), q.input, s);
  }), s);
}
function coerceJoin(p: Join, c: Coercer): LogicalPlan {
  const on = p.on.map(([l, r]): JoinPair => c.pair(l, p.left.schema, '=', r, p.right.schema)), filter = p.filter && c.predicate(p.filter, 'Join condition');
  return filter === p.filter && on.every(([l, r], i) => l === p.on[i]![0] && r === p.on[i]![1]) ? p : p.with({ on, filter });
}
function coerceAsOf(p: AsOfJoin, c: Coercer): LogicalPlan {
  const l = p.left.schema, r = p.right.schema, m = p.match, on = p.on.map(([a, b]): JoinPair => c.pair(a, l, '=', b, r)), [left, right] = c.pair(m.left, l, m.op, m.right, r);
  return left === m.left && right === m.right && on.every(([a, b], i) => a === p.on[i]![0] && b === p.on[i]![1]) ? p : new AsOfJoinNode(p.left, p.right, on, { left, op: m.op, right }, p.using);
}
function coerceLimit(p: Limit): LogicalPlan {
  const s = DFSchema.empty();
  const int = (e: Expr | null, what: string): Expr | null => {
    if (e === null) return null;
    const t = typeOf(e, s);
    if (!isInteger(t) && t.kind !== 'Null') throw planErr(`Expected ${what} to be an integer or null, but got ${typeToString(t)}`);
    return castTo(e, D.Int64, s);
  };
  const fetch = int(p.fetch, 'LIMIT'), skip = int(p.skip, 'OFFSET');
  return fetch === p.fetch && skip === p.skip ? p : new Limit(p.input, skip, fetch);
}
function coerceMerge(p: Dml, c: Coercer): LogicalPlan {
  const o = p.op;
  if (o.k !== 'merge') return p;
  const target = DFSchema.fromSchema(p.target.schema, p.table), assign = (e: Expr, column: string): Expr => castTo(e, target.fieldOf(null, column).type, c.schema);
  const action = (a: MergeActionPlan): MergeActionPlan => {
    if (a.k === 'update') return { k: 'update', assignments: a.assignments.map(([n, e]) => [n, assign(e, n)] as const) };
    return a.k === 'insert' ? { ...a, values: a.values.map((e, i) => (a.columns.length === 0 ? castTo(e, target.field(i).type, c.schema) : assign(e, a.columns[i]!))) } : a;
  };
  const on = c.predicate(o.on, 'MERGE ON condition');
  return new DmlNode(p.table, p.target, { ...o, on, clauses: o.clauses.map((w) => ({ when: w.when, predicate: w.predicate && c.predicate(w.predicate, 'MERGE WHEN condition'), action: action(w.action) })) }, p.input);
}

/** Coerces expressions over one schema. */
export class Coercer {
  readonly schema: DFSchema;
  private readonly tz: string | null;
  constructor(schema: DFSchema, tz: string | null) { this.schema = schema; this.tz = tz; }
  expr(e: Expr): Expr { return mapUp(e, (x) => this.node(x)); }
  private type(e: Expr): DataType { return typeOf(e, this.schema); }
  private cast(e: Expr, t: DataType): Expr { return castTo(e, t, this.schema); }
  private compare(ts: readonly DataType[]): DataType | null {
    let t = ts[0]!;
    for (const u of ts) if (!typeEquals(t, u)) { try { t = binarySignature(t, '=', u, this.tz).lhs; } catch { return null; } }
    return t;
  }
  predicate(e: Expr, what: string): Expr {
    const t = this.type(e);
    if (t.kind !== 'Boolean' && t.kind !== 'Null') throw planErr(`${what} must be boolean type, but got ${typeToString(t)}`);
    return this.cast(e, D.Boolean);
  }
  /** Casts two operands, each over its own schema, to what the operator takes. */
  pair(l: Expr, ls: DFSchema, op: Operator, r: Expr, rs: DFSchema): readonly [Expr, Expr] {
    const lt = typeOf(l, ls), rt = typeOf(r, rs), { lhs, rhs } = binarySignature(lt, op, rt, this.tz);
    const side = (e: Expr, s: DFSchema, from: DataType, want: DataType, other: DataType): Expr => (canCast(from, want) ? castTo(e, want, s) : temporalOperand(e, op, from, want, other));
    return [side(l, ls, lt, lhs, rhs), side(r, rs, rt, rhs, lhs)];
  }
  private node(e: Expr): Expr {
    switch (e.kind) {
      case 'unnest': throw notImpl('Unnest should be rewritten to LogicalPlan::Unnest before type coercion');
      case 'binary': { const [l, r] = this.pair(e.left, this.schema, e.op, e.right, this.schema); return l === e.left && r === e.right ? e : new BinaryExpr(l, e.op, r); }
      case 'unary': return this.unary(e);
      case 'like': return this.like(e);
      case 'between': return this.between(e);
      case 'inList': return this.inList(e);
      case 'inSubquery': return this.inSubquery(e);
      case 'setComparison': return this.setComparison(e);
      case 'case': return this.caseExpr(e);
      case 'scalarFn': return this.changed(e, e.args, this.argTypes(e.func, e.args), (x, t) => this.functionArg(x, t), (a) => new ScalarFnExpr(e.func, a));
      case 'aggregate': return this.aggregate(e);
      case 'window': return this.window(e);
      case 'higherOrder': return this.higherOrder(e);
      default: return e;
    }
  }
  private changed(e: Expr, args: readonly Expr[], types: readonly DataType[], f: (e: Expr, t: DataType) => Expr, make: (args: readonly Expr[]) => Expr): Expr {
    const out = args.map((a, i) => f(a, types[i]!));
    return out.every((a, i) => a === args[i]) ? e : make(out);
  }
  private argTypes(f: Callable, args: readonly Expr[]): DataType[] { return coerceArguments(f, args.map((a) => this.type(a))); }
  /** Literals are converted on the spot when their value allows it. */
  private functionArg(e: Expr, t: DataType): Expr {
    if (e.kind === 'literal' && !typeEquals(e.value.type, t)) {
      try { return new LiteralExpr(cast(e.value, t) as Scalar, e.metadata); } catch { /* the cast fails when the query runs */ }
    }
    return this.cast(e, t);
  }
  private unary(e: UnaryExpr): Expr {
    if (e.op === 'isNull' || e.op === 'isNotNull') return e;
    const t = this.type(e.expr);
    if (e.op === 'negative') {
      if (t.kind === 'Null' || isSigned(t) || isFloat(t) || isDecimal(t) || t.kind === 'Interval' || t.kind === 'Timestamp') return e;
      throw planErr('Negation only supports numeric, interval and timestamp types');
    }
    binarySignature(t, 'IS DISTINCT FROM', D.Boolean);
    const x = this.cast(e.expr, D.Boolean);
    return e.op === 'not' ? notExpr(x, e) : x === e.expr ? e : new UnaryExpr(e.op, x);
  }
  private like(e: LikeExpr): Expr {
    const l = this.type(e.expr), r = this.type(e.pattern), t = e.similar ? regexCoercion(l, r) : likeCoercion(l, r);
    if (t === null) throw planErr(`There isn't a common type to coerce ${typeToString(l)} and ${typeToString(r)} in ${e.similar ? 'SIMILAR TO' : e.caseInsensitive ? 'ILIKE' : 'LIKE'} expression`);
    const expr = !e.similar && l.kind === 'Dictionary' && l.value.kind === 'Utf8' ? e.expr : this.cast(e.expr, t), pattern = this.cast(e.pattern, t);
    return expr === e.expr && pattern === e.pattern ? e : new LikeExpr(expr, pattern, e.negated, e.escape, e.caseInsensitive, e.similar);
  }
  private between(e: BetweenExpr): Expr {
    const x = this.type(e.expr), lo = this.type(e.low), hi = this.type(e.high), first = this.compare([x, lo]);
    if (first === null) throw internalErr(`Failed to coerce types ${typeToString(x)} and ${typeToString(lo)} in BETWEEN expression`);
    const t = this.compare([first, hi]);
    if (t === null) throw internalErr(`Failed to coerce types ${typeToString(x)}, ${typeToString(lo)} and ${typeToString(hi)} in BETWEEN expression`);
    return this.changed(e, e.children(), [t, t, t], (y, u) => this.cast(y, u), ([a, b, c]) => new BetweenExpr(a!, e.negated, b!, c!));
  }
  private inList(e: InListExpr): Expr {
    const x = this.type(e.expr), ts = e.list.map((y) => this.type(y)), t = this.compare([x, ...ts]);
    if (t === null) throw planErr(`Can not find compatible types to compare ${typeToString(x)} with [${names(ts)}]`);
    const expr = this.cast(e.expr, t), list = e.list.map((y) => this.cast(y, t));
    return expr === e.expr && list.every((y, i) => y === e.list[i]) ? e : new InListExpr(expr, list, e.negated);
  }
  private inSubquery(e: InSubqueryExpr): Expr {
    const s = e.subquery.plan.schema, tuple = e.expr.kind === 'scalarFn' && tupleValues(e.expr, s.length) !== null ? e.expr : null, values = tuple === null ? [e.expr] : tuple.args;
    const types = values.map((v, i) => this.subqueryType(this.type(v), s.field(i).type, 'InSubquery')), out = values.map((v, i) => this.cast(v, types[i]!));
    const q = castSubquery(e.subquery, types), x = out.every((v, i) => v === values[i]) ? e.expr : tuple === null ? out[0]! : new ScalarFnExpr(tuple.func, out);
    return x === e.expr && q === e.subquery ? e : new InSubqueryExpr(x, q, e.negated);
  }
  private subqueryType(a: DataType, b: DataType, what: string): DataType {
    const t = this.compare([a, b]);
    if (t === null) throw planErr(`expr type ${typeToString(a)} can't cast to ${typeToString(b)} in ${what}`);
    return t;
  }
  private setComparison(e: SetComparisonExpr): Expr {
    const a = this.type(e.expr), b = e.subquery.plan.schema.field(0).type;
    if ((isNumeric(a) && isString(b)) || (isNumeric(b) && isString(a))) throw planErr(`expr type ${typeToString(a)} can't cast to ${typeToString(b)} in SetComparison`);
    const t = this.subqueryType(a, b, 'SetComparison'), x = this.cast(e.expr, t), q: SubqueryPlan = castSubquery(e.subquery, [t]);
    return x === e.expr && q === e.subquery ? e : new SetComparisonExpr(x, e.op, e.quantifier, q);
  }
  private caseExpr(e: CaseExpr): Expr {
    const then = e.branches.map((b) => this.type(b[1])), other = e.otherwise && this.type(e.otherwise);
    let when: DataType = D.Boolean;
    if (e.operand !== null) {
      const x = this.type(e.operand), ts = e.branches.map((b) => this.type(b[0])), t = this.compare([x, ...ts]);
      if (t === null) throw planErr(`Failed to coerce case (${typeToString(x)}) and when (${names(ts)}) to common types in CASE WHEN expression`);
      when = t;
    }
    const t = caseType(then, other);
    if (t === null) throw planErr(`Failed to coerce then (${names(then)}) and else (${other === null ? 'None' : typeToString(other)}) to common types in CASE WHEN expression`);
    const operand = e.operand && this.cast(e.operand, when), otherwise = e.otherwise && this.cast(e.otherwise, t);
    const branches = e.branches.map(([w, r]) => {
      let x: Expr;
      try { x = this.cast(w, when); } catch (err) { throw err instanceof DataFusionError ? err.context(`WHEN expressions in CASE couldn't be converted to common type (${typeToString(when)})`) : err; }
      return [x, this.cast(r, t)] as const;
    });
    return operand === e.operand && otherwise === e.otherwise && branches.every(([w, r], i) => w === e.branches[i]![0] && r === e.branches[i]![1]) ? e : new CaseExpr(operand, branches, otherwise);
  }
  private aggregate(e: AggregateExpr): Expr {
    const types = this.argTypes(e.func, e.args), args = e.args.map((a, i) => this.cast(a, types[i]!)), filter = e.filter && this.cast(e.filter, D.Boolean);
    return filter === e.filter && args.every((a, i) => a === e.args[i]) ? e : e.with({ args, filter });
  }
  private window(e: WindowExpr): Expr {
    const frame = coerceFrame(e.frame, e.orderBy, this.schema), types = this.argTypes('aggregate' in e.func ? e.func.aggregate : e.func.window, e.args);
    const args = e.args.map((a, i) => this.cast(a, types[i]!)), filter = e.filter && this.cast(e.filter, D.Boolean);
    return frame === e.frame && filter === e.filter && args.every((a, i) => a === e.args[i]) ? e : e.with({ args, frame, filter });
  }
  private higherOrder(e: HigherOrderExpr): Expr {
    const s = this.schema, fields = e.args.map((a): FieldOrLambda => (a.kind === 'lambda' ? { lambda: fieldOf(a.body, s) } : { field: fieldOf(a, s) })), out = coerceHigherOrder(e.func, fields);
    const args = e.args.map((a, i) => { const f = out[i]!; return 'field' in f ? this.cast(a, f.field.type) : a; });
    return args.every((a, i) => a === e.args[i]) ? e : new HigherOrderExpr(e.func, args);
  }
}
/** Turns an integer number of days or a time of day into an interval or duration, which arrow has no cast for. */
function temporalOperand(e: Expr, op: Operator, from: DataType, want: DataType, other: DataType): Expr {
  const num = (v: number): Expr => new LiteralExpr(Scalar.int64(v));
  const nanos = (): Expr => {
    if (from.kind === 'Time32') return to(to(e, D.Int32), D.Int64).mul(num(from.unit === 'Second' ? 1e9 : 1e6));
    return from.kind === 'Time64' && from.unit === 'Microsecond' ? to(e, D.Int64).mul(num(1000)) : to(e, D.Int64);
  };
  if (op === '+' || op === '-') {
    if (isInteger(from) && typeEquals(want, MDN) && (other.kind === 'Date32' || other.kind === 'Date64')) return to(to((from.kind === 'Int64' ? e : to(e, D.Int64)).mul(num(SECONDS_IN_DAY)), D.Duration('Second')), MDN);
    if (from.kind === 'Time32' || from.kind === 'Time64') {
      if (typeEquals(want, NANOS) && other.kind === 'Timestamp' && other.unit === 'Nanosecond' && other.tz === null) return to(nanos(), NANOS);
      if (typeEquals(want, MDN) && typeEquals(other, MDN)) return to(to(nanos(), NANOS), MDN);
    }
  }
  throw planErr(`Cannot automatically convert ${typeToString(from)} to ${typeToString(want)}`);
}

// ---- window frames ----
const inner = (t: DataType): DataType | null => (t.kind === 'Dictionary' ? t.value : t.kind === 'RunEndEncoded' ? t.values.type : null);
/** The type of an offset in a RANGE frame over a column, or null when the column has none. */
function offsetType(t: DataType): DataType | null {
  if (isNumeric(t) || isString(t) || isBinary(t) || ['Null', 'List', 'LargeList', 'FixedSizeList', 'Boolean', 'Time32', 'Time64'].includes(t.kind)) return t;
  if (t.kind === 'Date32' || t.kind === 'Date64' || t.kind === 'Timestamp') return MDN;
  const v = inner(t);
  return v === null ? null : offsetType(v);
}
const comparesFreely = (t: DataType): boolean => { const v = inner(t); return v === null ? t.kind === 'Duration' || t.kind === 'Interval' : comparesFreely(v); };
const plainList = (t: DataType): boolean => { const v = inner(t); return v === null ? isList(t) && !t.kind.endsWith('View') : plainList(v); };
function checkFreeRange(keys: readonly SortKey[], s: DFSchema): void {
  for (const k of keys) {
    const t = typeOf(k.expr, s);
    if (!comparesFreely(t) && (offsetType(t) === null || plainList(t))) throw noRange(t);
  }
}
const noRange = (t: DataType): Error => planErr(`RANGE window frames are not supported for ORDER BY type ${typeToString(t)}`);
/** Converts the offsets of a frame to the type of the column it is ordered by. */
function coerceFrame(f: WindowFrame, keys: readonly SortKey[], s: DFSchema): WindowFrame {
  let t: DataType = D.UInt64;
  if (f.units === 'RANGE') {
    if (keys.length === 0) throw internalErr('ORDER BY column cannot be empty');
    const column = typeOf(keys[0]!.expr, s), offset = offsetType(column);
    if (offset === null) {
      if (!f.freeRange) throw noRange(column);
      checkFreeRange(keys, s);
      return f;
    }
    if (f.freeRange) checkFreeRange(keys.slice(1), s);
    else if (column.kind === 'RunEndEncoded' || !(isNumeric(offset) || offset.kind === 'Interval')) throw planErr(`RANGE with offset PRECEDING/FOLLOWING is not supported for ORDER BY type ${typeToString(offset)}`);
    t = offset;
  }
  const start = coerceBound(f.start, t), end = coerceBound(f.end, t);
  return start === f.start && end === f.end ? f : new WindowFrame(f.units, start, end);
}
function coerceBound(b: Bound, t: DataType): Bound {
  if (b.kind === 'current') return b;
  const v = coerceOffset(b.value, t);
  return v === b.value ? b : { kind: b.kind, value: v };
}
function coerceOffset(v: Scalar, t: DataType): Scalar {
  if (v.value === null) return typeEquals(v.type, t) ? v : new Scalar(t, null);
  if (v.type.kind !== 'Utf8') return v;
  try { return cast(v, t) as Scalar; } catch (e) {
    const wide = /^UInt(8|16|32)$/.test(t.kind) ? D.UInt64 : /^Int(8|16|32)$/.test(t.kind) ? D.Int64 : t.kind === 'Float16' || t.kind === 'Float32' ? D.Float64 : null;
    if (wide === null) throw e;
    // An offset too large for the column reaches past every row.
    try { cast(v, wide); } catch { throw execErr(`Cannot cast ${scalarText(v)} to ${typeToString(t)}`); }
    return new Scalar(t, null);
  }
}
