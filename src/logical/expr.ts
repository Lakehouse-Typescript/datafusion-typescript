import { DataType as D, type DataType, Field, type MapType, type Metadata, type StructType, debugField, debugStr, isList, isNested, typeToString } from '../arrow/datatype.ts';
import { Scalar, type Raw, Vector, UnionValue } from '../arrow/vector.ts';
import type { Operator } from '../arrow/coercion.ts';
import { DEFAULT_FORMAT, formatValue } from '../arrow/display.ts';
import { I64_MIN, I64_MAX, U64_MAX, formatDecimal, rustFloat, rustF16, norm, pow10 } from '../util/num.ts';
import { IntervalValue, MAX_DAY, MIN_DAY, formatDate } from '../util/time.ts';
import type { ScalarFunction, AggregateFunction, WindowFunction, HigherOrderFunction } from '../functions/types.ts';
import { TableRef, refEquals, splitIdent, columnText } from './schema.ts';
import type { LogicalPlan } from './plan.ts';
import { planErr } from '../util/errors.ts';

export type UnaryKind = 'not' | 'negative' | 'isNull' | 'isNotNull' | 'isTrue' | 'isFalse' | 'isUnknown' | 'isNotTrue' | 'isNotFalse' | 'isNotUnknown';
const IS_TEXT: Record<string, string> = {
  isNull: 'IS NULL', isNotNull: 'IS NOT NULL', isTrue: 'IS TRUE', isFalse: 'IS FALSE', isUnknown: 'IS UNKNOWN',
  isNotTrue: 'IS NOT TRUE', isNotFalse: 'IS NOT FALSE', isNotUnknown: 'IS NOT UNKNOWN',
};

/** One ORDER BY key. */
export class SortKey {
  readonly expr: Expr;
  readonly asc: boolean;
  readonly nullsFirst: boolean;
  constructor(expr: Expr, asc = true, nullsFirst = !asc) { this.expr = expr; this.asc = asc; this.nullsFirst = nullsFirst; }
  withExpr(e: Expr): SortKey { return e === this.expr ? this : new SortKey(e, this.asc, this.nullsFirst); }
  toString(): string { return `${this.expr} ${this.asc ? 'ASC' : 'DESC'} ${this.nullsFirst ? 'NULLS FIRST' : 'NULLS LAST'}`; }
}
export type Bound = { readonly kind: 'preceding' | 'following'; /** Null means unbounded. */ readonly value: Scalar } | { readonly kind: 'current' };
export const boundText = (b: Bound): string => (b.kind === 'current' ? 'CURRENT ROW' : `${b.value.isNull ? 'UNBOUNDED' : scalarText(b.value)} ${b.kind === 'preceding' ? 'PRECEDING' : 'FOLLOWING'}`);
export class WindowFrame {
  readonly units: 'ROWS' | 'RANGE' | 'GROUPS';
  readonly start: Bound;
  readonly end: Bound;
  constructor(units: 'ROWS' | 'RANGE' | 'GROUPS', start: Bound, end: Bound) { this.units = units; this.start = start; this.end = end; }
  /** The frame used when none is written. `strict` asks for ROWS (row_number and friends). */
  static default(ordered: boolean, strict = false): WindowFrame {
    const un = (kind: 'preceding' | 'following'): Bound => ({ kind, value: Scalar.uint64(null) });
    return ordered ? new WindowFrame(strict ? 'ROWS' : 'RANGE', un('preceding'), { kind: 'current' }) : new WindowFrame('ROWS', un('preceding'), un('following'));
  }
  get freeRange(): boolean { const f = (b: Bound): boolean => b.kind === 'current' || b.value.isNull; return f(this.start) && f(this.end); }
  toString(): string { return `${this.units} BETWEEN ${boundText(this.start)} AND ${boundText(this.end)}`; }
}
export type NullTreatment = 'IGNORE NULLS' | 'RESPECT NULLS';

/** What can appear where a value is expected: another expression or a plain JavaScript value. */
export type IntoExpr = Expr | string | number | bigint | boolean | Date | null | Uint8Array;

/** An expression of a logical plan. `kind` says which it is. Expressions never change. */
export type Expr =
  | ColumnExpr | LiteralExpr | AliasExpr | BinaryExpr | UnaryExpr | LikeExpr | BetweenExpr | CaseExpr | CastExpr | InListExpr | InSubqueryExpr
  | ExistsExpr | ScalarSubqueryExpr | SetComparisonExpr | ScalarFnExpr | AggregateExpr | WindowExpr | HigherOrderExpr | LambdaExpr | LambdaVarExpr
  | GroupingSetExpr | WildcardExpr | PlaceholderExpr | OuterRefExpr | UnnestExpr | VariableExpr;

/** Shared behaviour of every expression: tree access, naming and the fluent builders. */
export abstract class ExprBase {
  abstract readonly kind: string;
  /** Direct child expressions, in evaluation order. Subquery plans are not included. */
  abstract children(): readonly Expr[];
  /** The same node over other children, given in the order of `children()`. */
  abstract withChildren(c: readonly Expr[]): Expr;
  /** How plans print the expression. */
  abstract toString(): string;
  /** The name of the column the expression produces. */
  abstract schemaName(): string;
  private name_: string | null = null;
  /** `schemaName()`, remembered. */
  get outName(): string {
    if (this.name_ !== null) return this.name_;
    const e = this.self;
    if (e.kind !== 'binary' || (e.left.kind !== 'binary' && e.right.kind !== 'binary')) return (this.name_ = this.schemaName());
    // SQL lists of predicates often form a long chain. Cache child names before
    // asking their parent for its name, so the chain uses no call stack.
    const pending = [e];
    while (pending.length) {
      const node = pending[pending.length - 1]!;
      if (node.left.kind === 'binary' && node.left.name_ === null) pending.push(node.left);
      else if (node.right.kind === 'binary' && node.right.name_ === null) pending.push(node.right);
      else { node.name_ = node.schemaName(); pending.pop(); }
    }
    return e.name_!;
  }
  private get self(): Expr { return this as unknown as Expr; }

  alias(name: string): AliasExpr { return new AliasExpr(this.self, name); }
  as(name: string): AliasExpr { return this.alias(name); }
  private bin(op: Operator, o: IntoExpr): BinaryExpr { return new BinaryExpr(this.self, op, toExpr(o)); }
  eq(o: IntoExpr): BinaryExpr { return this.bin('=', o); }
  notEq(o: IntoExpr): BinaryExpr { return this.bin('!=', o); }
  lt(o: IntoExpr): BinaryExpr { return this.bin('<', o); }
  ltEq(o: IntoExpr): BinaryExpr { return this.bin('<=', o); }
  gt(o: IntoExpr): BinaryExpr { return this.bin('>', o); }
  gtEq(o: IntoExpr): BinaryExpr { return this.bin('>=', o); }
  and(o: IntoExpr): BinaryExpr { return this.bin('AND', o); }
  or(o: IntoExpr): BinaryExpr { return this.bin('OR', o); }
  add(o: IntoExpr): BinaryExpr { return this.bin('+', o); }
  sub(o: IntoExpr): BinaryExpr { return this.bin('-', o); }
  mul(o: IntoExpr): BinaryExpr { return this.bin('*', o); }
  div(o: IntoExpr): BinaryExpr { return this.bin('/', o); }
  mod(o: IntoExpr): BinaryExpr { return this.bin('%', o); }
  concat(o: IntoExpr): BinaryExpr { return this.bin('||', o); }
  isDistinctFrom(o: IntoExpr): BinaryExpr { return this.bin('IS DISTINCT FROM', o); }
  isNotDistinctFrom(o: IntoExpr): BinaryExpr { return this.bin('IS NOT DISTINCT FROM', o); }
  not(): UnaryExpr { return new UnaryExpr('not', this.self); }
  neg(): UnaryExpr { return new UnaryExpr('negative', this.self); }
  isNull(): UnaryExpr { return new UnaryExpr('isNull', this.self); }
  isNotNull(): UnaryExpr { return new UnaryExpr('isNotNull', this.self); }
  isTrue(): UnaryExpr { return new UnaryExpr('isTrue', this.self); }
  isFalse(): UnaryExpr { return new UnaryExpr('isFalse', this.self); }
  like(p: IntoExpr): LikeExpr { return new LikeExpr(this.self, toExpr(p), false, null, false); }
  notLike(p: IntoExpr): LikeExpr { return new LikeExpr(this.self, toExpr(p), true, null, false); }
  ilike(p: IntoExpr): LikeExpr { return new LikeExpr(this.self, toExpr(p), false, null, true); }
  between(low: IntoExpr, high: IntoExpr): BetweenExpr { return new BetweenExpr(this.self, false, toExpr(low), toExpr(high)); }
  notBetween(low: IntoExpr, high: IntoExpr): BetweenExpr { return new BetweenExpr(this.self, true, toExpr(low), toExpr(high)); }
  inList(list: readonly IntoExpr[], negated = false): InListExpr { return new InListExpr(this.self, list.map(toExpr), negated); }
  notInList(list: readonly IntoExpr[]): InListExpr { return this.inList(list, true); }
  cast(t: DataType): CastExpr { return new CastExpr(this.self, new Field('', t, true), false); }
  tryCast(t: DataType): CastExpr { return new CastExpr(this.self, new Field('', t, true), true); }
  sort(asc = true, nullsFirst = !asc): SortKey { return new SortKey(this.self, asc, nullsFirst); }
  asc(nullsFirst = false): SortKey { return new SortKey(this.self, true, nullsFirst); }
  desc(nullsFirst = true): SortKey { return new SortKey(this.self, false, nullsFirst); }
}

export class ColumnExpr extends ExprBase {
  readonly kind = 'column';
  readonly relation: TableRef | null;
  readonly name: string;
  constructor(relation: TableRef | null, name: string) { super(); this.relation = relation; this.name = name; }
  children(): readonly Expr[] { return NONE; }
  withChildren(): Expr { return this; }
  toString(): string { return this.relation === null ? this.name : `${this.relation}.${this.name}`; }
  schemaName(): string { return this.toString(); }
  quoted(): string { return columnText(this.relation, this.name); }
}
export class LiteralExpr extends ExprBase {
  readonly kind = 'literal';
  readonly value: Scalar;
  readonly metadata: Metadata | null;
  constructor(value: Scalar, metadata: Metadata | null = null) { super(); this.value = value; this.metadata = metadata; }
  children(): readonly Expr[] { return NONE; }
  withChildren(): Expr { return this; }
  toString(): string {
    const m = this.metadata;
    return scalarDebug(this.value) + (m === null || Object.keys(m).length === 0 ? '' : ` FieldMetadata { inner: {${Object.keys(m).sort().map((k) => `${debugStr(k)}: ${debugStr(m[k]!)}`).join(', ')}} }`);
  }
  schemaName(): string { return this.toString(); }
}
export class AliasExpr extends ExprBase {
  readonly kind = 'alias';
  readonly expr: Expr;
  readonly relation: TableRef | null;
  readonly name: string;
  readonly metadata: Metadata | null;
  constructor(expr: Expr, name: string, relation: TableRef | null = null, metadata: Metadata | null = null) { super(); this.expr = expr; this.name = name; this.relation = relation; this.metadata = metadata; }
  children(): readonly Expr[] { return [this.expr]; }
  withChildren(c: readonly Expr[]): Expr { return new AliasExpr(c[0]!, this.name, this.relation, this.metadata); }
  toString(): string { return `${this.expr} AS ${this.name}`; }
  schemaName(): string { return this.relation === null ? this.name : `${this.relation}.${this.name}`; }
}
const PRECEDENCE: Record<string, number> = { OR: 5, AND: 10, '=': 15, '!=': 15, '<=': 15, '>=': 15, '<': 20, '>': 20, '~~': 25, '!~~': 25, '~~*': 25, '!~~*': 25, '+': 40, '-': 40, '*': 45, '/': 45, '%': 45 };
export const precedence = (op: Operator): number => PRECEDENCE[op] ?? 30;
export class BinaryExpr extends ExprBase {
  readonly kind = 'binary';
  readonly left: Expr;
  readonly op: Operator;
  readonly right: Expr;
  constructor(left: Expr, op: Operator, right: Expr) { super(); this.left = left; this.op = op; this.right = right; }
  children(): readonly Expr[] { return [this.left, this.right]; }
  withChildren(c: readonly Expr[]): Expr { return new BinaryExpr(c[0]!, this.op, c[1]!); }
  toString(): string {
    const p = precedence(this.op);
    const side = (e: Expr): string => (e.kind === 'binary' && precedence(e.op) < p ? `(${e})` : String(e));
    return `${side(this.left)} ${this.op} ${side(this.right)}`;
  }
  schemaName(): string { return `${this.left.outName} ${this.op} ${this.right.outName}`; }
}
export class UnaryExpr extends ExprBase {
  readonly kind = 'unary';
  readonly op: UnaryKind;
  readonly expr: Expr;
  constructor(op: UnaryKind, expr: Expr) { super(); this.op = op; this.expr = expr; }
  children(): readonly Expr[] { return [this.expr]; }
  withChildren(c: readonly Expr[]): Expr { return new UnaryExpr(this.op, c[0]!); }
  private show(e: string): string { return this.op === 'not' ? `NOT ${e}` : this.op === 'negative' ? `(- ${e})` : `${e} ${IS_TEXT[this.op]}`; }
  toString(): string { return this.show(String(this.expr)); }
  schemaName(): string { return this.show(this.expr.outName); }
}
export class LikeExpr extends ExprBase {
  readonly kind = 'like';
  readonly expr: Expr;
  readonly pattern: Expr;
  readonly negated: boolean;
  readonly escape: string | null;
  readonly caseInsensitive: boolean;
  /** SIMILAR TO rather than LIKE. */
  readonly similar: boolean;
  constructor(expr: Expr, pattern: Expr, negated: boolean, escape: string | null, caseInsensitive: boolean, similar = false) { super(); this.expr = expr; this.pattern = pattern; this.negated = negated; this.escape = escape; this.caseInsensitive = caseInsensitive; this.similar = similar; }
  children(): readonly Expr[] { return [this.expr, this.pattern]; }
  withChildren(c: readonly Expr[]): Expr { return new LikeExpr(c[0]!, c[1]!, this.negated, this.escape, this.caseInsensitive, this.similar); }
  private get word(): string { return (this.negated ? 'NOT ' : '') + (this.similar ? 'SIMILAR TO' : this.caseInsensitive ? 'ILIKE' : 'LIKE'); }
  toString(): string { return `${this.expr} ${this.word} ${this.pattern}${this.escape === null ? '' : ` ESCAPE '${this.escape}'`}`; }
  schemaName(): string { return `${this.expr.outName} ${this.word} ${this.pattern.outName}${this.escape === null ? '' : ` CHAR '${this.escape}'`}`; }
}
export class BetweenExpr extends ExprBase {
  readonly kind = 'between';
  readonly expr: Expr;
  readonly negated: boolean;
  readonly low: Expr;
  readonly high: Expr;
  constructor(expr: Expr, negated: boolean, low: Expr, high: Expr) { super(); this.expr = expr; this.negated = negated; this.low = low; this.high = high; }
  children(): readonly Expr[] { return [this.expr, this.low, this.high]; }
  withChildren(c: readonly Expr[]): Expr { return new BetweenExpr(c[0]!, this.negated, c[1]!, c[2]!); }
  toString(): string { return `${this.expr} ${this.negated ? 'NOT ' : ''}BETWEEN ${this.low} AND ${this.high}`; }
  schemaName(): string { return `${this.expr.outName} ${this.negated ? 'NOT ' : ''}BETWEEN ${this.low.outName} AND ${this.high.outName}`; }
}
export class CaseExpr extends ExprBase {
  readonly kind = 'case';
  readonly operand: Expr | null;
  readonly branches: readonly (readonly [when: Expr, then: Expr])[];
  readonly otherwise: Expr | null;
  constructor(operand: Expr | null, branches: readonly (readonly [Expr, Expr])[], otherwise: Expr | null) { super(); this.operand = operand; this.branches = branches; this.otherwise = otherwise; }
  children(): readonly Expr[] { return [...(this.operand ? [this.operand] : []), ...this.branches.flat(), ...(this.otherwise ? [this.otherwise] : [])]; }
  withChildren(c: readonly Expr[]): Expr {
    let i = 0;
    const operand = this.operand ? c[i++]! : null;
    const branches = this.branches.map(() => [c[i++]!, c[i++]!] as const);
    return new CaseExpr(operand, branches, this.otherwise ? c[i]! : null);
  }
  private show(f: (e: Expr) => string): string {
    return `CASE ${this.operand ? f(this.operand) + ' ' : ''}${this.branches.map(([w, t]) => `WHEN ${f(w)} THEN ${f(t)} `).join('')}${this.otherwise ? `ELSE ${f(this.otherwise)} ` : ''}END`;
  }
  toString(): string { return this.show(String); }
  schemaName(): string { return this.show((e) => e.outName); }
}
export class CastExpr extends ExprBase {
  readonly kind = 'cast';
  readonly expr: Expr;
  /** The target. An empty name means only the type was given. */
  readonly field: Field;
  readonly safe: boolean;
  constructor(expr: Expr, field: Field, safe: boolean) { super(); this.expr = expr; this.field = field; this.safe = safe; }
  get type(): DataType { return this.field.type; }
  children(): readonly Expr[] { return [this.expr]; }
  withChildren(c: readonly Expr[]): Expr { return new CastExpr(c[0]!, this.field, this.safe); }
  toString(): string { return `${this.safe ? 'TRY_CAST' : 'CAST'}(${this.expr} AS ${typeAndMetadata(this.field)})`; }
  schemaName(): string { return this.expr.outName; }
}
export function typeAndMetadata(f: Field): string {
  const ks = Object.keys(f.metadata).sort();
  return typeToString(f.type) + (ks.length === 0 ? '' : `<{${ks.map((k) => `${debugStr(k)}: ${debugStr(f.metadata[k]!)}`).join(', ')}}>`);
}
export class InListExpr extends ExprBase {
  readonly kind = 'inList';
  readonly expr: Expr;
  readonly list: readonly Expr[];
  readonly negated: boolean;
  constructor(expr: Expr, list: readonly Expr[], negated: boolean) { super(); this.expr = expr; this.list = list; this.negated = negated; }
  children(): readonly Expr[] { return [this.expr, ...this.list]; }
  withChildren(c: readonly Expr[]): Expr { return new InListExpr(c[0]!, c.slice(1), this.negated); }
  toString(): string { return `${this.expr} ${this.negated ? 'NOT IN' : 'IN'} ([${this.list.join(', ')}])`; }
  schemaName(): string { return `${this.expr.outName} ${this.negated ? 'NOT IN' : 'IN'} ${this.list.map((e) => e.outName).join(', ')}`; }
}
/** A query nested in an expression, with the outer columns it mentions. */
export class SubqueryPlan {
  readonly plan: LogicalPlan;
  readonly outerRefs: readonly OuterRefExpr[];
  constructor(plan: LogicalPlan, outerRefs: readonly OuterRefExpr[] = []) { this.plan = plan; this.outerRefs = outerRefs; }
  withPlan(p: LogicalPlan): SubqueryPlan { return p === this.plan ? this : new SubqueryPlan(p, this.outerRefs); }
}
export class InSubqueryExpr extends ExprBase {
  readonly kind = 'inSubquery';
  readonly expr: Expr;
  readonly subquery: SubqueryPlan;
  readonly negated: boolean;
  constructor(expr: Expr, subquery: SubqueryPlan, negated: boolean) { super(); this.expr = expr; this.subquery = subquery; this.negated = negated; }
  children(): readonly Expr[] { return [this.expr]; }
  withChildren(c: readonly Expr[]): Expr { return new InSubqueryExpr(c[0]!, this.subquery, this.negated); }
  toString(): string { return `${this.expr} ${this.negated ? 'NOT IN' : 'IN'} (<subquery>)`; }
  schemaName(): string { return this.negated ? 'NOT IN' : 'IN'; }
}
export class ExistsExpr extends ExprBase {
  readonly kind = 'exists';
  readonly subquery: SubqueryPlan;
  readonly negated: boolean;
  constructor(subquery: SubqueryPlan, negated: boolean) { super(); this.subquery = subquery; this.negated = negated; }
  children(): readonly Expr[] { return NONE; }
  withChildren(): Expr { return this; }
  toString(): string { return `${this.schemaName()} (<subquery>)`; }
  schemaName(): string { return this.negated ? 'NOT EXISTS' : 'EXISTS'; }
}
export class ScalarSubqueryExpr extends ExprBase {
  readonly kind = 'scalarSubquery';
  readonly subquery: SubqueryPlan;
  constructor(subquery: SubqueryPlan) { super(); this.subquery = subquery; }
  children(): readonly Expr[] { return NONE; }
  withChildren(): Expr { return this; }
  toString(): string { return '(<subquery>)'; }
  schemaName(): string { return this.subquery.plan.schema.field(0).name; }
}
export class SetComparisonExpr extends ExprBase {
  readonly kind = 'setComparison';
  readonly expr: Expr;
  readonly op: Operator;
  readonly quantifier: 'ANY' | 'ALL';
  readonly subquery: SubqueryPlan;
  constructor(expr: Expr, op: Operator, quantifier: 'ANY' | 'ALL', subquery: SubqueryPlan) { super(); this.expr = expr; this.op = op; this.quantifier = quantifier; this.subquery = subquery; }
  children(): readonly Expr[] { return [this.expr]; }
  withChildren(c: readonly Expr[]): Expr { return new SetComparisonExpr(c[0]!, this.op, this.quantifier, this.subquery); }
  toString(): string { return `${this.expr} ${this.op} ${this.quantifier} (<subquery>)`; }
  schemaName(): string { return `${this.expr.outName} ${this.op} ${this.quantifier}`; }
}
export class ScalarFnExpr extends ExprBase {
  readonly kind = 'scalarFn';
  readonly func: ScalarFunction;
  readonly args: readonly Expr[];
  constructor(func: ScalarFunction, args: readonly Expr[]) { super(); this.func = func; this.args = args; }
  children(): readonly Expr[] { return this.args; }
  withChildren(c: readonly Expr[]): Expr { return new ScalarFnExpr(this.func, c); }
  toString(): string { return `${this.func.name}(${this.args.join(', ')})`; }
  schemaName(): string { return this.func.schemaName ? this.func.schemaName(this.args) : `${this.func.name}(${commaNames(this.args, ',')})`; }
}
const commaNames = (es: readonly Expr[], sep: string): string => es.map((e) => e.outName).join(sep);
const sortNames = (s: readonly SortKey[]): string => s.join(', ');
export class AggregateExpr extends ExprBase {
  readonly kind = 'aggregate';
  readonly func: AggregateFunction;
  readonly args: readonly Expr[];
  readonly distinct: boolean;
  readonly filter: Expr | null;
  readonly orderBy: readonly SortKey[];
  readonly nullTreatment: NullTreatment | null;
  constructor(func: AggregateFunction, args: readonly Expr[], distinct = false, filter: Expr | null = null, orderBy: readonly SortKey[] = [], nullTreatment: NullTreatment | null = null) { super(); this.func = func; this.args = args; this.distinct = distinct; this.filter = filter; this.orderBy = orderBy; this.nullTreatment = nullTreatment; }
  children(): readonly Expr[] { return [...this.args, ...(this.filter ? [this.filter] : []), ...this.orderBy.map((s) => s.expr)]; }
  withChildren(c: readonly Expr[]): Expr {
    let i = this.args.length;
    const args = c.slice(0, i), filter = this.filter ? c[i++]! : null;
    return new AggregateExpr(this.func, args, this.distinct, filter, this.orderBy.map((s) => s.withExpr(c[i++]!)), this.nullTreatment);
  }
  with(p: { args?: readonly Expr[]; distinct?: boolean; filter?: Expr | null; orderBy?: readonly SortKey[]; func?: AggregateFunction }): AggregateExpr {
    return new AggregateExpr(p.func ?? this.func, p.args ?? this.args, p.distinct ?? this.distinct, p.filter === undefined ? this.filter : p.filter, p.orderBy ?? this.orderBy, this.nullTreatment);
  }
  toString(): string {
    return `${this.func.name}(${this.distinct ? 'DISTINCT ' : ''}${this.args.join(', ')})${this.nullTreatment ? ` ${this.nullTreatment}` : ''}${this.filter ? ` FILTER (WHERE ${this.filter})` : ''}${this.orderBy.length ? ` ORDER BY [${this.orderBy.join(', ')}]` : ''}`;
  }
  schemaName(): string {
    if (this.func.schemaName) return this.func.schemaName(this);
    const within = this.func.withinGroup === true, args = within && this.orderBy.length > 0 ? this.args.slice(1) : this.args;
    return `${this.func.name}(${this.distinct ? 'DISTINCT ' : ''}${commaNames(args, ',')})${this.nullTreatment ? ` ${this.nullTreatment}` : ''}${this.filter ? ` FILTER (WHERE ${this.filter})` : ''}${this.orderBy.length ? ` ${within ? 'WITHIN GROUP' : 'ORDER BY'} [${sortNames(this.orderBy)}]` : ''}`;
  }
}
export type WindowFunc = { readonly aggregate: AggregateFunction } | { readonly window: WindowFunction };
export class WindowExpr extends ExprBase {
  readonly kind = 'window';
  readonly func: WindowFunc;
  readonly args: readonly Expr[];
  readonly partitionBy: readonly Expr[];
  readonly orderBy: readonly SortKey[];
  readonly frame: WindowFrame;
  readonly filter: Expr | null;
  readonly nullTreatment: NullTreatment | null;
  readonly distinct: boolean;
  constructor(func: WindowFunc, args: readonly Expr[], partitionBy: readonly Expr[] = [], orderBy: readonly SortKey[] = [], frame: WindowFrame = WindowFrame.default(orderBy.length > 0),
    filter: Expr | null = null, nullTreatment: NullTreatment | null = null, distinct = false) {
    super(); this.func = func; this.args = args; this.partitionBy = partitionBy; this.orderBy = orderBy; this.frame = frame; this.filter = filter; this.nullTreatment = nullTreatment; this.distinct = distinct;
  }
  get name(): string { return 'aggregate' in this.func ? this.func.aggregate.name : this.func.window.name; }
  children(): readonly Expr[] { return [...this.args, ...this.partitionBy, ...this.orderBy.map((s) => s.expr), ...(this.filter ? [this.filter] : [])]; }
  withChildren(c: readonly Expr[]): Expr {
    const a = this.args.length, p = a + this.partitionBy.length, o = p + this.orderBy.length;
    return new WindowExpr(this.func, c.slice(0, a), c.slice(a, p), this.orderBy.map((s, i) => s.withExpr(c[p + i]!)), this.frame, this.filter ? c[o]! : null, this.nullTreatment, this.distinct);
  }
  with(p: { args?: readonly Expr[]; partitionBy?: readonly Expr[]; orderBy?: readonly SortKey[]; frame?: WindowFrame; filter?: Expr | null; nullTreatment?: NullTreatment | null; distinct?: boolean }): WindowExpr {
    return new WindowExpr(this.func, p.args ?? this.args, p.partitionBy ?? this.partitionBy, p.orderBy ?? this.orderBy, p.frame ?? this.frame, p.filter === undefined ? this.filter : p.filter, p.nullTreatment === undefined ? this.nullTreatment : p.nullTreatment, p.distinct ?? this.distinct);
  }
  private tail(names: (es: readonly Expr[]) => string, orders: string): string {
    return `${this.filter ? ` FILTER (WHERE ${this.filter})` : ''}${this.partitionBy.length ? ` PARTITION BY [${names(this.partitionBy)}]` : ''}${this.orderBy.length ? ` ORDER BY [${orders}]` : ''} ${this.frame}`;
  }
  toString(): string {
    const nt = this.nullTreatment ? ('aggregate' in this.func ? ` ${this.nullTreatment}` : this.nullTreatment) : '';
    return `${this.name}(${this.distinct ? 'DISTINCT ' : ''}${this.args.join(', ')})${nt}${this.tail((e) => e.join(', '), this.orderBy.join(', '))}`;
  }
  schemaName(): string {
    const nt = this.nullTreatment ? ` ${this.nullTreatment}` : '';
    if ('aggregate' in this.func && this.func.aggregate.windowSchemaName) return this.func.aggregate.windowSchemaName(this);
    return `${this.name}(${this.distinct ? 'DISTINCT ' : ''}${commaNames(this.args, 'aggregate' in this.func ? ', ' : ',')})${nt}${this.tail((e) => commaNames(e, ', '), sortNames(this.orderBy))}`;
  }
}
export class HigherOrderExpr extends ExprBase {
  readonly kind = 'higherOrder';
  readonly func: HigherOrderFunction;
  readonly args: readonly Expr[];
  constructor(func: HigherOrderFunction, args: readonly Expr[]) { super(); this.func = func; this.args = args; }
  children(): readonly Expr[] { return this.args; }
  withChildren(c: readonly Expr[]): Expr { return new HigherOrderExpr(this.func, c); }
  toString(): string { return `${this.func.name}(${this.args.join(', ')})`; }
  schemaName(): string { return `${this.func.name}(${commaNames(this.args, ',')})`; }
}
export class LambdaExpr extends ExprBase {
  readonly kind = 'lambda';
  readonly params: readonly string[];
  readonly body: Expr;
  constructor(params: readonly string[], body: Expr) { super(); this.params = params; this.body = body; }
  children(): readonly Expr[] { return [this.body]; }
  withChildren(c: readonly Expr[]): Expr { return new LambdaExpr(this.params, c[0]!); }
  toString(): string { return `(${this.params.join(', ')}) -> ${this.body}`; }
  schemaName(): string { return `(${this.params.join(', ')}) -> ${this.body.outName}`; }
}
export class LambdaVarExpr extends ExprBase {
  readonly kind = 'lambdaVar';
  readonly name: string;
  readonly field: Field | null;
  constructor(name: string, field: Field | null) { super(); this.name = name; this.field = field; }
  children(): readonly Expr[] { return NONE; }
  withChildren(): Expr { return this; }
  toString(): string { return this.name; }
  schemaName(): string { return this.name; }
}
export class GroupingSetExpr extends ExprBase {
  readonly kind = 'groupingSet';
  readonly type: 'ROLLUP' | 'CUBE' | 'GROUPING SETS';
  /** One list per set; ROLLUP and CUBE keep their columns in the only list. */
  readonly sets: readonly (readonly Expr[])[];
  constructor(type: 'ROLLUP' | 'CUBE' | 'GROUPING SETS', sets: readonly (readonly Expr[])[]) { super(); this.type = type; this.sets = sets; }
  children(): readonly Expr[] { return this.sets.flat(); }
  withChildren(c: readonly Expr[]): Expr { let i = 0; return new GroupingSetExpr(this.type, this.sets.map((s) => s.map(() => c[i++]!))); }
  /** Distinct expressions over all sets, in order of appearance. */
  distinct(): Expr[] { const out: Expr[] = [], seen = new Set<string>(); for (const e of this.children()) { const k = exprKey(e); if (!seen.has(k)) { seen.add(k); out.push(e); } } return out; }
  toString(): string { return this.type === 'GROUPING SETS' ? `GROUPING SETS (${this.sets.map((s) => `(${s.join(', ')})`).join(', ')})` : `${this.type} (${this.sets[0]!.join(', ')})`; }
  schemaName(): string { return this.type === 'GROUPING SETS' ? `GROUPING SETS (${this.sets.map((s) => `(${commaNames(s, ', ')})`).join('')})` : `ROLLUP (${commaNames(this.sets[0]!, ', ')})`; }
}
export interface WildcardOptions { readonly exclude: readonly string[]; readonly except: readonly string[]; readonly replace: readonly { readonly expr: Expr; readonly name: string }[]; readonly ilike: string | null; readonly rename: readonly { readonly from: string; readonly to: string }[] }
export class WildcardExpr extends ExprBase {
  readonly kind = 'wildcard';
  readonly qualifier: TableRef | null;
  readonly options: WildcardOptions | null;
  constructor(qualifier: TableRef | null = null, options: WildcardOptions | null = null) { super(); this.qualifier = qualifier; this.options = options; }
  children(): readonly Expr[] { return NONE; }
  withChildren(): Expr { return this; }
  toString(): string { return this.qualifier === null ? '*' : `${this.qualifier}.*`; }
  schemaName(): string { return this.toString(); }
}
export class PlaceholderExpr extends ExprBase {
  readonly kind = 'placeholder';
  readonly id: string;
  readonly field: Field | null;
  constructor(id: string, field: Field | null = null) { super(); this.id = id; this.field = field; }
  children(): readonly Expr[] { return NONE; }
  withChildren(): Expr { return this; }
  toString(): string { return this.id; }
  schemaName(): string { return this.id; }
}
/** A column of an enclosing query, seen from inside a subquery. */
export class OuterRefExpr extends ExprBase {
  readonly kind = 'outerRef';
  readonly field: Field;
  readonly column: ColumnExpr;
  constructor(field: Field, column: ColumnExpr) { super(); this.field = field; this.column = column; }
  children(): readonly Expr[] { return NONE; }
  withChildren(): Expr { return this; }
  toString(): string { return `outer_ref(${this.column})`; }
  schemaName(): string { return this.toString(); }
}
export class UnnestExpr extends ExprBase {
  readonly kind = 'unnest';
  readonly expr: Expr;
  readonly outer: boolean;
  constructor(expr: Expr, outer = false) { super(); this.expr = expr; this.outer = outer; }
  children(): readonly Expr[] { return [this.expr]; }
  withChildren(c: readonly Expr[]): Expr { return new UnnestExpr(c[0]!, this.outer); }
  toString(): string { return `UNNEST(${this.expr})`; }
  schemaName(): string { return `${this.outer ? 'UNNEST_OUTER' : 'UNNEST'}(${this.expr.outName})`; }
}
export class VariableExpr extends ExprBase {
  readonly kind = 'variable';
  readonly names: readonly string[];
  readonly field: Field;
  constructor(names: readonly string[], field: Field) { super(); this.names = names; this.field = field; }
  children(): readonly Expr[] { return NONE; }
  withChildren(): Expr { return this; }
  toString(): string { return this.names.join('.'); }
  schemaName(): string { return this.toString(); }
}
const NONE: readonly Expr[] = Object.freeze([]);

/** A date the calendar of the original does not reach has no text. */
const dateText = (days: number): string => { const d = Math.trunc(days); return d < MIN_DAY || d > MAX_DAY ? '' : formatDate(d); };
/** `ScalarValue`'s Display text. */
export function scalarText(s: Scalar): string {
  const { type: t, value: v } = s;
  if (t.kind === 'Dictionary') return scalarText(new Scalar(t.value, v));
  if (t.kind === 'RunEndEncoded') return scalarText(new Scalar(t.values.type, v));
  if (v === null) return isList(t) ? '' : 'NULL';
  switch (t.kind) {
    case 'Boolean': return String(v);
    case 'Float16': return rustF16(v as number);
    case 'Float32': return rustFloat(v as number, true);
    case 'Float64': return rustFloat(v as number);
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': return formatDecimal(v as number, t.scale);
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return v as string;
    case 'Binary': case 'LargeBinary': case 'BinaryView': case 'FixedSizeBinary': { const b = v as Uint8Array; return Array.from(b.subarray(0, 10), (x) => x.toString(16).toUpperCase().padStart(2, '0')).join('') + (b.length > 10 ? '...' : ''); }
    case 'Date32': return dateText(v as number);
    case 'Date64': return dateText(Number(v) / 86400000);
    case 'Interval': {
      const iv = v as IntervalValue;
      if (t.unit === 'YearMonth') return String(iv.months);
      return t.unit === 'DayTime' ? `IntervalDayTime { days: ${iv.days}, milliseconds: ${iv.nanos / 1_000_000n} }` : `IntervalMonthDayNano { months: ${iv.months}, days: ${iv.days}, nanoseconds: ${iv.nanos} }`;
    }
    case 'Struct': return `{${t.fields.map((f, i) => `${f.name}:${f.type.kind === 'Struct' ? scalarText(new Scalar(f.type, (v as readonly Raw[])[i]!)) : formatValue(f.type, (v as readonly Raw[])[i]!)}`).join(',')}}`;
    case 'Map': return mapText(t, v as Vector, (x) => x);
    case 'Union': { const u = v as UnionValue; return `${u.typeId}:${scalarText(new Scalar(t.fields.find((f) => f[0] === u.typeId)![1].type, u.value))}`; }
    default: return isNested(t) ? formatValue(t, v, DEFAULT_FORMAT) : String(v);
  }
}
function mapText(t: MapType, entries: Vector, quote: (s: string) => string): string {
  const e = entries.plain(), [k, x] = (t.entries.type as StructType).fields, ps: string[] = [];
  for (let i = 0; i < e.length; i++) ps.push(`${quote(formatValue(k!.type, e.children[0]!.get(i)))}:${quote(formatValue(x!.type, e.children[1]!.get(i)))}`);
  return `[{${ps.join(',')}}]`;
}
/** `ScalarValue`'s Debug text: `Int64(1)`, `Utf8("a")`. */
export function scalarDebug(s: Scalar): string {
  const { type: t, value: v } = s, txt = scalarText(s);
  switch (t.kind) {
    case 'Null': return 'NULL';
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': return v === null ? `${t.kind}(NULL,${t.precision},${t.scale})` : `${t.kind}(${txt},${t.precision},${t.scale})`;
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return v === null ? `${t.kind}(NULL)` : `${t.kind}("${txt}")`;
    case 'Binary': case 'LargeBinary': case 'BinaryView': return v === null ? `${t.kind}(NULL)` : `${t.kind}("${(v as Uint8Array).join(',')}")`;
    case 'FixedSizeBinary': return v === null ? `FixedSizeBinary(${t.size}, NULL)` : `FixedSizeBinary(${t.size}, "${(v as Uint8Array).join(',')}")`;
    case 'Date32': case 'Date64': return `${t.kind}("${txt}")`;
    case 'Timestamp': return `Timestamp${t.unit}(${txt}, ${t.tz === null ? 'None' : `Some(${debugStr(t.tz)})`})`;
    case 'Time32': case 'Time64': case 'Duration': return `${t.kind}${t.unit}("${txt}")`;
    case 'Interval': return `Interval${t.unit}("${txt}")`;
    case 'Struct': return v === null ? `Struct({${t.fields.map((f) => `${f.name}:`).join(',')}})` : `Struct({${t.fields.map((f, i) => `${f.name}:${formatValue(f.type, (v as readonly Raw[])[i]!)}`).join(',')}})`;
    case 'Map': return `Map(${v === null ? '[NULL]' : mapText(t, v as Vector, debugStr)})`;
    case 'Union': return v === null ? 'Union(NULL)' : `Union(${txt})`;
    case 'Dictionary': return `Dictionary(${typeToString(t.key)}, ${scalarDebug(new Scalar(t.value, v))})`;
    case 'RunEndEncoded': return `RunEndEncoded(${debugField(t.runEnds)}, ${debugField(t.values)}, ${scalarDebug(new Scalar(t.values.type, v))})`;
    default: return `${t.kind}(${txt})`;
  }
}

/** Parses `a.b."C d"` into a column, lowercasing unquoted parts. */
export function parseColumn(s: string): ColumnExpr {
  const p = splitIdent(s), n = p.length;
  if (n === 1) return new ColumnExpr(null, p[0]!);
  if (n > 4) return new ColumnExpr(null, s);
  return new ColumnExpr(new TableRef(p[n - 2]!, p[n - 3] ?? null, p[n - 4] ?? null), p[n - 1]!);
}
/** A literal of the closest Arrow type: integers are Int64, other numbers Float64, strings Utf8, dates Timestamp(ns, UTC-less). */
export function literal(v: IntoExpr | Scalar): LiteralExpr {
  if (v instanceof Scalar) return new LiteralExpr(v);
  if (v === null) return new LiteralExpr(Scalar.null());
  switch (typeof v) {
    case 'string': return new LiteralExpr(Scalar.utf8(v));
    case 'boolean': return new LiteralExpr(Scalar.bool(v));
    case 'bigint':
      if (v >= I64_MIN && v <= I64_MAX) return new LiteralExpr(Scalar.int64(v));
      if (v > I64_MAX && v <= U64_MAX) return new LiteralExpr(Scalar.uint64(v));
      if (v <= -pow10(76) || v >= pow10(76)) throw planErr('A bigint literal can have at most 76 digits');
      return new LiteralExpr(new Scalar(D.Decimal256(76, 0), v));
    case 'number': return new LiteralExpr(Number.isSafeInteger(v) ? Scalar.int64(v) : Scalar.float64(v));
    default:
      if (v instanceof Date) {
        const ms = v.getTime();
        if (Number.isNaN(ms)) throw planErr('An invalid Date is not a value for a query');
        const ns = BigInt(ms) * 1_000_000n;
        return new LiteralExpr(ns >= I64_MIN && ns <= I64_MAX ? new Scalar(D.Timestamp('Nanosecond', 'UTC'), norm(ns)) : new Scalar(D.Timestamp('Millisecond', 'UTC'), ms));
      }
      if (v instanceof Uint8Array) return new LiteralExpr(new Scalar(D.Binary, new Uint8Array(v)));
      if (v instanceof LiteralExpr) return v;
      throw planErr('literal() takes a JavaScript value, not an expression');
  }
}
export const toExpr = (v: IntoExpr): Expr => (v instanceof ExprBase ? (v as Expr) : literal(v as string));

const ids = new WeakMap<object, number>();
let nextId = 1;
/** A small number that stays with an object. */
export function objectId(o: object): number { let i = ids.get(o); if (i === undefined) { i = nextId++; ids.set(o, i); } return i; }

const keys = new WeakMap<object, string>();
/** Text that is equal exactly when two expressions are structurally equal. */
export function exprKey(e: Expr): string {
  let k = keys.get(e);
  if (k === undefined) { k = nodeKey(e, exprKey); keys.set(e, k); }
  return k;
}
const lit = (s: string): string => `${s.length}:${s}`;
const refKey = (r: TableRef | null): string => (r === null ? '~' : lit(JSON.stringify([r.catalog, r.schema, r.table])));
const sortsKey = (s: readonly SortKey[], key: (e: Expr) => string): string => s.map((x) => `${key(x.expr)}${x.asc ? 'a' : 'd'}${x.nullsFirst ? 'f' : 'l'}`).join(',');
const metaKey = (m: Metadata | null): string => (m === null ? '' : JSON.stringify(Object.entries(m).sort()));
/** The key of an expression made from keys of its children, which may be any text that tells them apart. */
export function nodeKey(e: Expr, key: (e: Expr) => string): string {
  const list = (es: readonly Expr[]): string => `[${es.map(key).join(',')}]`;
  switch (e.kind) {
    case 'column': return `c${refKey(e.relation)}${lit(e.name)}`;
    case 'literal': return `l${lit(typeToString(e.value.type) + scalarDebug(e.value))}${metaKey(e.metadata)}`;
    case 'alias': return `a${refKey(e.relation)}${lit(e.name)}${metaKey(e.metadata)}(${key(e.expr)})`;
    case 'binary': return `(${key(e.left)} ${e.op} ${key(e.right)})`;
    case 'unary': return `${e.op}(${key(e.expr)})`;
    case 'like': return `like${e.similar ? 's' : ''}${e.negated ? 'n' : ''}${e.caseInsensitive ? 'i' : ''}${e.escape ?? ''}(${key(e.expr)},${key(e.pattern)})`;
    case 'between': return `btw${e.negated ? 'n' : ''}${list(e.children())}`;
    case 'case': return `case${e.operand ? 'o' : ''}${e.otherwise ? 'e' : ''}${list(e.children())}`;
    case 'cast': return `cast${e.safe ? 't' : ''}${lit(e.field.name)}${typeToString(e.field.type)}${e.field.nullable ? '' : '!'}${metaKey(e.field.metadata)}(${key(e.expr)})`;
    case 'inList': return `in${e.negated ? 'n' : ''}${list(e.children())}`;
    case 'inSubquery': return `insq${e.negated ? 'n' : ''}#${planKey(e.subquery)}(${key(e.expr)})`;
    case 'exists': return `ex${e.negated ? 'n' : ''}#${planKey(e.subquery)}`;
    case 'scalarSubquery': return `sq#${planKey(e.subquery)}`;
    case 'setComparison': return `sc${e.op}${e.quantifier}#${planKey(e.subquery)}(${key(e.expr)})`;
    case 'scalarFn': return `f${objectId(e.func)}${list(e.args)}`;
    case 'aggregate': return `g${objectId(e.func)}${e.distinct ? 'd' : ''}${e.nullTreatment ?? ''}${list(e.args)}${e.filter ? key(e.filter) : ''}|${sortsKey(e.orderBy, key)}`;
    case 'window': return `w${objectId('aggregate' in e.func ? e.func.aggregate : e.func.window)}${e.distinct ? 'd' : ''}${e.nullTreatment ?? ''}${list(e.args)}${list(e.partitionBy)}|${sortsKey(e.orderBy, key)}|${e.frame}${e.filter ? key(e.filter) : ''}`;
    case 'higherOrder': return `h${objectId(e.func)}${list(e.args)}`;
    case 'lambda': return `lam${e.params.map(lit).join('')}(${key(e.body)})`;
    case 'lambdaVar': return `lv${lit(e.name)}`;
    case 'groupingSet': return `gs${e.type}${e.sets.map(list).join('')}`;
    case 'wildcard': return `*${refKey(e.qualifier)}`;
    // The type is not known everywhere: array literals do not see the types of PREPARE.
    case 'placeholder': return `$${lit(e.id)}${e.field === null ? '' : `${lit(e.field.name)}${typeToString(e.field.type)}${e.field.nullable ? '' : '!'}${metaKey(e.field.metadata)}`}`;
    case 'outerRef': return `o${exprKey(e.column)}`;
    case 'unnest': return `un${e.outer ? 'o' : ''}(${key(e.expr)})`;
    case 'variable': return `v${e.names.map(lit).join('')}`;
  }
}
const planKey = (s: SubqueryPlan): string => lit(s.plan.fingerprint());
export const exprEquals = (a: Expr, b: Expr): boolean => a === b || (a.kind === b.kind && exprKey(a) === exprKey(b));

// Long chains such as `a OR b OR c ...` nest on the left, so these functions follow the first child in a loop and recurse for the others only.
/** Rebuilds a tree bottom-up. `f` sees each node after its children were rewritten. */
export function mapUp(e: Expr, f: (e: Expr) => Expr): Expr {
  const above: Expr[] = [];
  for (let c = e.children(); c.length > 0; c = e.children()) { above.push(e); e = c[0]!; }
  e = f(e);
  while (above.length > 0) e = f(withFirst(above.pop()!, e, (x) => mapUp(x, f)));
  return e;
}
/** Rebuilds a tree top-down. Returning another node (or `stop`) skips the original's children when `stop` is set. */
export function mapDown(e: Expr, f: (e: Expr) => Expr | { stop: Expr }): Expr {
  const above: Expr[] = [];
  for (;;) {
    const r = f(e);
    if ('stop' in r) { e = r.stop; break; }
    const c = r.children();
    if (c.length === 0) { e = r; break; }
    above.push(r);
    e = c[0]!;
  }
  while (above.length > 0) e = withFirst(above.pop()!, e, (x) => mapDown(x, f));
  return e;
}
/** A node with another first child and the rest of its children rewritten. */
function withFirst(e: Expr, first: Expr, f: (e: Expr) => Expr): Expr {
  const old = e.children(), now = [first];
  let changed = first !== old[0];
  for (let i = 1; i < old.length; i++) { const y = f(old[i]!); if (y !== old[i]) changed = true; now.push(y); }
  return changed ? e.withChildren(now) : e;
}
export function mapChildren(e: Expr, f: (e: Expr) => Expr): Expr {
  const c = e.children();
  if (c.length === 0) return e;
  let changed = false;
  const n = c.map((x) => { const y = f(x); if (y !== x) changed = true; return y; });
  return changed ? e.withChildren(n) : e;
}
/** Visits a tree top-down; returning false skips a node's children. */
export function walk(e: Expr, f: (e: Expr) => boolean | void): void {
  const above: (readonly Expr[])[] = [];
  while (f(e) !== false) { const c = e.children(); if (c.length === 0) break; above.push(c); e = c[0]!; }
  while (above.length > 0) { const c = above.pop()!; for (let i = 1; i < c.length; i++) walk(c[i]!, f); }
}
export function some(e: Expr, f: (e: Expr) => boolean): boolean {
  const above: (readonly Expr[])[] = [];
  for (;;) { if (f(e)) return true; const c = e.children(); if (c.length === 0) break; above.push(c); e = c[0]!; }
  while (above.length > 0) { const c = above.pop()!; for (let i = 1; i < c.length; i++) if (some(c[i]!, f)) return true; }
  return false;
}
/** Every column mentioned, without duplicates, in order of appearance. */
export function columnsOf(es: readonly Expr[] | Expr): ColumnExpr[] {
  const seen = new Map<string, ColumnExpr>();
  for (const e of Array.isArray(es) ? (es as readonly Expr[]) : [es as Expr]) walk(e, (x) => { if (x.kind === 'column') { const k = exprKey(x); if (!seen.has(k)) seen.set(k, x); } });
  return [...seen.values()];
}
export function dedupe(es: readonly Expr[]): Expr[] {
  const seen = new Set<string>(), out: Expr[] = [];
  for (const e of es) { const k = exprKey(e); if (!seen.has(k)) { seen.add(k); out.push(e); } }
  return out;
}
export function unalias(e: Expr): Expr { return e.kind === 'alias' ? e.expr : e; }
export function unaliasNested(e: Expr): Expr { return mapUp(e, (x) => (x.kind === 'alias' && x.metadata === null ? x.expr : x)); }

/** Splits `a AND b AND c` into its parts. */
export function conjuncts(e: Expr): Expr[] {
  const out: Expr[] = [];
  const go = (x: Expr): void => { if (x.kind === 'binary' && x.op === 'AND') { go(x.left); go(x.right); } else if (x.kind === 'alias') go(x.expr); else out.push(x); };
  go(e);
  return out;
}
export function disjuncts(e: Expr): Expr[] {
  const out: Expr[] = [];
  const go = (x: Expr): void => { if (x.kind === 'binary' && x.op === 'OR') { go(x.left); go(x.right); } else if (x.kind === 'alias') go(x.expr); else out.push(x); };
  go(e);
  return out;
}
export const andAll = (es: readonly Expr[]): Expr | null => (es.length === 0 ? null : es.reduce((a, b) => new BinaryExpr(a, 'AND', b)));
export const orAll = (es: readonly Expr[]): Expr | null => (es.length === 0 ? null : es.reduce((a, b) => new BinaryExpr(a, 'OR', b)));

/** The opposite of a condition: `x IN (..)` becomes `x NOT IN (..)`, anything without such a form gets a NOT in front. `same` is a NOT to give back when it already says that. */
export function notExpr(e: Expr, same?: UnaryExpr): Expr {
  switch (e.kind) {
    case 'like': return new LikeExpr(e.expr, e.pattern, !e.negated, e.escape, e.caseInsensitive, e.similar);
    case 'inList': return new InListExpr(e.expr, e.list, !e.negated);
    case 'exists': return new ExistsExpr(e.subquery, !e.negated);
    case 'inSubquery': return new InSubqueryExpr(e.expr, e.subquery, !e.negated);
    default: return same !== undefined && same.expr === e ? same : new UnaryExpr('not', e);
  }
}
export const sameColumn = (a: ColumnExpr, b: ColumnExpr): boolean => a.name === b.name && refEquals(a.relation, b.relation);
const volatilityOf = (e: Expr): string | undefined => {
  switch (e.kind) {
    case 'scalarFn': case 'aggregate': return e.func.signature.volatility;
    case 'window': return ('aggregate' in e.func ? e.func.aggregate : e.func.window).signature.volatility;
    case 'higherOrder': return e.func.volatility;
    default: return undefined;
  }
};
export const isVolatile = (e: Expr): boolean => some(e, (x) => volatilityOf(x) === 'volatile');
export const isConstant = (e: Expr): boolean => e.kind === 'literal';
