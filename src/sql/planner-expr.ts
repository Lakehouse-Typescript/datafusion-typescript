// Ported from Apache DataFusion's sql/src/expr (Apache-2.0).
import { type DataType, Field, isDecimal, isFloat, isList, isNumeric, typeToString } from '../arrow/datatype.ts';
import { DataType as D } from '../arrow/datatype.ts';
import { type Operator, binarySignature } from '../arrow/coercion.ts';
import { Scalar } from '../arrow/vector.ts';
import type { FieldOrLambda, ScalarFunction, WindowFunction, AggregateFunction } from '../functions/types.ts';
import { ColumnExpr, LiteralExpr, AliasExpr, BinaryExpr, UnaryExpr, LikeExpr, BetweenExpr, CaseExpr, CastExpr, InListExpr, SubqueryPlan, InSubqueryExpr, ExistsExpr, ScalarSubqueryExpr, SetComparisonExpr, ScalarFnExpr, AggregateExpr, WindowExpr, HigherOrderExpr, LambdaExpr, LambdaVarExpr, GroupingSetExpr, WildcardExpr, PlaceholderExpr, OuterRefExpr, UnnestExpr, VariableExpr, SortKey, WindowFrame, columnsOf, exprEquals, exprKey, literal, walk, type Bound, type Expr, type NullTreatment, type UnaryKind, type WindowFunc } from '../logical/expr.ts';
import { columnAt, inferPlaceholders, keepName } from '../logical/builder.ts';
import { coerceHigherOrder, fieldOf, typeOf } from '../logical/types.ts';
import type { LogicalPlan } from '../logical/plan.ts';
import { DFSchema, TableRef, levenshtein } from '../logical/schema.ts';
import { execErr, internalErr, notImpl, planErr, sqlErr } from '../util/errors.ts';
import { norm, parseInteger } from '../util/num.ts';
import { parseInterval } from '../util/time.ts';
import type { Access, FrameBound, FrameSpec, FunctionArg, FunctionCall, Ident, ObjectName, OrderKey, Query, SqlExpr, SqlType, SqlValue, WindowSpec } from './ast.ts';
import { identText, nameText } from './parser.ts';
import type { NamedWindow, PlanSource, Scope } from './scope.ts';
import { sqlField, typeText } from './sqltype.ts';

export const lowerIdent = (i: Ident): string => (i.quote === null ? i.value.replace(/[A-Z]+/g, (s) => s.toLowerCase()) : i.value);
const debugList = (l: readonly string[]): string => `[${l.map((s) => JSON.stringify(s)).join(', ')}]`;
const I64_MIN = -(2n ** 63n), I64_MAX = 2n ** 63n - 1n, U64_MAX = 2n ** 64n - 1n;
const OPERATORS: Readonly<Record<string, Operator>> = {
  '>': '>', '>=': '>=', '<': '<', '<=': '<=', '=': '=', '==': '=', '!=': '!=', '<>': '!=', '+': '+', '-': '-', '*': '*', '/': '/', '%': '%', AND: 'AND', OR: 'OR',
  '~': '~', '~*': '~*', '!~': '!~', '!~*': '!~*', '~~': '~~', '~~*': '~~*', '!~~': '!~~', '!~~*': '!~~*',
  '&': '&', '|': '|', XOR: 'BIT_XOR', BIT_XOR: 'BIT_XOR', '#': 'BIT_XOR', '>>': '>>', '<<': '<<', '||': '||', '<@': '<@', '@>': '@>', '->': '->', '->>': '->>', '#>': '#>', '#>>': '#>>', '@@': '@@',
  '<=>': 'IS NOT DISTINCT FROM', '//': 'DIV', DIV: 'DIV', '#-': '#-', '@?': '@?', '?': '?', '?&': '?&', '?|': '?|', ':': ':',
};
export function sqlOperator(op: string): Operator {
  const o = OPERATORS[op];
  if (o === undefined) throw notImpl(`Unsupported binary operator: ${op}`);
  return o;
}
const listDepth = (t: DataType): number => (isList(t) ? 1 + listDepth((t as { item: Field }).item.type) : 0);
const isStructLike = (t: DataType): boolean => t.kind === 'Struct' || (t.kind === 'Dictionary' && t.value.kind === 'Struct');
const isSigned = (t: DataType): boolean => t.kind === 'Int8' || t.kind === 'Int16' || t.kind === 'Int32' || t.kind === 'Int64' || isFloat(t) || isDecimal(t);
const when = (branches: readonly (readonly [Expr, Expr])[], otherwise: Expr): Expr => new CaseExpr(null, branches, otherwise);
const NO_BOOL = new LiteralExpr(Scalar.bool(null));
const isString = (e: SqlExpr): string | null => (e.k === 'value' && (e.value.k === 'string' || e.value.k === 'dqString') ? e.value.text : null);

interface PlannedArg { readonly expr: Expr; readonly name: Ident | null }

export abstract class ExprPlanner {
  protected readonly src: PlanSource;
  protected readonly normalizeIdents: boolean;
  private readonly floatAsDecimal: boolean;
  private readonly nulls: (asc: boolean) => boolean;
  constructor(src: PlanSource) {
    this.src = src;
    this.normalizeIdents = src.setting('datafusion.sql_parser.enable_ident_normalization') !== 'false';
    this.floatAsDecimal = src.setting('datafusion.sql_parser.parse_float_as_decimal') === 'true';
    const nulls = src.setting('datafusion.sql_parser.default_null_ordering') ?? 'nulls_max';
    this.nulls = nulls === 'nulls_min' ? (asc) => asc : nulls === 'nulls_first' ? () => true : nulls === 'nulls_last' ? () => false : (asc) => !asc;
  }
  abstract query(q: Query, scope: Scope): LogicalPlan;

  // ---- names and types ----
  ident(i: Ident): string { return this.normalizeIdents ? lowerIdent(i) : i.value; }
  tableRef(n: ObjectName): TableRef {
    const [t, s, c] = [...n].reverse().map((i) => this.ident(i));
    if (n.length === 0 || n.length > 3) throw planErr(`Unsupported compound identifier '${nameText(n)}'. Expected 1, 2 or 3 parts, got ${n.length}`);
    return new TableRef(t!, s ?? null, c ?? null);
  }
  /** Field for a SQL type; its name is empty. */
  typeField(t: SqlType): Field {
    return sqlField(t, {
      normalize: (i) => this.ident(i), timeZone: this.src.setting('datafusion.execution.time_zone'),
      varcharLength: this.src.setting('datafusion.sql_parser.support_varchar_with_length') !== 'false',
      stringView: this.src.setting('datafusion.sql_parser.map_string_types_to_utf8view') !== 'false',
    });
  }
  protected fn(name: string): ScalarFunction {
    const f = this.src.scalar(name);
    if (f === undefined) throw internalErr(`Unable to find expected '${name}' function`);
    return f;
  }
  protected call(name: string, ...args: Expr[]): ScalarFnExpr { return new ScalarFnExpr(this.fn(name), args); }

  // ---- entry points ----
  /** Plans an expression whose columns must all come from `s`. */
  checked(e: SqlExpr, s: DFSchema, scope: Scope): Expr {
    let x = this.expr(e, s, scope);
    if (x.kind === 'column' && x.relation !== null) {
      const suffix = `.${x.relation}`, name = x.name, i = s.fields.findIndex((f) => f.qualifier !== null && f.field.name === name && f.qualifier.toString().endsWith(suffix));
      if (i >= 0) x = columnAt(s, i);
    }
    this.checkColumns(s, [x]);
    return inferPlaceholders(x, s);
  }
  /** Fails when an expression names a column that the schema lacks. */
  checkColumns(s: DFSchema, es: readonly Expr[]): void {
    for (const c of columnsOf(es)) if (c.relation === null ? !s.has(null, c.name) : s.tryIndexOf(c.relation, c.name) < 0) throw s.notFound(c.relation, c.name);
  }
  sortKeys(keys: readonly OrderKey[], s: DFSchema, scope: Scope, positions: boolean, extra: DFSchema | null = null): SortKey[] {
    const wide = extra === null ? s : s.merge(extra);
    return keys.map((k) => {
      if (k.fill) throw notImpl('ORDER BY WITH FILL is not supported');
      const asc = k.asc ?? true;
      let e: Expr;
      if (positions && k.expr.k === 'value' && k.expr.value.k === 'number') {
        const text = k.expr.value.text;
        if (!/^\d+$/.test(text)) throw planErr('invalid digit found in string');
        const i = Number(text);
        if (i === 0) throw planErr('Order by index starts at 1 for column indexes');
        if (i > s.length) throw planErr(`Order by column out of bounds, specified: ${i}, max: ${s.length}`);
        e = columnAt(s, i - 1);
      } else e = inferPlaceholders(this.expr(k.expr, wide, scope), wide);
      return new SortKey(e, asc, k.nullsFirst ?? this.nulls(asc));
    });
  }

  // ---- expressions ----
  expr(e: SqlExpr, s: DFSchema, scope: Scope): Expr {
    if (e.k === 'binary') {
      // Long chains of AND, OR and || would overflow the stack if planned recursively.
      const chain: Extract<SqlExpr, { k: 'binary' }>[] = [];
      let x: SqlExpr = e;
      while (x.k === 'binary') { chain.push(x); x = x.left; }
      let left = this.expr(x, s, scope);
      for (let i = chain.length - 1; i >= 0; i--) left = this.binary(chain[i]!.op, left, this.expr(chain[i]!.right, s, scope), s);
      return left;
    }
    const go = (x: SqlExpr): Expr => this.expr(x, s, scope);
    switch (e.k) {
      case 'value': return this.value(e.value, scope);
      case 'ident': return this.identifier(e.id, s, scope);
      case 'compound': return this.compound(e.parts, s, scope);
      case 'nested': return go(e.expr);
      case 'function': return this.func(e, s, scope);
      case 'access': return this.access(e.root, e.chain, s, scope);
      case 'unary': return this.unary(e.op, e.expr, s, scope);
      case 'is': {
        const what: UnaryKind = e.what === 'NULL' ? (e.negated ? 'isNotNull' : 'isNull') : e.what === 'TRUE' ? (e.negated ? 'isNotTrue' : 'isTrue') : e.what === 'FALSE' ? (e.negated ? 'isNotFalse' : 'isFalse') : e.negated ? 'isNotUnknown' : 'isUnknown';
        return new UnaryExpr(what, go(e.expr));
      }
      case 'distinctFrom': return new BinaryExpr(go(e.left), e.negated ? 'IS NOT DISTINCT FROM' : 'IS DISTINCT FROM', go(e.right));
      case 'like': {
        if (e.any) throw notImpl('ANY in LIKE expression');
        if (e.kind === 'RLIKE') throw notImpl('Unsupported ast node in sqltorel: RLike');
        const pattern = go(e.pattern);
        if (e.escape !== null && new TextEncoder().encode(e.escape).length !== 1) throw planErr(`Invalid escape character in ${e.kind === 'SIMILAR' ? 'SIMILAR TO' : 'LIKE'} expression. Expected a single character wrapped with single quotes, got '${e.escape}'`);
        return new LikeExpr(go(e.expr), pattern, e.negated, e.escape, e.kind === 'ILIKE', e.kind === 'SIMILAR');
      }
      case 'between': return new BetweenExpr(go(e.expr), e.negated, go(e.low), go(e.high));
      case 'inList': { const list = e.list.map(go); return new InListExpr(go(e.expr), list, e.negated); }
      case 'case': return new CaseExpr(e.operand === null ? null : go(e.operand), e.branches.map((b) => [go(b.when), go(b.then)] as const), e.otherwise === null ? null : go(e.otherwise));
      case 'cast': {
        if (e.format) throw notImpl('CAST with format is not supported');
        if (e.kind === 'TRY_CAST' || e.kind === 'SAFE_CAST') { const x = go(e.expr); return new CastExpr(x, this.typeField(e.type), true); }
        const f = this.typeField(e.type), t = f.type;
        let x = go(e.expr);
        // Whole numbers count seconds, not nanoseconds.
        if (t.kind === 'Timestamp' && t.unit === 'Nanosecond' && typeOf(x, s).kind === 'Int64') x = x.cast(D.Timestamp('Second', t.tz));
        return new CastExpr(x, f, false);
      }
      case 'typed': {
        const text = e.value.k === 'string' || e.value.k === 'dqString' || e.value.k === 'escaped' || e.value.k === 'dollar' || e.value.k === 'raw' || e.value.k === 'national' || e.value.k === 'unicode' ? e.value.text : null;
        if (text === null) throw planErr('Typed literal requires a string payload');
        return new CastExpr(literal(text), this.typeField(e.type), false);
      }
      case 'interval': return this.interval(false, e);
      case 'extract': return new ScalarFnExpr(this.src.syntax.extract ?? this.fn('date_part'), [literal(e.field), go(e.expr)]);
      case 'atTimeZone': {
        const z = isString(e.zone);
        if (z === null) throw notImpl('Unsupported ast node in sqltorel: AT TIME ZONE needs a string literal');
        return this.call('timezone', literal(z), go(e.expr));
      }
      case 'position': { const sub = go(e.expr); return this.call('strpos', go(e.in), sub); }
      case 'substring': {
        if (e.from === null && e.for === null) throw planErr('Substring without for/from is not valid');
        const args = [go(e.expr), e.from === null ? new LiteralExpr(Scalar.int64(1)) : go(e.from)];
        if (e.for !== null) args.push(go(e.for));
        return new ScalarFnExpr(this.src.syntax.substring ?? this.fn('substr'), args);
      }
      case 'trim': {
        const arg = go(e.expr);
        if (e.what !== null && e.chars.length > 0) throw planErr('Both TRIM and TRIM CHARACTERS cannot be specified');
        const chars = e.what ?? e.chars[0];
        return this.call(e.where === 'LEADING' ? 'ltrim' : e.where === 'TRAILING' ? 'rtrim' : e.where === 'BOTH' ? 'btrim' : 'trim', arg, ...(chars === undefined ? [] : [go(chars)]));
      }
      case 'overlay': return this.call('overlay', go(e.expr), go(e.what), go(e.from), ...(e.for === null ? [] : [go(e.for)]));
      case 'ceilFloor':
        if (e.to !== null) throw notImpl(`${e.fn.toUpperCase()} with datetime is not supported`);
        if (e.scale !== null) throw notImpl(`${e.fn.toUpperCase()} with scale is not supported`);
        return this.call(e.fn, go(e.expr));
      case 'tuple': {
        const k = e.items[0]?.k;
        if (k === undefined) throw notImpl('Empty tuple not supported yet');
        if (k !== 'ident' && k !== 'value' && k !== 'compound') throw notImpl('Only identifiers and literals are supported in tuples');
        return this.struct(e.items, s, scope);
      }
      case 'array': { const fresh = this.freshScope(scope); return this.call('make_array', ...e.items.map((x) => this.expr(x, s, fresh))); }
      case 'struct': if (e.fields.length > 0) throw notImpl('Struct fields are not supported yet'); return this.struct(e.values, s, scope);
      case 'dictionary': return this.call('named_struct', ...e.entries.flatMap((f) => [literal(f.key.value), go(f.value)]));
      case 'map': return this.makeMap(e.entries.flatMap((x) => [go(x.key), go(x.value)]));
      case 'groupingSets': if (e.kind === 'GROUPING SETS') return new GroupingSetExpr(e.kind, e.sets.map((l) => l.map(go))); return new GroupingSetExpr(e.kind, [e.sets.map((l) => {
        if (l.length !== 1) throw planErr(e.kind === 'ROLLUP' ? 'Tuple expressions are not supported for Rollup expressions' : 'Tuple expressions not are supported for Cube expressions');
        return go(l[0]!);
      })]);
      case 'exists': return new ExistsExpr(this.subquery(e.query, s, scope, false), e.negated);
      case 'inSubquery': { const q = this.subquery(e.query, s, scope, e.expr.k !== 'tuple'); return new InSubqueryExpr(this.checked(e.expr, s, scope), q, e.negated); }
      case 'subquery': return new ScalarSubqueryExpr(this.subquery(e.query, s, scope, true));
      case 'anyAll': {
        if (e.right.k === 'subquery') { const q = this.subquery(e.right.query, s, scope, true); return new SetComparisonExpr(this.checked(e.left, s, scope), sqlOperator(e.op), e.quantifier, q); }
        const l = this.checked(e.left, s, scope), r = this.checked(e.right, s, scope);
        return e.quantifier === 'ANY' ? this.anyOf(l, r, e.op) : this.allOf(l, r, e.op);
      }
      case 'jsonAccess': return this.jsonAccess(e.value, e.path, s, scope);
      case 'lambda': throw notImpl('Unsupported ast node in sqltorel: Lambda');
      case 'named': throw notImpl('Unsupported ast node in sqltorel: Named');
      case 'inUnnest': throw notImpl('Unsupported ast node in sqltorel: InUnnest');
      case 'postfix': throw notImpl(`Unsupported SQL unary operator ${e.op}`);
      case 'unsupported': throw notImpl(`Unsupported ast node in sqltorel: ${e.what}`);
    }
  }
  /** Array literals are planned without the names of enclosing queries. */
  private freshScope(scope: Scope): Scope {
    const f = scope.clone();
    f.params = []; f.ctes = new Map(); f.outer = []; f.from = null; f.table = null; f.left = null; f.lambdas = new Map();
    return f;
  }
  protected subquery(q: Query, s: DFSchema, scope: Scope, single: boolean): SubqueryPlan {
    const plan = scope.within(s, () => this.query(q, scope));
    if (single && plan.schema.length > 1) throw planErr(`Too many columns! The subquery should only return one column: ${plan.schema.qualifiedNames().join(', ')}`);
    return new SubqueryPlan(plan, outerRefs(plan));
  }

  // ---- literals ----
  value(v: SqlValue, scope: Scope): Expr {
    switch (v.k) {
      case 'number': return this.number(v.text, false);
      case 'string': case 'dqString': case 'dollar': case 'escaped': return literal(v.text);
      case 'bool': return literal(v.value);
      case 'null': return new LiteralExpr(Scalar.null());
      case 'placeholder': return this.placeholder(v.text, scope.params);
      case 'hex': {
        if (!/^[0-9a-fA-F]*$/.test(v.text)) throw planErr(`Invalid HexStringLiteral '${v.text}'`);
        return literal(Uint8Array.from((v.text.length % 2 ? `0${v.text}` : v.text).match(/../g) ?? [], (h) => parseInt(h, 16)));
      }
      default: throw planErr(`Unsupported Value '${v.text}'`);
    }
  }
  number(text: string, negative: boolean): Expr {
    const u = text.replaceAll('_', ''), t = negative ? `-${u}` : u;
    if (/^\d+$/.test(u)) {
      const b = BigInt(t);
      if (b >= I64_MIN && b <= I64_MAX) return new LiteralExpr(Scalar.int64(b));
      if (!negative && b <= U64_MAX) return new LiteralExpr(Scalar.uint64(b));
    }
    if (this.floatAsDecimal) return decimalLiteral(u, negative);
    const f = Number(t);
    if (Number.isNaN(f)) throw sqlErr(`Cannot parse ${t} as f64`);
    return new LiteralExpr(Scalar.float64(f));
  }
  private placeholder(p: string, params: readonly (Field | null)[]): Expr {
    const rest = p.slice(1);
    if (/^\d+$/.test(rest)) {
      if (Number(rest) === 0) throw planErr(`Invalid placeholder, zero is not a valid index: ${p}`);
      return new PlaceholderExpr(p, params[Number(rest) - 1] ?? null);
    }
    if (params.length === 0) return new PlaceholderExpr(p);
    const i = params.findIndex((f) => f !== null && f.name === rest);
    if (i < 0) throw planErr(`Unknown placeholder: ${p}`);
    return new PlaceholderExpr(`$${i + 1}`, params[i]!);
  }
  private interval(negative: boolean, e: Extract<SqlExpr, { k: 'interval' }>): Expr {
    if (e.leadingPrecision !== null) throw notImpl(`Unsupported Interval Expression with leading_precision Some(${e.leadingPrecision})`);
    if (e.last !== null) throw notImpl(`Unsupported Interval Expression with last_field Some(${e.last})`);
    if (e.fraction !== null) throw notImpl(`Unsupported Interval Expression with fractional_seconds_precision Some(${e.fraction})`);
    if (e.value.k === 'binary') {
      const { left, op, right } = e.value;
      if (op !== '+' && op !== '-') throw notImpl(`Unsupported interval operator: ${op}`);
      return new BinaryExpr(this.interval(negative, { ...e, value: left }), op, this.interval(false, { ...e, value: right }));
    }
    const text = intervalText(e.value, negative);
    return new LiteralExpr(new Scalar(D.Interval('MonthDayNano'), parseInterval(e.leading === null ? text : `${text} ${e.leading}`, 'Second')));
  }

  // ---- columns ----
  private identifier(id: Ident, s: DFSchema, scope: Scope): Expr {
    if (id.quote === null && id.value.startsWith('@')) return this.variable([id.value]);
    const name = this.ident(id), lambda = scope.lambdas.get(name);
    if (lambda !== undefined) return new LambdaVarExpr(name, lambda);
    const i = quiet(s, null, name);
    if (i >= 0) return new ColumnExpr(s.fields[i]!.qualifier, name);
    for (let k = scope.outer.length - 1; k >= 0; k--) { const o = scope.outer[k]!, j = quiet(o, null, name); if (j >= 0) return new OuterRefExpr(o.field(j), columnAt(o, j)); }
    return new ColumnExpr(null, name);
  }
  private variable(names: readonly string[]): Expr {
    const f = this.src.variable(names);
    if (f === null) { const m = `variable ${debugList(names)} has no type information`; throw names.length === 1 ? planErr(m) : execErr(m); }
    return new VariableExpr(names, f);
  }
  compound(parts: readonly Ident[], s: DFSchema, scope: Scope): Expr {
    const ids = parts.map((p) => this.ident(p));
    if (parts[0]!.quote === null && parts[0]!.value.startsWith('@')) return this.variable(ids);
    const hit = search(ids, s);
    if (hit !== null) return hit.rest.reduce<Expr>((e, n) => this.call('get_field', e, literal(n)), columnAt(s, hit.index));
    if (ids.length >= 5) throw notImpl(`compound identifier: ${debugList(ids)}`);
    for (let k = scope.outer.length - 1; k >= 0; k--) {
      const o = scope.outer[k]!, h = search(ids, o);
      if (h === null) continue;
      const c = columnAt(o, h.index);
      if (h.rest.length > 0) throw notImpl(`Nested identifiers are not yet supported for OuterReferenceColumn ${c.quoted()}`);
      return new OuterRefExpr(o.field(h.index), c);
    }
    return new ColumnExpr(new TableRef(ids[ids.length - 2]!, ids[ids.length - 3] ?? null, ids[ids.length - 4] ?? null), ids[ids.length - 1]!);
  }
  private access(root: SqlExpr, chain: readonly Access[], s: DFSchema, scope: Scope): Expr {
    let e: Expr, i = 0;
    if (root.k === 'ident') {
      const ids = [root.id];
      for (; i < chain.length; i++) { const a = chain[i]!; if (a.k !== 'dot' || a.expr.k !== 'ident') break; ids.push(a.expr.id); }
      e = ids.length === 1 ? this.identifier(root.id, s, scope) : this.compound(ids, s, scope);
    } else e = this.expr(root, s, scope);
    const steps = chain.slice(i).map((a): ((x: Expr) => Expr) => {
      if (a.k === 'dot') {
        const n = isString(a.expr);
        if (n === null) throw notImpl(`Dot access not supported for non-string expr: ${a.expr.k === 'ident' ? identText(a.expr.id) : a.expr.k}`);
        return (x) => this.call('get_field', x, literal(n));
      }
      if (a.k === 'index') {
        const n = isString(a.index);
        if (n !== null) return (x) => this.call('get_field', x, literal(n));
        if (a.index.k === 'jsonAccess') throw notImpl('JsonAccess');
        const at = this.expr(a.index, s, scope);
        return (x) => {
          if (x.kind === 'aggregate' && x.func.name === 'array_agg') { const nth = this.src.aggregate('nth_value'); if (nth !== undefined) return new AggregateExpr(nth, [...x.args, at], x.distinct, x.filter, x.orderBy, x.nullTreatment); }
          return this.call(typeOf(x, s).kind === 'Map' ? 'get_field' : 'array_element', x, at);
        };
      }
      if (a.lower === null) throw notImpl('Slice subscript requires a lower bound');
      const lower = this.expr(a.lower, s, scope);
      if (a.upper === null) throw notImpl('Slice subscript requires an upper bound');
      const upper = this.expr(a.upper, s, scope), stride = a.stride === null ? new LiteralExpr(Scalar.int64(1)) : this.expr(a.stride, s, scope);
      return (x) => this.call('array_slice', x, lower, upper, stride);
    });
    return steps.reduce((x, f) => f(x), e);
  }
  private jsonAccess(value: SqlExpr, path: readonly Access[], s: DFSchema, scope: Scope): Expr {
    const v = this.checked(value, s, scope);
    const key = (a: Access): string | null => (a.k === 'dot' ? (a.expr.k === 'ident' ? a.expr.id.value : isString(a.expr)) : a.k === 'index' ? isString(a.index) : null);
    if (path.length > 0 && isStructLike(typeOf(v, s)) && path.every((a) => key(a) !== null)) return path.reduce<Expr>((x, a) => this.call('get_field', x, literal(key(a)!)), v);
    const text = path.map((a, i) => {
      if (a.k === 'dot') return `${i === 0 ? '' : '.'}${a.expr.k === 'ident' ? identText(a.expr.id) : key(a) ?? ''}`;
      const n = a.k === 'index' && a.index.k === 'value' && a.index.value.k === 'number' ? a.index.value.text : `'${key(a) ?? ''}'`;
      return `[${n}]`;
    }).join('');
    return this.binary(':', v, literal(text), s);
  }

  // ---- operators ----
  private binary(op: string, l: Expr, r: Expr, s: DFSchema): Expr {
    if (op === '||') {
      const a = listDepth(typeOf(l, s)), b = listDepth(typeOf(r, s));
      if (a + b > 0) return a === b ? this.call('array_concat', l, r) : this.call(a > b ? 'array_append' : 'array_prepend', l, r);
    } else if ((op === '@>' || op === '<@') && isList(typeOf(l, s)) && isList(typeOf(r, s))) return op === '@>' ? this.call('array_has_all', l, r) : this.call('array_has_all', r, l);
    else if (op === 'POWER') return this.call('power', l, r);
    return new BinaryExpr(l, sqlOperator(op), r);
  }
  private unary(op: '+' | '-' | 'NOT' | '!' | '~', x: SqlExpr, s: DFSchema, scope: Scope): Expr {
    if (op === '-') {
      if (x.k === 'value' && x.value.k === 'number') return this.number(x.value.text, true);
      if (x.k === 'interval') return this.interval(true, x);
      const e = this.expr(x, s, scope), t = typeOf(e, s);
      if (t.kind === 'Null' || isSigned(t) || t.kind === 'Interval' || t.kind === 'Timestamp') return e.neg();
      throw planErr("Unary operator '-' only supports signed numeric, interval and timestamp types");
    }
    if (op === '!' || op === '~') throw notImpl(`Unsupported SQL unary operator ${op === '!' ? 'BangNot' : 'BitwiseNot'}`);
    const e = this.expr(x, s, scope), t = typeOf(e, s);
    if (op === '+') {
      if (isNumeric(t) || t.kind === 'Interval' || t.kind === 'Timestamp') return e;
      throw planErr("Unary operator '+' only supports numeric, interval and timestamp types");
    }
    try { binarySignature(t, 'IS DISTINCT FROM', D.Boolean); } catch { throw planErr(`Unary operator 'NOT' requires a boolean expression, got ${typeToString(t)}`); }
    return e.not();
  }
  private anyOf(x: Expr, list: Expr, op: string): Expr {
    if (op === '=' || op === '==') return this.call('array_has', list, x);
    const min = this.call('array_min', list), max = this.call('array_max', list);
    const guard = (bound: Expr, test: Expr): Expr => when([[bound.isNotNull(), test], [list.isNotNull(), literal(false)]], NO_BOOL);
    switch (op) {
      case '!=': case '<>': return guard(max, min.notEq(x).or(max.notEq(x)));
      case '>': return guard(min, min.lt(x));
      case '<': return guard(max, max.gt(x));
      case '>=': return guard(min, min.ltEq(x));
      case '<=': return guard(max, max.gtEq(x));
      default: throw planErr(`Unsupported AnyOp: '${op}', only '=', '<>', '>', '<', '>=', '<=' are supported`);
    }
  }
  private allOf(x: Expr, list: Expr, op: string): Expr {
    const min = (): Expr => this.call('array_min', list), max = (): Expr => this.call('array_max', list);
    let fails: Expr;
    switch (op) {
      case '!=': case '<>': fails = this.call('array_has', list, x); break;
      case '=': case '==': fails = min().eq(x).and(max().eq(x)).not(); break;
      case '>': fails = x.gt(max()).not(); break;
      case '<': fails = x.lt(min()).not(); break;
      case '>=': fails = x.gtEq(max()).not(); break;
      case '<=': fails = x.ltEq(min()).not(); break;
      default: throw planErr(`Unsupported AllOp: '${op}', only '=', '<>', '>', '<', '>=', '<=' are supported`);
    }
    const hasNulls = this.call('array_position', list, new LiteralExpr(Scalar.null()), new LiteralExpr(Scalar.int64(1))).isNotNull();
    return when([
      [list.isNull(), NO_BOOL], [this.call('cardinality', list).eq(new LiteralExpr(Scalar.uint64(0))), literal(true)], [x.isNull(), NO_BOOL], [fails, literal(false)], [hasNulls, NO_BOOL],
    ], literal(true));
  }
  private struct(values: readonly SqlExpr[], s: DFSchema, scope: Scope): Expr {
    if (!values.some((v) => v.k === 'named')) return this.call('struct', ...values.map((v) => this.expr(v, s, scope)));
    return this.call('named_struct', ...values.flatMap((v, i) => (v.k === 'named' ? [literal(v.name.value), this.expr(v.expr, s, scope)] : [literal(`c${i}`), this.expr(v, s, scope)])));
  }
  private makeMap(args: readonly Expr[]): Expr {
    if (args.length % 2 !== 0) throw planErr('make_map requires an even number of arguments');
    return this.call('map', this.call('make_array', ...args.filter((_, i) => i % 2 === 0)), this.call('make_array', ...args.filter((_, i) => i % 2 === 1)));
  }

  // ---- functions ----
  private args(l: readonly FunctionArg[], s: DFSchema, scope: Scope): PlannedArg[] {
    return l.map((a) => {
      const v = a.value;
      if (v.k === 'wildcard') return { expr: new WildcardExpr(), name: a.name };
      if (v.k === 'qualifiedWildcard') {
        if (a.name !== null) throw notImpl('Unsupported qualified wildcard argument');
        const q = this.tableRef(v.name);
        if (!s.fields.some((f) => q.equals(f.qualifier))) throw planErr(`Invalid qualifier ${q}`);
        return { expr: new WildcardExpr(q), name: null };
      }
      return { expr: this.expr(v, s, scope), name: a.name };
    });
  }
  private func(c: FunctionCall, s: DFSchema, scope: Scope): Expr {
    const shown = nameText(c.name);
    if (c.parameters !== null) throw notImpl(`Calling ${shown}: parameters are not supported`);
    if (c.subquery === null && !c.bare) {
      if (c.nullTreatment !== null && c.clauses.includes('NULL TREATMENT')) throw notImpl(`Calling ${shown}: Duplicated null treatment clause`);
      if (c.clauses.includes('ORDER BY')) throw c.withinGroup.length > 0 ? planErr('ORDER BY clause is only permitted in WITHIN GROUP clause when a WITHIN GROUP is used') : notImpl(`Calling ${shown}: Duplicated ORDER BY clause in function arguments`);
      if (c.limit !== null) throw notImpl(`Calling ${shown}: LIMIT not supported in function arguments: ${sqlBrief(c.limit)}`);
      if (c.separator !== null) throw notImpl(`Calling ${shown}: SEPARATOR not supported in function arguments: ${c.separator.k === 'string' ? `'${c.separator.text}'` : c.separator.k}`);
      const other = c.clauses[0];
      if (other !== undefined) throw notImpl(`Calling ${shown}: ${other} not supported in function arguments`);
      if (c.withinGroup.length > 1) throw notImpl('Only a single ordering expression is permitted in a WITHIN GROUP clause');
    }
    if (c.over !== null && c.withinGroup.length > 0) throw planErr('OVER and WITHIN GROUP clause cannot be used together. OVER is for window functions, whereas WITHIN GROUP is for ordered set aggregate functions');
    if (c.orderBy.length > 0 && c.withinGroup.length > 0) throw planErr('ORDER BY and WITHIN GROUP clauses cannot be used together in the same aggregate function');
    const name = c.name.length > 1 ? shown : lowerIdent(c.name[0]!);
    if (name === 'make_map' || name === 'map') {
      const args = this.args(c.args, s, scope).map((a) => a.expr);
      const lists = name === 'map' && args.length === 2 && args.every((a) => { try { const k = typeOf(a, s).kind; return k === 'List' || k === 'LargeList' || k === 'FixedSizeList'; } catch { return false; } });
      if (name === 'map' && !lists && args.length === 0) throw planErr("Function 'map' expected at least one argument but received 0");
      if (!lists) return this.makeMap(args);
    }
    const scalar = this.src.scalar(name);
    if (scalar !== undefined) {
      const args = resolveArgs(this.args(c.args, s, scope), scalar.signature.names, () => `Function '${scalar.name}'`);
      return aliased(name, scalar.name, new ScalarFnExpr(scalar, args), args);
    }
    const higher = this.higherOrder(name, c, s, scope);
    if (higher !== null) return higher;
    if (name === 'unnest' || name === 'unnest_outer') {
      const args = this.args(c.args, s, scope);
      if (args.length !== 1) throw planErr(`${name}() requires exactly one argument`);
      checkUnnest(args[0]!.expr, s);
      return new UnnestExpr(args[0]!.expr, name === 'unnest_outer');
    }
    if (c.orderBy.length > 0 && c.over !== null) throw planErr('Aggregate ORDER BY is not implemented for window functions');
    const nulls: NullTreatment | null = c.nullTreatment;
    if (c.over !== null && (scope.windows !== null || !('value' in c.over))) {
      const w = this.windowCall(name, c, this.windowSpec(c.over, scope.windows ?? []), nulls, s, scope);
      if (w !== null) return w;
    } else {
      const agg = this.src.aggregate(name);
      if (agg !== undefined) return this.aggregateCall(name, agg, c, nulls, s, scope);
    }
    if (c.bare) return c.name.length === 1 ? this.identifier(c.name[0]!, s, scope) : this.compound(c.name, s, scope);
    throw this.unknownFunction(name, c.over !== null);
  }
  protected unknownFunction(name: string, window: boolean): Error {
    const names = window ? [...this.src.functionNames('aggregate'), ...this.src.functionNames('window')] : [...this.src.functionNames('scalar'), ...this.src.functionNames('higherOrder'), ...this.src.functionNames('aggregate')];
    let best: string | null = null, d = Infinity;
    const target = name.toLowerCase();
    for (const n of names) { const x = levenshtein(n.toLowerCase(), target); if (x < d) { d = x; best = n; } }
    return best === null ? internalErr('No functions registered with this context.') : planErr(`Invalid function '${name}'.\nDid you mean '${best}'?`);
  }
  private aggregateCall(name: string, f: AggregateFunction, c: FunctionCall, nulls: NullTreatment | null, s: DFSchema, scope: Scope): Expr {
    if (nulls !== null && f.nullTreatment !== true) throw planErr(`[IGNORE | RESPECT] NULLS are not permitted for ${f.name}`);
    let args = this.args(c.args, s, scope), keys: SortKey[];
    const ordered = f.withinGroup === true, inline = ordered && c.withinGroup.length === 0 && c.orderBy.length > 0;
    const within = inline ? c.orderBy : c.withinGroup;
    if (!ordered && within.length > 0) throw planErr('WITHIN GROUP is only supported for ordered-set aggregate functions');
    if (ordered) {
      keys = this.sortKeys(within, s, scope, false);
      if (keys.length > 1) throw planErr('Only a single ordering expression is permitted in WITHIN GROUP clause');
      const k = keys[0];
      if (k !== undefined) {
        if (inline && args.length > 0 && exprEquals(args[0]!.expr, k.expr)) args = args.slice(1);
        args = [{ expr: k.expr, name: null }, ...args];
      }
    } else keys = this.sortKeys(c.orderBy, s, scope, true);
    const filter = c.filter === null ? null : this.expr(c.filter, s, scope);
    const exprs = resolveArgs(args, f.signature.names, () => `Aggregate function '${f.name}'`);
    const e = new AggregateExpr(f, exprs, c.distinct, filter, keys, nulls);
    if (f.name === 'count' && countsRows(exprs)) return keepName(e, e.with({ args: [new LiteralExpr(Scalar.int64(1))] }));
    return aliased(name, f.name, e, exprs);
  }
  /** The base windows named by `WINDOW w AS (...)` filled in. */
  private windowSpec(over: WindowSpec | Ident, named: readonly NamedWindow[]): WindowSpec {
    const find = (id: Ident, l: readonly NamedWindow[]): WindowSpec => {
      const i = l.findIndex((w) => w.name === this.ident(id));
      if (i < 0) throw planErr(`The window ${identText(id)} is not defined!`);
      const d = l[i]!.spec;
      return 'value' in d ? find(d, l.slice(0, i)) : fill(d, l.slice(0, i));
    };
    const fill = (d: WindowSpec, l: readonly NamedWindow[]): WindowSpec => {
      if (d.name === null) return d;
      const base = find(d.name, l), b = identText(d.name);
      if (d.partitionBy.length > 0) throw planErr(`Cannot override PARTITION BY clause of window ${b}`);
      if (d.orderBy.length > 0 && base.orderBy.length > 0) throw planErr(`Cannot override ORDER BY clause of window ${b}`);
      if (base.frame !== null) throw planErr(`Cannot copy window ${b} because it has a frame clause`);
      return { name: null, partitionBy: base.partitionBy, orderBy: d.orderBy.length > 0 ? d.orderBy : base.orderBy, frame: d.frame };
    };
    return 'value' in over ? find(over, named) : fill(over, named);
  }
  private windowCall(name: string, c: FunctionCall, w: WindowSpec, nulls: NullTreatment | null, s: DFSchema, scope: Scope): Expr | null {
    const partition = w.partitionBy.filter((e) => e.k !== 'value').map((e) => this.expr(e, s, scope));
    const keys = this.sortKeys(w.orderBy, s, scope, false);
    let frame: WindowFrame;
    if (w.frame !== null) { frame = windowFrame(w.frame); regularize(frame, keys); } else {
      const first = keys[0]?.expr, i = first?.kind === 'column' ? quiet(s, first.relation, first.name) : -1;
      // Rows cannot tie when they are ordered by a unique column.
      const strict = i >= 0 && s.deps.some((d) => d.single && d.source.length === 1 && d.source[0] === i && (!d.nullable || !s.field(i).nullable || d.nullsEqual === true));
      frame = WindowFrame.default(keys.length > 0, strict);
    }
    const f = this.windowFunction(name);
    if (f === null) return null;
    const def: AggregateFunction | WindowFunction = 'aggregate' in f ? f.aggregate : f.window;
    const exprs = resolveArgs(this.args(c.args, s, scope), def.signature.names, () => `Window function '${name}'`);
    const filter = c.filter === null ? null : this.expr(c.filter, s, scope);
    const e = new WindowExpr(f, exprs, partition, keys, frame, filter, nulls, c.distinct);
    if (def.name === 'count' && countsRows(exprs)) return keepName(e, e.with({ args: [new LiteralExpr(Scalar.int64(1))] }));
    return aliased(name, def.name, e, exprs);
  }
  windowFunction(name: string): WindowFunc | null {
    const a = this.src.aggregate(name);
    if (a !== undefined && a.name !== 'first_value' && a.name !== 'last_value' && a.name !== 'nth_value') return { aggregate: a };
    const w = this.src.window(name);
    return w === undefined ? null : { window: w };
  }
  private higherOrder(name: string, c: FunctionCall, s: DFSchema, scope: Scope): Expr | null {
    const f = this.src.higherOrder(name);
    if (f === undefined) return null;
    type Lambda = Extract<SqlExpr, { k: 'lambda' }>;
    const parts = c.args.map((a): Expr | Lambda => {
      if (a.name === null && a.value.k === 'lambda') {
        const names = a.value.params.map(lowerIdent);
        if (new Set(names).size !== names.length) throw planErr(`lambda parameters names must be unique, got ${a.value.params.length === 1 ? identText(a.value.params[0]!) : `(${a.value.params.map(identText).join(', ')})`}`);
        return a.value;
      }
      return this.args([a], s, scope)[0]!.expr;
    });
    const isLambda = (p: Expr | Lambda): p is Lambda => 'k' in p;
    const lambdas = parts.filter(isLambda);
    const plan = (l: Lambda, fields: readonly Field[]): LambdaExpr => {
      if (l.params.length > fields.length) throw planErr(`lambda defined ${l.params.length} params but UDF support only ${fields.length}`);
      const names = l.params.map(lowerIdent), inner = scope.clone();
      inner.lambdas = new Map([...scope.lambdas, ...names.map((n, i) => [n, fields[i]!.withName(n)] as const)]);
      return new LambdaExpr(names, this.expr(l.body, s, inner));
    };
    // The body's type can decide the type of its own parameters (as in array_reduce), so plan until nothing changes.
    const known: FieldOrLambda[] = parts.map((p) => (isLambda(p) ? { lambda: new Field('', D.Null, true) } : { field: fieldOf(p, s) }));
    const values = coerceHigherOrder(f, known).flatMap((a) => ('field' in a ? [a.field] : []));
    let returns: (Field | null)[] = lambdas.map(() => null), planned: LambdaExpr[] = [];
    for (let step = 0; step < 8; step++) {
      const params = f.lambdaParameters(values, step, returns);
      if (params.length !== lambdas.length) throw planErr(`${f.name} lambda_parameters returned ${params.length} lambdas but ${lambdas.length} expected`);
      planned = lambdas.map((l, i) => plan(l, params[i]!));
      const next = planned.map((l) => fieldOf(l.body, s));
      const same = next.every((n, i) => returns[i] !== null && n.equals(returns[i]!));
      returns = next;
      if (same) break;
    }
    let k = 0;
    const args = parts.map((p) => (isLambda(p) ? planned[k++]! : p));
    return aliased(name, f.name, new HigherOrderExpr(f, args), args);
  }
}

/** Every reference a plan makes to the query around it. */
export function outerRefs(p: LogicalPlan): OuterRefExpr[] {
  const out: OuterRefExpr[] = [], seen = new Set<string>();
  const go = (n: LogicalPlan): void => {
    for (const e of n.expressions()) walk(e, (x) => { if (x.kind === 'outerRef') { const k = exprKey(x); if (!seen.has(k)) { seen.add(k); out.push(x); } } });
    if (n.kind === 'subquery') { for (const r of n.query.outerRefs) { const k = exprKey(r); if (!seen.has(k)) { seen.add(k); out.push(r); } } go(n.query.plan); }
    for (const i of n.inputs()) go(i);
  };
  go(p);
  return out;
}
const countsRows = (args: readonly Expr[]): boolean => args.length === 0 || (args.length === 1 && args[0]!.kind === 'wildcard');
function aliased(written: string, real: string, e: Expr, args: readonly Expr[]): Expr {
  return written.toLowerCase() === real.toLowerCase() ? e : new AliasExpr(e, `${written}(${args.join(',')})`);
}
function quiet(s: DFSchema, q: TableRef | null, name: string): number { try { return s.tryIndexOf(q, name); } catch { return -1; } }
/** Finds the longest prefix of a dotted name that is a column. */
function search(ids: readonly string[], s: DFSchema): { index: number; rest: readonly string[] } | null {
  for (let n = Math.min(ids.length, 4); n >= 1; n--) {
    const q = n === 1 ? null : new TableRef(ids[n - 2]!, ids[n - 3] ?? null, ids[n - 4] ?? null), i = quiet(s, q, ids[n - 1]!);
    if (i >= 0) return { index: i, rest: ids.slice(n) };
  }
  return null;
}
export function checkUnnest(e: Expr, s: DFSchema): void {
  const t = typeOf(e, s);
  if (t.kind === 'Null') throw notImpl('unnest() does not support null yet');
  if (!isList(t) && t.kind !== 'Struct') throw planErr('unnest() can only be applied to array, struct and null');
}
/** Puts `name => value` arguments in the order the function declares. */
function resolveArgs(args: readonly PlannedArg[], names: readonly string[] | undefined, what: () => string): Expr[] {
  if (args.every((a) => a.name === null)) return args.map((a) => a.expr);
  if (names === undefined) throw planErr(`${what()} does not support named arguments`);
  let named = false;
  args.forEach((a, i) => {
    if (a.name !== null) named = true;
    else if (named) throw planErr(`Positional argument at position ${i} follows named argument. All positional arguments must come before named arguments.`);
  });
  const positional = args.filter((a) => a.name === null).length;
  if (positional > names.length) throw planErr(`Too many positional arguments: expected at most ${names.length}, got ${positional}`);
  const out: (Expr | undefined)[] = names.map(() => undefined);
  args.forEach((a, i) => {
    const n = a.name;
    if (n === null) { out[i] = a.expr; return; }
    const at = names.findIndex((p) => (n.quote === null ? p.toLowerCase() === n.value.toLowerCase() : p === n.value));
    if (at < 0) throw planErr(`Unknown parameter name '${n.value}'. Valid parameters are: [${names.join(', ')}]`);
    if (out[at] !== undefined) throw planErr(`Parameter '${n.value}' specified multiple times`);
    out[at] = a.expr;
  });
  return args.map((_, i) => { const e = out[i]; if (e === undefined) throw planErr(`Missing required parameter '${names[i]}'`); return e; });
}
function intervalText(e: SqlExpr, negative: boolean): string {
  let s: string;
  if (e.k === 'value' && (e.value.k === 'string' || e.value.k === 'dqString')) s = e.value.text;
  else if (e.k === 'value' && e.value.k === 'number') { if (e.value.long) throw notImpl('Unsupported interval argument. Long number not supported'); s = e.value.text; }
  else if (e.k === 'unary' && (e.op === '-' || e.op === '+')) { const neg = e.op === '-' ? !negative : negative; s = intervalText(e.expr, neg); return negative ? `-${s}` : s; }
  else if (e.k === 'unary') throw notImpl(`Unsupported SQL unary operator in interval ${e.op}`);
  else throw notImpl(`Unsupported interval argument. Expected string literal or number, got: ${sqlBrief(e)}`);
  return negative ? `-${s}` : s;
}
/** A short rendering of a syntax node for messages. */
export function sqlBrief(e: SqlExpr): string {
  switch (e.k) {
    case 'ident': return identText(e.id);
    case 'compound': return nameText(e.parts);
    case 'value': return e.value.k === 'null' ? 'NULL' : e.value.k === 'bool' ? String(e.value.value) : e.value.k === 'number' ? e.value.text : `'${e.value.text}'`;
    case 'function': return `${nameText(e.name)}(${e.args.map((a) => (a.value.k === 'wildcard' ? '*' : a.value.k === 'qualifiedWildcard' ? `${nameText(a.value.name)}.*` : sqlBrief(a.value))).join(', ')})`;
    case 'binary': return `${sqlBrief(e.left)} ${e.op} ${sqlBrief(e.right)}`;
    case 'unary': return `${e.op}${sqlBrief(e.expr)}`;
    case 'cast': return `CAST(${sqlBrief(e.expr)} AS ${typeText(e.type)})`;
    default: return e.k;
  }
}
function decimalLiteral(text: string, negative: boolean): Expr {
  const m = /^(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(text);
  if (m === null) throw sqlErr(`Cannot parse ${text} as BigDecimal`);
  const frac = m[2] ?? '', digits = BigInt(`${m[1]}${frac}` || '0'), scale = frac.length - Number(m[3] ?? 0);
  if (scale < -128) throw notImpl(`Decimal scale ${scale} exceeds the minimum supported scale: -128`);
  const width = digits.toString().length, precision = scale > 0 ? Math.max(width, scale) : width, v = norm(negative ? -digits : digits);
  if (precision > 76) throw notImpl(`Decimal precision ${precision} exceeds the maximum supported precision: 76`);
  return new LiteralExpr(new Scalar(precision <= 38 ? D.Decimal128(precision, scale) : D.Decimal256(precision, scale), v));
}

// ---- window frames ----
function windowFrame(f: FrameSpec): WindowFrame {
  if (f.start.k === 'following') { if (f.start.value === null) throw planErr('Invalid window frame: start bound cannot be UNBOUNDED FOLLOWING'); }
  else if (f.end !== null && f.end.k === 'preceding' && f.end.value === null) throw planErr('Invalid window frame: end bound cannot be UNBOUNDED PRECEDING');
  const bound = (b: FrameBound): Bound => (b.k === 'current' ? { kind: 'current' } : { kind: b.k, value: b.value === null ? Scalar.uint64(null) : offset(b.value, f.units) });
  return new WindowFrame(f.units, bound(f.start), f.end === null ? { kind: 'current' } : bound(f.end));
}
function offset(e: SqlExpr, units: 'ROWS' | 'RANGE' | 'GROUPS'): Scalar {
  const quoted = (i: Extract<SqlExpr, { k: 'interval' }>): string => {
    if (i.value.k !== 'value' || i.value.value.k !== 'string') throw execErr(`INTERVAL expression cannot be ${sqlBrief(i.value)}`);
    return i.value.value.text;
  };
  if (units === 'RANGE') {
    if (e.k === 'value' && e.value.k === 'number') return Scalar.utf8(e.value.text);
    if (e.k === 'interval') return Scalar.utf8(e.leading === null ? quoted(e) : `${quoted(e)} ${e.leading}`);
    throw planErr('Invalid window frame: frame offsets for RANGE must be either a numeric value, a string value or an interval');
  }
  let text: string | null = null;
  if (e.k === 'value' && e.value.k === 'number') text = e.value.text;
  else if (e.k === 'interval' && e.leading === null && e.last === null) text = quoted(e);
  if (text === null) throw planErr('Invalid window frame: frame offsets for ROWS / GROUPS must be non negative integers');
  const v = parseInteger(text);
  if (v === null || v < 0) throw execErr(`Cannot cast string '${text}' to value of UInt64 type`);
  return Scalar.uint64(v);
}
function regularize(f: WindowFrame, keys: SortKey[]): void {
  if (f.units === 'RANGE') {
    if (f.freeRange) { if (keys.length === 0) keys.push(new SortKey(new LiteralExpr(Scalar.uint64(1)), true, false)); }
    else if (keys.length !== 1) throw planErr('RANGE requires exactly one ORDER BY column');
  } else if (f.units === 'GROUPS' && keys.length === 0) throw planErr('GROUPS requires an ORDER BY clause');
}
