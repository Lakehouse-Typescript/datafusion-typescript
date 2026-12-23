// Ported from Apache DataFusion's expr_schema.rs and predicate_bounds.rs (Apache-2.0).
import { DataType as D, type DataType, Field, type ListType, type Metadata, NO_META, isList, typeEquals, typeToString } from '../arrow/datatype.ts';
import { Scalar, Vector } from '../arrow/vector.ts';
import { binarySignature, canCast, typeUnionCoercion } from '../arrow/coercion.ts';
import { cast } from '../arrow/cast.ts';
import { verifyArguments } from '../functions/signature.ts';
import type { FieldOrLambda, HigherOrderFunction } from '../functions/types.ts';
import { DataFusionError, notImpl, planErr } from '../util/errors.ts';
import { ColumnExpr, CastExpr, type Expr, type LambdaExpr, LiteralExpr, ScalarSubqueryExpr, type SubqueryPlan, exprEquals } from './expr.ts';
import { minRows, Projection } from './plan.ts';
import type { DFSchema, QualifiedField } from './schema.ts';

const cache = new WeakMap<Expr, { s: DFSchema; f: Field }>();
/** The field an expression produces over a schema. */
export function fieldOf(e: Expr, s: DFSchema): Field {
  const c = cache.get(e);
  if (c !== undefined && c.s === s) return c.f;
  if (e.kind === 'binary' && e.left.kind === 'binary') {
    // Long chains of operators go from the inside out, so that they need no deep recursion.
    const chain: Expr[] = [];
    for (let x: Expr = e.left; x.kind === 'binary' && cache.get(x)?.s !== s; x = x.left) chain.push(x);
    while (chain.length > 0) fieldOf(chain.pop()!, s);
  }
  let f = compute(e, s);
  // Fields have no qualifier in their names.
  const name = e.kind === 'column' || e.kind === 'alias' ? e.name : e.outName;
  if (f.name !== name) f = f.withName(name);
  cache.set(e, { s, f });
  return f;
}
export function typeOf(e: Expr, s: DFSchema): DataType {
  switch (e.kind) {
    case 'literal': return e.value.type;
    case 'cast': return e.field.type;
    case 'unary': return e.op === 'negative' ? typeOf(e.expr, s) : D.Boolean;
    // These are Boolean whatever their operands are, even when an operand has no valid type.
    case 'exists': case 'inSubquery': case 'setComparison': case 'between': case 'inList': case 'like': return D.Boolean;
    case 'binary': try { return fieldOf(e, s).type; } catch { return binarySignature(typeOf(e.left, s), e.op, typeOf(e.right, s)).ret; }
    default: return fieldOf(e, s).type;
  }
}
export const nullableOf = (e: Expr, s: DFSchema): boolean => fieldOf(e, s).nullable;
/** The table and name of the column an expression becomes. */
export function outputColumn(e: Expr): ColumnExpr { return e.kind === 'column' ? e : e.kind === 'alias' ? new ColumnExpr(e.relation, e.name) : new ColumnExpr(null, e.outName); }
export function qualifiedFieldOf(e: Expr, s: DFSchema): QualifiedField {
  const f = fieldOf(e, s);
  return { qualifier: e.kind === 'column' || e.kind === 'alias' ? e.relation : null, field: f };
}

const EXT_NAME = 'ARROW:extension:name', EXT_META = 'ARROW:extension:metadata';
function castField(src: Field, target: Field, safe: boolean): Field {
  let meta: Metadata = target.metadata;
  if (target.name === '' && target.nullable && Object.keys(meta).length === 0) {
    meta = src.metadata;
    if (EXT_NAME in meta || EXT_META in meta) { const m = { ...meta }; delete m[EXT_NAME]; delete m[EXT_META]; meta = m; }
  }
  return new Field(src.name, target.type, safe || src.nullable, meta);
}
function scalarArg(e: Expr, t: DataType): Scalar | null {
  if (e.kind !== 'literal') return null;
  if (typeEquals(e.value.type, t)) return e.value;
  try { return cast(e.value, t) as Scalar; } catch { return e.value; }
}
/** Common type of CASE results. */
export function caseType(then: readonly DataType[], otherwise: DataType | null): DataType | null {
  let t: DataType = otherwise ?? then[0]!;
  for (const x of then) { const n = typeUnionCoercion(t, x); if (n === null) return null; t = n; }
  return t;
}
export function elementType(t: DataType): Field | null { return isList(t) ? (t as ListType).item : null; }

function compute(e: Expr, s: DFSchema): Field {
  const bool = (nullable: boolean): Field => new Field(e.outName, D.Boolean, nullable);
  const all = (es: readonly Expr[]): Field[] => es.map((x) => fieldOf(x, s));
  switch (e.kind) {
    case 'column': return s.fieldOf(e.relation, e.name);
    case 'alias': { const f = fieldOf(e.expr, s); return e.metadata === null ? f : f.withMetadata({ ...f.metadata, ...e.metadata }); }
    case 'literal': return new Field(e.outName, e.value.type, e.value.isNull, e.metadata ?? NO_META);
    case 'unary':
      if (e.op === 'negative') return fieldOf(e.expr, s);
      return bool(e.op === 'not' && nullableOf(e.expr, s));
    case 'binary': {
      const l = fieldOf(e.left, s), r = fieldOf(e.right, s);
      return new Field(e.outName, binarySignature(l.type, e.op, r.type).ret, e.op === 'IS DISTINCT FROM' || e.op === 'IS NOT DISTINCT FROM' ? false : l.nullable || r.nullable);
    }
    case 'like': return bool(nullableOf(e.expr, s) || nullableOf(e.pattern, s));
    case 'between': return bool(nullableOf(e.expr, s) || nullableOf(e.low, s) || nullableOf(e.high, s));
    case 'inList': return bool(e.list.length + 1 > 6 || e.children().some((x) => nullableOf(x, s)));
    case 'case': {
      const then = e.branches.map((b) => typeOf(b[1], s)), other = e.otherwise ? typeOf(e.otherwise, s) : null;
      const t = caseType(then, other) ?? then.find((x) => x.kind !== 'Null') ?? other ?? D.Null;
      const reachable = (w: Expr, r: Expr): boolean => nullableOf(r, s) && (e.operand !== null || (truth(w, certain(r), s) & T) !== 0);
      const nullable = e.branches.some(([w, r]) => reachable(w, r)) || (e.otherwise ? nullableOf(e.otherwise, s) : true);
      return new Field(e.outName, t, nullable);
    }
    case 'cast': return castField(fieldOf(e.expr, s), e.field, e.safe);
    case 'exists': return bool(false);
    case 'setComparison': return bool(true);
    case 'inSubquery': {
      const fields = e.subquery.plan.schema.fields, tuple = tupleValues(e.expr, e.subquery.plan.schema.length);
      if (tuple !== null) return bool(fields.some((f) => f.field.nullable) || tuple.some((x) => nullableOf(x, s)));
      if (fields.length === 0) throw planErr('subquery must return exactly one column of data to compare against');
      return bool(nullableOf(e.expr, s) || fields[0]!.field.nullable);
    }
    case 'scalarSubquery': { const f = e.subquery.plan.schema.field(0); return f.withNullable(f.nullable || minRows(e.subquery.plan) === 0); }
    case 'scalarFn': {
      const fields = verifyArguments(e.func, all(e.args)), scalars = e.args.map((a, i) => scalarArg(a, fields[i]!.type)), args = { fields, types: fields.map((f) => f.type), scalars };
      return e.func.returnField ? e.func.returnField(args) : new Field(e.outName, e.func.returnType(args), true);
    }
    case 'aggregate': return aggregateField(e.func, all(e.args), e.outName);
    case 'window': {
      if ('aggregate' in e.func) return aggregateField(e.func.aggregate, all(e.args), e.outName);
      return e.func.window.returnField(verifyArguments(e.func.window, all(e.args)), e.outName);
    }
    case 'higherOrder': {
      const args = e.args.map((a): FieldOrLambda => (a.kind === 'lambda' ? { lambda: new Field(a.outName, typeOf(a.body, s), nullableOf(a.body, s)) } : { field: fieldOf(a, s) }));
      return e.func.returnField(coerceHigherOrder(e.func, args), e.args.map((a) => (a.kind === 'literal' ? a.value : null)));
    }
    case 'lambda': return new Field(e.outName, D.Null, true);
    case 'lambdaVar': return e.field ?? new Field(e.name, D.Null, true);
    case 'placeholder': return e.field ?? new Field(e.id, D.Null, true);
    case 'outerRef': case 'variable': return e.field;
    case 'wildcard': return new Field(e.outName, D.Null, false);
    case 'groupingSet': return new Field(e.outName, D.Null, true);
    case 'unnest': {
      const t = typeOf(e.expr, s), item = elementType(t);
      if (item !== null) return item.withNullable(true);
      if (t.kind === 'Struct') return new Field(e.outName, t, true);
      if (t.kind === 'Null') throw notImpl('unnest() does not support null yet');
      throw planErr('unnest() can only be applied to array, struct and null');
    }
  }
}
type AnyAggregate = Extract<Expr, { kind: 'aggregate' }>['func'];
function aggregateField(f: AnyAggregate, args: readonly Field[], name: string): Field {
  const fields = verifyArguments(f, args);
  return f.returnField ? f.returnField(fields) : new Field(name, f.returnType(fields.map((x) => x.type)), true);
}
/** Value arguments of a higher-order call after coercion. */
export function coerceHigherOrder(f: HigherOrderFunction, args: readonly FieldOrLambda[]): FieldOrLambda[] {
  const apply = (as: readonly FieldOrLambda[], ts: readonly DataType[]): FieldOrLambda[] => { let i = 0; return as.map((a) => { if (!('field' in a)) return a; const t = ts[i++]!; return typeEquals(t, a.field.type) ? a : { field: a.field.withType(t) }; }); };
  if (args.length !== f.args.length) throw planErr(`The function '${f.name}' expected ${f.args.length} argument(s) but received ${args.length}`);
  f.args.forEach((want, i) => {
    const got = 'field' in args[i]! ? 'value' : 'lambda';
    if (got !== want) throw planErr(`The function '${f.name}' expected a ${want} at position ${i} but received a ${got}`);
  });
  const vals = args.filter((a): a is { field: Field } => 'field' in a).map((a) => a.field.type);
  let out = apply(args, f.coerceValueTypes(vals));
  const again = f.coerceForLambdas?.(out) ?? null;
  if (again !== null) out = apply(out, again);
  return out;
}
/** Finds the types of the parameters of a call's lambdas. `bind` makes a lambda once these are known. */
export function bindLambdas<L>(f: HigherOrderFunction, parts: readonly ({ readonly value: Expr } | { readonly lambda: L })[], s: DFSchema, bind: (l: L, params: readonly Field[]) => LambdaExpr): Expr[] {
  const lambdas = parts.flatMap((p) => ('lambda' in p ? [p.lambda] : []));
  // The body's type can decide the type of its own parameters (as in array_reduce), so plan until nothing changes.
  const known: FieldOrLambda[] = parts.map((p) => ('lambda' in p ? { lambda: new Field('', D.Null, true) } : { field: fieldOf(p.value, s) }));
  const values = coerceHigherOrder(f, known).flatMap((a) => ('field' in a ? [a.field] : []));
  let returns: (Field | null)[] = lambdas.map(() => null), planned: LambdaExpr[] = [];
  for (let step = 0; step < 8; step++) {
    const params = f.lambdaParameters(values, step, returns);
    if (params.length !== lambdas.length) throw planErr(`${f.name} lambda_parameters returned ${params.length} lambdas but ${lambdas.length} expected`);
    planned = lambdas.map((l, i) => bind(l, params[i]!));
    const next = planned.map((l) => fieldOf(l.body, s));
    const same = next.every((n, i) => returns[i] !== null && n.equals(returns[i]!));
    returns = next;
    if (same) break;
  }
  let k = 0;
  return parts.map((p) => ('lambda' in p ? planned[k++]! : p.value));
}
/** The members of `(a, b) IN (subquery)`, or null for a single value. */
export function tupleValues(e: Expr, columns: number): readonly Expr[] | null {
  if (columns <= 1) return null;
  let vals: readonly Expr[] | null = null;
  if (e.kind === 'scalarFn' && e.func.name === 'struct') vals = e.args;
  else if (e.kind === 'literal' && e.value.type.kind === 'Struct' && !e.value.isNull) { const t = e.value.type, v = e.value.value as readonly unknown[]; vals = t.fields.map((f, i) => new LiteralExpr(new Scalar(f.type, v[i] as never))); }
  if (vals === null) return null;
  if (vals.length !== columns) throw planErr(`The number of columns in the tuple (${vals.length}) must match the number of columns in the subquery (${columns})`);
  return vals;
}

/** Casts an expression unless it already has the type. */
export function castTo(e: Expr, t: DataType, s: DFSchema): Expr {
  const from = typeOf(e, s);
  if (typeEquals(from, t)) return e;
  if (!(from.kind === 'Struct' && t.kind === 'Struct') && !canCast(from, t)) throw planErr(`Cannot automatically convert ${typeToString(from)} to ${typeToString(t)}`);
  if (e.kind === 'scalarSubquery') return new ScalarSubqueryExpr(castSubquery(e.subquery, [t]));
  return new CastExpr(e, new Field('', t, true), false);
}
/** Casts the columns a subquery returns. */
export function castSubquery(q: SubqueryPlan, types: readonly DataType[]): SubqueryPlan {
  const p = q.plan;
  if (p.schema.fields.every((f, i) => types[i] === undefined || typeEquals(f.field.type, types[i]!))) return q;
  if (p.kind === 'projection') return q.withPlan(new Projection(p.exprs.map((e, i) => (types[i] ? castTo(e, types[i]!, p.input.schema) : e)), p.input));
  return q.withPlan(new Projection(p.schema.fields.map((f, i) => { const c = new ColumnExpr(f.qualifier, f.field.name); return types[i] ? castTo(c, types[i]!, p.schema) : c; }), p));
}

// ---- which truth values a predicate can take ----
const T = 1, F = 2, N = 4, ANY = 7;
const certain = (e: Expr): Expr => (e.kind === 'unary' && (e.op === 'not' || e.op === 'negative') ? certain(e.expr) : e.kind === 'cast' && !e.safe ? certain(e.expr) : e);
const flip = (b: number): number => (b & T ? F : 0) | (b & F ? T : 0) | (b & N);
/** Possible outcomes of a predicate, as bits, given that `nul` is known to be null. */
function truth(e: Expr, nul: Expr, s: DFSchema): number {
  const is = (b: number, bit: number): number => ((b & bit) !== 0 ? T : 0) | ((b & ~bit) !== 0 ? F : 0);
  switch (e.kind) {
    case 'literal': {
      if (e.value.isNull) return N;
      let v = e.value;
      if (v.type.kind !== 'Boolean') { if (!canCast(v.type, D.Boolean)) return ANY; v = cast(v, D.Boolean) as Scalar; }
      return v.isNull ? N : v.value === true ? T : F;
    }
    case 'unary': {
      if (e.op === 'not') return flip(truth(e.expr, nul, s));
      if (e.op === 'negative') break;
      if (e.op === 'isNull' || e.op === 'isNotNull') {
        const b = !nullableOf(e.expr, s) ? F : typeOf(e.expr, s).kind === 'Boolean' ? is(truth(e.expr, nul, s), N) : nullity(e.expr, nul, s);
        return e.op === 'isNull' ? b : flip(b);
      }
      const b = truth(e.expr, nul, s);
      switch (e.op) {
        case 'isTrue': return is(b, T); case 'isNotTrue': return flip(is(b, T)); case 'isFalse': return is(b, F);
        case 'isNotFalse': return flip(is(b, F)); case 'isUnknown': return is(b, N); case 'isNotUnknown': return flip(is(b, N));
      }
      break;
    }
    case 'binary':
      if (e.op === 'AND' || e.op === 'OR') {
        const l = truth(e.left, nul, s), r = truth(e.right, nul, s), strong = e.op === 'AND' ? F : T, weak = e.op === 'AND' ? T : F;
        return ((l | r) & strong) | (l & r & weak) | ((l & N && r & (N | weak)) || (r & N && l & (N | weak)) ? N : 0);
      }
  }
  const n = nullity(e, nul, s);
  return n === T ? N : n === F ? T | F : ANY;
}
/** T when the expression is certainly null, F when it certainly is not. */
function nullity(e: Expr, nul: Expr, s: DFSchema): number {
  if (e.kind === 'literal') return e.value.isNull ? T : F;
  try { if (!nullableOf(e, s)) return F; } catch { /* unknown type: fall through */ }
  if (exprEquals(e, nul)) return T;
  const strict = (): number => {
    let out = F;
    for (const c of e.children()) { const b = nullity(c, nul, s); if (!(b & F)) return T; if (b & T) out = T | F; }
    return out;
  };
  switch (e.kind) {
    case 'binary': return ['AND', 'OR', 'IS DISTINCT FROM', 'IS NOT DISTINCT FROM'].includes(e.op) ? T | F : strict();
    case 'alias': case 'like': return strict();
    case 'scalarFn': return e.func.strict === true ? strict() : T | F;
    case 'cast': return e.safe ? T | F : strict();
    case 'unary': return e.op === 'not' || e.op === 'negative' ? strict() : T | F;
    case 'between': return nullity(e.expr, nul, s) === T || (nullity(e.low, nul, s) === T && nullity(e.high, nul, s) === T) ? T : T | F;
    default: return T | F;
  }
}
export type { Vector };
