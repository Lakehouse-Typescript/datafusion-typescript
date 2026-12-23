/* Expressions bound to column positions, evaluated a batch at a time. */
import { DataType as D, type DataType, Field, type Metadata, NO_META, Schema, isFloat, isInteger, isList, isNested, metaEquals, typeEquals, typeEquivalent, typeToString } from '../arrow/datatype.ts';
import { RecordBatch } from '../arrow/batch.ts';
import { arith, negate, bitwise } from '../arrow/arith.ts';
import { cast } from '../arrow/cast.ts';
import { type Operator, binarySignature, canCast, castsStructs, nestedCastProblem } from '../arrow/coercion.ts';
import { and, compare, distinctFrom, identical, isNullMask, not, or, spread } from '../arrow/compare.ts';
import { keyText } from '../arrow/intern.ts';
import { concatElements, like, regexMatch } from '../arrow/like.ts';
import { type Datum, type Raw, Scalar, Vector, andInto, concat, countOnes, maskToIndices, seriesOf, storageOf, toVector } from '../arrow/vector.ts';
import { verifyArguments } from '../functions/signature.ts';
import type { CallContext, FieldOrLambda, FunctionSession, HigherOrderFunction, LambdaArg, Placement, ScalarFunction } from '../functions/types.ts';
import { objectId, precedence, scalarDebug, scalarText } from '../logical/expr.ts';
import { arrowErr, execErr, internalErr, notImpl, planErr } from '../util/errors.ts';
import { unlessAborted } from '../util/turns.ts';
import type { KeyRangeBitmap } from './key-range.ts';

/** An expression whose columns are positions in a batch, ready to be computed. */
export type PhysicalExpr =
  | Column | Literal | Binary | Not | Negative | IsNull | Like | SimilarPattern | InList | Case | Cast | ScalarCall | HigherOrderCall
  | Lambda | LambdaVariable | SubqueryValue | DynamicFilter | HashLookup | KeyRoute | NoOp | UnknownColumn | AsyncCall;

const NONE: readonly PhysicalExpr[] = Object.freeze([]);
/** What every physical expression can do. */
export abstract class PhysicalExprBase {
  abstract readonly kind: string;
  abstract children(): readonly PhysicalExpr[];
  /** The same node over other children, in the order of `children()`. */
  abstract withChildren(c: readonly PhysicalExpr[]): PhysicalExpr;
  /** One value for the whole batch or one per row. */
  abstract evaluate(b: RecordBatch): Datum;
  protected abstract resolve(s: Schema): Field;
  /** How plans print the expression, with the position of each column. */
  abstract toString(): string;
  /** The same without positions, as tree-shaped plans print it. */
  abstract sql(): string;
  protected abstract makeKey(): string;
  private key_: string | null = null;
  private used: readonly number[] | null = null;
  private lastSchema: Schema | null = null;
  private lastField: Field | null = null;
  /** Text that is equal exactly when two expressions are structurally equal. */
  get key(): string { return (this.key_ ??= this.makeKey()); }
  equals(o: PhysicalExprBase): boolean { return this === o || this.key === o.key; }
  /** The column this expression produces from rows of `s`. */
  field(s: Schema): Field {
    if (this.lastSchema !== s) { this.lastField = this.resolve(s); this.lastSchema = s; }
    return this.lastField!;
  }
  typeOf(s: Schema): DataType { return this.field(s).type; }
  nullable(s: Schema): boolean { return this.field(s).nullable; }
  /** Positions of the columns the expression reads, ascending. */
  get columns(): readonly number[] {
    if (this.used === null) {
      const set = new Set<number>();
      walk(this as unknown as PhysicalExpr, (e) => { if (e.kind === 'column' || e.kind === 'lambdaVar') set.add(e.index); });
      this.used = [...set].sort((a, b) => a - b);
    }
    return this.used;
  }
  /** The result as a column with one entry per row. */
  column(b: RecordBatch): Vector { return toVector(this.evaluate(b), b.numRows); }
}
const bool = (e: PhysicalExprBase, nullable: boolean): Field => new Field(e.toString(), D.Boolean, nullable);
const lit = (s: string): string => `${s.length}:${s}`;
const keysOf = (es: readonly PhysicalExpr[]): string => es.map((e) => e.key).join(',');
const metaKey = (m: Metadata): string => { const e = Object.entries(m); return e.length === 0 ? '' : JSON.stringify(e.sort()); };
const fieldKey = (f: Field): string => `${lit(f.name)}${typeToString(f.type)}${f.nullable ? '' : '!'}${metaKey(f.metadata)}`;

/** Rows `idx` of the columns that `used` lists. Other columns keep their old rows and must not be read. */
export function pickRows(b: RecordBatch, idx: Int32Array, used: readonly number[]): RecordBatch {
  const cols = b.columns.slice();
  for (const i of used) if (i < cols.length) cols[i] = cols[i]!.take(idx);
  return new RecordBatch(b.schema, cols, idx.length);
}

export class Column extends PhysicalExprBase {
  readonly kind = 'column';
  readonly name: string;
  readonly index: number;
  constructor(name: string, index: number) { super(); this.name = name; this.index = index; }
  children(): readonly PhysicalExpr[] { return NONE; }
  withChildren(): PhysicalExpr { return this; }
  evaluate(b: RecordBatch): Datum {
    const c = b.columns[this.index];
    if (c === undefined) throw this.missing(b.schema);
    return c;
  }
  protected resolve(s: Schema): Field {
    const f = s.fields[this.index];
    if (f === undefined) throw this.missing(s);
    return f;
  }
  private missing(s: Schema): Error { return internalErr(`PhysicalExpr Column references column '${this.name}' at index ${this.index} (zero-based) but input schema only has ${s.fields.length} columns: ${JSON.stringify(s.names())}`); }
  toString(): string { return `${this.name}@${this.index}`; }
  sql(): string { return this.name; }
  protected makeKey(): string { return `c${this.index}${lit(this.name)}`; }
}
/** Text that is equal exactly for the same value of the same type. */
export const scalarKey = (v: Scalar): string => typeToString(v.type) + (v.type.kind.startsWith('Float') && Object.is(v.value, -0) ? '-0' : scalarDebug(v));
export class Literal extends PhysicalExprBase {
  readonly kind = 'literal';
  readonly value: Scalar;
  readonly metadata: Metadata;
  constructor(value: Scalar, metadata: Metadata = NO_META) { super(); this.value = value; this.metadata = metadata; }
  children(): readonly PhysicalExpr[] { return NONE; }
  withChildren(): PhysicalExpr { return this; }
  evaluate(): Datum { return this.value; }
  protected resolve(): Field { return new Field('lit', this.value.type, this.value.isNull, this.metadata); }
  toString(): string { return scalarText(this.value); }
  sql(): string { return this.toString(); }
  protected makeKey(): string { return `l${lit(scalarKey(this.value))}${metaKey(this.metadata)}`; }
}
export const TRUE = new Literal(Scalar.bool(true)), FALSE = new Literal(Scalar.bool(false));

/** Share of undecided rows below which the rest of an AND or OR runs on those rows only. */
const PRESELECT = 0.2;
export class Binary extends PhysicalExprBase {
  readonly kind = 'binary';
  readonly left: PhysicalExpr;
  readonly op: Operator;
  readonly right: PhysicalExpr;
  /** Overflow is an error instead of wrapping around. */
  readonly checked: boolean;
  constructor(left: PhysicalExpr, op: Operator, right: PhysicalExpr, checked = false) { super(); this.left = left; this.op = op; this.right = right; this.checked = checked; }
  children(): readonly PhysicalExpr[] { return [this.left, this.right]; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new Binary(c[0]!, this.op, c[1]!, this.checked); }
  protected resolve(s: Schema): Field {
    const l = this.left.field(s), r = this.right.field(s);
    return new Field(this.toString(), binarySignature(l.type, this.op, r.type).ret, this.op === 'IS DISTINCT FROM' || this.op === 'IS NOT DISTINCT FROM' ? false : l.nullable || r.nullable);
  }
  private text(f: (e: PhysicalExpr) => string): string {
    const p = precedence(this.op);
    const side = (e: PhysicalExpr): string => { if (e.kind !== 'binary') return f(e); const q = precedence(e.op); return q === 0 || q < p ? `(${f(e)})` : f(e); };
    return `${side(this.left)} ${this.op} ${side(this.right)}`;
  }
  toString(): string { return this.text(String); }
  sql(): string { return this.text((e) => e.sql()); }
  protected makeKey(): string { return `(${this.left.key} ${this.op}${this.checked ? '!' : ''} ${this.right.key})`; }
  evaluate(b: RecordBatch): Datum {
    const n = b.numRows, op = this.op;
    if (op === 'AND') return this.conjunction(b);
    const l = this.left.evaluate(b);
    if (op === 'OR') return this.disjunction(l, b);
    const r = this.right.evaluate(b);
    switch (op) {
      case '+': case '-': case '*': case '/': case '%': return arith(op, l, r, n, this.checked);
      case '=': case '!=': case '<': case '<=': case '>': case '>=': comparable(l.type, op, r.type); return compare(op, l, r, n);
      case 'IS DISTINCT FROM': case 'IS NOT DISTINCT FROM': comparable(l.type, op, r.type); return distinctFrom(l, r, n, op === 'IS NOT DISTINCT FROM');
      case '~~': return like(l, r, n, false, false);
      case '~~*': return like(l, r, n, false, true);
      case '!~~': return like(l, r, n, true, false);
      case '!~~*': return like(l, r, n, true, true);
      case '~': return regexMatch(l, r, n, false, false);
      case '~*': return regexMatch(l, r, n, false, true);
      case '!~': return regexMatch(l, r, n, true, false);
      case '!~*': return regexMatch(l, r, n, true, true);
      case '&': case '|': case '<<': case '>>': return bitwise(op, l, r, n);
      case 'BIT_XOR': return bitwise('^', l, r, n);
      case '||': return concatElements(l, r, n);
      default: throw notImpl(`Binary operator '${OP_NAMES[op] ?? op}' is not supported in the physical expr`);
    }
  }
  private disjunction(l: Datum, b: RecordBatch): Datum {
    const n = b.numRows;
    if (l instanceof Scalar) return l.value === true ? l : l.value === false ? this.right.evaluate(b) : or(l, this.right.evaluate(b), n);
    const v = l.plain();
    if (n > 0 && v.type.kind === 'Boolean' && v.nullCount === 0) {
      const d = v.data as Uint8Array;
      let t = 0;
      for (let i = 0; i < n; i++) t += d[i]!;
      if (t === n) return l;
      if (t === 0) return this.right.evaluate(b);
      if ((n - t) / n <= PRESELECT) {
        const rows = indicesOf(d, 0, n - t), r = this.right.evaluate(pickRows(b, rows, this.right.columns));
        return scatter(r, rows, n, 1);
      }
    }
    return or(l, this.right.evaluate(b), n);
  }
  private parts: readonly Part[] | null = null;
  /** Runs the parts of an AND left to right, on few rows once most are known to fail. */
  private conjunction(b: RecordBatch): Datum {
    const total = b.numRows, picked: { rows: Int32Array; n: number }[] = [];
    /** `owned`: nobody else sees the bytes of the result. */
    let input = b, result: Datum = Scalar.bool(true), owned = false;
    for (const p of (this.parts ??= partsOf(this))) {
      if (result instanceof Vector && result.length > 0) {
        const v = result.plain(), d = v.data as Uint8Array, valid = v.validity, m = v.length;
        let open = 0;
        if (valid === null) open = countOnes(d);
        else for (let i = 0; i < m; i++) open += d[i]! | (valid[i]! ^ 1);
        if (open === 0) break;
        if (open < m && open / total <= PRESELECT && !p.tests.every((e) => cheap(e, b.schema))) {
          let mask = d;
          if (valid !== null) { mask = new Uint8Array(m); for (let i = 0; i < m; i++) mask[i] = d[i]! | (valid[i]! ^ 1); }
          const rows = indicesOf(mask, 1, open);
          result = v.nullCount === 0 ? Scalar.bool(true) : v.take(rows);
          owned = false;
          input = pickRows(input, rows, this.columns);
          picked.push({ rows, n: m });
        }
      }
      const x = p.evaluate(input), n = input.numRows;
      if (x.type.kind !== 'Boolean' && x.type.kind !== 'Null') throw internalErr(`Cannot evaluate AND with a ${typeToString(x.type)} operand`);
      if (owned && result instanceof Vector && x instanceof Vector && x.type.kind === 'Boolean' && x.codes === null && x.validity === null) { andInto(result.data as Uint8Array, x.data as Uint8Array); continue; }
      const whole: boolean = !(result instanceof Scalar);
      result = and(result, x, n);
      owned = result instanceof Vector && result.validity === null && (whole ? result !== x : p.column >= 0);
      if (result instanceof Scalar && result.value === false) break;
    }
    for (let i = picked.length - 1; i >= 0; i--) result = scatter(result, picked[i]!.rows, picked[i]!.n, 0);
    return result;
  }
}
/**
 * One part of a condition. A test of a single column gives the same answer for the same value, so where the column has a
 * dictionary, only that is tested, once for all batches which share it.
 */
class Part {
  /** All of these must hold. */
  readonly tests: readonly PhysicalExpr[];
  /** The only column that is read, or -1 if this is not such a test. */
  readonly column: number;
  private seen: object | null = null;
  private answers: Vector | null = null;
  constructor(tests: readonly PhysicalExpr[], column: number) { this.tests = tests; this.column = column; }
  private run(b: RecordBatch): Datum {
    let d = this.tests[0]!.evaluate(b);
    for (let i = 1; i < this.tests.length; i++) d = and(d, this.tests[i]!.evaluate(b), b.numRows);
    return d;
  }
  evaluate(b: RecordBatch): Datum {
    const v = this.column < 0 ? undefined : b.columns[this.column];
    if (v === undefined || v.codes === null || v.type !== v.dict!.type) return this.run(b);
    const d = v.dict!;
    const id = seriesOf(d);
    if (this.seen !== id) { this.seen = id; this.answers = null; if (d.length > b.numRows) return this.run(b); }
    const have = this.answers?.length ?? 0;
    if (this.answers === null || have < d.length) {
      const columns = b.columns.slice(), more = d.length - have;
      columns[this.column] = d.slice(have, more);
      const v = toVector(this.run(new RecordBatch(b.schema, columns, more)), more).plain();
      this.answers = this.answers === null ? v : concat([this.answers, v]);
    }
    return spread(v, this.answers);
  }
}
/** The column that `e` tests, or -1 unless it reads just one, cannot fail and is null for null. */
function testedColumn(e: PhysicalExpr): number {
  const constant = (x: PhysicalExpr): boolean => x.kind === 'literal' && !x.value.isNull;
  switch (e.kind) {
    case 'binary': {
      if (e.op === 'AND' || e.op === 'OR') { const l = testedColumn(e.left); return l >= 0 && l === testedColumn(e.right) ? l : -1; }
      if (!TESTS.has(e.op)) return -1;
      return e.left.kind === 'column' && constant(e.right) ? e.left.index : e.right.kind === 'column' && constant(e.left) ? e.right.index : -1;
    }
    case 'like': return e.expr.kind === 'column' && constant(e.pattern) ? e.expr.index : -1;
    case 'inList': return e.expr.kind === 'column' && e.isStatic && e.list.length > 0 && e.list.every(constant) ? e.expr.index : -1;
    case 'not': return testedColumn(e.expr);
    default: return -1;
  }
}
const TESTS: ReadonlySet<Operator> = new Set<Operator>(['=', '!=', '<', '<=', '>', '>=']);
/** The parts of an AND in their order. Tests of the same column that follow each other are one part. */
function partsOf(e: PhysicalExpr): Part[] {
  const out: Part[] = [];
  for (const c of conjunctsOf(e)) {
    const column = testedColumn(c), last = out[out.length - 1];
    if (column >= 0 && last?.column === column) out[out.length - 1] = new Part([...last.tests, c], column);
    else out.push(new Part([c], column));
  }
  return out;
}
const conditions = new WeakMap<PhysicalExpr, Part>();
/** Tests every row, as `e.evaluate(b)` does. Faster when many batches have the same dictionaries. */
export function test(e: PhysicalExpr, b: RecordBatch): Datum {
  if (e.kind === 'binary' && e.op === 'AND') return e.evaluate(b);
  let p = conditions.get(e);
  if (p === undefined) conditions.set(e, (p = new Part([e], testedColumn(e))));
  return p.evaluate(b);
}
const OP_NAMES: Partial<Record<Operator, string>> = { '@>': 'AtArrow', '<@': 'ArrowAt', '->': 'Arrow', '->>': 'LongArrow', '#>': 'HashArrow', '#>>': 'HashLongArrow', '@@': 'AtAt', '#-': 'HashMinus', '@?': 'AtQuestion', '?': 'Question', '?&': 'QuestionAnd', '?|': 'QuestionPipe', DIV: 'IntegerDivide', ':': 'Colon' };
/** Refuses values of different types, such as decimals with another scale. */
function comparable(l: DataType, op: Operator, r: DataType): void {
  const a = l.kind === 'Dictionary' ? l.value : l, b = r.kind === 'Dictionary' ? r.value : r;
  if (!typeEquals(a, b) && !isNested(a) && a.kind !== 'Null' && b.kind !== 'Null') throw arrowErr(`Invalid argument error: Invalid comparison operation: ${typeToString(a)} ${op} ${typeToString(b)}`);
}
function indicesOf(d: Uint8Array, want: 0 | 1, count: number): Int32Array {
  const out = new Int32Array(count);
  for (let i = 0, k = 0; i < d.length; i++) if (d[i] === want) out[k++] = i;
  return out;
}
/** Puts results for some rows among `fill` for all the others. */
function scatter(r: Datum, rows: Int32Array, n: number, fill: 0 | 1): Datum {
  if (r instanceof Scalar && r.value === (fill === 1)) return Scalar.bool(fill === 1);
  const out = new Uint8Array(n);
  if (fill === 1) out.fill(1);
  if (r instanceof Scalar) {
    if (r.value === null) { const valid = new Uint8Array(n).fill(1); for (let i = 0; i < rows.length; i++) valid[rows[i]!] = 0; return new Vector(D.Boolean, n, out, valid); }
    for (let i = 0; i < rows.length; i++) out[rows[i]!] = fill ^ 1;
    return new Vector(D.Boolean, n, out);
  }
  const v = r.plain(), d = v.data as Uint8Array;
  for (let i = 0; i < rows.length; i++) out[rows[i]!] = d[i]!;
  let valid: Uint8Array | null = null;
  if (v.validity !== null) { valid = new Uint8Array(n).fill(1); for (let i = 0; i < rows.length; i++) valid[rows[i]!] = v.validity[i]!; }
  return new Vector(D.Boolean, n, out, valid);
}
/** Splits `a AND b AND c`. */
export function conjunctsOf(e: PhysicalExpr): PhysicalExpr[] {
  const out: PhysicalExpr[] = [];
  const go = (x: PhysicalExpr): void => { if (x.kind === 'binary' && x.op === 'AND') { go(x.left); go(x.right); } else out.push(x); };
  go(e);
  return out;
}
export const conjoin = (es: readonly PhysicalExpr[]): PhysicalExpr | null => (es.length === 0 ? null : es.reduce((a, b) => new Binary(a, 'AND', b)));
export const disjoin = (es: readonly PhysicalExpr[]): PhysicalExpr | null => (es.length === 0 ? null : es.reduce((a, b) => new Binary(a, 'OR', b)));
/** Expressions that cannot fail and cost next to nothing. */
function cheap(e: PhysicalExpr, s: Schema): boolean {
  const number = (x: PhysicalExpr): boolean => { try { const t = x.typeOf(s); return isInteger(t) || isFloat(t); } catch { return false; } };
  switch (e.kind) {
    case 'binary':
      switch (e.op) {
        case '=': case '!=': case '<': case '<=': case '>': case '>=': case 'IS DISTINCT FROM': case 'IS NOT DISTINCT FROM': case 'AND': case 'OR': break;
        case '+': case '-': case '*': if (e.checked || !number(e.left) || !number(e.right)) return false; break;
        default: return false;
      }
      break;
    case 'cast': if (e.safe || !widens(e.expr.typeOf(s), e.to)) return false; break;
    case 'column': case 'literal': case 'inList': case 'not': case 'isNull': break;
    default: return false;
  }
  return e.children().every((c) => cheap(c, s));
}
const WIDER: Partial<Record<DataType['kind'], readonly DataType['kind'][]>> = {
  Int8: ['Int16', 'Int32', 'Int64', 'Float32', 'Float64'], Int16: ['Int32', 'Int64', 'Float32', 'Float64'], Int32: ['Int64', 'Date32', 'Float64'], Date32: ['Int32'], Int64: ['Date64'], Date64: ['Int64'],
  UInt8: ['UInt16', 'UInt32', 'UInt64', 'Int16', 'Int32', 'Int64', 'Float32', 'Float64'], UInt16: ['UInt32', 'UInt64', 'Int32', 'Int64', 'Float32', 'Float64'], UInt32: ['UInt64', 'Int64', 'Float64'],
  Utf8: ['LargeUtf8', 'Utf8View'], Binary: ['LargeBinary', 'BinaryView'],
};
/** Casts that keep every value, and so also the order. */
export const widens = (from: DataType, to: DataType): boolean => typeEquals(from, to) || (WIDER[from.kind]?.includes(to.kind) ?? false);

export class Not extends PhysicalExprBase {
  readonly kind = 'not';
  readonly expr: PhysicalExpr;
  constructor(expr: PhysicalExpr) { super(); this.expr = expr; }
  children(): readonly PhysicalExpr[] { return [this.expr]; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new Not(c[0]!); }
  evaluate(b: RecordBatch): Datum { return not(this.expr.evaluate(b)); }
  protected resolve(s: Schema): Field { return bool(this, this.expr.nullable(s)); }
  toString(): string { return `NOT ${this.expr}`; }
  sql(): string { return `NOT ${this.expr.sql()}`; }
  protected makeKey(): string { return `!(${this.expr.key})`; }
}
export class Negative extends PhysicalExprBase {
  readonly kind = 'negative';
  readonly expr: PhysicalExpr;
  constructor(expr: PhysicalExpr) { super(); this.expr = expr; }
  children(): readonly PhysicalExpr[] { return [this.expr]; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new Negative(c[0]!); }
  evaluate(b: RecordBatch): Datum { return negate(this.expr.evaluate(b)); }
  protected resolve(s: Schema): Field { const f = this.expr.field(s); return new Field(this.toString(), f.type, f.nullable); }
  toString(): string { return `(- ${this.expr})`; }
  sql(): string { return `(- ${this.expr.sql()})`; }
  protected makeKey(): string { return `-(${this.expr.key})`; }
}
export class IsNull extends PhysicalExprBase {
  readonly kind = 'isNull';
  readonly expr: PhysicalExpr;
  readonly negated: boolean;
  constructor(expr: PhysicalExpr, negated = false) { super(); this.expr = expr; this.negated = negated; }
  children(): readonly PhysicalExpr[] { return [this.expr]; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new IsNull(c[0]!, this.negated); }
  evaluate(b: RecordBatch): Datum { return isNullMask(this.expr.evaluate(b), b.numRows, this.negated); }
  protected resolve(): Field { return bool(this, false); }
  toString(): string { return `${this.expr} IS ${this.negated ? 'NOT ' : ''}NULL`; }
  sql(): string { return `${this.expr.sql()} IS ${this.negated ? 'NOT ' : ''}NULL`; }
  protected makeKey(): string { return `n${this.negated ? '!' : ''}(${this.expr.key})`; }
}
export class Like extends PhysicalExprBase {
  readonly kind = 'like';
  readonly negated: boolean;
  readonly ignoreCase: boolean;
  readonly expr: PhysicalExpr;
  readonly pattern: PhysicalExpr;
  constructor(negated: boolean, ignoreCase: boolean, expr: PhysicalExpr, pattern: PhysicalExpr) { super(); this.negated = negated; this.ignoreCase = ignoreCase; this.expr = expr; this.pattern = pattern; }
  children(): readonly PhysicalExpr[] { return [this.expr, this.pattern]; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new Like(this.negated, this.ignoreCase, c[0]!, c[1]!); }
  evaluate(b: RecordBatch): Datum { return like(this.expr.evaluate(b), this.pattern.evaluate(b), b.numRows, this.negated, this.ignoreCase); }
  protected resolve(s: Schema): Field { return bool(this, this.expr.nullable(s) || this.pattern.nullable(s)); }
  get op(): string { return `${this.negated ? 'NOT ' : ''}${this.ignoreCase ? 'ILIKE' : 'LIKE'}`; }
  toString(): string { return `${this.expr} ${this.op} ${this.pattern}`; }
  sql(): string { return `${this.expr.sql()} ${this.op} ${this.pattern.sql()}`; }
  protected makeKey(): string { return `${this.op}(${this.expr.key},${this.pattern.key})`; }
}
/** The regular expression that a SIMILAR TO pattern stands for. */
export function similarToRegex(p: string): string {
  let out = '^(?:', bracket = false;
  for (const c of p) {
    if (c === '\\') out += '\\\\';
    else if (bracket) { out += c; if (c === ']') bracket = false; }
    else if (c === '%') out += '(?s:.*)';
    else if (c === '_') out += '(?s:.)';
    else if (c === '[') { out += c; bracket = true; }
    else if (c === '.' || c === '^' || c === '$') out += `\\${c}`;
    else out += c;
  }
  return `${out})$`;
}
/** Translates SIMILAR TO patterns that are not constants. */
export class SimilarPattern extends PhysicalExprBase {
  readonly kind = 'similarPattern';
  readonly expr: PhysicalExpr;
  constructor(expr: PhysicalExpr) { super(); this.expr = expr; }
  children(): readonly PhysicalExpr[] { return [this.expr]; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new SimilarPattern(c[0]!); }
  evaluate(b: RecordBatch): Datum { return similarPattern(this.expr.evaluate(b)); }
  protected resolve(s: Schema): Field { const f = this.expr.field(s); return new Field(this.toString(), f.type.kind === 'Null' ? D.Utf8 : f.type, f.nullable); }
  toString(): string { return `sql_similar_to_regex(${this.expr})`; }
  sql(): string { return `sql_similar_to_regex(${this.expr.sql()})`; }
  protected makeKey(): string { return `sim(${this.expr.key})`; }
}
export function similarPattern(d: Datum): Datum {
  const t = d.type;
  if (t.kind === 'Null') return d instanceof Scalar ? Scalar.utf8(null) : Vector.nulls(D.Utf8, d.length);
  if (t.kind !== 'Utf8' && t.kind !== 'LargeUtf8' && t.kind !== 'Utf8View') throw execErr(`SIMILAR TO pattern must be a string type, got ${d instanceof Scalar ? scalarDebug(d) : typeToString(t)}`);
  if (d instanceof Scalar) return d.value === null ? d : new Scalar(t, similarToRegex(d.value as string));
  const v = d.plain();
  return new Vector(t, v.length, (v.data as string[]).map(similarToRegex), v.validity);
}

export class InList extends PhysicalExprBase {
  readonly kind = 'inList';
  readonly expr: PhysicalExpr;
  readonly list: readonly PhysicalExpr[];
  readonly negated: boolean;
  /** The list's values, when they do not depend on rows. */
  private readonly set: ValueSet | null;
  constructor(expr: PhysicalExpr, list: readonly PhysicalExpr[], negated: boolean, set?: ValueSet | null) {
    super(); this.expr = expr; this.list = list; this.negated = negated;
    this.set = set === undefined ? constantSet(list) : set;
  }
  /** Membership in a column of values. */
  static ofValues(expr: PhysicalExpr, values: Vector, negated: boolean): InList {
    const s = Array.from({ length: values.length }, (_, i) => Scalar.fromVector(values, i));
    return new InList(expr, s.map((v) => new Literal(v)), negated, new ValueSet(s));
  }
  get isStatic(): boolean { return this.set !== null; }
  children(): readonly PhysicalExpr[] { return [this.expr, ...this.list]; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { const l = c.slice(1); return new InList(c[0]!, l, this.negated, l.every((x, i) => x === this.list[i]) ? this.set : undefined); }
  protected resolve(s: Schema): Field { return bool(this, this.children().some((e) => e.nullable(s))); }
  evaluate(b: RecordBatch): Datum {
    const v = this.expr.evaluate(b), n = b.numRows;
    if (this.set !== null) return this.set.test(v, this.negated);
    let r: Datum = Scalar.bool(false);
    for (const e of this.list) {
      const x = e.evaluate(b);
      r = or(r, x.type.kind === 'Null' ? Scalar.bool(null) : compare('=', v, x, n), n);
      if (r instanceof Scalar && r.value === true) break;
    }
    return this.negated ? not(r) : r;
  }
  toString(): string { return `${this.expr} ${this.negated ? 'NOT IN' : 'IN'} ${this.set !== null ? '(SET) ' : ''}([${this.list.join(', ')}])`; }
  sql(): string { return `${this.expr.sql()} ${this.negated ? 'NOT IN' : 'IN'} (${this.list.map((e) => e.sql()).join(', ')})`; }
  protected makeKey(): string { return `in${this.negated ? '!' : ''}(${this.expr.key};${keysOf(this.list)})`; }
}
function constantSet(list: readonly PhysicalExpr[]): ValueSet | null {
  if (list.some((e) => some(e, (x) => isVolatileNode(x) || (x.kind !== 'literal' && x.children().length === 0)))) return null;
  const empty = new RecordBatch(new Schema([]), [], 1), out: Scalar[] = [];
  try {
    for (const e of list) { const v = e.evaluate(empty); if (!(v instanceof Scalar)) return null; out.push(v); }
    return new ValueSet(out);
  } catch { return null; }
}
/** A set of constants. */
export class ValueSet {
  private readonly simple: boolean;
  private readonly values = new Set<Raw>();
  private readonly hasNull: boolean;
  constructor(s: readonly Scalar[]) {
    const t = s.find((x) => x.type.kind !== 'Null')?.type;
    const k = t === undefined ? 'null' : storageOf(t.kind === 'Dictionary' ? t.value : t);
    this.simple = !(k === 'bin' || k === 'interval' || k === 'list' || k === 'struct' || k === 'union' || k === 'code');
    this.hasNull = s.some((x) => x.isNull);
    for (const x of s) if (!x.isNull) this.values.add(this.keyOf(x.value));
  }
  private keyOf(v: Raw): Raw { return this.simple ? v : keyText(v); }
  has(v: Raw): boolean { return this.values.has(this.keyOf(v)); }
  test(d: Datum, negated: boolean): Datum {
    if (d instanceof Scalar) {
      if (this.values.size === 0 && !this.hasNull) return Scalar.bool(negated);
      return Scalar.bool(d.isNull ? null : this.has(d.value) ? !negated : this.hasNull ? null : negated);
    }
    if (d.codes !== null && d.dict!.length <= d.length) return spread(d, this.test(d.dict!, negated) as Vector);
    const v = d.plain(), n = v.length, out = new Uint8Array(n), set = this.values, hit = negated ? 0 : 1, miss = hit ^ 1;
    const valid = v.type.kind === 'Null' ? new Uint8Array(n) : v.validBytes();
    if (this.simple && v.type.kind !== 'Null' && v.type.kind !== 'Boolean' && (Array.isArray(v.data) || !(v.data instanceof BigInt64Array || v.data instanceof BigUint64Array))) {
      const x = v.data as string[];
      if (Array.isArray(v.data) && typeof v.data[0] === 'bigint') for (let i = 0; i < n; i++) out[i] = set.has(v.get(i)) ? hit : miss;
      else for (let i = 0; i < n; i++) out[i] = set.has(x[i]!) ? hit : miss;
    } else for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) out[i] = this.has(v.get(i)) ? hit : miss;
    if (!this.hasNull) return new Vector(D.Boolean, n, out, valid);
    // A null in the list makes every miss unknown.
    const known = new Uint8Array(n);
    for (let i = 0; i < n; i++) known[i] = out[i] === hit && (valid === null || valid[i] === 1) ? 1 : 0;
    return new Vector(D.Boolean, n, out, known);
  }
}

export class Case extends PhysicalExprBase {
  readonly kind = 'case';
  readonly operand: PhysicalExpr | null;
  readonly branches: readonly (readonly [PhysicalExpr, PhysicalExpr])[];
  readonly otherwise: PhysicalExpr | null;
  private lookup: CaseLookup | null | undefined;
  constructor(operand: PhysicalExpr | null, branches: readonly (readonly [PhysicalExpr, PhysicalExpr])[], otherwise: PhysicalExpr | null) {
    super();
    if (branches.length === 0) throw execErr('There must be at least one WHEN clause');
    this.operand = operand; this.branches = branches;
    this.otherwise = otherwise !== null && otherwise.kind === 'literal' && otherwise.value.isNull ? null : otherwise;
  }
  children(): readonly PhysicalExpr[] { return [...(this.operand ? [this.operand] : []), ...this.branches.flat(), ...(this.otherwise ? [this.otherwise] : [])]; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr {
    let i = 0;
    const op = this.operand ? c[i++]! : null, br = this.branches.map(() => [c[i++]!, c[i++]!] as const);
    return new Case(op, br, this.otherwise ? c[i]! : null);
  }
  protected resolve(s: Schema): Field {
    let type: DataType = D.Null;
    for (const [, t] of this.branches) { type = t.typeOf(s); if (type.kind !== 'Null') break; }
    if (type.kind === 'Null' && this.otherwise) type = this.otherwise.typeOf(s);
    const nullable = this.branches.some(([w, t]) => t.nullable(s) && (this.operand !== null || canBeTrue(w, certain(t), s))) || (this.otherwise ? this.otherwise.nullable(s) : true);
    return new Field(this.toString(), type, nullable);
  }
  evaluate(b: RecordBatch): Datum {
    const type = this.typeOf(b.schema), n = b.numRows;
    if (this.operand !== null) {
      if (this.lookup === undefined) this.lookup = CaseLookup.of(this, type);
      const base = this.operand.evaluate(b);
      if (this.lookup !== null) return this.lookup.evaluate(base, n);
      return this.run(b, type, toVector(base, n));
    }
    return this.run(b, type, null);
  }
  private run(b: RecordBatch, type: DataType, base: Vector | null): Datum {
    const n = b.numRows, parts: { rows: Int32Array | null; value: Datum }[] = [];
    // Rows still without a result; null means all of them.
    let rows: Int32Array | null = null, left = b, operand = base, open = n;
    const used = this.columns, rest = (from: RecordBatch): Datum => { const v = this.otherwise!.evaluate(from); return typeEquals(v.type, type) ? v : cast(v, type, { safe: true }); };
    if (operand !== null && operand.nullCount > 0) {
      // A null equals nothing, so no WHEN is evaluated for it.
      if (operand.nullCount === n) return this.otherwise === null ? Scalar.null(type) : rest(b);
      const nulls = maskToIndices(isNullMask(operand, n, false) as Vector), kept = complement(nulls, n);
      if (this.otherwise !== null) parts.push({ rows: nulls, value: rest(pickRows(b, nulls, this.otherwise.columns)) });
      rows = kept;
      left = pickRows(b, kept, used);
      operand = operand.take(kept);
      open = kept.length;
    }
    for (let i = 0; i < this.branches.length && (open > 0 || i === 0); i++) {
      const [w, t] = this.branches[i]!;
      let m = w.evaluate(left);
      if (operand !== null) m = m.type.kind === 'Null' || operand.type.kind === 'Null' ? Scalar.bool(null) : identical(m, operand, open);
      if (m.type.kind !== 'Boolean' && m.type.kind !== 'Null') throw internalErr('WHEN expression did not return a BooleanArray');
      if (m instanceof Scalar) {
        if (m.value !== true) continue;
        parts.push({ rows, value: t.evaluate(left) });
        open = 0;
        break;
      }
      const hit = maskToIndices(m.type.kind === 'Null' ? Vector.nulls(D.Boolean, open) : m);
      if (hit.length === 0) continue;
      if (hit.length === open) { parts.push({ rows, value: t.evaluate(left) }); open = 0; break; }
      parts.push({ rows: rows === null ? hit : through(rows, hit), value: t.evaluate(pickRows(left, hit, t.columns)) });
      if (this.otherwise === null && i === this.branches.length - 1) { open = -1; break; }
      const others = complement(hit, open);
      rows = rows === null ? others : through(rows, others);
      left = pickRows(left, others, used);
      if (operand !== null) operand = operand.take(others);
      open = others.length;
    }
    if (open > 0 && this.otherwise !== null) parts.push({ rows, value: rest(left) });
    return assemble(parts, type, n);
  }
  private text(f: (e: PhysicalExpr) => string): string {
    return `CASE ${this.operand ? `${f(this.operand)} ` : ''}${this.branches.map(([w, t]) => `WHEN ${f(w)} THEN ${f(t)} `).join('')}${this.otherwise ? `ELSE ${f(this.otherwise)} ` : ''}END`;
  }
  toString(): string { return this.text(String); }
  sql(): string { return this.text((e) => e.sql()); }
  protected makeKey(): string { return `case${this.operand ? 'o' : ''}${this.otherwise ? 'e' : ''}(${keysOf(this.children())})`; }
}
function through(rows: Int32Array, pick: Int32Array): Int32Array { const out = new Int32Array(pick.length); for (let i = 0; i < out.length; i++) out[i] = rows[pick[i]!]!; return out; }
function complement(hit: Int32Array, n: number): Int32Array {
  const out = new Int32Array(n - hit.length);
  for (let i = 0, h = 0, k = 0; i < n; i++) if (h < hit.length && hit[h] === i) h++; else out[k++] = i;
  return out;
}
/** Joins the results of several branches back into row order. */
function assemble(parts: readonly { rows: Int32Array | null; value: Datum }[], type: DataType, n: number): Datum {
  if (parts.length === 0) return Scalar.null(type);
  const fit = (d: Datum): Datum => (d.type.kind === 'Null' && type.kind !== 'Null' ? (d instanceof Scalar ? Scalar.null(type) : Vector.nulls(type, d.length)) : d);
  if (parts[0]!.rows === null) return fit(parts[0]!.value);
  const idx = new Int32Array(n).fill(-1), vs: Vector[] = [];
  let at = 0, covered = 0;
  for (const p of parts) {
    const rows = p.rows!, v = fit(p.value);
    if (v instanceof Scalar) { for (let i = 0; i < rows.length; i++) idx[rows[i]!] = at; vs.push(v.toVector(1)); at++; }
    else { for (let i = 0; i < rows.length; i++) idx[rows[i]!] = at + i; vs.push(v); at += v.length; }
    covered += rows.length;
  }
  return concat(vs, type).take(idx, covered < n);
}
/** `CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' …` with constants only: one lookup per row. */
/** Key of a value, where -0.0 is not 0.0. */
const exact = (v: Raw): Raw => (Object.is(v, -0) ? '-0' : v);
class CaseLookup {
  private readonly at: Map<Raw, number>;
  private readonly values: Vector;
  private readonly miss: number;
  constructor(at: Map<Raw, number>, values: Vector, miss: number) { this.at = at; this.values = values; this.miss = miss; }
  static of(c: Case, type: DataType): CaseLookup | null {
    const at = new Map<Raw, number>(), out: Raw[] = [];
    if (storageOf(type) === 'code') return null;
    for (const [w, t] of c.branches) {
      if (w.kind !== 'literal' || t.kind !== 'literal') return null;
      const v = exact(w.value.value);
      if (v !== null && typeof v === 'object') return null;
      if (v !== null && !at.has(v)) at.set(v, out.length);
      out.push(t.value.value);
    }
    if (c.otherwise !== null && (c.otherwise.kind !== 'literal' || !typeEquals(c.otherwise.value.type, type))) return null;
    out.push(c.otherwise === null ? null : (c.otherwise as Literal).value.value);
    return new CaseLookup(at, Vector.from(type, out), out.length - 1);
  }
  evaluate(d: Datum, n: number): Datum {
    const at = this.at, miss = this.miss, find = (v: Raw): number => (v === null ? miss : at.get(exact(v)) ?? miss);
    if (d instanceof Scalar) return Scalar.fromVector(this.values, find(d.value));
    const v = d.codes !== null ? d.dict! : d, m = v.length, per = new Int32Array(m);
    for (let i = 0; i < m; i++) per[i] = find(v.get(i));
    if (d.codes === null) return this.values.take(per);
    const idx = new Int32Array(n), valid = d.validity;
    for (let i = 0; i < n; i++) idx[i] = valid !== null && valid[i] === 0 ? miss : per[d.codes[i]!]!;
    return this.values.take(idx);
  }
}

export class Cast extends PhysicalExprBase {
  readonly kind = 'cast';
  readonly expr: PhysicalExpr;
  /** What to cast to. Only an explicit target sets nullability and metadata, not just the type. */
  readonly target: Field;
  readonly explicit: boolean;
  /** TRY_CAST: values that cannot be converted become null. */
  readonly safe: boolean;
  constructor(expr: PhysicalExpr, target: Field, explicit: boolean, safe: boolean) { super(); this.expr = expr; this.target = target; this.explicit = explicit; this.safe = safe; }
  get to(): DataType { return this.target.type; }
  children(): readonly PhysicalExpr[] { return [this.expr]; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new Cast(c[0]!, this.target, this.explicit, this.safe); }
  protected resolve(s: Schema): Field {
    const f = this.expr.field(s);
    if (this.explicit) return new Field(f.name, this.to, this.safe || this.target.nullable, this.target.metadata);
    let meta = f.metadata;
    if (EXT_NAME in meta || EXT_META in meta) { const m = { ...meta }; delete m[EXT_NAME]; delete m[EXT_META]; meta = m; }
    return new Field(f.name, this.to, this.safe || f.nullable, meta);
  }
  evaluate(b: RecordBatch): Datum {
    const v = this.expr.evaluate(b);
    if (this.safe) return cast(v, this.to, { safe: true });
    try { return cast(v, this.to); } catch (e) {
      let name = '';
      try { name = this.expr.field(b.schema).name; } catch { /* the source is described by its text */ }
      throw withContext(e, `Failed to cast ${name !== '' ? `field '${name}'` : `expression '${this.expr}'`} from ${typeToString(v.type)} to ${typeToString(this.to)}`);
    }
  }
  toString(): string { return this.safe ? `TRY_CAST(${this.expr} AS ${typeToString(this.to)})` : `CAST(${this.expr} AS ${typeToString(this.to)}${this.explicit && this.target.nullable ? ';N' : ''})`; }
  sql(): string { return `${this.safe ? 'TRY_CAST' : 'CAST'}(${this.expr.sql()} AS ${typeToString(this.to)})`; }
  protected makeKey(): string { return `cast${this.safe ? 't' : ''}${this.explicit ? 'x' : ''}${fieldKey(this.target)}(${this.expr.key})`; }
}
export const EXT_NAME = 'ARROW:extension:name', EXT_META = 'ARROW:extension:metadata';
export function withContext(e: unknown, text: string): unknown { return e instanceof Error && 'context' in e && typeof e.context === 'function' ? (e.context as (t: string) => Error)(text) : e; }
/** Casts to the type, nullability and metadata of `target`, or does nothing when it asks for nothing new. */
export function castExpr(e: PhysicalExpr, s: Schema, target: Field, safe = false): PhysicalExpr {
  const from = e.typeOf(s), to = target.type, typeOnly = target.name === '' && target.nullable && Object.keys(target.metadata).length === 0;
  if (typeEquals(from, to) && typeOnly && !(EXT_NAME in e.field(s).metadata)) return e;
  if (!(castsStructs(from, to) ? nestedCastProblem('', from, to) === null : canCast(from, to))) throw notImpl(`Unsupported ${safe ? 'TRY_CAST' : 'CAST'} from ${typeToString(from)} to ${typeToString(to)}`);
  return new Cast(e, target, !typeOnly, safe);
}
export const castTo = (e: PhysicalExpr, s: Schema, t: DataType): PhysicalExpr => castExpr(e, s, new Field('', t, true));

export class ScalarCall extends PhysicalExprBase {
  readonly kind = 'call';
  readonly func: ScalarFunction;
  readonly args: readonly PhysicalExpr[];
  readonly returnField: Field;
  readonly session: FunctionSession;
  private argFields: readonly Field[] | null = null;
  private forSchema: Schema | null = null;
  constructor(func: ScalarFunction, args: readonly PhysicalExpr[], returnField: Field, session: FunctionSession) { super(); this.func = func; this.args = args; this.returnField = returnField; this.session = session; }
  static of(func: ScalarFunction, args: readonly PhysicalExpr[], s: Schema, session: FunctionSession): ScalarCall {
    const fields = args.map((a) => a.field(s)), ra = { fields, types: fields.map((f) => f.type), scalars: args.map((a) => (a.kind === 'literal' ? a.value : null)) };
    verifyArguments(func, fields);
    return new ScalarCall(func, args, func.returnField ? func.returnField(ra) : new Field(func.name, func.returnType(ra), true), session);
  }
  get name(): string { return this.func.name; }
  children(): readonly PhysicalExpr[] { return this.args; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new ScalarCall(this.func, c, this.returnField, this.session); }
  protected resolve(): Field { return this.returnField; }
  private prepare(b: RecordBatch): { args: Datum[]; ctx: CallContext } {
    if (this.forSchema !== b.schema) { this.argFields = this.args.map((a) => a.field(b.schema)); this.forSchema = b.schema; }
    return { args: this.args.map((a) => a.evaluate(b)), ctx: { n: b.numRows, returnField: this.returnField, returnType: this.returnField.type, argFields: this.argFields!, session: this.session } };
  }
  evaluate(b: RecordBatch): Datum { const { args, ctx } = this.prepare(b); return checkRows(this.func.invoke(args, ctx), args, ctx.n, `UDF ${this.name}`); }
  async evaluateAsync(b: RecordBatch, signal: AbortSignal): Promise<Datum> { const { args, ctx } = this.prepare(b); return checkRows(await unlessAborted(this.func.invokeAsync!(args, { ...ctx, signal }), signal), args, ctx.n, `UDF ${this.name}`); }
  toString(): string { return `${this.name}(${this.args.join(', ')})`; }
  sql(): string { return `${this.name}(${this.args.map((a) => a.sql()).join(', ')})`; }
  protected makeKey(): string { return `f${objectId(this.func)}${fieldKey(this.returnField)}(${keysOf(this.args)})`; }
}
function checkRows(out: Datum, args: readonly unknown[], n: number, who: string): Datum {
  if (out instanceof Scalar || out.length === n) return out;
  if (out.length === 1 && args.length > 0 && args.every((a) => a instanceof Scalar)) return Scalar.fromVector(out, 0);
  throw internalErr(`${who} returned a different number of rows than expected. Expected: ${n}, Got: ${out.length}`);
}

export class HigherOrderCall extends PhysicalExprBase {
  readonly kind = 'higherOrder';
  readonly func: HigherOrderFunction;
  readonly args: readonly PhysicalExpr[];
  readonly returnField: Field;
  readonly session: FunctionSession;
  constructor(func: HigherOrderFunction, args: readonly PhysicalExpr[], returnField: Field, session: FunctionSession) { super(); this.func = func; this.args = args; this.returnField = returnField; this.session = session; }
  /** `lambdaSchema` holds the input columns followed by the lambda's parameters, one per lambda argument. */
  static of(func: HigherOrderFunction, args: readonly PhysicalExpr[], s: Schema, session: FunctionSession): HigherOrderCall {
    const fields = args.map((a): FieldOrLambda => (a.kind === 'lambda' ? { lambda: a.body.field(a.schema(s)) } : { field: a.field(s) }));
    return new HigherOrderCall(func, args, func.returnField(fields, args.map((a) => (a.kind === 'literal' ? a.value : null))), session);
  }
  get name(): string { return this.func.name; }
  children(): readonly PhysicalExpr[] { return this.args; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new HigherOrderCall(this.func, c, this.returnField, this.session); }
  protected resolve(): Field { return this.returnField; }
  evaluate(b: RecordBatch): Datum {
    const n = b.numRows, args = this.args.map((a): Datum | LambdaArg => (a.kind === 'lambda' ? a.bind(b) : a.evaluate(b)));
    const argFields = this.args.map((a) => (a.kind === 'lambda' ? a.body.field(a.schema(b.schema)) : a.field(b.schema)));
    return checkRows(this.func.invoke(args, { n, returnField: this.returnField, returnType: this.returnField.type, argFields, session: this.session }), args, n, `higher-order function ${this.name}`);
  }
  toString(): string { return `${this.name}(${this.args.join(', ')})`; }
  sql(): string { return `${this.name}(${this.args.map((a) => a.sql()).join(', ')})`; }
  protected makeKey(): string { return `h${objectId(this.func)}(${keysOf(this.args)})`; }
}
interface Places { readonly body: PhysicalExpr; readonly captured: readonly number[] }
export class Lambda extends PhysicalExprBase {
  readonly kind = 'lambda';
  /** The parameters, as columns that follow the input's. */
  readonly params: readonly Field[];
  readonly body: PhysicalExpr;
  private from: Schema | null = null;
  private inner: Schema | null = null;
  private own: Places | null = null;
  constructor(params: readonly Field[], body: PhysicalExpr) {
    super(); this.params = params; this.body = body;
    if (new Set(params.map((p) => p.name)).size !== params.length) throw planErr(`lambda params must be unique, got (${params.map((p) => p.name).join(', ')})`);
  }
  /** Columns the body sees. */
  schema(outer: Schema): Schema {
    if (this.from !== outer) { this.inner = new Schema([...outer.fields, ...this.params], outer.metadata); this.from = outer; }
    return this.inner!;
  }
  bind(b: RecordBatch): LambdaArg {
    const { params } = this, { body, captured } = (this.own ??= this.ownPlaces()), schema = new Schema([...params, ...captured.map((i) => b.schema.fields[i]!)]);
    return {
      lambda: true, paramCount: params.length,
      evaluate: (cols, n, rows) => body.evaluate(new RecordBatch(schema, [...cols.slice(0, params.length), ...captured.map((i) => b.columns[i]!.take(rows))], n)),
    };
  }
  /**
   * The body over columns of its own: the parameters, then what it uses of the outside. Rules may move the call to an
   * input with more or fewer columns, which does not renumber the parameters. They are known by name.
   */
  private ownPlaces(): Places {
    const { params } = this, captured: number[] = [];
    const outer = (i: number): number => { const at = captured.indexOf(i); return params.length + (at < 0 ? captured.push(i) - 1 : at); };
    const place = (e: PhysicalExpr, inner: readonly string[]): PhysicalExpr => {
      if (e.kind === 'column') return new Column(e.name, outer(e.index));
      if (e.kind === 'lambdaVar') {
        if (inner.includes(e.name)) return e;
        const own = params.findIndex((p) => p.name === e.name);
        return new LambdaVariable(own < 0 ? outer(e.index) : own, e.variable);
      }
      const below = e.kind === 'lambda' ? [...inner, ...e.params.map((p) => p.name)] : inner, was = e.children(), now = was.map((c) => place(c, below));
      return now.every((c, i) => c === was[i]) ? e : e.withChildren(now);
    };
    return { body: place(this.body, []), captured };
  }
  children(): readonly PhysicalExpr[] { return [this.body]; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new Lambda(this.params, c[0]!); }
  evaluate(): Datum { throw internalErr('Lambda::evaluate() should not be called'); }
  protected resolve(s: Schema): Field { return this.body.field(this.schema(s)); }
  toString(): string { return `(${this.params.map((p) => p.name).join(', ')}) -> ${this.body}`; }
  sql(): string { return `(${this.params.map((p) => p.name).join(', ')}) -> ${this.body.sql()}`; }
  protected makeKey(): string { return `lam${this.params.map((p) => lit(p.name)).join('')}(${this.body.key})`; }
}
export class LambdaVariable extends PhysicalExprBase {
  readonly kind = 'lambdaVar';
  readonly index: number;
  readonly variable: Field;
  constructor(index: number, variable: Field) { super(); this.index = index; this.variable = variable; }
  get name(): string { return this.variable.name; }
  children(): readonly PhysicalExpr[] { return NONE; }
  withChildren(): PhysicalExpr { return this; }
  evaluate(b: RecordBatch): Datum { return b.columns[this.index]!; }
  protected resolve(): Field { return this.variable; }
  toString(): string { return `${this.name}@${this.index}`; }
  sql(): string { return this.toString(); }
  protected makeKey(): string { return `lv${this.index}${fieldKey(this.variable)}`; }
}

/** Results of a query's scalar subqueries, filled in before the main plan runs. */
export class SubqueryResults {
  private readonly values: (Scalar | undefined)[] = [];
  get(i: number): Scalar | undefined { return this.values[i]; }
  set(i: number, v: Scalar): void { this.values[i] = v; }
  clear(): void { this.values.length = 0; }
}
export class SubqueryValue extends PhysicalExprBase {
  readonly kind = 'subquery';
  readonly index: number;
  readonly output: Field;
  readonly results: SubqueryResults;
  constructor(index: number, output: Field, results: SubqueryResults) { super(); this.index = index; this.output = output; this.results = results; }
  children(): readonly PhysicalExpr[] { return NONE; }
  withChildren(): PhysicalExpr { return this; }
  evaluate(): Datum {
    const v = this.results.get(this.index);
    if (v === undefined) throw internalErr('ScalarSubqueryExpr evaluated before the subquery was executed');
    return v;
  }
  protected resolve(): Field { return this.output; }
  toString(): string { const v = this.results.get(this.index); return `scalar_subquery(${v === undefined ? '<pending>' : scalarText(v)})`; }
  sql(): string { return '(scalar subquery)'; }
  protected makeKey(): string { return `sq${objectId(this.results)}.${this.index}`; }
}

interface FilterCell { generation: number; expr: PhysicalExpr; complete: boolean; waiting: (() => void)[] }
/**
 * A filter that gets better while the query runs: a hash join fills in the range of its keys, a top-k sort the worst row
 * it still keeps. Copies made with other children share the state.
 */
export class DynamicFilter extends PhysicalExprBase {
  readonly kind = 'dynamic';
  private readonly inputs: readonly PhysicalExpr[];
  private readonly mapped: readonly PhysicalExpr[] | null;
  private readonly cell: FilterCell;
  private seen = -1;
  private current_: PhysicalExpr;
  constructor(inputs: readonly PhysicalExpr[], expr: PhysicalExpr = TRUE, mapped: readonly PhysicalExpr[] | null = null, cell: FilterCell = { generation: 1, expr, complete: false, waiting: [] }) { super(); this.inputs = inputs; this.mapped = mapped; this.cell = cell; this.current_ = expr; }
  children(): readonly PhysicalExpr[] { return this.mapped ?? this.inputs; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new DynamicFilter(this.inputs, this.cell.expr, c, this.cell); }
  private remap(e: PhysicalExpr): PhysicalExpr {
    const to = this.mapped;
    if (to === null) return e;
    const at = new Map(this.inputs.map((x, i) => [x.key, to[i]!]));
    return mapUp(e, (x) => at.get(x.key) ?? x);
  }
  get generation(): number { return this.cell.generation; }
  get isComplete(): boolean { return this.cell.complete; }
  /** The filter as it is now. */
  get current(): PhysicalExpr {
    if (this.seen !== this.cell.generation) { this.current_ = this.remap(this.cell.expr); this.seen = this.cell.generation; }
    return this.current_;
  }
  update(e: PhysicalExpr): void { this.cell.expr = e; this.cell.generation++; }
  markComplete(): void { this.cell.complete = true; for (const f of this.cell.waiting.splice(0)) f(); }
  reset(): void { this.cell.expr = TRUE; this.cell.generation++; this.cell.complete = false; }
  waitComplete(): Promise<void> { return this.cell.complete ? Promise.resolve() : new Promise((r) => this.cell.waiting.push(r)); }
  sharesStateWith(o: DynamicFilter): boolean { return this.cell === o.cell; }
  evaluate(b: RecordBatch): Datum { return this.current.evaluate(b); }
  protected resolve(s: Schema): Field { return this.current.field(s); }
  toString(): string { return `DynamicFilter [ ${this.cell.generation === 1 ? 'empty' : this.current} ]`; }
  sql(): string { return `DynamicFilter [ ${this.cell.generation === 1 ? 'empty' : this.current.sql()} ]`; }
  protected makeKey(): string { return `dyn${objectId(this.cell)}(${keysOf(this.children())})`; }
}
/** Keys gathered by a hash join. */
export interface KeySet {
  /** For each row whether its key is there, as booleans without nulls. */
  contains(keys: readonly Vector[], n: number): Vector;
}
/** Whether a row's key is among those of a join's build side. */
export class HashLookup extends PhysicalExprBase {
  readonly kind = 'hashLookup';
  readonly keys: readonly PhysicalExpr[];
  readonly set: KeySet;
  /** Where the keys lie, if there is one integer key. */
  readonly bitmap: KeyRangeBitmap | null;
  constructor(keys: readonly PhysicalExpr[], set: KeySet, bitmap: KeyRangeBitmap | null = null) { super(); this.keys = keys; this.set = set; this.bitmap = bitmap; }
  children(): readonly PhysicalExpr[] { return this.keys; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new HashLookup(c, this.set, this.bitmap); }
  evaluate(b: RecordBatch): Datum { return this.set.contains(this.keys.map((k) => k.column(b)), b.numRows); }
  protected resolve(): Field { return bool(this, false); }
  toString(): string { return 'hash_lookup'; }
  sql(): string { return 'hash_lookup'; }
  protected makeKey(): string { return `lookup${objectId(this.set)}(${keysOf(this.keys)})`; }
}
/** The number of the partition that a row belongs to, by its key. */
export class KeyRoute extends PhysicalExprBase {
  readonly kind = 'keyRoute';
  readonly keys: readonly PhysicalExpr[];
  readonly route: (keys: readonly Vector[], n: number) => Int32Array;
  readonly text: string;
  constructor(keys: readonly PhysicalExpr[], route: (keys: readonly Vector[], n: number) => Int32Array, text: string) { super(); this.keys = keys; this.route = route; this.text = text; }
  children(): readonly PhysicalExpr[] { return this.keys; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new KeyRoute(c, this.route, this.text); }
  evaluate(b: RecordBatch): Datum { return new Vector(D.UInt64, b.numRows, Float64Array.from(this.route(this.keys.map((k) => k.column(b)), b.numRows))); }
  protected resolve(): Field { return new Field(this.text, D.UInt64, false); }
  toString(): string { return this.text; }
  sql(): string { return this.text; }
  protected makeKey(): string { return `route${objectId(this.route)}(${keysOf(this.keys)})`; }
}
export class NoOp extends PhysicalExprBase {
  readonly kind = 'noop';
  children(): readonly PhysicalExpr[] { return NONE; }
  withChildren(): PhysicalExpr { return this; }
  evaluate(): Datum { throw planErr('NoOp::evaluate() should not be called'); }
  protected resolve(): Field { return new Field('NoOp', D.Null, true); }
  toString(): string { return 'NoOp'; }
  sql(): string { return 'NoOp'; }
  protected makeKey(): string { return 'noop'; }
}
/** Stands for something a projection dropped. Never equal to anything, itself included. */
export class UnknownColumn extends PhysicalExprBase {
  readonly kind = 'unknown';
  readonly name: string;
  constructor(name: string) { super(); this.name = name; }
  override equals(): boolean { return false; }
  children(): readonly PhysicalExpr[] { return NONE; }
  withChildren(): PhysicalExpr { return this; }
  evaluate(): Datum { throw internalErr('UnKnownColumn::evaluate() should not be called'); }
  protected resolve(): Field { return new Field(this.name, D.Null, true); }
  toString(): string { return this.name; }
  sql(): string { return this.name; }
  protected makeKey(): string { return `u${objectId(this)}`; }
}
/** A call that must be awaited. An `AsyncFuncExec` below computes it into a column. */
export class AsyncCall extends PhysicalExprBase {
  readonly kind = 'async';
  readonly name: string;
  readonly call: ScalarCall;
  constructor(name: string, call: ScalarCall) { super(); this.name = name; this.call = call; }
  children(): readonly PhysicalExpr[] { return [this.call]; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return new AsyncCall(this.name, c[0] as ScalarCall); }
  evaluate(): Datum { throw internalErr('Can not evaluate async function'); }
  protected resolve(): Field { return this.call.returnField; }
  toString(): string { return `async_expr(name=${this.name}, expr=${this.call})`; }
  sql(): string { return this.toString(); }
  protected makeKey(): string { return `async${lit(this.name)}(${this.call.key})`; }
}

// ---- tree functions ----
export function mapChildren(e: PhysicalExpr, f: (e: PhysicalExpr) => PhysicalExpr): PhysicalExpr {
  const c = e.children();
  if (c.length === 0) return e;
  let changed = false;
  const n = c.map((x) => { const y = f(x); if (y !== x) changed = true; return y; });
  return changed ? e.withChildren(n) : e;
}
export const mapUp = (e: PhysicalExpr, f: (e: PhysicalExpr) => PhysicalExpr): PhysicalExpr => f(mapChildren(e, (c) => mapUp(c, f)));
/** Top-down rewrite. Children of a replaced node are not visited. */
export function mapDown(e: PhysicalExpr, f: (e: PhysicalExpr) => PhysicalExpr | null): PhysicalExpr { const r = f(e); return r !== null && r !== e ? r : mapChildren(e, (c) => mapDown(c, f)); }
/** Visits a tree top-down; returning false skips a node's children. */
export function walk(e: PhysicalExpr, f: (e: PhysicalExpr) => boolean | void): void { if (f(e) === false) return; for (const c of e.children()) walk(c, f); }
export function some(e: PhysicalExpr, f: (e: PhysicalExpr) => boolean): boolean { return f(e) || e.children().some((c) => some(c, f)); }
export function columnsOf(e: PhysicalExpr): Column[] {
  const seen = new Map<string, Column>();
  walk(e, (x) => { if (x.kind === 'column' && !seen.has(x.key)) seen.set(x.key, x); });
  return [...seen.values()];
}
/** Moves every column to another position; `to` maps old to new. */
export const reindex = (e: PhysicalExpr, to: (i: number) => number): PhysicalExpr => mapUp(e, (x) => { if (x.kind !== 'column') return x; const i = to(x.index); return i === x.index ? x : new Column(x.name, i); });
export const isVolatileNode = (e: PhysicalExpr): boolean => (e.kind === 'call' && e.func.signature.volatility === 'volatile') || (e.kind === 'higherOrder' && e.func.volatility === 'volatile');
export const isVolatile = (e: PhysicalExpr): boolean => some(e, isVolatileNode);
/** Where an expression is best computed: `leaf` ones as close to the data as possible. */
export function placementOf(e: PhysicalExpr): Placement { return e.kind === 'column' || e.kind === 'literal' ? e.kind : e.kind === 'call' ? (e.func.placement?.(e.args.map(placementOf)) ?? 'keep') : 'keep'; }
export const isTrue = (e: PhysicalExpr): boolean => e.kind === 'literal' && e.value.value === true;

// ---- which truth values a predicate can take, given that one expression is null ----
const certain = (e: PhysicalExpr): PhysicalExpr => (e.kind === 'not' || e.kind === 'negative' || (e.kind === 'cast' && !e.safe) ? certain(e.children()[0]!) : e);
const T = 1, F = 2, N = 4;
function canBeTrue(w: PhysicalExpr, nul: PhysicalExpr, s: Schema): boolean { return (truth(w, nul, s) & T) !== 0; }
function truth(e: PhysicalExpr, nul: PhysicalExpr, s: Schema): number {
  const flip = (b: number): number => (b & T ? F : 0) | (b & F ? T : 0) | (b & N), is = (b: number, bit: number): number => ((b & bit) !== 0 ? T : 0) | ((b & ~bit) !== 0 ? F : 0);
  if (e.equals(nul)) return N;
  switch (e.kind) {
    case 'literal': return e.value.isNull ? N : e.value.value === true ? T : e.value.value === false ? F : T | F;
    case 'not': return flip(truth(e.expr, nul, s));
    case 'isNull': { const b = nullity(e.expr, nul, s); return e.negated ? flip(b) : b; }
    case 'binary': {
      if (e.op === 'AND' || e.op === 'OR') {
        const l = truth(e.left, nul, s), r = truth(e.right, nul, s), strong = e.op === 'AND' ? F : T, weak = e.op === 'AND' ? T : F;
        return ((l | r) & strong) | (l & r & weak) | ((l & N && r & (N | weak)) || (r & N && l & (N | weak)) ? N : 0);
      }
      if ((e.op === 'IS DISTINCT FROM' || e.op === 'IS NOT DISTINCT FROM') && e.right.kind === 'literal' && e.left.typeOf(s).kind === 'Boolean') {
        const v = e.right.value, b = is(truth(e.left, nul, s), v.isNull ? N : v.value === true ? T : F);
        return e.op === 'IS DISTINCT FROM' ? flip(b) : b;
      }
    }
  }
  const n = nullity(e, nul, s);
  return n === T ? N : n === F ? T | F : T | F | N;
}
/** T when the expression is certainly null, F when it certainly is not. */
function nullity(e: PhysicalExpr, nul: PhysicalExpr, s: Schema): number {
  if (e.kind === 'literal') return e.value.isNull ? T : F;
  if (!e.nullable(s)) return F;
  if (e.equals(nul)) return T;
  const strict = e.kind === 'like' || e.kind === 'not' || e.kind === 'negative' || (e.kind === 'cast' && !e.safe) || (e.kind === 'binary' && e.op !== 'AND' && e.op !== 'OR');
  if (!strict) return T | F;
  let out = F;
  for (const c of e.children()) { const b = nullity(c, nul, s); if (!(b & F)) return T; if (b & T) out = T | F; }
  return out;
}

/** An ORDER BY key over positions. */
export class PhysicalSortKey {
  readonly expr: PhysicalExpr;
  readonly descending: boolean;
  readonly nullsFirst: boolean;
  constructor(expr: PhysicalExpr, descending = false, nullsFirst = descending) { this.expr = expr; this.descending = descending; this.nullsFirst = nullsFirst; }
  get key(): string { return `${this.expr.key}${this.descending ? 'd' : 'a'}${this.nullsFirst ? 'f' : 'l'}`; }
  equals(o: PhysicalSortKey): boolean { return this === o || this.key === o.key; }
  withExpr(e: PhysicalExpr): PhysicalSortKey { return e === this.expr ? this : new PhysicalSortKey(e, this.descending, this.nullsFirst); }
  reversed(): PhysicalSortKey { return new PhysicalSortKey(this.expr, !this.descending, !this.nullsFirst); }
  private get order(): string { return `${this.descending ? 'DESC' : 'ASC'}${this.nullsFirst ? '' : ' NULLS LAST'}`; }
  toString(): string { return `${this.expr} ${this.order}`; }
  sql(): string { return `${this.expr.sql()} ${this.order}`; }
}
export { metaEquals, isList, typeEquivalent, type CallContext };
