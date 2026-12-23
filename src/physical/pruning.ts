// Ported from Apache DataFusion's pruning crate (Apache-2.0).
/* Decides from statistics alone which files, row groups or pages cannot hold a row that passes a predicate. */
import { RecordBatch } from '../arrow/batch.ts';
import { cast } from '../arrow/cast.ts';
import { cmpRaw } from '../arrow/compare.ts';
import type { Operator } from '../arrow/coercion.ts';
import { DataType as D, type DataType, Field, Schema, isBinary, isDecimal, isInteger, isString, typeToString, valueType } from '../arrow/datatype.ts';
import { type Datum, type Raw, Scalar, Vector } from '../arrow/vector.ts';
import { tryCastLiteral } from '../logical/cast-preimage.ts';
import { objectId } from '../logical/expr.ts';
import { DataFusionError, internalErr, planErr } from '../util/errors.ts';
import { Binary, type Case, Cast, Column, type DynamicFilter, FALSE, type HashLookup, type InList, IsNull, Like, Literal, Negative, Not, type PhysicalExpr, PhysicalExprBase, TRUE, columnsOf, isTrue, mapUp, some, walk, widens } from './expr.ts';
import { type Guarantee, guaranteesOf } from './guarantee.ts';
import type { KeyRangeBitmap } from './key-range.ts';
import type { Metric } from './metrics.ts';
import { simplifyExpr, swapComparison } from './simplify.ts';
import type { ColumnStatistics, Precision, Statistics } from './statistics.ts';

/** Statistics of several containers, such as files or row groups. Each column has one entry per container, null where it is unknown. */
export interface PruningStats {
  readonly count: number;
  min(column: string): Vector | null;
  max(column: string): Vector | null;
  nullCounts(column: string): Vector | null;
  rowCounts(): Vector | null;
  /** Per container: whether the column holds only some of the values (true), none of them (false) or cannot tell (null). */
  contained?(column: string, values: readonly Scalar[]): readonly (boolean | null)[] | null;
}
type StatKind = 'min' | 'max' | 'null_count' | 'row_count';
interface StatColumn { readonly column: Column; readonly kind: StatKind; readonly field: Field }
/** The columns of the table of statistics that a pruning expression reads. */
class StatColumns {
  readonly list: StatColumn[] = [];
  /** `e`, an expression over `c`, over one statistic of `c` instead. */
  over(c: Column, e: PhysicalExpr, type: DataType, kind: StatKind): PhysicalExpr {
    let i = this.list.findIndex((x) => x.kind === kind && (kind === 'row_count' || x.column.equals(c)));
    const name = kind === 'row_count' ? kind : `${c.name}_${kind}`;
    if (i < 0) i = this.list.push({ column: c, kind, field: new Field(name, type) }) - 1;
    const stat = new Column(name, i);
    return mapUp(e, (x) => (x.kind === 'column' && x.equals(c) ? stat : x));
  }
  count(c: Column, kind: 'null_count' | 'row_count'): PhysicalExpr { return this.over(c, c, D.UInt64, kind); }
  hasNulls(c: Column): PhysicalExpr { return new Binary(this.count(c, 'null_count'), '>', new Literal(Scalar.uint64(0))); }
  hasValues(c: Column): PhysicalExpr { return new Binary(this.count(c, 'null_count'), '!=', this.count(c, 'row_count')); }
  schema(): Schema { return new Schema(this.list.map((x) => x.field)); }
}
export const MAX_IN_LIST = 20;

/** A predicate turned into one over minimums, maximums and counts. It is false only for containers where no row can pass. */
export class PruningPredicate {
  /** The predicate it was built from, with dynamic filters as they were then. */
  readonly source: PhysicalExpr;
  readonly expr: PhysicalExpr;
  readonly guarantees: readonly Guarantee[];
  /** Whether pruning by the negated predicate proves that every row of a container passes. */
  readonly canProveFullMatch: boolean;
  private readonly stats: readonly StatColumn[];
  private readonly schema: Schema;
  constructor(predicate: PhysicalExpr, schema: Schema, maxInList = MAX_IN_LIST) {
    const now = mapUp(predicate, (e) => (e.kind === 'dynamic' ? e.current : e));
    this.source = now === predicate ? predicate : simplifyExpr(now, schema);
    const rewrite = new Rewriter(schema, maxInList), expr = rewrite.build(this.source);
    this.stats = rewrite.stats.list; this.schema = rewrite.stats.schema();
    this.expr = simplifyExpr(expr, this.schema);
    this.guarantees = guaranteesOf(this.source);
    this.canProveFullMatch = !rewrite.filterOnly;
  }
  /** Null when the predicate cannot rule anything out. Failures only count in `errors`. */
  static build(predicate: PhysicalExpr, schema: Schema, errors: Metric | null = null, maxInList = MAX_IN_LIST): PruningPredicate | null {
    try {
      const p = new PruningPredicate(predicate, schema, maxInList);
      return p.alwaysTrue ? null : p;
    } catch (e) { if (!(e instanceof DataFusionError)) throw e; errors?.add(1); return null; }
  }
  get alwaysTrue(): boolean { return isTrue(this.expr) && this.guarantees.length === 0; }
  /** The only column whose statistics are read, if there is just one. */
  get singleColumn(): Column | null { const c = this.stats[0]?.column; return c !== undefined && this.stats.every((s) => s.column.equals(c)) ? c : null; }
  /** Columns that must hold certain constants, once each. */
  get literalColumns(): string[] { return [...new Set(this.guarantees.map((g) => g.column))]; }
  /** Per container: whether it may hold rows that pass. */
  prune(s: PruningStats): boolean[] {
    const keep = new Array<boolean>(s.count).fill(true);
    for (const g of this.guarantees) {
      const c = s.contained?.(g.column, g.values) ?? null;
      if (c === null) continue;
      for (let i = 0; i < keep.length; i++) if (c[i] === g.negated) keep[i] = false;
      if (!keep.includes(true)) return keep;
    }
    const v = this.expr.evaluate(this.batchOf(s));
    if (v instanceof Scalar) return v.value === false ? keep.fill(false) : keep;
    for (let i = 0; i < keep.length; i++) if (v.get(i) === false) keep[i] = false;
    return keep;
  }
  private batchOf(s: PruningStats): RecordBatch {
    const columns = this.stats.map(({ column: { name }, kind, field: { type } }) => {
      const v = kind === 'min' ? s.min(name) : kind === 'max' ? s.max(name) : kind === 'null_count' ? s.nullCounts(name) : s.rowCounts();
      if (v === null) return Vector.nulls(type, s.count);
      if (v.length !== s.count) throw internalErr(`mismatched statistics length. Expected ${s.count}, got ${v.length}`);
      return cast(v, type) as Vector;
    });
    return new RecordBatch(this.schema, columns, s.count);
  }
}

const COMPARE: ReadonlySet<Operator> = new Set<Operator>(['=', '!=', '<', '<=', '>', '>=', 'IS DISTINCT FROM', 'IS NOT DISTINCT FROM', '~~', '!~~']);
const SYMMETRIC: ReadonlySet<Operator> = new Set<Operator>(['=', '!=', 'IS DISTINCT FROM', 'IS NOT DISTINCT FROM']);
const isFalse = (e: PhysicalExpr): boolean => e.kind === 'literal' && e.value.value === false;
const and = (a: PhysicalExpr, b: PhysicalExpr): PhysicalExpr => new Binary(a, 'AND', b);
const or = (a: PhysicalExpr, b: PhysicalExpr): PhysicalExpr => new Binary(a, 'OR', b);
/** A comparison with everything that depends on rows on the left. */
interface Comparison { readonly column: Column; readonly type: DataType; readonly expr: PhysicalExpr; readonly op: Operator; readonly value: PhysicalExpr }

/** Turns a predicate over rows into one over statistics. Parts that say nothing about them become true. */
class Rewriter {
  readonly stats = new StatColumns();
  /** Set when a part became false because it is never true, although it may be null. */
  filterOnly = false;
  private readonly schema: Schema;
  private readonly maxInList: number;
  constructor(schema: Schema, maxInList: number) { this.schema = schema; this.maxInList = maxInList; }
  build(e: PhysicalExpr): PhysicalExpr {
    if (isFalse(e)) return e;
    switch (e.kind) {
      case 'isNull': return this.nullCheck(e.expr, e.negated);
      case 'column': return this.truth(e, false);
      case 'not': return e.expr.kind === 'column' ? this.truth(e.expr, true) : TRUE;
      case 'inList': return this.inList(e);
      case 'hashLookup': return this.lookup(e);
      case 'case': return this.branches(e);
      case 'like': return e.ignoreCase ? TRUE : this.compare(e.expr, e.negated ? '!~~' : '~~', e.pattern);
      case 'binary': return e.op === 'AND' || e.op === 'OR' ? this.combine(this.build(e.left), e.op, this.build(e.right)) : this.compare(e.left, e.op, e.right);
      default: return TRUE;
    }
  }
  private combine(l: PhysicalExpr, op: 'AND' | 'OR', r: PhysicalExpr): PhysicalExpr {
    const [wins, drops] = op === 'AND' ? [isFalse, isTrue] : [isTrue, isFalse];
    if (wins(l) || wins(r)) return op === 'AND' ? FALSE : TRUE;
    return drops(l) ? r : drops(r) ? l : new Binary(l, op, r);
  }
  private nullCheck(e: PhysicalExpr, negated: boolean): PhysicalExpr {
    if (e.kind !== 'column' || this.schema.indexOf(e.name) < 0) return TRUE;
    if (!negated) return this.stats.hasNulls(e);
    const rows = this.stats.count(e, 'row_count');
    return new Binary(this.stats.count(e, 'null_count'), '!=', rows);
  }
  /** A boolean column by itself. */
  private truth(c: Column, negated: boolean): PhysicalExpr {
    if (this.schema.field(c.name)?.type.kind !== 'Boolean') return TRUE;
    const min = this.stats.over(c, c, D.Boolean, 'min'), max = this.stats.over(c, c, D.Boolean, 'max');
    return negated ? new Not(and(min, max)) : or(min, max);
  }
  private branches(e: Case): PhysicalExpr {
    if (e.otherwise === null || e.typeOf(this.schema).kind !== 'Boolean') return TRUE;
    return [...e.branches.map((b) => b[1]), e.otherwise].map((b) => this.build(b)).reduce(or);
  }
  private inList(e: InList): PhysicalExpr {
    if (e.list.length === 0 || e.list.length > this.maxInList) return TRUE;
    if (e.list.length > MAX_IN_LIST) { const set = this.setRange(e); if (set !== null) return set; }
    return this.build(e.list.map((v): PhysicalExpr => new Binary(e.expr, e.negated ? '!=' : '=', v)).reduce(e.negated ? and : or));
  }
  /** A long list as a single test of whether a value lies between the bounds. */
  private setRange(e: InList): PhysicalExpr | null {
    const c = e.expr;
    if (c.kind !== 'column') return null;
    const field = this.schema.fields[c.index];
    if (field === undefined || field.name !== c.name) return null;
    const type = valueType(field.type), values: Raw[] = [];
    if (!isString(type) && !isOrderedScalar(type)) return null;
    let hasNull = false;
    for (const x of e.list) {
      if (x.kind !== 'literal') return null;
      if (x.value.isNull) hasNull = true;
      else if (!holds(type, valueType(x.value.type))) return null;
      else values.push(x.value.value);
    }
    if (hasNull) this.filterOnly = true;
    if (hasNull && (e.negated || values.length === 0)) return FALSE;
    const [min, max, some] = this.bounds(c, c, field.type);
    return and(some, new SetBounds(min, max, e.negated, type, values).expr);
  }
  /** The keys of a hash join, if it knows where they lie. */
  private lookup(e: HashLookup): PhysicalExpr {
    const [x] = e.keys, c = x?.kind === 'cast' ? x.expr : x;
    if (e.bitmap === null || e.keys.length !== 1 || c?.kind !== 'column') return TRUE;
    const field = this.schema.fields[c.index];
    if (field === undefined || field.name !== c.name || (x!.kind === 'cast' && !widens(field.type, x!.to))) return TRUE;
    const [min, max, some] = this.bounds(c, x!, field.type);
    return and(some, new KeysBetween(min, max, e.bitmap).expr);
  }
  private bounds(c: Column, e: PhysicalExpr, type: DataType): [PhysicalExpr, PhysicalExpr, PhysicalExpr] { return [this.stats.over(c, e, type, 'min'), this.stats.over(c, e, type, 'max'), this.nullCheck(c, true)]; }
  private compare(left: PhysicalExpr, op: Operator, right: PhysicalExpr): PhysicalExpr {
    try { return this.overStats(this.normalize(left, op, right)); } catch (e) {
      if (!(e instanceof DataFusionError)) throw e;
      return TRUE;
    }
  }
  private normalize(left: PhysicalExpr, op: Operator, right: PhysicalExpr): Comparison {
    const l = columnsOf(left), r = columnsOf(right);
    if (l.length + r.length !== 1) throw planErr(l.length + r.length === 0 ? 'Pruning literal expressions is not supported, please call PhysicalExprSimplifier first' : 'Expression not supported for pruning');
    const column = (l[0] ?? r[0])!, [expr, o, value] = this.isolate(l.length === 1 ? left : right, l.length === 1 ? op : swap(op), l.length === 1 ? right : left);
    const field = this.schema.field(column.name);
    if (field === null || field === undefined) throw planErr('Field not found in schema');
    return { column, type: field.type, expr, op: o, value };
  }
  /** Moves a sign and NOT to the constant's side. What stays on the column must keep the order of the values. */
  private isolate(e: PhysicalExpr, op: Operator, value: PhysicalExpr): [PhysicalExpr, Operator, PhysicalExpr] {
    if (!COMPARE.has(op)) throw planErr('rewrite_expr_to_prunable only support compare expression');
    switch (e.kind) {
      case 'column': return [e, op, value];
      case 'cast': {
        keepsOrder(e.expr.typeOf(this.schema), e.to);
        const [x, o, v] = this.isolate(e.expr, op, value);
        return [e.safe ? e.withChildren([x]) : new Cast(x, e.target, true, false), o, v];
      }
      case 'negative': { const [x, o, v] = this.isolate(e.expr, op, value); return [x, swap(o), new Negative(v)]; }
      case 'not': if (SYMMETRIC.has(op) && e.expr.kind === 'column') return [e.expr, swap(op), new Not(value)];
    }
    throw planErr(`column expression ${e} is not supported`);
  }
  private overStats(c: Comparison): PhysicalExpr {
    const stat = (kind: 'min' | 'max'): PhysicalExpr => this.stats.over(c.column, c.expr, c.type, kind);
    let e: PhysicalExpr;
    switch (c.op) {
      case '=': e = this.mayEqual(c); break;
      case '!=': e = this.mayDiffer(c); break;
      case '>': case '>=': e = new Binary(stat('max'), c.op, c.value); break;
      case '<': case '<=': e = new Binary(stat('min'), c.op, c.value); break;
      case '~~': e = this.mayMatch(c); break;
      case '!~~': e = this.mayNotMatch(c); break;
      case 'IS DISTINCT FROM':
        return or(and(new IsNull(c.value), this.stats.hasValues(c.column)), and(new IsNull(c.value, true), or(this.stats.hasNulls(c.column), this.mayDiffer(c))));
      case 'IS NOT DISTINCT FROM':
        return or(and(new IsNull(c.value), this.stats.hasNulls(c.column)), and(new IsNull(c.value, true), and(this.stats.hasValues(c.column), this.mayEqual(c))));
      default: throw planErr('expressions other than (neq, eq, gt, gteq, lt, lteq) are not supported');
    }
    return and(this.stats.hasValues(c.column), e);
  }
  private range(c: Comparison): [PhysicalExpr, PhysicalExpr] { return [this.stats.over(c.column, c.expr, c.type, 'min'), this.stats.over(c.column, c.expr, c.type, 'max')]; }
  private mayEqual(c: Comparison): PhysicalExpr { const [min, max] = this.range(c); return and(new Binary(min, '<=', c.value), new Binary(c.value, '<=', max)); }
  private mayDiffer(c: Comparison): PhysicalExpr { const [min, max] = this.range(c); return or(new Binary(min, '!=', c.value), new Binary(c.value, '!=', max)); }
  /** `LIKE 'ab%'` can only match between `ab` and `ac`. */
  private mayMatch(c: Comparison): PhysicalExpr {
    const [min, max] = this.range(c), pattern = textOf(c.value), wrong = planErr('LIKE expression with wildcard at the beginning is not supported');
    if (pattern === null) throw wrong;
    const [prefix, rest] = constantPrefix(pattern), above = rest === '' ? prefix : prefix === '' ? null : successor(prefix);
    if (above === null) throw wrong;
    return and(new Binary(min, '<=', textLiteral(above, c.type)), new Binary(textLiteral(prefix, c.type), '<=', max));
  }
  private mayNotMatch(c: Comparison): PhysicalExpr {
    const [min, max] = this.range(c), pattern = textOf(c.value);
    if (pattern === null) throw planErr('cannot extract literal from NOT LIKE expression');
    const [prefix, rest] = constantPrefix(pattern);
    if (prefix === '' || rest !== '%') throw planErr('NOT LIKE expressions only support constant_prefix+wildcard`%`');
    return or(new Like(true, false, min, c.value), new Like(true, false, max, c.value));
  }
}
function swap(op: Operator): Operator {
  const o = swapComparison(op);
  if (o === null) throw internalErr(`Could not reverse operator ${op} while building pruning predicate`);
  return o;
}
/** Text sorts differently from everything else, and times wrap around at midnight. */
function keepsOrder(from: DataType, to: DataType): void {
  const a = valueType(from), b = valueType(to);
  if ((a.kind === 'Timestamp' && (b.kind === 'Time32' || b.kind === 'Time64')) || isString(a) !== isString(b)) throw planErr(`Try Cast/Cast with from type ${typeToString(a)} to type ${typeToString(b)} is not supported`);
}
const textOf = (e: PhysicalExpr): string | null => (e.kind === 'literal' && typeof e.value.value === 'string' && isString(valueType(e.value.type)) ? e.value.value : null);
const textLiteral = (s: string, t: DataType): PhysicalExpr => { const v = Scalar.utf8(s); return new Literal(tryCastLiteral(v, t) ?? v); };
/** What a LIKE pattern starts with, and its rest from the first wildcard on. */
function constantPrefix(pattern: string): [string, string] {
  let out = '';
  const chars = [...pattern];
  for (let i = 0; i < chars.length; i++) {
    if (chars[i] === '%' || chars[i] === '_') return [out, chars.slice(i).join('')];
    out += chars[i] === '\\' ? (chars[++i] ?? '\\') : chars[i]!;
  }
  return [out, ''];
}
/** The least text above all that start with `s`. */
function successor(s: string): string | null {
  const c = Array.from(s, (x) => x.codePointAt(0)!);
  for (let i = c.length - 1; i >= 0; i--) {
    const n = c[i]! + 1;
    if (n < 0x110000 && !(n >= 0xD800 && n <= 0xDFFF) && n !== 0xFFFE && n !== 0xFFFF && !(n >= 0xFDD0 && n <= 0xFDEF)) return String.fromCodePoint(...c.slice(0, i), n);
  }
  return null;
}

const isOrderedScalar = (t: DataType): boolean => isInteger(t) || isDecimal(t) || (isBinary(t) && t.kind !== 'FixedSizeBinary') || t.kind === 'Date32' || t.kind === 'Date64' || t.kind === 'Time32' || t.kind === 'Time64' || t.kind === 'Timestamp' || t.kind === 'Duration';
/** Whether values of type `v` can be compared with a column of type `t` as they are. */
function holds(t: DataType, v: DataType): boolean {
  if (isString(t)) return isString(v);
  if (isBinary(t)) return isBinary(v) && v.kind !== 'FixedSizeBinary';
  return t.kind === v.kind && ('unit' in t ? t.unit === (v as typeof t).unit : !isDecimal(t) || t.scale === (v as typeof t).scale);
}
/** Tests what lies between the bounds of each container. Only pruning uses these, so they are no part of `PhysicalExpr`. */
abstract class BoundsTest extends PhysicalExprBase {
  readonly kind = 'boundsTest';
  protected readonly min: PhysicalExpr;
  protected readonly max: PhysicalExpr;
  constructor(min: PhysicalExpr, max: PhysicalExpr) { super(); this.min = min; this.max = max; }
  children(): readonly PhysicalExpr[] { return [this.min, this.max]; }
  withChildren(c: readonly PhysicalExpr[]): PhysicalExpr { return this.over(c[0]!, c[1]!).expr; }
  protected abstract over(min: PhysicalExpr, max: PhysicalExpr): BoundsTest;
  protected resolve(): Field { return new Field(this.toString(), D.Boolean); }
  sql(): string { return this.toString(); }
  get expr(): PhysicalExpr { return this as unknown as PhysicalExpr; }
}
/** Whether a hash join has keys between the bounds. */
class KeysBetween extends BoundsTest {
  private readonly keys: KeyRangeBitmap;
  constructor(min: PhysicalExpr, max: PhysicalExpr, keys: KeyRangeBitmap) { super(min, max); this.keys = keys; }
  protected over(min: PhysicalExpr, max: PhysicalExpr): BoundsTest { return new KeysBetween(min, max, this.keys); }
  evaluate(b: RecordBatch): Datum { return this.keys.mayContainRanges(this.min.column(b), this.max.column(b)); }
  toString(): string { return `KEY_RANGE_BITMAP(${this.min}, ${this.max}, ${this.keys.fill.join('/')} buckets)`; }
  protected makeKey(): string { return `bitmap${objectId(this.keys)}(${this.min.key},${this.max.key})`; }
}
/** Whether any of a set of constants lies between the bounds, or whether anything but them may. */
class SetBounds extends BoundsTest {
  private readonly negated: boolean;
  private readonly type: DataType;
  /** Ascending and unique. */
  private readonly values: readonly Raw[];
  constructor(min: PhysicalExpr, max: PhysicalExpr, negated: boolean, type: DataType, values: readonly Raw[]) {
    super(min, max); this.negated = negated; this.type = type;
    this.values = [...values].sort((a, b) => cmpRaw(type, a, b)).filter((v, i, a) => i === 0 || cmpRaw(type, a[i - 1]!, v) !== 0);
  }
  protected over(min: PhysicalExpr, max: PhysicalExpr): BoundsTest { return new SetBounds(min, max, this.negated, this.type, this.values); }
  evaluate(b: RecordBatch): Datum {
    const min = cast(this.min.column(b), this.type) as Vector, max = cast(this.max.column(b), this.type) as Vector;
    return Vector.from(D.Boolean, Array.from({ length: b.numRows }, (_, i) => (this.negated ? this.mayDiffer(min.get(i), max.get(i)) : this.mayEqual(min.get(i), max.get(i)))));
  }
  /** Position of the first value that is not below `v`. */
  private at(v: Raw): number {
    let lo = 0, hi = this.values.length;
    while (lo < hi) { const m = (lo + hi) >> 1; if (cmpRaw(this.type, this.values[m]!, v) < 0) lo = m + 1; else hi = m; }
    return lo;
  }
  private has(v: Raw): boolean { const x = this.values[this.at(v)]; return x !== undefined && cmpRaw(this.type, x, v) === 0; }
  private mayEqual(min: Raw, max: Raw): boolean | null {
    if (min !== null && max !== null) {
      if (cmpRaw(this.type, min, max) > 0) return null;
      const x = this.values[this.at(min)];
      return x !== undefined && cmpRaw(this.type, x, max) <= 0;
    }
    if (min !== null) return cmpRaw(this.type, this.values.at(-1)!, min) < 0 ? false : null;
    return max !== null && cmpRaw(this.type, this.values[0]!, max) > 0 ? false : null;
  }
  private mayDiffer(min: Raw, max: Raw): boolean | null {
    if (min !== null && max !== null) return !this.has(min) || cmpRaw(this.type, min, max) !== 0;
    const bound = min ?? max;
    return bound !== null && !this.has(bound) ? true : null;
  }
  toString(): string { return `${this.negated ? 'NOT_IN_SET_MAY_MATCH' : 'IN_SET_INTERSECTS'}(${this.min}, ${this.max}, ${this.values.length} values)`; }
  protected makeKey(): string { return `set${this.negated ? '!' : ''}${typeToString(this.type)}(${this.min.key},${this.max.key};${JSON.stringify(this.values, (_, v: unknown) => (typeof v === 'bigint' ? `${v}n` : v))})`; }
}

/** Statistics of whole files, or groups of them, for pruning. Only exact values count. */
export class FileStats implements PruningStats {
  private readonly all: readonly Statistics[];
  private readonly schema: Schema;
  constructor(all: readonly Statistics[], schema: Schema) { this.all = all; this.schema = schema; }
  get count(): number { return this.all.length; }
  private values(name: string, type: DataType | null, f: (c: ColumnStatistics) => Precision<Scalar | number>): Vector | null {
    const i = this.schema.indexOf(name);
    if (i < 0) return null;
    const v = this.all.map((s) => { const c = s.columns[i], p = c === undefined ? null : f(c); return p?.exact ? p.value : null; });
    return v.every((x) => x === null) ? null : Vector.from(type ?? (v.find((x) => x instanceof Scalar) as Scalar).type, v.map((x) => (x instanceof Scalar ? x.value : x)));
  }
  min(name: string): Vector | null { return this.values(name, null, (c) => c.min); }
  max(name: string): Vector | null { return this.values(name, null, (c) => c.max); }
  nullCounts(name: string): Vector | null { return this.values(name, D.UInt64, (c) => c.nulls); }
  rowCounts(): Vector | null { return this.all.some((s) => s.rows?.exact) ? Vector.from(D.UInt64, this.all.map((s) => (s.rows?.exact ? s.rows.value : null))) : null; }
}

/** Notices when one of the dynamic filters in a predicate changes. */
export class FilterWatch {
  private readonly filters: DynamicFilter[] = [];
  private seen: number;
  constructor(e: PhysicalExpr | null) {
    if (e !== null) walk(e, (x) => { if (x.kind === 'dynamic') this.filters.push(x); });
    this.seen = this.generation;
  }
  private get generation(): number { let n = 0; for (const f of this.filters) n += f.generation; return n; }
  get hasDynamic(): boolean { return this.filters.length > 0; }
  /** Whether a filter may still change. */
  get isWatching(): boolean { return this.filters.some((f) => !f.isComplete); }
  /** Whether a filter changed since the last call. */
  changed(): boolean { const g = this.generation, r = g !== this.seen; this.seen = g; return r; }
}
export const hasDynamicFilter = (e: PhysicalExpr): boolean => some(e, (x) => x.kind === 'dynamic');

/** Skips a whole file by its statistics, at first and again whenever a dynamic filter has changed. */
export class FilePruner {
  private readonly watch: FilterWatch;
  private checked = false;
  private readonly predicate: PhysicalExpr;
  private readonly schema: Schema;
  private readonly stats: FileStats;
  private readonly errors: Metric;
  constructor(predicate: PhysicalExpr, schema: Schema, stats: Statistics, errors: Metric) { this.predicate = predicate; this.schema = schema; this.stats = new FileStats([stats], schema); this.errors = errors; this.watch = new FilterWatch(predicate); }
  get isWatching(): boolean { return this.watch.isWatching; }
  shouldPrune(): boolean {
    if (this.checked && !this.watch.changed()) return false;
    this.checked = true;
    const p = PruningPredicate.build(this.predicate, this.schema, this.errors);
    if (p === null) return false;
    try { return !p.prune(this.stats)[0]; } catch (e) { if (!(e instanceof DataFusionError)) throw e; this.errors.add(1); return false; }
  }
}
