import { DataType as D, type DataType, typeEquals } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import { scalarEq } from '../arrow/scalar.ts';
import type { Operator } from '../arrow/coercion.ts';
import { Interval, applyOperator } from './interval.ts';

const TRUTH_OPS: ReadonlySet<Operator> = new Set<Operator>(['=', '!=', '<', '<=', '>', '>=', 'IS DISTINCT FROM', 'IS NOT DISTINCT FROM', '~', '~*', '!~', '!~*']);
const YES = Scalar.bool(true), NO = Scalar.bool(false);

/** An interval that may also hold null: only null (no `values`), values or null, or values that are never null. */
export class NullableInterval {
  static readonly TRUE = NullableInterval.notNull(Interval.TRUE);
  static readonly FALSE = NullableInterval.notNull(Interval.FALSE);
  static readonly UNKNOWN = NullableInterval.onlyNull(D.Boolean);
  static readonly TRUE_OR_FALSE = NullableInterval.notNull(Interval.TRUE_OR_FALSE);
  static readonly TRUE_OR_UNKNOWN = NullableInterval.maybeNull(Interval.TRUE);
  static readonly FALSE_OR_UNKNOWN = NullableInterval.maybeNull(Interval.FALSE);
  static readonly ANY_TRUTH_VALUE = NullableInterval.maybeNull(Interval.TRUE_OR_FALSE);

  readonly type: DataType;
  readonly values: Interval | null;
  readonly nullable: boolean;
  constructor(type: DataType, values: Interval | null, nullable: boolean) { this.type = type; this.values = values; this.nullable = nullable; }
  static onlyNull(t: DataType): NullableInterval { return new NullableInterval(t, null, true); }
  static maybeNull(i: Interval): NullableInterval { return new NullableInterval(i.type, i, true); }
  static notNull(i: Interval): NullableInterval { return new NullableInterval(i.type, i, false); }
  /** The interval that holds just `v`. */
  static point(v: Scalar): NullableInterval { return v.isNull ? NullableInterval.onlyNull(v.type) : NullableInterval.notNull(new Interval(v, v)); }

  equals(o: NullableInterval): boolean {
    if (this.nullable !== o.nullable) return false;
    return this.values === null || o.values === null ? this.values === o.values && typeEquals(this.type, o.type) : this.values.equals(o.values);
  }
  toString(): string { return `NullableInterval: ${this.values === null ? '{NULL}' : `${this.values}${this.nullable ? ' U {NULL}' : ''}`}`; }

  /** Whether the truth value can be true, false and unknown. */
  private get truth(): [boolean, boolean, boolean] {
    const v = this.values;
    return v === null ? [false, false, true] : [v.containsValue(YES), v.containsValue(NO), this.nullable];
  }
  isTrue(): NullableInterval { const [t, f, u] = this.truth; return certainty(t, f || u); }
  isFalse(): NullableInterval { const [t, f, u] = this.truth; return certainty(f, t || u); }
  isUnknown(): NullableInterval { const [t, f, u] = this.truth; return certainty(u, t || f); }

  not(): NullableInterval {
    if (this.values !== null) return new NullableInterval(D.Boolean, this.values.not(), this.nullable);
    if (this.type.kind !== 'Boolean') Interval.unbounded(this.type).not(); // reports the wrong type
    return NullableInterval.UNKNOWN;
  }
  and(o: NullableInterval): NullableInterval { return this.logical(o, false); }
  or(o: NullableInterval): NullableInterval { return this.logical(o, true); }
  /** AND and OR: the `strong` value on one side decides the result, whatever the other side is. */
  private logical(o: NullableInterval, strong: boolean): NullableInterval {
    const N = NullableInterval, sure = strong ? N.TRUE : N.FALSE;
    if (this.equals(sure) || o.equals(sure)) return sure;
    const a = this.values, b = o.values, one = a ?? b;
    if (a !== null && b !== null) return new N(D.Boolean, strong ? a.or(b) : a.and(b), this.nullable || o.nullable);
    return one !== null && one.containsValue(strong ? YES : NO) ? (strong ? N.TRUE_OR_UNKNOWN : N.FALSE_OR_UNKNOWN) : N.UNKNOWN;
  }

  applyOperator(op: Operator, o: NullableInterval): NullableInterval {
    const N = NullableInterval, a = this.values, b = o.values;
    switch (op) {
      case 'AND': return this.and(o);
      case 'OR': return this.or(o);
      case 'IS DISTINCT FROM':
        if (a === null && b === null) return N.FALSE;
        if (this.nullable && o.nullable) return N.TRUE_OR_FALSE;
        return a !== null && b !== null ? N.notNull(a.equal(b).not()) : N.TRUE;
      case 'IS NOT DISTINCT FROM': return this.applyOperator('IS DISTINCT FROM', o).not();
      default:
        if (a !== null && b !== null) { const v = applyOperator(op, a, b); return new N(v.type, v, this.nullable || o.nullable); }
        return N.onlyNull(TRUTH_OPS.has(op) ? D.Boolean : this.type);
    }
  }
  /** Whether every value of `o` is one of this interval. */
  contains(o: NullableInterval): NullableInterval {
    if (this.values === null || o.values === null) return NullableInterval.UNKNOWN;
    return new NullableInterval(D.Boolean, this.values.contains(o.values), this.nullable || o.nullable);
  }
  containsValue(v: Scalar): boolean {
    if (v.isNull) return this.nullable && (v.type.kind === 'Null' || typeEquals(this.type, v.type));
    return this.values !== null && this.values.containsValue(v);
  }
  /** The value, if there is just one. */
  singleValue(): Scalar | null {
    const v = this.values;
    if (v === null) return Scalar.null(this.type);
    return !v.lower.isNull && scalarEq(v.lower, v.upper) ? v.lower : null;
  }
}
const certainty = (can: boolean, cannot: boolean): NullableInterval => (!can ? NullableInterval.FALSE : cannot ? NullableInterval.TRUE_OR_FALSE : NullableInterval.TRUE);
