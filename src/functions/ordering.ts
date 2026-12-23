// Ported from the monotonicity, bounds and output_ordering code of Apache DataFusion's functions (Apache-2.0).
/* How the order and the range of a function's results follow from its arguments. */
import { type DataType, isInteger, isString } from '../arrow/datatype.ts';
import { oneOf, zeroOf } from '../arrow/scalar.ts';
import { Scalar } from '../arrow/vector.ts';
import { Interval } from '../logical/interval.ts';
import { type ExprProperties, type FunctionOrder, type Order, isOrdered, negated } from '../physical/order.ts';
import { execErr } from '../util/errors.ts';
import { type IntervalValue, NS_PER_DAY } from '../util/time.ts';

type Bounds = (t: DataType) => Interval;
const isTrue = (i: Interval): boolean => i.equals(Interval.TRUE);
const atLeastZero = ({ range }: ExprProperties): boolean => isTrue(range.gtEq(Interval.zero(range.type)));
const atMostZero = ({ range }: ExprProperties): boolean => isTrue(range.ltEq(Interval.zero(range.type)));
const outside = (name: string): Error => execErr(`Input range of ${name.toUpperCase()} contains out-of-domain values`);

/** The results are in the order of the first argument. */
export const increasing: FunctionOrder = { order: ([x]) => x!.order };
/** Falls up to zero and rises from there. */
export const awayFromZero: FunctionOrder = { order: ([x]) => (atLeastZero(x!) ? x!.order : atMostZero(x!) ? negated(x!.order) : 'none') };
export const constant: FunctionOrder = { order: () => 'constant' };
/** In the order of the first argument, if the others are the same for all rows. */
export const increasingInFirst: FunctionOrder = { order: ([x, ...rest]) => (rest.every((r) => r.order === 'constant') ? x!.order : 'none') };

const whole: Bounds = (t) => Interval.unbounded(t);
const onDomain = (name: string, valid: Bounds, falls = false): FunctionOrder['order'] => ([x]) => {
  if (!isTrue(valid(x!.range.type).contains(x!.range))) throw outside(name);
  return falls ? negated(x!.order) : x!.order;
};
const ofPositive = (name: string): FunctionOrder['order'] => ([x]) => { if (!atLeastZero(x!)) throw outside(name); return x!.order; };
const upFromOne: Bounds = (t) => Interval.of(oneOf(t), Scalar.null(t));
const curves: Partial<Record<string, readonly [order: FunctionOrder['order'], bounds: Bounds]>> = {
  acos: [onDomain('acos', Interval.symmetricUnit, true), (t) => Interval.of(zeroOf(t), Interval.symmetricPi(t).upper)],
  acosh: [onDomain('acosh', upFromOne), Interval.nonNegative],
  asin: [onDomain('asin', Interval.symmetricUnit), Interval.symmetricHalfPi],
  asinh: [increasing.order, whole],
  atan: [increasing.order, Interval.symmetricHalfPi],
  atanh: [onDomain('atanh', Interval.symmetricUnit), whole],
  cbrt: [increasing.order, whole],
  cos: [undefined, Interval.symmetricUnit],
  cosh: [awayFromZero.order, upFromOne],
  degrees: [increasing.order, whole],
  exp: [increasing.order, Interval.nonNegative],
  ln: [ofPositive('ln'), whole],
  log2: [ofPositive('log2'), whole],
  log10: [ofPositive('log10'), whole],
  radians: [increasing.order, Interval.symmetricPi],
  sin: [undefined, Interval.symmetricUnit],
  sinh: [increasing.order, whole],
  sqrt: [ofPositive('sqrt'), Interval.nonNegative],
  tan: [undefined, whole],
  tanh: [increasing.order, Interval.symmetricUnit],
};
/** Of a mathematical function of one float. */
export function curveOrder(name: string): FunctionOrder | undefined {
  const c = curves[name];
  if (name === 'signum') return increasing;
  return c && { ...(c[0] ? { order: c[0] } : {}), bounds: ([x]) => c[1](x!.type) };
}
/** `floor` and `ceil`; decimals change their type. */
export const stepOrder = (type: (t: DataType) => DataType): FunctionOrder => ({ order: increasing.order!, bounds: ([x]) => whole(type(x!.type)) });

function aboveOne(range: Interval): boolean { try { return isTrue(range.gt(Interval.point(oneOf(range.type)))); } catch { return false; } }
/** `log(x)` and `log(base, x)`: rises with x for bases above one, and falls with the base for x above one. */
export const logOrder: FunctionOrder = {
  order(args) {
    const x = args[args.length - 1]!, base: Order = args.length === 1 ? 'constant' : args[0]!.order;
    if (args.length === 2 && !aboveOne(args[0]!.range)) return 'none';
    if (base === 'constant') return x.order;
    if (!isOrdered(base) || !aboveOne(x.range)) return 'none';
    if (x.order === 'constant') return negated(base);
    return isOrdered(x.order) && x.order.descending !== base.descending && x.order.nullsFirst === base.nullsFirst ? x.order : 'none';
  },
};

/** Conversions of one value that keep different values apart, such as `to_timestamp_millis(integer)`. */
const conversion = (keeps: (t: DataType) => boolean, exact: (t: DataType) => boolean): FunctionOrder => {
  const holds = (a: readonly ExprProperties[], f: (t: DataType) => boolean): boolean => a.length === 1 && f(a[0]!.range.type);
  return { order: (a) => (holds(a, keeps) ? a[0]!.order : 'none'), lexicographic: (a) => holds(a, keeps), strict: (a) => holds(a, exact) && a[0]!.strict };
};
export const toTimestampOrder = conversion(isInteger, isInteger);
export const toUnixtimeOrder = conversion((t) => isInteger(t) || t.kind === 'Date32' || t.kind === 'Date64' || t.kind === 'Timestamp', (t) => isInteger(t) || t.kind === 'Date32' || (t.kind === 'Timestamp' && t.unit === 'Second'));
export const fromUnixtimeOrder: FunctionOrder = { order: increasing.order!, lexicographic: () => true, strict: ([x]) => x!.strict };

const plainTimestamp = (t: DataType | undefined): boolean => t?.kind === 'Timestamp' && t.tz === null;
/** `date_bin(stride, time[, origin])`. */
export const dateBinOrder: FunctionOrder = {
  order: ([stride, time, origin]) => (stride!.order === 'constant' && (origin ?? stride!).order === 'constant' ? time!.order : 'none'),
  keepsRangesApart([a, b, c], [stride, time]) {
    if (c !== undefined || a?.kind !== 'Interval' || a.unit !== 'MonthDayNano' || b?.kind !== 'Timestamp' || b.unit !== 'Nanosecond' || b.tz !== null || !stride || stride.value === null || time !== null) return false;
    const { months, days, nanos } = stride.value as IntervalValue, ns = BigInt(days) * NS_PER_DAY + nanos;
    return months === 0 && ns > 0n && ns < 1n << 63n;
  },
};
/** `date_trunc(precision, time)`. Truncating in a time zone can reverse the order where clocks change. */
export const dateTruncOrder: FunctionOrder = {
  order: ([precision, time]) => (precision!.order === 'constant' && (plainTimestamp(time!.range.type) || ['Time32', 'Time64'].includes(time!.range.type.kind)) ? time!.order : 'none'),
  keepsRangesApart: ([precision, time, more]) => more === undefined && precision !== undefined && isString(precision) && plainTimestamp(time),
};
