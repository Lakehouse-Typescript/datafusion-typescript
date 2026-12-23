// Ported from the datafusion-spark crate of Apache DataFusion (Apache-2.0).
import { DataType as D, isFloat, isInteger, isString, typeToString, type DataType, type TimestampType } from '../../arrow/datatype.ts';
import { Scalar, type Datum, type NumData, type Vector } from '../../arrow/vector.ts';
import { mapWide } from '../../arrow/arith.ts';
import { execErr } from '../../util/errors.ts';
import { I64_MAX, I64_MIN, MAX_SAFE, rustFloat } from '../../util/num.ts';
import { exactly, native, sig, signature } from '../signature.ts';
import type { ReturnArgs, ScalarFunction } from '../types.ts';
import { toInt64 } from './math.ts';
import { ansiMode, docs, onPlain } from './support.ts';

/** Seconds as microseconds. What does not fit in 64 bits becomes the nearest limit. */
function secondsToMicros(s: number | bigint): number | bigint {
  if (typeof s === 'number' && Math.abs(s) <= MAX_SAFE / 1e6) return s * 1e6;
  const v = BigInt(s) * 1_000_000n;
  return v > I64_MAX ? I64_MAX : v < I64_MIN ? I64_MIN : v;
}
/** Turns seconds into a timestamp. Floats without a whole number of microseconds are cut off, and those that are not finite have none. */
function toTimestamp(v: Vector, t: TimestampType, ansi: boolean): Vector {
  const n = v.length, d = v.data as NumData;
  if (!isFloat(v.type)) return mapWide(t, n, v.validity, (i) => secondsToMicros(d[i]!));
  let valid = v.validity;
  for (let i = 0; i < n; i++) {
    const x = d[i]!, micros = x * 1e6;
    if ((micros >= -(2 ** 63) && micros < 2 ** 63) || (valid !== null && valid[i] === 0)) continue;
    if (ansi) throw execErr(Number.isFinite(x) ? `Overflow casting ${rustFloat(x)} to TIMESTAMP` : `Cannot cast ${x} to TIMESTAMP`);
    if (Number.isFinite(x)) continue;
    if (valid === v.validity) valid = valid?.slice() ?? new Uint8Array(n).fill(1);
    valid![i] = 0;
  }
  return mapWide(t, n, valid, (i) => toInt64(Math.trunc(d[i]! * 1e6)));
}
function targetType({ scalars }: Pick<ReturnArgs, 'scalars'>, zone: string | null): DataType {
  const to = scalars[1];
  if (to === null || to === undefined || !isString(to.type) || to.value === null) throw execErr('spark_cast requires second argument to be a string of target data type ex: timestamp');
  const name = (to.value as string).toLowerCase();
  if (name !== 'timestamp') throw execErr(`Unsupported spark_cast target type '${name}'. Supported types: timestamp`);
  return D.Timestamp('Microsecond', zone ?? 'UTC');
}
const sources = [native.Int8, native.Int16, native.Int32, native.Int64, native.Float32, native.Float64];
const sparkCast = (zone: string | null): ScalarFunction => ({
  name: 'spark_cast', signature: signature(sig.oneOf(...sources.map((s) => sig.coercible(exactly(s), exactly(native.String)))), 'stable'),
  returnType: (a) => targetType(a, zone),
  doc: docs('Conversion Functions')('Casts a number of seconds since 1970-01-01 00:00:00 UTC to a timestamp in the session time zone, the way Spark does.', "spark_cast(expr, 'timestamp')", "SELECT spark_cast(1704067200, 'timestamp');"),
  invoke([x], ctx): Datum {
    const t = ctx.returnType as TimestampType, from = x!.type;
    if (from.kind === 'Null') return Scalar.null(t);
    if (!isInteger(from) && !isFloat(from)) throw execErr(`Unsupported cast from ${typeToString(from)} to timestamp`);
    return onPlain(x!, (v) => toTimestamp(v, t, ansiMode(ctx.session)));
  },
});

/** The functions whose result type contains the session time zone, made for one zone. */
export const conversionFunctionsFor = (zone: string | null): readonly ScalarFunction[] => [sparkCast(zone)];
export const conversionFunctions: readonly ScalarFunction[] = conversionFunctionsFor(null);
