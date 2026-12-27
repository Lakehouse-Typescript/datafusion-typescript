import { DataType as D, type DataType, type DecimalType, type StructType, type ListType, type MapType, type TimestampType, type TimeUnit, DECIMAL_MAX, isBinary, isDecimal, isFloat, isInteger, isList, isNumeric, isString, intWidth, typeEquals, typeToString } from './datatype.ts';
import { Vector, Scalar, type Datum, type Raw, type NumData, allocNum, andValidity, elementField, encodeAs, storageOf, isBig, EMPTY_BYTES, NO_DATA } from './vector.ts';
import { formatter, DEFAULT_FORMAT, type FormatOptions } from './display.ts';
import { castErr, execErr, arrowErr, planErr, DataFusionError } from '../util/errors.ts';
import { MAX_SAFE, I64_MAX, I64_MIN, U64_MAX, decimalToFloat, divRoundHalfUp, f16round, floatToDecimal, formatDecimal, norm, parseDecimal, parseFloatStrict, parseInteger, pow10, pow10n, powi, rustFloatDebug } from '../util/num.ts';
import { IntervalValue, MAX_DAY, MIN_DAY, NS_PER_DAY, NS_PER_SEC, NANO_RANGE, checkNanoRange, floorDivBig, formatDate, formatTime, getZone, parseDate, parseInterval, parseTime, parseTimestamp, resolveLocal, toNanos } from '../util/time.ts';
import { utf8Error } from '../util/utf8.ts';
import { TICK_NS, decimalLimit, mapWide, overDict } from './arith.ts';
import { canCast } from './coercion.ts';

/** How values are converted to another type. */
export interface CastOptions { /** Turn values that cannot be converted into nulls instead of failing. */ safe: boolean; format?: FormatOptions }
const STRICT: CastOptions = { safe: false };

const unsupported = (f: DataType, t: DataType): Error => arrowErr(`Invalid argument error: ${isList(f) && !isList(t) ? `Cannot cast LIST to non-list data type ${typeToString(t)}` : `Casting from ${typeToString(f)} to ${typeToString(t)} not supported`}`);

/** Converts every row through `f`; `undefined` marks a value that does not convert. */
function each(v: Vector, t: DataType, opts: CastOptions, f: (x: Raw, i: number) => Raw | undefined, err: (x: Raw) => Error): Vector {
  const n = v.length, out = new Array<Raw>(n), { safe } = opts, { stackTraceLimit } = Error;
  // Nobody sees the errors of a safe cast, and collecting their stack traces would take most of its time.
  if (safe) Error.stackTraceLimit = 0;
  try {
    for (let i = 0; i < n; i++) {
      const x = v.get(i);
      if (x === null) { out[i] = null; continue; }
      let y: Raw | undefined;
      if (safe) { try { y = f(x, i); } catch (e) { if (!(e instanceof DataFusionError)) throw e; y = undefined; } } else y = f(x, i);
      if (y === undefined) { if (!safe) throw err(x); y = null; }
      out[i] = y;
    }
  } finally { if (safe) Error.stackTraceLimit = stackTraceLimit; }
  return Vector.from(t, out);
}

const INT_RANGE: Record<string, [number, number]> = {
  Int8: [-128, 127], Int16: [-32768, 32767], Int32: [-2147483648, 2147483647], UInt8: [0, 255], UInt16: [0, 65535], UInt32: [0, 4294967295],
};
/** Whether an exact integer fits an integer type. */
export function fitsInt(t: DataType, v: number | bigint): boolean {
  const r = INT_RANGE[t.kind];
  if (r) return v >= r[0] && v <= r[1];
  return t.kind === 'UInt64' ? v >= 0 && v <= U64_MAX : v >= I64_MIN && v <= I64_MAX;
}

/** Arrow-compatible cast. Set `safe` to turn conversion errors into nulls. The default reports an error. */
export function cast(d: Datum, t: DataType, opts: CastOptions = STRICT): Datum {
  if (d instanceof Scalar) {
    if (typeEquals(d.type, t)) return d;
    if (d.value === null) { if (!canCast(d.type, t)) throw unsupported(d.type, t); return Scalar.null(t); }
    return new Scalar(t, castColumn(d.toVector(1), t, opts).get(0));
  }
  return castColumn(d, t, opts);
}
/** Like `castVector`, but with the original's own message for dates and timestamps that do not fit. Values inside of others get Arrow's. */
export function castColumn(v: Vector, t: DataType, opts: CastOptions = STRICT): Vector {
  const f = v.type;
  if (opts.safe || t.kind !== 'Timestamp' || (f.kind !== 'Date32' && f.kind !== 'Date64' && f.kind !== 'Timestamp')) return castVector(v, t, opts);
  try { return castVector(v, t, opts); } catch (e) {
    const m = (f.kind === 'Date32' ? NS_PER_DAY : TICK_NS[f.kind === 'Date64' ? 'Millisecond' : f.unit]) / TICK_NS[t.unit], fits = (x: bigint): boolean => x * m >= I64_MIN && x * m <= I64_MAX;
    let lo: bigint | null = null, hi = 0n;
    for (const x of v) if (x !== null) { const y = BigInt(x as number); if (lo === null) lo = hi = y; else if (y < lo) lo = y; else if (y > hi) hi = y; }
    if (lo === null || (fits(lo) && fits(hi))) throw e;
    // The smallest value of the column is checked first, then the largest.
    throw execErr(`Cannot cast ${typeToString(f)} value ${fits(lo) ? hi : lo} to Timestamp(${{ Second: 's', Millisecond: 'ms', Microsecond: 'us', Nanosecond: 'ns' }[t.unit]}): converted value exceeds the representable i64 range`);
  }
}

/** Types whose values Arrow does not put into a new dictionary. */
const UNPACKED: ReadonlySet<DataType['kind']> = new Set(['Null', 'Boolean', 'Duration', 'Interval', 'List', 'LargeList', 'ListView', 'LargeListView', 'FixedSizeList', 'Map', 'Union', 'Dictionary', 'RunEndEncoded']);
const dictCasts = new WeakMap<Vector, { readonly to: DataType; readonly opts: CastOptions; readonly cast: Vector }>();
/** Casts a dictionary, which many batches may share, only once. */
function castDict(dict: Vector, to: DataType, opts: CastOptions): Vector {
  const last = dictCasts.get(dict);
  if (last !== undefined && last.opts.safe === opts.safe && last.opts.format === opts.format && typeEquals(last.to, to)) return last.cast;
  const c = castVector(dict, to, opts);
  dictCasts.set(dict, { to, opts, cast: c });
  return c;
}
/** Converts all values to another type, as `CAST` does. With `safe`, as `TRY_CAST` does. */
export function castVector(v: Vector, t: DataType, opts: CastOptions = STRICT): Vector {
  const f = v.type;
  if (typeEquals(f, t)) return f === t ? v : v.withType(t);
  if (f.kind === 'Null') return Vector.nulls(t, v.length);
  if (t.kind === 'Dictionary') {
    if (f.kind === 'Dictionary') { const d = castDict(v.dict!, t.value, opts); return Vector.encoded(t, v.codes!, d, v.validity); }
    if (UNPACKED.has(t.value.kind)) throw arrowErr(`Invalid argument error: Unsupported output type for dictionary packing: ${typeToString(t.value)}`);
    // Dates and times get there as plain numbers, whatever the unit they had.
    const whole = t.value.kind === 'Date32' || t.value.kind === 'Time32' ? D.Int32 : t.value.kind === 'Date64' || t.value.kind === 'Time64' || t.value.kind === 'Timestamp' ? D.Int64 : t.value.kind === 'Utf8View' && f.kind === 'BinaryView' ? D.Utf8 : null;
    const p = castVector(whole === null || typeEquals(f, t.value) ? v : castVector(v, whole, opts), t.value, opts);
    if (p.codes !== null) return new Vector(t, p.length, NO_DATA, p.validity, null, [], p.codes, p.dict);
    return encodeAs(t, p);
  }
  if (t.kind === 'RunEndEncoded') return encodeAs(t, castVector(v.plain(), t.values.type, opts));
  if (f.kind === 'RunEndEncoded') return castVector(v.plain(), t, opts); // which leaves out the values of runs that a filter has removed
  if (f.kind === 'Dictionary') {
    if (v.length === 0) return Vector.empty(t); // values that no row uses do not matter then
    const d = castDict(v.dict!, t, opts);
    if (d.codes !== null) return castVector(v.plain(), t, opts);
    return Vector.encoded(t, v.codes!, d, v.validity);
  }
  if (v.codes !== null) {
    // Errors must only come from entries that rows actually use, so fall back to row-wise work if the dictionary fails.
    if (v.dict!.length <= v.length) { try { return overDict(v, (x) => castVector(x, t, opts)); } catch { /* fall through */ } }
    v = v.plain();
  }
  const to = storageOf(t);
  if (isString(t)) { if (!canCast(f, t)) throw unsupported(f, t); return toText(v, t, opts); }
  if (isList(t) || isList(f)) return castList(v, t, opts);
  if (t.kind === 'Struct') { if (f.kind !== 'Struct') throw unsupported(f, t); return castStruct(v, t, opts); }
  if (t.kind === 'Map' && f.kind === 'Map') return castMap(v, t, opts);
  if (f.kind === 'Union') {
    return each(v, t, { ...opts, safe: true }, (x) => { const u = x as { typeId: number; value: Raw }; const ft = f.fields.find((g) => g[0] === u.typeId)![1].type; if (u.value === null || !canCast(ft, t)) return undefined; return castVector(Vector.from(ft, [u.value]), t, { ...opts, safe: true }).get(0) ?? undefined; }, () => unsupported(f, t));
  }
  if (isString(f)) return fromText(v, t, opts);
  if (isBinary(f)) {
    if (!isBinary(t)) throw unsupported(f, t);
    if (t.kind === 'FixedSizeBinary') return each(v, t, opts, (x) => ((x as Uint8Array).length === t.size ? x : undefined), () => (f.kind === 'FixedSizeBinary' ? unsupported(f, t) : arrowErr('Invalid argument error: Byte slice does not have the same length as FixedSizeBinaryBuilder value lengths')));
    return v.withType(t);
  }
  if (isInteger(f) && (t.kind === 'Binary' || t.kind === 'LargeBinary')) {
    const w = intWidth(f) / 8;
    return each(v, t, opts, (x) => { const b = new Uint8Array(w); let y = BigInt.asUintN(w * 8, BigInt(x as number)); for (let i = 0; i < w; i++) { b[i] = Number(y & 255n); y >>= 8n; } return b; }, () => unsupported(f, t));
  }
  // Numbers become timestamps and durations, and back, by way of Int64.
  if (isNumeric(f) && f.kind !== 'Int64' && (t.kind === 'Timestamp' || t.kind === 'Duration')) return castVector(castVector(v, D.Int64, opts), t, opts);
  if (isNumeric(t) && (f.kind === 'Timestamp' || f.kind === 'Duration')) return castVector(v.withType(D.Int64), t, opts);
  if (!canCast(f, t)) throw unsupported(f, t);
  if (f.kind === 'Boolean') { const out = allocNum(to, v.length); const s = v.data as Uint8Array; for (let i = 0; i < out.length; i++) out[i] = s[i]!; return new Vector(t, v.length, out, v.validity); }
  if (t.kind === 'Boolean') {
    const s = v.data as Float64Array, out = new Uint8Array(v.length);
    for (let i = 0; i < out.length; i++) out[i] = (s[i] as number | bigint) != 0 ? 1 : 0;
    return new Vector(t, v.length, out, v.validity);
  }
  if (isDecimal(t)) return toDecimal(v, t, opts);
  if (isDecimal(f)) return fromDecimal(v, f, t, opts);
  if (isNumeric(f) && isNumeric(t)) return numeric(v, t, opts);
  return temporal(v, t, opts);
}

function numeric(v: Vector, t: DataType, opts: CastOptions): Vector {
  const f = v.type, n = v.length, src = v.data as NumData;
  if (isFloat(t)) {
    if (isBig(v.data) && storageOf(f) === 'wide' && (t.kind !== 'Float64' || Array.isArray(v.data))) { const o = allocNum(storageOf(t), n); const b = v.data as bigint[]; for (let i = 0; i < n; i++) o[i] = t.kind === 'Float16' ? f16round(Number(b[i]!)) : Number(b[i]!); return new Vector(t, n, o, v.validity); }
    const o = allocNum(storageOf(t), n);
    if (isBig(v.data) && storageOf(f) === 'wide') {
      // Both halves are exact, so the sum is rounded once. Reading them saves making a bigint per row.
      const b = v.data as BigInt64Array | BigUint64Array, lo = new Uint32Array(b.buffer, b.byteOffset, n * 2), hi = b instanceof BigUint64Array ? lo : new Int32Array(b.buffer, b.byteOffset, n * 2);
      for (let i = 0; i < n; i++) o[i] = hi[2 * i + 1]! * 4294967296 + lo[2 * i]!;
    } else if (t.kind === 'Float16') for (let i = 0; i < n; i++) o[i] = f16round(src[i]!);
    else if (isFloat(f)) o.set(src);
    else for (let i = 0; i < n; i++) o[i] = src[i]! + 0;
    return new Vector(t, n, o, v.validity);
  }
  const bad = (x: Raw): Error => castErr(`Can't cast value ${typeof x === 'number' && isFloat(f) ? rustFloatDebug(x, f.kind !== 'Float64') : String(x)} to type ${typeToString(t)}`);
  if (isBig(v.data) && storageOf(f) === 'wide') return each(v, t, opts, (x) => (fitsInt(t, x as number) ? x : undefined), bad);
  const wide = intWidth(t) === 64;
  const [lo, hi] = wide ? [t.kind === 'UInt64' ? 0 : -MAX_SAFE, MAX_SAFE] : INT_RANGE[t.kind]!;
  const out = allocNum(storageOf(t), n), valid = v.validity, fl = isFloat(f);
  let nulls: Uint8Array | null = null;
  for (let i = 0; i < n; i++) {
    let x = src[i]!;
    if (fl) x = Math.trunc(x) + 0;
    if (x >= lo && x <= hi) { out[i] = x; continue; }
    if (valid !== null && valid[i] === 0) continue;
    if (wide && Number.isFinite(x)) return each(v, t, opts, (y) => { const b = Math.trunc(y as number); if (!Number.isFinite(b)) return undefined; const g = norm(BigInt(b)); return fitsInt(t, g) ? g : undefined; }, bad);
    if (!opts.safe) throw bad(src[i]!);
    nulls ??= new Uint8Array(n).fill(1);
    nulls[i] = 0;
  }
  return new Vector(t, n, out, andValidity(valid, nulls));
}

export function precisionError(t: DecimalType, v: bigint | number): Error {
  const m = pow10(t.precision) - 1n;
  return arrowErr(BigInt(v) > 0n
    ? `Invalid argument error: ${formatDecimal(v, t.scale)} is too large to store in a ${t.kind} of precision ${t.precision}. Max is ${formatDecimal(m, t.scale)}`
    : `Invalid argument error: ${formatDecimal(v, t.scale)} is too small to store in a ${t.kind} of precision ${t.precision}. Min is ${formatDecimal(-m, t.scale)}`);
}
/** Throws the way arrow does for an impossible precision or scale. */
export function checkDecimalType(t: DecimalType): void {
  const max = DECIMAL_MAX[t.kind];
  if (t.precision === 0) throw arrowErr('Invalid argument error: precision cannot be 0, has to be between [1, 38]'.replace('38', String(max)));
  if (t.precision > max) throw arrowErr(`Invalid argument error: precision ${t.precision} is greater than max ${max}`);
  if (t.scale > max) throw arrowErr(`Invalid argument error: scale ${t.scale} is greater than max ${max}`);
  if (t.scale > 0 && t.scale > t.precision) throw arrowErr(`Invalid argument error: scale ${t.scale} is greater than precision ${t.precision}`);
}
function toDecimal(v: Vector, t: DecimalType, opts: CastOptions): Vector {
  const f = v.type, n = v.length;
  checkDecimalType(t);
  if (isFloat(f)) {
    return each(v, t, opts, (x) => {
      const r = floatToDecimal(x as number, t.precision, t.scale);
      if (r !== null) return r;
      const m = (x as number) * powi(10, t.scale);
      if (!opts.safe && Number.isFinite(m) && Math.abs(m) < 2 ** (t.kind === 'Decimal256' ? 255 : t.kind === 'Decimal128' ? 127 : t.kind === 'Decimal64' ? 63 : 31)) throw precisionError(t, BigInt(Math.round(m)));
      return undefined;
    }, (x) => castErr(`Cannot cast to ${t.kind}(${t.precision}, ${t.scale}). Overflowing on ${rustFloatDebug(x as number, f.kind !== 'Float64')}`));
  }
  const from = isDecimal(f) ? f.scale : 0, whole = !isDecimal(f); // integers lose digits by truncation, decimals by rounding
  const up = t.scale - from;
  const lim = t.precision < 16 ? pow10n(t.precision) - 1 : MAX_SAFE;
  if (!isBig(v.data) || storageOf(f) !== 'wide') {
    const s = v.data as NumData, out = new Float64Array(n);
    let ok = Math.abs(up) <= 15;
    if (ok && up >= 0) { const m = pow10n(up); for (let i = 0; i < n; i++) { const x = s[i]! * m; if (x > lim || x < -lim) { ok = false; break; } out[i] = x; } }
    else if (ok) { const m = pow10n(-up), h = m / 2; for (let i = 0; i < n; i++) { const a = s[i]!, q = Math.trunc(a / m), r = a - q * m; const x = whole ? q : r >= h ? q + 1 : r <= -h ? q - 1 : q; if (x > lim || x < -lim) { ok = false; break; } out[i] = x + 0; } }
    if (ok) return new Vector(t, n, out, v.validity);
  }
  const max = pow10(t.precision);
  return each(v, t, opts, (x) => {
    const b = BigInt(x as number);
    const y = up >= 0 ? b * pow10(up) : whole ? b / pow10(-up) : divRoundHalfUp(b, pow10(-up));
    if (y >= max || y <= -max) {
      if (opts.safe) return undefined;
      const lim = decimalLimit(t), over = (z: bigint): boolean => z > lim || z < -lim - 1n;
      if (!over(y)) throw precisionError(t, y);
      throw whole && up > 0 && !over(b) ? arrowErr(`Arithmetic overflow: Overflow happened on: ${b} * ${pow10(up)}`) : castErr(`Cannot cast to ${t.kind}(${t.precision}, ${t.scale}). Overflowing on ${b}`);
    }
    return norm(y);
  }, () => unsupported(f, t));
}
function fromDecimal(v: Vector, f: DecimalType, t: DataType, opts: CastOptions): Vector {
  if (t.kind === 'Null') return Vector.nulls(t, v.length); // of all types with values, only decimals can become null
  const n = v.length;
  if (isFloat(t)) {
    const out = allocNum(storageOf(t), n), s = v.data as Float64Array, sc = f.scale;
    if (!isBig(v.data) && sc >= 0 && sc <= 22) { const m = pow10n(sc); for (let i = 0; i < n; i++) out[i] = s[i]! / m; } else for (let i = 0; i < n; i++) out[i] = decimalToFloat(s[i]!, sc);
    if (t.kind === 'Float16') for (let i = 0; i < n; i++) out[i] = f16round(out[i]!);
    return new Vector(t, n, out, v.validity);
  }
  if (!isInteger(t)) throw unsupported(f, t);
  const div = pow10(Math.abs(f.scale));
  return each(v, t, opts, (x) => {
    const y = f.scale === 0 ? (x as number) : typeof x === 'number' && f.scale > 0 && f.scale < 16 ? Math.trunc(x / Number(div)) + 0 : norm(f.scale > 0 ? BigInt(x as number) / div : BigInt(x as number) * div);
    return fitsInt(t, y) ? y : undefined;
  }, (x) => castErr(`value of ${String(f.scale > 0 ? BigInt(x as number) / div : BigInt(x as number) * div)} is out of range ${typeToString(t)}`));
}

function toText(v: Vector, t: DataType, opts: CastOptions): Vector {
  const f = v.type, n = v.length;
  if (isString(f)) return v.withType(t);
  const out = new Array<string>(n);
  if (isBinary(f)) {
    if (f.kind === 'FixedSizeBinary') throw unsupported(f, t);
    const dec = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
    let valid = v.validity;
    for (let i = 0; i < n; i++) {
      if (v.validity !== null && v.validity[i] === 0) { out[i] = ''; continue; }
      const b = (v.data as Uint8Array[])[i]!;
      try { out[i] = dec.decode(b); } catch {
        if (!opts.safe) throw notUtf8(v, t, i);
        out[i] = '';
        if (valid === v.validity) valid = valid === null ? new Uint8Array(n).fill(1) : valid.slice();
        valid![i] = 0;
      }
    }
    return new Vector(t, n, out, valid);
  }
  const fmt = formatter(f, opts.format ?? DEFAULT_FORMAT);
  const valid = v.validBytes();
  for (let i = 0; i < n; i++) out[i] = valid !== null && valid[i] === 0 ? '' : fmt(v.get(i));
  return new Vector(t, n, out, valid);
}
/** Views are checked one by one, and the values of other columns all at once. */
function notUtf8(v: Vector, t: DataType, row: number): Error {
  const d = v.data as Uint8Array[];
  if (v.type.kind === 'BinaryView' && t.kind === 'Utf8View') return arrowErr(`Invalid argument error: Encountered non-UTF-8 data at index ${row}: ${utf8Error(d[row]!)}`);
  const all = Array.from({ length: v.length }, (_, i) => (v.validity !== null && v.validity[i] === 0 ? EMPTY_BYTES : d[i]!)), error = utf8Error(Buffer.concat(all));
  if (error !== '') return arrowErr(`Invalid argument error: Encountered non UTF-8 data: ${error}`);
  let at = 0; // a character goes on in the next value
  for (const b of all) { if (b.length > 0 && b[0]! >> 6 === 2) break; at += b.length; }
  return arrowErr(`Invalid argument error: Split UTF-8 codepoint at offset ${at}`);
}

const TRUE = new Set(['t', 'tr', 'tru', 'true', 'y', 'ye', 'yes', 'on', '1']);
const FALSE = new Set(['f', 'fa', 'fal', 'fals', 'false', 'n', 'no', 'of', 'off', '0']);
const I64S = (b: bigint): number | bigint | undefined => (b > I64_MAX || b < I64_MIN ? undefined : norm(b));

/** Parses one timestamp string into ticks of `unit`, or throws arrow's error. */
export function textToTicks(s: string, unit: TimeUnit, tz: string | null): bigint {
  const zone = tz === null || tz === 'UTC' || tz === '+00:00' ? null : getZone(tz);
  let p = parseTimestamp(s, zone);
  if (typeof p === 'string') {
    const m = p;
    const trimmed = s.trim();
    if (trimmed !== s) p = parseTimestamp(trimmed, zone);
    if (typeof p === 'string') throw arrowErr(`Parser error: ${m}`);
  }
  const ns = toNanos(p);
  if (unit === 'Nanosecond') {
    if (ns > I64_MAX || ns < I64_MIN) { const day = Math.floor(p.sec / 86400); throw castErr(`Overflow converting ${formatDate(day)} ${formatTime(p.sec - day * 86400, p.nanos)} to Nanosecond. ${NANO_RANGE.slice(14)}`); }
    return ns;
  }
  return floorDivBig(ns, TICK_NS[unit]);
}

/** The bytes of a text. For short ones Node shares memory between them, which `TextEncoder` does not. */
const utf8 = (s: string): Uint8Array => { const b = Buffer.from(s); return new Uint8Array(b.buffer, b.byteOffset, b.length); };

function fromText(v: Vector, t: DataType, opts: CastOptions): Vector {
  const n = v.length, d = v.data as string[], valid = v.validity;
  const fail = (x: Raw): Error => castErr(`Cannot cast string '${x as string}' to value of ${typeToString(t)} type`);
  switch (t.kind) {
    case 'Boolean': return each(v, t, opts, (x) => { const s = (x as string).toLowerCase().trim(); return TRUE.has(s) ? true : FALSE.has(s) ? false : undefined; }, (x) => castErr(`Cannot cast value '${(x as string).toLowerCase().trim()}' to value of Boolean type`));
    case 'Int8': case 'Int16': case 'Int32': case 'Int64': case 'UInt8': case 'UInt16': case 'UInt32': case 'UInt64':
      return each(v, t, opts, (x) => { const r = parseInteger(x as string); return r === null || !fitsInt(t, r) ? undefined : r; }, fail);
    case 'Float16': case 'Float32': case 'Float64': {
      const out = allocNum(storageOf(t), n);
      let nulls: Uint8Array | null = null;
      for (let i = 0; i < n; i++) {
        if (valid !== null && valid[i] === 0) continue;
        const r = parseFloatStrict(d[i]!);
        if (r === null) { if (!opts.safe) throw fail(d[i]!); nulls ??= new Uint8Array(n).fill(1); nulls[i] = 0; } else out[i] = t.kind === 'Float16' ? f16round(r) : r;
      }
      return new Vector(t, n, out, andValidity(valid, nulls));
    }
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': {
      checkDecimalType(t);
      return each(v, t, opts, (x) => {
        const r = parseDecimal(x as string, t.precision, t.scale);
        if (r === null || r === undefined) { if (opts.safe) return undefined; throw castErr(`Cannot cast string '${x as string}' to value of ${t.kind}(${t.precision}, ${t.scale}) type: ${r === null ? 'invalid decimal format' : 'value does not fit'}`); }
        return r;
      }, fail);
    }
    case 'Date32': return each(v, t, opts, (x) => parseDate(x as string) ?? undefined, fail);
    case 'Date64': return each(v, t, opts, (x) => {
      const s = x as string;
      const p = s.trim().length > 10 ? parseTimestamp(s.trim()) : null;
      if (p !== null) return typeof p === 'string' ? undefined : p.sec * 1000 + Math.floor(p.nanos / 1e6);
      const y = parseDate(s); return y === null ? undefined : y * 86400000;
    }, fail);
    case 'Time32': case 'Time64': { const ns = TICK_NS[t.unit]; return each(v, t, opts, (x) => { const r = parseTime(x as string); if (r !== null) return norm(r / ns); const i = parseInteger(x as string); return i === null || !fitsInt(t.kind === 'Time32' ? D.Int32 : D.Int64, i) ? undefined : i; }, fail); }
    case 'Timestamp': return each(v, t, opts, (x) => norm(textToTicks(x as string, t.unit, t.tz)), fail);
    case 'Interval': return each(v, t, opts, (x) => {
      const iv = parseInterval(x as string, t.unit === 'YearMonth' ? 'Year' : t.unit === 'DayTime' ? 'Day' : 'Month');
      if (t.unit === 'MonthDayNano') return iv;
      if (t.unit === 'YearMonth') { if (iv.days !== 0 || iv.nanos !== 0n) throw castErr(`Cannot cast ${x as string} to IntervalYearMonth. Only year and month fields are allowed.`); return iv; }
      if (iv.nanos % 1_000_000n !== 0n) throw castErr(`Cannot cast ${x as string} to IntervalDayTime because the nanos part isn't multiple of milliseconds`);
      return new IntervalValue(0, iv.months * 30 + iv.days, iv.nanos);
    }, fail);
    // As arrow 60.2 does: a whole number counts units, other text is read like an interval of days and less.
    case 'Duration': { const ns = TICK_NS[t.unit]; return each(v, t, opts, (x) => {
      const i = parseInteger(x as string);
      if (i !== null) return fitsInt(D.Int64, i) ? norm(BigInt(i)) : undefined;
      let iv: IntervalValue;
      try { iv = parseInterval(x as string, t.unit); } catch (e) { if (e instanceof DataFusionError) return undefined; throw e; }
      if (iv.months !== 0) throw arrowErr('Compute error: Cannot convert interval containing non-zero months to duration');
      const ticks = (BigInt(iv.days) * NS_PER_DAY + iv.nanos) / ns;
      return fitsInt(D.Int64, ticks) ? norm(ticks) : undefined;
    }, fail); }
    case 'Binary': case 'LargeBinary': case 'BinaryView': case 'FixedSizeBinary': {
      const out = new Array<Uint8Array>(n);
      for (let i = 0; i < n; i++) { out[i] = valid !== null && valid[i] === 0 ? EMPTY_BYTES : utf8(d[i]!); if (t.kind === 'FixedSizeBinary' && (valid === null || valid[i] === 1) && out[i]!.length !== t.size) throw arrowErr(`Invalid argument error: Byte slice has incorrect length: expected ${t.size}, got ${out[i]!.length}`); }
      return new Vector(t, n, out, valid);
    }
    default: throw unsupported(v.type, t);
  }
}

function temporal(v: Vector, t: DataType, opts: CastOptions): Vector {
  const f = v.type, n = v.length, valid = v.validity;
  const val = (i: number): number | bigint => v.get(i) as number | bigint;
  const over = (x: Raw, m: bigint): Error => arrowErr(`Arithmetic overflow: Overflow happened on: ${String(x)} * ${m}`);
  /** Multiplies ticks up or divides them down (toward zero). */
  const rescale = (x: number | bigint, from: bigint, to: bigint): number | bigint | undefined => {
    if (from === to) return x;
    if (from > to) { const m = from / to; if (typeof x === 'number') { const y = x * Number(m); if (Math.abs(y) <= MAX_SAFE) return y; } const y = BigInt(x) * m; if (y > I64_MAX || y < I64_MIN) { if (opts.safe) return undefined; throw over(x, m); } return y; }
    return typeof x === 'number' ? Math.trunc(x / Number(to / from)) + 0 : x / (to / from);
  };
  const map = (g: (x: number | bigint) => number | bigint | undefined): Vector => {
    if (opts.safe) return each(v, t, opts, (x) => { const y = g(x as number); return typeof y === 'bigint' ? norm(y) : y; }, () => unsupported(f, t));
    if (storageOf(t) === 'wide') return mapWide(t, n, valid, (i) => g(val(i))!);
    return each(v, t, opts, (x) => { const y = g(x as number); return typeof y === 'bigint' ? norm(y) : y; }, (x) => castErr(`Can't cast value ${String(x)} to type ${typeToString(t)}`));
  };
  const DAY_IN = (u: TimeUnit): bigint => NS_PER_DAY / TICK_NS[u];
  switch (f.kind) {
    case 'Timestamp': {
      if (t.kind === 'Timestamp') return tsToTs(v, f, t, opts, rescale);
      if (t.kind === 'Date32' || t.kind === 'Date64') {
        const zone = f.tz === null ? null : getZone(f.tz), sec = NS_PER_SEC / TICK_NS[f.unit], day = DAY_IN(f.unit), per = t.kind === 'Date32' ? 1 : 86400000;
        // With a zone the instant has to be in the calendar, without one its day only has to fit the type.
        const [first, last] = zone ? [MIN_DAY, MAX_DAY] : t.kind === 'Date32' ? [-2147483648, 2147483647] : [-Infinity, Infinity];
        const outside = (x: number | bigint): undefined => {
          if (opts.safe) return undefined;
          throw arrowErr(`Cast error: Cannot convert arrow_array::types::Timestamp${f.unit}Type ${x} to ${t.kind}`);
        };
        return map((x) => {
          if (typeof x === 'number') {
            let y = x;
            if (zone) {
              const d = Math.floor(x / Number(day));
              if (d < first || d > last) return outside(x);
              y += zone.offsetAtUtc(Math.floor(x / Number(sec))) * Number(sec);
            }
            const d = Math.floor(y / Number(day));
            if (d < first || d > last) return outside(x);
            const ms = d * per;
            return Math.abs(ms) <= MAX_SAFE ? ms : BigInt(d) * BigInt(per);
          }
          let d = floorDivBig(x, day);
          if (d < first || d > last) return outside(x);
          if (zone) d = floorDivBig(x + BigInt(zone.offsetAtUtc(Number(floorDivBig(x, sec)))) * sec, day);
          const y = d * BigInt(per);
          return y > I64_MAX || y < I64_MIN ? outside(x) : t.kind === 'Date32' ? Number(y) : y;
        });
      }
      if (t.kind === 'Time32' || t.kind === 'Time64') {
        const zone = f.tz === null ? null : getZone(f.tz), sec = NS_PER_SEC / TICK_NS[f.unit], day = DAY_IN(f.unit), out = TICK_NS[t.unit];
        return map((x0) => { let x = BigInt(x0); if (zone) x += BigInt(zone.offsetAtUtc(Number(floorDivBig(x, sec)))) * sec; const r = x - floorDivBig(x, day) * day; return (r * TICK_NS[f.unit]) / out; });
      }
      break;
    }
    case 'Date32':
      if (t.kind === 'Date64') return map((x) => (x as number) * 86400000);
      if (t.kind === 'Timestamp') { return castVector(castDays(v, D.Timestamp(t.unit), DAY_IN(t.unit), opts, over), t, opts); }
      if (isInteger(t)) return castVector(v.withType(D.Int32), t, opts);
      break;
    case 'Date64':
      if (t.kind === 'Date32') return each(v, t, opts, (x) => { const d = Number(BigInt(x as number) / 86400000n); return fitsInt(D.Int32, d) ? d : undefined; }, (x) => castErr(`Cannot cast Date64 value ${String(x)} to Date32 without overflow`));
      if (t.kind === 'Timestamp') return tsToTs(v, D.Timestamp('Millisecond'), t, opts, rescale);
      if (isInteger(t)) return castVector(v.withType(D.Int64), t, opts);
      break;
    case 'Time32': case 'Time64':
      if (t.kind === 'Time32' || t.kind === 'Time64') { const a = TICK_NS[f.unit], b = TICK_NS[t.unit]; return map((x) => rescale(x, a, b)); }
      if (isInteger(t)) return castVector(v.withType(f.kind === 'Time32' ? D.Int32 : D.Int64), t, opts);
      break;
    case 'Duration':
      if (t.kind === 'Duration') { const a = TICK_NS[f.unit], b = TICK_NS[t.unit]; return map((x) => rescale(x, a, b)); }
      if (t.kind === 'Interval') return each(v, t, opts, (x) => { const ns = BigInt(x as number) * TICK_NS[f.unit]; return ns > I64_MAX || ns < I64_MIN ? undefined : new IntervalValue(0, 0, ns); }, (x) => arrowErr(`Compute error: Cannot cast to Interval(MonthDayNano). Overflowing on ${String(x)}`));
      break;
    case 'Interval':
      if (t.kind === 'Interval') return v.withType(t);
      if (t.kind === 'Duration') return each(v, t, opts, (x) => { const iv = x as IntervalValue; return iv.months === 0 && iv.days === 0 ? norm(iv.nanos / TICK_NS[t.unit]) : undefined; }, () => arrowErr('Compute error: Cannot convert interval containing non-zero months or days to duration'));
      break;
    default:
      if (isNumeric(f)) {
        const i32 = t.kind === 'Date32' || t.kind === 'Time32' || t.kind === 'Interval';
        if (t.kind === 'Interval') return each(v, t, opts, (x) => new IntervalValue(x as number, 0, 0n), () => unsupported(f, t));
        if (t.kind === 'Date64' && f.kind === 'Int32') return castVector(v.withType(D.Date32), t, opts);
        const w = castVector(v, i32 ? D.Int32 : D.Int64, opts);
        return w.withType(t);
      }
  }
  throw unsupported(f, t);
}
function castDays(v: Vector, t: DataType, m: bigint, opts: CastOptions, over: (x: Raw, m: bigint) => Error): Vector {
  const g = (x: number): number | bigint | undefined => { const y = x * Number(m); if (Math.abs(y) <= MAX_SAFE) return y; const b = BigInt(x) * m; if (b > I64_MAX || b < I64_MIN) { if (opts.safe) return undefined; throw over(x, m); } return b; };
  if (opts.safe) return each(v, t, opts, (x) => g(x as number), () => over(0, m));
  const d = v.data as Int32Array;
  return mapWide(t, v.length, v.validity, (i) => g(d[i]!)!);
}
/** Seconds of the first and the last moment that chrono, the library that Arrow uses, has a date for. */
const CHRONO_MIN = -8_334_601_228_800, CHRONO_MAX = 8_210_266_876_799;
function tsToTs(v: Vector, f: TimestampType, t: TimestampType, opts: CastOptions, rescale: (x: number | bigint, a: bigint, b: bigint) => number | bigint | undefined): Vector {
  const a = TICK_NS[f.unit], b = TICK_NS[t.unit], n = v.length;
  let out = a === b ? v.withType(t) : opts.safe ? each(v, t, opts, (x) => rescale(x as number, a, b), () => unsupported(f, t)) : mapWide(t, n, v.validity, (i) => rescale(v.get(i) as number, a, b)!);
  if (f.tz === null && t.tz !== null) {
    const zone = getZone(t.tz), per = NS_PER_SEC / b;
    const src = out;
    const g = (i: number): number | bigint | undefined => {
      const x = BigInt(src.get(i) as number), sec = Number(floorDivBig(x, per));
      if (sec < CHRONO_MIN || sec > CHRONO_MAX) return undefined;
      const y = x - BigInt(resolveLocal(zone, sec)) * per;
      return y < I64_MIN || y > I64_MAX ? undefined : norm(y);
    }, bad = (): Error => castErr('Cannot cast timezone to different timezone');
    out = opts.safe ? each(src, t, opts, (_, i) => g(i), bad) : mapWide(t, n, src.validity, (i) => { const y = g(i); if (y === undefined) throw bad(); return y; });
  }
  return out;
}

function castList(v: Vector, t: DataType, opts: CastOptions): Vector {
  const f = v.type;
  if (isList(f) && isList(t)) {
    if (t.kind === 'FixedSizeList') {
      const size = t.size, o = v.offsets!;
      let ok = true;
      for (let i = 0; i < v.length; i++) if (v.isValid(i) && o[i + 1]! - o[i]! !== size) { ok = false; if (!opts.safe) throw castErr(`Cannot cast to FixedSizeList(${size}): value at index ${i} has length ${o[i + 1]! - o[i]!}`); }
      if (!ok || v.validity !== null) return Vector.from(t, Array.from({ length: v.length }, (_, i) => { const x = v.get(i) as Vector | null; return x === null || x.length !== size ? null : castVector(x, t.item.type, opts); }));
      return Vector.list(t, rebase(o), castVector(v.children[0]!.slice(o[0]!, o[v.length]! - o[0]!), t.item.type, opts), v.validity);
    }
    return Vector.list(t, v.offsets!, castChild(v, t.item.type, opts), v.validity);
  }
  if (isList(t)) {
    // A plain value becomes a one-element list.
    const n = v.length, item = castVector(v, t.item.type, opts), offsets = new Int32Array(n + 1);
    if (t.kind === 'FixedSizeList' && t.size !== 1) throw castErr(`Cannot cast ${typeToString(f)} to ${typeToString(t)}`);
    for (let i = 0; i <= n; i++) offsets[i] = i;
    return Vector.list(t, offsets, item, null);
  }
  if (f.kind === 'FixedSizeList' && f.size === 1) return castVector(v.children[0]!.slice(v.offsets![0]!, v.length), t, opts);
  throw unsupported(f, t);
}
function castChild(v: Vector, t: DataType, opts: CastOptions): Vector {
  // Only convert elements that some list covers, so hidden values cannot raise errors.
  const o = v.offsets!, lo = o[0]!, hi = o[v.length]!, c = v.children[0]!;
  if (typeEquals(c.type, t)) return c.withType(t);
  if (lo === 0 && hi === c.length) return castVector(c, t, opts);
  const part = castVector(c.slice(lo, hi - lo), t, opts);
  if (lo === 0) return part;
  const pad = new Int32Array(hi).fill(-1);
  for (let i = lo; i < hi; i++) pad[i] = i - lo;
  return part.take(pad, true);
}
const rebase = (o: Int32Array): Int32Array => (o[0] === 0 ? o : o.map((x) => x - o[0]!));

/** Struct casts match fields by name when any name is shared, filling the rest with nulls; otherwise by position. */
export function castStruct(v: Vector, t: StructType, opts: CastOptions): Vector {
  const f = v.type as StructType, n = v.length;
  const shared = t.fields.some((x) => f.fields.some((y) => y.name === x.name));
  if (!shared && f.fields.length !== t.fields.length) throw planErr(`Cannot cast struct with ${f.fields.length} fields to ${t.fields.length} fields because there is no field name overlap`);
  const kids = t.fields.map((x, i) => {
    const k = shared ? f.fields.findIndex((y) => y.name === x.name) : i;
    if (k < 0) return Vector.nulls(x.type, n);
    try { return castVector(v.children[k]!, x.type, opts); } catch (e) { throw e instanceof DataFusionError ? e.context(`While casting struct field '${x.name}'`) : e; }
  });
  return Vector.struct(t, kids, n, v.validity);
}
function castMap(v: Vector, t: MapType, opts: CastOptions): Vector {
  const e = v.children[0]!, ft = t.entries.type as StructType;
  const kids = ft.fields.map((x, i) => castVector(e.children[i]!, x.type, opts));
  return Vector.list(t, v.offsets!, Vector.struct(ft, kids, e.length, e.validity), v.validity);
}
export { checkNanoRange, elementField };
export type { ListType };
