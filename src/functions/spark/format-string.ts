/* `format_string`, which writes values the way `java.util.Formatter` does. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, debugStr, debugType, intWidth, isInteger, isNumeric, isString, isTemporal, typeToString, unitPerSecond, type DataType, type DecimalType } from '../../arrow/datatype.ts';
import { Scalar, Vector, type Datum, type Raw } from '../../arrow/vector.ts';
import { scalarText } from '../../logical/expr.ts';
import { DataFusionError, execErr, planErr } from '../../util/errors.ts';
import { log10 } from '../../util/libm.ts';
import { cmpNaN, pow10, rustFloat } from '../../util/num.ts';
import { DAY_SECONDS, NS_PER_DAY, strftime } from '../../util/time.ts';
import { sig, signature } from '../signature.ts';
import { cells, type Int } from '../string.ts';
import type { ScalarFunction } from '../types.ts';

/** What follows a `%`. Width and precision are null when left out. */
interface Spec {
  /** `#`, `0`, `-`, space, `+`, `,` and `(`. */
  readonly flags: ReadonlySet<string>;
  readonly width: number | null;
  readonly precision: number | null;
  /** The letter of the conversion. For times, `time` holds the second letter. */
  readonly kind: string;
  readonly time: string;
}
type Show = (v: Raw) => string;

// -------------------------------------------------------------------------------------------------------------- parsing

const NAMES: Readonly<Record<string, string>> = {
  b: 'BooleanLower', B: 'BooleanUpper', h: 'HexHashLower', H: 'HexHashUpper', s: 'StringLower', S: 'StringUpper', c: 'CharLower', C: 'CharUpper', d: 'DecInt', o: 'OctInt', x: 'HexIntLower',
  X: 'HexIntUpper', e: 'SciFloatLower', E: 'SciFloatUpper', f: 'DecFloatLower', g: 'CompactFloatLower', G: 'CompactFloatUpper', a: 'HexFloatLower', A: 'HexFloatUpper', t: 'TimeLower', T: 'TimeUpper',
};
/** The letters behind `%t`, as formats of `strftime`. The empty ones are computed. */
const TIMES: Readonly<Record<string, string>> = {
  H: '%H', I: '%I', k: '%-H', l: '%-I', M: '%M', S: '%S', L: '%3f', N: '%f', p: '%P', z: '+0000', Z: 'UTC', s: '', Q: '', B: '%B', b: '%b', h: '%b', A: '%A', a: '%a', C: '%C', Y: '%Y', y: '%y', j: '%j', m: '%m',
  d: '%d', e: '%-d', R: '%H:%M', T: '%H:%M:%S', r: '%I:%M:%S %p', D: '%m/%d/%y', F: '%Y-%m-%d', c: '%a %b %d %H:%M:%S UTC %Y',
};
/** Kinds of conversion by what they accept, and what an error calls that. */
const ACCEPTS: readonly (readonly [letters: string, name: string, ok: (t: DataType) => boolean])[] = [
  ['bB', 'boolean', (t) => t.kind === 'Boolean'], ['cC', 'char', isInteger], ['doxX', 'integer', isInteger], ['eEfgGaA', 'float', isNumeric], ['tT', 'time', isTemporal],
];
const POSITION = /([1-9]\d*)?\$/y, SPEC = /([-#0 +,(]*)([1-9]\d*)?(?:\.(\d*))?/y;
/** A number that wraps around as a 32-bit integer does. */
const int32 = (digits: string | undefined): number | null => { if (!digits) return null; let n = 0; for (const c of digits) n = (Math.imul(n, 10) + Number(c)) | 0; return n; };

/** Reads what stands behind `%` at `at`. Gives it with the position after it. */
function parseSpec(fmt: string, at: number, type: DataType): [Spec, number] {
  SPEC.lastIndex = at;
  const [all, written, width, precision] = SPEC.exec(fmt)!, flags = new Set<string>();
  for (const f of written!) {
    if (f === '0' && flags.has('-')) throw execErr("Invalid flag combination: '0' and '-'");
    if ((f === ' ' && flags.has('+')) || (f === '+' && flags.has(' '))) throw execErr("Invalid flag combination: '+' and ' '");
    flags.add(f);
  }
  const p = at + all.length, kind = fmt[p] ?? '', isTime = kind === 't' || kind === 'T', time = isTime ? String.fromCodePoint(...[fmt.codePointAt(p + 1)].filter((c) => c !== undefined)) : '';
  if (!Object.hasOwn(NAMES, kind)) throw planErr(`Invalid conversion type: ${p < fmt.length ? `Some(${debugChar(String.fromCodePoint(fmt.codePointAt(p)!))})` : 'None'}`);
  if (isTime && !Object.hasOwn(TIMES, time)) throw execErr(`Invalid time format: ${time === '' ? fmt.slice(p) : time}`);
  for (const [letters, name, ok] of ACCEPTS) if (letters.includes(kind) && !ok(type)) throw execErr(`Invalid argument type for ${name} conversion: ${debugType(type)}`);
  return [{ flags, width: int32(width), precision: int32(precision), kind, time }, p + (isTime ? 2 : 1)];
}
const debugChar = (c: string): string => (c === "'" ? "'\\''" : c === '"' ? `'"'` : `'${debugStr(c).slice(1, -1)}'`);
/** An error as Rust's `{:?}` prints it. */
const debugError = (e: DataFusionError): string => `${e.code === 'PLAN' ? 'Plan' : 'Execution'}(${debugStr(e.detail)})`;

type Part = string | { readonly arg: number; readonly show: Show };
/** Splits a format into text and conversions of the arguments, whose types are given. */
function parse(fmt: string, types: readonly DataType[]): Part[] {
  const out: Part[] = [];
  let at = 0, next = 0, last = -1;
  while (at < fmt.length) {
    const p = fmt.indexOf('%', at);
    if (p < 0) { out.push(fmt.slice(at)); break; }
    if (p > at) out.push(fmt.slice(at, p));
    at = p + 1;
    const c = fmt[at];
    if (c === '%' || c === 'n') { out.push(c === '%' ? '%' : '\n'); at++; continue; }
    let arg: number, spec: Spec;
    if (c === '<') {
      if (last < 0) throw execErr('No previous argument to reference');
      arg = last;
      [spec, at] = parseSpec(fmt, at + 1, types[arg]!);
    } else {
      POSITION.lastIndex = at;
      const position = POSITION.exec(fmt);
      if (position !== null && position[1] === undefined) throw execErr('Invalid numeric parameter');
      arg = position === null ? next++ : int32(position[1])! - 1;
      if (position !== null) at += position[0].length;
      if (arg < 0 || arg >= types.length) throw execErr(`Argument index ${arg + 1} is out of bounds`);
      try { [spec, at] = parseSpec(fmt, at, types[arg]!); } catch (e) { throw e instanceof DataFusionError ? execErr(`${debugError(e)}, format string: ${debugStr(fmt)}`) : e; }
      last = arg;
    }
    out.push({ arg, show: shower(spec, types[arg]!) });
  }
  return out;
}

// --------------------------------------------------------------------------------------------------- padding and signs

/** Widths and precisions count bytes. */
const sizeOf = (s: string): number => Buffer.byteLength(s);
const upperAscii = (s: string): string => s.replace(/[a-z]+/g, (x) => x.toUpperCase());
const pad = (s: string, { width, flags }: Spec): string => {
  const missing = width === null ? 0 : width - sizeOf(s);
  return missing <= 0 ? s : flags.has('-') ? s + ' '.repeat(missing) : ' '.repeat(missing) + s;
};
function truncated(s: string, size: number): string {
  if (sizeOf(s) <= size) return s;
  let out = '';
  for (const c of s) { size -= sizeOf(c); if (size < 0) break; out += c; }
  return out;
}
/** Shows a text cut to the precision. Upper case conversions change ASCII letters only. */
function texts(spec: Spec): (s: string) => string {
  const { kind, width, precision } = spec, upper = kind < 'a';
  if (width === null && precision === null) return upper ? upperAscii : (s) => s;
  return (s) => { const t = upper ? upperAscii(s) : s; return pad(precision === null ? t : truncated(t, precision), spec); };
}
/** Puts a sign or parentheses around a number, and fills up to the width. */
function signed(spec: Spec, negative: boolean, number: string, zeros = true): string {
  const { flags, width } = spec, parens = negative && flags.has('(');
  const before = parens ? '(' : negative ? '-' : flags.has(' ') ? ' ' : flags.has('+') ? '+' : '', after = parens ? ')' : '';
  if (width === null) return before + number + after;
  if (zeros && flags.has('0') && !flags.has('-')) return before + '0'.repeat(Math.max(0, width - before.length - number.length - after.length)) + number + after;
  return pad(before + number + after, spec);
}
/** Commas between the thousands of the integer part. */
function grouped(s: string): string { const dot = s.indexOf('.'), end = dot < 0 ? s.length : dot; return s.slice(0, end).replace(/\B(?=(?:.{3})+$)/g, ',') + s.slice(end); }
const trimZeros = (s: string): string => (s.includes('.') ? s.replace(/0+$/, '') : s);

// -------------------------------------------------------------------------------------------------------------- integers

function integers(spec: Spec, type: DataType): Show {
  const { flags, kind, width } = spec, bits = intWidth(type), isSigned = !type.kind.startsWith('U');
  switch (kind) {
    case 'd': {
      if (width === null && flags.size === 0) return String;
      // Unsigned numbers never get a sign.
      const own = isSigned ? spec : { ...spec, flags: new Set([...flags].filter((f) => f !== '+' && f !== ' ')) };
      return (v) => {
        const negative = (v as Int) < 0, s = String(v), digits = negative ? s.slice(1) : s;
        return signed(own, negative, flags.has(',') ? grouped(digits) : digits);
      };
    }
    case 'x': case 'X': case 'o': {
      const mark = !flags.has('#') ? '' : kind === 'o' ? '0' : `0${kind}`;
      return (v) => {
        const s = ((v as Int) < 0 ? BigInt.asUintN(bits, BigInt(v as Int)) : (v as Int)).toString(kind === 'o' ? 8 : 16), digits = kind === 'X' ? s.toUpperCase() : s;
        return flags.has('0') && !flags.has('-') ? mark + digits.padStart((width ?? 0) - mark.length, '0') : pad(mark + digits, spec);
      };
    }
    default: return (v) => {
      const x = v as Int, hex = `0x${x.toString(16)}`;
      if (x < 0 || x > 0xffffffff) throw execErr(`invalid Unicode scalar value for %c: ${isSigned ? x : hex}`);
      if (x > 0x10ffff || (x >= 0xd800 && x <= 0xdfff)) throw execErr(`invalid Unicode scalar value for %c: ${hex}`);
      const c = String.fromCodePoint(Number(x));
      return pad(kind === 'C' ? upperAscii(c) : c, spec);
    };
  }
}

// ---------------------------------------------------------------------------------------------------------------- floats

const wide = new DataView(new ArrayBuffer(8));
/** A positive number with a fixed number of decimals. Its exact value counts, and halves go to the even digit. */
function fixed(x: number, digits: number): string {
  if (!Number.isFinite(x)) return rustFloat(x);
  if (digits <= 100 && x < 1e21) {
    const s = x.toFixed(digits), half = x * 2 ** (digits + 1);
    // `toFixed` rounds halves up. Only a number with exactly one more binary digit than decimals asked for is one.
    return half % 2 === 1 && Number(s.at(-1)) % 2 === 1 ? s.slice(0, -1) + (Number(s.at(-1)) - 1) : s;
  }
  const [, exponent, mantissa] = floatParts(x), m = exponent === 0 ? mantissa : mantissa | (1n << 52n), shift = Math.max(exponent, 1) - 1075;
  if (shift >= 0) return digits > 0 ? `${m << BigInt(shift)}.${'0'.repeat(digits)}` : String(m << BigInt(shift));
  const unit = 1n << BigInt(-shift), all = m * pow10(digits), q = all / unit, twice = (all % unit) * 2n;
  return showDecimal(twice > unit || (twice === unit && q % 2n === 1n) ? q + 1n : q, digits);
}
const showDecimal = (v: bigint, scale: number): string => { const s = String(v).padStart(scale + 1, '0'); return scale === 0 ? s : `${s.slice(0, -scale)}.${s.slice(-scale)}`; };
/** Sign, exponent and mantissa as they are stored. */
function floatParts(x: number): [negative: boolean, exponent: number, mantissa: bigint] {
  wide.setFloat64(0, x);
  const bits = wide.getBigUint64(0);
  return [bits >> 63n === 1n, Number((bits >> 52n) & 0x7ffn), bits & 0xfffffffffffffn];
}
const isNegative = (x: number): boolean => x < 0 || Object.is(x, -0) || (x !== x && cmpNaN(x, NaN) < 0);
const tenTo = (e: number): number => Number(`1e${e}`);
/** The decimal exponent, or the least and greatest 32-bit integers for zero and infinity. */
const exponentOf = (x: number): number => { const e = Math.floor(log10(x)); return e === e ? Math.min(Math.max(e, -2147483648), 2147483647) : 0; };
const showExponent = (e: number): string => (e < 0 ? '-' : '+') + String(Math.abs(e)).padStart(2, '0');
function checkGrouping({ flags, kind }: Spec): void {
  if (flags.has(',') && (kind === 'e' || kind === 'E')) throw execErr(`Grouping separator ',' flag is not compatible with scientific notation conversion '${kind}'`);
}

function floats(spec: Spec): Show {
  const { flags, kind } = spec;
  if (kind === 'a' || kind === 'A') return hexFloats(spec);
  const upper = kind < 'a', compact = kind === 'g' || kind === 'G';
  return (v) => {
    checkGrouping(spec);
    const x = v as number, negative = isNegative(x);
    if (!Number.isFinite(x)) { const name = x !== x ? 'NaN' : 'Infinity'; return signed(spec, negative, upper ? name.toUpperCase() : name, false); }
    let abs = Math.abs(x), precision = spec.precision ?? 6, exponent = exponentOf(abs), scientific = kind === 'e' || kind === 'E';
    if (compact) {
      precision ||= 1;
      // The precision counts digits, so rounding comes first: it may change the exponent.
      const factor = tenTo((precision - 1 - exponent) | 0);
      abs = Math.round(abs * factor) / factor;
      exponent = exponentOf(abs);
      scientific = exponent < -4 || exponent >= precision;
      precision -= scientific ? 1 : 1 + exponent;
    }
    let number = fixed(scientific ? abs / tenTo(exponent) : abs, precision);
    if (compact) number = trimZeros(number);
    if (scientific) number += (upper ? 'E' : 'e') + showExponent(exponent);
    else if (flags.has(',')) number = grouped(number);
    return signed(spec, negative, flags.has('#') && !number.includes('.') ? `${number}.` : number);
  };
}

/** Hexadecimal digits of the mantissa and a binary exponent. */
function hexFloats(spec: Spec): Show {
  const { flags, width, precision, kind } = spec, BITS = 52;
  const digits = (value: number): string => {
    // Numbers below the smallest normal one are scaled up when not all their digits are shown.
    let [, exponent, mantissa] = floatParts(value), scaled = 0;
    if (exponent === 0 && precision !== null && precision < 13) { scaled = 54; [, exponent, mantissa] = floatParts(value * 2 ** 54); }
    const tiny = exponent === 0, power = (tiny ? 1 : exponent) - 1023 - scaled;
    const keep = precision === 0 ? 1 : precision, drop = keep === null ? 0 : BITS - keep * 4;
    if (drop > 0) {
      const d = BigInt(drop), q = mantissa >> d, rest = mantissa & ((1n << d) - 1n), half = 1n << (d - 1n);
      mantissa = (rest > half || (rest === half && q % 2n === 1n) ? q + 1n : q) << d;
    }
    const hex = mantissa.toString(16);
    if (tiny) return `0x0.${hex.padStart(13, '0')}p${power}`;
    return `0x1.${keep === null ? hex.replace(/(?!^)0+$/, '') : hex.padEnd(keep, '0').slice(0, keep)}p${power}`;
  };
  return (v) => {
    const x = v as number, sign = isNegative(x) ? '-' : flags.has('+') ? '+' : flags.has(' ') ? ' ' : '', case_ = kind === 'A' ? upperAscii : (s: string) => s;
    if (x !== x) return pad(case_('NaN'), spec);
    if (!Number.isFinite(x)) return pad(case_(`${sign}Infinity`), spec);
    const number = x === 0 ? '0x0.0p0' : digits(Math.abs(x)), missing = (width ?? 0) - sign.length - number.length;
    if (!flags.has('0') || flags.has('-') || missing <= 0) return pad(case_(sign + number), spec);
    return case_(`${sign}0x${'0'.repeat(missing)}${number.slice(2)}`);
  };
}

// -------------------------------------------------------------------------------------------------------------- decimals

/** A decimal as the `bigdecimal` crate prints it: zero has no decimals, and many leading zeros become an exponent. */
function plainDecimal(v: bigint, scale: number): string {
  if (v === 0n) return '0';
  const s = String(v);
  return scale - s.length > 5 ? `${s[0]}${s.length > 1 ? `.${s.slice(1)}` : ''}E${s.length - scale - 1}` : showDecimal(v, scale);
}
function roundDecimal(v: bigint, scale: number, to: number): string {
  if (to >= scale) return plainDecimal(v * pow10(to - scale), to);
  const unit = pow10(scale - to), q = v / unit, twice = (v % unit) * 2n;
  return plainDecimal(twice > unit || (twice === unit && q % 2n === 1n) ? q + 1n : q, to);
}
function decimals(spec: Spec, { scale }: DecimalType): Show {
  const { flags, kind } = spec, upper = kind < 'a', compact = kind === 'g' || kind === 'G';
  const trim = (s: string): string => (compact ? trimZeros(s) : s);
  const scientific = (x: number, digits: number): string => {
    if (x === 0) return `0${upper ? 'E' : 'e'}+00`;
    const e = exponentOf(x);
    return trim(fixed(x / tenTo(e), Math.max(digits, 0))) + (upper ? 'E' : 'e') + showExponent(e);
  };
  const plain = (v: bigint, digits: number): string => { const s = digits > 0 ? trim(roundDecimal(v, scale, digits)) : roundDecimal(v, scale, 0); return flags.has(',') ? grouped(s) : s; };
  return (raw) => {
    checkGrouping(spec);
    const v = BigInt(raw as Int), abs = v < 0n ? -v : v, precision = spec.precision ?? 6, x = Number(`${abs}e${-scale}`);
    let number: string;
    if (kind === 'f') number = plain(abs, precision);
    else if (!compact) number = scientific(x, precision);
    else { const digits = precision || 1, log = log10(x); number = log < -4 || log >= digits ? scientific(x, digits - 1) : plain(abs, digits - 1 - Math.floor(log)); }
    return signed(spec, v < 0n, number);
  };
}

// ----------------------------------------------------------------------------------------------------------------- times

/** One part of a time in UTC. Neither width nor precision apply. */
function times({ kind, time }: Spec, type: DataType): Show {
  const unit = type.kind === 'Date32' || type.kind === 'Date64' ? NS_PER_DAY : 1_000_000_000n / BigInt(unitPerSecond((type as { unit: 'Second' }).unit)), pattern = TIMES[time]!;
  return (v) => {
    const total = BigInt.asIntN(64, BigInt(v as Int) * unit), nanos = Number(total % 1_000_000_000n), sec = Number(total / 1_000_000_000n);
    if (nanos < 0) throw execErr(`Invalid timestamp: ${total}`);
    if (pattern === '') return String(time === 's' ? sec : sec * 1000 + Math.trunc(nanos / 1e6));
    const days = Math.floor(sec / DAY_SECONDS), s = strftime(pattern, { days, secOfDay: sec - days * DAY_SECONDS, nanos, offset: 0, zoneName: null, epochSec: sec });
    return kind === 'T' ? s.toUpperCase() : s;
  };
}

// ------------------------------------------------------------------------------------------------------------- the function

/** Rust's name of a type with a time unit. */
const timeName = (t: DataType): string => { const s = t.kind + ('unit' in t ? t.unit : ''); return s === 'TimestampMicrosecond' ? 'timestampmicrosecond' : s; };
/** Which conversions a type has besides that to text, and the function for them. */
function conversionsOf(t: DataType): readonly [letters: string, name: string, make?: (spec: Spec) => Show] | null {
  switch (t.kind) {
    case 'Boolean': return ['bB', 'boolean array', (s) => { const show = texts(s); return (v) => show(v ? 'true' : 'false'); }];
    case 'Int8': case 'Int16': case 'Int32': case 'Int64': case 'UInt8': case 'UInt16': case 'UInt32': case 'UInt64': return ['doxXcC', t.kind, (s) => integers(s, t)];
    case 'Float16': case 'Float32': case 'Float64': return ['eEfgGaA', t.kind, floats];
    case 'Decimal128': case 'Decimal256': return ['eEfgG', t.kind, (s) => decimals(s, t)];
    case 'Utf8': case 'LargeUtf8': return ['', t.kind];
    case 'Date32': case 'Date64': case 'Time32': case 'Time64': case 'Timestamp': return ['tT', timeName(t), (s) => times(s, t)];
    default: return null;
  }
}
/** Floats are the numbers they equal, and decimals and times the integers they are stored as. */
function textOf(t: DataType): Show {
  if (t.kind === 'Float16' || t.kind === 'Float32' || t.kind === 'Float64') return (v) => { const x = v as number; return Number.isFinite(x) || x !== x ? rustFloat(x, t.kind !== 'Float64') : x < 0 ? '-Infinity' : 'Infinity'; };
  return t.kind === 'Boolean' ? (v) => (v ? 'true' : 'false') : String;
}
function shower(spec: Spec, t: DataType): Show {
  const show = texts(spec);
  if (t.kind === 'Null' || t.kind === 'Utf8View') return (v) => show(v === null ? 'null' : (v as string));
  const found = conversionsOf(t);
  if (found === null) return (v) => { throw execErr(`Invalid scalar value: ${scalarText(new Scalar(t, v))}`); };
  const [letters, name, make] = found, none = show(t.kind === 'Boolean' ? 'false' : 'null');
  if (spec.kind === 's' || spec.kind === 'S') { const text = textOf(t); return (v) => (v === null ? none : show(text(v))); }
  if (make === undefined || !letters.includes(spec.kind)) return () => { throw execErr(`Invalid conversion type: ${NAMES[spec.kind]} for ${name}`); };
  const convert = make(spec);
  return (v) => (v === null ? none : convert(v));
}

export const formatString: ScalarFunction = {
  name: 'format_string', aliases: ['printf'], signature: signature(sig.variadicAny),
  returnType({ types: [t] }) {
    if (t!.kind !== 'Null' && !isString(t!)) throw execErr(`format_string expects the first argument to be Utf8, LargeUtf8 or Utf8View, got ${typeToString(t!)} instead`);
    return t!.kind === 'Null' ? D.Utf8 : t!;
  },
  returnField(a) { const t = formatString.returnType(a), f = a.fields[0]!; return f.type.kind === 'Null' ? f.withName('format_string').withType(t).withNullable(true) : f; },
  invoke([format, ...args], ctx) {
    const t = ctx.returnType, types = args.map((a) => a.type), get = args.map((a) => cells(a));
    const row = (parts: readonly Part[], i: number): string => { let s = ''; for (const p of parts) s += typeof p === 'string' ? p : p.show(get[p.arg]!(i)); return s; };
    if (format instanceof Scalar) {
      if (format.value === null) return Scalar.null(t);
      const parts = parse(format.value as string, types);
      if (args.every((a: Datum) => a instanceof Scalar)) return new Scalar(t, row(parts, 0));
      const out = new Array<string>(ctx.n);
      for (let i = 0; i < out.length; i++) out[i] = row(parts, i);
      return new Vector(t, ctx.n, out);
    }
    const fmt = cells(format!), parsed = new Map<string, Part[]>(), out = new Array<Raw>(ctx.n);
    for (let i = 0; i < out.length; i++) {
      const f = fmt(i) as string | null;
      if (f === null) { out[i] = null; continue; }
      let parts = parsed.get(f);
      if (parts === undefined) { parts = parse(f, types); if (parsed.size < 1000) parsed.set(f, parts); }
      out[i] = row(parts, i);
    }
    return Vector.from(t, out);
  },
};
