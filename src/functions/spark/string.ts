/* Text functions that behave as in Apache Spark. Ported from Apache DataFusion (Apache-2.0). */
import { isUtf8 } from 'node:buffer';
import { DataType as D, debugType, isString, type DataType } from '../../arrow/datatype.ts';
import { canCast } from '../../arrow/coercion.ts';
import { like } from '../../arrow/like.ts';
import { EMPTY_BYTES, Scalar, Vector, andValidity, type Datum, type Raw } from '../../arrow/vector.ts';
import { LiteralExpr, ScalarFnExpr } from '../../logical/expr.ts';
import { execErr, planErr } from '../../util/errors.ts';
import { lists } from '../array-math.ts';
import { decodeBase64, encodingFunctions } from '../encoding.ts';
import { allScalar } from '../kernels.ts';
import { exactly, implicitly, native, sig, signature, type TypeSignature } from '../signature.ts';
import { STR, cells, charCount, charIndex, mapBound, mapValues, nulls, plainText, stringFunctions as builtins, type Int } from '../string.ts';
import type { ScalarFunction } from '../types.ts';
import { formatString } from './format-string.ts';
import { ansiMode, nullableLike } from './support.ts';

type Text = string | Uint8Array;
const TEXTS = [D.Utf8, D.LargeUtf8, D.Utf8View], BYTES = [D.Binary, D.BinaryView, D.LargeBinary];
const builtin = (from: readonly ScalarFunction[], name: string): ScalarFunction => from.find((f) => f.name === name)!;
/** A function that maps its first argument, prepared with the others. The result is null exactly when an argument is. */
export const strict = (name: string, types: TypeSignature, returns: (types: readonly DataType[]) => DataType, bind: Parameters<typeof mapBound>[2], rest: Partial<ScalarFunction> = {}): ScalarFunction => ({
  name, signature: signature(types), returnType: (a) => returns(a.types), returnField: (a) => nullableLike(name, returns(a.types), a), invoke: (args, ctx) => mapBound(args, ctx, bind), ...rest,
});
export const always = (t: DataType) => (): DataType => t;
const isLarge = (t: DataType): boolean => t.kind === 'LargeBinary' || t.kind === 'LargeUtf8';

// ---------------------------------------------------------------------------------------------------- joining and picking

const CONCAT = builtin(builtins, 'concat'), CONCAT_WS = builtin(builtins, 'concat_ws');
/** Unlike the built-in function, a null argument makes the row null. */
const concat: ScalarFunction = {
  name: 'concat', signature: signature(sig.userDefined),
  coerceTypes: (types) => (types.length === 0 ? [] : CONCAT.coerceTypes!(types)),
  returnType: ({ types }) => types[0] ?? D.Utf8,
  returnField: (a) => nullableLike('concat', a.types[0] ?? D.Utf8, a),
  invoke(args, ctx) {
    if (args.length === 0) return new Scalar(D.Utf8, '');
    if (args.some((a) => a instanceof Scalar && a.value === null)) return Scalar.null(ctx.returnType);
    const out = CONCAT.invoke(args, ctx);
    if (out instanceof Scalar) return out;
    return out.withValidity(args.reduce<Uint8Array | null>((ok, a) => (a instanceof Vector && a.nullCount > 0 ? andValidity(ok, a.validBytes()) : ok), out.validity));
  },
};
function joinType(t: DataType, i: number): DataType {
  switch (t.kind) {
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return t;
    case 'List': case 'ListView': case 'FixedSizeList': return i > 0 ? D.List(t.item.withType(D.Utf8).withMetadata({})) : D.Utf8;
    case 'LargeList': case 'LargeListView': return i > 0 ? D.LargeList(t.item.withType(D.Utf8).withMetadata({})) : D.Utf8;
    default: return D.Utf8;
  }
}
/** Joins the texts of each row, those in lists included. Nulls are left out. */
function joinRows(sep: Datum, args: readonly Datum[], n: number): Vector {
  const sepAt = cells(sep), out = new Array<string | null>(n), started = new Uint8Array(n);
  for (let i = 0; i < n; i++) out[i] = sepAt(i) === null ? null : '';
  const add = (i: number, v: Raw): void => {
    if (v === null || out[i] === null) return;
    out[i] = started[i] === 1 ? out[i]! + (sepAt(i) as string) + (v as string) : (v as string);
    started[i] = 1;
  };
  for (const a of args) {
    if (isString(a.type)) { const at = cells(a); for (let i = 0; i < n; i++) add(i, at(i)); continue; }
    const { child, start, end } = lists(a, n), at = cells(child);
    for (let i = 0; i < n; i++) for (let k = start[i]!; k < end[i]!; k++) add(i, at(k));
  }
  return Vector.from(D.Utf8, out);
}
const concatWs: ScalarFunction = {
  name: 'concat_ws', signature: signature(sig.userDefined),
  coerceTypes(types) { if (types.length === 0) throw execErr('Spark `concat_ws` function requires 1 to 2147483647 arguments, got 0'); return types.map(joinType); },
  returnType: always(D.Utf8),
  returnField: ({ fields }) => fields[0]!.withName('concat_ws').withType(D.Utf8).withMetadata({}),
  invoke([sep, ...args], ctx) {
    if (args.every((a) => isString(a.type))) return CONCAT_WS.invoke([sep!, ...args], ctx);
    return allScalar(args) && sep instanceof Scalar ? Scalar.fromVector(joinRows(sep, args, 1), 0) : joinRows(sep!, args, ctx.n);
  },
};
const elt: ScalarFunction = {
  name: 'elt', signature: signature(sig.userDefined),
  coerceTypes(types) {
    if (types.length < 2) throw planErr('ELT function expects at least 2 arguments: index, value1');
    if (!canCast(types[0]!, D.Int64)) throw planErr(`ELT index must be Int64 (or castable to Int64), got ${debugType(types[0]!)}`);
    return types.map((_, i) => (i === 0 ? D.Int64 : D.Utf8));
  },
  returnType: always(D.Utf8),
  invoke([index, ...args], ctx) {
    const ansi = ansiMode(ctx.session), at = cells(index!), cols = args.map(cells);
    const pick = (i: number): Raw => {
      const k = at(i) as Int | null, c = k === null ? undefined : cols[Number(k) - 1];
      if (k !== null && c === undefined && ansi) throw execErr(`The index ${k} is out of bounds. The array has ${cols.length} elements.`);
      return c === undefined ? null : c(i);
    };
    if (index instanceof Scalar && allScalar(args)) return new Scalar(D.Utf8, pick(0));
    const out = new Array<Raw>(ctx.n);
    for (let i = 0; i < out.length; i++) out[i] = pick(i);
    return Vector.from(D.Utf8, out);
  },
};

// ------------------------------------------------------------------------------------------------------ texts and bytes

const bytes = (b: Buffer): Uint8Array => new Uint8Array(b.buffer, b.byteOffset, b.length);
const utf8 = (s: string): Uint8Array => bytes(Buffer.from(s));
/** Bytes as text. Invalid sequences become U+FFFD. */
const lossy = (b: Uint8Array): string => Buffer.from(b.buffer, b.byteOffset, b.length).toString('utf8');
const utf16 = (big: boolean, mark = '') => (s: string): Uint8Array => { const b = Buffer.from(mark + s, 'utf16le'); return bytes(big ? b.swap16() : b); };
const utf32 = (little: boolean) => (s: string): Uint8Array => {
  const out = new Uint8Array(charCount(s) * 4), view = new DataView(out.buffer);
  let at = 0;
  for (const c of s) { view.setUint32(at, c.codePointAt(0)!, little); at += 4; }
  return out;
};
const ASCII = (s: string): Uint8Array => bytes(Buffer.from(s.replace(/[^\0-\x7f]/gu, '?'), 'latin1'));
const LATIN1 = (s: string): Uint8Array => bytes(Buffer.from(s.replace(/[^\0-\xff]/gu, '?'), 'latin1'));
const UTF16BE = utf16(true), UTF16LE = utf16(false), UTF16 = utf16(true, '\ufeff'), UTF32BE = utf32(false), UTF32LE = utf32(true);
const CHARSETS: ReadonlyMap<string, (s: string) => Uint8Array> = new Map([
  ['UTF-8', utf8], ['UTF8', utf8], ['US-ASCII', ASCII], ['ASCII', ASCII], ['ISO-8859-1', LATIN1], ['ISO88591', LATIN1], ['LATIN1', LATIN1],
  ['UTF-16BE', UTF16BE], ['UTF16BE', UTF16BE], ['UTF-16LE', UTF16LE], ['UTF16LE', UTF16LE], ['UTF-16', UTF16], ['UTF16', UTF16],
  ['UTF-32', UTF32BE], ['UTF32', UTF32BE], ['UTF-32BE', UTF32BE], ['UTF32BE', UTF32BE], ['UTF-32LE', UTF32LE], ['UTF32LE', UTF32LE],
]);
const encode = strict('encode', sig.userDefined, always(D.Binary), (charset: string) => {
  const name = charset.toUpperCase(), run = CHARSETS.get(name);
  return (v: Text) => {
    if (run === undefined) throw execErr(`Unsupported charset for encode: '${name}'. Supported: US-ASCII, ISO-8859-1, UTF-8, UTF-16, UTF-16BE, UTF-16LE, UTF-32, UTF-32BE, UTF-32LE`);
    return run(typeof v === 'string' ? v : lossy(v));
  };
}, {
  coerceTypes(types) {
    if (types.length !== 2) throw planErr(`encode expects 2 arguments, got ${types.length}`);
    const [value, charset] = types as [DataType, DataType];
    if (value.kind !== 'Null' && ![...TEXTS, ...BYTES].some((t) => t.kind === value.kind)) throw planErr(`encode expects a string or binary first argument, got ${debugType(value)}`);
    if (charset.kind !== 'Null' && !isString(charset)) throw planErr(`encode expects a string charset second argument, got ${debugType(charset)}`);
    return [value, D.Utf8];
  },
});

const BINARY_ARG = sig.coercible(implicitly('Binary', [native.String], native.Binary));
/** Base64 with padding, which the built-in functions `encode` and `decode` do. */
const base64 = (name: string, by: string, type: (large: boolean) => DataType, error: string): ScalarFunction => ({
  name, signature: signature(BINARY_ARG), returnType: ({ types }) => type(isLarge(types[0]!)),
  returnField: (a) => nullableLike(name, type(isLarge(a.types[0]!)), a),
  simplify: (args) => new ScalarFnExpr(builtin(encodingFunctions, by), [...args, new LiteralExpr(Scalar.utf8('base64pad'))]),
  invoke() { throw execErr(error); },
});

const HEX = /^[0-9a-f]*$/i;
const unhex = (s: string): Uint8Array | null => (HEX.test(s) ? bytes(Buffer.from(s.length % 2 === 1 ? `0${s}` : s, 'hex')) : null);
/** Characters outside the alphabet are left out when the text is not base64 with them. */
function unbase64(s: string): Uint8Array | null {
  const read = (x: string): Uint8Array | null => { try { return decodeBase64(utf8(x), true); } catch (e) { if (typeof e === 'string') return null; throw e; } };
  const out = read(s);
  if (out !== null) return out;
  const rest = s.replace(/[^A-Za-z0-9+/=]+/g, '');
  return rest === s ? null : read(rest);
}
const BINARY_FORMATS: ReadonlyMap<string, readonly [string, (s: string) => Uint8Array | null]> = new Map([
  ['hex', ['hex', unhex]], ['utf-8', ['utf-8', utf8]], ['utf8', ['utf-8', utf8]], ['base64', ['base64', unbase64]],
]);
const toBinary = (name: string, strict: boolean): ScalarFunction => ({
  name, signature: signature(sig.oneOf(sig.string(1), sig.string(2))), returnType: always(D.Binary),
  invoke([value, fmt = Scalar.utf8('hex')], ctx) {
    if (fmt instanceof Vector) throw planErr(`${name}: the fmt argument must be a constant, not a column`);
    const format = fmt.value === null ? undefined : BINARY_FORMATS.get((fmt.value as string).toLowerCase());
    if (format === undefined) {
      if (strict && fmt.value !== null) throw planErr(`${name}: invalid fmt '${fmt.value}', expected one of 'hex', 'utf-8', 'utf8' or 'base64'`);
      return nulls(D.Binary, [value!], ctx);
    }
    const [label, run] = format, read = cells(value!);
    const one = (i: number): Raw => {
      const s = read(i) as string | null, b = s === null ? null : run(s);
      if (strict && s !== null && b === null) throw execErr(`${name}: cannot convert '${s}' to binary using format '${label}'`);
      return b;
    };
    if (value instanceof Scalar) return new Scalar(D.Binary, one(0));
    const out = new Array<Raw>(ctx.n);
    for (let i = 0; i < out.length; i++) out[i] = one(i);
    return Vector.from(D.Binary, out);
  },
});

// --------------------------------------------------------------------------------------------------------- single texts

/** Checks a number's last digit by the Luhn algorithm. */
function luhn(s: string): boolean {
  if (s === '') return false;
  let sum = 0;
  for (let i = s.length - 1, twice = false; i >= 0; i--, twice = !twice) {
    let d = s.charCodeAt(i) - 48;
    if (d < 0 || d > 9) return false;
    if (twice) { d *= 2; if (d > 9) d -= 9; }
    sum += d;
  }
  return sum % 10 === 0;
}
/** The Soundex digit of each letter: 0 for vowels and Y, which separate equal digits, and 7 for H and W, which do not. */
const SOUNDEX = '01230127022455012623017202';
const digitOf = (c: number): number => { const k = (c | 32) - 97; return c < 128 && k >= 0 && k < 26 ? SOUNDEX.charCodeAt(k) - 48 : 0; };
function soundex(s: string): string {
  const first = s.charCodeAt(0);
  if (!((first >= 65 && first <= 90) || (first >= 97 && first <= 122))) return s;
  let out = String.fromCharCode(first & ~32), last = digitOf(first);
  for (let i = 1; i < s.length && out.length < 4; i++) {
    const d = digitOf(s.charCodeAt(i));
    if (d === 7) continue;
    if (d !== 0 && d !== last) out += d;
    last = d;
  }
  return out.padEnd(4, '0');
}
const quote = (s: string): string => `'${s.includes("'") ? s.replaceAll("'", "\\'") : s}'`;
const char = (v: Int): string => (v < 0 ? '' : String.fromCharCode(Number(typeof v === 'bigint' ? v % 256n : v % 256)));

const spaces = new Map<number, string>();
function space(n: number): string {
  if (n <= 0) return '';
  let s = spaces.get(n);
  if (s === undefined) { s = ' '.repeat(n); if (n <= 1024) spaces.set(n, s); }
  return s;
}

/** Position 0 stands for 1, and negative positions count from the end. Characters missing before the start use up the length. */
function substring(position: Int, length?: Int): (v: Text) => Text {
  const p = Number(position), count = length === undefined ? Infinity : Number(length);
  if (count < 0) return (v) => (typeof v === 'string' ? '' : EMPTY_BYTES);
  return (v) => {
    if (typeof v !== 'string') { const at = p < 0 ? v.length + p : Math.max(p, 1) - 1; return v.subarray(Math.max(at, 0), Math.max(at + count, 0)); }
    const at = p < 0 ? charCount(v) + p : Math.max(p, 1) - 1;
    return v.slice(charIndex(v, at), charIndex(v, at + count));
  };
}

const ANY_TEXT = sig.uniform(1, D.Utf8, D.LargeUtf8, D.Utf8View, D.Binary, D.BinaryView, D.LargeBinary), POSITION = implicitly(native.Int64, [native.Int32], native.Int64);
const SUBSTRING = sig.oneOf(...[STR, exactly('Binary')].flatMap((x) => [sig.coercible(x, POSITION), sig.coercible(x, POSITION, POSITION)]));
const matching = (name: string, ignoreCase: boolean): ScalarFunction => ({
  name, signature: signature(sig.string(2)), returnType: always(D.Boolean), returnField: (a) => nullableLike(name, D.Boolean, a),
  invoke: ([value, pattern], ctx) => like(value!, pattern!, ctx.n, false, ignoreCase),
});

export const stringFunctions: readonly ScalarFunction[] = [
  strict('ascii', sig.coercible(implicitly(native.String, ['Numeric'], native.String)), always(D.Int32), () => (s: string) => s.codePointAt(0) ?? 0),
  base64('base64', 'encode', (large) => (large ? D.LargeUtf8 : D.Utf8), 'invoke should not be called on a simplified base64 function'),
  strict('char', sig.uniform(1, D.Int64), always(D.Utf8), () => char),
  concat,
  concatWs,
  elt,
  encode,
  matching('ilike', true),
  strict('length', sig.uniform(1, D.Utf8View, D.Utf8, D.LargeUtf8, D.Binary, D.LargeBinary, D.BinaryView), always(D.Int32), () => (v: Text) => (typeof v === 'string' ? charCount(v) : v.length),
    { aliases: ['character_length', 'char_length', 'len'] }),
  matching('like', false),
  { name: 'luhn_check', signature: signature(sig.oneOf(sig.exact(D.Utf8), sig.exact(D.Utf8View), sig.exact(D.LargeUtf8))), returnType: always(D.Boolean), invoke: ([s]) => mapValues(s!, D.Boolean, luhn) },
  formatString,
  {
    name: 'space', signature: signature(sig.uniform(1, D.Int32, D.Dictionary(D.Int32, D.Int32))),
    returnType: ({ types: [t] }) => (t!.kind === 'Dictionary' ? D.Dictionary(t!.key, D.Utf8) : D.Utf8), invoke: ([n], ctx) => mapValues(n!, ctx.returnType, space),
  },
  strict('substring', SUBSTRING, (t) => t[0]!, substring, { aliases: ['substr'], signature: signature(SUBSTRING, 'immutable', ['str', 'pos', 'length']) }),
  base64('unbase64', 'decode', (large) => (large ? D.LargeBinary : D.Binary), 'unbase64 should have been simplified'),
  { name: 'soundex', signature: signature(sig.string(1)), returnType: ({ types }) => plainText(types[0]!), invoke: ([s], ctx) => mapValues(s!, ctx.returnType, soundex) },
  strict('make_valid_utf8', ANY_TEXT, ([t]) => (isString(t!) ? t! : isLarge(t!) ? D.LargeUtf8 : D.Utf8), () => (v: Text) => (typeof v === 'string' ? v : lossy(v))),
  { name: 'is_valid_utf8', signature: signature(ANY_TEXT), returnType: always(D.Boolean), invoke: ([v]) => mapValues(v!, D.Boolean, (x: Text) => typeof x === 'string' || isUtf8(x)) },
  { name: 'quote', signature: signature(sig.coercible(implicitly(native.String, ['Any'], native.String))), returnType: ({ types }) => plainText(types[0]!), invoke: ([s], ctx) => mapValues(s!, ctx.returnType, quote) },
  toBinary('to_binary', true),
  toBinary('try_to_binary', false),
];
