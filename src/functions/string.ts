// Ported from Apache DataFusion (Apache-2.0).
import { randomUUID } from 'node:crypto';
import { DataType as D, type DataType, Field, isBinary, isString, typeEquals } from '../arrow/datatype.ts';
import { binaryToString, stringCoercion } from '../arrow/coercion.ts';
import { EMPTY_BYTES, Scalar, Vector, allocNum, encodeAs, storageOf, type Datum, type Raw } from '../arrow/vector.ts';
import { LikeExpr, LiteralExpr, ScalarFnExpr, exprEquals, scalarText, type Expr } from '../logical/expr.ts';
import { execErr, internalErr, planErr } from '../util/errors.ts';
import { allScalar } from './kernels.ts';
import { exactly, implicitly, native, sig, signature, type TypeSignature } from './signature.ts';
import type { CallContext, FunctionDoc, ReturnArgs, ScalarFunction } from './types.ts';

// ---- Helpers shared by the text functions ----

/** What a row function may give: null only where the caller builds validity itself. */
export type Out = string | number | boolean | Uint8Array;
/** An integer argument. Wide columns hand out bigints when any of their values needs one. */
export type Int = number | bigint;

const ASTRAL = /[\ud800-\udbff]/;
/** Whether some character takes two UTF-16 units, so that positions in `s` differ from character positions. */
export const astral = (s: string): boolean => ASTRAL.test(s);
export const isLead = (c: number): boolean => (c & 0xfc00) === 0xd800;
/** Number of Unicode characters. */
export function charCount(s: string): number {
  let n = s.length;
  if (astral(s)) for (let i = 0, end = n; i < end; i++) if (isLead(s.charCodeAt(i))) n--;
  return n;
}
/** Where character `k` (from 0) starts in `s`, or the end of `s` when there are fewer. */
export function charIndex(s: string, k: number): number {
  const n = s.length;
  if (k <= 0) return 0;
  if (k >= n) return n;
  if (k > 16 && !astral(s)) return k;
  let i = 0;
  for (; k > 0 && i < n; k--) i += isLead(s.charCodeAt(i)) ? 2 : 1;
  return i;
}

/** Applies `f` to the type inside any dictionary. */
export const mapLeaf = (t: DataType, f: (t: DataType) => DataType): DataType => (t.kind === 'Dictionary' ? D.Dictionary(t.key, mapLeaf(t.value, f)) : f(t));
/** Int64 for the large encodings and Int32 for the others. */
export const lengthType = (t: DataType): DataType => (t.kind === 'LargeUtf8' || t.kind === 'LargeBinary' ? D.Int64 : D.Int32);
/** LargeUtf8 stays large; everything else, Utf8View included, becomes Utf8. */
export const plainText = (t: DataType): DataType => (t.kind === 'LargeUtf8' || t.kind === 'LargeBinary' ? D.LargeUtf8 : D.Utf8);

export const nulls = (t: DataType, args: readonly Datum[], ctx: CallContext): Datum => (allScalar(args) ? Scalar.null(t) : Vector.nulls(t, ctx.n));

/**
 * Applies `f` to every non-null value, once per distinct value for encoded columns. `t` may be a dictionary type when the
 * column has one. Integers arrive as they are stored (see `Int`).
 */
export function mapValues<I extends Raw>(d: Datum, t: DataType, f: (x: I) => Out): Datum {
  if (d instanceof Scalar) return new Scalar(t, d.value === null ? null : f(d.value as I));
  const leaf = t.kind === 'Dictionary' ? t.value : t;
  if (d.codes !== null) {
    if (d.dict!.length <= d.length) {
      // An error may come from an entry that no row uses, so only errors of the row-wise attempt count.
      try { return Vector.encoded(t, d.codes, mapValues(d.dict!, leaf, f) as Vector, d.validity); } catch { /* fall through */ }
    }
    d = d.plain();
  }
  const n = d.length, src = d.data as unknown as I[], valid = d.validity, s = storageOf(leaf);
  let out: Vector;
  if (s === 'str' || s === 'bin') {
    const o = new Array<Out>(n), empty = s === 'str' ? '' : EMPTY_BYTES;
    if (valid === null) for (let i = 0; i < n; i++) o[i] = f(src[i]!);
    else for (let i = 0; i < n; i++) o[i] = valid[i] === 1 ? f(src[i]!) : empty;
    out = new Vector(leaf, n, o as string[], valid);
  } else {
    const o = allocNum(s, n);
    if (valid === null) for (let i = 0; i < n; i++) o[i] = f(src[i]!) as number;
    else for (let i = 0; i < n; i++) if (valid[i] === 1) o[i] = f(src[i]!) as number;
    out = new Vector(leaf, n, o, valid);
  }
  return t.kind === 'Dictionary' ? encodeAs(t, out) : out;
}

/** Reads a text, binary or numeric argument row by row, null for null. */
export function cells(d: Datum): (i: number) => Raw {
  if (d instanceof Scalar) { const v = d.value; return () => v; }
  const v = d.plain(), x = v.data as string[], ok = v.validity;
  if (v.type.kind === 'Null') return () => null;
  return ok === null ? (i) => x[i]! : (i) => (ok[i] === 1 ? x[i]! : null);
}

type Bind = (...rest: never[]) => (s: never) => Out;
/**
 * A function of one column whose other arguments are usually constants. `bind` takes those arguments and returns the
 * function of the column's value, so that preparation happens once per distinct set of arguments. Any null gives null.
 *
 * `check` tells whether `bind` runs, and may refuse its arguments, where the first value is null: never when that value
 * is a constant or stands beside columns ('used'), always with constant arguments ('constants'), or always ('all').
 */
export function mapBound(args: readonly Datum[], ctx: CallContext, bind: Bind, check: 'used' | 'constants' | 'all' = 'used'): Datum {
  const t = ctx.returnType;
  const first = args[0]!, rest: readonly Datum[] = args.slice(1), prepare = bind as unknown as (...rest: Raw[]) => (s: Raw) => Out;
  if (first instanceof Scalar && first.value === null && check === 'used') return nulls(t, args, ctx);
  if (allScalar(rest)) {
    if (rest.some((a) => a.value === null)) return nulls(t, args, ctx);
    if (first instanceof Vector && first.length === 0) return Vector.empty(t);
    return mapValues(first, t, prepare(...rest.map((a) => a.value)));
  }
  const n = ctx.n, get = cells(first), gets = rest.map(cells), out = new Array<Raw>(n), cur: Raw[] = gets.map(() => null);
  let f: ((s: Raw) => Out) | null = null;
  for (let i = 0; i < n; i++) {
    const x = get(i);
    let ok = x !== null || check === 'all';
    for (let j = 0; ok && j < gets.length; j++) {
      const v = gets[j]!(i);
      if (v === null) ok = false;
      else if (v !== cur[j]) { cur[j] = v; f = null; }
    }
    if (ok) f ??= prepare(...cur);
    out[i] = ok && x !== null ? f!(x) : null;
  }
  return Vector.from(t, out);
}

export const STR = exactly(native.String);
/** A string that stays dictionary-encoded. */
export const STR_DICT = exactly(native.String, true);
export const INT64 = implicitly(native.Int64, ['Integer'], native.Int64);
export const STRING_SECTION = 'String Functions';

export interface TextDef {
  readonly aliases?: readonly string[];
  readonly names?: readonly string[];
  readonly types: TypeSignature;
  readonly returns: (types: readonly DataType[]) => DataType;
  readonly returnField?: (args: ReturnArgs) => Field;
  readonly bind: Bind;
  readonly check?: 'constants';
  readonly simplify?: NonNullable<ScalarFunction['simplify']>;
  readonly doc: Omit<FunctionDoc, 'section'>;
}
/** Builds an immutable function that maps its first argument, prepared with the others. */
export function textFunction(name: string, d: TextDef): ScalarFunction {
  return {
    name, ...(d.aliases ? { aliases: d.aliases } : {}), signature: signature(d.types, 'immutable', d.names),
    returnType: (a) => d.returns(a.types), ...(d.returnField ? { returnField: d.returnField } : {}),
    invoke: (args, ctx) => mapBound(args, ctx, d.bind, d.check), ...(d.simplify ? { simplify: d.simplify } : {}),
    doc: { ...d.doc, section: STRING_SECTION },
  };
}

// ---- The functions ----

const same = (types: readonly DataType[]): DataType => types[0]!;
const bool = (): DataType => D.Boolean;
const caseField = (name: string) => (a: ReturnArgs): Field => new Field(name, a.types[0]!, a.fields[0]!.nullable);

/** Removes characters found in `chars` from the chosen ends. */
function trimmer(chars: string, left: boolean, right: boolean): (s: string) => string {
  if (chars.length === 1) {
    const c = chars.charCodeAt(0);
    return (s) => {
      let a = 0, b = s.length;
      if (left) while (a < b && s.charCodeAt(a) === c) a++;
      if (right) while (b > a && s.charCodeAt(b - 1) === c) b--;
      return s.slice(a, b);
    };
  }
  const set = new Set(Array.from(chars, (c) => c.codePointAt(0)!));
  return (s) => {
    let a = 0, b = s.length;
    if (left) for (let c; a < b && set.has((c = s.codePointAt(a)!)); ) a += c > 0xffff ? 2 : 1;
    if (right) while (b > a) {
      const wide = b - 2 >= a && isLead(s.charCodeAt(b - 2));
      if (!set.has(wide ? s.codePointAt(b - 2)! : s.charCodeAt(b - 1))) break;
      b -= wide ? 2 : 1;
    }
    return s.slice(a, b);
  };
}
const trim = (name: string, left: boolean, right: boolean, description: string, aliases?: string[]): ScalarFunction => textFunction(name, {
  ...(aliases ? { aliases } : {}), types: sig.oneOf(sig.coercible(STR, STR), sig.coercible(STR_DICT)), returns: same,
  bind: (chars: string = ' ') => trimmer(chars, left, right),
  doc: { description, syntax: `${name}(str[, trim_str])` },
});

/** Edit distance by bit-parallel dynamic programming (Myers 1999), for a pattern of 1 to 32 units. */
const masks = new Int32Array(0x10000);
function myers(pattern: string, text: string): number {
  const m = pattern.length, last = 1 << (m - 1);
  for (let i = 0; i < m; i++) masks[pattern.charCodeAt(i)]! |= 1 << i;
  let vp = -1, vn = 0, score = m;
  for (let i = 0; i < text.length; i++) {
    const x = masks[text.charCodeAt(i)]! | vn, d0 = (((x & vp) + vp) ^ vp) | x;
    let hn = vp & d0, hp = vn | ~(vp | d0);
    if (hp & last) score++;
    else if (hn & last) score--;
    hp = (hp << 1) | 1;
    hn <<= 1;
    vp = hn | ~(d0 | hp);
    vn = hp & d0;
  }
  for (let i = 0; i < m; i++) masks[pattern.charCodeAt(i)] = 0;
  return score;
}
function levenshtein(a: string, b: string): number {
  if (a === b) return 0;
  let p: ArrayLike<unknown> = a, t: ArrayLike<unknown> = b;
  if (astral(a) || astral(b)) { p = [...a]; t = [...b]; }
  if (p.length > t.length) [p, t] = [t, p];
  const m = p.length, n = t.length;
  if (m === 0) return n;
  if (m <= 32 && typeof p === 'string') return myers(p, t as string);
  const row = new Uint32Array(m + 1);
  for (let j = 0; j <= m; j++) row[j] = j;
  for (let i = 0; i < n; i++) {
    const c = t[i];
    let diag = i, left = i + 1;
    row[0] = left;
    for (let j = 1; j <= m; j++) {
      const up = row[j]!, change = p[j - 1] === c ? diag : diag + 1;
      left = Math.min(change, up + 1, left + 1);
      diag = up;
      row[j] = left;
    }
  }
  return row[m]!;
}

const MAX_I32 = 2147483647;
/** The longest string JavaScript can hold. */
export const MAX_STRING = 536870888;
const repeater = (max: bigint) => (count: Int) => {
  const k = Number(count);
  if (k <= 0) return () => '';
  return (s: string): string => {
    if (s.length * k > MAX_STRING) {
      const size = BigInt(Buffer.byteLength(s)) * BigInt(count), usize = 18446744073709551615n;
      throw execErr(`string size overflow on repeat, max size is ${size > max ? max : MAX_STRING}, but got ${size > usize ? usize : size}`);
    }
    return s.repeat(k);
  };
};

/** Negative numbers of any width are written with 64 bits. */
const hex = (v: Int): string => (v < 0 ? BigInt.asUintN(64, BigInt(v)) : v).toString(16);

const lastBefore = (s: string, find: string, end: number): number => (end < find.length ? -1 : s.lastIndexOf(find, end - find.length));
function splitPart(delimiter: string, position: Int): (s: string) => string {
  const p = Number(position), w = delimiter.length;
  if (p === 0) throw execErr('field position must not be zero');
  if (w === 0) return p === 1 || p === -1 ? (s) => s : () => '';
  if (p > 0) return (s) => {
    let at = 0;
    for (let k = 1; k < p; k++) { const j = s.indexOf(delimiter, at); if (j < 0) return ''; at = j + w; }
    const end = s.indexOf(delimiter, at);
    return s.slice(at, end < 0 ? s.length : end);
  };
  return (s) => {
    let end = s.length;
    for (let k = -1; k > p; k--) { end = lastBefore(s, delimiter, end); if (end < 0) return ''; }
    const j = lastBefore(s, delimiter, end);
    return s.slice(j < 0 ? 0 : j + w, end);
  };
}

/** The common type of `concat` and `concat_ws` arguments: text as soon as one of them is text. */
function concatTypes(types: readonly DataType[]): DataType[] {
  const has = (...kinds: string[]): boolean => types.some((t) => kinds.includes(t.kind));
  const t = types.some(isBinary) && !types.some(isString)
    ? (has('BinaryView') ? D.BinaryView : has('LargeBinary', 'FixedSizeBinary') ? D.LargeBinary : D.Binary)
    : has('Utf8View') ? D.Utf8View : has('LargeUtf8') ? D.LargeUtf8 : D.Utf8;
  return types.map(() => t);
}
/** Joins neighbouring constants of a list with `sep` between them, and leaves out nulls. */
function mergeConstants(args: readonly Expr[], sep: string, type: DataType): Expr[] {
  const out: Expr[] = [];
  let run: string | null = null;
  const flush = (): void => { if (run !== null && (run !== '' || sep !== '')) out.push(new LiteralExpr(new Scalar(type, run))); run = null; };
  for (const a of args) {
    if (a.kind !== 'literal') { flush(); out.push(a); continue; }
    if (!isString(a.value.type)) throw internalErr(`The scalar ${scalarText(a.value)} should be casted to string type during the type coercion.`);
    if (!a.value.isNull) run = run === null ? (a.value.value as string) : run + sep + (a.value.value as string);
  }
  flush();
  return out;
}
const sameArgs = (a: readonly Expr[], b: readonly Expr[]): boolean => a.length === b.length && a.every((x, i) => exprEquals(x, b[i]!));
const constantTypes = (args: readonly Expr[]): DataType[] => args.flatMap((a) => (a.kind === 'literal' ? [a.value.type] : []));
function simplerConcat(args: readonly Expr[]): Expr | null {
  const types = constantTypes(args);
  if (types.length === 0 || types.some(isBinary)) return null;
  const merged = mergeConstants(args, '', concatTypes(types)[0]!);
  return sameArgs(args, merged) ? null : new ScalarFnExpr(CONCAT, merged);
}
function simplerConcatWs(sep: Expr, args: readonly Expr[]): Expr | null {
  if (sep.kind !== 'literal' || isBinary(sep.value.type)) {
    const known = args.filter((a) => !(a.kind === 'literal' && a.value.isNull));
    return known.length === args.length ? null : new ScalarFnExpr(CONCAT_WS, [sep, ...known]);
  }
  const { type, value } = sep.value;
  if (!isString(type)) throw internalErr(`The scalar ${scalarText(sep.value)} should be casted to string type during the type coercion.`);
  if (value === null) return new LiteralExpr(Scalar.null(type));
  if (value === '') return simplerConcat(args) ?? new ScalarFnExpr(CONCAT, args);
  const merged = mergeConstants(args, value as string, type);
  return sameArgs(args, merged) ? null : new ScalarFnExpr(CONCAT_WS, [sep, ...merged]);
}
function joinBytes(parts: readonly Uint8Array[], sep: Uint8Array): Uint8Array {
  let n = sep.length * Math.max(0, parts.length - 1);
  for (const p of parts) n += p.length;
  const out = new Uint8Array(n);
  let at = 0;
  parts.forEach((p, i) => { if (i > 0) { out.set(sep, at); at += sep.length; } out.set(p, at); at += p.length; });
  return out;
}
/** Joins the non-null values of each row. A null separator makes the row null. */
function concatRows(sep: Datum, args: readonly Datum[], n: number, t: DataType): Vector {
  const sepAt = cells(sep), cols = args.filter((a) => !(a instanceof Scalar && a.value === null)).map(cells);
  const valid = sep instanceof Vector ? sep.validBytes() : null;
  if (storageOf(t) === 'bin') {
    const out = new Array<Uint8Array>(n);
    for (let i = 0; i < n; i++) {
      const s = sepAt(i) as Uint8Array | null;
      out[i] = s === null ? EMPTY_BYTES : joinBytes(cols.map((c) => c(i) as Uint8Array | null).filter((x) => x !== null), s);
    }
    return new Vector(t, n, out, valid);
  }
  const out = new Array<string>(n).fill('');
  if (sep instanceof Scalar && sep.value === '') {
    for (const c of cols) for (let i = 0; i < n; i++) { const v = c(i); if (v !== null) out[i] += v as string; }
    return new Vector(t, n, out);
  }
  const started = new Uint8Array(n);
  for (const c of cols) for (let i = 0; i < n; i++) {
    const v = c(i) as string | null;
    if (v === null) continue;
    out[i] = started[i] === 1 ? out[i]! + ((sepAt(i) as string | null) ?? '') + v : v;
    started[i] = 1;
  }
  if (valid !== null) for (let i = 0; i < n; i++) if (valid[i] === 0) out[i] = '';
  return new Vector(t, n, out, valid);
}
function concatWith(sep: Datum, args: readonly Datum[], ctx: CallContext): Datum {
  const t = ctx.returnType;
  if (sep instanceof Scalar && sep.value === null) return Scalar.null(t);
  if (allScalar(args) && sep instanceof Scalar) return Scalar.fromVector(concatRows(sep, args, 1, t), 0);
  // Constants around one encoded column need joining only once per distinct value.
  const cols = args.filter((a) => a instanceof Vector), c = cols[0];
  if (c && cols.length === 1 && sep instanceof Scalar && c.codes !== null && c.dict!.length < ctx.n && c.nullCount === 0) {
    return Vector.encoded(t, c.codes, concatRows(sep, args.map((a) => (a === c ? c.dict! : a)), c.dict!.length, t));
  }
  return concatRows(sep, args, ctx.n, t);
}

const overlay = (characters: string, position: Int, length: Int = charCount(characters)): ((s: string) => string) => {
  const start = Number(position) - 1, end = start + Number(length);
  return (s) => {
    if (start < 0) throw execErr(`overlay start position must be at least 1: ${position}`);
    return s.slice(0, charIndex(s, start)) + characters + s.slice(charIndex(s, end));
  };
};
const OVERLAY = (['Utf8View', 'Utf8', 'LargeUtf8'] as const).map((k) => D[k]);

const CONCAT: ScalarFunction = {
  name: 'concat', signature: signature(sig.userDefined),
  coerceTypes(types) { if (types.length === 0) throw planErr('concat does not support zero arguments'); return concatTypes(types); },
  returnType: (a) => a.types[0]!,
  simplify: simplerConcat,
  invoke: (args, ctx) => concatWith(new Scalar(ctx.returnType, storageOf(ctx.returnType) === 'bin' ? EMPTY_BYTES : ''), args, ctx),
  doc: { description: 'Concatenates multiple strings together.', syntax: 'concat(str[, ..., str_n])', example: "concat('data', 'f', 'us', 'ion') = 'datafusion'", section: STRING_SECTION },
};
const CONCAT_WS: ScalarFunction = {
  name: 'concat_ws', signature: signature(sig.userDefined),
  coerceTypes(types) { if (types.length < 2) throw planErr(`concat_ws expects at least 2 arguments, got ${types.length}`); return concatTypes(types); },
  returnType: (a) => a.types[0]!,
  simplify: ([sep, ...args]) => simplerConcatWs(sep!, args),
  invoke: ([sep, ...args], ctx) => concatWith(sep!, args, ctx),
  doc: { description: 'Concatenates multiple strings together with a specified separator.', syntax: 'concat_ws(separator, str[, ..., str_n])', example: "concat_ws('_', 'data', 'fusion') = 'data_fusion'", section: STRING_SECTION },
};
export const stringFunctions: readonly ScalarFunction[] = [
  textFunction('ascii', {
    types: sig.coercible(STR_DICT), returns: (t) => mapLeaf(t[0]!, () => D.Int32), bind: () => (s: string) => s.codePointAt(0) ?? 0,
    doc: { description: 'Returns the first Unicode scalar value of a string.', syntax: 'ascii(str)', example: "ascii('abc') = 97" },
  }),
  textFunction('bit_length', {
    types: sig.coercible(STR_DICT), returns: (t) => mapLeaf(t[0]!, lengthType), bind: () => (s: string) => Buffer.byteLength(s) * 8,
    doc: { description: 'Returns the bit length of a string.', syntax: 'bit_length(str)', example: "bit_length('datafusion') = 80" },
  }),
  trim('btrim', true, true, 'Trims the specified trim string from the start and end of a string. If no trim string is provided, all spaces are removed from the start and end of the input string.', ['trim']),
  {
    name: 'chr', signature: signature(sig.uniform(1, D.Int64)), returnType: () => D.Utf8,
    invoke: ([code]) => mapValues(code!, D.Utf8, (v: Int) => {
      if (v < 0 || v > 0x10ffff || (v >= 0xd800 && v <= 0xdfff)) throw execErr(`invalid Unicode scalar value: ${v}`);
      return String.fromCodePoint(Number(v));
    }),
    doc: { description: 'Returns a string containing the character with the specified Unicode scalar value.', syntax: 'chr(expression)', example: "chr(128640) = '🚀'", section: STRING_SECTION },
  },
  CONCAT,
  CONCAT_WS,
  textFunction('contains', {
    types: sig.coercible(STR, STR), returns: bool, bind: (find: string) => (s: string) => s.includes(find),
    doc: { description: 'Return true if search_str is found within string (case-sensitive).', syntax: 'contains(str, search_str)', example: "contains('the quick brown fox', 'row') = true" },
  }),
  textFunction('ends_with', {
    types: sig.coercible(STR, STR), returns: bool, bind: (find: string) => (s: string) => s.endsWith(find),
    doc: { description: 'Tests if a string ends with a substring.', syntax: 'ends_with(str, substr)', example: "ends_with('datafusion', 'soin') = false" },
  }),
  textFunction('levenshtein', {
    types: sig.coercible(STR, STR), returns: (t) => lengthType(stringCoercion(t[0]!, t[1]!)!), bind: (b: string) => (a: string) => levenshtein(a, b),
    doc: { description: 'Returns the [`Levenshtein distance`](https://en.wikipedia.org/wiki/Levenshtein_distance) between the two given strings.', syntax: 'levenshtein(str1, str2)', example: "levenshtein('kitten', 'sitting') = 3" },
  }),
  textFunction('lower', {
    types: sig.coercible(STR_DICT), returns: same, returnField: caseField('lower'), bind: () => (s: string) => s.toLowerCase(),
    doc: { description: 'Converts a string to lower-case.', syntax: 'lower(str)', example: "lower('Ångström') = 'ångström'" },
  }),
  trim('ltrim', true, false, 'Trims the specified trim string from the beginning of a string. If no trim string is provided, spaces are removed from the start of the input string.'),
  textFunction('octet_length', {
    types: sig.oneOf(sig.coercible(STR_DICT), sig.coercible(exactly('Binary', true))), returns: (t) => mapLeaf(t[0]!, lengthType),
    bind: () => (s: string | Uint8Array) => (typeof s === 'string' ? Buffer.byteLength(s) : s.length),
    doc: { description: 'Returns the length of a string or binary in bytes.', syntax: 'octet_length(str)', example: "octet_length('Ångström') = 10" },
  }),
  textFunction('overlay', {
    types: sig.oneOf(...OVERLAY.map((t) => sig.exact(t, t, D.Int64, D.Int64)), ...OVERLAY.map((t) => sig.exact(t, t, D.Int64))),
    returns: (t) => plainText(t[0]!), bind: overlay,
    doc: { description: 'Returns the string which is replaced by another string from the specified position and specified count length.', syntax: 'overlay(str PLACING substr FROM pos [FOR count])', args: ['str', 'substr', 'pos', 'count'], example: "overlay('Txxxxas' placing 'hom' from 2 for 4) = 'Thomas'" },
  }),
  {
    name: 'repeat', signature: signature(sig.coercible(STR, INT64)), returnType: (a) => (a.types[0]!.kind === 'Utf8View' ? D.Utf8View : plainText(a.types[0]!)),
    invoke: (args, ctx) => mapBound(args, ctx, repeater(ctx.returnType.kind === 'LargeUtf8' ? 9223372036854775807n : BigInt(MAX_I32))),
    doc: { description: 'Returns a string with an input string repeated a specified number.', syntax: 'repeat(str, n)', example: "repeat('data', 3) = 'datadatadata'", section: STRING_SECTION },
  },
  textFunction('replace', {
    types: sig.coercible(STR, STR, STR), returns: (t) => plainText(stringCoercion(stringCoercion(t[0]!, t[1]!)!, t[2]!)!),
    bind(from: string, to: string) { const by = to.replaceAll('$', '$$$$'); return from === '' ? (s: string) => s : (s: string) => s.replaceAll(from, by); },
    doc: { description: 'Replaces all occurrences of a specified substring in a string with a new substring.', syntax: 'replace(str, substr, replacement)', example: "replace('ABabbaBA', 'ab', 'cd') = 'ABcdbaBA'" },
  }),
  trim('rtrim', false, true, 'Trims the specified trim string from the end of a string. If no trim string is provided, all spaces are removed from the end of the input string.'),
  textFunction('split_part', {
    types: sig.coercible(STR, STR, INT64), returns: (t) => (t[0]!.kind === 'Utf8View' ? D.Utf8View : plainText(t[0]!)), bind: splitPart,
    doc: { description: 'Splits a string based on a specified delimiter and returns the substring in the specified position.', syntax: 'split_part(str, delimiter, pos)', example: "split_part('1.2.3.4.5', '.', 3) = '3'" },
  }),
  textFunction('starts_with', {
    types: sig.coercible(STR, STR), returns: bool, bind: (find: string) => (s: string) => s.startsWith(find),
    /** LIKE can be decided from the smallest and largest value of a column. */
    simplify([s, find], info) {
      if (find!.kind !== 'literal' || !isString(find!.value.type) || find!.value.isNull) return null;
      const pattern = new LiteralExpr(Scalar.utf8(`${(find!.value.value as string).replace(/[\\%_]/g, '\\$&')}%`)), from = info.typeOf(s!);
      const t = stringCoercion(from, D.Utf8) ?? binaryToString(from, D.Utf8);
      return t === null ? null : new LikeExpr(typeEquals(from, t) ? s! : s!.cast(t), t.kind === 'Utf8' ? pattern : pattern.cast(t), false, null, false);
    },
    doc: { description: 'Tests if a string starts with a substring.', syntax: 'starts_with(str, substr)', example: "starts_with('datafusion', 'data') = true" },
  }),
  {
    name: 'to_hex', signature: signature(sig.coercible(exactly('Integer'))), returnType: () => D.Utf8,
    invoke: ([v], ctx) => (v!.type.kind === 'Null' ? nulls(D.Utf8, [v!], ctx) : mapValues(v!, D.Utf8, hex)),
    doc: { description: 'Converts an integer to a hexadecimal string.', syntax: 'to_hex(int)', example: "to_hex(12345689) = 'bc6159'", section: STRING_SECTION },
  },
  textFunction('upper', {
    types: sig.coercible(STR_DICT), returns: same, returnField: caseField('upper'), bind: () => (s: string) => s.toUpperCase(),
    doc: { description: 'Converts a string to upper-case.', syntax: 'upper(str)', example: "upper('dataFusion') = 'DATAFUSION'" },
  }),
  {
    name: 'uuid', signature: signature(sig.nullary, 'volatile'), returnType: () => D.Utf8,
    invoke: (_, ctx) => { const out = new Array<string>(ctx.n); for (let i = 0; i < out.length; i++) out[i] = randomUUID(); return new Vector(D.Utf8, ctx.n, out); },
    doc: { description: 'Returns [`UUID v4`](https://en.wikipedia.org/wiki/Universally_unique_identifier#Version_4_%28random%29) string value which is unique per row.', syntax: 'uuid()', section: STRING_SECTION },
  },
];
