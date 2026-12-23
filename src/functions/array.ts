/* Functions over lists. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, Field, isFloat, isList, isNested, typeEquals, typeToString, valueType, type DataType, type ListType } from '../arrow/datatype.ts';
import { castVector, type CastOptions } from '../arrow/cast.ts';
import { canCast, tryTypeUnionResolution, typeUnionResolution } from '../arrow/coercion.ts';
import { cmpRaw, cmpStr } from '../arrow/compare.ts';
import { DEFAULT_FORMAT } from '../arrow/display.ts';
import { KeyTable, exactText, hasNegZero, keyText, withoutNegZero } from '../arrow/intern.ts';
import { addInterval } from '../arrow/arith.ts';
import { Scalar, Vector, concat, elementField, isBig, storageOf, toVector, type Datum, type NumData, type Raw } from '../arrow/vector.ts';
import { InListExpr, LiteralExpr, exprEquals, isVolatile } from '../logical/expr.ts';
import { arrowErr, execErr, internalErr, notImpl, planErr } from '../util/errors.ts';
import { I64_MIN, rustFloat } from '../util/num.ts';
import { IntervalValue, NS_PER_DAY, addMonthsToDays, formatDate } from '../util/time.ts';
import { cls, perKey } from '../util/specialize.ts';
import { order as extremeOrder } from './aggregate/minmax.ts';
import { arrayMathFunctions, bothValid, countAll, kernel, lists, section, type Lists } from './array-math.ts';
import { reader } from './kernels.ts';
import { exactly, implicitly, native, sig, signature, type Signature, type TypeSignature } from './signature.ts';
import type { ScalarFunction } from './types.ts';

// ------------------------------------------------------------------------------------------------------------- building

const isPlainList = (t: DataType): t is ListType => t.kind === 'List' || t.kind === 'LargeList';
const itemType = (t: DataType): DataType => elementField(t).type;
const joinTypes = (ts: readonly DataType[]): string => ts.map(typeToString).join(', ');
/** A column with one entry, or many, and the step from one row's entry to the next. */
const column = (d: Datum): [Vector, 0 | 1] => (d instanceof Scalar ? [d.toVector(1), 0] : [d, 1]);

/** Makes a list column out of rows. Elements are copied only when the rows do not lie end to end. */
export function fromLists(t: DataType, l: Lists): Vector {
  const n = l.start.length, offsets = new Int32Array(n + 1);
  let joined = true;
  for (let i = 0; i < n; i++) { const at = offsets[i]!, s = l.start[i]!, e = l.end[i]!; if (e > s && s !== at) joined = false; offsets[i + 1] = at + e - s; }
  if (joined) return Vector.list(t, offsets, l.child.slice(0, offsets[n]!), l.valid);
  const idx = new Int32Array(offsets[n]!);
  for (let i = 0, k = 0; i < n; i++) for (let p = l.start[i]!, e = l.end[i]!; p < e; p++) idx[k++] = p;
  return Vector.list(t, offsets, l.child.take(idx), l.valid);
}
/**
 * Builds a list column from positions into the elements of `l`. `row` writes the positions of row `i` from `at` on and returns
 * where it stopped. Position -1 gives null; positions from `child.length` on point into `more`.
 */
function gather(t: DataType, l: Lists, size: number, row: (i: number, out: Int32Array, at: number) => number, valid = l.valid, more: Vector | null = null, nulls = false): Vector {
  const n = l.start.length, offsets = new Int32Array(n + 1), idx = new Int32Array(size);
  for (let i = 0, at = 0; i < n; i++) { if (valid === null || valid[i] === 1) at = row(i, idx, at); offsets[i + 1] = at; }
  const from = more === null ? l.child : concat([l.child, more], l.child.type);
  return Vector.list(t, offsets, from.take(idx.subarray(0, offsets[n]!), nulls), valid);
}
function copyRow(l: Lists, i: number, out: Int32Array, at: number): number { for (let p = l.start[i]!, e = l.end[i]!; p < e; p++) out[at++] = p; return at; }

// ------------------------------------------------------------------------------------------------------------- equality

const texts = (v: Vector, key: (x: Raw) => string): string[] => { const out = new Array<string>(v.length); for (let i = 0; i < v.length; i++) out[i] = key(v.get(i)); return out; };
/** Marks elements equal to their row's needle. Must not refer to anything outside: every storage kind gets its own copy. */
const matchLoop = perKey((src: ArrayLike<unknown>, ok: Uint8Array | null, want: ArrayLike<unknown>, wantOk: Uint8Array | null, step: number, start: Int32Array, end: Int32Array, float: boolean, out: Uint8Array): void => {
  let k = 0;
  for (let i = 0; i < start.length; i++) {
    const j = i * step, x = want[j], s = start[i]!, e = end[i]!;
    if (wantOk !== null && wantOk[j] === 0) { if (ok === null) k += e - s; else for (let p = s; p < e; p++) out[k++] = 1 - ok[p]!; }
    else if (float && (x === 0 || x !== x)) for (let p = s; p < e; p++, k++) { if (Object.is(src[p], x) && (ok === null || ok[p] === 1)) out[k] = 1; }
    else for (let p = s; p < e; p++, k++) { if (src[p] === x && (ok === null || ok[p] === 1)) out[k] = 1; }
  }
});
/** One byte per element, row after row: 1 where it equals its row's needle. Null equals null. `key` is used for types without direct equality. */
export function matches(l: Lists, needle: Datum, key: (x: Raw) => string): Uint8Array {
  const [w, step] = column(needle), a = l.child.plain(), b = w.plain(), s = storageOf(a.type), out = new Uint8Array(countAll(l));
  let src = a.data as ArrayLike<unknown>, want = b.data as ArrayLike<unknown>;
  if (s === 'wide' && isBig(a.data) !== isBig(b.data)) { src = a.big(); want = b.big(); }
  else if (s === 'list' || s === 'struct' || s === 'union' || s === 'bin' || s === 'interval') { src = texts(a, key); want = texts(b, key); }
  matchLoop(cls(src))(src, a.validBytes(), want, b.validBytes(), step, l.start, l.end, isFloat(a.type), out);
  return out;
}
/** Like `matches`, with the rules of Arrow's `not_distinct` kernel, which has no order for structs and treats lists specially. */
function matchesExactly(l: Lists, needle: Datum, op: string): Uint8Array {
  const t = l.child.type;
  if (!isNested(t)) return matches(l, needle, keyText);
  if (!isPlainList(t)) {
    if (l.start.length > 0 && l.valid?.every((x) => x === 0) !== true) throw arrowErr(`Invalid argument error: Nested comparison: ${typeToString(t)} ${op} ${typeToString(needle.type)} (hint: use make_comparator instead)`);
    return new Uint8Array(countAll(l));
  }
  // A null list never matches as an element, and stands for an empty list as the needle.
  const [w, step] = column(needle), src = texts(l.child, exactText), want = texts(w, (v) => (v === null ? '[0:' : exactText(v))), out = new Uint8Array(countAll(l));
  matchLoop('Array')(src, null, want, null, step, l.start, l.end, false, out);
  return out;
}

/** Values whose `KeyTable` ids agree exactly when Arrow's row format does: -0 differs from 0. */
export function exactKeys(vs: Vector[]): Vector[] {
  const ps = vs.map((v) => v.plain());
  if (!ps.some((p) => (isFloat(p.type) ? hasNegZero(p) : isNested(p.type)))) return vs;
  return ps.map((p) => new Vector(D.Utf8, p.length, texts(p, exactText)));
}
export function idsOf(vs: readonly Vector[]): [Int32Array[], number] {
  const t = new KeyTable([vs[0]!.type]);
  return [vs.map((v) => t.intern([v], v.length)), t.size];
}

// ---------------------------------------------------------------------------------------------------------- declarations

const array = (...args: ('element' | 'index' | 'array' | 'string')[]): TypeSignature => sig.array(args);
type Rest = Omit<ScalarFunction, 'name' | 'aliases' | 'signature' | 'doc'>;
function fn(name: string, aliases: readonly string[], s: TypeSignature | Signature, description: string, syntax: string, rest: Rest, args?: readonly string[]): ScalarFunction {
  return { name, aliases, signature: 'types' in s && 'volatility' in s ? s : signature(s), ...rest, doc: { description, syntax, section, ...(args !== undefined && { args }) } };
}
const sameAsFirst: Rest['returnType'] = ({ types }) => types[0]!;
const always = (t: DataType) => (): DataType => t;
/** A list type whose elements may be null when `nullable` says so. */
function widened(t: DataType, nullable: boolean): DataType {
  return isPlainList(t) && nullable && !t.item.nullable ? { kind: t.kind, item: t.item.withNullable(true) } : t;
}
const badType = (name: string, t: DataType): Error => execErr(`${name} does not support type ${typeToString(t)}`);
const badQuoted = (name: string, t: DataType, end = ''): Error => execErr(`${name} does not support type '${typeToString(t)}'${end}`);

/** Functions of one list that give a list of the same type and pass NULL through. */
function reshape(name: string, alias: string, description: string, f: (l: Lists, t: DataType, d: Vector) => Vector, noNull?: (t: DataType) => Error): ScalarFunction {
  return fn(name, [alias], array('array'), description, `${name}(array)`, {
    returnType: sameAsFirst,
    invoke: kernel(([a], n) => {
      if (a!.type.kind === 'Null') { if (noNull) throw noNull(a!.type); return toVector(a!, n); }
      return f(lists(a!, n), a!.type, toVector(a!, n));
    }),
  });
}

// ------------------------------------------------------------------------------------------------------ making and joining

const makeArray = fn('make_array', ['make_list'], sig.userDefined, 'Returns an array using the specified input expressions.', 'make_array([expression1, ..., expression_n])', {
  coerceTypes(types) {
    if (types.length === 0) return [];
    try { return tryTypeUnionResolution(types); } catch { /* not struct-like */ }
    const u = typeUnionResolution(types);
    if (u === null) throw planErr(`Failed to unify argument types of make_array: [${joinTypes(types)}]`);
    return types.map(() => u);
  },
  returnType: ({ types }) => D.List(types[0] ?? D.Null),
  invoke: kernel((args, n, ctx) => {
    const t = itemType(ctx.returnType), m = args.length, offsets = new Int32Array(n + 1);
    if (m === 0) return Vector.list(ctx.returnType, offsets, Vector.empty(t));
    for (let i = 0; i <= n; i++) offsets[i] = i * m;
    const cols = args.map((a) => { const [v, step] = column(a); return [v.type.kind === 'Null' ? Vector.nulls(t, v.length) : v, step] as const; });
    if (m === 1 && cols[0]![1] === 1) return Vector.list(ctx.returnType, offsets, cols[0]![0].withType(t));
    const idx = new Int32Array(n * m);
    let base = 0;
    cols.forEach(([v, step], j) => { for (let i = 0, k = j; i < n; i++, k += m) idx[k] = base + i * step; base += v.length; });
    return Vector.list(ctx.returnType, offsets, concat(cols.map((c) => c[0]), t).take(idx));
  }),
});

function extend(name: string, aliases: readonly string[], description: string, front: boolean): ScalarFunction {
  const [li, ei] = front ? [1, 0] : [0, 1];
  const typeOf = (types: readonly DataType[], nullable: boolean): DataType => (types[li]!.kind === 'Null' ? D.List(types[ei]!) : widened(types[li]!, nullable));
  return fn(name, aliases, front ? array('element', 'array') : array('array', 'element'), description, `${name}(${front ? 'element, array' : 'array, element'})`, {
    returnType: ({ types, fields }) => typeOf(types, fields[ei]!.nullable),
    returnField: ({ types, fields }) => new Field(name, typeOf(types, fields[ei]!.nullable), true),
    invoke: kernel((args, n, ctx) => {
      const [e, step] = column(args[ei]!), list = args[li]!;
      if (list.type.kind !== 'Null' && !isPlainList(list.type)) throw badType(name, list.type);
      const l = list.type.kind === 'Null' ? lists(Scalar.null(ctx.returnType), n) : lists(list, n), base = l.child.length;
      return gather(ctx.returnType, l, countAll(l) + n, (i, out, at) => {
        if (front) out[at++] = base + i * step;
        at = copyRow(l, i, out, at);
        if (!front) out[at++] = base + i * step;
        return at;
      }, null, e);
    }),
  });
}

/** How many list levels a type has. */
const depth = (t: DataType): number => (isList(t) ? 1 + depth(t.item.type) : 0);
const baseType = (t: DataType): DataType => (isList(t) ? baseType(t.item.type) : t);
const toPlain = (t: DataType): DataType => (t.kind === 'FixedSizeList' ? D.List(t.item.withType(toPlain(t.item.type))) : isPlainList(t) ? { kind: t.kind, item: t.item.withType(toPlain(t.item.type)) } : t);
function concatType(types: readonly DataType[]): DataType {
  for (const t of types) if (t.kind !== 'Null' && !isPlainList(t) && t.kind !== 'FixedSizeList') throw planErr(`array_concat does not support type ${typeToString(t)}`);
  const max = Math.max(0, ...types.map(depth)), large = types.some((t) => t.kind === 'LargeList');
  if (max === 0) return D.Null;
  const wrap = (t: DataType): DataType => (large ? D.LargeList(t) : D.List(t));
  const u = typeUnionResolution(max === 1 ? types.map(baseType) : types.map((t) => { let x = toPlain(t); for (let k = depth(t); k < max; k++) x = wrap(x); return x; }));
  if (u === null) throw planErr(`Failed to unify argument types of array_concat: [${joinTypes(types)}]`);
  return max === 1 ? wrap(u) : u;
}
const arrayConcat = fn('array_concat', ['array_cat', 'list_concat', 'list_cat'], sig.userDefined, 'Concatenates arrays.', 'array_concat(array[, ..., array_n])', {
  coerceTypes(types) {
    const t = concatType(types), d = depth(t);
    return types.map((x) => { let y = t; const own = depth(x); if (own > 0) for (let k = own; k < d; k++) y = itemType(y); return y; });
  },
  returnType: ({ types }) => concatType(types),
  invoke: kernel((args, n, ctx) => {
    if (args.length === 0) throw execErr('array_concat expects at least one argument');
    const t = ctx.returnType;
    if (t.kind === 'Null' || args.every((a) => a.type.kind === 'Null' || (a instanceof Scalar ? a.value === null : a.nullCount === n))) return Vector.nulls(t, n);
    const all = args.map((a) => {
      let k = depth(a.type);
      if (k === depth(t)) return lists(a, n);
      // A list of fewer dimensions counts as a single element of a deeper one.
      let v = toVector(a, n);
      for (const one = Int32Array.from({ length: n + 1 }, (_, i) => i); k < depth(t); k++) v = Vector.list(D.List(v.type), one, v);
      return lists(v, n);
    });
    let valid: Uint8Array | null = null;
    if (all.every((l) => l.valid !== null)) { valid = new Uint8Array(n); for (const l of all) for (let i = 0; i < n; i++) valid[i] = valid[i]! | l.valid![i]!; }
    const start = all.map((l) => l.start), bases: number[] = [], offsets = new Int32Array(n + 1), idx = new Int32Array(all.reduce((s, l) => s + countAll(l), 0));
    all.reduce((b, l) => { bases.push(b); return b + l.child.length; }, 0);
    for (let i = 0, at = 0; i < n; i++, offsets[i] = at) for (let k = 0; k < all.length; k++) for (let p = start[k]![i]!, e = all[k]!.end[i]!; p < e; p++) idx[at++] = bases[k]! + p;
    return Vector.list(t, offsets, concat(all.map((l) => l.child), itemType(t)).take(idx), valid);
  }),
});

const arraysZip = fn('arrays_zip', ['list_zip'], sig.variadicAny, 'Returns an array of structs created by combining the elements of each input array at the same index. If the arrays have different lengths, shorter arrays are padded with NULLs.', 'arrays_zip(array1[, ..., array_n])', {
  returnType({ types }) {
    if (types.length === 0) throw execErr('arrays_zip requires at least one argument');
    return D.List(D.Struct(types.map((t, i) => {
      if (t.kind !== 'Null' && !isPlainList(t) && t.kind !== 'FixedSizeList') throw execErr(`arrays_zip expects array arguments, got ${typeToString(t)}`);
      return new Field(String(i + 1), t.kind === 'Null' ? t : t.item.type, true);
    })));
  },
  invoke: kernel((args, n, ctx) => {
    const ls = args.map((a) => (a.type.kind === 'Null' ? null : lists(a, n))), offsets = new Int32Array(n + 1), valid = new Uint8Array(n);
    for (let i = 0; i < n; i++) {
      let len = 0;
      for (const l of ls) if (l !== null && (l.valid === null || l.valid[i] === 1)) { valid[i] = 1; len = Math.max(len, l.end[i]! - l.start[i]!); }
      offsets[i + 1] = offsets[i]! + len;
    }
    const total = offsets[n]!, st = itemType(ctx.returnType);
    if (st.kind !== 'Struct') throw badType('arrays_zip', st);
    const cols = ls.map((l) => {
      if (l === null) return Vector.nulls(D.Null, total);
      const idx = new Int32Array(total).fill(-1);
      for (let i = 0; i < n; i++) for (let p = l.start[i]!, e = l.end[i]!, k = offsets[i]!; p < e; p++) idx[k++] = p;
      return l.child.take(idx, true);
    });
    return Vector.list(ctx.returnType, offsets, Vector.struct(st, cols, total), valid);
  }),
});

const LENGTH_LIMIT = 'array_repeat: requested length exceeds maximum array size';
const arrayRepeat = fn('array_repeat', ['list_repeat'], sig.coercible(exactly('Any'), implicitly(native.Int64, ['Integer'], native.Int64)), 'Returns an array containing element `count` times.', 'array_repeat(element, count)', {
  returnType: ({ types }) => (types[0]!.kind === 'LargeList' ? D.LargeList(types[0]!) : D.List(types[0]!)),
  invoke: kernel(([e, c], n, ctx) => {
    const [v, step] = column(e!), count = reader(c!), offsets = new Int32Array(n + 1), valid = new Uint8Array(n), inner = isPlainList(v.type) ? lists(v, v.length) : null;
    let total = 0, leaves = 0;
    for (let i = 0; i < n; i++) total += Math.max(0, Number(count(i)));
    if (total > 18446744073709551615) throw execErr('array_repeat: total repeated values overflowed usize');
    total = 0;
    for (let i = 0; i < n; i++) {
      const k = count(i) as number | bigint | null;
      if (k !== null) {
        const r = Math.max(0, Number(k));
        valid[i] = 1;
        total += r;
        if (inner !== null) leaves += r * (inner.end[i * step]! - inner.start[i * step]!);
        const most = Math.max(total, leaves);
        if (most > 1152921504606846975) throw execErr(LENGTH_LIMIT);
        if (most > 2147483647) throw execErr(`array_repeat: offset ${most} exceeds the maximum value for offset type`);
      }
      offsets[i + 1] = total;
    }
    const idx = new Int32Array(total);
    if (step === 1) for (let i = 0; i < n; i++) idx.fill(i, offsets[i], offsets[i + 1]);
    return Vector.list(ctx.returnType, offsets, v.take(idx), valid);
  }),
});

const arrayResize = fn('array_resize', ['list_resize'], sig.oneOf(array('array', 'index'), array('array', 'index', 'element')), 'Resizes the list to contain size elements.', 'array_resize(array, size[, value])', {
  returnType: ({ types }) => (types[0]!.kind === 'Null' ? D.List(D.Int64) : types[0]!),
  invoke: kernel(([a, c, e], n, ctx) => {
    if (!isPlainList(a!.type)) throw badQuoted('array_resize', a!.type, '.');
    const l = lists(a!, n), size = reader(c!), valid = new Uint8Array(n), want = new Float64Array(n);
    let total = 0n;
    for (let i = 0; i < n; i++) {
      const s = size(i) as number | bigint | null;
      if (s === null || (l.valid !== null && l.valid[i] === 0)) continue;
      if (s < 0) throw execErr(`array_resize: size must not be negative, got ${s}`);
      valid[i] = 1; want[i] = Number(s); total += BigInt(s);
    }
    if (total > 2147483647n) throw execErr(`array_resize: resulting array of ${total} elements exceeds the maximum array size`);
    const [fill, step] = e === undefined ? [null, 0] : column(e), base = l.child.length;
    return gather(ctx.returnType, l, Number(total), (i, out, at) => {
      const s = l.start[i]!, stop = at + want[i]!;
      for (let p = s, last = Math.min(l.end[i]!, s + want[i]!); p < last; p++) out[at++] = p;
      while (at < stop) out[at++] = fill === null ? -1 : base + i * step;
      return at;
    }, valid, fill, fill === null);
  }),
});

// ----------------------------------------------------------------------------------------------------------- size and shape

const numbers = (t: DataType, x: Float64Array, valid: Uint8Array | null): Vector => new Vector(t, x.length, x, valid);

/** The rows of `l` that hold more than nothing, replaced by the list found in their first element. */
function descend(l: Lists): Lists {
  const inner = lists(l.child, l.child.length), n = l.start.length, start = new Int32Array(n), end = new Int32Array(n), valid = new Uint8Array(n);
  for (let i = 0; i < n; i++) {
    const p = l.start[i]!;
    if (p < l.end[i]! && (l.valid === null || l.valid[i] === 1)) { valid[i] = 1; start[i] = inner.start[p]!; end[i] = inner.end[p]!; }
  }
  return { child: inner.child, start, end, valid };
}
const arrayDims = fn('array_dims', ['list_dims'], sig.array(['array'], false), 'Returns an array of the array\'s dimensions.', 'array_dims(array)', {
  returnType: always(D.List(D.UInt64)),
  invoke: kernel(([a], n, ctx) => {
    if (!isList(a!.type)) throw badType('array_dims', a!.type);
    const levels: Lists[] = [lists(a!, n)];
    while (isList(levels.at(-1)!.child.type)) levels.push(descend(levels.at(-1)!));
    const top = levels[0]!, offsets = new Int32Array(n + 1), out: number[] = [], valid = new Uint8Array(n);
    for (let i = 0; i < n; i++) {
      if (top.end[i]! > top.start[i]!) { valid[i] = 1; for (const l of levels) { if (l.valid !== null && l.valid[i] === 0) break; out.push(l.end[i]! - l.start[i]!); } }
      offsets[i + 1] = out.length;
    }
    return Vector.list(ctx.returnType, offsets, numbers(D.UInt64, Float64Array.from(out), null), valid);
  }),
});
const arrayNdims = fn('array_ndims', ['list_ndims'], sig.array(['array'], false), 'Returns the number of dimensions of the array.', 'array_ndims(array)', {
  returnType: always(D.UInt64),
  invoke: kernel(([a], n) => (a!.type.kind === 'Null' ? Vector.nulls(D.UInt64, n) : numbers(D.UInt64, new Float64Array(n).fill(depth(a!.type)), lists(a!, n).valid))),
});
const arrayLength = fn('array_length', ['list_length'], sig.oneOf(sig.array(['array'], false), sig.array(['array', 'index'], false)), 'Returns the length of the array dimension.', 'array_length(array[, dimension])', {
  returnType: always(D.UInt64),
  invoke: kernel(([a, d], n) => {
    if (!isList(a!.type)) throw badQuoted('array_length', a!.type);
    const out = new Float64Array(n), levels: Lists[] = [lists(a!, n)], dim = d === undefined ? (): Raw => 1 : reader(d), valid = new Uint8Array(n);
    for (let i = 0; i < n; i++) {
      const k = dim(i) as number | null;
      if (k === null || k < 1) continue;
      while (levels.length < k && isList(levels.at(-1)!.child.type)) levels.push(descend(levels.at(-1)!));
      const l = levels[Number(k) - 1];
      if (l === undefined || (l.valid !== null && l.valid[i] === 0)) continue;
      out[i] = l.end[i]! - l.start[i]!;
      valid[i] = 1;
    }
    return numbers(D.UInt64, out, valid);
  }),
});
/** Elements at the bottom of each nested list. */
function leafCounts(d: Datum, n: number): Float64Array {
  const l = lists(d, n), out = new Float64Array(n), inner = isList(l.child.type) ? leafCounts(l.child, l.child.length) : null;
  for (let i = 0; i < n; i++) { let c = l.end[i]! - l.start[i]!; if (inner !== null) { c = 0; for (let p = l.start[i]!; p < l.end[i]!; p++) c += inner[p]!; } out[i] = c; }
  return out;
}
const cardinality = fn('cardinality', [], sig.oneOf(array('array'), sig.mapArray), 'Returns the total number of elements in the array.', 'cardinality(array)', {
  returnType: always(D.UInt64),
  invoke: kernel(([a], n) => (a!.type.kind === 'Null' ? Vector.nulls(D.UInt64, n) : numbers(D.UInt64, leafCounts(a!, n), lists(a!, n).valid))),
});
const empty = fn('empty', ['array_empty', 'list_empty'], sig.array(['array'], false), 'Returns true for an empty array or false for a non-empty array.', 'empty(array)', {
  returnType: always(D.Boolean),
  invoke: kernel(([a], n) => {
    if (!isList(a!.type)) throw badType('array_empty', a!.type);
    const l = lists(a!, n), out = new Uint8Array(n);
    for (let i = 0; i < n; i++) out[i] = l.start[i] === l.end[i] ? 1 : 0;
    return new Vector(D.Boolean, n, out, l.valid);
  }),
});

// --------------------------------------------------------------------------------------------------------------- membership

const arrayHas = fn('array_has', ['list_has', 'array_contains', 'list_contains'], array('array', 'element'), 'Returns true if the array contains the element.', 'array_has(array, element)', {
  returnType: always(D.Boolean),
  simplify([list, needle], info) {
    if (list === undefined || needle === undefined) return null;
    if (list.kind === 'literal') {
      const { type, value } = list.value;
      if (value === null) return new LiteralExpr(Scalar.null(D.Boolean));
      if (!isPlainList(type) || !(value instanceof Vector) || value.nullCount > 0) return null;
      return new InListExpr(needle, Array.from(value, (v) => new LiteralExpr(new Scalar(value.type, v))), false);
    }
    if (list.kind !== 'scalarFn' || list.func !== makeArray) return null;
    // `x IN (..)` is null when nothing matches and an element is null; the needle itself can only match.
    const safe = list.args.every((a) => !info.nullable(a) || (exprEquals(a, needle) && !isVolatile(a)));
    return safe ? new InListExpr(needle, list.args, false) : null;
  },
  invoke(args, ctx) {
    const [h, e] = args as [Datum, Datum];
    if (h.type.kind === 'Null' || (e instanceof Scalar && e.value === null)) return Scalar.null(D.Boolean);
    return kernel(([a, b], n) => {
      if (!isList(a!.type)) throw badQuoted('array_has', a!.type, '.');
      const l = lists(a!, n), out = new Uint8Array(n), valid = b instanceof Vector ? bothValid(l.valid, b.nullCount === 0 ? null : b.validBytes()) : l.valid;
      if (a instanceof Scalar && b instanceof Vector && !isFloat(valueType(l.child.type))) {
        const t = new KeyTable([l.child.type]);
        t.intern([l.child], l.child.length);
        const id = t.find([b], n);
        for (let i = 0; i < n; i++) if (id[i]! >= 0) out[i] = 1;
        return new Vector(D.Boolean, n, out, valid);
      }
      const hit = matches(l, b!, keyText);
      for (let i = 0, k = 0; i < n; i++) { let any = 0; for (let c = l.end[i]! - l.start[i]!; c > 0; c--) any |= hit[k++]!; out[i] = any; }
      return new Vector(D.Boolean, n, out, valid);
    })(args, ctx);
  },
});

function hasSome(name: string, aliases: readonly string[], description: string, all: boolean): ScalarFunction {
  return fn(name, aliases, sig.array(['array', 'array'], false), description, `${name}(array${all ? ', sub_array' : '1, array2'})`, {
    returnType: always(D.Boolean),
    invoke(args, ctx) {
      if (!all) {
        // One constant side decides alone when it is null or empty, even for rows where the other side is null.
        const c = args[1] instanceof Scalar ? args[1] : args[0] instanceof Scalar ? args[0] : null;
        if (c !== null && c.value === null) return Scalar.null(D.Boolean);
        if (c !== null && (c.value as Vector).length === 0) return Scalar.bool(false);
      }
      return kernel(([a, b], n) => {
        for (const x of [a!, b!]) if (!isList(x.type)) throw badQuoted('array_has', x.type, '.');
        const h = lists(a!, n), w = lists(b!, n), valid = bothValid(h.valid, w.valid), out = new Uint8Array(n);
        const [[hi, wi], size] = idsOf(exactKeys([h.child, w.child])) as [[Int32Array, Int32Array], number], seen = new Int32Array(size);
        for (let i = 0; i < n; i++) {
          if (valid !== null && valid[i] === 0) continue;
          let p = w.start[i]!;
          const e = w.end[i]!, mark = i + 1;
          for (let q = h.start[i]!; q < h.end[i]!; q++) seen[hi[q]!] = mark;
          if (all) { while (p < e && seen[wi[p]!] === mark) p++; out[i] = p === e ? 1 : 0; }
          else { while (p < e && seen[wi[p]!] !== mark) p++; out[i] = p < e ? 1 : 0; }
        }
        return new Vector(D.Boolean, n, out, valid);
      })(args, ctx);
    },
  });
}

const IS_NOT = 'IS NOT DISTINCT FROM';
const arrayPosition = fn('array_position', ['list_position', 'array_indexof', 'list_indexof'], sig.oneOf(array('array', 'element'), array('array', 'element', 'index')), 'Returns the position of the first occurrence of the specified element in the array, or NULL if not found. Comparisons are done using `IS DISTINCT FROM` semantics, so NULL is considered to match NULL.', 'array_position(array, element[, index])', {
  returnType: always(D.UInt64),
  invoke: kernel(([a, e, f], n) => {
    if (f instanceof Scalar && f.value === null && e instanceof Scalar && !isNested(e.type)) throw execErr('array_position expected Int64 for start_from, got NULL');
    if (!isPlainList(a!.type)) throw badQuoted('array_position', a!.type);
    const l = lists(a!, n), from = f === undefined ? (): Raw => 1 : reader(f), out = new Float64Array(n), valid = new Uint8Array(n);
    for (let i = 0; i < n; i++) {
      const at = (from(i) ?? 0) as number | bigint;
      if (at === I64_MIN) throw execErr(`start_from out of bounds: ${at}, expected ${I64_MIN + 1n} to 9223372036854775807`);
      if ((l.valid === null || l.valid[i] === 1) && (at < 1 || at > l.end[i]! - l.start[i]! + 1)) throw execErr(`start_from out of bounds: ${at}`);
    }
    const hit = matchesExactly(l, e!, IS_NOT);
    for (let i = 0, k = 0; i < n; i++) {
      const len = l.end[i]! - l.start[i]!;
      if (len > 0) for (let p = Number(from(i) ?? 0) - 1; p < len; p++) if (hit[k + p] === 1) { out[i] = p + 1; valid[i] = 1; break; }
      k += len;
    }
    return numbers(D.UInt64, out, valid);
  }),
});
const arrayPositions = fn('array_positions', ['list_positions'], array('array', 'element'), 'Searches for an element in the array, returns all occurrences.', 'array_positions(array, element)', {
  returnType: always(D.List(D.UInt64)),
  invoke: kernel(([a, e], n, ctx) => {
    if (!isPlainList(a!.type)) throw badQuoted('array_positions', a!.type);
    const l = lists(a!, n), hit = matchesExactly(l, e!, IS_NOT), out = new Float64Array(hit.length), offsets = new Int32Array(n + 1);
    let at = 0;
    for (let i = 0, k = 0; i < n; i++, offsets[i] = at) for (let p = 1, len = l.end[i]! - l.start[i]!; p <= len; p++) if (hit[k++] === 1) out[at++] = p;
    return Vector.list(ctx.returnType, offsets, numbers(D.UInt64, out.subarray(0, at), null), l.valid);
  }),
});

// ------------------------------------------------------------------------------------------------- removing and replacing

/** How many matches each row may change: a fixed number, or the last argument. Rows with a null count become null. */
type Limit = number | 'argument';
const limits = (limit: Limit, arg: Datum | undefined): ((i: number) => Raw) => (limit === 'argument' ? reader(arg!) : () => limit);

function remove(name: string, description: string, limit: Limit): ScalarFunction {
  const byCount = limit === 'argument';
  return fn(name, [name.replace('array', 'list')], byCount ? array('array', 'element', 'index') : array('array', 'element'), description, `${name}(array, element${byCount ? ', max' : ''})`, {
    returnType: sameAsFirst,
    returnField: ({ fields }) => fields[0]!.withNullable(fields.some((f) => f.nullable)),
    invoke: kernel(([a, e, m], n, ctx) => {
      if (a!.type.kind === 'Null') return Vector.nulls(D.Null, n);
      if (!isPlainList(a!.type)) throw badQuoted('array_remove_all', a!.type, '.');
      const max = limits(limit, m), valid = new Uint8Array(n), l0 = lists(a!, n), needle = reader(e!);
      for (let i = 0; i < n; i++) valid[i] = (l0.valid === null || l0.valid[i] === 1) && needle(i) !== null && max(i) !== null ? 1 : 0;
      const l = { ...l0, valid }, hit = matchesExactly(l, e!, 'IS DISTINCT FROM');
      let k = 0;
      return gather(ctx.returnType, { ...l, valid: null }, hit.length, (i, out, at) => {
        const s = l.start[i]!, len = l.end[i]! - s;
        if (valid[i] === 1) for (let p = 0, left = max(i) as number; p < len; p++) { if (hit[k + p] === 1 && left > 0) left--; else out[at++] = s + p; }
        k += len;
        return at;
      }).withValidity(valid);
    }),
  });
}
function replace(name: string, description: string, limit: Limit): ScalarFunction {
  const byCount = limit === 'argument', args = ['array', 'element', 'element'] as const;
  return fn(name, [name.replace('array', 'list')], byCount ? array(...args, 'index') : array(...args), description, `${name}(array, from, to${byCount ? ', max' : ''})`, {
    returnType: ({ types, fields }) => widened(types[0]!, fields[2]!.nullable),
    returnField: ({ types, fields }) => new Field(name, widened(types[0]!, fields[2]!.nullable), true),
    invoke: kernel(([a, from, to, m], n, ctx) => {
      if (a!.type.kind === 'Null') return Vector.nulls(ctx.returnType, n);
      if (!isPlainList(a!.type)) throw badQuoted(name, a!.type, '.');
      const l = lists(a!, n), max = limits(limit, m), hit = matchesExactly(l, from!, IS_NOT), [t, step] = column(to!), base = l.child.length, valid = new Uint8Array(n);
      for (let i = 0; i < n; i++) valid[i] = (l.valid === null || l.valid[i] === 1) && max(i) !== null ? 1 : 0;
      let k = 0;
      return gather(ctx.returnType, { ...l, valid: null }, hit.length, (i, out, at) => {
        const s = l.start[i]!, len = l.end[i]! - s;
        if (valid[i] === 1) for (let p = 0, left = max(i) as number; p < len; p++) { if (hit[k + p] === 1 && left > 0) { left--; out[at++] = base + i * step; } else out[at++] = s + p; }
        k += len;
        return at;
      }, null, t).withValidity(valid);
    }),
  });
}

// ------------------------------------------------------------------------------------------------------- picking and slicing

/** Checks an index against the 32-bit offsets of a List. */
function index(name: string, t: DataType, x: number | bigint): number {
  if (t.kind === 'List' && (x > 2147483647 || x < -2147483648)) throw execErr(`${name} got invalid index: ${x}`);
  return Number(x);
}
const arrayElement = fn('array_element', ['array_extract', 'list_element', 'list_extract'], array('array', 'index'), 'Extracts the element with the index n from the array.', 'array_element(array, index)', {
  returnType({ types: [t] }) {
    if (t!.kind === 'Null') return D.Null;
    if (!isPlainList(t!)) throw planErr(`array_element does not support type ${typeToString(t!)}`);
    return t.item.type;
  },
  schemaName(args) {
    if (args.length !== 2) return `array_element(${args.map((a) => a.outName).join(',')})`;
    return `${args[0]!.outName}[${args[1]!.outName}]`;
  },
  invoke: kernel(([a, x], n) => {
    if (a!.type.kind === 'Null') return Vector.nulls(D.Null, n);
    if (!isPlainList(a!.type)) throw badType('array_element', a!.type);
    const l = lists(a!, n), at = reader(x!), idx = new Int32Array(n), t = a!.type;
    for (let i = 0; i < n; i++) {
      const raw = at(i) as number | bigint | null, s = l.start[i]!, e = l.end[i]!;
      idx[i] = -1;
      if (raw === null || (l.valid !== null && l.valid[i] === 0)) continue;
      const k = index('array_element', t, raw), p = k < 0 ? e + k : s + k - 1;
      if (p >= s && p < e && k !== 0) idx[i] = p;
    }
    return l.child.take(idx, true);
  }),
});
const arraySlice = fn('array_slice', ['list_slice'], sig.oneOf(array('array', 'index', 'index'), array('array', 'index', 'index', 'index')), 'Returns a slice of the array based on 1-indexed start and end positions.', 'array_slice(array, begin, end[, stride])', {
  returnType: sameAsFirst,
  schemaName(args) {
    if (args.length === 0) return 'array_slice()';
    return `${args[0]!.outName}[${args.slice(1).map((e) => e.outName).join(':')}]`;
  },
  invoke: kernel(([a, b, c, d], n, ctx) => {
    if (!isList(a!.type)) throw execErr(`array_slice does not support type: ${typeToString(a!.type)}`);
    const l = lists(a!, n), from = reader(b!), to = reader(c!), by = d === undefined ? (): Raw => 1 : reader(d), valid = new Uint8Array(n), t = a!.type;
    for (let i = 0; i < n; i++) valid[i] = (l.valid === null || l.valid[i] === 1) && from(i) !== null && to(i) !== null && by(i) !== null ? 1 : 0;
    return gather(ctx.returnType, l, countAll(l), (i, out, at) => {
      const s = l.start[i]!, len = l.end[i]! - s;
      if (len === 0) return at;
      const f = index('array_slice', t, from(i) as number), e = index('array_slice', t, to(i) as number);
      const first = f < 0 ? Math.max(f + len, 0) : Math.max(f - 1, 0), last = e < 0 ? e + len : Math.min(e - 1, len - 1);
      if (first >= len || last < 0) return at;
      const stride = Number(by(i));
      if (stride === 0) throw execErr('array_slice got invalid stride: 0, it cannot be 0');
      if ((first < last && stride < 0) || (first > last && stride > 0)) return at;
      if (t.kind === 'List' && (stride > 2147483647 || stride < -2147483648)) throw internalErr(`array_slice got invalid stride: ${stride}`);
      if (stride > 0) for (let p = first; p <= last; p += stride) out[at++] = s + p;
      else for (let p = first; p >= last; p += stride) out[at++] = s + p;
      return at;
    }, valid);
  }),
});
const popped = (first: number, last: number) => (l: Lists, t: DataType): Vector => {
  const start = l.start.slice(), end = l.end.slice();
  for (let i = 0; i < start.length; i++) if (start[i]! < end[i]!) { start[i]! += first; end[i]! -= last; }
  return fromLists(t, { ...l, start, end });
};
const noPop = (name: string) => (t: DataType): Error => execErr(`${name} does not support type: ${typeToString(t)}`);

const arrayAnyValue = fn('array_any_value', ['list_any_value'], array('array'), 'Returns the first non-null element in the array. Returns NULL if the array is empty or NULL.', 'array_any_value(array)', {
  // Run-end encoded elements have no nulls of their own, so the first one is taken like in the original.
  returnType({ types: [t] }) {
    if (!isPlainList(t!) && t!.kind !== 'FixedSizeList') throw planErr('array_any_value can only accept List, LargeList or FixedSizeList as the argument');
    return t!.item.type;
  },
  invoke: kernel(([a], n) => {
    const l = lists(a!, n), ok = l.child.type.kind === 'RunEndEncoded' ? null : l.child.validBytes(), idx = new Int32Array(n);
    for (let i = 0; i < n; i++) { let p = l.start[i]!; const e = l.end[i]!; if (ok !== null) while (p < e && ok[p] === 0) p++; idx[i] = p < e ? p : -1; }
    return l.child.take(idx, true);
  }),
});

/** Whether `a` comes before `b` when -0 is below 0 and NaN above everything. */
const before = (a: number, b: number): boolean => a < b || (a === a && b !== b) || (a === 0 && b === 0 && Object.is(a, -0) && !Object.is(b, -0));
const bestLoop = perKey((d: ArrayLike<number>, ok: Uint8Array | null, start: Int32Array, end: Int32Array, max: boolean, idx: Int32Array): void => {
  for (let i = 0; i < start.length; i++) {
    let best = -1;
    for (let p = start[i]!, e = end[i]!; p < e; p++) if ((ok === null || ok[p] === 1) && (best < 0 || (max ? d[p]! > d[best]! : d[p]! < d[best]!))) best = p;
    idx[i] = best;
  }
});
function extreme(name: string, aliases: readonly string[], description: string, max: boolean): ScalarFunction {
  return fn(name, aliases, array('array'), description, `${name}(array)`, {
    returnType({ types: [t] }) { if (!isPlainList(t!)) throw planErr(`${name} does not support type ${typeToString(t!)}`); return t.item.type; },
    invoke: kernel(([a], n) => {
      const l = lists(a!, n), c = l.child.plain(), idx = new Int32Array(n), ok = c.validBytes(), t = c.type, s = storageOf(t);
      if (!isFloat(t) && s !== 'str' && !isNested(t) && s !== 'bin' && s !== 'interval') bestLoop(cls(c.data))(c.data as NumData, ok, l.start, l.end, max, idx);
      else {
        const sign = max ? -1 : 1, before = isNested(t) ? (a: number, b: number): number => sign * extremeOrder(t, c.get(a), c.get(b)) : nestedOrder(c, max, max);
        for (let i = 0; i < n; i++) {
          let best = -1;
          for (let p = l.start[i]!, e = l.end[i]!; p < e; p++) if ((ok === null || ok[p] === 1) && (best < 0 || before(p, best) < 0)) best = p;
          idx[i] = best;
        }
      }
      return l.child.take(idx, true);
    }),
  });
}

// ---------------------------------------------------------------------------------------------------------------- reordering

const reverseRows = (l: Lists, t: DataType): Vector => gather(t, l, countAll(l), (i, out, at) => { for (let p = l.end[i]! - 1, s = l.start[i]!; p >= s; p--) out[at++] = p; return at; });
function compactRows(l: Lists, t: DataType, d: Vector): Vector {
  const ok = l.child.validBytes();
  return ok === null ? d : gather(t, l, countAll(l), (i, out, at) => { for (let p = l.start[i]!, e = l.end[i]!; p < e; p++) if (ok[p] === 1) out[at++] = p; return at; });
}
function flatType(t: DataType): DataType {
  if (!isPlainList(t) || !(isPlainList(t.item.type) || t.item.type.kind === 'FixedSizeList')) return t;
  const inner = t.item.type;
  return t.kind === 'LargeList' || inner.kind === 'LargeList' ? D.LargeList(inner.item) : D.List(inner.item);
}
const flatten = fn('flatten', [], array('array'), `Converts an array of arrays to a flat array.

- Applies to any depth of nested arrays
- Does not change arrays that are already flat

The flattened array contains all the elements from all source arrays.`, 'flatten(array)', {
  returnType: ({ types }) => flatType(types[0]!),
  invoke: kernel(([a], n, ctx) => {
    const t = ctx.returnType;
    if (t.kind === 'Null' || t === a!.type || typeEquals(flatType(a!.type), a!.type)) return toVector(a!, n);
    // A null fixed-size list still holds its elements, all null.
    const l = lists(a!, n), kid = l.child, inner = fromLists(D.List(itemType(t)), lists(kid.type.kind === 'FixedSizeList' ? kid.withValidity(null) : kid, kid.length)), o = inner.offsets!;
    return fromLists(t, { child: inner.children[0]!, start: l.start.map((p) => o[p]!), end: l.end.map((p) => o[p]!), valid: l.valid });
  }),
});

/** Orders values of one type. Nulls inside nested values follow `nullsFirst`, whatever the direction. */
function nestedOrder(v: Vector, desc: boolean, nullsFirst: boolean): (a: number, b: number) => number {
  const sign = desc ? -1 : 1, nf = nullsFirst ? -1 : 1, t = v.type, s = storageOf(t), ok = v.validBytes();
  let cmp: (a: number, b: number) => number;
  if (s === 'str') { const d = v.data as string[]; cmp = (a, b) => sign * cmpStr(d[a]!, d[b]!); }
  else if (t.kind === 'Struct') { const kids = v.children.map((c) => nestedOrder(c.plain(), desc, nullsFirst)); cmp = (a, b) => { for (const k of kids) { const r = k(a, b); if (r !== 0) return r; } return 0; }; }
  else if (s === 'list') {
    const c = nestedOrder(v.children[0]!.plain(), desc, nullsFirst), o = v.offsets!;
    cmp = (a, b) => {
      const x = o[a]!, y = o[b]!, m = o[a + 1]! - x, n = o[b + 1]! - y;
      for (let k = 0; k < m && k < n; k++) { const r = c(x + k, y + k); if (r !== 0) return r; }
      return sign * (m - n);
    };
  } else if (isFloat(t)) { const d = v.data as Float64Array; cmp = (a, b) => (before(d[a]!, d[b]!) ? -sign : before(d[b]!, d[a]!) ? sign : 0); }
  else cmp = (a, b) => sign * cmpRaw(t, v.get(a), v.get(b));
  return ok === null ? cmp : (a, b) => (ok[a] === 0 || ok[b] === 0 ? (ok[a] === ok[b] ? 0 : ok[a] === 0 ? nf : -nf) : cmp(a, b));
}
function sortRows(l: Lists, t: DataType, desc: boolean, nullsFirst: boolean): Vector {
  const c = l.child, n = l.start.length, d = c.data, ok = c.validity;
  // Arrow orders by total order, exactly as typed arrays sort: -0 before 0, NaN last.
  if (c.codes === null && !Array.isArray(d) && storageOf(c.type) !== 'bool' && !isNested(c.type)) {
    const total = countAll(l), out = new (d.constructor as new (n: number) => Float64Array)(total), src = d as Float64Array, offsets = new Int32Array(n + 1), valid = ok === null ? null : new Uint8Array(total);
    for (let i = 0, at = 0; i < n; i++, offsets[i] = at) {
      const s = l.start[i]!, e = l.end[i]!;
      let nulls = 0;
      if (ok !== null) for (let p = s; p < e; p++) nulls += 1 - ok[p]!;
      let k = nullsFirst ? at + nulls : at;
      const from = k;
      for (let p = s; p < e; p++) if (ok === null || ok[p] === 1) out[k++] = src[p]!;
      if (k - from > 1) { const part = out.subarray(from, k).sort(); if (desc) part.reverse(); }
      valid?.fill(1, from, k);
      at += e - s;
    }
    return Vector.list(t, offsets, new Vector(c.type, total, out, valid), l.valid);
  }
  const cmp = nestedOrder(c.plain(), desc, nullsFirst);
  return gather(t, l, countAll(l), (i, out, at) => {
    const len = l.end[i]! - l.start[i]!, row = new Array<number>(len);
    for (let k = 0; k < len; k++) row[k] = l.start[i]! + k;
    if (len > 1) row.sort(cmp);
    for (let k = 0; k < len; k++) out[at++] = row[k]!;
    return at;
  });
}
const arraySort = fn('array_sort', ['list_sort'], sig.oneOf(array('array'), array('array', 'string'), array('array', 'string', 'string')), 'Sort array.', 'array_sort(array[, order[, nulls_order]])', {
  returnType: sameAsFirst,
  invoke: kernel(([a, ...opts], n) => {
    const t = a!.type, v = toVector(a!, n);
    if (n === 0 || t.kind === 'Null') return v;
    const [order, nulls] = opts.map((o) => reader(o)(0) as string | null);
    if (order === null || nulls === null) return Vector.nulls(t, n);
    const dir = order?.toUpperCase() ?? 'ASC', at = nulls?.toUpperCase() ?? 'NULLS FIRST';
    if (dir !== 'ASC' && dir !== 'DESC') throw execErr('the second parameter of array_sort expects DESC or ASC');
    if (at !== 'NULLS FIRST' && at !== 'NULLS LAST') throw execErr('the third parameter of array_sort expects NULLS FIRST or NULLS LAST');
    if (!isPlainList(t)) throw execErr('array_sort expects list for first argument');
    return t.item.type.kind === 'Null' ? v : sortRows(lists(a!, n), t, dir === 'DESC', at === 'NULLS FIRST');
  }),
});

// --------------------------------------------------------------------------------------------------------------------- sets

/** Drops repeated elements, keeping the first of each. Null is a value like any other. */
function distinctRows(l0: Lists, t: DataType): Vector {
  const l = { ...l0, child: withoutNegZero(l0.child) }, [[id], size] = idsOf([l.child]) as [[Int32Array], number], seen = new Int32Array(size);
  return gather(t, l, countAll(l), (i, out, at) => {
    for (let p = l.start[i]!, e = l.end[i]!; p < e; p++) if (seen[id[p]!] !== i + 1) { seen[id[p]!] = i + 1; out[at++] = p; }
    return at;
  });
}
type SetRow = (seen: Int32Array, a: Int32Array, aFrom: number, aTo: number, b: Int32Array, bFrom: number, bTo: number, out: Int32Array, at: number, i: number, base: number) => number;
function setOperation(name: string, description: string, syntax: string, row: SetRow): ScalarFunction {
  return fn(name, [name.replace('array', 'list')], array('array', 'array'), description, syntax, {
    returnType: ({ types: [a, b] }) => (a!.kind !== 'Null' ? a! : b!.kind === 'Null' ? D.List(D.Null) : b!),
    invoke: kernel(([a, b], n, ctx) => {
      const t = ctx.returnType;
      if (a!.type.kind === 'Null' || b!.type.kind === 'Null') return Vector.nulls(t, n);
      const l = lists(a!, n), r = lists(b!, n);
      if (name !== 'array_except' && l.child.type.kind === 'Null') return distinctRows(r, t);
      const x = withoutNegZero(l.child), y = withoutNegZero(r.child).withType(x.type), [[xi, yi], size] = idsOf([x, y]) as [[Int32Array, Int32Array], number];
      // Two marks per row: odd for the row's own elements, even for those already written.
      const seen = new Int32Array(size), base = x.length;
      return gather(t, { ...l, child: x }, countAll(l) + countAll(r), (i, out, at) => row(seen, xi, l.start[i]!, l.end[i]!, yi, r.start[i]!, r.end[i]!, out, at, i, base), bothValid(l.valid, r.valid), y);
    }),
  });
}
const unionRow: SetRow = (seen, a, af, at_, b, bf, bt, out, at, i, base) => {
  const mark = i + 1;
  for (let p = af; p < at_; p++) if (seen[a[p]!] !== mark) { seen[a[p]!] = mark; out[at++] = p; }
  for (let p = bf; p < bt; p++) if (seen[b[p]!] !== mark) { seen[b[p]!] = mark; out[at++] = base + p; }
  return at;
};
/** Order follows the longer list, or the first when both are equally long. */
const intersectRow: SetRow = (seen, a, af, at_, b, bf, bt, out, at, i, base) => {
  const here = 2 * i + 1, done = here + 1, swap = at_ - af < bt - bf;
  const [look, lf, lt, probe, pf, pt, add] = swap ? [a, af, at_, b, bf, bt, base] : [b, bf, bt, a, af, at_, 0];
  for (let p = lf; p < lt; p++) seen[look[p]!] = here;
  for (let p = pf; p < pt; p++) if (seen[probe[p]!] === here) { seen[probe[p]!] = done; out[at++] = add + p; }
  return at;
};
const exceptRow: SetRow = (seen, a, af, at_, b, bf, bt, out, at, i) => {
  const mark = i + 1;
  for (let p = bf; p < bt; p++) seen[b[p]!] = mark;
  for (let p = af; p < at_; p++) if (seen[a[p]!] !== mark) { seen[a[p]!] = mark; out[at++] = p; }
  return at;
};

// ------------------------------------------------------------------------------------------------------------------- strings

const ARROW_TEXT: CastOptions = { safe: true, format: { ...DEFAULT_FORMAT, durationFormat: 'iso8601' } };
/** Text of each element, or null. Nested lists are walked by the caller. */
function leafTexts(v: Vector): (string | null)[] {
  const t = v.type, s = storageOf(t);
  if (s === 'null') return [];
  if (t.kind === 'Float32' || t.kind === 'Float64') { const f = t.kind === 'Float32'; return Array.from(v, (x) => (x === null ? null : rustFloat(x as number, f))); }
  if (s !== 'str') { if (t.kind === 'Struct' || t.kind === 'Map' || !canCast(t, D.Utf8)) throw notImpl(`Unsupported data type in array_to_string: ${typeToString(t)}`); v = castVector(v, D.Utf8, ARROW_TEXT).plain(); }
  return v.validity === null ? (v.data as string[]) : (v.data as string[]).map((x, i) => (v.validity![i] === 1 ? x : null));
}
type Walk = (from: number, to: number, nullText: string | null, out: string[]) => void;
function walker(v: Vector): Walk {
  if (isList(v.type)) {
    const l = lists(v, v.length), inner = walker(l.child);
    return (from, to, nullText, out) => { for (let p = from; p < to; p++) if (l.valid === null || l.valid[p] === 1) inner(l.start[p]!, l.end[p]!, nullText, out); else if (nullText !== null) out.push(nullText); };
  }
  const leaf = leafTexts(v.plain());
  return (from, to, nullText, out) => { if (leaf.length > 0) for (let p = from; p < to; p++) { const x = leaf[p] ?? nullText; if (x !== null) out.push(x); } };
}
const arrayToString = fn('array_to_string', ['list_to_string', 'array_join', 'list_join'], sig.oneOf(array('array', 'string', 'string'), array('array', 'string')), 'Converts each element to its text representation.', 'array_to_string(array, delimiter[, null_string])', {
  returnType: always(D.Utf8),
  invoke: kernel(([a, d, z], n) => {
    if (!isPlainList(a!.type)) throw execErr('array_to_string expects list as first argument');
    const l = lists(a!, n), delim = reader(d!), nullText = z === undefined ? (): Raw => null : reader(z), out = new Array<Raw>(n).fill(null);
    let walk: Walk | null = null;
    for (let i = 0; i < n; i++) {
      const by = delim(i) as string | null;
      if (by === null || (l.valid !== null && l.valid[i] === 0)) continue;
      const parts: string[] = [];
      (walk ??= walker(l.child))(l.start[i]!, l.end[i]!, nullText(i) as string | null, parts);
      out[i] = parts.join(by);
    }
    return Vector.from(D.Utf8, out);
  }),
});
const text = exactly(native.String);
const stringToArray = fn('string_to_array', ['string_to_list'], sig.oneOf(sig.coercible(text, text), sig.coercible(text, text, text)), 'Splits a string into an array of substrings based on a delimiter. Any substrings matching the optional `null_str` argument are replaced with NULL.', 'string_to_array(str, delimiter[, null_str])', {
  returnType: ({ types }) => D.List(types[0]!),
  invoke: kernel(([a, d, z], n, ctx) => {
    const str = reader(a!), delim = reader(d!), nullText = z === undefined ? (): Raw => null : reader(z), offsets = new Int32Array(n + 1), valid = new Uint8Array(n), out: Raw[] = [];
    for (let i = 0; i < n; i++) {
      const s = str(i) as string | null, by = delim(i) as string | null, skip = nullText(i);
      if (s !== null) {
        valid[i] = 1;
        if (s !== '') for (const p of by === null ? s : by === '' ? [s] : s.split(by)) out.push(p === skip ? null : p);
      }
      offsets[i + 1] = out.length;
    }
    return Vector.list(ctx.returnType, offsets, Vector.from(itemType(ctx.returnType), out), valid);
  }),
});

// -------------------------------------------------------------------------------------------------------------------- ranges

const MAX_DAY = 95_026_236, MIN_DAY = -96_465_292;
/** Adds an interval to a day number: months, then days, then whole days' worth of nanoseconds. Null out of range. */
function shiftDay(day: number | null, iv: IntervalValue): number | null {
  if (day === null || day > MAX_DAY || day < MIN_DAY) return null;
  const d = (iv.months === 0 ? day : addMonthsToDays(day, iv.months)) + iv.days + Number(iv.nanos / NS_PER_DAY);
  return d > MAX_DAY || d < MIN_DAY ? null : d;
}
const debugInterval = (v: IntervalValue): string => `IntervalMonthDayNano { months: ${v.months}, days: ${v.days}, nanoseconds: ${v.nanos} }`;
function goesDown(name: string, v: IntervalValue): boolean {
  const down = v.months < 0 || v.days < 0 || v.nanos < 0n;
  if (down && (v.months > 0 || v.days > 0 || v.nanos > 0n)) throw execErr(`Interval argument to ${name} must not have mixed signs`);
  return down;
}

function range(name: string, inclusive: boolean): ScalarFunction {
  const int = implicitly(native.Int64, ['Integer'], native.Int64), interval = implicitly(native.Interval('MonthDayNano'), ['Interval'], native.Interval('MonthDayNano'));
  const date = implicitly(native.Date, [native.String], native.Date), ts = exactly('Timestamp');
  const tooLarge = (count: bigint, reason: string): Error => execErr(`Range too large to materialize: failed to allocate ${count} elements: memory allocation failed because ${reason}`);
  const ints = kernel((args, n, ctx) => {
    const get = args.map(reader), one = (): Raw => 1, zero = (): Raw => 0;
    const [from, to, by] = args.length === 1 ? [zero, get[0]!, one] : [get[0]!, get[1]!, get[2] ?? one];
    const offsets = new Int32Array(n + 1), valid = new Uint8Array(n);
    let total = 0, big = false;
    for (let i = 0; i < n; i++) {
      const a = from(i) as number | bigint | null, b = to(i) as number | bigint | null, s = by(i) as number | bigint | null;
      if (a !== null && b !== null && s !== null) {
        if (s === 0) throw execErr(`step can't be 0 for function ${name}(start [, stop, step])`);
        valid[i] = 1;
        big ||= typeof a === 'bigint' || typeof b === 'bigint' || typeof s === 'bigint';
        const up = s > 0, start = BigInt(a), limit = BigInt(b) + (inclusive ? 0n : up ? -1n : 1n);
        if (up ? start <= limit : start >= limit) {
          const count = (limit - start) / BigInt(s) + 1n;
          if (count > 1152921504606846975n) throw tooLarge(count > 18446744073709551615n ? 18446744073709551615n : count, "the computed capacity exceeded the collection's maximum");
          total += Number(count);
          if (total > 2147483647) throw tooLarge(count, 'the memory allocator returned an error');
        }
      }
      offsets[i + 1] = total;
    }
    const t = ctx.returnType, room = <A>(make: () => A): A => { try { return make(); } catch { throw tooLarge(BigInt(total), 'the memory allocator returned an error'); } };
    if (!big) {
      const out = room(() => new Float64Array(total));
      for (let i = 0; i < n; i++) for (let k = offsets[i]!, e = offsets[i + 1]!, v = k < e ? (from(i) as number) : 0, s = k < e ? (by(i) as number) : 0; k < e; k++, v += s) out[k] = v + 0;
      return Vector.list(t, offsets, new Vector(D.Int64, total, out), valid);
    }
    const out = room(() => new BigInt64Array(total));
    for (let i = 0; i < n; i++) for (let k = offsets[i]!, v = valid[i] === 1 ? BigInt(from(i) as number) : 0n, s = valid[i] === 1 ? BigInt(by(i) as number) : 0n; k < offsets[i + 1]!; k++, v += s) out[k] = v;
    return Vector.list(t, offsets, new Vector(D.Int64, total, out), valid);
  });
  /** Rows of dates or timestamps: `row` writes the values between two ends that are not null. */
  const steps = (item: (t: DataType) => DataType, row: (from: Raw, to: Raw, step: IntervalValue, t: DataType, out: Raw[]) => void): ScalarFunction['invoke'] => kernel(([a, b, c], n, ctx) => {
    const t = item(a!.type), from = reader(castVector(toVector(a!, n), t)), to = reader(castVector(toVector(b!, n), item(b!.type))), by = reader(c!), offsets = new Int32Array(n + 1), valid = new Uint8Array(n), out: Raw[] = [];
    for (let i = 0; i < n; i++) {
      const x = from(i), y = to(i), s = by(i) as IntervalValue | null;
      if (x !== null && y !== null && s !== null) { valid[i] = 1; row(x, y, s, t, out); }
      offsets[i + 1] = out.length;
    }
    return Vector.list(ctx.returnType, offsets, Vector.from(t, out), valid);
  });
  const dates = steps(() => D.Date32, (from, to, step, _, out) => {
    if (step.months === 0 && step.days === 0) throw execErr('Cannot generate date range less than 1 day.');
    const down = goesDown(name, step), stop = inclusive ? (to as number) : shiftDay(to as number, step.neg());
    if (stop === null) { const day = to as number; throw execErr(`Cannot generate date range where stop ${day} (${day > MAX_DAY || day < MIN_DAY ? 'unknown date' : formatDate(day)}) - ${debugInterval(step)}) overflows`); }
    for (let d = from as number | null; d !== null && (down ? d >= stop : d <= stop); d = shiftDay(d, step)) out.push(d);
  });
  const nanos = (t: DataType): DataType => D.Timestamp('Nanosecond', t.kind === 'Timestamp' ? t.tz : null);
  const times = steps(nanos, (from, to, step, t, out) => {
    if (step.isZero) throw execErr(`Interval argument to ${name} must not be 0`);
    const down = goesDown(name, step), stop = BigInt(to as number), tz = t.kind === 'Timestamp' ? t.tz : null;
    let at = BigInt(from as number);
    while (down ? (inclusive ? at >= stop : at > stop) : inclusive ? at <= stop : at < stop) {
      let next: bigint;
      try { next = addInterval(at, 'Nanosecond', tz, step); } catch { break; }
      out.push(at);
      at = next;
    }
  });
  return fn(name, [], sig.oneOf(sig.coercible(int), sig.coercible(int, int), sig.coercible(int, int, int), sig.coercible(date, date, interval), sig.coercible(ts, ts, interval)),
    inclusive ? 'Similar to the range function, but it includes the upper bound.'
      : 'Returns an Arrow array between start and stop with step. The range start..end contains all values with start <= x < end. It is empty if start >= end. Step cannot be 0.',
    `${name}(stop)\n${name}(start, stop[, step])`, {
      returnType({ types }) {
        if (types.some((t) => t.kind === 'Null')) return D.Null;
        const t = types[0]!;
        if (t.kind === 'Date64' || types[1]?.kind === 'Date64') return D.List(D.Date32);
        return D.List(t.kind === 'Timestamp' ? nanos(t) : t);
      },
      invoke(args, ctx) {
        if (args.some((a) => a.type.kind === 'Null')) return Scalar.null();
        const k = args[0]!.type.kind;
        return (k === 'Int64' ? ints : k === 'Timestamp' ? times : dates)(args, ctx);
      },
    }, ['start', 'end', 'step']);
}

export const arrayFunctions: readonly ScalarFunction[] = [
  makeArray,
  extend('array_append', ['list_append', 'array_push_back', 'list_push_back'], 'Appends an element to the end of an array.', false),
  extend('array_prepend', ['list_prepend', 'array_push_front', 'list_push_front'], 'Prepends an element to the beginning of an array.', true),
  arrayConcat, arraysZip, arrayRepeat, arrayResize,
  arrayDims, arrayNdims, arrayLength, cardinality, empty,
  arrayHas,
  hasSome('array_has_all', ['list_has_all'], 'Returns true if all elements of sub_array exist in array.', true),
  hasSome('array_has_any', ['list_has_any', 'arrays_overlap'], 'Returns true if the arrays have any elements in common.', false),
  arrayPosition, arrayPositions,
  remove('array_remove', 'Removes the first element from the array equal to the given value. NULL elements already in the array are preserved when removing a non-NULL value. If `element` evaluates to NULL, the result is NULL rather than removing NULL entries.', 1),
  remove('array_remove_n', 'Removes the first `max` elements from the array equal to the given value. NULL elements already in the array are preserved when removing a non-NULL value. If `element` evaluates to NULL, the result is NULL rather than removing NULL entries.', 'argument'),
  remove('array_remove_all', 'Removes all elements from the array equal to the given value. NULL elements already in the array are preserved when removing a non-NULL value. If `element` evaluates to NULL, the result is NULL rather than removing NULL entries.', Infinity),
  replace('array_replace', 'Replaces the first occurrence of the specified element with another specified element.', 1),
  replace('array_replace_n', 'Replaces the first `max` occurrences of the specified element with another specified element.', 'argument'),
  replace('array_replace_all', 'Replaces all occurrences of the specified element with another specified element.', Infinity),
  arrayElement, arraySlice,
  reshape('array_pop_front', 'list_pop_front', 'Returns the array without the first element.', popped(1, 0), noPop('array_pop_front')),
  reshape('array_pop_back', 'list_pop_back', 'Returns the array without the last element.', popped(0, 1), noPop('array_pop_back')),
  arrayAnyValue,
  extreme('array_max', ['list_max'], 'Returns the maximum value in the array.', true),
  extreme('array_min', [], 'Returns the minimum value in the array.', false),
  reshape('array_reverse', 'list_reverse', 'Returns the array with the order of the elements reversed.', reverseRows),
  reshape('array_compact', 'list_compact', 'Removes null values from the array.', compactRows),
  reshape('array_distinct', 'list_distinct', 'Returns distinct values from the array after removing duplicates, in the order they first appear.', distinctRows),
  flatten, arraySort,
  setOperation('array_union', 'Returns an array of elements that are present in both arrays (all elements from both arrays) without duplicates.', 'array_union(array1, array2)', unionRow),
  setOperation('array_intersect', 'Returns an array of elements in the intersection of array1 and array2.', 'array_intersect(array1, array2)', intersectRow),
  setOperation('array_except', 'Returns an array of the elements that appear in the first array but not in the second.', 'array_except(array1, array2)', exceptRow),
  arrayToString, stringToArray,
  range('range', false), range('generate_series', true),
  ...arrayMathFunctions,
];
