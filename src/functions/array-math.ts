/* Number functions over lists, and the list helpers that the other nested functions share. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, isList, isNumeric, typeToString, type DataType, type ListType } from '../arrow/datatype.ts';
import { Scalar, Vector, elementField, type Datum } from '../arrow/vector.ts';
import { execErr, internalErr, planErr } from '../util/errors.ts';
import { allScalar } from './kernels.ts';
import { sig, signature } from './signature.ts';
import type { CallContext, FunctionDoc, ScalarFunction } from './types.ts';

// ------------------------------------------------------------------------------------------------------- shared helpers

/**
 * The lists of a column, row by row: row `i` holds elements `start[i]` up to `end[i]` of `child`. Null rows are always empty.
 * A constant repeats one range for every row, so its elements are not copied.
 */
export interface Lists { readonly child: Vector; readonly start: Int32Array; readonly end: Int32Array; readonly valid: Uint8Array | null }

export function lists(d: Datum, n: number): Lists {
  if (d instanceof Scalar) {
    const child = d.value instanceof Vector ? d.value : Vector.empty(elementField(d.type).type);
    return { child, start: new Int32Array(n), end: new Int32Array(n).fill(child.length), valid: d.value === null ? new Uint8Array(n) : null };
  }
  const valid = d.nullCount === 0 ? null : d.validBytes();
  let start: Int32Array, end: Int32Array, child: Vector;
  if (d.codes !== null) {
    const p = d.dict!.plain(), o = p.offsets!, codes = d.codes;
    start = new Int32Array(n); end = new Int32Array(n); child = p.children[0]!;
    for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) { start[i] = o[codes[i]!]!; end[i] = o[codes[i]! + 1]!; }
    return { child, start, end, valid };
  }
  const o = d.offsets!, base = o[0]!, last = o[n]!;
  child = d.children[0]!;
  // Look only at the elements this column uses: a slice shares the child of the whole.
  if (base > 0 || last < child.length) child = child.slice(base, last - base);
  if (base === 0) { start = o.subarray(0, n); end = valid === null ? o.subarray(1) : o.slice(1); }
  else { start = new Int32Array(n); end = new Int32Array(n); for (let i = 0; i < n; i++) { start[i] = o[i]! - base; end[i] = o[i + 1]! - base; } }
  if (valid !== null) for (let i = 0; i < n; i++) if (valid[i] === 0) end[i] = start[i]!;
  return { child, start, end, valid };
}
/** Number of elements over all rows. */
export function countAll(l: Lists): number { let k = 0; for (let i = 0; i < l.start.length; i++) k += l.end[i]! - l.start[i]!; return k; }

/** Runs a kernel written for columns. A call with only constants sees one row, and its result becomes a constant. */
export function kernel(f: (args: readonly Datum[], n: number, ctx: CallContext) => Vector): ScalarFunction['invoke'] {
  return (args, ctx) => (allScalar(args) ? Scalar.fromVector(f(args, 1, ctx), 0) : f(args, ctx.n, ctx));
}
export function checkCount(name: string, args: readonly unknown[], want: number): void {
  if (args.length !== want) throw execErr(`${name} function requires ${want} argument${want === 1 ? '' : 's'}, got ${args.length}`);
}
/** Rows valid in both. */
export function bothValid(a: Uint8Array | null, b: Uint8Array | null): Uint8Array | null {
  if (a === null || b === null) return a ?? b;
  return a.map((x, i) => x & b[i]!);
}
const isRealList = (t: DataType): t is ListType => t.kind === 'List' || t.kind === 'LargeList' || t.kind === 'FixedSizeList';
export const section = 'Array Functions';

// ------------------------------------------------------------------------------------------------------------- type rules

/** The same nesting with plain lists instead of fixed-size ones and Float64 at the bottom. */
function toFloatBase(t: DataType): DataType {
  if (!isList(t)) return D.Float64;
  const item = t.item.withType(toFloatBase(t.item.type)).withMetadata({});
  return t.kind === 'FixedSizeList' ? D.List(item) : { kind: t.kind, item } as DataType;
}
const FLOATS = D.List(D.Float64);
function coerceOne(name: string, t: DataType): DataType {
  if (t.kind === 'Null') return FLOATS;
  if (!isRealList(t)) throw planErr(`${name} does not support type ${typeToString(t)}`);
  return toFloatBase(t);
}
/** Two lists: LargeList as soon as one is. */
function coercePair(name: string, types: readonly DataType[]): DataType[] {
  checkCount(name, types, 2);
  const out = types.map((t) => coerceOne(name, t));
  return types.some((t) => t.kind === 'LargeList') ? out.map((t) => D.LargeList((t as ListType).item)) : out;
}

interface Floats extends Lists { readonly x: Float64Array; readonly ok: Uint8Array | null }
function floats(d: Datum, n: number): Floats {
  const l = lists(d, n), c = l.child.plain();
  if (c.type.kind !== 'Float64') throw internalErr(`could not cast array of type ${typeToString(c.type)} to arrow_array::array::primitive_array::PrimitiveArray<arrow_array::types::Float64Type>`);
  return { ...l, x: c.data as Float64Array, ok: c.validity };
}
const hasNull = (l: Floats, i: number): boolean => { if (l.ok !== null) for (let k = l.start[i]!; k < l.end[i]!; k++) if (l.ok[k] === 0) return true; return false; };

// ------------------------------------------------------------------------------------------------- overflow-safe squares

const word = new Float64Array(1), bits = new Int32Array(word.buffer);
/** A power of two that brings the largest magnitude close to 1, or 0 when plain arithmetic is all that can be done. */
function normScale(n: number, at: (i: number) => number): number {
  let max = 0;
  for (let i = 0; i < n; i++) { const v = Math.abs(at(i)); if (v > max) max = v; }
  if (max === 0 || max === Infinity) return 0;
  word[0] = max;
  return 2 ** -Math.max(((bits[1]! >>> 20) & 0x7ff) - 1023, -1022);
}
/** Whether a sum of squares may have lost its value to overflow or underflow. */
const needsScale = (sum: number, len: number): boolean => !(1024 * len * 2.2250738585072014e-308 <= sum && sum < Infinity);

// ------------------------------------------------------------------------------------------------------------- functions

const fn = (name: string, aliases: readonly string[], description: string, syntax: string, f: Omit<ScalarFunction, 'name' | 'aliases' | 'signature' | 'doc'>): ScalarFunction =>
  ({ name, aliases, signature: signature(sig.userDefined), ...f, doc: { description, syntax, section } satisfies FunctionDoc });

/** One number per list: `add` folds the valid elements, `done` gets the total and their count. Null when there are none. */
function fold(name: string, alias: string, description: string, init: number, add: (a: number, x: number) => number, done: (a: number, count: number) => number): ScalarFunction {
  return fn(name, [alias], description, `${name}(array)`, {
    coerceTypes(types) { checkCount(name, types, 1); return [coerceOne(name, types[0]!)]; },
    returnType: () => D.Float64,
    invoke: kernel(([a], n) => {
      const { x, ok, start, end } = floats(a!, n), out = new Float64Array(n), valid = new Uint8Array(n);
      for (let i = 0; i < n; i++) {
        let acc = init, c = 0;
        for (let k = start[i]!, e = end[i]!; k < e; k++) if (ok === null || ok[k] === 1) { acc = add(acc, x[k]!); c++; }
        if (c > 0) { out[i] = done(acc, c); valid[i] = 1; }
      }
      return new Vector(D.Float64, n, out, valid);
    }),
  });
}

/** Element by element over two lists of equal length. */
function zipWith(name: string, alias: string, description: string, f: (a: number, b: number) => number): ScalarFunction {
  return fn(name, [alias], description, `${name}(array1, array2)`, {
    coerceTypes: (types) => coercePair(name, types),
    returnType: ({ types }) => types[0]!,
    invoke: kernel(([p, q], n, ctx) => {
      const a = floats(p!, n), b = floats(q!, n), valid = bothValid(a.valid, b.valid), offsets = new Int32Array(n + 1);
      const out = new Float64Array(countAll(a)), ok = a.ok === null && b.ok === null ? null : new Uint8Array(out.length).fill(1);
      let at = 0;
      for (let i = 0; i < n; i++) {
        if (valid === null || valid[i] === 1) {
          const s = a.start[i]!, t = b.start[i]!, len = a.end[i]! - s, m = b.end[i]! - t;
          if (len !== m) throw execErr(`${name} requires both list inputs to have the same length per row, got ${len} and ${m} at row ${i}`);
          for (let k = 0; k < len; k++, at++) {
            out[at] = f(a.x[s + k]!, b.x[t + k]!);
            if (ok !== null && ((a.ok !== null && a.ok[s + k] === 0) || (b.ok !== null && b.ok[t + k] === 0))) ok[at] = 0;
          }
        }
        offsets[i + 1] = at;
      }
      return Vector.list(ctx.returnType, offsets, new Vector(D.Float64, at, out.subarray(0, at), ok === null ? null : ok.subarray(0, at)), valid);
    }),
  });
}

/** One number from two lists of equal length. Null when a list or one of its elements is null, or when `f` gives null. */
function measure(name: string, aliases: readonly string[], description: string, coerceTypes: (types: readonly DataType[]) => DataType[],
  mismatch: (a: number, b: number) => string, f: (a: Float64Array, s: number, b: Float64Array, t: number, len: number) => number | null): ScalarFunction {
  return fn(name, aliases, description, `${name}(array1, array2)`, {
    coerceTypes,
    returnType: () => D.Float64,
    invoke: kernel(([p, q], n) => {
      if (p!.type.kind !== q!.type.kind || !isRealList(p!.type)) throw execErr(`${name} does not support types ${typeToString(p!.type)} and ${typeToString(q!.type)}`);
      const a = floats(p!, n), b = floats(q!, n), out = new Float64Array(n), valid = new Uint8Array(n);
      for (let i = 0; i < n; i++) {
        if ((a.valid !== null && a.valid[i] === 0) || (b.valid !== null && b.valid[i] === 0)) continue;
        const s = a.start[i]!, t = b.start[i]!, len = a.end[i]! - s, m = b.end[i]! - t;
        // `array_distance` looks for null elements before it compares the lengths, the others after.
        const nulls = hasNull(a, i) || hasNull(b, i);
        if (len !== m && !(nulls && name === 'array_distance')) throw execErr(mismatch(len, m));
        const r = nulls ? null : f(a.x, s, b.x, t, len);
        if (r !== null) { out[i] = r; valid[i] = 1; }
      }
      return new Vector(D.Float64, n, out, valid);
    }),
  });
}
const sameLength = (name: string) => (a: number, b: number): string => `${name} requires both list inputs to have the same length, got ${a} and ${b}`;

function distance(a: Float64Array, s: number, b: Float64Array, t: number, len: number): number {
  let sum = -0; // what Rust's `sum` gives for no elements
  for (let k = 0; k < len; k++) { const d = a[s + k]! - b[t + k]!; sum += d * d; }
  const scale = needsScale(sum, len) ? normScale(len, (k) => a[s + k]! - b[t + k]!) : 0;
  if (scale === 0) return Math.sqrt(sum);
  sum = 0;
  for (let k = 0; k < len; k++) { const d = (a[s + k]! - b[t + k]!) * scale; sum += d * d; }
  return Math.sqrt(sum) / scale;
}
function dot(a: Float64Array, s: number, b: Float64Array, t: number, len: number): number {
  let sum = 0;
  for (let k = 0; k < len; k++) sum += a[s + k]! * b[t + k]!;
  return sum;
}
function cosine(a: Float64Array, s: number, b: Float64Array, t: number, len: number): number | null {
  let ab = 0, aa = 0, bb = 0;
  const sums = (p: number, q: number): void => {
    ab = aa = bb = 0;
    for (let k = 0; k < len; k++) { const x = a[s + k]! * p, y = b[t + k]! * q; ab += x * y; aa += x * x; bb += y * y; }
  };
  sums(1, 1);
  const both = !Number.isFinite(ab);
  const p = both || needsScale(aa, len) ? normScale(len, (k) => a[s + k]!) : 0, q = both || needsScale(bb, len) ? normScale(len, (k) => b[t + k]!) : 0;
  if (p !== 0 || q !== 0) sums(p || 1, q || 1);
  if (aa === 0 || bb === 0) return null;
  const sim = Math.max(-1, Math.min(1, ab / (Math.sqrt(aa) * Math.sqrt(bb))));
  return Math.max(0, Math.min(2, 1 - sim));
}

const normalize = fn('array_normalize', ['list_normalize'], 'Returns the L2-normalized vector for the input numeric array, computed as `array[i] / sqrt(sum(array[i]^2))` per element. Returns NULL if the input is NULL, contains NULL elements, or has zero magnitude (all elements are zero). Returns an empty array for an empty input array.', 'array_normalize(array)', {
  coerceTypes(types) { checkCount('array_normalize', types, 1); return [coerceOne('array_normalize', types[0]!)]; },
  returnType: ({ types }) => types[0]!,
  invoke: kernel(([a], n, ctx) => {
    const l = floats(a!, n), { x, start, end } = l, offsets = new Int32Array(n + 1), out = new Float64Array(countAll(l)), valid = new Uint8Array(n);
    let at = 0;
    for (let i = 0; i < n; i++, offsets[i] = at) {
      if ((l.valid !== null && l.valid[i] === 0) || hasNull(l, i)) continue;
      const s = start[i]!, len = end[i]! - s;
      if (len === 0) { valid[i] = 1; continue; }
      let sum = 0;
      for (let k = 0; k < len; k++) sum += x[s + k]! * x[s + k]!;
      const scale = (needsScale(sum, len) && normScale(len, (k) => x[s + k]!)) || 1;
      if (scale !== 1) { sum = 0; for (let k = 0; k < len; k++) { const v = x[s + k]! * scale; sum += v * v; } }
      if (sum === 0) continue;
      const norm = Math.sqrt(sum);
      for (let k = 0; k < len; k++) out[at++] = (x[s + k]! * scale) / norm;
      valid[i] = 1;
    }
    return Vector.list(ctx.returnType, offsets, new Vector(D.Float64, at, out.subarray(0, at)), valid);
  }),
});

const scale = fn('array_scale', ['list_scale'], 'Returns a new array with each element of the input array multiplied by a scalar value, computed as `array[i] * scalar`. Returns NULL if the input row is NULL or the scalar is NULL. If a NULL element appears in the input array at position `i`, the result element at position `i` is NULL. Returns an empty array for an empty input array.', 'array_scale(array, scalar)', {
  coerceTypes(types) {
    checkCount('array_scale', types, 2);
    const [a, b] = types as [DataType, DataType];
    if (a.kind !== 'Null' && !isRealList(a)) throw planErr(`array_scale first argument must be a list type, got ${typeToString(a)}`);
    if (!isNumeric(b) && b.kind !== 'Null') throw planErr(`array_scale second argument must be numeric, got ${typeToString(b)}`);
    return [coerceOne('array_scale', a), D.Float64];
  },
  returnType: ({ types }) => types[0]!,
  invoke: kernel(([a, f], n, ctx) => {
    const l = floats(a!, n), fv = f instanceof Scalar ? f.toVector(n) : f!.plain(), fx = fv.data as Float64Array, valid = bothValid(l.valid, fv.validity);
    const offsets = new Int32Array(n + 1), out = new Float64Array(countAll(l)), ok = l.ok === null ? null : new Uint8Array(out.length);
    let at = 0;
    for (let i = 0; i < n; i++, offsets[i] = at) {
      if (valid !== null && valid[i] === 0) continue;
      const by = fx[i]!;
      for (let k = l.start[i]!, e = l.end[i]!; k < e; k++, at++) { out[at] = l.x[k]! * by; if (ok !== null) ok[at] = l.ok![k]!; }
    }
    return Vector.list(ctx.returnType, offsets, new Vector(D.Float64, at, out.subarray(0, at), ok === null ? null : ok.subarray(0, at)), valid);
  }),
});

function coerceDistance(types: readonly DataType[]): DataType[] {
  checkCount('array_distance', types, 2);
  return types.map((t) => {
    if (t.kind === 'Null') return D.Float64;
    if (isRealList(t) && isRealList(t.item.type)) throw planErr(`array_distance only supports one-dimensional arrays, got ${typeToString(t)}`);
    return coerceOne('array_distance', t);
  });
}

export const arrayMathFunctions: readonly ScalarFunction[] = [
  fold('array_sum', 'list_sum', 'Returns the sum of the elements of the input array, computed as `array[0] + array[1] + ...`. NULL elements are skipped (per SQL aggregate convention). Returns NULL if the input row is NULL, every element is NULL, or the array is empty.', 0, (a, x) => a + x, (a) => a),
  fold('array_avg', 'list_avg', 'Returns the arithmetic mean (sum divided by count) of the elements of the input array. NULL elements are skipped (per SQL aggregate convention) and excluded from the count. Returns NULL if the input row is NULL, every element is NULL, or the array is empty.', 0, (a, x) => a + x, (a, c) => a / c),
  fold('array_product', 'list_product', 'Returns the product of the elements in the input numeric array. NULL elements inside the array are skipped (matching SQL aggregate convention). Returns NULL if the input is NULL, every element is  NULL, or the array is empty. The result is always returned as `Float64`.', 1, (a, x) => a * x, (a) => a),
  normalize,
  scale,
  zipWith('array_add', 'list_add', 'Returns the element-wise sum of two numeric arrays of equal length, computed as `array1[i] + array2[i]` per position. NULL is propagated per element: if either input element at position `i` is NULL, the corresponding output element is NULL (positions are preserved). Returns NULL if either entire input array is NULL. Errors if the per-row lengths differ. Returns an empty array if both inputs are empty.', (a, b) => a + b),
  zipWith('array_subtract', 'list_subtract', 'Returns the element-wise difference of two numeric arrays of equal length, computed as `array1[i] - array2[i]` per position. NULL is propagated per element: if either input element at position `i` is NULL, the corresponding output element is NULL (positions are preserved). Returns NULL if either entire input array is NULL. Errors if the per-row lengths differ. Returns an empty array if both inputs are empty.', (a, b) => a - b),
  measure('array_distance', ['list_distance'], 'Returns the Euclidean distance between two one-dimensional input arrays of equal length.', coerceDistance, () => 'Both arrays must have the same length', distance),
  measure('inner_product', ['dot_product'], 'Returns the inner product (dot product) of two input arrays of equal length, computed as `sum(array1[i] * array2[i])`. Returns NULL if either array is NULL or contains NULL elements. Returns 0.0 for two empty arrays.', (t) => coercePair('inner_product', t), sameLength('inner_product'), dot),
  measure('cosine_distance', [], 'Returns the cosine distance between two input arrays of equal length. The cosine distance is defined as 1 - cosine_similarity, i.e. `1 - dot(a,b) / (||a|| * ||b||)`. Returns NULL if either array is NULL or contains only zeros.', (t) => coercePair('cosine_distance', t), sameLength('cosine_distance'), cosine),
];
