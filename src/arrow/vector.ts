import {
  DataType, type DataType as DT, Field, type StructType, type ListType, type UnionType, typeEquals, typeToString, isList,
} from './datatype.ts';
import { IntervalValue } from '../util/time.ts';
import { norm, MAX_SAFE, f16round } from '../util/num.ts';
import { arrowErr, internalErr } from '../util/errors.ts';
import { perKey, cls } from '../util/specialize.ts';

export function checkSlice(size: number, start: number, length: number): void {
  if (!Number.isSafeInteger(start) || start < 0 || !Number.isSafeInteger(length) || length < 0 || length > size - start) {
    throw arrowErr(`Invalid argument error: Slice at ${start} with length ${length} exceeds the range of ${size} rows`);
  }
}

/** The value of a union slot. */
export class UnionValue {
  readonly typeId: number;
  readonly value: Raw;
  constructor(typeId: number, value: Raw) { this.typeId = typeId; this.value = value; }
}
/**
 * An engine-level value. 64-bit integers and decimals (unscaled) are a `number` when exact and a `bigint` otherwise;
 * lists and maps are a `Vector` of their elements; structs are an array of field values.
 */
export type Raw = null | boolean | number | bigint | string | Uint8Array | IntervalValue | Vector | readonly Raw[] | UnionValue;

export type NumData = Int8Array | Int16Array | Int32Array | Uint8Array | Uint16Array | Uint32Array | Float32Array | Float64Array;
export type BigData = BigInt64Array | BigUint64Array | bigint[];
export type WideData = Float64Array | BigData;
/** The memory of a vector. Its type decides which kind it is. */
export type Data = NumData | BigData | string[] | Uint8Array[] | IntervalValue[];

/**
 * How values are laid out. `wide` holds 64-bit integers, timestamps and decimals: a Float64Array while every value is an
 * exact integer below 2^53, and BigInt storage once one is not.
 */
export type Storage = 'null' | 'bool' | 'i8' | 'i16' | 'i32' | 'u8' | 'u16' | 'u32' | 'f16' | 'f32' | 'f64' | 'wide' | 'str' | 'bin' | 'interval' | 'list' | 'struct' | 'union' | 'code';

export function storageOf(t: DT): Storage {
  switch (t.kind) {
    case 'Null': return 'null';
    case 'Boolean': return 'bool';
    case 'Int8': return 'i8';
    case 'Int16': return 'i16';
    case 'Int32': case 'Date32': case 'Time32': return 'i32';
    case 'UInt8': return 'u8';
    case 'UInt16': return 'u16';
    case 'UInt32': return 'u32';
    case 'Float16': return 'f16';
    case 'Float32': return 'f32';
    case 'Float64': return 'f64';
    case 'Int64': case 'UInt64': case 'Date64': case 'Time64': case 'Timestamp': case 'Duration':
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': return 'wide';
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return 'str';
    case 'Binary': case 'LargeBinary': case 'BinaryView': case 'FixedSizeBinary': return 'bin';
    case 'Interval': return 'interval';
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList': case 'Map': return 'list';
    case 'Struct': return 'struct';
    case 'Union': return 'union';
    case 'Dictionary': case 'RunEndEncoded': return 'code';
  }
}

const NO_CHILDREN: readonly Vector[] = [];
const NO_DATA: Data = new Uint8Array(0);
/** Longest column that keeps its decoded form. */
const KEEP_DECODED = 1 << 14;

export function allocNum(s: Storage, n: number): NumData {
  switch (s) {
    case 'bool': case 'u8': return new Uint8Array(n);
    case 'i8': return new Int8Array(n);
    case 'i16': return new Int16Array(n);
    case 'i32': return new Int32Array(n);
    case 'u16': return new Uint16Array(n);
    case 'u32': return new Uint32Array(n);
    case 'f16': case 'f32': return new Float32Array(n);
    case 'f64': case 'wide': return new Float64Array(n);
    default: throw internalErr(`no numeric storage for ${s}`);
  }
}
/** BigInt storage for a wide type. */
export function allocBig(t: DT, n: number): BigData {
  if (t.kind === 'UInt64') return new BigUint64Array(n);
  if (t.kind === 'Decimal128' || t.kind === 'Decimal256') return new Array<bigint>(n).fill(0n);
  return new BigInt64Array(n);
}
export const isBig = (d: Data): d is BigData => !(d instanceof Float64Array);

/** The element type of a list-like type; a map's elements are its key/value entries. */
export function elementField(t: DT): Field { return t.kind === 'Map' ? t.entries : (t as ListType).item; }

interface Kinds { string: string; number: number }
/** A value that a column can hold, or an error if it is something else. */
function given<K extends keyof Kinds>(type: DT, v: unknown, kind: K): Kinds[K] {
  if (typeof v === kind) return v as Kinds[K];
  throw arrowErr(`Invalid argument error: a column of ${typeToString(type)} is made of ${kind}s, got ${v instanceof Date ? 'a Date. Use vectorOf for JavaScript values' : `${typeof v} ${String(v)}`}`);
}
/** An immutable column of values of one Arrow type. */
export class Vector {
  readonly type: DT;
  readonly length: number;
  readonly data: Data;
  /** One byte per slot, 1 = valid. Null when nothing is null. */
  readonly validity: Uint8Array | null;
  /** Start of each list, plus the end of the last. */
  readonly offsets: Int32Array | null;
  readonly children: readonly Vector[];
  /** Position in `dict` of each slot, for dictionary-encoded columns (whether or not the type says so). */
  readonly codes: Int32Array | null;
  readonly dict: Vector | null;
  /** For dictionaries that get longer from batch to batch: the same for all their versions. Entries they share are equal. */
  readonly series: object | null = null;
  private nulls = -1;
  /** This column without its dictionary, once somebody has asked for it. */
  private decoded: Vector | null = null;

  constructor(type: DT, length: number, data: Data, validity: Uint8Array | null = null, offsets: Int32Array | null = null,
    children: readonly Vector[] = NO_CHILDREN, codes: Int32Array | null = null, dict: Vector | null = null) {
    this.type = type;
    this.length = length;
    this.data = data;
    this.validity = validity;
    this.offsets = offsets;
    this.children = children;
    this.codes = codes;
    this.dict = dict;
  }

  static list(type: DT, offsets: Int32Array, child: Vector, validity: Uint8Array | null = null): Vector {
    return new Vector(type, offsets.length - 1, NO_DATA, validity, offsets, [child]);
  }
  static struct(type: StructType, children: readonly Vector[], length: number, validity: Uint8Array | null = null): Vector {
    return new Vector(type, length, NO_DATA, validity, null, children);
  }
  /** A column stored as positions into a smaller vector of values. */
  static encoded(type: DT, codes: Int32Array, dict: Vector, validity: Uint8Array | null = null): Vector {
    return new Vector(type, codes.length, NO_DATA, validity, null, NO_CHILDREN, codes, dict);
  }
  /** One version of a dictionary that gets longer. Nothing in it is null. */
  static ofSeries(type: DT, values: string[], series: object): Vector {
    const v = new Vector(type, values.length, values);
    (v as { series: object }).series = series;
    return v;
  }
  static union(type: UnionType, typeIds: Int8Array, offsets: Int32Array | null, children: readonly Vector[]): Vector {
    return new Vector(type, typeIds.length, typeIds, null, offsets, children);
  }

  static nulls(type: DT, n: number): Vector {
    const s = storageOf(type);
    const validity = n === 0 || s === 'null' ? null : new Uint8Array(n);
    switch (s) {
      case 'null': return new Vector(type, n, NO_DATA);
      case 'str': return new Vector(type, n, new Array<string>(n).fill(''), validity);
      case 'bin': return new Vector(type, n, new Array<Uint8Array>(n).fill(EMPTY_BYTES), validity);
      case 'interval': return new Vector(type, n, new Array<IntervalValue>(n).fill(ZERO_INTERVAL), validity);
      case 'list': return new Vector(type, n, NO_DATA, validity, new Int32Array(n + 1), [Vector.empty(elementField(type).type)]);
      case 'struct': return new Vector(type, n, NO_DATA, validity, null, (type as StructType).fields.map((f) => Vector.nulls(f.type, n)));
      case 'union': {
        const u = type as UnionType;
        return new Vector(type, n, new Int8Array(n).fill(u.fields[0]?.[0] ?? 0), null, null, u.fields.map(([, f]) => Vector.nulls(f.type, n)));
      }
      case 'code': {
        const vt = type.kind === 'Dictionary' ? type.value : (type as { values: Field }).values.type;
        return new Vector(type, n, NO_DATA, validity, null, NO_CHILDREN, new Int32Array(n), Vector.nulls(vt, Math.min(n, 1)));
      }
      default: return new Vector(type, n, allocNum(s, n), validity);
    }
  }
  static empty(type: DT): Vector { return Vector.nulls(type, 0); }

  /** `n` copies of one value. */
  static constant(type: DT, value: Raw, n: number): Vector {
    if (value === null || type.kind === 'Null') return Vector.nulls(type, n);
    const s = storageOf(type);
    switch (s) {
      case 'str': return new Vector(type, n, new Array<string>(n).fill(value as string));
      case 'bin': return new Vector(type, n, new Array<Uint8Array>(n).fill(value as Uint8Array));
      case 'interval': return new Vector(type, n, new Array<IntervalValue>(n).fill(value as IntervalValue));
      case 'wide':
        if (typeof value === 'bigint') { const d = allocBig(type, n); (d as bigint[]).fill(value); return new Vector(type, n, d); }
        return new Vector(type, n, new Float64Array(n).fill(value as number));
      case 'bool': return new Vector(type, n, new Uint8Array(n).fill(value ? 1 : 0));
      case 'list': case 'struct': case 'union': case 'code': {
        if (n === 0) return Vector.empty(type);
        const one = Vector.from(type, [value]);
        return n === 1 ? one : one.take(new Int32Array(n));
      }
      default: { const d = allocNum(s, n); d.fill(value as number); return new Vector(type, n, d); }
    }
  }

  /**
   * Builds a column from values as columns hold them: a timestamp is the number of its units since 1970, a decimal the number
   * without its point, a struct the list of its values. For JavaScript values, with dates and objects, use `vectorOf`.
   */
  static from(type: DT, values: ArrayLike<Raw>): Vector {
    const n = values.length;
    const s = storageOf(type);
    if (s === 'null') return new Vector(type, n, NO_DATA);
    let validity: Uint8Array | null = null;
    for (let i = 0; i < n; i++) {
      if (values[i] === null || values[i] === undefined) {
        if (validity === null) validity = new Uint8Array(n).fill(1);
        validity[i] = 0;
      }
    }
    const ok = (i: number): boolean => validity === null || validity[i] === 1;
    switch (s) {
      case 'str': { const d = new Array<string>(n); for (let i = 0; i < n; i++) d[i] = ok(i) ? given(type, values[i], 'string') : ''; return new Vector(type, n, d, validity); }
      case 'bin': { const d = new Array<Uint8Array>(n); for (let i = 0; i < n; i++) d[i] = ok(i) ? (values[i] as Uint8Array) : EMPTY_BYTES; return new Vector(type, n, d, validity); }
      case 'interval': { const d = new Array<IntervalValue>(n); for (let i = 0; i < n; i++) d[i] = ok(i) ? (values[i] as IntervalValue) : ZERO_INTERVAL; return new Vector(type, n, d, validity); }
      case 'wide': {
        const d = new Float64Array(n);
        for (let i = 0; i < n; i++) {
          if (!ok(i)) continue;
          let v = values[i] as number | bigint;
          if (typeof v !== 'number' && typeof v !== 'bigint') given(type, v, 'number');
          if (typeof v === 'bigint') v = norm(v);
          if (typeof v === 'bigint') return Vector.fromBig(type, values, validity);
          d[i] = v;
        }
        return new Vector(type, n, d, validity);
      }
      case 'list': {
        const offsets = new Int32Array(n + 1);
        const parts: Vector[] = [];
        const et = elementField(type).type;
        const size = type.kind === 'FixedSizeList' ? type.size : 0;
        let at = 0;
        for (let i = 0; i < n; i++) {
          if (ok(i)) {
            const raw = values[i];
            const v = raw instanceof Vector ? raw : Vector.from(et, raw as readonly Raw[]);
            parts.push(v);
            at += v.length;
          } else if (size) { parts.push(Vector.nulls(et, size)); at += size; }
          offsets[i + 1] = at;
        }
        return Vector.list(type, offsets, concat(parts, et), validity);
      }
      case 'struct': {
        const fs = (type as StructType).fields;
        const kids = fs.map((f, k) => {
          const col = new Array<Raw>(n);
          for (let i = 0; i < n; i++) col[i] = ok(i) ? ((values[i] as readonly Raw[])[k] ?? null) : null;
          return Vector.from(f.type, col);
        });
        return Vector.struct(type as StructType, kids, n, validity);
      }
      case 'union': {
        const u = type as UnionType;
        const ids = new Int8Array(n);
        for (let i = 0; i < n; i++) ids[i] = values[i] === null ? (u.fields[0]?.[0] ?? 0) : (values[i] as UnionValue).typeId;
        const kids = u.fields.map(([id, f]) => {
          const col = new Array<Raw>(n);
          for (let i = 0; i < n; i++) col[i] = ids[i] === id && values[i] !== null ? (values[i] as UnionValue).value : null;
          return Vector.from(f.type, col);
        });
        return Vector.union(u, ids, null, kids);
      }
      case 'code': {
        const vt = type.kind === 'Dictionary' ? type.value : (type as { values: Field }).values.type;
        return encodeAs(type, Vector.from(vt, values));
      }
      case 'bool': { const d = new Uint8Array(n); for (let i = 0; i < n; i++) d[i] = values[i] ? 1 : 0; return new Vector(type, n, d, validity); }
      case 'f16': { const d = new Float32Array(n); for (let i = 0; i < n; i++) d[i] = ok(i) ? f16round(given(type, values[i], 'number')) : 0; return new Vector(type, n, d, validity); }
      default: { const d = allocNum(s, n); for (let i = 0; i < n; i++) d[i] = ok(i) ? given(type, values[i], 'number') : 0; return new Vector(type, n, d, validity); }
    }
  }
  private static fromBig(type: DT, values: ArrayLike<Raw>, validity: Uint8Array | null): Vector {
    const n = values.length, d = allocBig(type, n);
    for (let i = 0; i < n; i++) if (validity === null || validity[i] === 1) d[i] = BigInt(values[i] as number | bigint);
    return new Vector(type, n, d, validity);
  }

  get nullCount(): number {
    if (this.nulls >= 0) return this.nulls;
    let c = 0;
    if (this.type.kind === 'Null') c = this.length;
    else if (this.codes !== null && this.dict!.nullCount > 0) { for (let i = 0; i < this.length; i++) if (!this.isValid(i)) c++; }
    else if (this.validity !== null) { const v = this.validity; for (let i = 0; i < v.length; i++) c += 1 - v[i]!; }
    else if (this.type.kind === 'Union') { for (let i = 0; i < this.length; i++) if (!this.isValid(i)) c++; }
    this.nulls = c;
    return c;
  }

  isValid(i: number): boolean {
    if (this.validity !== null && this.validity[i] === 0) return false;
    if (this.codes !== null) return this.dict!.isValid(this.codes[i]!);
    if (this.type.kind === 'Null') return false;
    if (this.type.kind === 'Union') { const [c, at] = this.unionSlot(i); return c !== null && c.isValid(at); }
    return true;
  }
  isNull(i: number): boolean { return !this.isValid(i); }

  unionSlot(i: number): [Vector | null, number] {
    const t = this.type as UnionType;
    const id = (this.data as Int8Array)[i]!;
    const k = t.fields.findIndex((f) => f[0] === id);
    return [this.children[k] ?? null, this.offsets !== null ? this.offsets[i]! : i];
  }

  /** The value in slot `i`. */
  get(i: number): Raw {
    if (this.validity !== null && this.validity[i] === 0) return null;
    if (this.codes !== null) return this.dict!.get(this.codes[i]!);
    switch (storageOf(this.type)) {
      case 'null': return null;
      case 'bool': return (this.data as Uint8Array)[i] === 1;
      case 'wide': { const v = (this.data as WideData)[i]!; return typeof v === 'bigint' ? norm(v) : v; }
      case 'list': return this.children[0]!.slice(this.offsets![i]!, this.offsets![i + 1]! - this.offsets![i]!);
      case 'struct': return this.children.map((c) => c.get(i));
      case 'union': { const [c, at] = this.unionSlot(i); return c === null ? null : new UnionValue((this.data as Int8Array)[i]!, c.get(at)); }
      default: return (this.data as (number | string | Uint8Array | IntervalValue)[])[i]!;
    }
  }

  *[Symbol.iterator](): IterableIterator<Raw> { for (let i = 0; i < this.length; i++) yield this.get(i); }

  /** The child elements that belong to list `i`. */
  listAt(i: number): Vector { return this.children[0]!.slice(this.offsets![i]!, this.offsets![i + 1]! - this.offsets![i]!); }

  /** Removes dictionary or run-end encoding. The result has the value type. */
  plain(): Vector {
    if (this.codes === null) return this;
    if (this.decoded !== null) return this.decoded;
    const v = this.decode();
    // Several expressions often read the same column of a batch.
    if (this.length <= KEEP_DECODED) this.decoded = v;
    return v;
  }
  private decode(): Vector {
    const dict = this.dict!.plain();
    let out = take(dict, this.codes!);
    if (this.validity !== null) out = out.withValidity(andValidity(this.validity, out.validity));
    return this.type.kind === 'Dictionary' || this.type.kind === 'RunEndEncoded' || out.type === this.type ? out : out.withType(this.type);
  }
  /** Same column under another type with the same layout. */
  withType(type: DT): Vector { return type === this.type ? this : new Vector(type, this.length, this.data, this.validity, this.offsets, this.children, this.codes, this.dict !== null && this.type.kind !== 'Dictionary' && this.type.kind !== 'RunEndEncoded' ? this.dict.retyped(type) : this.dict); }
  /** A dictionary under another type stays the same dictionary. */
  private retyped(type: DT): Vector { const v = this.withType(type); if (v !== this) (v as { series: object }).series = seriesOf(this); return v; }
  withValidity(validity: Uint8Array | null): Vector { return new Vector(this.type, this.length, this.data, validity, this.offsets, this.children, this.codes, this.dict); }

  /** One byte per slot, or null when every slot is valid. Looks through encodings. */
  validBytes(): Uint8Array | null {
    if (this.codes === null && this.type.kind !== 'Null' && this.type.kind !== 'Union') return this.validity;
    if (this.type.kind === 'Null') return new Uint8Array(this.length);
    if (this.nullCount === 0) return null;
    const out = new Uint8Array(this.length);
    for (let i = 0; i < out.length; i++) out[i] = this.isValid(i) ? 1 : 0;
    return out;
  }

  slice(start: number, length = this.length - start): Vector {
    checkSlice(this.length, start, length);
    if (start === 0 && length === this.length) return this;
    const end = start + length;
    const validity = this.validity === null ? null : this.validity.subarray(start, end);
    if (this.codes !== null) return new Vector(this.type, length, NO_DATA, validity, null, NO_CHILDREN, this.codes.subarray(start, end), this.dict);
    switch (storageOf(this.type)) {
      case 'null': return new Vector(this.type, length, NO_DATA);
      case 'list': return new Vector(this.type, length, NO_DATA, validity, this.offsets!.subarray(start, end + 1), this.children);
      case 'struct': return new Vector(this.type, length, NO_DATA, validity, null, this.children.map((c) => c.slice(start, length)));
      case 'union': return new Vector(this.type, length, (this.data as Int8Array).subarray(start, end), validity, this.offsets === null ? null : this.offsets.subarray(start, end), this.offsets === null ? this.children.map((c) => c.slice(start, length)) : this.children);
      case 'str': case 'bin': case 'interval': return new Vector(this.type, length, (this.data as string[]).slice(start, end), validity);
      default: {
        const d = this.data;
        return new Vector(this.type, length, Array.isArray(d) ? (d.slice(start, end) as bigint[]) : (d as Float64Array).subarray(start, end), validity);
      }
    }
  }

  /** Picks slots by position. With `nullable`, position -1 yields null. */
  take(indices: Int32Array, nullable = false): Vector { return take(this, indices, nullable); }

  /** Wide data as BigInt storage. */
  big(): BigData {
    const d = this.data as WideData;
    if (!(d instanceof Float64Array)) return d;
    const out = allocBig(this.type, d.length);
    for (let i = 0; i < d.length; i++) out[i] = BigInt(d[i]!);
    return out;
  }

  /** Approximate memory held, in bytes. */
  byteSize(): number {
    let n = this.validity === null ? 0 : this.validity.byteLength;
    if (this.offsets !== null) n += this.offsets.byteLength;
    if (this.codes !== null) n += this.codes.byteLength + this.dict!.byteSize();
    for (const c of this.children) n += c.byteSize();
    const d = this.data;
    if (Array.isArray(d)) {
      if (d.length > 0) {
        const step = Math.max(1, Math.floor(d.length / 64));
        let s = 0, k = 0;
        for (let i = 0; i < d.length; i += step, k++) { const v = d[i]!; s += typeof v === 'string' ? v.length + 16 : v instanceof Uint8Array ? v.length + 16 : 32; }
        n += Math.round((s / k) * d.length);
      }
    } else n += (d as Uint8Array).byteLength;
    return n;
  }
  toString(): string { return `Vector<${typeToString(this.type)}>[${this.length}]`; }
}

export const EMPTY_BYTES = new Uint8Array(0);
export const ZERO_INTERVAL = new IntervalValue(0, 0, 0n);

export function andValidity(a: Uint8Array | null, b: Uint8Array | null): Uint8Array | null {
  if (a === null) return b;
  if (b === null) return a;
  const out = new Uint8Array(a.length);
  for (let i = 0; i < out.length; i++) out[i] = a[i]! & b[i]!;
  return out;
}

const takeTyped = perKey((src: NumData, idx: Int32Array, out: NumData): void => { for (let i = 0; i < idx.length; i++) out[i] = src[idx[i]!]!; });
const takeTypedN = perKey((src: NumData, idx: Int32Array, out: NumData): void => { for (let i = 0; i < idx.length; i++) { const j = idx[i]!; if (j >= 0) out[i] = src[j]!; } });
const takeArr = perKey((src: string[], idx: Int32Array, out: string[]): void => { for (let i = 0; i < idx.length; i++) out[i] = src[idx[i]!]!; });

function sameKind(d: Data, n: number): Data {
  return Array.isArray(d) ? (new Array(n) as string[]) : (new (d.constructor as new (n: number) => Float64Array)(n));
}

/** The rows of `v` at the positions `idx`. With `nullable`, a negative position gives a null. */
export function take(v: Vector, idx: Int32Array, nullable = false): Vector {
  const n = idx.length;
  let validity: Uint8Array | null = null;
  if (nullable) {
    validity = new Uint8Array(n);
    const sv = v.validity;
    let any = false;
    for (let i = 0; i < n; i++) { const j = idx[i]!; const ok = j >= 0 && (sv === null || sv[j] === 1); if (ok) validity[i] = 1; else any = true; }
    if (!any) validity = null;
  } else if (v.validity !== null) {
    validity = new Uint8Array(n);
    takeTyped('valid')(v.validity, idx, validity);
  }
  if (v.codes !== null) {
    const codes = new Int32Array(n);
    if (nullable) {
      takeTypedN('codes')(v.codes, idx, codes);
      if (v.dict!.length === 0) return Vector.nulls(v.type, n);
    } else takeTyped('codes')(v.codes, idx, codes);
    return new Vector(v.type, n, NO_DATA, validity, null, NO_CHILDREN, codes, v.dict);
  }
  switch (storageOf(v.type)) {
    case 'null': return new Vector(v.type, n, NO_DATA);
    case 'str': case 'bin': case 'interval': {
      const out = new Array<string>(n), src = v.data as string[];
      if (nullable) { const z = (v.type.kind === 'Interval' ? ZERO_INTERVAL : storageOf(v.type) === 'bin' ? EMPTY_BYTES : '') as string; for (let i = 0; i < n; i++) { const j = idx[i]!; out[i] = j >= 0 ? src[j]! : z; } }
      else takeArr('a')(src, idx, out);
      return new Vector(v.type, n, out, validity);
    }
    case 'list': {
      const so = v.offsets!, offsets = new Int32Array(n + 1);
      const fixed = v.type.kind === 'FixedSizeList' ? v.type.size : -1;
      let at = 0;
      for (let i = 0; i < n; i++) { const j = idx[i]!; at += j < 0 ? Math.max(fixed, 0) : so[j + 1]! - so[j]!; offsets[i + 1] = at; }
      const ci = new Int32Array(at);
      let k = 0, neg = false;
      for (let i = 0; i < n; i++) {
        const j = idx[i]!;
        if (j < 0) { for (let x = 0; x < fixed; x++) { ci[k++] = -1; neg = true; } continue; }
        for (let x = so[j]!, e = so[j + 1]!; x < e; x++) ci[k++] = x;
      }
      return new Vector(v.type, n, NO_DATA, validity, offsets, [take(v.children[0]!, ci, neg)]);
    }
    case 'struct': return new Vector(v.type, n, NO_DATA, validity, null, v.children.map((c) => take(c, idx, nullable)));
    case 'union': {
      if (nullable) return Vector.from(v.type, Array.from(idx, (j) => (j < 0 ? null : v.get(j))));
      const ids = new Int8Array(n);
      takeTyped('i8')(v.data as Int8Array, idx, ids);
      if (v.offsets !== null) { const o = new Int32Array(n); takeTyped('i32')(v.offsets, idx, o); return new Vector(v.type, n, ids, null, o, v.children); }
      return new Vector(v.type, n, ids, null, null, v.children.map((c) => take(c, idx)));
    }
    default: {
      const src = v.data as NumData;
      const out = sameKind(src, n) as NumData;
      if (Array.isArray(out)) (out as unknown as bigint[]).fill(0n);
      (nullable ? takeTypedN : takeTyped)(cls(src))(src, idx, out);
      return new Vector(v.type, n, out, validity);
    }
  }
}

/** What tells dictionaries apart: codes mean the same in all dictionaries with the same one, as far as these go. */
export const seriesOf = (dict: Vector): object => dict.series ?? dict;
/** Copy 64-bit columns in bulk. Wider decimals use plain bigint arrays. */
function copyBig(out: BigData, values: BigData, at: number): void {
  if (!Array.isArray(out)) { out.set(values, at); return; }
  for (let i = 0; i < values.length; i++) { out[at + i] = values[i]!; }
}
/** Joins vectors of one type end to end. */
export function concat(parts: readonly Vector[], type?: DT): Vector {
  const t = type ?? parts[0]!.type;
  if (parts.length === 1) return parts[0]!;
  let n = 0;
  for (const p of parts) n += p.length;
  if (n === 0) return Vector.empty(t);
  const s = storageOf(t);
  if (s === 'null') return new Vector(t, n, NO_DATA);
  // Keep a dictionary that every part shares.
  let d0 = parts[0]!.dict;
  if (d0 !== null) { const id = seriesOf(d0); for (const { dict } of parts) if (dict === null || seriesOf(dict) !== id) { d0 = null; break; } else if (dict.length > d0!.length) d0 = dict; }
  if (d0 !== null) {
    const codes = new Int32Array(n);
    let at = 0;
    for (const p of parts) { codes.set(p.codes!, at); at += p.length; }
    return new Vector(t, n, NO_DATA, concatValidity(parts, n), null, NO_CHILDREN, codes, d0);
  }
  if (s === 'code') return concatEncoded(parts, t, n);
  const ps = parts.map((p) => p.plain());
  const validity = concatValidity(ps, n);
  switch (s) {
    case 'str': case 'bin': case 'interval': {
      const out = new Array<string>(n);
      let at = 0;
      for (const p of ps) { const d = p.data as string[]; for (let i = 0; i < d.length; i++) out[at++] = d[i]!; }
      return new Vector(t, n, out, validity);
    }
    case 'list': {
      const offsets = new Int32Array(n + 1);
      const kids: Vector[] = [];
      let at = 0, base = 0;
      for (const p of ps) {
        const o = p.offsets!, start = o[0]!;
        for (let i = 0; i < p.length; i++) offsets[++at] = base + o[i + 1]! - start;
        const len = o[p.length]! - start;
        if (len > 0) kids.push(p.children[0]!.slice(start, len));
        base += len;
      }
      return new Vector(t, n, NO_DATA, validity, offsets, [concat(kids, elementField(t).type)]);
    }
    case 'struct': return new Vector(t, n, NO_DATA, validity, null, (t as StructType).fields.map((f, k) => concat(ps.map((p) => p.children[k]!), f.type)));
    case 'union': { const all: Raw[] = []; for (const p of ps) for (const v of p) all.push(v); return Vector.from(t, all); }
    case 'wide': {
      if (ps.some((p) => isBig(p.data))) {
        const out = allocBig(t, n);
        let at = 0;
        for (const p of ps) {
          const b = p.big();
          copyBig(out, b, at);
          at += b.length;
        }
        return new Vector(t, n, out, validity);
      }
      const out = new Float64Array(n);
      let at = 0;
      for (const p of ps) { out.set(p.data as Float64Array, at); at += p.length; }
      return new Vector(t, n, out, validity);
    }
    default: {
      const out = allocNum(s, n);
      let at = 0;
      for (const p of ps) { out.set(p.data as NumData, at); at += p.length; }
      return new Vector(t, n, out, validity);
    }
  }
}
/** Joins encoded vectors that have several dictionaries. Each is added once, and only as far as it is used if that is less. */
function concatEncoded(parts: readonly Vector[], t: DT, n: number): Vector {
  const longest = new Map<object, Vector>();
  for (const { dict } of parts) { const id = seriesOf(dict!), known = longest.get(id); if (known === undefined || known.length < dict!.length) longest.set(id, dict!); }
  let total = 0;
  for (const d of longest.values()) total += d.length;
  const codes = new Int32Array(n), dicts: Vector[] = [], places = new Map<object, { base: number; at: Int32Array | null; used: number[] }>();
  if (total <= n) {
    let base = 0;
    for (const [id, d] of longest) { places.set(id, { base, at: null, used: [] }); dicts.push(d); base += d.length; }
  }
  let at = 0, next = 0;
  for (const p of parts) {
    const c = p.codes!, id = seriesOf(p.dict!), known = places.get(id), place = known ?? { base: 0, at: new Int32Array(longest.get(id)!.length).fill(-1), used: [] };
    if (known === undefined) places.set(id, place);
    if (place.at === null) for (let i = 0; i < c.length; i++) codes[at + i] = c[i]! + place.base;
    else if (place.at.length > 0) for (let i = 0; i < c.length; i++) {
      const x = c[i]!;
      if (place.at[x] === -1) { place.at[x] = next++; place.used.push(x); }
      codes[at + i] = place.at[x]!;
    }
    at += c.length;
  }
  if (dicts.length > 0) return new Vector(t, n, NO_DATA, concatValidity(parts, n), null, NO_CHILDREN, codes, concat(dicts));
  // New codes were given in the order in which the values turned up, and the dictionary has them one source after the other.
  const order = new Int32Array(next), picked: Vector[] = [];
  let base = 0;
  for (const [id, { at: codeOf, used }] of places) {
    if (used.length === 0) continue;
    for (const x of used) order[codeOf![x]!] = base++;
    picked.push(take(longest.get(id)!, Int32Array.from(used)));
  }
  for (let i = 0; i < n; i++) codes[i] = order[codes[i]!] ?? 0;
  return new Vector(t, n, NO_DATA, concatValidity(parts, n), null, NO_CHILDREN, codes, picked.length === 0 ? longest.values().next().value! : concat(picked));
}
function concatValidity(parts: readonly Vector[], n: number): Uint8Array | null {
  if (parts.every((p) => p.validity === null)) return null;
  const out = new Uint8Array(n);
  let at = 0;
  for (const p of parts) { if (p.validity === null) out.fill(1, at, at + p.length); else out.set(p.validity, at); at += p.length; }
  return out;
}

/** Encodes a plain vector under a Dictionary or RunEndEncoded type, one dictionary entry per distinct value. */
export function encodeAs(type: DT, v0: Vector): Vector {
  const v = v0.plain();
  const n = v.length, codes = new Int32Array(n);
  const s = storageOf(v.type);
  const first: number[] = [];
  if (s === 'list' || s === 'struct' || s === 'union' || s === 'interval' || s === 'bin') { for (let i = 0; i < n; i++) codes[i] = i; return new Vector(type, n, NO_DATA, v.validity, null, NO_CHILDREN, codes, v); }
  const seen = new Map<Raw, number>();
  for (let i = 0; i < n; i++) {
    if (!v.isValid(i)) continue;
    const x = v.get(i), key = Object.is(x, -0) ? '-0' : x;
    let c = seen.get(key);
    if (c === undefined) { c = first.length; seen.set(key, c); first.push(i); }
    codes[i] = c;
  }
  const dict = v.take(Int32Array.from(first)).withValidity(null);
  return new Vector(type, n, NO_DATA, v.validity, null, NO_CHILDREN, codes, dict.length === 0 ? Vector.nulls(v.type, Math.min(1, n)) : dict);
}

const NO_WORDS = new Int32Array(0);
/** Four bytes at a time of an array of bytes. The last few may be missing, and all are when it does not start at a multiple of four. */
const wordsOf = (d: Uint8Array): Int32Array => (d.byteOffset % 4 === 0 ? new Int32Array(d.buffer, d.byteOffset, d.length >> 2) : NO_WORDS);
/** How many bytes are 1, when all others are 0. */
export function countOnes(d: Uint8Array): number {
  const w = wordsOf(d);
  let n = 0;
  for (let i = 0; i < w.length;) {
    let s = 0;
    for (const end = Math.min(w.length, i + 255); i < end; i++) s = (s + w[i]!) | 0;
    n += (s & 255) + ((s >>> 8) & 255) + ((s >>> 16) & 255) + (s >>> 24);
  }
  for (let i = w.length * 4; i < d.length; i++) n += d[i]!;
  return n;
}
/** Sets bytes of 0 and 1 to `a AND b`, in place. */
export function andInto(a: Uint8Array, b: Uint8Array): void {
  const x = wordsOf(a), y = wordsOf(b), n = Math.min(x.length, y.length);
  for (let i = 0; i < n; i++) x[i]! &= y[i]!;
  for (let i = n * 4; i < a.length; i++) a[i]! &= b[i]!;
}
/** Positions whose mask byte is 1 (and valid). */
export function maskToIndices(mask: Vector): Int32Array {
  const m = mask.plain(), n = m.length;
  if (m.type.kind === 'Null') return new Int32Array(0);
  let d = m.data as Uint8Array;
  if (m.validity !== null) { d = d.slice(0, n); andInto(d, m.validity); }
  const w = wordsOf(d), found = countOnes(d);
  // One more, since each position is written before it is known to count.
  const out = new Int32Array(found + 1);
  let k = 0, i = 0;
  if (found * 8 < n) {
    for (let j = 0; j < w.length; j++) {
      if (w[j] === 0) continue;
      i = j * 4;
      for (const end = i + 4; i < end; i++) { out[k] = i; k += d[i]!; }
    }
    i = w.length * 4;
  }
  for (; i < n; i++) { out[k] = i; k += d[i]!; }
  return out.subarray(0, k);
}

/** A single typed value. */
export class Scalar {
  readonly type: DT;
  readonly value: Raw;
  constructor(type: DT, value: Raw) { this.type = type; this.value = value; }
  static null(type: DT = DataType.Null): Scalar { return new Scalar(type, null); }
  static bool(v: boolean | null): Scalar { return new Scalar(DataType.Boolean, v); }
  static int64(v: number | bigint | null): Scalar { return new Scalar(DataType.Int64, typeof v === 'bigint' ? norm(v) : v); }
  static uint64(v: number | bigint | null): Scalar { return new Scalar(DataType.UInt64, typeof v === 'bigint' ? norm(v) : v); }
  static int32(v: number | null): Scalar { return new Scalar(DataType.Int32, v); }
  static float64(v: number | null): Scalar { return new Scalar(DataType.Float64, v); }
  static utf8(v: string | null): Scalar { return new Scalar(DataType.Utf8, v); }
  static fromVector(v: Vector, i: number): Scalar { return new Scalar(v.type, v.get(i)); }
  get isNull(): boolean { return this.value === null || (this.value instanceof UnionValue && this.value.value === null); }
  toVector(n = 1): Vector { return Vector.constant(this.type, this.value, n); }
  withType(type: DT): Scalar { return new Scalar(type, this.value); }
}

/** What evaluating an expression gives: a column, or one value standing for every row. */
export type Datum = Vector | Scalar;
export const toVector = (d: Datum, n: number): Vector => (d instanceof Scalar ? d.toVector(n) : d);

export function assertType(v: Vector, t: DT): void {
  if (!typeEquals(v.type, t)) throw internalErr(`expected ${typeToString(t)} but found ${typeToString(v.type)}`);
}
export { NO_DATA, MAX_SAFE, isList };
