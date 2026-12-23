/*
 * Batches on their way between threads. All numbers of a batch go into one block of memory, which is handed over or, for
 * several receivers, shared. Texts are joined to one string per column. Each entry of a dictionary goes to a receiver once,
 * also if the dictionary grows from batch to batch.
 */
import { RecordBatch } from '../../arrow/batch.ts';
import { type DataType, type Schema, type UnionType, typeEquals } from '../../arrow/datatype.ts';
import { arrowSize, sizeKnown } from '../../arrow/size.ts';
import { type BigData, type Data, Vector, seriesOf, storageOf } from '../../arrow/vector.ts';
import { internalErr } from '../../util/errors.ts';
import { IntervalValue } from '../../util/time.ts';
import { knownFor } from './classes.ts';
import { pack, unpack } from './ship.ts';

/** A batch in the form in which threads send it to each other. */
export interface Parcel {
  readonly rows: number;
  /** What the columns are and where in `block` their parts begin. */
  readonly meta: number[];
  readonly block: ArrayBuffer | SharedArrayBuffer | null;
  readonly texts: readonly string[] | null;
  /** Values that need no form of their own. */
  readonly others: readonly unknown[] | null;
  /** Types that the receiver does not know yet. */
  readonly types: readonly unknown[] | null;
  /** The dictionaries that are used: for each its number, and how many of its entries the batch may use. */
  readonly dicts: readonly number[] | null;
  /** How many of them are new or have new entries. Those follow the columns in `meta`, each after its number. */
  readonly fresh: number;
  /** Sizes of the columns if somebody asks for them. */
  readonly sizes: readonly number[] | null;
}

const NONE = -1;
/** How the data of a column is laid out in `meta`. */
const NULLS = 0, NUMBERS = 1, TEXTS = 2, BYTES = 3, INTERVALS = 4, OBJECTS = 5, LIST = 6, STRUCT = 7, UNION = 8, CODES = 9;
type Numbers = Uint8Array | Int8Array | Uint16Array | Int16Array | Uint32Array | Int32Array | Float32Array | Float64Array | BigInt64Array | BigUint64Array;
const ARRAYS = [Uint8Array, Int8Array, Uint16Array, Int16Array, Uint32Array, Int32Array, Float32Array, Float64Array, BigInt64Array, BigUint64Array] as const;
const arrayIds = new Map<unknown, number>(ARRAYS.map((a, i) => [a, i]));
const NO_DATA: Data = new Uint8Array(0), NO_CHILDREN: readonly Vector[] = [];
/** Longest text that is made by joining others. */
const LONGEST = 1 << 27;
/** How many dictionaries a receiver keeps. */
const KEPT = 64;

/** A dictionary that a receiver has: its number, what all its versions have in common, and how many entries went there. */
interface Sent { readonly id: number; readonly series: object; readonly type: DataType; entries: number }
/** Forgets dictionaries that were not used for long. Both sides do the same after each parcel, so that they always have the same ones. */
function keepLast<T>(dicts: Map<number, T>, uses: readonly number[]): void {
  for (let k = 0; k < uses.length; k += 2) { const id = uses[k]!, d = dicts.get(id)!; dicts.delete(id); dicts.set(id, d); }
  while (dicts.size > KEPT) dicts.delete(dicts.keys().next().value!);
}
/** The values of a column, whose list may have more. */
const exactly = <T>(d: T[], n: number): T[] => (d.length === n ? d : d.slice(0, n));

/** Turns batches of one exchange into parcels for one receiver, or for several that all get the same. */
export class Encoder {
  private readonly types: DataType[];
  private readonly several: boolean;
  private readonly measures: boolean;
  /** The dictionaries that the receiver has by number, the one that was used last at the end. */
  private readonly sent = new Map<number, Sent>();
  /** Rows that used a dictionary which was not worth sending yet. */
  private readonly used = new WeakMap<object, number>();
  private count = 0;
  private meta: number[] = [];
  private parts: Uint8Array[] = [];
  private at: number[] = [];
  private bytes = 0;
  private texts: string[] = [];
  private others: unknown[] = [];
  private newTypes: unknown[] = [];
  private uses: number[] = [];
  private fresh: { readonly id: number; readonly entries: Vector }[] = [];
  constructor(schema: Schema, several: boolean, measures = false) { this.types = schema.fields.map((f) => f.type); this.several = several; this.measures = measures; }

  encode(b: RecordBatch): Parcel {
    this.meta = []; this.parts = []; this.at = []; this.bytes = 0; this.texts = []; this.others = []; this.newTypes = []; this.uses = []; this.fresh = [];
    b.columns.forEach((c, i) => { this.column(c, i); });
    // Dictionaries may have dictionaries themselves.
    for (let i = 0; i < this.fresh.length; i++) { const { id, entries } = this.fresh[i]!; this.meta.push(id); this.column(entries, null); }
    const { meta, parts, at, bytes, texts, others, newTypes, uses, fresh } = this;
    let block: ArrayBuffer | SharedArrayBuffer | null = null;
    if (bytes > 0) {
      block = this.several ? new SharedArrayBuffer(bytes) : new ArrayBuffer(bytes);
      const to = new Uint8Array(block);
      for (let i = 0; i < parts.length; i++) to.set(parts[i]!, at[i]!);
    }
    keepLast(this.sent, uses);
    return {
      rows: b.numRows, meta, block, texts: texts.length === 0 ? null : texts, others: others.length === 0 ? null : others, types: newTypes.length === 0 ? null : newTypes, dicts: uses.length === 0 ? null : uses, fresh: fresh.length,
      sizes: this.measures ? b.columns.map(arrowSize) : null,
    };
  }
  private typeId(t: DataType): number {
    const { types } = this;
    let i = types.indexOf(t);
    if (i < 0) i = types.findIndex((x) => typeEquals(x, t));
    if (i < 0) { i = types.push(t) - 1; this.newTypes.push(pack(t, knownFor(null))); }
    return i;
  }
  /** Reserves room for bytes, aligned for any kind of number, and returns where it begins. */
  private put(a: Numbers): number {
    const from = this.bytes;
    if (a.byteLength > 0) { this.parts.push(new Uint8Array(a.buffer, a.byteOffset, a.byteLength)); this.at.push(from); this.bytes = from + ((a.byteLength + 7) & ~7); }
    return from;
  }
  /** The entries of a dictionary that the receiver has. Only lists of values can grow over there. */
  private known(d: Vector): Sent | null {
    const id = seriesOf(d);
    for (const s of this.sent.values()) if (s.series === id && (s.type === d.type || typeEquals(s.type, d.type)) && (d.length <= s.entries || Array.isArray(d.data))) return s;
    return null;
  }
  /** Whether a dictionary goes to the receiver. One with many more new entries than the column has rows only pays off if it is used again. */
  private worthSending(d: Vector, rows: number): boolean {
    // Copying numbers takes next to nothing.
    const cost = Math.max(0, d.length - (this.known(d)?.entries ?? 0)) * (Array.isArray(d.data) ? 1 : 1 / 8);
    if (cost <= rows * 2) return true;
    const id = seriesOf(d), all = (this.used.get(id) ?? 0) + rows;
    this.used.set(id, all);
    return all * 2 >= cost;
  }
  /** Notes that the batch uses a dictionary, of which the receiver gets what it does not have. Returns its place among those used. */
  private use(d: Vector): number {
    let s = this.known(d);
    const have = s?.entries ?? 0;
    if (s === null) { s = { id: this.count++, series: seriesOf(d), type: d.type, entries: d.length }; this.sent.set(s.id, s); }
    if (have === 0 || d.length > have) { this.fresh.push({ id: s.id, entries: have === 0 ? d : d.slice(have, d.length - have) }); s.entries = d.length; }
    const { uses } = this;
    for (let k = 0; k < uses.length; k += 2) if (uses[k] === s.id && uses[k + 1] === d.length) return k / 2;
    return uses.push(s.id, d.length) / 2 - 1;
  }
  /** `field`: the column's position in the schema if it is not part of another. */
  private column(v: Vector, field: number | null): void {
    const { meta } = this, { length: n } = v, s = storageOf(v.type);
    if (v.dict !== null && s !== 'code' && !this.worthSending(v.dict, n)) { this.column(v.plain(), field); return; }
    meta.push(field !== null && this.types[field] === v.type ? field : this.typeId(v.type), n, v.validity === null ? NONE : this.put(v.validity));
    if (v.dict !== null) { meta.push(CODES, this.put(v.codes!), this.use(v.dict)); return; }
    switch (s) {
      case 'null': meta.push(NULLS); return;
      case 'str': {
        const d = exactly(v.data as string[], n), ends = new Int32Array(n);
        let end = 0;
        for (let i = 0; i < n; i++) { end += d[i]!.length; ends[i] = end; }
        if (end > LONGEST) meta.push(OBJECTS, this.others.push(d) - 1); else { meta.push(TEXTS, this.put(ends), this.texts.push(n === 1 ? d[0]! : d.join('')) - 1); }
        return;
      }
      case 'bin': {
        const d = exactly(v.data as Uint8Array[], n), ends = new Int32Array(n);
        let end = 0;
        for (let i = 0; i < n; i++) { end += d[i]!.length; ends[i] = end; }
        meta.push(BYTES, this.put(ends), this.bytes);
        for (let i = 0, at = this.bytes; i < n; i++) { const x = d[i]!; if (x.length > 0) { this.parts.push(x); this.at.push(at); at += x.length; } }
        this.bytes += (end + 7) & ~7;
        return;
      }
      case 'interval': {
        const d = exactly(v.data as IntervalValue[], n), whole = new Int32Array(n * 2);
        for (let i = 0; i < n; i++) { whole[i * 2] = d[i]!.months; whole[i * 2 + 1] = d[i]!.days; }
        meta.push(INTERVALS, this.put(whole), this.others.push(d.map((x) => x.nanos)) - 1);
        return;
      }
      case 'list': {
        const from = v.offsets![0]!, end = v.offsets![n]!;
        meta.push(LIST, this.put(from === 0 ? v.offsets! : v.offsets!.map((x) => x - from)));
        this.column(v.children[0]!.slice(from, end - from), null);
        return;
      }
      case 'struct': meta.push(STRUCT, v.children.length); for (const c of v.children) this.column(c, null); return;
      case 'union': meta.push(UNION, this.put(v.data as Int8Array), v.offsets === null ? NONE : this.put(v.offsets), v.children.length); for (const c of v.children) this.column(c, null); return;
      default: {
        const { data } = v;
        if (Array.isArray(data)) meta.push(OBJECTS, this.others.push(exactly(data as bigint[], n)) - 1); else meta.push(NUMBERS, arrayIds.get(data.constructor)!, this.put(data));
      }
    }
  }
}

/** A parcel that has arrived, with everything that it refers to. */
export interface Arrived { readonly parcel: Parcel; readonly dicts: readonly Vector[] }
/** Turns the parcels of one sender back into batches. */
export class Decoder {
  private readonly schema: Schema;
  private readonly types: DataType[];
  /** The dictionaries as the sender numbers them, in the order in which they were used last, as over there. */
  private readonly dicts = new Map<number, Vector>();
  constructor(schema: Schema) { this.schema = schema; this.types = schema.fields.map((f) => f.type); }

  /** To be called for each parcel in the order in which they were sent. */
  receive(p: Parcel): Arrived {
    for (const t of p.types ?? []) this.types.push(unpack(t, knownFor(null)) as DataType);
    if (p.dicts === null) return { parcel: p, dicts: NO_CHILDREN };
    const { dicts: uses } = p, starts = new Map<number, number[]>();
    /** Dictionary `id` with `n` entries. One may refer to others that come after it. */
    const dict = (id: number, n: number): Vector => {
      const from = starts.get(id);
      let v = this.dicts.get(id);
      if (from !== undefined) {
        starts.delete(id);
        // Two columns of a batch may have different versions, each with a part of its own.
        const parts = from.map((start) => new Reader(p, this.types, use, start).column()), first = v ?? parts.shift()!;
        // Each version has a list for itself, as those that come from files.
        v = parts.length === 0 ? first : Vector.ofSeries(first.type, (first.data as string[]).concat(...parts.map((x) => x.data as string[])), seriesOf(first));
        this.dicts.set(id, v);
      }
      if (v === undefined) throw internalErr(`Dictionary ${id} is missing`);
      if (n > v.length) throw internalErr(`Dictionary ${id} is too short`);
      return n === v.length ? v : Vector.ofSeries(v.type, (v.data as string[]).slice(0, n), seriesOf(v));
    };
    const use = (k: number): Vector => dict(uses[k * 2]!, uses[k * 2 + 1]!);
    if (p.fresh > 0) {
      const r = new Reader(p, this.types, use);
      for (let i = 0; i < this.schema.fields.length; i++) r.skip();
      for (let i = 0; i < p.fresh; i++) { const id = p.meta[r.pos++]!, had = starts.get(id); if (had === undefined) starts.set(id, [r.pos]); else had.push(r.pos); r.skip(); }
    }
    const used: Vector[] = [];
    for (let k = 0; k < uses.length; k += 2) used.push(dict(uses[k]!, uses[k + 1]!));
    keepLast(this.dicts, uses);
    return { parcel: p, dicts: used };
  }
  /** The batch, which can wait until somebody wants it. */
  decode({ parcel: p, dicts }: Arrived): RecordBatch {
    const r = new Reader(p, this.types, (k) => dicts[k]!), columns = this.schema.fields.map(() => r.column());
    if (p.sizes !== null) columns.forEach((c, i) => { sizeKnown(c, p.sizes![i]!); });
    return new RecordBatch(this.schema, columns, p.rows);
  }
}
class Reader {
  pos: number;
  private readonly p: Parcel;
  private readonly types: readonly DataType[];
  private readonly dict: (use: number) => Vector;
  constructor(p: Parcel, types: readonly DataType[], dict: (use: number) => Vector, pos = 0) { this.p = p; this.types = types; this.dict = dict; this.pos = pos; }
  private ints(at: number, n: number): Int32Array { return n === 0 ? new Int32Array(0) : new Int32Array(this.p.block!, at, n); }
  private bytes(at: number, n: number): Uint8Array { return n === 0 ? new Uint8Array(0) : new Uint8Array(this.p.block!, at, n); }
  /** Goes past a column. */
  skip(): void {
    const { meta } = this.p, layout = meta[this.pos + 3]!;
    this.pos += 4;
    switch (layout) {
      case NULLS: return;
      case OBJECTS: this.pos += 1; return;
      case LIST: this.pos += 1; this.skip(); return;
      case STRUCT: for (let n = meta[this.pos++]!; n > 0; n--) this.skip(); return;
      case UNION: { this.pos += 2; for (let n = meta[this.pos++]!; n > 0; n--) this.skip(); return; }
      default: this.pos += 2;
    }
  }
  column(): Vector {
    const { meta, texts, others } = this.p, type = this.types[meta[this.pos++]!]!, n = meta[this.pos++]!, valid = meta[this.pos++]!, validity = valid === NONE ? null : this.bytes(valid, n), next = (): number => meta[this.pos++]!;
    switch (next()) {
      case NULLS: return new Vector(type, n, NO_DATA, validity);
      case CODES: { const codes = this.ints(next(), n); return new Vector(type, n, NO_DATA, validity, null, NO_CHILDREN, codes, this.dict(next())); }
      case NUMBERS: { const make = ARRAYS[next()]!, at = next(); return new Vector(type, n, n === 0 ? new make(0) : new make(this.p.block as ArrayBuffer, at, n), validity); }
      case TEXTS: {
        const ends = this.ints(next(), n), all = texts![next()]!, d = new Array<string>(n);
        let from = 0;
        for (let i = 0; i < n; i++) { const end = ends[i]!; d[i] = all.slice(from, end); from = end; }
        return new Vector(type, n, d, validity);
      }
      case BYTES: {
        const ends = this.ints(next(), n), start = next(), total = n === 0 ? 0 : ends[n - 1]!, all = this.bytes(start, total), d = new Array<Uint8Array>(n);
        for (let i = 0, from = 0; i < n; i++) { const end = ends[i]!; d[i] = all.subarray(from, end); from = end; }
        return new Vector(type, n, d, validity);
      }
      case INTERVALS: { const whole = this.ints(next(), n * 2), nanos = others![next()] as bigint[]; return new Vector(type, n, nanos.map((x, i) => new IntervalValue(whole[i * 2]!, whole[i * 2 + 1]!, x)), validity); }
      case OBJECTS: return new Vector(type, n, others![next()] as BigData, validity);
      case LIST: { const offsets = this.ints(next(), n + 1); return new Vector(type, n, NO_DATA, validity, offsets, [this.column()]); }
      case STRUCT: { const children: Vector[] = []; for (let k = next(); k > 0; k--) children.push(this.column()); return new Vector(type, n, NO_DATA, validity, null, children); }
      default: {
        const ids = this.bytes(next(), n), offsets = next(), children: Vector[] = [];
        for (let k = next(); k > 0; k--) children.push(this.column());
        return new Vector(type as UnionType, n, new Int8Array(ids.buffer, ids.byteOffset, n), validity, offsets === NONE ? null : this.ints(offsets, n), children);
      }
    }
  }
}
