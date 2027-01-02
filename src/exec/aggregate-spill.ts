// Ported from Apache DataFusion's physical-plan/aggregates/spill.rs and spill/spilled_row_sizes.rs (Apache-2.0).
/* Groups that do not fit in memory: their state goes to disk, sorted by group, and is merged when the input has ended. */
import { RecordBatch } from '../arrow/batch.ts';
import type { DataType, Schema } from '../arrow/datatype.ts';
import { widthOf } from '../arrow/size.ts';
import { sortIndices } from '../arrow/sort.ts';
import { Vector, elementField } from '../arrow/vector.ts';
import type { PhysicalSortKey } from '../physical/expr.ts';
import type { TaskContext } from '../physical/plan.ts';
import type { MemoryReservation } from './memory.ts';
import { mergeSpills } from './merge-spills.ts';
import { sortColumns } from './sort-columns.ts';
import { type SpillFile, Spiller } from './spill.ts';

/** Batches on disk are not much larger than this, so that several files can be read at once. */
const BATCH_BYTES = 1 << 20;

/** Bytes that each value takes on disk, or one number if they all take the same. */
type Sizes = Float64Array | number;
const sizeAt = (s: Sizes, i: number): number => (typeof s === 'number' ? s : s[i]!);
/** Whether a dictionary has so many values that a chunk of the column gets one with just its own. */
const shrinks = (v: Vector): boolean => v.type.kind === 'Dictionary' && v.length - v.nullCount < 2 * v.dict!.length;
function sizesOf(v: Vector): Sizes {
  const { type: t, length: n } = v, width = widthOf(t);
  if (width !== null) return width;
  const each = (f: (i: number) => number): Float64Array => { const out = new Float64Array(n); for (let i = 0; i < n; i++) out[i] = f(i); return out; };
  if (v.codes !== null) {
    const { codes, dict } = v, key = t.kind === 'Dictionary' ? widthOf(t.key)! : 0;
    if (t.kind === 'Dictionary' && !shrinks(v)) return key;
    const inner = sizesOf(dict!);
    return typeof inner === 'number' ? key + inner : each((i) => key + (v.isNull(i) ? 0 : inner[codes[i]!]!));
  }
  switch (t.kind) {
    case 'Utf8': case 'Binary': return textSizes(v, 4, -1);
    case 'LargeUtf8': case 'LargeBinary': return textSizes(v, 8, -1);
    case 'Utf8View': case 'BinaryView': return textSizes(v, 16, 12);
    case 'FixedSizeBinary': return t.size;
    case 'List': case 'LargeList': case 'Map': case 'FixedSizeList': case 'ListView': {
      const inner = sizesOf(v.children[0]!), o = v.offsets!, own = t.kind === 'LargeList' ? 8 : t.kind === 'FixedSizeList' ? 0 : 4;
      return each((i) => { let sum = own; for (let j = o[i]!; j < o[i + 1]!; j++) sum += sizeAt(inner, j); return sum; });
    }
    case 'Struct': {
      const all = v.children.map(sizesOf);
      return all.every((s) => typeof s === 'number') ? all.reduce((a, b) => a + b, 0) : each((i) => all.reduce<number>((sum, s) => sum + sizeAt(s, i), 0));
    }
    default: return 0;
  }
}
/** Texts take `own` bytes each, and those longer than `over` their length as well. */
function textSizes(v: Vector, own: number, over: number): Float64Array {
  const d = v.data as readonly (string | Uint8Array)[], out = new Float64Array(v.length);
  for (let i = 0; i < out.length; i++) { const x = d[i]!, n = typeof x === 'string' ? Buffer.byteLength(x) : x.length; out[i] = own + (n > over ? n : 0); }
  return out;
}

/** The column with only those dictionary values that it uses, also within lists and structs. */
export function compact(v: Vector): Vector {
  if (v.codes !== null) {
    if (v.type.kind !== 'Dictionary') return v;
    const { codes, dict } = v, to = new Int32Array(dict!.length), used: number[] = [], out = new Int32Array(v.length);
    for (let i = 0; i < codes.length; i++) {
      if (v.validity !== null && v.validity[i] === 0) continue;
      const c = codes[i]!;
      if (to[c] === 0) { used.push(c); to[c] = used.length; }
      out[i] = to[c]! - 1;
    }
    if (used.length === dict!.length) return v;
    if (used.length === 0) return Vector.nulls(v.type, v.length);
    return Vector.encoded(v.type, out, dict!.take(Int32Array.from(used)), v.validity);
  }
  if (v.children.length === 0 || !hasDictionary(v.type)) return v;
  return new Vector(v.type, v.length, v.data, v.validity, v.offsets, v.children.map(compact));
}
function hasDictionary(t: DataType): boolean {
  switch (t.kind) {
    case 'Dictionary': return true;
    case 'Struct': return t.fields.some((f) => hasDictionary(f.type));
    case 'List': case 'LargeList': case 'FixedSizeList': case 'ListView': case 'Map': return hasDictionary(elementField(t).type);
    default: return false;
  }
}

/** The rows of `b` sorted by `keys`, in batches of at most `size` rows and `BATCH_BYTES`. A row that is larger is alone. */
function* sortedChunks(b: RecordBatch, keys: readonly PhysicalSortKey[], size: number): Generator<RecordBatch, void, undefined> {
  const n = b.numRows, order = sortIndices(sortColumns(keys, b), n), sizes = b.columns.map(sizesOf), cut = b.columns.map((c) => hasDictionary(c.type) && shrinksWithin(c));
  const fixed = sizes.reduce<number>((sum, s) => (typeof s === 'number' ? sum + s : sum), 0), varying = sizes.filter((s) => typeof s !== 'number');
  for (let at = 0; at < n;) {
    const most = Math.min(n, at + size);
    let to = at, bytes = 0;
    if (varying.length === 0) to = Math.min(most, at + Math.max(1, Math.floor(BATCH_BYTES / Math.max(1, fixed))));
    else for (; to < most; to++) {
      bytes += fixed;
      for (const s of varying) bytes += s[order[to]!]!;
      if (to > at && bytes > BATCH_BYTES) break;
    }
    const chunk = b.take(order.subarray(at, to));
    yield cut.includes(true) ? new RecordBatch(chunk.schema, chunk.columns.map((c, i) => (cut[i] ? compact(c) : c)), chunk.numRows) : chunk;
    at = to;
  }
}
const shrinksWithin = (v: Vector): boolean => (v.codes !== null ? shrinks(v) : v.children.some(shrinksWithin));

/** The state of groups on disk. Every file is sorted by group. */
export class SpilledGroups {
  private readonly spiller: Spiller;
  private readonly keys: readonly PhysicalSortKey[];
  private readonly what: string;
  private readonly ctx: TaskContext;
  private files: SpillFile[] = [];
  /** `keys` are the group columns of the state. */
  constructor(spiller: Spiller, keys: readonly PhysicalSortKey[], what: string, ctx: TaskContext) { this.spiller = spiller; this.keys = keys; this.what = what; this.ctx = ctx; }
  /** Schema of the state. */
  get schema(): Schema { return this.spiller.schema; }
  get any(): boolean { return this.files.length > 0; }
  async add(state: RecordBatch): Promise<void> {
    const file = state.numRows === 0 ? null : await this.spiller.write(sortedChunks(state, this.keys, this.ctx.batchSize), this.what);
    if (file !== null) this.files.push(file);
  }
  /** The state of all files in order of the groups. The files are gone afterwards. */
  async *merged(memory: MemoryReservation): AsyncGenerator<RecordBatch, void, undefined> {
    const { files, spiller, keys, ctx } = this, minRows = Math.min(ctx.batchSize, ...files.map((f) => f.longestBatch)), nested = spiller.schema.fields.map((f) => f.type.kind !== 'Dictionary' && hasDictionary(f.type));
    this.files = [];
    for await (const b of mergeSpills(files, keys, ctx, { spiller, memory, headroom: true, minRows, maxBytes: BATCH_BYTES })) {
      yield nested.includes(true) ? new RecordBatch(b.schema, b.columns.map((c, i) => (nested[i] ? compact(c) : c)), b.numRows) : b;
    }
  }
  /** Writes finished rows to disk to return them from there. */
  async *throughDisk(batches: Iterable<RecordBatch>, schema: Schema): AsyncGenerator<RecordBatch, void, undefined> {
    const { folder, metrics } = this.spiller, file = await new Spiller(schema, folder, metrics).write(batches, this.what);
    if (file !== null) yield* file.consume();
  }
  async remove(): Promise<void> { for (const f of this.files.splice(0)) await f.remove(); }
}
