/* Ported from Apache Arrow parquet-rs (Apache-2.0). Rebuilds nested columns from the levels of their leaves (Dremel). */
import type { DataType as DT, StructType } from '../../arrow/datatype.ts';
import { Vector } from '../../arrow/vector.ts';
import { atLeast, type LeafData } from './column.ts';
import type { Levels } from './decode.ts';
import { parquetErr } from './format.ts';
import type { ArrowNode } from './schema.ts';

export function firstLeaf(n: ArrowNode): number { let x = n; while (x.leaf === null) x = x.children[0]!; return x.leaf.index; }
const all = (v: Uint8Array): boolean => { for (let i = 0; i < v.length; i++) if (v[i] === 0) return false; return true; };

/**
 * Builds the column of `n` out of the data of its leaves. `listDef` and `listRep` are the levels at which the list around
 * `n` has an element: 0 when there is none, so that every row is a slot.
 */
export function assemble(n: ArrowNode, data: ReadonlyMap<number, LeafData>, listDef = 0, listRep = 0): Vector {
  const type = n.field.type;
  if (n.leaf !== null) return data.get(n.leaf.index)!.vec;
  const first = data.get(firstLeaf(n))!;
  if (type.kind === 'Struct') {
    const kids = n.children.map((c) => assemble(c, data, listDef, listRep)), len = kids[0]!.length;
    for (const k of kids) if (k.length !== len) throw parquetErr('Not all children array length are the same!');
    let valid: Uint8Array | null = null;
    if (n.field.nullable) {
      const { def, rep } = first;
      if (typeof def === 'number') { if (def < n.def) valid = new Uint8Array(len); }
      else {
        valid = listDef === 0 && typeof rep === 'number' ? atLeast(def, n.def) : slotsAtLeast(def, rep, listDef, listRep, n.def, len);
        if (all(valid)) valid = null;
      }
    }
    return Vector.struct(type, kids, len, valid);
  }
  const [offsets, valid] = listSlots(first, listDef, listRep, n.def, n.rep), count = offsets[offsets.length - 1]!;
  let item: Vector;
  if (type.kind === 'Map') {
    const [k, v] = n.children.map((c) => assemble(c, data, n.def, n.rep)) as [Vector, Vector];
    if (k.length !== v.length) throw parquetErr('Map keys and values have different lengths');
    item = Vector.struct(type.entries.type as StructType, [k, v], k.length);
  } else item = assemble(n.children[0]!, data, n.def, n.rep);
  if (item.length !== count) throw parquetErr(`Expected ${count} list elements but found ${item.length}`);
  const v = n.field.nullable && !all(valid) ? valid : null;
  return type.kind === 'FixedSizeList' ? fixedList(type, type.size, offsets, item, valid, v) : Vector.list(type, offsets, item, v);
}

function slotsAtLeast(def: Uint8Array, rep: Levels, listDef: number, listRep: number, min: number, len: number): Uint8Array {
  const out = new Uint8Array(len);
  let k = 0;
  for (let i = 0; i < def.length; i++) if (def[i]! >= listDef && (typeof rep === 'number' ? rep : rep[i]!) <= listRep) out[k++] = def[i]! >= min ? 1 : 0;
  if (k !== len) throw parquetErr('Not all children array length are the same!');
  return out;
}
/** Offsets and validity of a list whose elements exist from definition level `elemDef` and repetition level at most `elemRep`. */
function listSlots(d: LeafData, listDef: number, listRep: number, elemDef: number, elemRep: number): [Int32Array, Uint8Array] {
  const { n } = d, def = typeof d.def === 'number' ? new Uint8Array(n).fill(d.def) : d.def, rep = typeof d.rep === 'number' ? new Uint8Array(n).fill(d.rep) : d.rep;
  const offsets = new Int32Array(n + 1), valid = new Uint8Array(n);
  let k = 0, count = 0;
  for (let i = 0; i < n; i++) {
    const df = def[i]!, r = rep[i]!;
    if (r <= listRep && df >= listDef) { offsets[k] = count; valid[k++] = df >= elemDef - 1 ? 1 : 0; }
    if (r <= elemRep && df >= elemDef) count++;
  }
  offsets[k] = count;
  return [offsets.subarray(0, k + 1), valid.subarray(0, k)];
}
/** Lists that are null, or inside of something null, take up `size` slots too. All others must have `size` elements. */
function fixedList(type: DT, size: number, offsets: Int32Array, item: Vector, present: Uint8Array, valid: Uint8Array | null): Vector {
  const n = present.length;
  let absent = 0;
  for (let i = 0; i < n; i++) {
    const len = offsets[i + 1]! - offsets[i]!;
    if (len === size) continue;
    if (len !== 0 || present[i] === 1) throw parquetErr(`Encountered misaligned row with length ${len} (expected length ${size})`);
    absent++;
  }
  // Nothing but a corrupt file has lists this long, and there may be no value to hold it to. The lists then stay empty.
  if (absent === 0 || n * size > 1 << 26) return Vector.list(type, offsets, item, valid);
  const idx = new Int32Array(n * size).fill(-1), out = new Int32Array(n + 1);
  for (let i = 0; i < n; i++) {
    out[i + 1] = (i + 1) * size;
    for (let k = offsets[i]!, at = i * size, end = offsets[i + 1]!; k < end; k++) idx[at++] = k;
  }
  return Vector.list(type, out, item.take(idx, true), valid);
}
