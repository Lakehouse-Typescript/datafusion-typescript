/* Ported from Apache Arrow parquet-rs (Apache-2.0). Splits nested columns into leaf values with definition and repetition levels (Dremel). */
import type { DataType as DT, StructType } from '../../arrow/datatype.ts';
import { valueType } from '../../arrow/datatype.ts';
import { elementField, storageOf, type Vector } from '../../arrow/vector.ts';
import { DataFusionError } from '../../util/errors.ts';
import { toDense, type Dense } from './encode.ts';
import type { LeafColumn, SchemaNode } from './format.ts';

/** The levels and values of a leaf column. Null levels are all the highest (definition) or all 0 (repetition). */
export interface Shredded { readonly n: number; readonly def: Uint8Array | null; readonly rep: Uint8Array | null; readonly values: Dense }
/**
 * The entries of a level of nesting. `idx` is where each entry's value stands in the current vector, or -1 when a level above
 * is null or empty, in which case `def` is final; other entries have no `def` yet. Null `idx`: entry i has value i. Null `def`: no
 * entry is absent, which is always so when `idx` is null.
 */
interface Slots { readonly n: number; readonly def: Uint8Array | null; readonly rep: Uint8Array | null; readonly idx: Int32Array | null }

/** Drops the entries that are null, which end at definition level `d`. */
function present(s: Slots, valid: Uint8Array, d: number): Slots {
  const { n } = s, def = s.def === null ? new Uint8Array(n) : s.def.slice(), idx = new Int32Array(n);
  for (let i = 0; i < n; i++) {
    const p = s.idx === null ? i : s.idx[i]!;
    if (p >= 0 && valid[p] === 0) { def[i] = d; idx[i] = -1; } else idx[i] = p;
  }
  return { n, def, rep: s.rep, idx };
}
/** Goes from lists to their elements. Empty lists end at definition level `d`, elements after the first have repetition level `r`. */
function elements(s: Slots, offsets: Int32Array, d: number, r: number): Slots {
  let m = 0, absent = false;
  for (let i = 0; i < s.n; i++) {
    const p = s.idx === null ? i : s.idx[i]!, len = p < 0 ? 0 : offsets[p + 1]! - offsets[p]!;
    if (len === 0) { m++; absent = true; } else m += len;
  }
  const def = absent ? new Uint8Array(m) : null, rep = new Uint8Array(m).fill(r), idx = new Int32Array(m);
  let k = 0, same = true;
  for (let i = 0; i < s.n; i++) {
    const p = s.idx === null ? i : s.idx[i]!, from = p < 0 ? 0 : offsets[p]!, to = p < 0 ? 0 : offsets[p + 1]!;
    rep[k] = s.rep === null ? 0 : s.rep[i]!;
    if (from === to) { def![k] = p < 0 ? s.def![i]! : d; idx[k++] = -1; same = false; continue; }
    if (from !== k) same = false;
    for (let j = from; j < to; j++) idx[k++] = j;
  }
  return { n: m, def, rep, idx: same ? null : idx };
}

/** Splits one top-level column. `out` receives each leaf in schema order. */
export function shred(node: SchemaNode, type: DT, v: Vector, leaves: readonly LeafColumn[], out: Shredded[]): void {
  walk(node, type, v, { n: v.length, def: null, rep: null, idx: null }, 0, 0, leaves, out);
}
function walk(node: SchemaNode, type: DT, v: Vector, s: Slots, d: number, r: number, leaves: readonly LeafColumn[], out: Shredded[]): void {
  type = valueType(type);
  if (v.codes !== null && (node.children !== null || v.dict!.nullCount > 0 || v.dict!.length > 4 * v.length)) v = v.plain();
  const valid = v.type.kind === 'Null' || v.type.kind === 'Union' ? v.validBytes() : v.validity;
  if (node.repetition === 'OPTIONAL') {
    if (valid !== null) s = present(s, valid, d);
    d++;
  } else if (valid !== null) {
    for (let i = 0; i < s.n; i++) { const p = s.idx === null ? i : s.idx[i]!; if (p >= 0 && valid[p] === 0) throw new DataFusionError('ARROW', `Invalid argument error: Column '${node.name}' is declared as non-nullable but contains null values`); }
  }
  if (node.children === null) { out.push(leafValues(leaves[out.length]!, type, v, s)); return; }
  if (storageOf(type) === 'struct') {
    node.children.forEach((c, i) => walk(c, (type as StructType).fields[i]!.type, v.children[i]!, s, d, r, leaves, out));
    return;
  }
  const inner = elements(s, v.offsets!, d, r + 1), child = v.children[0]!, items = node.children[0]!.children!;
  if (type.kind !== 'Map') { walk(items[0]!, elementField(type).type, child, inner, d + 1, r + 1, leaves, out); return; }
  const entries = child.plain(), { fields } = type.entries.type as StructType;
  items.forEach((c, i) => walk(c, fields[i]!.type, entries.children[i]!, inner, d + 1, r + 1, leaves, out));
}

const dicts = new WeakMap<Vector, Dense>();
function dense(leaf: LeafColumn, type: DT, v: Vector): Dense {
  if (v.codes === null) return toDense(leaf, type, v);
  const key = v.dict!;
  let dict = dicts.get(key);
  if (dict === undefined) dicts.set(key, (dict = toDense(leaf, type, key.plain())));
  return { kind: 'codes', codes: v.codes, dict, key, n: v.length };
}
function leafValues(leaf: LeafColumn, type: DT, v: Vector, s: Slots): Shredded {
  if (s.idx === null) return { n: s.n, def: null, rep: s.rep, values: dense(leaf, type, v.length === s.n ? v : v.slice(0, s.n)) };
  const { n, idx } = s, def = s.def?.slice() ?? new Uint8Array(n), take = new Int32Array(n), max = leaf.maxDef;
  let k = 0;
  for (let i = 0; i < n; i++) { const p = idx[i]!; if (p >= 0) { def[i] = max; take[k++] = p; } }
  const run = k === 0 || take[k - 1]! - take[0]! === k - 1;
  return { n, def: k === n ? null : def, rep: s.rep, values: dense(leaf, type, run ? v.slice(k === 0 ? 0 : take[0]!, k) : v.take(take.subarray(0, k))) };
}
