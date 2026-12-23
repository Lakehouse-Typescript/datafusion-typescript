/* Functions that make maps as Apache Spark does. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, debugType, type DataType, type Field, type MapType, type StructType } from '../../arrow/datatype.ts';
import { Scalar, Vector, type Raw } from '../../arrow/vector.ts';
import { scalarText } from '../../logical/expr.ts';
import { arrowErr, execErr } from '../../util/errors.ts';
import { exactKeys, idsOf } from '../array.ts';
import { bothValid, countAll, kernel, lists, type Lists } from '../array-math.ts';
import { sig, signature } from '../signature.ts';
import { cells } from '../string.ts';
import type { FunctionSession, ReturnArgs, ScalarFunction } from '../types.ts';
import { always, nullableLike } from './support.ts';

const lastWins = (s: FunctionSession): boolean => (s.get('spark.map_key_dedup_policy') ?? '').toUpperCase() === 'LAST_WIN';
const duplicate = (key: string): Error => execErr(`[DUPLICATED_MAP_KEY] Duplicate map key ${key} was found, please check the input data. To allow duplicate keys with last-value-wins semantics, set \`datafusion.spark.map_key_dedup_policy\` to \`LAST_WIN\`.`);
const makeMap = (type: DataType, offsets: Int32Array, keys: Vector, values: Vector, valid: Uint8Array | null): Vector => {
  if (keys.nullCount > 0) throw arrowErr('Invalid argument error: Found unmasked nulls for non-nullable StructArray field "key"');
  return Vector.list(type, offsets, Vector.struct((type as MapType).entries.type as StructType, [keys, values], keys.length), valid);
};

/** Pairs the lists of keys and values of each row. A repeated key is an error, or keeps its place and takes the last value. */
function fromPairs(type: DataType, keys: Lists, values: Lists, valid: Uint8Array | null, last: boolean): Vector {
  const n = keys.start.length, offsets = new Int32Array(n + 1), size = countAll(keys), keyAt = new Int32Array(size), valueAt = new Int32Array(size);
  const [[id], count] = idsOf(exactKeys([keys.child])) as [[Int32Array], number], seen = new Int32Array(count).fill(-1);
  let at = 0;
  for (let i = 0; i < n; i++) {
    const row = at, from = keys.start[i]!, length = keys.end[i]! - from, first = values.start[i]!;
    if (valid === null || valid[i] === 1) {
      if (length !== values.end[i]! - first) throw execErr('map_deduplicate_keys: keys and values lists in the same row must have equal lengths');
      for (let k = 0; k < length; k++) {
        const key = id[from + k]!, before = seen[key]!;
        if (before >= row) {
          if (!last) throw duplicate(scalarText(Scalar.fromVector(keys.child, from + k)));
          valueAt[before] = first + k;
        } else { seen[key] = at; keyAt[at] = from + k; valueAt[at++] = first + k; }
      }
    }
    offsets[i + 1] = at;
  }
  return makeMap(type, offsets, keys.child.take(keyAt.subarray(0, at)), values.child.take(valueAt.subarray(0, at)), valid);
}

function elementOf(t: DataType): DataType {
  if (t.kind === 'Null') return t;
  if (t.kind === 'List' || t.kind === 'LargeList' || t.kind === 'FixedSizeList') return t.item.type;
  throw execErr(`get_element_type expects List/LargeList/FixedSizeList/Null as argument, got ${debugType(t)}`);
}
const fromArraysType = ({ types }: { readonly types: readonly DataType[] }): DataType => D.Map(elementOf(types[0]!), elementOf(types[1]!));
const fromArrays: ScalarFunction = {
  name: 'map_from_arrays', signature: signature(sig.any(2)), returnType: fromArraysType, returnField: (a) => nullableLike('map_from_arrays', fromArraysType(a), a),
  invoke: kernel(([keys, values], n, { returnType: t, session }) => {
    if (keys!.type.kind === 'Null' || values!.type.kind === 'Null') return Vector.nulls(t, n);
    const k = lists(keys!, n), v = lists(values!, n);
    return fromPairs(t, k, v, bothValid(k.valid, v.valid), lastWins(session));
  }),
};

/** The field of the entries, which must be structs of a key and a value. */
function entryField({ fields }: ReturnArgs): Field & { readonly type: StructType } {
  if (fields.length !== 1) throw execErr('map_from_entries: expected one argument');
  const t = fields[0]!.type, item = t.kind === 'List' || t.kind === 'LargeList' || t.kind === 'FixedSizeList' ? t.item : null;
  if (item === null || item.type.kind !== 'Struct' || item.type.fields.length !== 2) throw execErr(`map_from_entries: expected array<struct<key, value>>, got ${debugType(item === null ? t : item.type)}`);
  return item as Field & { readonly type: StructType };
}
const fromEntriesType = (a: ReturnArgs): DataType => { const [key, value] = entryField(a).type.fields; return D.Map(key!.type, value!.type); };
const fromEntries: ScalarFunction = {
  name: 'map_from_entries', signature: signature(sig.array(['array'])), returnType: fromEntriesType,
  returnField: (a) => nullableLike('map_from_entries', fromEntriesType(a), { ...a, fields: [...a.fields, entryField(a)] }),
  invoke: kernel(([entries], n, { returnType: t, session }) => {
    // An entry that is NULL makes the whole map NULL.
    const l = lists(entries!, n), child = l.child.plain(), ok = child.nullCount === 0 ? null : child.validBytes()!;
    let { valid } = l;
    if (ok !== null) {
      valid = valid?.slice() ?? new Uint8Array(n).fill(1);
      for (let i = 0; i < n; i++) for (let k = l.start[i]!; k < l.end[i]!; k++) if (ok[k] === 0) { valid[i] = 0; break; }
    }
    const [keys, values] = child.children;
    return fromPairs(t, { ...l, child: keys! }, { ...l, child: values! }, valid, lastWins(session));
  }),
};

const TEXT_MAP = D.Map(D.Utf8, D.Utf8);
/** Splits a text into pairs, and pairs into key and value. Empty pairs do not count. An empty separator stands between all characters. */
const strToMap: ScalarFunction = {
  name: 'str_to_map', signature: signature(sig.oneOf(sig.string(1), sig.string(2), sig.string(3))), returnType: always(TEXT_MAP), returnField: (a) => nullableLike('str_to_map', TEXT_MAP, a),
  invoke: kernel(([text, pairs = Scalar.utf8(','), entries = Scalar.utf8(':')], n, { session }) => {
    const textAt = cells(text!), pairAt = cells(pairs), entryAt = cells(entries), last = lastWins(session), offsets = new Int32Array(n + 1), valid = new Uint8Array(n);
    const keys: string[] = [], values: Raw[] = [], seen = new Map<string, number>();
    for (let i = 0; i < n; i++) {
      const s = textAt(i) as string | null, between = pairAt(i) as string | null, inside = entryAt(i) as string | null, row = keys.length;
      if (s !== null && between !== null && inside !== null) {
        valid[i] = 1;
        // Positions from earlier rows are below `row`, so there is no need to forget them each time.
        if (seen.size > 10000) seen.clear();
        for (const pair of s === '' ? [''] : between === '' ? s : s.split(between)) {
          if (pair === '' && s !== '') continue;
          const at = pair === '' ? -1 : pair.indexOf(inside), key = at < 0 ? pair : pair.slice(0, at), value = at < 0 ? null : pair.slice(at + inside.length), before = seen.get(key) ?? -1;
          if (before < row) { seen.set(key, keys.length); keys.push(key); values.push(value); } else if (last) values[before] = value; else throw duplicate(`'${key}'`);
        }
      }
      offsets[i + 1] = keys.length;
    }
    return makeMap(TEXT_MAP, offsets, Vector.from(D.Utf8, keys), Vector.from(D.Utf8, values), valid);
  }),
};
export const mapFunctions: readonly ScalarFunction[] = [fromArrays, fromEntries, strToMap];
