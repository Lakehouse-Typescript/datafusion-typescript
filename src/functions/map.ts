/* Functions over maps. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, Field, mapKeyField, mapValueField, typeToString, type DataType, type MapType, type StructType } from '../arrow/datatype.ts';
import { Scalar, Vector, toVector, type Datum } from '../arrow/vector.ts';
import { scalarText } from '../logical/expr.ts';
import { arrowErr, execErr, planErr } from '../util/errors.ts';
import { exactText } from '../arrow/intern.ts';
import { exactKeys, fromLists, idsOf, matches } from './array.ts';
import { checkCount, countAll, kernel, lists, type Lists } from './array-math.ts';
import { sig, signature, type TypeSignature } from './signature.ts';
import type { ScalarFunction } from './types.ts';

const isListType = (t: DataType): boolean => t.kind === 'List' || t.kind === 'LargeList' || t.kind === 'FixedSizeList';
const fn = (name: string, aliases: readonly string[], s: TypeSignature, description: string, syntax: string, rest: Omit<ScalarFunction, 'name' | 'aliases' | 'signature' | 'doc'>): ScalarFunction =>
  ({ name, aliases, signature: signature(s), ...rest, doc: { description, syntax, section: 'Map Functions' } });

/** Names a repeated key as Rust prints it: numbers behind dates and bytes one by one. */
function keyName(keys: Vector, i: number): string {
  const s = Scalar.fromVector(keys, i), k = s.type.kind;
  if (k === 'Binary' || k === 'LargeBinary' || k === 'BinaryView') return `[${Array.from(s.value as Uint8Array).join(', ')}]`;
  return k === 'Date32' || k === 'Date64' ? String(s.value) : scalarText(s);
}
function checkKeys(l: Lists): void {
  const [[id], size] = idsOf(exactKeys([l.child])) as [[Int32Array], number], ok = l.child.validBytes(), seen = new Int32Array(size);
  for (let i = 0; i < l.start.length; i++) {
    const s = l.start[i]!, e = l.end[i]!;
    if (ok !== null) for (let p = s; p < e; p++) if (ok[p] === 0) throw execErr('map key cannot be null');
    for (let p = s; p < e; p++) { if (seen[id[p]!] === i + 1) throw execErr(`map key must be unique, duplicate key found: ${keyName(l.child, p)}`); seen[id[p]!] = i + 1; }
  }
}
/** Lists of keys and lists of values side by side. */
const map = fn('map', [], sig.variadicAny, `Returns an Arrow map with the specified key-value pairs.

The \`make_map\` function creates a map from two lists: one for keys and one for values. Each key must be unique and non-null.`, `map(key, value)
map {key: value}
make_map(['key1', 'key2'], ['value1', 'value2'])`, {
  returnType({ types }) {
    checkCount('map', types, 2);
    const [k, v] = types.map((t) => { if (!isListType(t)) throw execErr(`Expected list, large_list or fixed_size_list, got ${typeToString(t)}`); return (t as { item: Field }).item.type; });
    return D.Map(k!, v!);
  },
  invoke(args, ctx) {
    checkCount('make_map', args, 2);
    const constant = args.every((a) => a instanceof Scalar);
    return kernel((ds, n) => {
      const mismatch = (): Error => execErr('map requires key and value lists to have the same length');
      for (const d of ds) if (!isListType(d.type)) throw execErr(d instanceof Scalar ? `Expected array, got ${scalarText(d)}` : `Expected list, large_list or fixed_size_list, got ${typeToString(d.type)}`);
      const k = lists(ds[0]!, n), v = lists(ds[1]!, n), values = { ...v, end: v.end.slice(), valid: null };
      checkKeys(k);
      if (constant) { if (countAll(k) !== countAll(v)) throw mismatch(); k.valid?.fill(1); }
      // Rows with a null map take no values. A null list of values is an error unless its keys are null too.
      else for (let i = 0; i < n; i++) if (k.valid !== null && k.valid[i] === 0) values.end[i] = values.start[i]!; else if (v.valid !== null && v.valid[i] === 0) throw mismatch();
      const type = ctx.returnType as MapType, entries = type.entries.type as StructType;
      // Only the total length is compared, as DataFusion does: values are dealt out in order to the keys.
      const ks = fromLists(D.List(k.child.type), k), vs = fromLists(D.List(v.child.type), values), total = ks.children[0]!.length, got = vs.children[0]!.length;
      if (got < total) throw arrowErr(`Invalid argument error: ${typeToString(entries)} child array #1 for field value has length smaller than expected for struct array (${got} < ${total})`);
      return Vector.list(type, ks.offsets!, Vector.struct(entries, [ks.children[0]!, vs.children[0]!.slice(0, total)], total), k.valid);
    })(args, ctx);
  },
});

const asMap = (t: DataType): MapType => { if (t.kind !== 'Map') throw planErr(`Expected a Map type, got ${typeToString(t)}`); return t; };
/** A list made of a map's own keys, values or entries. */
function part(name: string, description: string, item: (t: MapType) => Field, pick: (entries: Vector, t: DataType) => Vector, returnField?: ScalarFunction['returnField']): ScalarFunction {
  return fn(name, [], sig.mapArray, description, `${name}(map)`, {
    returnType: ({ types }) => D.List(item(asMap(types[0]!))),
    ...(returnField && { returnField }),
    invoke: kernel(([m], n, ctx) => {
      if (m!.type.kind !== 'Map') throw execErr(`Argument for ${name} should be a map`);
      const v = toVector(m!, n).plain();
      return Vector.list(ctx.returnType, v.offsets!, pick(v.children[0]!.plain(), (ctx.returnType as { item: Field }).item.type), v.validity);
    }),
  });
}
const valueItem = (t: MapType): Field => mapValueField(t).withName('item');

const mapExtract = fn('map_extract', ['element_at'], sig.userDefined, 'Returns a list containing the value for the given key or an empty list if the key is not present in the map.', 'map_extract(map, key)', {
  coerceTypes(types) { checkCount('map_extract', types, 2); return types[0]!.kind === 'Null' ? [...types] : [types[0]!, mapKeyField(asMap(types[0]!)).type]; },
  returnType({ types }) { checkCount('map_extract', types, 2); return types[0]!.kind === 'Null' ? D.Null : D.List(mapValueField(asMap(types[0]!)).type); },
  invoke: kernel(([m, key], n, ctx) => {
    if (m!.type.kind === 'Null') return Vector.nulls(D.Null, n);
    if (m!.type.kind !== 'Map') throw execErr('The first argument in map_extract must be a map');
    const l = lists(m!, n), entries = l.child.plain(), hit = matches({ ...l, child: entries.children[0]! }, key as Datum, exactText), idx = new Int32Array(n), offsets = new Int32Array(n + 1);
    let found = 0;
    for (let i = 0, k = 0; i < n; i++) {
      const s = l.start[i]!, e = l.end[i]!;
      let p = s;
      while (p < e && hit[k + p - s] === 0) p++;
      if (p < e) idx[found++] = p;
      offsets[i + 1] = found;
      k += e - s;
    }
    return Vector.list(ctx.returnType, offsets, entries.children[1]!.take(idx.subarray(0, found)), l.valid);
  }),
});

export const mapFunctions: readonly ScalarFunction[] = [
  map, mapExtract,
  part('map_keys', 'Returns a list of all keys in the map.', (t) => new Field('item', mapKeyField(t).type, true), (e) => e.children[0]!),
  part('map_values', 'Returns a list of all values in the map.', valueItem, (e) => e.children[1]!,
    ({ fields }) => new Field('map_values', D.List(valueItem(asMap(fields[0]!.type))), fields.some((f) => f.nullable))),
  part('map_entries', 'Returns a list of all entries in the map.', (t) => new Field('item', D.Struct([new Field('key', mapKeyField(t).type, false), new Field('value', mapValueField(t).type, true)]), false),
    (e, t) => Vector.struct(t as StructType, e.children, e.length)),
];
