/* Functions over lists that behave as in Apache Spark. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, Field, isInteger, typeToString, type DataType } from '../../arrow/datatype.ts';
import { tryTypeUnionResolution, typeUnionResolution } from '../../arrow/coercion.ts';
import { Scalar, Vector, toVector, type Datum } from '../../arrow/vector.ts';
import { execErr, internalErr, planErr } from '../../util/errors.ts';
import { StdRng } from '../../util/rand.ts';
import { arrayFunctions as builtins, fromLists } from '../array.ts';
import { checkCount, kernel, lists } from '../array-math.ts';
import { cells, type Int } from '../string.ts';
import { sig, signature } from '../signature.ts';
import type { ScalarFunction } from '../types.ts';
import { always, nullableLike } from './support.ts';

const builtin = (name: string): ScalarFunction => builtins.find((f) => f.name === name)!;
const MAKE = builtin('make_array'), HAS = builtin('array_has'), REPEAT = builtin('array_repeat');

const array: ScalarFunction = {
  name: 'array', signature: signature(sig.userDefined),
  coerceTypes(types) {
    if (types.length === 0) return [];
    try { return tryTypeUnionResolution(types); } catch { /* the types need another rule */ }
    const common = typeUnionResolution(types);
    if (common === null) throw planErr(`Failed to unify argument types of array: [${types.map(typeToString).join(', ')}]`);
    return types.map(() => common);
  },
  returnType: ({ types }) => D.List(new Field('element', types.find((t) => t.kind !== 'Null') ?? D.Null, true)),
  returnField: (args) => new Field('array', array.returnType(args), false),
  invoke: MAKE.invoke,
};
/** Unlike the built-in function, a list without the element but with a NULL gives NULL. */
const contains: ScalarFunction = {
  name: 'array_contains', signature: signature(sig.array(['array', 'element'])), returnType: always(D.Boolean),
  invoke: kernel(([list, element], n, ctx) => {
    const found = toVector(HAS.invoke([list!, element!], { ...ctx, n }), n).plain();
    if (list!.type.kind === 'Null') return found;
    const { child, start, end } = lists(list!, n), ok = child.nullCount === 0 ? null : child.validBytes();
    if (ok === null) return found;
    const hit = found.data as Uint8Array, valid = found.validity?.slice() ?? new Uint8Array(n).fill(1);
    for (let i = 0; i < n; i++) if (hit[i] !== 1) for (let k = start[i]!; k < end[i]!; k++) if (ok[k] === 0) { valid[i] = 0; break; }
    return new Vector(D.Boolean, n, found.data, valid);
  }),
};
const repeat: ScalarFunction = {
  name: 'array_repeat', signature: signature(sig.userDefined),
  coerceTypes(types) {
    checkCount('array_repeat', types, 2);
    const count = types[1]!;
    if (count.kind !== 'Null' && !isInteger(count)) throw execErr('count must be an integer type');
    return [types[0]!, count.kind.startsWith('U') ? D.UInt64 : D.Int64];
  },
  returnType: ({ types }) => D.List(types[0]!), invoke: REPEAT.invoke,
};

/** The elements from a position on, which counts from the end when it is negative. */
const sliceType = ({ types: [t] }: { readonly types: readonly DataType[] }): DataType => (t!.kind === 'Null' ? D.List(D.Null) : t!);
const slice: ScalarFunction = {
  name: 'slice', signature: signature(sig.array(['array', 'index', 'index'])), returnType: sliceType, returnField: (a) => nullableLike('slice', sliceType(a), a),
  invoke: kernel(([list, from, count], n, { returnType: t }) => {
    if (list!.type.kind === 'Null') return Vector.nulls(t, n);
    if (list!.type.kind !== 'List') throw internalErr(`could not cast array of type ${typeToString(list!.type)} to arrow_array::array::list_array::GenericListArray<i32>`);
    const l = lists(list!, n), first = cells(from!), size = cells(count!), start = new Int32Array(n), end = new Int32Array(n), valid = new Uint8Array(n);
    for (let i = 0; i < n; i++) {
      const s = first(i) as Int | null, c = size(i) as Int | null, begin = l.start[i]!, stop = l.end[i]!;
      if (s === null || c === null || (l.valid !== null && l.valid[i] === 0)) continue;
      if (s === 0) throw execErr('Start index must not be zero');
      if (c < 0) throw execErr(`Length must be non-negative, but got ${c}`);
      const at = Number(s) < 0 ? Number(s) + stop : Number(s) - 1 + begin;
      valid[i] = 1;
      if (at >= begin && at < stop) { start[i] = at; end[i] = Math.min(stop, at + Number(c)); }
    }
    return fromLists(t, { child: l.child, start, end, valid });
  }),
};

function seedOf(d: Datum | undefined): bigint {
  if (d === undefined) return randomSeed();
  if (!(d instanceof Scalar)) throw execErr('shuffle seed must be a scalar value, not an array');
  if (d.type.kind !== 'Null' && d.type.kind !== 'Int64') throw execErr(`shuffle seed must be Int64 type but got '${typeToString(d.type)}'`);
  return d.value === null ? randomSeed() : BigInt.asUintN(64, BigInt(d.value as Int));
}
const randomSeed = (): bigint => crypto.getRandomValues(new BigUint64Array(1))[0]!;
/** All rows share one sequence of random numbers. */
const shuffle: ScalarFunction = {
  name: 'shuffle', signature: signature(sig.oneOf(sig.array(['array'], false), sig.array(['array', 'index'], false)), 'volatile'),
  returnType: ({ types }) => types[0]!, returnField: ({ fields }) => fields[0]!,
  invoke: kernel(([list, seed], n) => {
    const rng = new StdRng(seedOf(seed)), t = list!.type;
    if (t.kind === 'Null') return toVector(list!, n);
    if (t.kind !== 'List' && t.kind !== 'LargeList' && t.kind !== 'FixedSizeList') throw execErr(`shuffle does not support type '${typeToString(t)}'; expected types: List, LargeList, FixedSizeList or Null.`);
    const v = toVector(list!, n).plain(), { child, start, end, valid } = lists(v, n), order = Int32Array.from({ length: child.length }, (_, i) => i);
    for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) rng.shuffle(order, start[i]!, end[i]!);
    return fromLists(t, { child: child.take(order), start, end, valid });
  }),
};
export const arrayFunctions: readonly ScalarFunction[] = [contains, array, shuffle, repeat, slice];
