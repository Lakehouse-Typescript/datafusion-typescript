/* The groups `conditional`, `misc`, `collection` and `generator`, which behave as in Apache Spark. Ported from Apache DataFusion (Apache-2.0). */
import { castVector } from '../../arrow/cast.ts';
import { comparisonCoercion, tryTypeUnionResolution } from '../../arrow/coercion.ts';
import { distinctFrom } from '../../arrow/compare.ts';
import { DataType as D, Field, isInteger, typeEquals, typeToString, type DataType, type StructType } from '../../arrow/datatype.ts';
import { Scalar, Vector, concat, toVector, type Datum } from '../../arrow/vector.ts';
import { BinaryExpr, CaseExpr, scalarText } from '../../logical/expr.ts';
import { DataFusionError, internalErr, planErr } from '../../util/errors.ts';
import { kernel } from '../array-math.ts';
import { allScalar } from '../kernels.ts';
import { nativeName, sig, signature } from '../signature.ts';
import type { ReturnArgs, ScalarFunction } from '../types.ts';
import { always } from './support.ts';

const checkArity = (name: string, types: readonly DataType[], want: number): void => { if (types.length !== want) throw planErr(`Function '${name}' expects ${want} arguments but received ${types.length}`); };

const ifElse: ScalarFunction = {
  name: 'if', signature: signature(sig.userDefined),
  coerceTypes(types) {
    checkArity('if', types, 3);
    if (types[0]!.kind !== 'Boolean' && types[0]!.kind !== 'Null') throw planErr(`For function 'if' ${typeToString(types[0]!)} is not a boolean or null`);
    return [D.Boolean, ...tryTypeUnionResolution(types.slice(1))];
  },
  returnType: ({ types }) => types[1]!,
  simplify: ([condition, yes, no]) => new CaseExpr(null, [[condition!, yes!]], no!),
  invoke() { throw internalErr('if should have been simplified to case'); },
};
const equalNull: ScalarFunction = {
  name: 'equal_null', signature: signature(sig.userDefined),
  coerceTypes(types) {
    checkArity('equal_null', types, 2);
    const [l, r] = types as [DataType, DataType], common = comparisonCoercion(l, r);
    if (common === null) throw planErr(`For function 'equal_null' ${typeToString(l)} and ${typeToString(r)} are not comparable`);
    return [common, common];
  },
  returnType: always(D.Boolean), returnField: () => new Field('equal_null', D.Boolean, false),
  simplify: ([l, r]) => new BinaryExpr(l!, 'IS NOT DISTINCT FROM', r!),
  invoke: ([l, r], { n }) => distinctFrom(l!, r!, n, true),
};
/** Number of elements or entries, and -1 for NULL. */
const size: ScalarFunction = {
  name: 'size', signature: signature(sig.oneOf(sig.array(['array'], false), sig.mapArray)), returnType: always(D.Int32), returnField: () => new Field('size', D.Int32, false),
  invoke: kernel(([d], n) => {
    const v = toVector(d!, n), out = new Int32Array(n).fill(-1), { validity } = v;
    if (v.type.kind === 'Null') return new Vector(D.Int32, n, out);
    const { offsets } = v.plain(), ok = validity === null && v.codes === null ? null : v.validBytes();
    if (offsets === null) throw planErr(`size function does not support type: ${typeToString(v.type)}`);
    for (let i = 0; i < n; i++) if (ok === null || ok[i] === 1) out[i] = offsets[i + 1]! - offsets[i]!;
    return new Vector(D.Int32, n, out);
  }),
};

// ---------------------------------------------------------------------------------------------------------------- stack

const MAX_ROWS = 16777216;
function rowCount(n: Scalar): number {
  if (n.type.kind !== 'Int32' || n.value === null || (n.value as number) <= 0) throw planErr(`The \`n\` must be between (0, 2147483647] (current value = ${scalarText(n)}).`);
  return n.value as number;
}
/** Whether Spark sees one type in both. It has only one type for texts, and no names for the elements of lists and maps. */
function sameType(l: DataType, r: DataType): boolean {
  const same = (a: Field, b: Field): boolean => a.nullable === b.nullable && sameType(a.type, b.type);
  const isPlainList = (t: DataType): t is DataType & { item: Field } => t.kind === 'List' || t.kind === 'LargeList' || t.kind === 'ListView' || t.kind === 'LargeListView';
  if (typeEquals(l, r)) return true;
  if (isPlainList(l) && isPlainList(r)) return same(l.item, r.item);
  if (l.kind === 'Map' && r.kind === 'Map') { const other = (r.entries.type as StructType).fields; return (l.entries.type as StructType).fields.every((f, i) => same(f, other[i]!)); }
  if (l.kind === 'Struct' && r.kind === 'Struct') return l.fields.length === r.fields.length && l.fields.every((f, i) => f.name === r.fields[i]!.name && same(f, r.fields[i]!));
  return nativeName(l) === nativeName(r);
}
/** The type of each column is that of its first value that is not NULL. The others must have the same. */
function columnTypes({ fields, scalars }: ReturnArgs, width: number): DataType[] {
  const values = fields.slice(1), hasInt32 = new Set(values.flatMap((f, i) => (f.type.kind === 'Int32' ? [i % width] : []))), out = new Array<DataType>(width).fill(D.Null);
  values.forEach(({ type }, i) => {
    // Integer literals have 64 bits here and 32 in Spark: beside an Int32 value, one that fits counts as Int32.
    const col = i % width, literal = scalars[i + 1] ?? null, fits = literal !== null && (literal.value === null || (literal.value as number) === ((literal.value as number) | 0));
    const actual = type.kind === 'Int64' && hasInt32.has(col) && fits ? D.Int32 : type, expected = out[col]!;
    if (expected.kind === 'Null') out[col] = actual;
    else if (actual.kind !== 'Null' && !sameType(actual, expected)) throw planErr(`The data type of the column (${col}) do not have the same type: "${typeToString(expected)}" (${col + 1}) <> "${typeToString(actual)}" (${i + 1}).`);
  });
  return out;
}
/** One column of the result: value `k` of each input row goes to generated row `k`, and NULL to the rows without one. */
function stackColumn(sources: readonly Datum[], type: DataType, n: number, rows: number): Vector {
  const parts = sources.map((d) => castVector(d instanceof Scalar ? d.toVector(1) : d, type));
  if (n === 1 && parts[0]!.length === rows) return parts[0]!;
  const at = new Int32Array(n * rows).fill(-1);
  let base = 0;
  parts.forEach((p, k) => {
    const step = sources[k] instanceof Scalar ? 0 : 1;
    for (let r = 0; r < rows; r++) at[r * n + k] = base + r * step;
    base += p.length;
  });
  return concat(parts, type).take(at, true);
}
const stack: ScalarFunction = {
  name: 'stack', signature: signature(sig.userDefined),
  coerceTypes: (types) => types.map((t, i) => (i === 0 && isInteger(t) ? D.Int32 : t)),
  returnType(args) {
    const { fields, scalars } = args, [n] = fields, value = scalars[0] ?? null;
    if (fields.length <= 1) throw planErr(`The \`stack\` requires > 1 parameters but the actual number is ${fields.length}.`);
    if (n!.type.kind !== 'Int32') throw planErr(`The first parameter requires the "INT" type, however "${n!.name}" has the type "${typeToString(n!.type)}".`);
    if (value === null) throw planErr(`The first parameter of \`stack\` must be an integer literal, however "${n!.name}" is not one.`);
    return D.List(D.Struct(columnTypes(args, Math.ceil((fields.length - 1) / rowCount(value))).map((t, i) => new Field(`col${i}`, t, true))));
  },
  returnField: (args) => new Field('stack', stack.returnType(args), false),
  invoke([count, ...values], ctx) {
    const type = ctx.returnType as DataType & { item: Field }, struct = type.item.type as StructType, n = rowCount(count as Scalar), width = struct.fields.length;
    if (n * ctx.n > MAX_ROWS) throw new DataFusionError('RESOURCES', `stack: generating ${n} rows for each of ${ctx.n} input rows exceeds the limit of ${MAX_ROWS} rows per batch`);
    const constant = allScalar(values), rows = constant ? 1 : ctx.n;
    const columns = struct.fields.map((f, col) => stackColumn(values.filter((_, i) => i % width === col), f.type, n, rows));
    const out = Vector.list(type, Int32Array.from({ length: rows + 1 }, (_, i) => i * n), Vector.struct(struct, columns, n * rows));
    return constant ? Scalar.fromVector(out, 0) : out;
  },
};

export const miscFunctions: readonly ScalarFunction[] = [ifElse, equalNull, size, stack];
