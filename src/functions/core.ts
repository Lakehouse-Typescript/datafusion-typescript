// Ported from Apache DataFusion (Apache-2.0).
import {
  DataType as D, Field, isFloat, isNested, isNull, isString, typeEquals, typeToString, valueType, type DataType, type Metadata, type StructType, type UnionType,
} from '../arrow/datatype.ts';
import { parseDataType } from '../arrow/type-parser.ts';
import { Scalar, UnionValue, Vector, andValidity, concat, storageOf, take, toVector, type Datum, type NumData, type Raw, type Storage } from '../arrow/vector.ts';
import { cast } from '../arrow/cast.ts';
import { cmpRaw, compare } from '../arrow/compare.ts';
import { canCast, comparisonCoercion, tryTypeUnionResolution, typeUnionCoercion } from '../arrow/coercion.ts';
import { CaseExpr, CastExpr, ScalarFnExpr, UnaryExpr, isVolatile, scalarDebug, scalarText, type Expr } from '../logical/expr.ts';
import { execErr, notImpl, planErr } from '../util/errors.ts';
import { cls, perKey } from '../util/specialize.ts';
import { allScalar, mapRows } from './kernels.ts';
import { exactly, native, sig, signature, verifyArguments } from './signature.ts';
import type { CallContext, FunctionDoc, ReturnArgs, ScalarFunction, SimplifyInfo } from './types.ts';

const doc = (section: string, description: string, syntax: string, example?: string): FunctionDoc => ({ description, syntax, section, ...(example ? { example } : {}) });
const CONDITIONAL = 'Conditional Functions', STRUCT = 'Struct Functions', UNION = 'Union Functions', OTHER = 'Other Functions';

const need = (name: string, n: number, got: readonly unknown[]): void => {
  if (got.length !== n) throw execErr(`${name} function requires ${n} ${n === 1 ? 'argument' : 'arguments'}, got ${got.length}`);
};
/** The text of a constant string argument, or null when it is anything else. */
const constantText = (s: Scalar | null | undefined): string | null => (s && isString(valueType(s.type)) && typeof s.value === 'string' ? s.value : null);

/** Builds a column whose row `i` is row `i` of `parts[from[i]]`, or null where `from[i]` is -1. */
function choose(parts: readonly Datum[], from: Int32Array, t: DataType): Vector {
  const n = from.length, first = from[0] ?? -1;
  if (first >= 0 && from.every((k) => k === first)) return toVector(parts[first]!, n).withType(t);
  const base = new Int32Array(parts.length), used: Vector[] = [], seen = new Uint8Array(parts.length);
  let missing = false, at = 0;
  for (let i = 0; i < n; i++) if (from[i]! < 0) missing = true; else seen[from[i]!] = 1;
  if (!seen.includes(1)) return Vector.nulls(t, n);
  parts.forEach((p, k) => { if (seen[k] === 0) return; const v = p instanceof Scalar ? p.toVector(1) : p; base[k] = at; at += v.length; used.push(v.withType(t)); });
  const idx = new Int32Array(n);
  for (let i = 0; i < n; i++) { const k = from[i]!; idx[i] = k < 0 ? -1 : parts[k] instanceof Scalar ? base[k]! : base[k]! + i; }
  return take(concat(used, t), idx, missing);
}

// ------------------------------------------------------------------------------------------------- casts and types

/** The type named by the constant second argument of `arrow_cast`. */
function namedType(name: string, s: Scalar | null | undefined): DataType {
  const text = constantText(s);
  if (!text) throw execErr(`${name} requires its second argument to be a non-empty constant string`);
  return typeNamed(text);
}
function typeNamed(text: string): DataType {
  try { return parseDataType(text); } catch (e) { throw execErr((e as Error).message); }
}
/** `e` cast to `t`, or `e` itself when it already has that type. A type given by name also takes an extension type off. */
const castTo = (e: Expr, t: DataType, info: SimplifyInfo, safe: boolean, nullable = true, byName = false): Expr => (typeEquals(info.typeOf(e), t) && !(byName && info.field !== undefined && 'ARROW:extension:name' in info.field(e).metadata) ? e : new CastExpr(e, new Field('', t, nullable), safe));

function convert(d: Datum, t: DataType, safe: boolean): Datum {
  if (!typeEquals(d.type, t) && !canCast(d.type, t)) throw notImpl(`Unsupported ${safe ? 'TRY_CAST' : 'CAST'} from ${typeToString(d.type)} to ${typeToString(t)}`);
  return cast(d, t, { safe });
}

function castByName(name: string, safe: boolean, d: FunctionDoc): ScalarFunction {
  return {
    name, doc: d,
    signature: signature(sig.coercible(exactly('Any'), exactly(native.String))),
    returnType: (a) => namedType(name, a.scalars[1]),
    returnField: (a) => { need(name, 2, a.scalars); return new Field(name, namedType(name, a.scalars[1]), safe || a.fields.some((f) => f.nullable)); },
    invoke: (args, ctx) => convert(args[0]!, ctx.returnType, safe),
    keepCall: () => true,
    simplify(args, info) {
      need(name, 2, args);
      const [e, t] = args as [Expr, Expr], text = t.kind === 'literal' ? constantText(t.value) : null;
      if (text === null) throw execErr(`${name} requires its second argument to be a constant string, got ${t}`);
      return castTo(e, typeNamed(text), info, safe, true, true);
    },
  };
}
function castLike(name: string, safe: boolean, d: FunctionDoc): ScalarFunction {
  return {
    name, doc: d,
    signature: signature(sig.coercible(exactly('Any'), exactly('Any'))),
    returnType: (a) => a.types[1]!,
    returnField: (a) => { need(name, 2, a.fields); const t = a.types[1]!; return new Field(name, t, safe || a.fields[0]!.nullable || isNull(t)); },
    invoke: (args, ctx) => convert(args[0]!, ctx.returnType, safe),
    keepCall: () => true,
    simplify(args, info) {
      need(name, 2, args);
      const [e, like] = args as [Expr, Expr], t = info.typeOf(like);
      return castTo(e, t, info, safe, safe || info.nullable(e) || isNull(t));
    },
  };
}
const arrowTypeof: ScalarFunction = {
  name: 'arrow_typeof',
  signature: signature(sig.any(1)),
  returnType: () => D.Utf8,
  invoke: (args) => Scalar.utf8(typeToString(args[0]!.type)),
  doc: doc(OTHER, 'Returns the name of the underlying [Arrow data type](https://docs.rs/arrow/latest/arrow/datatypes/enum.DataType.html) of the expression.', 'arrow_typeof(expression)', "arrow_typeof('foo')"),
};

const ENTRIES = D.Struct([new Field('keys', D.Utf8, false), new Field('values', D.Utf8, true)]);
const METADATA: DataType = { kind: 'Map', entries: new Field('entries', ENTRIES, false), sorted: false };
const metadataEntries = (m: Metadata): Vector => Vector.from(ENTRIES, Object.keys(m).sort().map((k) => [k, m[k]!]));
const FIELD = D.Struct([new Field('name', D.Utf8, false), new Field('data_type', D.Utf8, false), new Field('nullable', D.Boolean, false), new Field('metadata', METADATA, false)]);

const arrowField: ScalarFunction = {
  name: 'arrow_field',
  signature: signature(sig.any(1)),
  returnType: () => FIELD,
  invoke: (_, ctx) => { const f = ctx.argFields[0]!; return new Scalar(FIELD, [f.name, typeToString(f.type), f.nullable, metadataEntries(f.metadata)]); },
  doc: doc(OTHER, 'Returns a struct containing the Arrow field information of the expression, including name, data type, nullability, and metadata.', 'arrow_field(expression)', "arrow_field(1)['data_type']"),
};
const arrowMetadata: ScalarFunction = {
  name: 'arrow_metadata',
  signature: signature(sig.oneOf(sig.coercible(exactly('Any')), sig.coercible(exactly('Any'), exactly(native.String)))),
  returnType: (a) => (a.types.length === 2 ? D.Utf8 : METADATA),
  invoke(args, ctx) {
    const m = ctx.argFields[0]!.metadata;
    if (args.length === 1) return new Scalar(METADATA, metadataEntries(m));
    const key = args[1] instanceof Scalar ? constantText(args[1]) : null;
    if (key === null) throw execErr('Second argument to arrow_metadata must be a string literal key');
    return new Scalar(D.Utf8, m[key] ?? null);
  },
  doc: doc(OTHER, 'Returns the metadata of the input expression. If a key is provided, returns the value for that key. If no key is provided, returns a Map of all metadata.', 'arrow_metadata(expression[, key])', "arrow_metadata(col, 'key')"),
};
const withMetadata: ScalarFunction = {
  name: 'with_metadata',
  signature: signature(sig.variadicAny),
  returnType: (a) => a.types[0]!,
  returnField(a) {
    const n = a.fields.length, input = a.fields[0]!;
    if (n < 3) throw execErr(`with_metadata requires the input expression plus at least one (key, value) pair (minimum 3 arguments), got ${n}`);
    if (n % 2 === 0) throw execErr(`with_metadata requires an odd number of arguments (expression followed by key/value pairs), got ${n}`);
    const m: Record<string, string> = { ...input.metadata };
    for (let i = 1; i < n; i += 2) {
      const key = constantText(a.scalars[i]), value = constantText(a.scalars[i + 1]);
      if (!key) throw execErr(`with_metadata requires argument ${i} (key) to be a non-empty constant string`);
      if (value === null) throw execErr(`with_metadata requires argument ${i + 1} (value) to be a constant string`);
      m[key] = value;
    }
    return input.withMetadata(m);
  },
  invoke: (args) => args[0]!,
  doc: doc(OTHER, 'Attaches Arrow field metadata (key/value pairs) to the input expression. Keys must be non-empty constant strings and values must be constant strings (empty values are allowed). Existing metadata on the input field is preserved; new keys overwrite on collision. This is the inverse of `arrow_metadata`.', 'with_metadata(expression, key1, value1[, key2, value2, ...])', "with_metadata(col, 'unit', 'ms')"),
};

// -------------------------------------------------------------------------------------------------- conditionals

const EXT_NAME = 'ARROW:extension:name', EXT_META = 'ARROW:extension:metadata';
/** Metadata of a value that comes from any one of `fields`. The first field with a key wins; extension types must agree. */
function mergedMetadata(fields: readonly Field[]): Metadata {
  const out: Record<string, string> = {};
  let ext: Metadata | null = null;
  for (const f of fields) {
    if (isNull(f.type)) continue;
    const m = f.metadata, name = m[EXT_NAME];
    if (name !== undefined) {
      if (ext !== null && ext[EXT_NAME] !== name) throw planErr(`Cannot merge field metadata with differing values of '${EXT_NAME}': '${ext[EXT_NAME]}' and '${name}'`);
      ext ??= m;
    }
    for (const k of Object.keys(m)) if (k !== EXT_NAME && k !== EXT_META) out[k] ??= m[k]!;
  }
  if (ext !== null) { out[EXT_NAME] = ext[EXT_NAME]!; if (ext[EXT_META] !== undefined) out[EXT_META] = ext[EXT_META]!; }
  return out;
}
const firstKnown = (types: readonly DataType[]): DataType => types.find((t) => !isNull(t)) ?? types[0]!;

function firstNonNull(args: readonly Datum[], ctx: CallContext): Datum {
  if (args.length === 0) throw execErr('coalesce was called with 0 arguments. It requires at least 1.');
  if (allScalar(args)) return args.find((a) => !a.isNull) ?? args[0]!;
  const n = ctx.n, from = new Int32Array(n).fill(-1);
  let left = n;
  for (let k = 0; k < args.length && left > 0; k++) {
    const a = args[k]!;
    if (a instanceof Scalar && a.isNull) continue;
    const valid = a instanceof Vector ? a.validBytes() : null;
    for (let i = 0; i < n; i++) if (from[i] === -1 && (valid === null || valid[i] === 1)) { from[i] = k; left--; }
  }
  return choose(args, from, ctx.returnType);
}
function coalesceToCase(args: readonly Expr[]): Expr | null {
  if (args.length === 0) throw planErr('coalesce must have at least one argument');
  if (args.length === 1) return args[0]!;
  // A volatile argument can't be repeated in WHEN and THEN, so everything from the first one on stays a coalesce.
  let k = args.slice(0, -1).findIndex(isVolatile);
  if (k === 0) return null;
  if (k < 0) k = args.length - 1;
  const rest = k === args.length - 1 ? args[k]! : new ScalarFnExpr(coalesce, args.slice(k));
  return new CaseExpr(null, args.slice(0, k).map((e) => [new UnaryExpr('isNotNull', e), e] as const), rest);
}
const coalesceField = (a: ReturnArgs): Field => new Field('coalesce', firstKnown(a.types), a.fields.every((f) => f.nullable), mergedMetadata(a.fields));
const coalesceTypes = (types: readonly DataType[]): DataType[] => {
  if (types.length === 0) throw execErr('coalesce must have at least one argument');
  return tryTypeUnionResolution(types);
};
export const coalesce: ScalarFunction = {
  name: 'coalesce',
  signature: signature(sig.userDefined),
  coerceTypes: coalesceTypes,
  returnType: (a) => firstKnown(a.types),
  returnField: coalesceField,
  invoke: firstNonNull,
  simplify: coalesceToCase,
  shortCircuits: 'afterFirst',
  doc: doc(CONDITIONAL, 'Returns the first non-null argument, or null when all arguments are null. Put a default value last to provide a fallback.', 'coalesce(expression1[, ..., expression_n])', "coalesce(NULL, NULL, 'datafusion')"),
};

const NVL_TYPES: readonly DataType[] = [D.Boolean, D.UInt8, D.UInt16, D.UInt32, D.UInt64, D.Int8, D.Int16, D.Int32, D.Int64, D.Float32, D.Float64, D.Utf8View, D.Utf8, D.LargeUtf8];
const nvl: ScalarFunction = {
  ...coalesce,
  shortCircuits: true,
  name: 'nvl',
  aliases: ['ifnull'],
  coerceTypes(types) {
    need('nvl', 2, types);
    if (!types.every((t) => isNull(t) || NVL_TYPES.some((x) => x.kind === t.kind))) { try { return coalesceTypes(types); } catch { /* fall back to the listed types */ } }
    return verifyArguments({ name: 'coalesce', signature: signature(sig.uniform(2, ...NVL_TYPES)) }, types.map((t) => new Field('', t))).map((f) => f.type);
  },
  doc: doc(CONDITIONAL, 'Returns the first expression and evaluates the fallback only when the first expression is null.', 'nvl(expression1, expression2)', "nvl(NULL, 'a')"),
};
const nvl2: ScalarFunction = {
  name: 'nvl2',
  signature: signature(sig.userDefined),
  coerceTypes(types) {
    need('nvl2', 3, types);
    const [tested, yes, no] = types as [DataType, DataType, DataType], t = typeUnionCoercion(no, yes);
    if (t === null) throw planErr(`nvl2 cannot coerce ${typeToString(yes)} and ${typeToString(no)} to a common type`);
    return [tested, t, t];
  },
  returnType: (a) => a.types[1]!,
  returnField: (a) => new Field('nvl2', a.types[1]!, a.fields[1]!.nullable || a.fields[2]!.nullable, mergedMetadata(a.fields.slice(1, 3))),
  keepCall: () => true,
  invoke(args, ctx) {
    const [tested, yes, no] = args as [Datum, Datum, Datum];
    if (tested instanceof Scalar) return tested.isNull ? no : yes;
    const valid = tested.validBytes(), from = new Int32Array(ctx.n);
    if (valid !== null) for (let i = 0; i < ctx.n; i++) from[i] = 1 - valid[i]!;
    return choose([yes, no], from, ctx.returnType);
  },
  simplify(args) {
    need('nvl2', 3, args);
    return new CaseExpr(null, [[new UnaryExpr('isNotNull', args[0]!), args[1]!]], args[2]!);
  },
  shortCircuits: true,
  doc: doc(CONDITIONAL, 'Returns the third expression for a null input and the second expression otherwise.', 'nvl2(expression1, expression2, expression3)', "nvl2(NULL, 'a', 'b')"),
};
const nullif: ScalarFunction = {
  name: 'nullif',
  signature: signature(sig.comparable(2)),
  returnType: (a) => a.types[0]!,
  invoke(args, ctx) {
    const [l, r] = args as [Datum, Datum], t = ctx.returnType, vt = valueType(t);
    // Unlike the `=` operator, this tells -0.0 from 0.0.
    if (isFloat(vt) || isNested(vt)) return mapRows(args, ctx, (a, b) => (a === null || b === null || cmpNested(vt, a, b, 1) !== 0 ? a : null));
    const eq = isNull(t) ? Scalar.bool(null) : compare('=', l, r, ctx.n);
    if (eq instanceof Scalar) return allScalar(args) ? (eq.value === true ? Scalar.null(t) : l) : eq.value === true ? Vector.nulls(t, ctx.n) : toVector(l, ctx.n);
    const same = eq.data as Uint8Array, valid = eq.validity, keep = new Uint8Array(ctx.n);
    for (let i = 0; i < keep.length; i++) keep[i] = same[i] === 1 && (valid === null || valid[i] === 1) ? 0 : 1;
    return masked(toVector(l, ctx.n), keep);
  },
  doc: doc(CONDITIONAL, `Returns _null_ if _expression1_ equals _expression2_; otherwise it returns _expression1_.
This can be used to perform the inverse operation of [\`coalesce\`](#coalesce).`, 'nullif(expression1, expression2)', "nullif('datafusion', 'data')"),
};
/** `v` with nulls where `keep` is 0. */
function masked(v: Vector, keep: Uint8Array | null): Vector {
  if (keep === null || isNull(v.type)) return v;
  if (v.type.kind === 'Union') return take(v, Int32Array.from(keep, (k, i) => (k === 1 ? i : -1)), true);
  return v.withValidity(andValidity(v.validity, keep));
}

// ---------------------------------------------------------------------------------------------- greatest and least

// Arrow extrema use the sign bit even for computed NaNs, such as infinity times zero.
const bits = new DataView(new ArrayBuffer(8));
function nanRank(value: number): number {
  if (!Number.isNaN(value)) return 0;
  bits.setFloat64(0, value);
  return bits.getInt8(0) < 0 ? -1 : 1;
}
function cmpFloat(a: number, b: number): number {
  if (a === b) return a === 0 && !Object.is(a, b) ? (1 / a < 0 ? -1 : 1) : 0;
  return a < b ? -1 : a > b ? 1 : nanRank(a) - nanRank(b);
}
/** Orders nested values. `nulls` is the sign of a null element compared with any other. */
function cmpNested(t: DataType, a: Raw, b: Raw, nulls: number): number {
  if (a === null || b === null) return a === b ? 0 : a === null ? nulls : -nulls;
  if (a instanceof Vector) {
    const o = b as Vector, n = Math.min(a.length, o.length);
    for (let i = 0; i < n; i++) { const c = cmpNested(a.type, a.get(i), o.get(i), nulls); if (c !== 0) return c; }
    return a.length - o.length;
  }
  if (t.kind === 'Struct') {
    for (let i = 0; i < t.fields.length; i++) { const c = cmpNested(t.fields[i]!.type, (a as readonly Raw[])[i]!, (b as readonly Raw[])[i]!, nulls); if (c !== 0) return c; }
    return 0;
  }
  return isFloat(t) ? cmpFloat(a as number, b as number) : cmpRaw(t, a, b);
}
const keepInteger = perKey((out: NumData, y: NumData, step: number, choose: (a: number, b: number) => number): void => {
  for (let i = 0; i < out.length; i++) out[i] = choose(out[i]!, y[i * step]!);
});
const keepGreater = perKey((out: NumData, y: NumData, step: number, rank: typeof nanRank): void => {
  for (let i = 0; i < out.length; i++) {
    const a = out[i]!, b = y[i * step]!;
    if (b > a || (b === 0 && a === 0 && 1 / b > 0) || ((a !== a || b !== b) && rank(b) > rank(a))) out[i] = b;
  }
});
const keepLesser = perKey((out: NumData, y: NumData, step: number, rank: typeof nanRank): void => {
  for (let i = 0; i < out.length; i++) {
    const a = out[i]!, b = y[i * step]!;
    if (b < a || (b === 0 && a === 0 && 1 / b < 0) || ((a !== a || b !== b) && rank(b) < rank(a))) out[i] = b;
  }
});

const NUMBERS: ReadonlySet<Storage> = new Set<Storage>(['i8', 'i16', 'i32', 'u8', 'u16', 'u32', 'f16', 'f32', 'f64', 'wide']);

function extreme(name: 'greatest' | 'least', d: FunctionDoc): ScalarFunction {
  const sign = name === 'greatest' ? 1 : -1;
  return {
    name, doc: d,
    signature: signature(sig.userDefined),
    coerceTypes(types) {
      if (types.length === 0) throw planErr(`${name} was called without any arguments. It requires at least 1.`);
      let t = types[0]!;
      for (const x of types.slice(1)) {
        const c = comparisonCoercion(t, x);
        if (c === null) throw planErr(`Cannot find a common type for arguments to ${name}`);
        t = c;
      }
      return types.map(() => t);
    },
    returnType: (a) => a.types[0]!,
    invoke(args, ctx) {
      if (args.length === 1) return args[0]!;
      const t = ctx.returnType, vt = valueType(t), float = isFloat(vt), s = storageOf(t);
      if (NUMBERS.has(s) && !allScalar(args) && !args.some((a) => a instanceof Scalar && a.isNull)) {
        const cols = args.map((a) => a instanceof Scalar ? a.toVector(1) : a.plain());
        if (cols.every((c) => c.nullCount === 0 && (s !== 'wide' || c.data instanceof Float64Array))) {
          const first = args.findIndex((a) => a instanceof Vector);
          const out = (cols[first]!.data as NumData).slice();
          // Broadcast scalars at stride zero instead of allocating a full column per literal.
          for (let i = 0; i < cols.length; i++) {
            if (i === first) continue;
            const y = cols[i]!.data as NumData, step = args[i] instanceof Scalar ? 0 : 1;
            if (float) (sign > 0 ? keepGreater : keepLesser)(cls(out))(out, y, step, nanRank);
            else keepInteger(name + cls(out))(out, y, step, sign > 0 ? Math.max : Math.min);
          }
          return new Vector(t, ctx.n, out);
        }
      }
      const cmp = float ? (a: Raw, b: Raw) => cmpFloat(a as number, b as number) : isNested(vt) ? (a: Raw, b: Raw) => cmpNested(vt, a, b, -sign) : (a: Raw, b: Raw) => cmpRaw(vt, a, b);
      return mapRows(args, ctx, (...v) => {
        let best: Raw = null;
        for (const x of v) if (x !== null && (best === null || sign * cmp(x, best) > 0)) best = x;
        return best;
      });
    },
  };
}

// -------------------------------------------------------------------------------------------------------- structs

const makeStruct = (values: readonly Datum[], ctx: CallContext): Datum =>
  (allScalar(values) ? new Scalar(ctx.returnType, values.map((v) => v.value)) : Vector.struct(ctx.returnType as StructType, values.map((v) => toVector(v, ctx.n)), ctx.n));

const structType = (a: ReturnArgs): DataType => {
  if (a.types.length === 0) throw execErr('struct requires at least one argument, got 0 instead');
  return D.Struct(a.types.map((t, i) => new Field(`c${i}`, t)));
};
const struct: ScalarFunction = {
  name: 'struct',
  aliases: ['row'],
  signature: signature(sig.variadicAny),
  returnType: structType,
  returnField: (a) => new Field('struct', structType(a), false),
  invoke: makeStruct,
  structFields: (args) => args.map((_, arg) => ({ name: `c${arg}`, arg })),
  doc: doc(STRUCT, `Returns an Arrow struct using the specified input expressions optionally named.
Fields in the returned struct use the optional name or the \`cN\` naming convention.
For example: \`c0\`, \`c1\`, \`c2\`, etc.
For information on comparing and ordering struct values (including \`NULL\` handling),
see [Comparison and Ordering](struct_coercion.md#comparison-and-ordering).`, 'struct(expression1[, ..., expression_n])', 'struct(a, b)'),
};
const namedStructType = (a: ReturnArgs): DataType => {
  const n = a.scalars.length;
  if (n === 0) throw execErr('named_struct requires at least one pair of arguments, got 0 instead');
  if (n % 2 !== 0) throw execErr(`named_struct requires an even number of arguments, got ${n} instead`);
  const fields: Field[] = [];
  for (let i = 0; i < n; i += 2) {
    const name = constantText(a.scalars[i]);
    if (!name) throw execErr(`named_struct requires ${i}-th (0-indexed) field name as non-empty constant string`);
    fields.push(new Field(name, a.types[i + 1]!));
  }
  return D.Struct(fields);
};
const namedStruct: ScalarFunction = {
  name: 'named_struct',
  signature: signature(sig.variadicAny),
  returnType: namedStructType,
  returnField: (a) => new Field('named_struct', namedStructType(a), false),
  invoke: (args, ctx) => makeStruct(args.filter((_, i) => i % 2 === 1), ctx),
  structFields(args) {
    if (args.length === 0 || args.length % 2 !== 0) return null;
    const out: { name: string; arg: number }[] = [], names = new Set<unknown>();
    for (let i = 0; i < args.length; i += 2) {
      const k = args[i]!;
      // A repeated name always means its first occurrence, so later ones have no field of their own.
      if (k === null || k.type.kind !== 'Utf8' || k.value === null || names.has(k.value)) return null;
      names.add(k.value);
      out.push({ name: k.value as string, arg: i + 1 });
    }
    return out;
  },
  doc: doc(STRUCT, `Returns an Arrow struct using the specified name and input expressions pairs.
For information on comparing and ordering struct values (including \`NULL\` handling),
see [Comparison and Ordering](struct_coercion.md#comparison-and-ordering).`, 'named_struct(expression1_name, expression1_input[, ..., expression_n_name, expression_n_input])', "named_struct('field_a', a, 'field_b', b)"),
};

const atLeast2 = (got: readonly unknown[]): void => { if (got.length < 2) throw execErr(`get_field requires at least 2 arguments, got ${got.length}`); };
/** The field one step down from `f`, following a struct field name or a map key. Null when `f` is an untyped null. */
function childField(f: Field, key: Scalar | null, i: number): Field | null {
  const t = f.type, st = t.kind === 'Dictionary' && t.value.kind === 'Struct' ? t.value : t;
  if (t.kind === 'Null') return null;
  if (t.kind === 'Map') return (t.entries.type as StructType).fields[1]!.withNullable(true);
  if (st.kind !== 'Struct') throw execErr(`Cannot access field at argument ${i}: type ${typeToString(t)} is not Struct, Map, or Null`);
  const name = constantText(key);
  if (!name) throw execErr('Field name must be a non-empty string');
  const c = st.fields.find((x) => x.name === name);
  if (!c) throw planErr(`Field ${name} not found in struct`);
  return c.withType(t.kind === 'Dictionary' ? D.Dictionary(t.key, c.type) : c.type).withNullable(c.nullable || f.nullable);
}
function fieldAt(a: ReturnArgs): Field {
  atLeast2(a.scalars);
  let f = a.fields[0]!;
  for (let i = 1; i < a.scalars.length; i++) {
    const c = childField(f, a.scalars[i]!, i);
    if (c === null) return new Field('get_field', D.Null);
    f = c;
  }
  return f;
}
/** One step into a struct or map value. */
function descend(d: Datum, key: Scalar): Datum {
  const t = d.type;
  if (d instanceof Vector && d.codes !== null) {
    const r = descend(d.dict!, key) as Vector;
    return Vector.encoded(t.kind === 'Dictionary' ? D.Dictionary(t.key, r.type) : r.type, d.codes, r, d.validity);
  }
  const vt = valueType(t);
  if (vt.kind === 'Struct') {
    const name = constantText(key), k = vt.fields.findIndex((f) => f.name === name);
    if (name === null) throw execErr(`get_field is only possible on struct with utf8 indexes. Received with ${scalarDebug(key)} index`);
    if (k < 0) throw execErr(`Field ${name} not found in struct`);
    if (d instanceof Vector) return masked(d.children[k]!, d.validity);
    const ct = vt.fields[k]!.type;
    return new Scalar(t.kind === 'Dictionary' ? D.Dictionary(t.key, ct) : ct, d.value === null ? null : (d.value as readonly Raw[])[k]!);
  }
  if (t.kind !== 'Map') throw execErr(`get_field is only possible on maps or structs. Received ${typeToString(t)} with ${scalarDebug(key)} index`);
  if (d instanceof Scalar) { const v = descend(d.toVector(1), key) as Vector; return Scalar.fromVector(v, 0); }
  const [kf, vf] = (t.entries.type as StructType).fields as [Field, Field], entries = d.children[0]!.plain(), idx = new Int32Array(d.length).fill(-1);
  if (isNull(key.type)) return Vector.nulls(vf.type, d.length);
  if (!isNested(kf.type) && !typeEquals(valueType(kf.type), valueType(key.type))) throw execErr(`The key type ${typeToString(key.type)} does not match the map key type ${typeToString(kf.type)}`);
  if (key.value !== null) {
    const keys = entries.children[0]!, want = key.value, o = d.offsets!, plain = typeof want === 'string' && keys.codes === null ? (keys.data as string[]) : null;
    for (let i = 0; i < d.length; i++) {
      if (d.validity !== null && d.validity[i] === 0) continue;
      for (let j = o[i]!; j < o[i + 1]!; j++) if (plain !== null ? plain[j] === want : cmpNested(valueType(kf.type), keys.get(j), want, 1) === 0) { idx[i] = j; break; }
    }
  }
  return take(entries.children[1]!, idx, true);
}
/** The argument of a struct constructor that `path[0]` selects, when that is known at planning time. */
function constructorArgument(base: Expr, key: Expr | undefined): Expr | null {
  const name = key?.kind === 'literal' ? constantText(key.value) : null;
  if (!name || base.kind !== 'scalarFn') return null;
  if (base.func.name === 'struct') { const m = /^c(0|[1-9]\d*)$/.exec(name); return m ? (base.args[Number(m[1])] ?? null) : null; }
  if (base.func.name !== 'named_struct' || base.args.length % 2 !== 0) return null;
  let found: Expr | null = null;
  for (let i = 0; i < base.args.length; i += 2) {
    const k = base.args[i]!, s = k.kind === 'literal' ? constantText(k.value) : null;
    if (s === null) return null;
    if (s === name) found ??= base.args[i + 1]!;
  }
  return found;
}
export const getField: ScalarFunction = {
  name: 'get_field',
  signature: signature(sig.userDefined),
  coerceTypes: (types) => { atLeast2(types); return [...types]; },
  returnType: (a) => fieldAt(a).type,
  returnField: fieldAt,
  invoke(args) {
    atLeast2(args);
    let d = args[0]!;
    for (const key of args.slice(1)) {
      if (isNull(d.type)) return Scalar.null(D.Null);
      if (!(key instanceof Scalar)) throw execErr('get_field function requires all field_name arguments to be scalars');
      d = descend(d, key);
    }
    return d;
  },
  schemaName(args) {
    atLeast2(args);
    return `${args[0]!.outName}[${args.slice(1).map((e) => (e.kind === 'literal' ? scalarText(e.value) : e.outName)).join('][')}]`;
  },
  simplify(args) {
    if (args.length < 2) return null;
    let base = args[0]!, path = args.slice(1), nested = false;
    while (base.kind === 'scalarFn' && base.func.name === 'get_field') { path = [...base.args.slice(1), ...path]; base = base.args[0]!; nested = true; }
    const v = constructorArgument(base, path[0]);
    if (v !== null) return path.length === 1 ? v : new ScalarFnExpr(getField, [v, ...path.slice(1)]);
    return nested ? new ScalarFnExpr(getField, [base, ...path]) : null;
  },
  placement: ([base, ...keys]) => ((base === 'column' || base === 'leaf') && keys.every((k) => k === 'literal') ? 'leaf' : 'keep'),
  doc: doc(OTHER, `Returns a field within a map or a struct with the given key.
    Supports nested field access by providing multiple field names.
    Note: most users invoke \`get_field\` indirectly via field access
    syntax such as \`my_struct_col['field_name']\` which results in a call to
    \`get_field(my_struct_col, 'field_name')\`.
    Nested access like \`my_struct['a']['b']\` is optimized to a single call:
    \`get_field(my_struct, 'a', 'b')\`.`, 'get_field(expression, field_name[, field_name2, ...])', "get_field(my_struct, 'field_a')"),
};

// --------------------------------------------------------------------------------------------------------- unions

function unionField(t: UnionType, name: string): readonly [number, Field] {
  const f = t.fields.find((x) => x[1].name === name);
  if (!f) throw execErr(`field ${name} not found on union`);
  return f;
}
const unionExtractType = (a: ReturnArgs): DataType => {
  if (a.fields.length !== 2) throw execErr(`union_extract expects 2 arguments, got ${a.fields.length} instead`);
  const t = a.types[0]!, name = constantText(a.scalars[1]);
  if (t.kind !== 'Union') throw execErr(`union_extract first argument must be a union, got ${typeToString(t)} instead`);
  if (name === null || a.types[1]!.kind !== 'Utf8') throw execErr(`union_extract second argument must be a non-null string literal, got ${typeToString(a.types[1]!)} instead`);
  return unionField(t, name)[1].type;
};
const unionExtract: ScalarFunction = {
  name: 'union_extract',
  signature: signature(sig.any(2)),
  returnType: unionExtractType,
  returnField: (a) => new Field('union_extract', unionExtractType(a)),
  invoke(args) {
    const [u, key] = args as [Datum, Datum], name = key instanceof Scalar ? constantText(key) : null;
    if (name === null) throw execErr(`union_extract second argument must be a non-null string literal, got ${key instanceof Scalar && key.isNull ? 'a null' : typeToString(key.type)} instead`);
    if (u.type.kind !== 'Union') throw execErr(`union_extract first argument must be a union, got ${typeToString(u.type)} instead`);
    const [id, f] = unionField(u.type, name);
    if (u instanceof Scalar) return new Scalar(f.type, u.value !== null && (u.value as UnionValue).typeId === id ? (u.value as UnionValue).value : null);
    const p = u.plain(), ids = p.data as Int8Array, idx = new Int32Array(p.length);
    for (let i = 0; i < idx.length; i++) idx[i] = ids[i] !== id ? -1 : p.offsets === null ? i : p.offsets[i]!;
    return take(p.children[u.type.fields.findIndex((x) => x[0] === id)]!, idx, true);
  },
  doc: doc(UNION, 'Returns the value of the given field in the union when selected, or NULL otherwise.', 'union_extract(union, field_name)', "union_extract(union_column, 'a')"),
};
const TAG = D.Dictionary(D.Int8, D.Utf8);
const unionTag: ScalarFunction = {
  name: 'union_tag',
  signature: signature(sig.any(1)),
  returnType: () => TAG,
  invoke(args) {
    const u = args[0]!, t = u.type;
    if (t.kind !== 'Union') throw execErr(`union_tag only support unions, got ${typeToString(t)}`);
    if (u instanceof Vector) {
      const at = new Map(t.fields.map(([id], k) => [id, k]));
      return Vector.encoded(TAG, Int32Array.from(u.plain().data as Int8Array, (id) => at.get(id)!), Vector.from(D.Utf8, t.fields.map(([, f]) => f.name)));
    }
    if (u.value === null) return Scalar.null(TAG);
    const id = (u.value as UnionValue).typeId, f = t.fields.find((x) => x[0] === id);
    if (!f) throw execErr(`union_tag: union scalar with unknown type_id ${id}`);
    return new Scalar(TAG, f[1].name);
  },
  doc: doc(UNION, 'Returns the name of the currently selected field in the union', 'union_tag(union_expression)', 'union_tag(union_column)'),
};

// --------------------------------------------------------------------------------------------------- about the run

const ARCH: Readonly<Record<string, string>> = { x64: 'x86_64', arm64: 'aarch64', ia32: 'x86', loong64: 'loongarch64' };
const OS: Readonly<Record<string, string>> = { darwin: 'macos', win32: 'windows', sunos: 'solaris' };
const version: ScalarFunction = {
  name: 'version',
  signature: signature(sig.nullary),
  returnType: () => D.Utf8,
  invoke: () => Scalar.utf8(`Apache DataFusion 56.0.0, ${ARCH[process.arch] ?? process.arch} on ${OS[process.platform] ?? process.platform}`),
  doc: doc(OTHER, 'Returns the version of DataFusion.', 'version()'),
};
/** Functions that only a file scan can answer. A plan replaces the call with a column of the scan. */
function fromScan(name: string, t: DataType, d: FunctionDoc): ScalarFunction {
  return { name, doc: d, signature: signature(sig.nullary, 'volatile'), returnType: () => t, placement: () => 'leaf', invoke: () => { throw execErr(`${name}() is source dependent and cannot be evaluated directly`); } };
}

export const coreFunctions: readonly ScalarFunction[] = [
  nullif,
  castByName('arrow_cast', false, doc(OTHER, 'Casts a value to a specific Arrow data type.', 'arrow_cast(expression, datatype)', "arrow_cast(-5, 'Int8')")),
  arrowField,
  castByName('arrow_try_cast', true, doc(OTHER, 'Casts a value to a specific Arrow data type, returning NULL if the cast fails.', 'arrow_try_cast(expression, datatype)', "arrow_try_cast('abc', 'Int64')")),
  castLike('cast_to_type', false, doc(OTHER, 'Casts the first argument to the data type of the second argument. Only the type of the second argument is used; its value is ignored.', 'cast_to_type(expression, reference)', "cast_to_type('42', NULL::INTEGER)")),
  castLike('try_cast_to_type', true, doc(OTHER, 'Casts the first argument to the data type of the second argument, returning NULL if the cast fails. Only the type of the second argument is used; its value is ignored.', 'try_cast_to_type(expression, reference)', "try_cast_to_type('abc', NULL::INTEGER)")),
  arrowMetadata, withMetadata, nvl, nvl2, arrowTypeof, namedStruct, getField, coalesce,
  extreme('greatest', doc(CONDITIONAL, 'Returns the greatest value in a list of expressions. Returns _null_ if all expressions are _null_.', 'greatest(expression1[, ..., expression_n])', 'greatest(4, 7, 5)')),
  extreme('least', doc(CONDITIONAL, 'Returns the smallest value in a list of expressions. Returns _null_ if all expressions are _null_.', 'least(expression1[, ..., expression_n])', 'least(4, 7, 5)')),
  unionExtract, unionTag, version,
  fromScan('input_file_name', D.Utf8, doc(OTHER, `Returns the path of the input file that produced the current row.

Note: file paths/URIs may be sensitive metadata depending on your environment.

Use this function in a file scan. It requires the scanner to supply the file path.
Direct evaluation outside the scan reports an error.
`, 'input_file_name()')),
  struct,
  fromScan('file_row_index', D.Int64, doc(OTHER, `Returns the zero-based row offset within the source file
that produced the current row.

The value is scoped to one file, so rows from different files in the same scan
can have the same row index. Use this function in a file scan. It requires
the scanner to supply the row offset. Direct evaluation outside the scan reports an error.
`, 'file_row_index()')),
];
