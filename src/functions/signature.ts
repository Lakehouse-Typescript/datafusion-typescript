import {
  DataType as D, type DataType, Field, typeEquals, typeToString, isBinary, isDecimal, isFloat, isInteger, isList, isNull, isNumeric, isString, debugStr, unitShort,
} from '../arrow/datatype.ts';
import { binaryNumericCoercion, canCast, comparisonCoercion, stringCoercion, typeUnionResolution } from '../arrow/coercion.ts';
import { planErr, execErr, internalErr, DataFusionError } from '../util/errors.ts';

/** A family of types that one parameter accepts, such as "any integer" or "any string encoding". */
export type TypeClass = 'Any' | 'Timestamp' | 'Time' | 'Interval' | 'Duration' | 'Integer' | 'Float' | 'Decimal' | 'Numeric' | 'Binary' | Native;

/** A logical type, whatever its physical encoding. */
export interface Native { readonly native: string; /** The physical type to use for an argument of type `origin`. */ readonly castFor: (origin: DataType) => DataType }

const fixed = (native: string, t: DataType): Native => ({ native, castFor: () => t });
/** Logical types for use in signatures. */
export const native = Object.freeze({
  Null: fixed('Null', D.Null), Boolean: fixed('Boolean', D.Boolean),
  Int8: fixed('Int8', D.Int8), Int16: fixed('Int16', D.Int16), Int32: fixed('Int32', D.Int32), Int64: fixed('Int64', D.Int64),
  UInt8: fixed('UInt8', D.UInt8), UInt16: fixed('UInt16', D.UInt16), UInt32: fixed('UInt32', D.UInt32), UInt64: fixed('UInt64', D.UInt64),
  Float16: fixed('Float16', D.Float16), Float32: fixed('Float32', D.Float32), Float64: fixed('Float64', D.Float64),
  Date: { native: 'Date', castFor: (o) => (o.kind === 'Date64' ? o : D.Date32) } as Native,
  String: {
    native: 'String',
    castFor: (o) => (isString(o) ? o : o.kind === 'LargeBinary' ? D.LargeUtf8 : canCast(o, D.Utf8View) ? D.Utf8View : D.Utf8),
  } as Native,
  Binary: {
    native: 'Binary',
    castFor: (o) => (o.kind === 'Binary' || o.kind === 'LargeBinary' || o.kind === 'BinaryView' ? o : o.kind === 'LargeUtf8' ? D.LargeBinary : canCast(o, D.BinaryView) ? D.BinaryView : canCast(o, D.LargeBinary) ? D.LargeBinary : D.Binary),
  } as Native,
  Timestamp: (unit: Parameters<typeof D.Timestamp>[0], tz: string | null = null): Native => fixed(nativeName(D.Timestamp(unit, tz)), D.Timestamp(unit, tz)),
  Duration: (unit: Parameters<typeof D.Timestamp>[0]): Native => fixed(nativeName(D.Duration(unit)), D.Duration(unit)),
  Interval: (unit: Parameters<typeof D.Interval>[0]): Native => fixed(nativeName(D.Interval(unit)), D.Interval(unit)),
  Decimal: (p: number, s: number): Native => fixed(`Decimal(${p}, ${s})`, p <= 9 ? D.Decimal32(p, s) : p <= 18 ? D.Decimal64(p, s) : p <= 38 ? D.Decimal128(p, s) : D.Decimal256(p, s)),
});

/** The logical name of a type: `Utf8View` is `String`, `Date64` is `Date`. */
export function nativeName(t: DataType): string {
  switch (t.kind) {
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return 'String';
    case 'Binary': case 'LargeBinary': case 'BinaryView': return 'Binary';
    case 'FixedSizeBinary': return `FixedSizeBinary(${t.size})`;
    case 'Date32': case 'Date64': return 'Date';
    case 'Timestamp': return t.tz === null ? `Timestamp(${unitShort(t.unit)})` : `Timestamp(${unitShort(t.unit)}, ${debugStr(t.tz)})`;
    case 'Time32': case 'Time64': return `Time(${unitShort(t.unit)})`;
    case 'Duration': return `Duration(${unitShort(t.unit)})`;
    case 'Interval': return `Interval(${t.unit})`;
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': return `Decimal(${t.precision}, ${t.scale})`;
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': return `List(${fieldName(t.item)})`;
    case 'FixedSizeList': return `FixedSizeList(${t.size} x ${fieldName(t.item)})`;
    case 'Struct': return `Struct(${t.fields.map(logicalField).join(', ')})`;
    case 'Union': return `Union(${t.fields.map(([id, f]) => `${id}: (${logicalField(f)})`).join(', ')})`;
    case 'Map': return `Map(${fieldName(t.entries)})`;
    case 'Dictionary': return nativeName(t.value);
    case 'RunEndEncoded': return nativeName(t.values.type);
    default: return t.kind;
  }
}
const fieldName = (f: Field): string => (f.nullable ? '' : 'non-null ') + nativeName(f.type);
const logicalField = (f: Field): string => `${debugStr(f.name)}: ${fieldName(f)}`;

export interface Coercion { readonly to: TypeClass; readonly from: readonly TypeClass[]; readonly castTo: Native | null; readonly keepDictionary: boolean }
/** A parameter that must already belong to `to`. */
export const exactly = (to: TypeClass, keepDictionary = false): Coercion => ({ to, from: [], castTo: null, keepDictionary });
/** A parameter that accepts `to`, and also `from` types, which are cast to `castTo`. */
export const implicitly = (to: TypeClass, from: readonly TypeClass[], castTo: Native, keepDictionary = false): Coercion => ({ to, from, castTo, keepDictionary });

export type ArrayArg = 'element' | 'index' | 'array' | 'string';
/** Which arguments a function takes, and how others are converted. */
export type TypeSignature =
  | { readonly kind: 'variadic'; readonly types: readonly DataType[] }
  | { readonly kind: 'userDefined' }
  | { readonly kind: 'variadicAny' }
  | { readonly kind: 'uniform'; readonly count: number; readonly types: readonly DataType[] }
  | { readonly kind: 'exact'; readonly types: readonly DataType[] }
  | { readonly kind: 'coercible'; readonly params: readonly Coercion[] }
  | { readonly kind: 'comparable' | 'any' | 'numeric' | 'string'; readonly count: number }
  | { readonly kind: 'oneOf'; readonly options: readonly TypeSignature[] }
  | { readonly kind: 'array'; readonly args: readonly ArrayArg[]; readonly fixedToList: boolean }
  | { readonly kind: 'recursiveArray' | 'mapArray' | 'nullary' };

/** For equal inputs, `immutable` results stay constant across queries, `stable` results within one query, and `volatile` results may vary per call. */
export type Volatility = 'immutable' | 'stable' | 'volatile';
/** The argument types a function accepts, its volatility and optional parameter names for named calls. */
export interface Signature { readonly types: TypeSignature; readonly volatility: Volatility; /** Enables `f(name => value)` calls and better error messages. */ readonly names?: readonly string[] }

/** Builders for signatures. */
export const sig = Object.freeze({
  variadic: (...types: DataType[]): TypeSignature => ({ kind: 'variadic', types }),
  userDefined: { kind: 'userDefined' } as TypeSignature,
  variadicAny: { kind: 'variadicAny' } as TypeSignature,
  uniform: (count: number, ...types: DataType[]): TypeSignature => ({ kind: 'uniform', count, types }),
  exact: (...types: DataType[]): TypeSignature => ({ kind: 'exact', types }),
  coercible: (...params: Coercion[]): TypeSignature => ({ kind: 'coercible', params }),
  comparable: (count: number): TypeSignature => ({ kind: 'comparable', count }),
  any: (count: number): TypeSignature => ({ kind: 'any', count }),
  numeric: (count: number): TypeSignature => ({ kind: 'numeric', count }),
  string: (count: number): TypeSignature => ({ kind: 'string', count }),
  oneOf: (...options: TypeSignature[]): TypeSignature => ({ kind: 'oneOf', options }),
  /** `fixedToList` turns fixed-size lists into plain lists first. */
  array: (args: ArrayArg[], fixedToList = true): TypeSignature => ({ kind: 'array', args, fixedToList }),
  recursiveArray: { kind: 'recursiveArray', args: [] } as unknown as TypeSignature,
  mapArray: { kind: 'mapArray' } as TypeSignature,
  nullary: { kind: 'nullary' } as TypeSignature,
});
/** Builds a signature from argument types, optional volatility (default `immutable`) and optional argument names. */
export const signature = (types: TypeSignature, volatility: Volatility = 'immutable', names?: readonly string[]): Signature => (names ? { types, volatility, names } : { types, volatility });

export const TIMEZONE_WILDCARD = '+TZ';
export const FIXED_SIZE_LIST_WILDCARD = -2147483648;

const className = (c: TypeClass): string => (typeof c === 'string' ? c : c.native);
const isTime = (t: DataType): boolean => t.kind === 'Time32' || t.kind === 'Time64';
function inClass(c: TypeClass, t0: DataType): boolean {
  let t = t0;
  while (t.kind === 'Dictionary' || t.kind === 'RunEndEncoded') t = t.kind === 'Dictionary' ? t.value : t.values.type;
  if (t.kind === 'Null' || c === 'Any') return true;
  if (typeof c !== 'string') return c.native === nativeName(t);
  switch (c) {
    case 'Timestamp': return t.kind === 'Timestamp';
    case 'Time': return isTime(t);
    case 'Interval': return t.kind === 'Interval';
    case 'Duration': return t.kind === 'Duration';
    case 'Integer': return isInteger(t);
    case 'Float': return isFloat(t);
    case 'Decimal': return isDecimal(t);
    case 'Numeric': return isNumeric(t);
    case 'Binary': return isBinary(t);
  }
}

const join = (ts: readonly DataType[], d: string): string => ts.map(typeToString).join(d);
const times = (n: number, s: string): string => new Array<string>(n).fill(s).join(', ');
/** Human-readable parameter lists, one per alternative. */
export function describeSignature(s: TypeSignature, names?: readonly string[]): string[] {
  const named = (n: number, label: string): string[] => [names ? names.slice(0, n).map((x) => `${x}: ${label}`).join(', ') : times(n, label)];
  const zip = (labels: string[]): string[] => [names ? labels.slice(0, names.length).map((l, i) => `${names[i]}: ${l}`).join(', ') : labels.join(', ')];
  switch (s.kind) {
    case 'nullary': return ['NullAry()'];
    case 'variadic': return [`${join(s.types, '/')}, ..`];
    case 'variadicAny': return ['Any, .., Any'];
    case 'uniform': return named(s.count, join(s.types, '/'));
    case 'string': return names ? named(s.count, 'String') : [`String(${s.count})`];
    case 'numeric': return names ? named(s.count, 'Numeric') : [`Numeric(${s.count})`];
    case 'comparable': return names ? named(s.count, 'Comparable') : [`Comparable(${s.count})`];
    case 'any': return named(s.count, 'Any');
    case 'exact': return zip(s.types.map(typeToString));
    case 'coercible': return zip(s.params.map((p) => className(p.to)));
    case 'userDefined': return [names ? names.join(', ') : 'UserDefined'];
    case 'oneOf': return s.options.flatMap((o) => describeSignature(o, names));
    case 'array': return names ? zip([...s.args]) : [s.args.join(', ')];
    case 'recursiveArray': return [names ? `${names[0]}: recursive_array` : 'recursive_array'];
    case 'mapArray': return [names ? `${names[0]}: map_array` : 'map_array'];
  }
}
export function signatureText(s: TypeSignature): string {
  switch (s.kind) {
    case 'variadic': return `Variadic(${join(s.types, ', ')})`;
    case 'userDefined': return 'UserDefined';
    case 'variadicAny': return 'VariadicAny';
    case 'uniform': return `Uniform(${s.count}, [${join(s.types, ', ')}])`;
    case 'exact': return `Exact(${join(s.types, ', ')})`;
    case 'coercible': return `Coercible(${s.params.map((p) => className(p.to)).join(', ')})`;
    case 'comparable': return `Comparable(${s.count})`;
    case 'any': return `Any(${s.count})`;
    case 'numeric': return `Numeric(${s.count})`;
    case 'string': return `String(${s.count})`;
    case 'oneOf': return `OneOf(${s.options.map(signatureText).join(', ')})`;
    case 'array': return `ArraySignature(${s.args.join(', ')})`;
    case 'recursiveArray': return 'ArraySignature(recursive_array)';
    case 'mapArray': return 'ArraySignature(map_array)';
    case 'nullary': return 'Nullary';
  }
}

export interface Callable {
  readonly name: string;
  readonly signature: Signature;
  /** Functions of the program name one type for each argument, but take what can be turned into it without a loss, or else with an error. */
  readonly lenient?: boolean;
  coerceTypes?(types: readonly DataType[]): DataType[];
}
/** The type an argument of a function of the program turns into, or null if it does not fit. */
function fittedFrom(into: DataType, from: DataType): DataType | null {
  // The function gets a point in time, whatever the zone.
  if (into.kind === 'Timestamp' && from.kind === 'Timestamp') return D.Timestamp(into.unit, from.tz);
  if (isInteger(from) ? isNumeric(into) : (isFloat(into) && isNumeric(from)) || (isDecimal(into) && isDecimal(from))) return into;
  if (isString(from) && ['Timestamp', 'Date32', 'Date64', 'Time32', 'Time64'].includes(into.kind)) return into;
  return coercedFrom(into, from);
}

const zeroArgs = (s: TypeSignature): boolean => (s.kind === 'exact' ? s.types.length === 0 : s.kind === 'nullary' ? true : s.kind === 'oneOf' ? s.options.some(zeroArgs) : false);
const wellSupported = (s: TypeSignature): boolean => (s.kind === 'oneOf' ? s.options.every(wellSupported) : ['userDefined', 'numeric', 'string', 'coercible', 'any', 'nullary', 'comparable'].includes(s.kind));
const same = (a: readonly DataType[], b: readonly DataType[]): boolean => a.length === b.length && a.every((t, i) => typeEquals(t, b[i]!));

/** The last answers for each function: planning asks for the same call many times. */
const answers = new WeakMap<Callable, { readonly from: readonly DataType[]; readonly to: DataType[] }[]>();
/** The argument types a call will really use, or an error in DataFusion's wording. */
export function coerceArguments(f: Callable, types: readonly DataType[]): DataType[] {
  if (f.coerceTypes !== undefined) return coerce(f, types);
  let known = answers.get(f);
  if (known === undefined) answers.set(f, (known = []));
  const hit = known.find((x) => same(x.from, types));
  if (hit !== undefined) return [...hit.to];
  const to = coerce(f, types);
  if (known.unshift({ from: [...types], to }) > 8) known.pop();
  return [...to];
}
function coerce(f: Callable, types: readonly DataType[]): DataType[] {
  const s = f.signature.types;
  if (types.length === 0 && s.kind !== 'userDefined') {
    if (zeroArgs(s)) return [];
    throw planErr(s.kind === 'any' && s.count === 0 ? `'${f.name}' does not support zero arguments. Use TypeSignature::Nullary for zero arguments` : `'${f.name}' does not support zero arguments`);
  }
  const valid = validTypes(f, s, types);
  if (valid.some((v) => same(v, types))) return [...types];
  if (valid.length > 0 && wellSupported(s)) {
    const v = valid[0]!;
    if (v.length === types.length && v.every((t, i) => typeEquals(t, types[i]!) || canCast(types[i]!, t))) return v;
  } else {
    for (const v of valid) {
      if (v.length !== types.length) continue;
      const out: DataType[] = [];
      for (let i = 0; i < v.length; i++) { const c = typeEquals(v[i]!, types[i]!) ? types[i]! : (f.lenient === true ? fittedFrom : coercedFrom)(v[i]!, types[i]!); if (c === null) break; out.push(c); }
      if (out.length === v.length) return out;
    }
  }
  throw planErr(`Failed to coerce arguments to satisfy a call to '${f.name}' function: coercion from ${join(types, ', ')} to the signature ${signatureText(s)} failed`);
}
/** Like `coerceArguments`, with the list of candidate signatures added to a failure. */
export function verifyArguments(f: Callable, fields: readonly Field[]): Field[] {
  let types: DataType[];
  try { types = coerceArguments(f, fields.map((x) => x.type)); } catch (e) {
    if (!(e instanceof DataFusionError)) throw e;
    throw planErr(`${e.code === 'PLAN' ? e.detail : e.message}. ${signatureError(f, fields.map((x) => x.type))}`);
  }
  return fields.map((x, i) => x.withType(types[i]!));
}
export function signatureError(f: Callable, types: readonly DataType[]): string {
  return `No function matches the given name and argument types '${f.name}(${join(types, ', ')})'. You might need to add explicit type casts.\n\tCandidate functions:\n${describeSignature(f.signature.types, f.signature.names).map((a) => `\t${f.name}(${a})`).join('\n')}`;
}

function validTypes(f: Callable, s: TypeSignature, types: readonly DataType[]): DataType[][] {
  const name = f.name;
  const need = (n: number): void => { if (types.length !== n) throw planErr(`Function '${name}' expects ${n} arguments but received ${types.length}`); };
  switch (s.kind) {
    case 'userDefined':
      if (!f.coerceTypes) throw internalErr(`Function '${name}' has a user-defined signature but does not define coerceTypes`);
      try { return [f.coerceTypes(types)]; } catch (e) {
        if (!(e instanceof DataFusionError)) throw e;
        throw execErr(`Function '${name}' user-defined coercion failed with: ${e.message}`);
      }
    case 'oneOf': {
      const out: DataType[][] = [], errors: string[] = [];
      for (const o of s.options) { try { out.push(...validTypes(f, o, types)); } catch (e) { if (!(e instanceof DataFusionError)) throw e; errors.push(e.message); } }
      if (out.length === 0) throw planErr(`Function '${name}' failed to match any signature, errors: ${errors.join(',')}`);
      return out;
    }
    case 'variadic': return s.types.map((t) => types.map(() => t));
    case 'string': {
      need(s.count);
      const xs = types.map((t) => {
        const n = nativeName(t);
        if (n === 'String') return t;
        if (n === 'Null') return D.Utf8;
        throw planErr(`Function '${name}' expects String but received ${n}`);
      });
      const base = (t: DataType): DataType => (t.kind === 'Dictionary' ? base(t.value) : t);
      let common = xs[0]!;
      for (const t of xs.slice(1)) {
        const c = common.kind === 'Dictionary' || t.kind === 'Dictionary' ? stringCoercion(base(common), base(t)) : stringCoercion(common, t);
        if (c === null) throw planErr(`Function '${name}' could not coerce ${typeToString(common)} and ${typeToString(t)} to a common string type`);
        common = c;
      }
      return [xs.map(() => base(common))];
    }
    case 'numeric': {
      need(s.count);
      const some = types.filter((t) => nativeName(t) !== 'Null');
      let t = some[0] ?? D.Float64;
      for (const u of some.slice(1)) {
        if (!isNumeric(u)) throw planErr(`Function '${name}' expects Numeric but received ${nativeName(u)}`);
        const c = binaryNumericCoercion(t, u);
        if (c === null) throw planErr(`For function '${name}' ${typeToString(t)} and ${typeToString(u)} are not coercible to a common numeric type`);
        t = c;
      }
      const plain = t.kind === 'Dictionary' ? t.value : t;
      if (!isNumeric(plain)) throw planErr(`Function '${name}' expects Numeric but received ${nativeName(t)}`);
      return [types.map(() => t)];
    }
    case 'comparable': {
      need(s.count);
      let t = types[0]!;
      for (const u of types.slice(1)) {
        const c = comparisonCoercion(t, u);
        if (c === null) throw planErr(`For function '${name}' ${typeToString(t)} and ${typeToString(u)} is not comparable`);
        t = c;
      }
      return [types.map(() => (isNull(t) ? D.Utf8View : t))];
    }
    case 'coercible': {
      need(s.params.length);
      return [types.map((t, i) => {
        const p = s.params[i]!;
        const inner = (x: DataType): DataType => (p.to !== 'Any' && x.kind === 'Dictionary' ? inner(x.value) : x);
        const keep = (x: DataType, c: DataType): DataType => (p.to !== 'Any' && x.kind === 'Dictionary' ? (p.keepDictionary ? D.Dictionary(x.key, keep(x.value, c)) : keep(x.value, c)) : c);
        const v = inner(t);
        if (inClass(p.to, t)) {
          if (typeof p.to !== 'string') return keep(t, p.to.castFor(v));
          return keep(t, p.to === 'Binary' && nativeName(t) === 'Null' ? D.Binary : v);
        }
        if (p.from.some((c) => inClass(c, t))) return keep(t, p.castTo!.castFor(v));
        const hint = nativeName(t) === 'Binary' ? '\n\nHint: Binary types are not automatically coerced to String. Use CAST(column AS VARCHAR) to convert Binary data to String.' : '';
        throw planErr(`Function '${name}' requires ${className(p.to)}, but received ${nativeName(t)} (DataType: ${typeToString(t)}).${hint}`);
      })];
    }
    case 'uniform':
      if (s.count === 0) throw planErr(`The function '${name}' expected at least one argument`);
      return s.types.map((t) => new Array<DataType>(s.count).fill(t));
    case 'variadicAny':
      if (types.length === 0) throw planErr(`Function '${name}' expected at least one argument but received 0`);
      return [[...types]];
    case 'exact': return [[...s.types]];
    case 'any':
      if (types.length === 0) throw planErr(`The function '${name}' expected at least one argument but received 0`);
      if (types.length !== s.count) throw planErr(`The function '${name}' expected ${s.count} arguments but received ${types.length}`);
      return [[...types]];
    case 'nullary':
      if (types.length > 0) throw planErr(`The function '${name}' expected zero argument but received ${types.length}`);
      return [[]];
    case 'recursiveArray': return types.length === 1 && isList(types[0]!) ? [[fixedToList(types[0]!)]] : [[]];
    case 'mapArray': return types.length === 1 && types[0]!.kind === 'Map' ? [[types[0]!]] : [[]];
    case 'array': return arrayTypes(name, types, s.args, s.fixedToList);
  }
}
/** Replaces fixed-size lists by plain lists at every level. */
export function fixedToList(t: DataType): DataType {
  if (!isList(t)) return t;
  const item = t.item.withType(fixedToList(t.item.type));
  return t.kind === 'FixedSizeList' ? D.List(item) : { kind: t.kind, item };
}
function arrayTypes(name: string, types: readonly DataType[], args: readonly ArrayArg[], toList: boolean): DataType[][] {
  if (types.length !== args.length) return [[]];
  let large = false, fixed = !toList;
  const sizes: number[] = [], elements: DataType[] = [];
  for (let i = 0; i < args.length; i++) {
    const t = types[i]!;
    if (args[i] === 'element') elements.push(t);
    if (args[i] !== 'array') continue;
    if (t.kind === 'Null') { elements.push(t); continue; }
    if (!isList(t)) throw planErr(`${name} does not support type ${typeToString(t)}`);
    elements.push(t.item.type);
    if (t.kind === 'FixedSizeList') sizes.push(t.size);
    else { fixed = false; if (t.kind === 'LargeList' || t.kind === 'LargeListView') large = true; }
  }
  const el = typeUnionResolution(elements);
  if (el === null) return [[]];
  let k = 0;
  return [args.map((a, i) => {
    if (a === 'index') return D.Int64;
    if (a === 'string') return D.Utf8;
    if (a === 'element') return el;
    const t = types[i]!;
    if (!isList(t)) return D.Null;
    const item = t.kind === 'ListView' || t.kind === 'LargeListView' ? new Field('item', el, t.item.nullable) : t.item.withType(el);
    return large ? D.LargeList(item) : fixed && k < sizes.length ? D.FixedSizeList(item, sizes[k++]!) : D.List(item);
  })];
}

const nd = (t: DataType): number => (isList(t) ? 1 + nd(t.item.type) : 0);
const baseType = (t: DataType): DataType => (isList(t) ? baseType(t.item.type) : t);
const INTS: Record<string, string> = {
  Int8: 'Int8', Int16: 'Int8 Int16 UInt8', Int32: 'Int8 Int16 Int32 UInt8 UInt16', Int64: 'Int8 Int16 Int32 Int64 UInt8 UInt16 UInt32',
  UInt8: 'UInt8', UInt16: 'UInt8 UInt16', UInt32: 'UInt8 UInt16 UInt32', UInt64: 'UInt8 UInt16 UInt32 UInt64', Float16: 'Int8 Int16 UInt8 UInt16 Float16',
  Float32: 'Int8 Int16 Int32 Int64 UInt8 UInt16 UInt32 UInt64 Float16 Float32',
  Float64: 'Int8 Int16 Int32 Int64 UInt8 UInt16 UInt32 UInt64 Float16 Float32 Float64 Decimal32 Decimal64 Decimal128 Decimal256',
};
/** The type `from` turns into when a signature asks for `into`, or null when it does not convert implicitly. */
export function coercedFrom(into: DataType, from: DataType): DataType | null {
  if (from.kind === 'Dictionary' && coercedFrom(into, from.value) !== null) return into;
  if (into.kind === 'Dictionary' && coercedFrom(into.value, from) !== null) return into;
  if (from.kind === 'RunEndEncoded' && coercedFrom(into, from.values.type) !== null) return into;
  if (into.kind === 'RunEndEncoded' && coercedFrom(into.values.type, from) !== null) return into;
  const ok = (b: boolean): DataType | null => (b ? into : from.kind === 'Null' && canCast(from, into) ? into : null);
  const kinds = INTS[into.kind];
  if (kinds !== undefined) return ok(from.kind === 'Null' || kinds.split(' ').includes(from.kind));
  switch (into.kind) {
    case 'Timestamp':
      if (into.tz === null) return ok(into.unit === 'Nanosecond' && (from.kind === 'Null' || (from.kind === 'Timestamp' && from.tz === null) || from.kind === 'Date32' || from.kind === 'Date64' || isString(from)));
      if (into.tz === TIMEZONE_WILDCARD) {
        if (from.kind === 'Timestamp' && from.tz !== null) return D.Timestamp(into.unit, from.tz);
        return from.kind === 'Null' || from.kind === 'Date32' || from.kind === 'Utf8' || from.kind === 'LargeUtf8' || from.kind === 'Timestamp' ? D.Timestamp(into.unit, '+00') : null;
      }
      return ok(from.kind === 'Null' || from.kind === 'Timestamp' || from.kind === 'Date32' || from.kind === 'Utf8' || from.kind === 'LargeUtf8');
    case 'Interval': return ok(from.kind === 'Null' || isString(from));
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return into;
    case 'BinaryView': return ok(from.kind === 'Binary' || from.kind === 'LargeBinary' || from.kind === 'Null');
    case 'Null': return canCast(from, into) ? into : null;
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView':
      if (into.kind === 'List' && from.kind === 'FixedSizeList') return into;
      return ok(baseType(from).kind === 'Null' || nd(from) === nd(into));
    case 'FixedSizeList': {
      if (into.size !== FIXED_SIZE_LIST_WILDCARD || from.kind !== 'FixedSizeList') return ok(false);
      const e = coercedFrom(into.item.type, from.item.type);
      return e === null ? null : D.FixedSizeList(into.item.withType(e), from.size);
    }
    default: return ok(false);
  }
}
