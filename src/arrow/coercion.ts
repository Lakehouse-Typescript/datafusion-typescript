/* Type coercion rules, ported from datafusion-expr-common (Apache-2.0). */
import {
  DataType as D, type DataType, type DecimalKind, type DecimalType, Field, type FixedSizeListType, type ListType, type MapType, type StructType, type TimeUnit,
  DECIMAL_MAX, isBinary, isDecimal, isFloat, isInteger, isList, isNumeric, isString, typeEquals, typeEquivalent, typeToString, valueType,
} from './datatype.ts';
import { planErr, execErr, notImpl } from '../util/errors.ts';

export type Operator =
  | '=' | '!=' | '<' | '<=' | '>' | '>=' | '+' | '-' | '*' | '/' | '%' | 'AND' | 'OR' | 'IS DISTINCT FROM' | 'IS NOT DISTINCT FROM'
  | '~' | '~*' | '!~' | '!~*' | '~~' | '~~*' | '!~~' | '!~~*' | '&' | '|' | 'BIT_XOR' | '>>' | '<<' | '||' | '@>' | '<@'
  | '->' | '->>' | '#>' | '#>>' | '@@' | 'DIV' | '#-' | '@?' | '?' | '?&' | '?|' | ':';

type Coerce = (l: DataType, r: DataType) => DataType | null;
export interface BinarySignature { lhs: DataType; rhs: DataType; ret: DataType }

export function isNumericOp(op: Operator): boolean { return op === '+' || op === '-' || op === '*' || op === '/' || op === '%'; }
export function isComparisonOp(op: Operator): boolean {
  return op === '=' || op === '!=' || op === '<' || op === '<=' || op === '>' || op === '>=' || op === 'IS DISTINCT FROM' || op === 'IS NOT DISTINCT FROM';
}


/** Whether arrow has a cast between two types (`can_cast_types` of arrow-cast 60). */
export function canCast(from: DataType, to: DataType): boolean {
  if (typeEquals(from, to) || from.kind === 'Null') return true;
  if (from.kind === 'Dictionary') return canCast(from.value, to.kind === 'Dictionary' ? to.value : to);
  if (from.kind === 'Union') return from.fields.some(([, f]) => canCast(f.type, to));
  if (to.kind === 'Union') return false;
  if (from.kind === 'RunEndEncoded') return canCast(from.values.type, to);
  if (to.kind === 'RunEndEncoded') return canCast(from, to.values.type);
  if (to.kind === 'Dictionary') return canCast(from, to.value);
  if (isList(from) && from.kind !== 'FixedSizeList' && (isList(to) || isString(to))) return canCast(from.item.type, isList(to) ? to.item.type : to);
  if (from.kind === 'FixedSizeList' && isList(to) && (to.kind !== 'FixedSizeList' || to.size === from.size)) return canCast(from.item.type, to.item.type);
  if (isList(to) && (to.kind !== 'FixedSizeList' || to.size === 1)) return canCast(from, to.item.type);
  if (from.kind === 'FixedSizeList' && from.size === 1) return canCast(from.item.type, to);
  if (from.kind === 'Map' && to.kind === 'Map') {
    const a = from.entries.type, b = to.entries.type;
    return from.sorted === to.sorted && a.kind === 'Struct' && b.kind === 'Struct' && a.fields.length > 1 && b.fields.length > 1 && canCast(a.fields[0]!.type, b.fields[0]!.type) && canCast(a.fields[1]!.type, b.fields[1]!.type);
  }
  if (from.kind === 'Struct' && to.kind === 'Struct') {
    const a = from.fields, b = to.fields;
    if (a.length !== b.length) return false;
    return b.every((f) => { const g = a.find((x) => x.name === f.name); return g !== undefined && canCast(g.type, f.type); }) || (!a.every((f, i) => f.name === b[i]!.name) && a.every((f, i) => canCast(f.type, b[i]!.type)));
  }
  if (isNested(from) || isNested(to)) return false;
  const t = from.kind, u = to.kind;
  if (u === 'Boolean') return isInteger(from) || isFloat(from) || isString(from);
  if (t === 'Boolean') return isInteger(to) || isFloat(to) || isString(to);
  if (t === 'FixedSizeBinary') return isBinary(to) && u !== 'FixedSizeBinary';
  if (isBinary(from)) return isBinary(to) ? !(t === 'BinaryView' && u === 'FixedSizeBinary') : isString(to);
  if (isString(from)) return u !== 'FixedSizeBinary' && u !== 'Null';
  if (isString(to)) return true;
  if (isBinary(to)) return (u === 'Binary' || u === 'LargeBinary') && isInteger(from);
  const zoned = (x: string): boolean => x === 'Timestamp' || x === 'Duration';
  if (isNumeric(from)) {
    if (isNumeric(to) || zoned(u) || (u === 'Null' && isDecimal(from))) return true;
    if (t === 'Int32') return u === 'Date32' || u === 'Date64' || u === 'Time32' || (to.kind === 'Interval' && to.unit === 'YearMonth');
    return t === 'Int64' && (u === 'Date32' || u === 'Date64' || u === 'Time64');
  }
  if (isNumeric(to)) return zoned(t) || (u === 'Int64' && t !== 'Interval') || (u === 'Int32' && (t === 'Date32' || t === 'Date64' || t === 'Time32'));
  if (from.kind === 'Interval') return from.unit === 'MonthDayNano' ? u === 'Duration' : to.kind === 'Interval' && to.unit === 'MonthDayNano';
  if (to.kind === 'Interval') return t === 'Duration' && to.unit === 'MonthDayNano';
  if (t === 'Duration' || u === 'Duration') return t === u;
  if (t === 'Time32' || t === 'Time64') return u === 'Time32' || u === 'Time64';
  if (t === 'Date32' || t === 'Date64') return u === 'Date32' || u === 'Date64' || u === 'Timestamp';
  return t === 'Timestamp' && (u === 'Timestamp' || u === 'Date32' || u === 'Date64' || u === 'Time32' || u === 'Time64');
}
/** Whether a cast has struct fields to match by name, which DataFusion does itself instead of leaving it to arrow. */
export function castsStructs(from: DataType, to: DataType): boolean {
  if (from.kind === 'Struct') return to.kind === 'Struct';
  if (from.kind === 'Map') {
    const a = from.entries.type, b = to.kind === 'Map' ? to.entries.type : null;
    return a.kind === 'Struct' && b?.kind === 'Struct' && a.fields.length === 2 && b.fields.length === 2 && a.fields.some((f, i) => castsStructs(f.type, b.fields[i]!.type));
  }
  if (from.kind === 'Dictionary') return to.kind === 'Dictionary' && castsStructs(from.value, to.value);
  return isList(from) && isList(to) && from.kind === to.kind && (from.kind !== 'FixedSizeList' || from.size === (to as FixedSizeListType).size) && castsStructs(from.item.type, to.item.type);
}
/** Why the fields of two types cannot be matched for a cast, or null when they can. */
export function nestedCastProblem(name: string, from: DataType, to: DataType): string | null {
  const field = (a: Field, b: Field): string | null => {
    if (a.type.kind === 'Null') return b.nullable ? null : `Cannot cast NULL struct field '${a.name}' to non-nullable field '${b.name}'`;
    if (a.nullable && !b.nullable) return `Cannot cast nullable struct field '${b.name}' to non-nullable field`;
    return nestedCastProblem(b.name, a.type, b.type);
  };
  if (from.kind === 'Struct' && to.kind === 'Struct') {
    if (from.fields.length > 0 && !to.fields.some((f) => from.fields.some((g) => g.name === f.name))) return `Cannot cast struct with ${from.fields.length} fields to ${to.fields.length} fields because there is no field name overlap`;
    for (const f of to.fields) {
      const g = from.fields.find((x) => x.name === f.name);
      const p = g !== undefined ? field(g, f) : f.nullable ? null : `Cannot cast struct: target field '${f.name}' is non-nullable but missing from source. Cannot fill with NULL.`;
      if (p !== null) return p;
    }
    return null;
  }
  if (isList(from) && isList(to) && from.kind === to.kind && (from.kind !== 'FixedSizeList' || from.size === (to as FixedSizeListType).size)) return field(from.item, to.item);
  if (from.kind === 'Map' && to.kind === 'Map' && castsStructs(from, to)) {
    if (from.sorted !== to.sorted) return `Cannot change Map sorted flag for field '${name}' during schema adaptation`;
    const a = (from.entries.type as StructType).fields, b = (to.entries.type as StructType).fields;
    return field(a[0]!, b[0]!) ?? field(a[1]!, b[1]!);
  }
  if (from.kind === 'Dictionary' && to.kind === 'Dictionary') return canCast(from.key, to.key) ? nestedCastProblem(name, from.value, to.value) : `Cannot cast dictionary key type ${typeToString(from.key)} to ${typeToString(to.key)} for field '${name}'`;
  return canCast(from, to) ? null : `Cannot cast struct field '${name}' from type ${typeToString(from)} to type ${typeToString(to)}`;
}
const isNested = (t: DataType): boolean => isList(t) || t.kind === 'Struct' || t.kind === 'Map';

function mkDecimal(kind: DecimalKind, p: number, s: number): DecimalType { return { kind, precision: Math.min(DECIMAL_MAX[kind], p), scale: Math.min(DECIMAL_MAX[kind], s) }; }
function requiredPrecision(a: DecimalType, b: DecimalType): number {
  return Math.max(0, Math.max(a.precision - a.scale, b.precision - b.scale) + Math.max(a.scale, b.scale));
}
const WIDTH: Record<DecimalKind, number> = { Decimal32: 0, Decimal64: 1, Decimal128: 2, Decimal256: 3 };
function widerDecimal(a: DecimalType, b: DecimalType): DecimalType | null {
  const s = Math.max(a.scale, b.scale), p = requiredPrecision(a, b);
  if (a.kind === b.kind) return mkDecimal(a.kind, p, s);
  const kind = WIDTH[a.kind] > WIDTH[b.kind] ? a.kind : b.kind;
  return p <= DECIMAL_MAX[kind] ? { kind, precision: p, scale: s } : null;
}
export function numericToDecimal(t: DataType, kind: DecimalKind): DecimalType | null {
  const w = WIDTH[kind];
  switch (t.kind) {
    case 'Int8': case 'UInt8': return { kind, precision: 3, scale: 0 };
    case 'Int16': case 'UInt16': return { kind, precision: 5, scale: 0 };
    case 'Int32': case 'UInt32': return w >= 1 ? { kind, precision: 10, scale: 0 } : null;
    case 'Int64': case 'UInt64': return w >= 2 ? { kind, precision: 20, scale: 0 } : null;
    case 'Float16': return { kind, precision: 6, scale: 3 };
    case 'Float32': return w >= 1 ? { kind, precision: 14, scale: 7 } : null;
    case 'Float64': return w >= 2 ? { kind, precision: 30, scale: 15 } : null;
    default: return null;
  }
}
export const decimalCoercion: Coerce = (l, r) => {
  if (isDecimal(l) && isDecimal(r)) return widerDecimal(l, r);
  if (isDecimal(l)) { const o = numericToDecimal(r, l.kind); return o && widerDecimal(l, o); }
  if (isDecimal(r)) { const o = numericToDecimal(l, r.kind); return o && widerDecimal(r, o); }
  return null;
};
function numericalCoercion(l: DataType, r: DataType): DataType | null {
  const a = l.kind, b = r.kind;
  const either = (k: string) => a === k || b === k;
  const small = (k: string, ks: string[]) => (a === k && ks.includes(b)) || (b === k && ks.includes(a));
  if (either('Float64')) return D.Float64;
  if (either('Float32')) return D.Float32;
  if (either('Float16')) return D.Float16;
  if (!isInteger(l) && !isInteger(r)) return null;
  if (small('UInt64', ['Int64', 'Int32', 'Int16', 'Int8'])) return D.Decimal128(20, 0);
  if (either('UInt64')) return D.UInt64;
  if (either('Int64') || small('UInt32', ['Int32', 'Int16', 'Int8'])) return D.Int64;
  if (either('UInt32')) return D.UInt32;
  if (either('Int32') || small('UInt16', ['Int16', 'Int8'])) return D.Int32;
  if (either('UInt16')) return D.UInt16;
  if (either('Int16') || small('Int8', ['UInt8'])) return D.Int16;
  if (either('Int8')) return D.Int8;
  return either('UInt8') ? D.UInt8 : null;
}
export const binaryNumericCoercion: Coerce = (l, r) => {
  if (!isNumeric(l) || !isNumeric(r)) return null;
  if (typeEquals(l, r)) return l;
  return decimalCoercion(l, r) ?? numericalCoercion(l, r);
};

const unitRank: Record<TimeUnit, number> = { Second: 0, Millisecond: 1, Microsecond: 2, Nanosecond: 3 };
const widerUnit = (a: TimeUnit, b: TimeUnit): TimeUnit => (unitRank[a] >= unitRank[b] ? a : b);
const isTime = (t: DataType): boolean => t.kind === 'Time32' || t.kind === 'Time64';
const isDate = (t: DataType): boolean => t.kind === 'Date32' || t.kind === 'Date64';
const TS_NS = D.Timestamp('Nanosecond'), MDN = D.Interval('MonthDayNano'), DUR_NS = D.Duration('Nanosecond');

const temporalCoercion: Coerce = (l, r) => {
  const iv = (t: DataType) => t.kind === 'Interval' || t.kind === 'Duration';
  if (iv(l) && iv(r)) return MDN;
  if (l.kind === 'Date32' && isInteger(r)) return l;
  if (r.kind === 'Date32' && isInteger(l)) return r;
  if (l.kind === 'Date64' && isInteger(r)) return l;
  if (r.kind === 'Date64' && isInteger(l)) return r;
  if (isDate(l) && isDate(r)) return D.Date64;
  if ((isDate(l) && isTime(r)) || (isTime(l) && isDate(r))) return TS_NS;
  if ((isDate(l) && r.kind === 'Timestamp') || (l.kind === 'Timestamp' && isDate(r))) return TS_NS;
  return null;
};
const temporalNonstrict: Coerce = (l, r) => (l.kind === 'Timestamp' && r.kind === 'Timestamp' ? D.Timestamp(widerUnit(l.unit, r.unit), l.tz ?? r.tz) : temporalCoercion(l, r));
const temporalStrict: Coerce = (l, r) => {
  if (l.kind === 'Timestamp' && r.kind === 'Timestamp') {
    if (l.tz !== null && r.tz !== null && l.tz !== r.tz && !((l.tz === 'UTC' && r.tz === '+00:00') || (l.tz === '+00:00' && r.tz === 'UTC'))) return null;
    return D.Timestamp(widerUnit(l.unit, r.unit), l.tz ?? r.tz);
  }
  return temporalCoercion(l, r);
};
export const stringCoercion: Coerce = (l, r) => {
  if (!isString(l) || !isString(r)) return null;
  if (l.kind === 'Utf8View' || r.kind === 'Utf8View') return D.Utf8View;
  return l.kind === 'LargeUtf8' || r.kind === 'LargeUtf8' ? D.LargeUtf8 : D.Utf8;
};
const nullCoercion: Coerce = (l, r) => (l.kind === 'Null' ? r : r.kind === 'Null' ? l : null);
const binaryCoercion: Coerce = (l, r) => {
  const a = l.kind, b = r.kind;
  const strs = ['Utf8', 'LargeUtf8', 'Utf8View'];
  if (a === b && a !== 'FixedSizeBinary') return isBinary(l) ? l : null;
  const has = (k: string, os: string[]) => (a === k && os.includes(b)) || (b === k && os.includes(a));
  if (has('BinaryView', ['Binary', 'LargeBinary', ...strs])) return D.BinaryView;
  if (has('LargeBinary', ['Binary', ...strs])) return D.LargeBinary;
  if (has('Binary', ['Utf8View', 'LargeUtf8'])) return D.LargeBinary;
  if (has('Binary', ['Utf8', 'FixedSizeBinary'])) return D.Binary;
  if (has('BinaryView', ['FixedSizeBinary'])) return D.BinaryView;
  return null;
};
export const binaryToString: Coerce = (l, r) => {
  const [b, s] = isBinary(l) && isString(r) ? [l, r] : isString(l) && isBinary(r) ? [r, l] : [null, null];
  if (!b || !s || s.kind === 'Utf8View' || b.kind === 'FixedSizeBinary') return null;
  if (s.kind === 'LargeUtf8') return D.LargeUtf8;
  return b.kind === 'Binary' ? D.Utf8 : b.kind === 'LargeBinary' ? D.LargeUtf8 : D.Utf8View;
};
const dictionaryCoercion = (l: DataType, r: DataType, preserve: boolean, f: Coerce): DataType | null => {
  const ld = l.kind === 'Dictionary', rd = r.kind === 'Dictionary';
  if (ld && rd) return f(l.value, r.value);
  if (ld) return preserve && typeEquals(l.value, r) ? l : f(l.value, r);
  if (rd) return preserve && typeEquals(r.value, l) ? r : f(l, r.value);
  return null;
};
const reeCoercion = (l: DataType, r: DataType, preserve: boolean, f: Coerce): DataType | null => {
  const ld = l.kind === 'RunEndEncoded', rd = r.kind === 'RunEndEncoded';
  if (ld && rd) return f(l.values.type, r.values.type);
  if (ld) return preserve && typeEquals(l.values.type, r) ? l : f(l.values.type, r);
  if (rd) return preserve && typeEquals(r.values.type, l) ? r : f(l, r.values.type);
  return null;
};
const listCoercion = (l: DataType, r: DataType, f: Coerce): DataType | null => {
  if (!isList(l) || !isList(r) || l.kind.endsWith('View') || r.kind.endsWith('View')) return null;
  const t = f(l.item.type, r.item.type);
  if (!t) return null;
  const item = l.item.withType(t).withNullable(l.item.nullable || r.item.nullable);
  if (l.kind === 'FixedSizeList' && r.kind === 'FixedSizeList') return l.size === r.size ? D.FixedSizeList(item, l.size) : D.List(item);
  return l.kind === 'LargeList' || r.kind === 'LargeList' ? D.LargeList(item) : D.List(item);
};
const structCoercion = (l: DataType, r: DataType, f: Coerce): StructType | null => {
  if (l.kind !== 'Struct' || r.kind !== 'Struct' || l.fields.length !== r.fields.length) return null;
  const byName = new Map(r.fields.map((x) => [x.name, x]));
  const named = l.fields.every((x) => byName.has(x.name));
  const out: Field[] = [];
  for (let i = 0; i < l.fields.length; i++) {
    const a = l.fields[i]!, b = named ? byName.get(a.name)! : r.fields[i]!;
    const t = f(a.type, b.type);
    if (!t) return null;
    out.push(new Field(a.name, t, a.nullable || b.nullable));
  }
  return D.Struct(out);
};
const mapCoercion = (l: DataType, r: DataType, f: Coerce): MapType | null => {
  if (l.kind !== 'Map' || r.kind !== 'Map') return null;
  const kv = structCoercion(l.entries.type, r.entries.type, f);
  return kv && { kind: 'Map', entries: l.entries.withType(kv), sorted: l.sorted && r.sorted };
};
const stringNumeric: Coerce = (l, r) => (isNumeric(l) && isString(r) ? l : isString(l) && isNumeric(r) ? r : null);
const stringNumericUnion: Coerce = (l, r) => (isString(l) && isNumeric(r) ? l : isNumeric(l) && isString(r) ? r : null);
const stringTemporal: Coerce = (l, r) => {
  const t = isString(l) ? r : isString(r) ? l : null;
  if (!t) return null;
  return isDate(t) || isTime(t) ? t : t.kind === 'Timestamp' ? D.Timestamp('Nanosecond', t.tz) : null;
};
const unionCoercion: Coerce = (l, r) => {
  if (l.kind === 'Union') return l.fields.some(([, f]) => canCast(f.type, r)) ? r : null;
  if (r.kind === 'Union') return r.fields.some(([, f]) => canCast(f.type, l)) ? l : null;
  return null;
};

function comparisonInner(l: DataType, r: DataType, f: Coerce): DataType | null {
  if (typeEquivalent(l, r)) return l;
  return binaryNumericCoercion(l, r) ?? dictionaryCoercion(l, r, true, f) ?? reeCoercion(l, r, true, f) ?? temporalNonstrict(l, r) ?? stringCoercion(l, r)
    ?? listCoercion(l, r, f) ?? nullCoercion(l, r) ?? stringNumeric(l, r) ?? stringTemporal(l, r) ?? binaryCoercion(l, r) ?? structCoercion(l, r, f) ?? mapCoercion(l, r, f) ?? unionCoercion(l, r);
}
/** The type two values are compared in. */
export function comparisonCoercion(l: DataType, r: DataType, sessionTz: string | null = null): DataType | null {
  const ts = timestampSession(l, r, sessionTz);
  return ts ?? comparisonInner(l, r, (a, b) => comparisonCoercion(a, b, sessionTz));
}
function timestampSession(l: DataType, r: DataType, tz: string | null): DataType | null {
  if (tz === null || l.kind !== 'Timestamp' || r.kind !== 'Timestamp' || (l.tz === null) === (r.tz === null)) return null;
  return D.Timestamp(widerUnit(l.unit, r.unit), tz);
}
/** The type that UNION, CASE and similar constructs give two branches. */
export const typeUnionCoercion: Coerce = (l, r) => {
  if (typeEquivalent(l, r)) return l;
  const f = typeUnionCoercion;
  return binaryNumericCoercion(l, r) ?? dictionaryCoercion(l, r, true, f) ?? reeCoercion(l, r, true, f) ?? temporalNonstrict(l, r) ?? stringCoercion(l, r)
    ?? listCoercion(l, r, f) ?? nullCoercion(l, r) ?? stringNumericUnion(l, r) ?? stringTemporal(l, r) ?? binaryCoercion(l, r) ?? structCoercion(l, r, f) ?? mapCoercion(l, r, f);
};

function category(t: DataType): string {
  const v = valueType(t);
  if (isNumeric(v)) return 'numeric';
  if (v.kind === 'Boolean') return 'boolean';
  if (isList(v) && !v.kind.endsWith('View')) return 'array';
  if (isString(v) || v.kind === 'Null') return 'unknown';
  if (isDate(v) || isTime(v) || v.kind === 'Timestamp' || v.kind === 'Interval' || v.kind === 'Duration') return 'datetime';
  if (v.kind === 'Map' || v.kind === 'Struct' || v.kind === 'Union') return 'composite';
  return 'unsupported';
}
const unionResolution2: Coerce = (l, r) => {
  if (typeEquals(l, r)) return l;
  const f = unionResolution2;
  if (l.kind === 'Dictionary' && r.kind === 'Dictionary') { const k = f(l.key, r.key), v = f(l.value, r.value); return k && v ? D.Dictionary(k, v) : null; }
  if (l.kind === 'Dictionary' || r.kind === 'Dictionary') {
    const [d, o] = l.kind === 'Dictionary' ? [l, r] : [r as typeof l & { kind: 'Dictionary' }, l];
    const v = f((d as { value: DataType }).value, o);
    return v === null ? null : v.kind === 'Utf8View' ? v : D.Dictionary((d as { key: DataType }).key, v);
  }
  if (l.kind === 'RunEndEncoded' && r.kind === 'RunEndEncoded') {
    const k = f(l.runEnds.type, r.runEnds.type), v = f(l.values.type, r.values.type);
    return k && v ? { kind: 'RunEndEncoded', runEnds: l.runEnds.withType(k), values: l.values.withType(v) } : null;
  }
  if (l.kind === 'RunEndEncoded') { const v = f(l.values.type, r); return v && { ...l, values: l.values.withType(v) }; }
  if (r.kind === 'RunEndEncoded') { const v = f(r.values.type, l); return v && { ...r, values: r.values.withType(v) }; }
  if (l.kind === 'Struct' && r.kind === 'Struct') {
    if (l.fields.length !== r.fields.length) return null;
    const out: Field[] = [];
    for (let i = 0; i < l.fields.length; i++) {
      const a = l.fields[i]!, b = r.fields.find((x) => x.name === a.name);
      const t = b && f(a.type, b.type);
      if (!t) return null;
      out.push(new Field(a.name, t, a.nullable || r.fields[i]!.nullable));
    }
    return D.Struct(out);
  }
  return binaryNumericCoercion(l, r) ?? listCoercion(l, r, f) ?? mapCoercion(l, r, f) ?? temporalNonstrict(l, r) ?? stringCoercion(l, r) ?? nullCoercion(l, r) ?? stringNumeric(l, r) ?? binaryCoercion(l, r);
};
/** One type for a set of values, e.g. the elements of `make_array`. Null when there is none. */
export function typeUnionResolution(types: readonly DataType[]): DataType | null {
  if (types.length === 0) return null;
  if (types.every((t) => typeEquals(t, types[0]!))) return types[0]!;
  const cats = new Set<string>();
  for (const t of types) { if (t.kind === 'Null') continue; const c = category(t); if (c === 'unsupported') return null; if (c !== 'unknown') cats.add(c); }
  if (cats.size > 1) return null;
  let out: DataType | null = null;
  for (const t of types) {
    if (t.kind === 'Null') continue;
    if (out === null) { out = t; continue; }
    out = unionResolution2(t, out);
    if (out === null) return null;
  }
  return out ?? D.Utf8View;
}
/** Like `typeUnionResolution`, but structs are unified field by field and failures throw. */
export function tryTypeUnionResolution(types: readonly DataType[]): DataType[] {
  const attempt = (): DataType[] | string => {
    let keys: string | null = null;
    for (const t of types) {
      if (t.kind !== 'Struct') return `Expect to get struct but got ${typeToString(t)}`;
      const k = t.fields.map((f) => f.name).join(',');
      if (keys !== null && keys !== k) return `Expect same keys for struct type but got mismatched pair ${keys} and ${k}`;
      keys = k;
    }
    const first = types[0] as StructType;
    const ts = first.fields.map((f) => f.type);
    for (const t of types.slice(1) as StructType[]) for (let i = 0; i < ts.length; i++) {
      const c = unionResolution2(ts[i]!, t.fields[i]!.type);
      if (!c) return `Fail to find the coerced type for ${typeToString(ts[i]!)} and ${typeToString(t.fields[i]!.type)}`;
      ts[i] = c;
    }
    return (types as StructType[]).map((t) => D.Struct(t.fields.map((f, i) => f.withType(ts[i]!))));
  };
  const s = types.length ? attempt() : 'no types';
  if (typeof s !== 'string') return s;
  const t = typeUnionResolution(types);
  if (t) return types.map(() => t);
  throw execErr(`Fail to find the coerced type, errors: Execution error: ${s}`);
}

const regexNull: Coerce = (l, r) => (l.kind === 'Null' && r.kind === 'Null' ? D.Utf8 : l.kind === 'Null' && isString(r) ? r : r.kind === 'Null' && isString(l) ? l : null);
export const likeCoercion: Coerce = (l, r) => stringCoercion(l, r) ?? binaryToString(l, r) ?? dictionaryCoercion(l, r, false, likeCoercion) ?? reeCoercion(l, r, false, likeCoercion) ?? regexNull(l, r) ?? nullCoercion(l, r);
export const regexCoercion: Coerce = (l, r) => stringCoercion(l, r) ?? dictionaryCoercion(l, r, false, regexCoercion) ?? reeCoercion(l, r, false, regexCoercion) ?? regexNull(l, r);

function bothNumericOrNull(l: DataType, r: DataType): boolean {
  if (r.kind === 'Null') return isNumeric(l);
  if (l.kind === 'Null') return isNumeric(r);
  return isNumeric(valueType(l)) && isNumeric(valueType(r));
}
function bitwiseCoercion(l: DataType, r: DataType): DataType | null {
  if (!bothNumericOrNull(l, r)) return null;
  if (typeEquals(l, r) && isInteger(valueType(l))) return l;
  const a = l.kind, b = r.kind;
  const either = (k: string) => a === k || b === k;
  const pair = (k: string, ks: string[]) => (a === k && ks.includes(b)) || (b === k && ks.includes(a));
  if (either('UInt64')) return D.UInt64;
  if (either('Int64') || pair('UInt32', ['Int8', 'Int16', 'Int32'])) return D.Int64;
  if (either('Int32') || pair('UInt16', ['Int16', 'Int8'])) return D.Int32;
  if (either('UInt32')) return D.UInt32;
  if (either('Int16') || pair('Int8', ['UInt8'])) return D.Int16;
  if (either('UInt16')) return D.UInt16;
  return either('Int8') ? D.Int8 : either('UInt8') ? D.UInt8 : null;
}
function stringConcat(l: DataType, r: DataType): BinarySignature | null {
  const uni = (t: DataType | null): BinarySignature | null => t && { lhs: t, rhs: t, ret: t };
  const s = stringCoercion(l, r);
  if (s) return uni(s);
  if (l.kind === 'FixedSizeBinary' && r.kind === 'FixedSizeBinary') return { lhs: l, rhs: r, ret: D.FixedSizeBinary(l.size + r.size) };
  if (isBinary(l) && isBinary(r)) return uni(binaryCoercion(l.kind === 'FixedSizeBinary' ? D.Binary : l, r.kind === 'FixedSizeBinary' ? D.Binary : r));
  for (const k of ['Utf8View', 'Utf8', 'LargeUtf8'] as const) {
    if (l.kind === k) return canCast(r, l) ? uni(l) : null;
    if (r.kind === k) return canCast(l, r) ? uni(r) : null;
  }
  if (l.kind === 'Dictionary' && r.kind === 'Dictionary') return uni(stringCoercion(l.value, r.value));
  return null;
}
function temporalMath(l: DataType, r: DataType): [DataType, DataType] | null {
  if (isDate(l) && isInteger(r)) return [l, MDN];
  if (isInteger(l) && isDate(r)) return [MDN, r];
  if (isDate(l) && isTime(r)) return [TS_NS, DUR_NS];
  if (isTime(l) && isDate(r)) return [DUR_NS, TS_NS];
  if (l.kind === 'Timestamp' && r.kind === 'Duration') return [l, D.Duration(l.unit)];
  if (l.kind === 'Duration' && r.kind === 'Timestamp') return [D.Duration(r.unit), r];
  const tv = (t: DataType) => isTime(t) || t.kind === 'Interval';
  if (tv(l) && tv(r) && (isTime(l) || isTime(r))) return [MDN, MDN];
  const nf = (t: DataType) => isInteger(t) || isFloat(t);
  if ((l.kind === 'Interval' && nf(r)) || (nf(l) && r.kind === 'Interval')) return [MDN, MDN];
  return null;
}
function mathDecimal(l: DataType, r: DataType): [DataType, DataType] | null {
  if (l.kind === 'Dictionary') return mathDecimal(l.value, r);
  if (r.kind === 'Dictionary') return mathDecimal(l, r.value);
  if (l.kind === 'RunEndEncoded') return mathDecimal(l.values.type, r);
  if (r.kind === 'RunEndEncoded') return mathDecimal(l, r.values.type);
  if (l.kind === 'Null' && isDecimal(r)) return [r, r];
  if (r.kind === 'Null' && isDecimal(l)) return [l, l];
  if (isDecimal(l) && isDecimal(r)) { if (l.kind === r.kind) return [l, r]; const w = widerDecimal(l, r); return w && [w, w]; }
  if (isDecimal(l) && isInteger(r)) { const o = numericToDecimal(r, l.kind); return o && [l, o]; }
  if (isInteger(l) && isDecimal(r)) { const o = numericToDecimal(l, r.kind); return o && [o, r]; }
  return null;
}
function mathNumeric(l: DataType, r: DataType): DataType | null { return bothNumericOrNull(l, r) ? numericalCoercion(valueType(l), valueType(r)) : null; }

/** Result type of arithmetic on exactly these types, or an error message. */
export function arithmeticType(op: Operator, l: DataType, r: DataType): DataType | string {
  const bad = `Invalid argument error: Invalid arithmetic operation: ${typeToString(l)} ${op} ${typeToString(r)}`;
  if ((isInteger(l) || isFloat(l)) && typeEquals(l, r)) return l;
  if (isDecimal(l) && isDecimal(r) && l.kind === r.kind) {
    const max = DECIMAL_MAX[l.kind], { precision: p1, scale: s1 } = l, { precision: p2, scale: s2 } = r;
    switch (op) {
      case '+': case '-': { const s = Math.max(s1, s2); return { kind: l.kind, precision: Math.min(s + Math.max(p1 - s1, p2 - s2) + 1, max), scale: s }; }
      case '*':
        if (s1 + s2 > max) return `Invalid argument error: Output scale of ${typeToString(l)} * ${typeToString(r)} would exceed max scale of ${max}`;
        return { kind: l.kind, precision: Math.min(p1 + p2 + 1, max), scale: s1 + s2 };
      case '/': {
        const s = Math.min(s1 + 4, max);
        if (s - s1 + s2 > max) return `Arithmetic overflow: Overflow happened on: 10 ^ ${s - s1 + s2}`;
        return { kind: l.kind, precision: Math.min(Math.max(s - s1 + s2 + p1, s, 1), max), scale: s };
      }
      case '%': { const s = Math.max(s1, s2); return { kind: l.kind, precision: Math.min(s + Math.min(p1 - s1, p2 - s2), max), scale: s }; }
    }
  }
  const add = op === '+' || op === '-';
  if (l.kind === 'Timestamp') {
    if (op === '-' && r.kind === 'Timestamp' && r.unit === l.unit) return D.Duration(l.unit);
    if (add && ((r.kind === 'Duration' && r.unit === l.unit) || r.kind === 'Interval')) return l;
    return `Invalid argument error: Invalid timestamp arithmetic operation: ${typeToString(l)} ${op} ${typeToString(r)}`;
  }
  if (l.kind === 'Duration' && r.kind === 'Duration' && l.unit === r.unit) return add ? l : `Invalid argument error: Invalid duration arithmetic operation: ${typeToString(l)} ${op} ${typeToString(r)}`;
  if (l.kind === 'Interval') {
    if (typeEquals(l, r) && add) return l;
    if (r.kind === 'Float64' && l.unit === 'MonthDayNano') return l; // only division works on rows; the others fail there
    if (typeEquals(l, r)) return `Invalid argument error: Invalid interval arithmetic operation: ${typeToString(l)} ${op} ${typeToString(r)}`;
  }
  if (isDate(l)) {
    if (op === '-' && l.kind === r.kind) return l.kind === 'Date32' ? D.Duration('Second') : D.Duration('Millisecond');
    if (add && r.kind === 'Interval') return l;
    return `Invalid argument error: Invalid date arithmetic operation: ${typeToString(l)} ${op} ${typeToString(r)}`;
  }
  if ((l.kind === 'Duration' || l.kind === 'Interval') && (isDate(r) || r.kind === 'Timestamp') && op === '+') return arithmeticType(op, r, l);
  return bad;
}

/** Works out the input and output types of a binary operator, as DataFusion's `BinaryTypeCoercer` does. */
export function binarySignature(l: DataType, op: Operator, r: DataType, sessionTz: string | null = null): BinarySignature {
  const num = isNumericOp(op);
  if (l.kind === 'Null' && r.kind === 'Null' && num) return { lhs: D.Int64, rhs: D.Int64, ret: D.Int64 };
  const nc = l.kind === 'Null' || r.kind === 'Null' ? nullCoercion(l, r) : null;
  if (nc) {
    const temporal = isDate(nc) || isTime(nc) || nc.kind === 'Timestamp' || nc.kind === 'Interval' || nc.kind === 'Duration';
    if (num && !temporal) {
      const ret = arithmeticType(op, nc, nc);
      if (typeof ret === 'string') throw planErr(`Cannot get result type for arithmetic operation ${typeToString(nc)} ${op} ${typeToString(nc)}: ${ret}`);
      return { lhs: nc, rhs: nc, ret };
    }
    return signatureInner(nc, op, nc, sessionTz, l, r);
  }
  return signatureInner(l, op, r, sessionTz, l, r);
}
function signatureInner(l: DataType, op: Operator, r: DataType, tz: string | null, ol: DataType, or: DataType): BinarySignature {
  const names = `${typeToString(ol)} ${op} ${typeToString(or)}`;
  const cmp = (t: DataType | null, what: string): BinarySignature => { if (!t) throw planErr(`Cannot infer common ${what} ${names}`); return { lhs: t, rhs: t, ret: D.Boolean }; };
  switch (op) {
    case '=': case '!=': case '<': case '<=': case '>': case '>=': case 'IS DISTINCT FROM': case 'IS NOT DISTINCT FROM':
      return cmp(comparisonCoercion(l, r, tz), 'argument type for comparison operation');
    case 'AND': case 'OR': {
      const b = (t: DataType) => t.kind === 'Boolean' || t.kind === 'Null';
      return cmp(b(l) && b(r) ? D.Boolean : null, 'argument type for logical boolean operation');
    }
    case '~': case '~*': case '!~': case '!~*': case '~~': case '~~*': case '!~~': case '!~~*': return cmp(regexCoercion(l, r), 'argument type for regex operation');
    case '&': case '|': case 'BIT_XOR': case '>>': case '<<': {
      const t = bitwiseCoercion(l, r);
      if (!t) throw planErr(`Cannot infer common type for bitwise operation ${names}`);
      return { lhs: t, rhs: t, ret: t };
    }
    case '||': { const s = stringConcat(l, r); if (!s) throw planErr(`Cannot infer common string type for string concat operation ${names}`); return s; }
    case '@>': case '<@': return cmp((typeEquivalent(l, r) ? l : null) ?? likeCoercion(l, r), 'argument type for operation');
    case '@@': return cmp(likeCoercion(l, r), 'argument type for AtAt operation');
    case ':': return { lhs: l, rhs: r, ret: l };
    case '+': case '-': case '*': case '/': case '%': {
      if (op === '-' && isDate(l) && l.kind === r.kind) return { lhs: l, rhs: r, ret: D.Int64 };
      if ((op === '+' || op === '-') && isTime(l) && r.kind === 'Interval') return { lhs: l, rhs: MDN, ret: l };
      if (op === '+' && l.kind === 'Interval' && isTime(r)) return { lhs: MDN, rhs: r, ret: r };
      const res = (a: DataType, b: DataType, what: string): BinarySignature => {
        const ret = arithmeticType(op, a, b);
        if (typeof ret === 'string') throw planErr(`Cannot get result type for ${what}: ${ret}`);
        return { lhs: a, rhs: b, ret };
      };
      if (op === '-' && l.kind === 'Timestamp' && r.kind === 'Timestamp' && (l.tz === null) !== (r.tz === null)) {
        const c = timestampSession(l, r, tz) ?? temporalStrict(l, r);
        if (c) return res(c, c, `temporal operation ${typeToString(c)} ${op} ${typeToString(c)}`);
      }
      const direct = arithmeticType(op, l, r);
      if (typeof direct !== 'string') return { lhs: l, rhs: r, ret: direct };
      const tm = temporalMath(l, r);
      if (tm) return res(tm[0], tm[1], `temporal operation ${names}`);
      const ts = temporalStrict(l, r);
      if (ts) return res(ts, ts, `temporal operation ${typeToString(ts)} ${op} ${typeToString(ts)}`);
      const md = mathDecimal(l, r);
      if (md) return res(md[0], md[1], `decimal operation ${names}`);
      const mn = mathNumeric(l, r);
      if (mn) return { lhs: mn, rhs: mn, ret: mn };
      throw planErr(`Cannot coerce arithmetic expression ${names} to valid types`);
    }
    default: throw notImpl(`Operator ${op} is not yet supported`);
  }
}
export { widerUnit, isTime, isDate, listCoercion, numericalCoercion };
export type { ListType, FixedSizeListType };
