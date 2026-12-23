// Ported from arrow-rs's `datatype_parse.rs` (Apache-2.0).
import { DECIMAL_MAX, DataType, type DecimalKind, Field, type IntervalUnit, type TimeUnit, type UnionMode, debugStr, typeToString } from './datatype.ts';

const SIMPLE = new Set(['Null', 'Boolean', 'Int8', 'Int16', 'Int32', 'Int64', 'UInt8', 'UInt16', 'UInt32', 'UInt64', 'Utf8', 'LargeUtf8', 'Utf8View', 'Binary', 'BinaryView', 'LargeBinary', 'Float16', 'Float32', 'Float64', 'Date32', 'Date64']);
const UNITS: Record<string, TimeUnit> = { s: 'Second', Second: 'Second', ms: 'Millisecond', Millisecond: 'Millisecond', 'µs': 'Microsecond', us: 'Microsecond', Microsecond: 'Microsecond', ns: 'Nanosecond', Nanosecond: 'Nanosecond' };
const SHORT: Record<TimeUnit, string> = { Second: 's', Millisecond: 'ms', Microsecond: 'µs', Nanosecond: 'ns' };
const INTERVALS = new Set(['YearMonth', 'DayTime', 'MonthDayNano']);
const WORDS = new Set(['List', 'ListView', 'LargeList', 'LargeListView', 'FixedSizeList', 'Timestamp', 'Time32', 'Time64', 'Duration', 'Interval', 'Dictionary', 'FixedSizeBinary', 'Decimal32', 'Decimal64', 'Decimal128', 'Decimal256', 'Some', 'None', 'non-null', 'nullable', 'field', 'x', 'Struct', 'Union', 'Sparse', 'Dense', 'Map', 'sorted', 'unsorted', 'RunEndEncoded']);
type Kind = 'word' | 'simple' | 'unit' | 'interval' | 'int' | 'double' | 'single' | '(' | ')' | ',' | ':';
interface Token { readonly k: Kind; readonly v: string }
const show = ({ k, v }: Token): string => (k === 'int' ? `Integer(${v})` : k === 'unit' ? `TimeUnit(${UNITS[v]})` : k === 'interval' ? `IntervalUnit(${v})` : k === 'double' ? `DoubleQuotedString(${v})` : k === 'single' ? `SingleQuotedString(${v})` : v);
const DEBUG: Record<string, string> = { '(': 'LParen', ')': 'RParen', ',': 'Comma', ':': 'Colon', 'non-null': 'NonNull', nullable: 'Nullable', field: 'Field', x: 'X', Sparse: 'UnionMode(Sparse)', Dense: 'UnionMode(Dense)', sorted: 'MapSorted(true)', unsorted: 'MapSorted(false)' };
const debug = (t: Token): string => (t.k === 'double' ? `DoubleQuotedString(${debugStr(t.v)})` : t.k === 'single' ? `SingleQuotedString(${debugStr(t.v)})` : t.k === 'simple' ? `SimpleType(${t.v})` : t.k === 'int' || t.k === 'unit' || t.k === 'interval' ? show(t) : (DEBUG[t.v] ?? t.v));

/** Parses the text form of a type, as `arrow_typeof` prints it and `arrow_cast` takes it: `Int32`, `Timestamp(ns, "UTC")`, `List(Int64)`. */
export function parseDataType(text: string): DataType {
  let pos = 0, ahead: Token | null | undefined;
  const fail = (why: string): never => { throw new Error(`Unsupported type '${text}'. Must be a supported arrow type name such as 'Int32' or 'Timestamp(ns)'. Error ${why}`); };
  const quoted = (q: string): Token => {
    let s = '', escaped = false;
    for (pos++; ; pos++) {
      const c = text[pos];
      if (c === undefined) throw new Error(`Unterminated string at: "${s}`);
      if (c === q) { if (!escaped) break; escaped = false; } else if (c === '\\') escaped = true;
      s += c;
    }
    pos++;
    return s === '' ? fail("empty strings aren't allowed") : { k: q === '"' ? 'double' : 'single', v: s };
  };
  const read = (): Token | null => {
    while (text[pos] === ' ') pos++;
    const c = text[pos];
    if (c === undefined) return null;
    if (c === '"' || c === "'") return quoted(c);
    if (c === '(' || c === ')' || c === ',' || c === ':') { pos++; return { k: c, v: c }; }
    const from = pos;
    while (pos < text.length && !'(),: '.includes(text[pos]!)) pos++;
    const w = text.slice(from, pos);
    if (/^[-\p{N}]/u.test(w)) {
      if (!/^-?\d+$/.test(w)) return fail(`parsing ${w} as integer: invalid digit found in string`);
      const n = BigInt(w);
      return n !== BigInt.asIntN(64, n) ? fail(`parsing ${w} as integer: number too ${n > 0n ? 'large' : 'small'} to fit in target type`) : { k: 'int', v: String(n) };
    }
    if (SIMPLE.has(w)) return { k: 'simple', v: w };
    if (Object.hasOwn(UNITS, w)) return { k: 'unit', v: w };
    if (INTERVALS.has(w)) return { k: 'interval', v: w };
    return WORDS.has(w) ? { k: 'word', v: w } : fail(`unknown token: ${w}`);
  };
  const peek = (): Token | null => (ahead === undefined ? (ahead = read()) : ahead);
  const next = (): Token => { const t = peek(); ahead = undefined; return t ?? fail('finding next token'); };
  const accept = (...vs: readonly string[]): string | null => { const t = peek(); if (t === null || (t.k !== 'word' && t.k !== t.v) || !vs.includes(t.v)) return null; ahead = undefined; return t.v; };
  const expect = (v: string): void => { const t = next(); if (t.v !== v || t.k === 'double' || t.k === 'single') fail(`Expected '${v}', got '${show(t)}'`); };
  const wrong = (want: string): DataType => fail(want);
  const int = (context: string, type: 'i32' | 'i8' | 'u8'): number => {
    const t = next();
    if (t.k !== 'int') fail(`finding i64 for ${context}, got '${show(t)}'`);
    const n = Number(t.v), [lo, hi] = type === 'i32' ? [-(2 ** 31), 2 ** 31 - 1] : type === 'i8' ? [-128, 127] : [0, 255];
    if (n < lo! || n > hi!) fail(`converting ${t.v} into ${type} for ${context}: out of range integral type conversion attempted`);
    return n;
  };
  const nullable = (): boolean => accept('nullable', 'non-null') !== 'non-null';
  const string = (kind: 'double' | 'single', context: string): string => { const t = next(); return t.k === kind ? t.v : fail(`expected ${kind} quoted string for ${context}, got '${show(t)}'`); };
  const field = (): Field => { const name = string('double', 'Field'); expect(':'); const n = nullable(); return new Field(name, type(), n); };
  const item = (context: string): Field => {
    const n = nullable(), t = type();
    if (accept(',') === null) return new Field('item', t, n);
    expect('field'); expect(':');
    return new Field(string('single', context), t, n);
  };
  const unit = (context: string): TimeUnit => { const t = next(); return t.k === 'unit' ? UNITS[t.v]! : fail(`finding TimeUnit for ${context}, got ${show(t)}`); };
  const decimal = (kind: DecimalKind): DataType => {
    const p = int(kind, 'u8'); expect(',');
    const s = int(kind, 'i8'); expect(')');
    const max = DECIMAL_MAX[kind];
    if (p === 0 || p > max) fail(`${kind} precision must be in range [1, ${max}], got '${p}'`);
    if (s > p) fail(`${kind} scale '${s}' cannot be greater than precision '${p}'`);
    return DataType[kind](p, s);
  };
  const type = (): DataType => {
    const t = next();
    if (t.k === 'simple') return DataType[t.v as 'Int8'];
    if (t.k !== 'word') return wrong(`finding next type, got unexpected '${show(t)}'`);
    const w = t.v, close = (d: DataType): DataType => { expect(')'); return d; };
    switch (w) {
      case 'List': case 'ListView': case 'LargeList': case 'LargeListView': expect('('); return close(DataType[w](item(w)));
      case 'FixedSizeList': {
        expect('(');
        const n = int(w, 'i32');
        if (n < 0) fail(`FixedSizeList length must be non-negative, got ${n}`);
        const sep = next();
        if (sep.v === 'x' && sep.k === 'word') return close(DataType.FixedSizeList(item(w), n));
        return sep.k === ',' ? close(DataType.FixedSizeList(new Field('item', type(), true), n)) : fail(`Expected 'x' or ',' after length for FixedSizeList, got '${show(sep)}'`);
      }
      case 'Timestamp': {
        expect('(');
        const u = unit(w), sep = next();
        if (sep.k === ')') return DataType.Timestamp(u, null);
        if (sep.k !== ',') return wrong(`Expected comma followed by a timezone, or an ), got ${debug(sep)}`);
        const z = next();
        if (z.k === 'double') return close(DataType.Timestamp(u, z.v));
        if (z.k === 'word' && z.v === 'None') return close(DataType.Timestamp(u, null));
        if (z.k !== 'word' || z.v !== 'Some') return wrong(`Expected None, Some, or a timezone string, got ${debug(z)}`);
        expect('(');
        const tz = string('double', 'Timezone');
        expect(')');
        return close(DataType.Timestamp(u, tz));
      }
      case 'Time32': { expect('('); const u = unit(w); if (u !== 'Second' && u !== 'Millisecond') return wrong(`Time32 time unit must be 's' or 'ms', got '${SHORT[u]}'`); return close(DataType.Time32(u)); }
      case 'Time64': { expect('('); const u = unit(w); if (u !== 'Microsecond' && u !== 'Nanosecond') return wrong(`Time64 time unit must be 'µs' or 'ns', got '${SHORT[u]}'`); return close(DataType.Time64(u)); }
      case 'Duration': expect('('); return close(DataType.Duration(unit(w)));
      case 'Interval': { expect('('); const u = next(); return u.k === 'interval' ? close(DataType.Interval(u.v as IntervalUnit)) : wrong(`finding IntervalUnit for Interval, got ${show(u)}`); }
      case 'FixedSizeBinary': { expect('('); const n = int(w, 'i32'); if (n < 0) fail(`FixedSizeBinary length must be non-negative, got ${n}`); return close(DataType.FixedSizeBinary(n)); }
      case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': expect('('); return decimal(w);
      case 'Dictionary': { expect('('); const k = type(); expect(','); return close(DataType.Dictionary(k, type())); }
      case 'Struct': {
        const fs: Field[] = [];
        expect('(');
        while (accept(')') === null) {
          fs.push(field());
          const sep = next();
          if (sep.k === ')') break;
          if (sep.k !== ',') fail(`Unexpected token while parsing Struct fields. Expected ',' or ')', but got '${show(sep)}'`);
        }
        return DataType.Struct(fs);
      }
      case 'Union': {
        expect('(');
        const mode = next(), fs: [number, Field][] = [];
        if (mode.v !== 'Sparse' && mode.v !== 'Dense') fail(`finding UnionMode for Union, got ${show(mode)}`);
        while (accept(')') === null) { expect(','); const id = int('UnionField', 'i8'); expect(':'); expect('('); fs.push([id, field()]); expect(')'); }
        return DataType.Union(fs, mode.v as UnionMode);
      }
      case 'Map': {
        expect('(');
        const f = field();
        if (f.nullable) fail('Map entries field cannot be nullable');
        if (f.type.kind !== 'Struct') return wrong(`Map entries must be a Struct type, got ${typeToString(f.type)}`);
        if (f.type.fields.length !== 2) fail(`Map entries must contain two children, got ${f.type.fields.length}`);
        if (f.type.fields[0]!.nullable) fail('Map key field cannot be nullable');
        expect(',');
        const s = next();
        if (s.v !== 'sorted' && s.v !== 'unsorted') fail(`Expected sorted or unsorted for a map; got ${debug(s)}`);
        return close({ kind: 'Map', entries: f, sorted: s.v === 'sorted' });
      }
      case 'RunEndEncoded': {
        expect('(');
        const verbose = peek()?.k === 'double', ends = verbose ? field() : null;
        if (verbose ? ends!.nullable : nullable()) fail('RunEndEncoded run_ends field cannot be nullable');
        const e = ends ?? new Field('run_ends', type(), false);
        expect(',');
        if (verbose) return close({ kind: 'RunEndEncoded', runEnds: e, values: field() });
        const n = nullable();
        return close({ kind: 'RunEndEncoded', runEnds: e, values: new Field('values', type(), n) });
      }
      default: return wrong(`finding next type, got unexpected '${show(t)}'`);
    }
  };
  const out = type();
  if (peek() !== null) fail(`checking trailing content after parsing '${typeToString(out)}'`);
  return out;
}
