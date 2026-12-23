/* Makes random queries that are valid most of the time. */
import { AGGREGATE, SCALAR, WINDOW } from './calls.ts';
import { Rng } from './rng.ts';
import { STRUCTS, type Table } from './tables.ts';

interface Col { readonly ref: string; readonly kind: string }
interface Out { readonly name: string; readonly kind: string }
/** Columns that an expression can use. `key`: columns whose values differ in every row. */
interface Scope { readonly cols: readonly Col[]; readonly key: readonly string[] | null; readonly outer: Scope | null }
interface Rel { readonly sql: string; readonly cols: readonly Out[]; readonly key: readonly string[] | null; /** How many rows there are, roughly. */ readonly rows: number }
interface Subquery extends Rel { readonly ordered: boolean }
interface Ctx { readonly scope: Scope; readonly depth: number; readonly sub: boolean; readonly correlate: boolean; /** May use aggregates or window functions. */ readonly special?: 'agg' | 'window' | undefined }
export interface Query { readonly sql: string; readonly before: readonly string[]; readonly after: readonly string[]; /** The order of the rows is certain. */ readonly ordered: boolean; readonly features: ReadonlySet<string>; readonly cfg: Readonly<Record<string, string>> }

const ELEMENTS = ['int', 'int', 'str', 'str', 'float', 'date', 'dec', 'bool', 'ts', 'xfloat'], ORDERED = ['int', 'int', 'str', 'str', 'float', 'date', 'dec', 'bool', 'ts', 'tz', 'time', 'dur', 'bin', 'iv', 'xfloat'], SCALARS = [...ORDERED, 'int', 'str', 'float', 'dec', 'date', 'ts'], NUMS = ['int', 'float', 'dec', 'int', 'dec'];
const COLUMN_KINDS = ['int', 'int', 'int', 'str', 'str', 'float', 'dec', 'date', 'ts', 'bool', 'tz', 'time', 'iv', 'dur', 'bin', 'approx', 'xfloat', 'list:int', 'list:str', 'list:float', 'list:date', 'list:list:int', 'struct:point', 'struct:pair', 'map:str:int', 'any', 'any'];
const sortable = (k: string): boolean => k !== 'any' && k !== 'approx' && k !== 'null' && !k.startsWith('map') && !k.startsWith('struct') && !k.startsWith('list:struct');
const q = (s: string): string => `'${s.replaceAll("'", "''")}'`;
const TEXT = ['', 'a', 'A', 'b', 'abc', 'foo', 'o', 'x,y,z', ',', ' ', '%', '_', 'ü', '😀', '日本語', '100', '-7', '3.5', '2024-02-29', 'true', 'NaN', "it's"];
const REGEX = ['a', '^a', 'o+', '[a-c]+', '(a)(b)?', '\\d+', '^$', '.', '\\s', 'foo|bar', '(?i)ABC', '[^a-z]', 'b$', '\\bfoo', '^.{3}$', 'ü', '(x),(y)', 'a.c', '', '[[:alpha:]]+', '(o)\\w*'];
const LIKE = ['%a%', 'a%', '%c', '_', '__c', 'abc', '%', '', 'a\\%b', 'a\\_b', '%o_', 'A%', '%ü%', '_😀_', '%\n%', 'f%o%r', '%%', 'a_b'];
const FORMATS = ['%Y-%m-%d', '%Y-%m-%d %H:%M:%S', '%d/%m/%y %I:%M %p', '%H:%M:%S%.3f', '%j %U %a %A %b %B', '%s', '%e %k', '%Y', '%F %T', '%G-W%V', '%D', '%C'];
const PARTS = ['year', 'month', 'day', 'hour', 'minute', 'second', 'week', 'quarter', 'dow', 'doy', 'isodow', 'isoyear', 'epoch', 'millisecond', 'microsecond', 'nanosecond'], TRUNC = ['year', 'quarter', 'month', 'week', 'day', 'hour', 'minute', 'second', 'millisecond', 'microsecond'];
const DATES = ['1970-01-01', '2024-02-29', '1999-12-31', '2024-03-10', '2024-11-03', '0001-01-01', '2000-02-28', '2023-12-31', '1969-12-31'], TIMES = ['00:00:00', '12:34:56', '23:59:59.999', '02:30:00', '01:30:00.000001'];
const IVLS = ['1 month', '-1 month', '1 day', '30 days', '1 hour', '90 minutes', '1 year 2 months 3 days 4 hours 5 minutes 6.789 seconds', '0 days', '-1 year', '1 week', '13 months', '1 millisecond', '1 day -1 hour', '36 hours'];
const SQL_TYPES: Record<string, readonly string[]> = {
  int: ['TINYINT', 'SMALLINT', 'INT', 'BIGINT', 'TINYINT UNSIGNED', 'SMALLINT UNSIGNED', 'INT UNSIGNED', 'BIGINT UNSIGNED', 'BIGINT', 'INT'], float: ['REAL', 'DOUBLE', 'FLOAT', 'DOUBLE'], dec: ['DECIMAL(10,2)', 'DECIMAL(20,5)', 'DECIMAL(38,0)', 'DECIMAL(5,1)', 'DECIMAL(60,10)', 'DECIMAL(12,0)'], str: ['VARCHAR', 'TEXT', 'STRING', 'CHAR'], bool: ['BOOLEAN'],
  date: ['DATE'], ts: ['TIMESTAMP', 'TIMESTAMP(3)', 'TIMESTAMP(0)', 'TIMESTAMP(6)'], tz: ['TIMESTAMP WITH TIME ZONE'], time: ['TIME'], iv: ['INTERVAL'], bin: ['BYTEA'],
};
const ARROW_TYPES: Record<string, readonly string[]> = {
  int: ['Int8', 'Int16', 'Int32', 'Int64', 'UInt8', 'UInt16', 'UInt32', 'UInt64', 'Dictionary(Int8, Int32)'], float: ['Float16', 'Float32', 'Float64'], dec: ['Decimal128(10, 2)', 'Decimal256(40, 8)', 'Decimal32(9, 3)', 'Decimal64(18, 1)', 'Decimal128(5, -2)'], str: ['Utf8', 'LargeUtf8', 'Utf8View', 'Dictionary(Int32, Utf8)', 'Dictionary(UInt8, Utf8View)', 'RunEndEncoded("run_ends": non-null Int32, "values": Utf8)'], bool: ['Boolean'],
  date: ['Date32', 'Date64'], ts: ['Timestamp(s)', 'Timestamp(ms)', 'Timestamp(us)', 'Timestamp(ns)'], tz: ['Timestamp(ns, "UTC")', 'Timestamp(ms, "+02:00")', 'Timestamp(us, "America/New_York")'], time: ['Time32(s)', 'Time32(ms)', 'Time64(us)', 'Time64(ns)'], iv: ['Interval(YearMonth)', 'Interval(DayTime)', 'Interval(MonthDayNano)'], dur: ['Duration(s)', 'Duration(ms)', 'Duration(us)', 'Duration(ns)'], bin: ['Binary', 'LargeBinary', 'BinaryView', 'FixedSizeBinary(3)'],
};
/** What a value of a kind can be cast from without an error that is certain. */
const FROM: Record<string, readonly string[]> = {
  int: ['int', 'float', 'dec', 'bool', 'str', 'int', 'float', 'dec', 'dur', 'ts'], float: ['int', 'float', 'dec', 'str', 'bool'], dec: ['int', 'float', 'dec', 'str'], str: SCALARS, bool: ['int', 'str', 'bool', 'float'], date: ['ts', 'str', 'date', 'tz'], ts: ['date', 'ts', 'tz', 'str', 'int'], tz: ['ts', 'tz', 'str', 'date', 'int'], time: ['ts', 'str', 'time', 'tz'], iv: ['str', 'iv', 'dur'], dur: ['int', 'dur', 'iv'], bin: ['str', 'bin'],
};

/** Whether a template needs no parentheses around it. */
function closed(t: string): boolean {
  if (/^CASE.*END$/.test(t)) return true;
  const open = t.search(/[([{]/);
  if (open < 0 || !/^(\w*|MAP )$/.test(t.slice(0, open)) || (t[open] === '{' && !t.startsWith('MAP'))) return false;
  let n = 0;
  for (let i = open; i < t.length; i++) { if ('([{'.includes(t[i]!)) n++; else if (')]}'.includes(t[i]!) && --n === 0) return i === t.length - 1; }
  return false;
}

export class Gen {
  readonly r: Rng;
  private readonly tables: readonly Table[];
  private readonly features = new Set<string>();
  private readonly before: string[] = [];
  private readonly after: string[] = [];
  private names = 0;
  private budget = 60;
  private ctes: { name: string; rel: Rel }[] = [];
  private params: { type: string; value: string }[] | null = null;
  /** Lambdas need a dialect that has them. */
  private readonly lambdas: boolean;
  constructor(seed: number, tables: readonly Table[]) { this.r = new Rng(seed); this.tables = tables; this.lambdas = this.r.chance(0.08); }

  private name(p: string): string { return `${p}${++this.names}`; }
  private use(f: string): void { this.features.add(f); }

  // ----------------------------------------------------------------------------------------------------- expressions
  private literal(kind: string): string {
    const { r } = this;
    if (r.chance(0.06) && kind !== 'any') return 'NULL';
    const s = this.constant(kind);
    if (this.params !== null && s !== null && r.chance(0.5)) {
      const type = { int: 'BIGINT', str: 'VARCHAR', float: 'DOUBLE', bool: 'BOOLEAN', date: 'DATE', dec: 'DECIMAL(10,2)', ts: 'TIMESTAMP' }[kind];
      if (type !== undefined) { this.params.push({ type, value: s }); return `$${this.params.length}`; }
    }
    return s ?? 'NULL';
  }
  private constant(kind: string): string | null {
    const { r } = this;
    switch (kind) {
      case 'int': return String(r.weighted([[8, r.range(-5, 12)], [1, r.pick([127, 128, -128, 255, 32767, 65536, 2147483647, -2147483648, 4294967296])], [0.3, r.pick(['9223372036854775807', '-9223372036854775808', '18446744073709551615']) as unknown as number]]));
      case 'float': return r.pick(['0.0', '1.5', '-2.5', '1e0', '0.125', '100.0', '-0.5e0', '2.0', '3.75']);
      case 'xfloat': return r.pick(['1e300', '1e-7', '0.1', '1e21', '-1e18', "'NaN'::double", "'-Infinity'::double", "'Infinity'::double"]);
      case 'approx': return '0.5e0';
      case 'dec': return r.pick(['1.10::decimal(10,2)', "'12.34'::decimal(10,2)", '0::decimal(5,0)', '-7.005::decimal(12,3)', "'99999999.99'::decimal(10,2)", '3::decimal(38,10)', '0.5::decimal(3,1)']);
      case 'str': return q(r.pick(TEXT));
      case 'bool': return r.pick(['true', 'false']);
      case 'date': return `DATE '${r.pick(DATES)}'`;
      case 'ts': return `TIMESTAMP '${r.pick(DATES.filter((d) => d > '1700'))}T${r.pick(TIMES)}'`;
      case 'tz': return `TIMESTAMPTZ '${r.pick(DATES.filter((d) => d > '1700'))}T${r.pick(TIMES)}${r.pick(['Z', '+02:00', '-05:00'])}'`;
      case 'time': return `TIME '${r.pick(TIMES)}'`;
      case 'iv': return `INTERVAL '${r.pick(IVLS)}'`;
      case 'dur': return `arrow_cast(${r.pick([0, 1, -1, 1500, 86400000])}, 'Duration(${r.pick(['s', 'ms', 'us', 'ns'])})')`;
      case 'bin': return r.pick(["X'00ff'", "X''", "X'616263'", "'abc'::bytea"]);
      case 'null': return 'NULL';
      default: return null;
    }
  }
  /** A constant of a composite kind, made of expressions. */
  private build(kind: string, c: Ctx): string {
    const [head, ...rest] = kind.split(':'), deeper = { ...c, depth: c.depth - 1 };
    if (head === 'list') { const e = rest.join(':'), n = this.r.range(1, 3); return `make_array(${Array.from({ length: n }, () => this.expr(e, deeper)).join(', ')})`; }
    if (head === 'struct') return `named_struct(${STRUCTS[rest[0]!]!.map(([n, k]) => `'${n}', ${this.expr(k, deeper)}`).join(', ')})`;
    if (head === 'map') { const [k, ...v] = rest, n = this.r.range(1, 2), keys = k === 'int' ? ['1', '2'] : k === 'str' ? ["'a'", "'b'"] : [this.constant(k!) ?? 'NULL']; return `MAP {${keys.slice(0, n).map((x) => `${x}: ${this.expr(v.join(':'), deeper)}`).join(', ')}}`; }
    return this.literal(kind);
  }
  private columns(kind: string, s: Scope): Col[] { return s.cols.filter((c) => (kind === 'any' ? true : c.kind === kind || (kind === 'xfloat' && c.kind === 'float') || (kind === 'approx' && c.kind === 'float'))); }

  expr(kind: string, c: Ctx): string {
    const { r } = this;
    this.budget--;
    if (kind === 'num') return this.expr(r.pick(NUMS), c);
    if (kind === 'scalar') return this.expr(r.pick(SCALARS), c);
    if (kind === 'temporal') return this.expr(r.pick(['date', 'ts', 'tz', 'ts', 'time', 'iv']), c);
    const cols = this.columns(kind, c.scope), leaf = c.depth <= 0 || this.budget <= 0;
    if (kind === 'any' && (leaf || r.chance(0.6))) { if (cols.length > 0) return r.pick(cols).ref; return this.expr(r.pick(SCALARS), c); }
    if (c.correlate && c.scope.outer !== null && r.chance(0.12)) { const o = this.columns(kind, c.scope.outer); if (o.length > 0) { this.use('correlated'); return r.pick(o).ref; } }
    if (c.special !== undefined && r.chance(leaf ? 0.3 : 0.55)) { const s = c.special === 'agg' ? this.aggregate(kind, c) : this.window(kind, c); if (s !== null) return s; }
    if (cols.length > 0 && r.chance(leaf ? 0.88 : 0.45)) return r.pick(cols).ref;
    if (leaf) { const x = r.chance(0.7) ? this.convert(kind, c.scope) : null; return x ?? this.build(kind, c); }
    if (c.sub && r.chance(0.06) && !kind.startsWith('map')) return this.scalarSubquery(kind, c);
    if (r.chance(0.12) && FROM[kind] !== undefined) return this.cast(kind, c);
    if (r.chance(0.08)) { const p = this.path(kind, c); if (p !== null) return p; }
    if (r.chance(0.1)) return this.build(kind, c);
    if (kind === 'any') return this.expr(r.pick(SCALARS), c);
    const own = SCALAR[kind] ?? [], generic = kind === 'any' ? [] : SCALAR.T!, lists = kind.startsWith('list:') ? SCALAR['list:E']! : [];
    if (kind === 'bool' && c.sub && r.chance(0.12)) return this.predicate(c);
    let t = '';
    do t = r.pick(r.weighted([[own.length === 0 ? 0 : 7, own], [generic.length === 0 ? 0 : 2, generic], [lists.length === 0 ? 0 : 6, lists]])); while (!this.lambdas && /lambda|\{fn|->/.test(t));
    return this.fill(t, kind, { ...c, depth: c.depth - 1 });
  }
  /** A short expression of a kind that no column has, over some column. */
  private convert(kind: string, s: Scope): string | null {
    const { r } = this, near = s.cols.filter((x) => (FROM[kind] ?? []).includes(x.kind));
    if (near.length === 0) return null;
    const x = r.pick(near);
    if (kind === 'bool') return `(${x.ref} ${r.pick(['IS NOT NULL', `> ${this.literal(x.kind)}`, `<> ${this.literal(x.kind)}`, `<= ${this.literal(x.kind)}`, `= ${this.literal(x.kind)}`])})`;
    if (kind === 'str') return r.pick([`CAST(${x.ref} AS VARCHAR)`, `concat('p', ${x.ref})`]);
    if (kind === 'int' && x.kind === 'str') return `length(${x.ref})`;
    if (kind === 'dur') return `arrow_try_cast(${x.ref}, 'Duration(ms)')`;
    return `TRY_CAST(${x.ref} AS ${r.pick(SQL_TYPES[kind]!)})`;
  }
  /** Part of a struct or map column. */
  private path(kind: string, c: Ctx): string | null {
    const found: string[] = [];
    for (const x of c.scope.cols) {
      if (x.kind.startsWith('struct:')) for (const [n, k] of STRUCTS[x.kind.slice(7)]!) if (k === kind) found.push(`${x.ref}['${n}']`, `get_field(${x.ref}, '${n}')`);
      if (x.kind === `map:str:${kind}`) found.push(`${x.ref}['a']`, `map_extract(${x.ref}, 'b')[1]`);
      if (x.kind === `map:int:${kind}`) found.push(`${x.ref}[1]`);
      if (x.kind === `list:${kind}`) found.push(`${x.ref}[1]`, `${x.ref}[-1]`);
      if (x.kind === 'list:struct:pair' && (kind === 'int' || kind === 'str')) found.push(`${x.ref}[1]['${kind === 'int' ? 'x' : 'y'}']`);
    }
    return found.length === 0 ? null : this.r.pick(found);
  }
  private cast(kind: string, c: Ctx): string {
    const { r } = this, from = r.chance(0.08) ? r.pick(SCALARS) : r.pick(FROM[kind]!), x = this.expr(from, { ...c, depth: c.depth - 1 });
    this.use('cast');
    if (SQL_TYPES[kind] !== undefined && r.chance(0.6)) { const t = r.pick(SQL_TYPES[kind]!); return r.chance(0.65) ? `TRY_CAST(${x} AS ${t})` : r.chance(0.5) ? `CAST(${x} AS ${t})` : `(${x})::${t}`; }
    return `${r.chance(0.6) ? 'arrow_try_cast' : 'arrow_cast'}(${x}, ${q(r.pick(ARROW_TYPES[kind]!))})`;
  }
  private fill(template: string, T: string, c: Ctx): string {
    const vars = new Map<string, string>([['T', T], ['E', T.startsWith('list:') ? T.slice(5) : this.r.pick(ELEMENTS)], ['K', this.r.pick(ELEMENTS)], ['T1', this.r.pick(ORDERED)], ['T2', this.r.pick(ORDERED)], ['S', this.r.pick(['int', 'str', 'dec', 'date', 'float'])]]);
    if (template.includes('{map:K:E}')) { vars.set('K', this.r.pick(['str', 'int'])); if (!T.startsWith('list:')) vars.set('E', vars.get('K') === 'str' ? 'int' : 'str'); }
    if (/regex|\{re\}/.test(template)) this.use('regex');
    if (/LIKE/.test(template)) this.use('like');
    if (/array_|\{list|\[/.test(template)) this.use('list');
    if (/lambda|\{fn|->/.test(template)) this.use('lambda');
    this.use('scalar function');
    let last = '';
    const s = template.replaceAll(/\{([A-Za-z][\w:]*|=)\}/g, (_, hole: string) => (hole === '=' ? last : last = this.hole(hole.split(':').map((p) => vars.get(p) ?? p).join(':'), c)));
    return closed(template) ? s : `(${s})`;
  }
  private hole(h: string, c: Ctx): string {
    const { r } = this, quoted = (a: readonly string[]): string => q(r.pick(a)), ivl = (a: readonly string[]): string => `INTERVAL '${r.pick(a)}'`;
    if (h.startsWith('lit:')) { const k = h.slice(4); return k === 'date' ? quoted(DATES) : k === 'ts' ? q(`${r.pick(DATES)}T${r.pick(TIMES)}`) : k === 'time' ? quoted(TIMES) : k === 'ivtext' ? quoted(IVLS) : quoted([',', ' ', 'a', '', 'ab', '-', 'ü', 'o']); }
    if (h.startsWith('lambda:') || h.startsWith('fn:')) {
      const p = h.split(':'), v = this.name('v'), [elem, out] = h.startsWith('fn') ? [p.slice(1, -1).join(':'), p.at(-1)!] : [p.slice(1).join(':'), 'bool'], inner: Scope = { cols: [{ ref: v, kind: elem }, { ref: v, kind: elem }, ...(r.chance(0.3) ? c.scope.cols : [])], key: null, outer: null };
      return `${v} -> ${this.expr(out, { scope: inner, depth: Math.min(c.depth, 1), sub: false, correlate: false })}`;
    }
    switch (h) {
      case 'si': return r.chance(0.85) ? String(r.pick([-3, -2, -1, 0, 1, 1, 2, 2, 3, 4, 5, 10])) : `(${this.expr('int', { ...c, depth: 0 })}) % 7`;
      case 'pos': return String(r.pick([1, 1, 2, 3, 4])); case 'neg': return r.pick(['-1', '-2']); case 'size': return String(r.range(0, 12)); case 'stride': return r.pick(['1', '2', '-1', '3']);
      case 're': return quoted(REGEX); case 'like': return quoted(LIKE); case 'fmt': return quoted(FORMATS); case 'rep': return this.params !== null ? "'X'" : quoted(['', 'X', '\\1', '$1', '<\\0>', '${1}a']); case 'chr': return String(r.pick([65, 97, 228, 128512, 32]));
      case 'part': return quoted(PARTS); case 'trunc': return quoted(TRUNC); case 'trunct': return quoted(TRUNC.slice(5)); case 'zone': return quoted(['UTC', 'America/New_York', '+05:30', 'Europe/Paris', 'Asia/Tokyo']);
      case 'ivdays': return ivl(['1 day', '1 month', '-1 month', '1 year', '7 days', '12 months']); case 'ivshort': return ivl(['1 hour', '90 minutes', '1 second', '25 hours']); case 'ivsmall': return ivl(['3 days', '0 days', '1 day', '-1 day']); case 'ivlday': return ivl(['1 day', '12 hours', '36 hours']);
      case 'smalldate': return r.pick(["DATE '2024-02-28'", "DATE '2023-12-31'", "DATE '2024-03-10'", "DATE '1970-01-01'"]); case 'smallts': return r.pick(["TIMESTAMP '2024-02-28T10:00:00'", "TIMESTAMP '2024-03-09T23:59:59.5'", "TIMESTAMP '2024-01-31'"]);
      case 'bin1': return ivl(['1 day', '15 minutes', '1 hour', '7 days', '1 month', '1 year', '10 seconds']);
      case 'year': return String(r.pick([2024, 1999, 1, 1970, 2023])); case 'month': return String(r.range(1, 12)); case 'day28': return String(r.range(1, 28)); case 'hour': return String(r.int(24)); case 'minute': return String(r.int(60));
      case 'sqltype': return r.pick(SQL_TYPES[r.pick(Object.keys(SQL_TYPES))]!); case 'arrowtype': return quoted(ARROW_TYPES[r.pick(Object.keys(ARROW_TYPES))]!);
      case 'manyints': return Array.from({ length: r.range(4, 35) }, () => r.range(-6, 40)).join(', '); case 'manystrs': return Array.from({ length: r.range(4, 25) }, () => quoted(TEXT)).join(', ');
      case 'bigint': return `CAST(${this.expr('int', c)} AS BIGINT)`;
      default: return this.expr(h, c);
    }
  }
  private aggregate(kind: string, c: Ctx): string | null {
    const { r } = this, inner: Ctx = { ...c, special: undefined, depth: Math.min(1, c.depth - 1), sub: false, correlate: false }, own = AGGREGATE[kind] ?? (kind.startsWith('list:') ? AGGREGATE['list:E']! : []);
    if (!sortable(kind) && own.length === 0) return null;
    const all = kind === 'any' || kind === 'approx' ? own : [...own, ...own, ...(kind.startsWith('list:list') ? AGGREGATE.T!.filter((t) => !/^(min|max)\(/.test(t)) : AGGREGATE.T!)];
    let t = r.pick(all);
    if (t.includes('KEY')) { if (c.scope.key === null) return kind === 'int' ? 'count(*)' : null; t = t.replace('KEY', c.scope.key.map((k) => k + r.pick(['', ' DESC', ''])).join(', ')); }
    this.use('aggregate');
    if (t.includes('DISTINCT')) this.use('distinct aggregate');
    let s = this.fill(t, kind, inner).replace(/^\((.*)\)$/s, '$1');
    if (r.chance(0.15) && !t.includes('FILTER') && /\)$/.test(t) && !t.startsWith('arrow_typeof') && !t.startsWith('array_sort') && !/> /.test(t)) { this.use('filter clause'); s += ` FILTER (WHERE ${this.expr('bool', inner)})`; }
    return s.includes(' > ') ? `(${s})` : s;
  }
  private window(kind: string, c: Ctx): string | null {
    const { r } = this, inner: Ctx = { ...c, special: undefined, depth: Math.min(1, c.depth - 1), sub: false, correlate: false }, own = WINDOW[kind] ?? (kind.startsWith('list:') ? WINDOW['list:E']! : []);
    if ((!sortable(kind) || kind === 'iv') && own.length === 0) return null;
    const t = r.pick(kind === 'any' || kind === 'approx' ? own : [...own, ...own, ...(kind.startsWith('list:list') ? WINDOW.T!.filter((t) => !/^(min|max)\(/.test(t)) : WINDOW.T!)]), at = / OVER (KEYFRAME|KEY|PEERS)/.exec(t)!, exactOrder = at[1] !== 'PEERS';
    if (exactOrder && c.scope.key === null) return null;
    const by = r.chance(0.6) ? [r.pick(ORDERED), ...(r.chance(0.2) ? [r.pick(ORDERED)] : [])].map((k) => this.expr(k, { ...inner, depth: r.int(2) })) : [], order: string[] = [];
    let numeric = false;
    if (r.chance(0.7) || exactOrder) {
      const keys = r.int(3);
      if (!exactOrder && (keys === 1 || r.chance(0.3))) { const k = r.pick(['int', 'date', 'ts', 'float', 'dec']); numeric = k !== 'ts'; order.push(this.sortKey(this.expr(k, { ...inner, depth: 0 }))); if (k === 'date') numeric = false; }
      else for (let i = 0; i < keys; i++) order.push(this.sortKey(this.expr(r.pick(ORDERED), { ...inner, depth: r.int(2) })));
      if (exactOrder) for (const k of c.scope.key!) order.push(this.sortKey(k));
    }
    let frame = '';
    if (at[1] === 'KEYFRAME' && r.chance(0.7)) frame = this.frame(['ROWS', 'ROWS', 'GROUPS', 'RANGE'], false);
    else if (at[1] === 'PEERS' && order.length > 0 && r.chance(0.4) && !/rank|cume/.test(t)) frame = this.frame(['GROUPS', 'RANGE'], order.length === 1 && numeric);
    this.use('window');
    const spec = [by.length > 0 ? `PARTITION BY ${by.join(', ')}` : '', order.length > 0 ? `ORDER BY ${order.join(', ')}` : '', frame].filter((x) => x !== '').join(' ');
    const body = this.fill(t.slice(0, at.index) + t.slice(at.index + at[0].length), kind, inner), m = /^\((.*)\)$/s.exec(body), text = m !== null && /IGNORE|FILTER|[<]/.test(t) ? m[1]! : body, cmp = / (<=|<) /.exec(t);
    if (cmp !== null) { const i = text.lastIndexOf(cmp[0]); return `(${text.slice(0, i)} OVER (${spec})${text.slice(i)})`; }
    return `${text} OVER (${spec})`;
  }
  private frame(units: readonly string[], offsets: boolean): string {
    const { r } = this, unit = r.pick(units);
    this.use(`${unit} frame`);
    const bound = (i: number): string => ['UNBOUNDED PRECEDING', `${r.range(0, 4)} PRECEDING`, 'CURRENT ROW', `${r.range(0, 4)} FOLLOWING`, 'UNBOUNDED FOLLOWING'][i]!, plain = unit === 'RANGE' && !offsets;
    let a = r.pick(plain ? [0, 2] : [0, 1, 1, 2, 3]), b = r.pick(plain ? [2, 4] : [1, 2, 3, 3, 4]);
    if (a > b) [a, b] = [b, a];
    if (b === 0) b = 2; if (a === 4) a = 2;
    return r.chance(0.15) && a < 3 ? `${unit} ${bound(a)}` : `${unit} BETWEEN ${bound(a)} AND ${bound(b)}`;
  }
  private sortKey(e: string): string { return e + this.r.pick(['', '', ' DESC', ' ASC', ' NULLS FIRST', ' DESC NULLS LAST', ' DESC NULLS FIRST', ' ASC NULLS LAST']); }

  // ------------------------------------------------------------------------------------------------------ subqueries
  private inner(c: Ctx, kinds: readonly string[] | null, single: boolean): Subquery { return this.query({ outer: c.scope, kinds, level: 2, single }); }
  private scalarSubquery(kind: string, c: Ctx): string { this.use('scalar subquery'); return `(${this.inner(c, [kind === 'approx' ? 'float' : kind], true).sql})`; }
  private predicate(c: Ctx): string {
    const { r } = this, k = r.pick(['int', 'int', 'str', 'date', 'dec']), left = (): string => this.expr(k, { ...c, depth: 1 });
    switch (r.int(5)) {
      case 0: this.use('EXISTS'); return `${r.chance(0.4) ? 'NOT ' : ''}EXISTS (${this.inner(c, null, false).sql})`;
      case 1: case 2: this.use('IN subquery'); return `${left()} ${r.chance(0.4) ? 'NOT ' : ''}IN (${this.inner(c, [k], false).sql})`;
      case 3: this.use('ANY/ALL'); return `${left()} ${r.pick(['=', '<', '>', '<>', '>='])} ${r.pick(['ANY', 'ALL'])} (${this.inner(c, [k], false).sql})`;
      default: return `${left()} ${r.pick(['=', '<', '>='])} ${this.scalarSubquery(k, c)}`;
    }
  }

  // -------------------------------------------------------------------------------------------------------- relations
  private table(name: string): Table { return this.tables.find((x) => x.name === name)!; }
  private base(names?: readonly string[]): { rel: Rel; alias: string } {
    const { r } = this, t = names === undefined ? r.weighted(this.tables.map((x) => [x.name === 'nums' ? 5 : x.name === 'empty' || x.name === 'one' ? 1 : x.name === 'big' ? 2 : 3, x] as const)) : this.table(r.pick(names)), alias = this.name('t');
    return { rel: { sql: `${t.name}${r.pick([' ', ' AS '])}${alias}`, cols: t.columns, key: ['id'], rows: t.rows }, alias };
  }
  private relation(outer: Scope | null, level: number): { rel: Rel; alias: string } {
    const { r } = this;
    if (this.ctes.length > 0 && r.chance(0.5)) { const c = r.pick(this.ctes), alias = this.name('t'); this.use('CTE'); return { rel: { ...c.rel, sql: `${c.name} AS ${alias}` }, alias }; }
    const what = r.weighted([[60, 'base'], [level < 2 ? 18 : 4, 'query'], [4, 'values'], [4, 'series'], [4, 'unnest']] as const);
    if (what === 'base' || this.budget < 0) return this.base();
    const alias = this.name('t');
    if (what === 'query') { this.use('derived table'); const s = this.query({ outer, kinds: null, level: level + 1, single: false }); return { rel: { ...s, sql: `(${s.sql}) AS ${alias}` }, alias }; }
    if (what === 'series') { this.use('table function'); return { rel: { sql: `${r.pick(['generate_series', 'range'])}(${r.range(-2, 1)}, ${r.range(0, 9)}${r.chance(0.4) ? `, ${r.pick([1, 2, 3])}` : ''}) AS ${alias}(n)`, cols: [{ name: 'n', kind: 'int' }], key: ['n'], rows: 6 }, alias }; }
    if (what === 'unnest') { this.use('unnest'); const k = r.pick(['int', 'str', 'date']); return { rel: { sql: `UNNEST(${this.build(`list:${k}`, { scope: { cols: [], key: null, outer: null }, depth: 1, sub: false, correlate: false })}) AS ${alias}(u)`, cols: [{ name: 'u', kind: k }], key: null, rows: 3 }, alias }; }
    this.use('VALUES');
    const kinds = ['int', ...Array.from({ length: r.range(1, 3) }, () => r.pick(ELEMENTS))], rows = r.range(1, 6);
    return { rel: { sql: `(VALUES ${Array.from({ length: rows }, (_, i) => `(${kinds.map((k, j) => (j === 0 ? String(i) : this.literal(k))).join(', ')})`).join(', ')}) AS ${alias}(${kinds.map((_, j) => `w${j}`).join(', ')})`, cols: kinds.map((k, j) => ({ name: `w${j}`, kind: k })), key: ['w0'], rows }, alias };
  }
  private condition(left: Scope, right: Scope): string {
    const { r } = this, both: Scope = { cols: [...left.cols, ...right.cols], key: null, outer: null }, c: Ctx = { scope: both, depth: 1, sub: false, correlate: false };
    const side = (s: Scope, k: string): string | null => { const x = this.columns(k, s); return x.length === 0 ? null : r.pick(x).ref; };
    const equal = (op: string): string => { for (let i = 0; i < 8; i++) { const k = r.pick(['int', 'int', 'int', 'str', 'str', 'date', 'dec', 'float', 'bool', 'ts']), a = side(left, k), b = side(right, k); if (a !== null && b !== null) return `${r.chance(0.15) && k === 'int' ? `${a} + 1` : a} ${op} ${b}`; } return 'true'; };
    const parts: string[] = [];
    const shape = r.int(10);
    if (shape < 7) { this.use('equi join'); parts.push(equal(r.chance(0.08) ? 'IS NOT DISTINCT FROM' : '=')); if (r.chance(0.25)) parts.push(equal('=')); }
    if (shape >= 6 && shape < 9) { this.use('range join'); parts.push(equal(r.pick(['<', '>', '<=', '>=']))); if (r.chance(0.3)) parts.push(equal(r.pick(['<', '>']))); }
    if (shape === 9) parts.push(r.pick(['true', 'false', this.expr('bool', c)]));
    if (r.chance(0.2)) parts.push(this.expr('bool', c));
    return parts.join(r.chance(0.05) ? ' OR ' : ' AND ');
  }
  /** What follows FROM, and the columns it gives. */
  private from(outer: Scope | null, level: number): { sql: string; scope: Scope; rows: number } {
    const { r } = this;
    const open = ({ rel, alias }: { rel: Rel; alias: string }): Scope => ({ cols: rel.cols.map((c) => ({ ref: `${alias}.${c.name}`, kind: c.kind })), key: rel.key?.map((k) => `${alias}.${k}`) ?? null, outer: null });
    if (r.chance(0.05) && level < 2) {
      this.use('USING/NATURAL');
      const names = ['nums', 'times', 'nested', 'empty', 'one', 'big'], common = r.pick(['i32', 'i32', 'id', 's', 'sv']), pick = common === 's' ? ['nums', 'times', 'one'] : common === 'sv' ? ['nums', 'nested', 'one', 'big'] : names, a = this.base(pick), b = this.base(pick), sa = open(a), sb = open(b), kind = r.pick(['JOIN', 'LEFT JOIN', 'RIGHT JOIN', 'FULL JOIN']);
      const natural = r.chance(0.4), k = common === 'id' ? 'int' : common === 'i32' ? 'int' : 'str';
      if (natural) {
        const x = this.name('t'), y = this.name('t'), extra = this.tables.find((t) => a.rel.sql.startsWith(`${t.name} `))!.columns.at(-1)!;
        return { sql: `(SELECT id AS k1, ${common} AS j FROM ${a.rel.sql}) AS ${x} NATURAL ${kind} (SELECT id AS k2, ${common} AS j${extra.name === common ? '' : ''} FROM ${b.rel.sql}) AS ${y}`, scope: { cols: [{ ref: `${x}.k1`, kind: 'int' }, { ref: `${y}.k2`, kind: 'int' }, ...(kind === 'FULL JOIN' ? [] : [{ ref: 'j', kind: k }]), { ref: `${y}.j`, kind: k }, { ref: `${x}.j`, kind: k }], key: [`${x}.k1`, `${y}.k2`], outer }, rows: 300 };
      }
      return { sql: `${a.rel.sql} ${kind} ${b.rel.sql} USING (${common})`, scope: { cols: [...sa.cols, ...sb.cols, { ref: common, kind: k }, { ref: common, kind: k }], key: [...sa.key!, ...sb.key!], outer }, rows: 300 };
    }
    const first = this.relation(outer, level);
    let sql = first.rel.sql, scope = open(first), rows = first.rel.rows;
    const joins = r.weighted([[55, 0], [32, 1], [level < 2 ? 10 : 2, 2]]);
    for (let i = 0; i < joins; i++) {
      if (r.chance(0.1) && !/RIGHT|FULL/.test(sql)) {
        const lists = scope.cols.filter((c) => c.kind.startsWith('list:') && !c.kind.startsWith('list:list'));
        if (lists.length > 0 && r.chance(0.6)) { const l = r.pick(lists), a = this.name('t'); this.use('unnest'); this.use('lateral'); rows *= 2; sql += `${r.pick([' CROSS JOIN ', ' CROSS JOIN ', ', '])}${r.chance(0.05) ? 'LATERAL ' : ''}UNNEST(${l.ref}) AS ${a}(u)`; scope = { cols: [...scope.cols, { ref: `${a}.u`, kind: l.kind.slice(5) }], key: null, outer: null }; continue; }
        this.use('lateral');
        const a = this.name('t'), s = this.query({ outer: scope, kinds: null, level: 2, single: false, lateral: true });
        rows *= Math.min(10, s.rows);
        sql += `${r.pick([' CROSS JOIN LATERAL', ' LEFT JOIN LATERAL', ' JOIN LATERAL'])} (${s.sql}) AS ${a}`;
        if (!/CROSS JOIN LATERAL \($/.test(sql) && !sql.includes(`CROSS JOIN LATERAL (${s.sql}) AS ${a}`)) sql += ' ON true';
        scope = { cols: [...scope.cols, ...s.cols.map((c) => ({ ref: `${a}.${c.name}`, kind: c.kind }))], key: null, outer: null };
        continue;
      }
      const other = this.relation(null, Math.max(level, 1));
      if (rows * other.rel.rows > 9000) break;
      const right = open(other), kind = r.weighted([[30, 'JOIN'], [20, 'LEFT JOIN'], [12, 'RIGHT JOIN'], [12, 'FULL JOIN'], [6, 'CROSS JOIN'], [3, ','], [6, 'LEFT SEMI JOIN'], [4, 'RIGHT SEMI JOIN'], [6, 'LEFT ANTI JOIN'], [4, 'RIGHT ANTI JOIN']] as const);
      rows = /SEMI|ANTI/.test(kind) ? Math.max(rows, other.rel.rows) : kind === ',' || kind === 'CROSS JOIN' ? rows * other.rel.rows : Math.ceil(rows * other.rel.rows / 3);
      this.use(kind === ',' ? 'CROSS JOIN' : kind);
      const both: Scope = { cols: [...scope.cols, ...right.cols], key: scope.key !== null && right.key !== null ? [...scope.key, ...right.key] : null, outer: null };
      sql += kind === ',' ? `, ${other.rel.sql}` : kind === 'CROSS JOIN' ? ` CROSS JOIN ${other.rel.sql}` : ` ${kind} ${other.rel.sql} ON ${this.condition(scope, right)}`;
      scope = /^LEFT (SEMI|ANTI)/.test(kind) ? scope : /^RIGHT (SEMI|ANTI)/.test(kind) ? right : both;
      if ((kind === ',' || kind === 'CROSS JOIN') && joins > 1) break;
    }
    return { sql, scope: { ...scope, outer }, rows };
  }

  // ---------------------------------------------------------------------------------------------------------- queries
  private query(o: { outer: Scope | null; kinds: readonly string[] | null; level: number; single: boolean; lateral?: boolean }): Subquery {
    const { r } = this, saved = this.ctes;
    let prefix = '';
    if (o.level < 2 && r.chance(o.level === 0 ? 0.2 : 0.06)) prefix = this.withClause(o.level);
    const kinds = o.kinds ?? Array.from({ length: r.range(1, o.level === 0 ? 5 : 3) }, () => r.pick(COLUMN_KINDS));
    let s: Subquery;
    if (r.chance(o.level < 2 ? 0.1 : 0.03) && this.budget > 0 && !o.single) {
      const own = o.kinds === null ? kinds.map((k) => (sortable(k) || k === 'approx' ? (k === 'approx' ? 'float' : k) : 'int')) : kinds, a = this.select({ ...o, kinds: own, part: true }), n = r.chance(0.2) ? 2 : 1, op = (): string => r.pick(['UNION ALL', 'UNION ALL', 'UNION', 'UNION', 'INTERSECT', 'EXCEPT', 'INTERSECT ALL', 'EXCEPT ALL']);
      let sql = a.sql, last = '';
      for (let i = 0; i < n; i++) { last = op(); this.use(last); const b = this.select({ ...o, kinds: own, part: true }); sql = `${n > 1 && i > 0 ? `(${sql})` : sql} ${last} ${b.sql}`; }
      s = { sql, cols: a.cols, key: last.endsWith('ALL') || a.cols.some((c) => !sortable(c.kind)) ? null : a.cols.map((c) => c.name), ordered: false, rows: a.rows * (n + 1) };
      s = this.finish(s, o, s.cols);
    } else {
      const x = this.select({ ...o, kinds });
      s = x.done ? x : this.finish(x, o, x.cols);
    }
    this.ctes = saved;
    return { ...s, sql: prefix + s.sql };
  }
  /** ORDER BY and LIMIT. The rows that are kept are certain. */
  private finish(s: Subquery, o: { single: boolean; level: number }, cols: readonly Out[]): Subquery {
    const { r } = this, certain = s.key !== null && s.key.every((k) => cols.some((c) => c.name === k)), sorted = cols.every((c) => sortable(c.kind));
    if (o.single && s.key !== null && s.key.length === 0) return s;
    if (!certain && !sorted) return o.single ? { ...s, sql: this.oneRow(s, cols) } : s;
    if (!o.single && !r.chance(o.level === 0 ? 0.5 : 0.25)) return s;
    this.use('ORDER BY');
    const first = cols.filter((c) => sortable(c.kind)), keys = r.shuffle(first).slice(0, r.int(3)).map((c) => c.name), all = [...new Set([...keys, ...(certain ? s.key! : cols.map((c) => c.name))])], n = all.length;
    let sql = `${s.sql} ORDER BY ${all.map((k) => this.sortKey(r.chance(0.1) ? String(cols.findIndex((c) => c.name === k) + 1) : k)).join(', ')}`;
    if (n === 0) return s;
    if (o.single) return { ...s, sql: `${sql} LIMIT 1`, ordered: true };
    if (r.chance(0.6)) { this.use('LIMIT'); sql += ` LIMIT ${r.pick([0, 1, 2, 3, 5, 10, 20])}`; }
    if (r.chance(0.2)) { this.use('OFFSET'); sql += ` OFFSET ${r.pick([0, 1, 2, 7, 100])}`; }
    return { ...s, sql, ordered: true };
  }
  private oneRow(s: Rel, cols: readonly Out[]): string { const a = this.name('t'); return `SELECT ${sortable(cols[0]!.kind) ? `max(${a}.${cols[0]!.name})` : `CASE WHEN count(*) > 0 THEN NULL END`} FROM (${s.sql}) AS ${a}`; }
  private withClause(level: number): string {
    const { r } = this, parts: string[] = [];
    let recursive = false;
    this.ctes = [...this.ctes];
    for (let i = r.range(1, 2); i > 0; i--) {
      const name = this.name('cte');
      if (r.chance(0.3)) {
        recursive = true; this.use('recursive CTE');
        const t = r.chance(0.4) ? this.base(['nums', 'one', 'times', 'nested']) : null, end = r.range(2, 9), distinct = r.chance(0.3), k = r.pick(['str', 'int', 'dec']), c0: Ctx = { scope: { cols: t === null ? [] : t.rel.cols.map((c) => ({ ref: `${t.alias}.${c.name}`, kind: c.kind })), key: null, outer: null }, depth: 1, sub: false, correlate: false };
        const start = `SELECT ${r.range(0, 3)} AS n, ${this.expr(k, c0)} AS v${t === null ? '' : ` FROM ${t.rel.sql} WHERE ${t.alias}.id < 6`}`, c1: Ctx = { scope: { cols: [{ ref: 'n', kind: 'int' }, { ref: 'v', kind: k }], key: null, outer: null }, depth: 1, sub: false, correlate: false };
        const type = { str: 'VARCHAR', int: 'BIGINT', dec: 'DECIMAL(10,2)' }[k]!;
        parts.push(`${name} AS (${start.replace(/, (.*) AS v/s, (_, e: string) => `, TRY_CAST(${e} AS ${type}) AS v`)} ${distinct ? 'UNION' : 'UNION ALL'} SELECT n + 1, TRY_CAST(${this.expr(k, c1)} AS ${type}) FROM ${name} WHERE n < ${end}${r.chance(0.3) ? ` AND ${this.expr('bool', c1)}` : ''})`);
        this.ctes.push({ name, rel: { sql: name, cols: [{ name: 'n', kind: 'int' }, { name: 'v', kind: k }], key: null, rows: t === null ? end : end * 6 } });
        continue;
      }
      this.use('CTE');
      const s = this.query({ outer: null, kinds: null, level: level + 1, single: false }), renamed = r.chance(0.2) ? s.cols.map((_, j) => `x${j}`) : null;
      parts.push(`${name}${renamed === null ? '' : `(${renamed.join(', ')})`} AS (${s.sql})`);
      this.ctes.push({ name, rel: renamed === null ? s : { ...s, cols: s.cols.map((c, j) => ({ ...c, name: renamed[j]! })), key: s.key?.map((k) => renamed[s.cols.findIndex((c) => c.name === k)] ?? k) ?? null } });
    }
    return `WITH ${recursive || r.chance(0.05) ? 'RECURSIVE ' : ''}${parts.join(', ')} `;
  }
  private select(o: { outer: Scope | null; kinds: readonly string[]; level: number; single: boolean; lateral?: boolean; part?: boolean }): Subquery & { readonly done?: boolean } {
    const { r } = this;
    if (o.outer === null && r.chance(0.02)) { const cols = o.kinds.map((k, i) => ({ name: `c${i}`, kind: k })), c: Ctx = { scope: { cols: [], key: null, outer: null }, depth: 3, sub: true, correlate: false }; return { sql: `SELECT ${o.kinds.map((k, i) => `${this.expr(k, c)} AS c${i}`).join(', ')}`, cols, key: [], ordered: false, rows: 1 }; }
    const { sql: from, scope, rows } = this.from(o.outer, o.level), ctx: Ctx = { scope, depth: o.level === 0 ? 3 : 2, sub: o.level < 2, correlate: o.outer !== null };
    const where = o.lateral === true || o.outer !== null || r.chance(0.55) ? ` WHERE ${this.where(ctx, o)}` : '', names = o.kinds.map((_, i) => `c${i}`), cols = names.map((n, i) => ({ name: n, kind: o.kinds[i]! }));
    const list = (es: readonly string[]): string => es.map((e, i) => `${e}${r.chance(0.7) ? ' AS' : ''} ${names[i]!}`).join(', ');
    // Aggregation.
    if (r.chance(0.3) || (o.single && (o.outer !== null || r.chance(0.7)))) {
      this.use('aggregation');
      const n = o.single ? 0 : r.weighted([[2, 0], [5, 1], [3, 2], [1, 3]]), keys = Array.from({ length: n }, () => { const k = r.weighted([[10, r.pick(ELEMENTS)], [1, r.pick(['tz', 'time', 'bin', 'dur', 'iv', 'list:int', 'struct:pair', 'list:str'])]]); return { ref: this.expr(k, { ...ctx, depth: r.int(3), sub: false, correlate: false }), kind: k }; }).filter((k) => /\w\.\w/.test(k.ref) || /^j$|^i32$/.test(k.ref));
      const distinctKeys = keys.filter((k, i) => keys.findIndex((x) => x.ref === k.ref) === i), refs = distinctKeys.map((k) => k.ref);
      let by = '', sets = false;
      if (refs.length > 0) {
        const shape = r.int(12);
        if (shape === 0) { by = ` GROUP BY ROLLUP(${refs.join(', ')})`; this.use('ROLLUP'); sets = true; }
        else if (shape === 1) { by = ` GROUP BY CUBE(${refs.join(', ')})`; this.use('CUBE'); sets = true; }
        else if (shape === 2) { by = ` GROUP BY GROUPING SETS((${refs.join(', ')}), (${refs[0]!})${r.chance(0.6) ? ', ()' : ''}${r.chance(0.3) ? `, (${refs.at(-1)!})` : ''})`; this.use('GROUPING SETS'); sets = true; }
        else if (shape === 3 && refs.length > 1) { by = ` GROUP BY ${refs[0]!}, ROLLUP(${refs.slice(1).join(', ')})`; this.use('ROLLUP'); sets = true; }
        else { by = ` GROUP BY ${refs.join(', ')}`; this.use('GROUP BY'); }
      }
      // Aggregates that later expressions build on.
      const agg: Ctx = { ...ctx, special: 'agg' }, aggs: Col[] = [];
      for (const k of [...o.kinds, 'int']) { const a = this.aggregate(k, agg); if (a !== null) aggs.push({ ref: a, kind: k }); }
      if (sets && r.chance(0.6)) { this.use('grouping()'); aggs.push({ ref: `grouping(${r.pick(refs)})`, kind: 'int' }); }
      const over: Scope = { cols: [...distinctKeys, ...distinctKeys, ...aggs], key: !sets && refs.length > 0 && distinctKeys.every((k) => sortable(k.kind)) ? refs : null, outer: null }, special = r.chance(0.15) && o.level < 2 ? 'window' as const : undefined;
      if (special !== undefined) this.use('window over aggregates');
      const items = o.kinds.map((k) => this.expr(k, { scope: over, depth: r.int(3), sub: false, correlate: false, special }));
      const having = r.chance(0.2) ? ` HAVING ${this.expr('bool', { scope: over, depth: 1, sub: o.level < 1 && r.chance(0.2), correlate: false })}` : '';
      if (having !== '') this.use('HAVING');
      const key = refs.length === 0 ? [] : over.key !== null && refs.every((x) => items.includes(x)) ? refs.map((x) => names[items.indexOf(x)]!) : null;
      return { sql: `SELECT ${list(items)} FROM ${from}${where}${by}${having}`, cols, key, ordered: false, rows: refs.length === 0 ? 1 : Math.min(rows, 100) };
    }
    const windowed = r.chance(0.18) && !(o.outer !== null && o.level > 1 && r.chance(0.8)), c: Ctx = { ...ctx, depth: r.range(0, ctx.depth), special: windowed ? 'window' : undefined };
    let items = o.kinds.map((k) => (k === 'int' && r.chance(0.15) && scope.key !== null ? r.pick(scope.key) : this.expr(k, c)));
    let qualify = '';
    if (windowed && r.chance(0.3)) { const w = this.window('bool', c) ?? this.window('int', c); if (w !== null) { this.use('QUALIFY'); qualify = ` QUALIFY ${/^\(/.test(w) ? w : `${w} IS NOT NULL`}`; } }
    const unnest = !windowed && !o.single && r.chance(0.05);
    if (unnest) { const i = r.int(items.length), k = o.kinds[i]!; if (sortable(k) && !k.startsWith('list')) { this.use('unnest'); items = items.map((e, j) => (j === i ? `unnest(${this.expr(`list:${k}`, { ...c, depth: 1, special: undefined })})` : e)); return { sql: `SELECT ${list(items)} FROM ${from}${where}`, cols, key: null, ordered: false, rows: rows * 2 }; } }
    if (!windowed && r.chance(0.1) && o.kinds.every((k) => k !== 'approx' && k !== 'any' && !k.startsWith('map'))) { this.use('DISTINCT'); return { sql: `SELECT DISTINCT ${list(items)} FROM ${from}${where}`, cols, key: o.kinds.every(sortable) ? names : null, ordered: false, rows }; }
    if (!windowed && !o.single && o.part !== true && r.chance(0.03) && scope.key !== null) { this.use('DISTINCT ON'); const on = this.expr(r.pick(['int', 'str', 'date']), { ...c, depth: 0 }); return { sql: `SELECT DISTINCT ON (${on}) ${list(items)} FROM ${from}${where} ORDER BY ${[on, ...scope.key.map((k) => this.sortKey(k))].join(', ')}`, cols, key: null, ordered: false, done: true, rows }; }
    const at = scope.key?.map((k) => items.indexOf(k)) ?? [-1], key = at.every((i) => i >= 0) ? at.map((i) => names[i]!) : null;
    // Sorting by columns that are not selected.
    if (o.level === 0 && o.part !== true && qualify === '' && key === null && scope.key !== null && !windowed && r.chance(0.35)) {
      this.use('ORDER BY'); this.use('ORDER BY other columns');
      const more = Array.from({ length: r.int(3) }, () => this.sortKey(this.expr(r.pick(ORDERED), { ...c, depth: r.int(2), sub: false })));
      let sql = `SELECT ${list(items)} FROM ${from}${where} ORDER BY ${[...more, ...scope.key.map((k) => this.sortKey(k))].join(', ')}`;
      if (r.chance(0.6)) { this.use('LIMIT'); sql += ` LIMIT ${r.pick([0, 1, 2, 3, 5, 10, 20])}`; }
      if (r.chance(0.2)) { this.use('OFFSET'); sql += ` OFFSET ${r.pick([0, 1, 2, 7, 100])}`; }
      return { sql, cols, key: null, ordered: true, done: true, rows };
    }
    return { sql: `SELECT ${list(items)} FROM ${from}${where}${qualify}`, cols, key, ordered: false, rows };
  }
  private where(c: Ctx, o: { outer: Scope | null; level: number; lateral?: boolean }): string {
    const { r } = this, parts: string[] = [];
    if (o.outer !== null && r.chance(o.lateral === true ? 0.8 : 0.5)) {
      for (let i = 0; i < 6; i++) { const k = r.pick(['int', 'int', 'str', 'date', 'dec']), a = this.columns(k, c.scope), b = this.columns(k, o.outer); if (a.length > 0 && b.length > 0) { this.use('correlated'); parts.push(`${r.pick(a).ref} ${r.chance(0.8) ? '=' : r.pick(['<', '>', '<>'])} ${r.pick(b).ref}`); break; } }
    }
    if (parts.length === 0 || r.chance(0.5)) parts.push(this.expr('bool', { ...c, depth: r.int(c.depth + 1), correlate: c.correlate && r.chance(0.4) }));
    return parts.join(' AND ');
  }

  make(): Query {
    const { r } = this;
    if (r.chance(0.06)) this.params = [];
    let s = this.query({ outer: null, kinds: null, level: 0, single: false }), sql = s.sql;
    // Some of the expressions with parameters were not used.
    const used = this.params === null ? [] : [...new Set([...sql.matchAll(/\$(\d+)/g)].map((m) => Number(m[1])))];
    if (this.params !== null) { sql = sql.replaceAll(/\$(\d+)/g, (_, n: string) => `$${used.indexOf(Number(n)) + 1}`); this.params = used.map((n) => this.params![n - 1]!); }
    if (this.params !== null && this.params.length > 0) {
      this.use('parameters');
      const p = this.name('p'), types = r.chance(0.7) ? `(${this.params.map((x) => x.type).join(', ')})` : '';
      this.before.push(`PREPARE ${p}${types} AS ${sql}`); this.after.push(`DEALLOCATE ${p}`);
      sql = `EXECUTE ${p}(${this.params.map((x) => x.value).join(', ')})`;
    } else if (r.chance(0.04)) { this.use('view'); const v = this.name('view'); this.before.push(`CREATE OR REPLACE VIEW ${v} AS ${sql}`); this.after.push(`DROP VIEW ${v}`); sql = `SELECT * FROM ${v}`; s = { ...s, ordered: false }; }
    else if (r.chance(0.1)) { this.use('column names'); sql = sql.replace(/^SELECT (.*)$/s, (all) => all); }
    return { sql, before: this.before, after: this.after, ordered: s.ordered, features: this.features, cfg: this.lambdas ? { 'sql_parser.dialect': 'DuckDB' } : {} };
  }
}
