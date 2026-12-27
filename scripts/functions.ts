/* Writes src/api/functions.ts: a typed function for every built-in SQL function, with its documentation. Run it with `node scripts/functions.ts`. */
import { writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { FunctionRegistry } from '../src/functions/registry.ts';
import type { FunctionDoc } from '../src/functions/types.ts';

/*
 * `name arg:Type ... -> Result`. A result is a type, `=arg` for the type of an argument, `[]` after it for an array of it,
 * or `^arg` for the type of an array's elements. The result can be null if an argument can, and always with `?` at the end.
 */
const SCALAR = `
abs x:Num -> =x
acos x:Num -> number
acosh x:Num -> number
array_add a:List b:List -> number[]
array_any_value a:List -> ^a?
array_append a:List element:Any -> =a!
array_avg a:List -> number?
array_compact a:List -> =a
array_dims a:List -> number[]?
array_distance a:List b:List -> number?
array_distinct a:List -> =a
array_element a:List index:Int -> ^a?
array_except a:List b:List -> =a
array_has a:List element:Any -> boolean?
array_has_all a:List b:List -> boolean?
array_has_any a:List b:List -> boolean?
array_intersect a:List b:List -> =a
array_length a:List dimension?:Int -> number?
array_max a:List -> ^a?
array_min a:List -> ^a?
array_ndims a:List -> number?
array_normalize a:List -> number[]?
array_pop_back a:List -> =a
array_pop_front a:List -> =a
array_position a:List element:Any index?:Int -> number?
array_positions a:List element:Any -> number[]
array_prepend element:Any a:List -> =a!
array_product a:List -> number?
array_remove a:List element:Any -> =a
array_remove_all a:List element:Any -> =a
array_remove_n a:List element:Any max:Int -> =a
array_repeat element:Any count:Int -> =element[]
array_replace a:List from:Any to:Any -> =a
array_replace_all a:List from:Any to:Any -> =a
array_replace_n a:List from:Any to:Any max:Int -> =a
array_resize a:List size:Int value?:Any -> =a
array_reverse a:List -> =a
array_scale a:List factor:Num -> number[]
array_slice a:List begin:Int end:Int stride?:Int -> =a
array_sort a:List order?:Text nullsOrder?:Text -> =a
array_subtract a:List b:List -> number[]
array_sum a:List -> number?
array_to_string a:List delimiter:Text nullString?:Text -> string
array_union a:List b:List -> =a!
arrays_zip ...arrays:List -> Record<string, any>[]
arrow_cast x:Any type:Text -> any
arrow_field x:Any -> Record<string, any>
arrow_metadata x:Any key?:Text -> any
arrow_try_cast x:Any type:Text -> any
arrow_typeof x:Any -> string!
ascii str:Text -> number
asin x:Num -> number
asinh x:Num -> number
atan x:Num -> number
atan2 y:Num x:Num -> number
atanh x:Num -> number
bit_length str:Text -> number
btrim str:Text trimStr?:Text -> string
cardinality a:Any -> number
cast_to_type x:Any reference:Any -> =reference?
cbrt x:Num -> number
ceil x:Num -> =x
character_length str:Text -> number
chr code:Int -> string
concat ...values:Any -> string!
concat_ws separator:Text ...values:Any -> string
contains str:Text search:Text -> boolean
cos x:Num -> number
cosh x:Num -> number
cosine_distance a:List b:List -> number?
cot x:Num -> number
current_date -> Date
current_time -> string
date_bin width:Span value:When origin?:When -> =value
date_part part:Text value:Any -> number
date_trunc precision:Text value:When -> =value
decode value:Text format:Text -> Uint8Array
degrees x:Num -> number
digest value:Bytes algorithm:Text -> Uint8Array
empty a:List -> boolean
encode value:Bytes format:Text -> string
ends_with str:Text substr:Text -> boolean
exp x:Num -> number
factorial x:Int -> number
file_row_index -> number
find_in_set str:Text strlist:Text -> number
floor x:Num -> =x
from_unixtime seconds:Int timezone?:Text -> Date
gcd x:Int y:Int -> number
initcap str:Text -> string
inner_product a:List b:List -> number?
input_file_name -> string
isnan x:Num -> boolean
iszero x:Num -> boolean
lcm x:Int y:Int -> number
left str:Text n:Int -> string
levenshtein a:Text b:Text -> number
ln x:Num -> number
log base:Num x?:Num -> number
log10 x:Num -> number
log2 x:Num -> number
lower str:Text -> string
lpad str:Text n:Int padding?:Text -> string
ltrim str:Text trimStr?:Text -> string
make_date year:Int month:Int day:Int -> Date
make_time hour:Int minute:Int second:Int -> string
md5 value:Bytes -> string
nanvl x:Num y:Num -> number
now -> Date
nullif value:Any other:Any -> =value?
octet_length str:Bytes -> number
overlay str:Text replacement:Text position:Int count?:Int -> string
pi -> number
power base:Num exponent:Num -> number
radians x:Num -> number
random -> number
regexp_count str:Text regexp:Text start?:Int flags?:Text -> number
regexp_instr str:Text regexp:Text start?:Int n?:Int flags?:Text subexpr?:Int -> number
regexp_like str:Text regexp:Text flags?:Text -> boolean
regexp_match str:Text regexp:Text flags?:Text -> string[]?
regexp_replace str:Text regexp:Text replacement:Text flags?:Text -> string
repeat str:Text n:Int -> string
replace str:Text substr:Text replacement:Text -> string
reverse str:Text -> string
right str:Text n:Int -> string
round x:Num decimalPlaces?:Int -> =x
rpad str:Text n:Int padding?:Text -> string
rtrim str:Text trimStr?:Text -> string
sha224 value:Bytes -> Uint8Array
sha256 value:Bytes -> Uint8Array
sha384 value:Bytes -> Uint8Array
sha512 value:Bytes -> Uint8Array
signum x:Num -> number
sin x:Num -> number
sinh x:Num -> number
split_part str:Text delimiter:Text position:Int -> string
sqrt x:Num -> number
starts_with str:Text substr:Text -> boolean
string_to_array str:Text delimiter:Text nullStr?:Text -> (string | null)[]
strpos str:Text substr:Text -> number
struct ...values:Any -> Record<string, any>
substr str:Text start:Int length?:Int -> string
substr_index str:Text delimiter:Text count:Int -> string
tan x:Num -> number
tanh x:Num -> number
timezone zone:Text value:When -> Date
to_char value:Any format:Text -> string?
to_date value:Any ...formats:Text -> Date
to_hex x:Int -> string
to_local_time value:When -> Date
to_time value:Any ...formats:Text -> string
to_timestamp value:Any ...formats:Text -> Date
to_timestamp_micros value:Any ...formats:Text -> Date
to_timestamp_millis value:Any ...formats:Text -> Date
to_timestamp_nanos value:Any ...formats:Text -> Date
to_timestamp_seconds value:Any ...formats:Text -> Date
to_unixtime value:Any ...formats:Text -> number
translate str:Text from:Text to:Text -> string
trunc x:Num decimalPlaces?:Int -> =x
try_cast_to_type x:Any reference:Any -> =reference?
union_extract union:Any field:Text -> any
union_tag union:Any -> string
upper str:Text -> string
uuid -> string
version -> string
with_metadata x:Any ...keysAndValues:Text -> =x
`;
const AGGREGATE = `
any_value x:Any -> =x?
approx_distinct x:Any -> number!
approx_median x:Num -> number?
arg_max x:Any key:Any -> =x?
arg_min x:Any key:Any -> =x?
array_agg x:Any -> =x[]?
avg x:Sum -> =x?
bit_and x:Int -> number?
bit_or x:Int -> number?
bit_xor x:Int -> number?
bool_and x:Bool -> boolean?
bool_or x:Bool -> boolean?
corr y:Num x:Num -> number?
covar_pop y:Num x:Num -> number?
covar_samp y:Num x:Num -> number?
first_value x:Any -> =x?
grouping x:Any -> number!
last_value x:Any -> =x?
max x:Any -> =x?
median x:Num -> =x?
min x:Any -> =x?
mode x:Any -> =x?
nth_value x:Any n:Int -> =x?
regr_avgx y:Num x:Num -> number?
regr_avgy y:Num x:Num -> number?
regr_count y:Num x:Num -> number!
regr_intercept y:Num x:Num -> number?
regr_r2 y:Num x:Num -> number?
regr_slope y:Num x:Num -> number?
regr_sxx y:Num x:Num -> number?
regr_sxy y:Num x:Num -> number?
regr_syy y:Num x:Num -> number?
stddev x:Num -> number?
stddev_pop x:Num -> number?
string_agg x:Text delimiter:Text -> string?
sum x:Sum -> =x?
var x:Num -> number?
var_pop x:Num -> number?
`;
const WINDOW = `
cume_dist -> number
dense_rank -> number
ntile buckets:Int -> number
percent_rank -> number
rank -> number
row_number -> number
`;
/** Functions whose types do not fit the notation. */
const OWN: Record<string, string> = {
  coalesce: `export const coalesce = <const A extends readonly [Any, ...Any[]]>(...values: A): Expr<Coalesced<A>> => call('coalesce', values);`,
  nvl: `export const nvl = <const A extends Any, const B extends Any>(value: A, fallback: B): Expr<Coalesced<[A, B]>> => call('nvl', [value, fallback]);`,
  nvl2: `export const nvl2 = <const A extends Any, const B extends Any>(value: Any, ifNotNull: A, ifNull: B): Expr<ValueIn<A> | ValueIn<B>> => call('nvl2', [value, ifNotNull, ifNull]);`,
  greatest: `export const greatest = <const A extends readonly [Any, ...Any[]]>(...values: A): Expr<ValueIn<A[number]>> => call('greatest', values);`,
  least: `export const least = <const A extends readonly [Any, ...Any[]]>(...values: A): Expr<ValueIn<A[number]>> => call('least', values);`,
  make_array: `export const makeArray = <const A extends readonly Any[]>(...values: A): Expr<ValueIn<A[number]>[]> => call('make_array', values);`,
  named_struct: `export const namedStruct = <const F extends Readonly<Record<string, Any>>>(members: F): Expr<Flat<{ -readonly [K in keyof F]: ValueIn<F[K]> }>> => call('named_struct', Object.entries(members).flat());`,
  get_field: `export const getField = (value: Expr, ...path: readonly [string | number, ...(string | number)[]]): Expr => call('get_field', [value, ...path]);`,
  map: `export const map = <const K extends Any, const V extends Any>(keys: readonly K[] | Expr<readonly ValueIn<K>[] | null>, values: readonly V[] | Expr<readonly ValueIn<V>[] | null>): Expr<Map<ValueIn<K>, ValueIn<V>>> => call('map', [arrayOf(keys), arrayOf(values)]);`,
  array_concat: `export const arrayConcat = <const A extends readonly List[]>(...arrays: A): Expr<NonNullable<ValueIn<A[number]>>> => call('array_concat', [...arrays]);`,
  flatten: `export const flatten = <const X extends List>(array: X): Expr<(NonNullable<Item<X>> extends readonly (infer E)[] ? E : Item<X>)[] | Nulls<X>> => call('flatten', [array]);`,
  generate_series: `export const generateSeries = <const X extends Any>(start: X, stop?: Any, step?: Any): Expr<NonNullable<ValueIn<X>>[] | null> => call('generate_series', [start, stop, step]);`,
  range: `export const range = <const X extends Any>(start: X, stop?: Any, step?: Any): Expr<NonNullable<ValueIn<X>>[] | null> => call('range', [start, stop, step]);`,
  map_entries: `export const mapEntries = <const M extends Expr>(map: M): Expr<{ key: Entry<M>[0]; value: Entry<M>[1] | null }[] | Nulls<M>> => call('map_entries', [map]);`,
  map_extract: `export const mapExtract = <const M extends Expr>(map: M, key: Any): Expr<(Entry<M>[1] | null)[] | Nulls<M>> => call('map_extract', [map, key]);`,
  map_keys: `export const mapKeys = <const M extends Expr>(map: M): Expr<Entry<M>[0][] | Nulls<M>> => call('map_keys', [map]);`,
  map_values: `export const mapValues = <const M extends Expr>(map: M): Expr<(Entry<M>[1] | null)[] | Nulls<M>> => call('map_values', [map]);`,
  array_transform: `export const arrayTransform = <A extends List, const R extends Any>(array: A, change: (element: Expr<Item<A>>, index: Expr<number>) => R): Expr<ValueIn<R>[] | Nulls<A>> => higher('array_transform', array, change);`,
  array_filter: `export const arrayFilter = <A extends List>(array: A, keep: (element: Expr<Item<A>>, index: Expr<number>) => Expr<boolean | null>): Expr<ValueIn<A>> => higher('array_filter', array, keep);`,
  array_any_match: `export const arrayAnyMatch = <A extends List>(array: A, test: (element: Expr<Item<A>>, index: Expr<number>) => Expr<boolean | null>): Expr<boolean | null> => higher('array_any_match', array, test);`,
  array_first: `export const arrayFirst = <A extends List>(array: A, test: (element: Expr<Item<A>>, index: Expr<number>) => Expr<boolean | null>): Expr<Item<A> | null> => higher('array_first', array, test);`,
  count: `export const count = (x: Any = 1): Expr<number> => aggregate('count', [x]);
/**
 * Counts distinct non-null values with \`count(DISTINCT x)\`. The same as \`count(x).distinct()\`.
 */
export const countDistinct = (x: Any): Expr<number> => aggregate('count', [x]).distinct();`,
  approx_percentile_cont: `export const approxPercentileCont = <const X extends Num>(x: X, percentile: number, centroids?: number): Expr<number | null> => within('approx_percentile_cont', x, [percentile, centroids]);`,
  approx_percentile_cont_with_weight: `export const approxPercentileContWithWeight = <const X extends Num>(x: X, weight: Num, percentile: number, centroids?: number): Expr<number | null> => within('approx_percentile_cont_with_weight', x, [weight, percentile, centroids]);`,
  percentile_cont: `export const percentileCont = <const X extends Num>(x: X, percentile: number): Expr<ValueIn<X> | null> => within('percentile_cont', x, [percentile]);`,
  lag: `export function lag<const X extends Any>(x: X, offset?: number): Expr<ValueIn<X> | null>;\nexport function lag<const X extends Any, const D extends Any>(x: X, offset: number, otherwise: D): Expr<ValueIn<X> | ValueIn<D>>;\nexport function lag(x: Any, offset = 1, otherwise: Any = null): Expr { return window('lag', [x, offset, otherwise]); }`,
  lead: `export function lead<const X extends Any>(x: X, offset?: number): Expr<ValueIn<X> | null>;\nexport function lead<const X extends Any, const D extends Any>(x: X, offset: number, otherwise: D): Expr<ValueIn<X> | ValueIn<D>>;\nexport function lead(x: Any, offset = 1, otherwise: Any = null): Expr { return window('lead', [x, offset, otherwise]); }`,
};
const RESERVED: Record<string, string> = { var: 'variance' };
const camel = (s: string): string => RESERVED[s] ?? s.replace(/_([a-z0-9])/g, (_, c: string) => c.toUpperCase());
const PLACES: Record<string, string> = { a: 'array', b: 'other', x: 'value' };

const registry = new FunctionRegistry();
const docOf = (d: FunctionDoc | undefined, more = ''): string => {
  // Links between pages of the original's documentation lead nowhere here.
  const text = `${d?.description.trim() ?? ''}${more}`.replace(/[^.]*\]\((?!https?:)[^)]*\)\./g, '').replaceAll('*/', '*\u200b/').split('\n').map((l) => l.trimEnd());
  while (text.length > 1 && text.at(-1) === '') text.pop();
  const sql = d === undefined ? [] : ['', 'SQL:', '```sql', ...d.syntax.split('\n'), '```'];
  return `/**\n${[...text, ...sql].map((l) => ` * ${l}`.trimEnd()).join('\n')}\n */`;
};
function define(line: string, call: string): string {
  const [head, result] = line.split(' -> ') as [string, string], [name, ...parts] = head.trim().split(' ') as [string, ...string[]];
  const args = parts.map((p) => { const [, rest, id, optional, type] = /^(\.\.\.)?(\w+)(\?)?:(\w+)$/.exec(p)!; return { id: PLACES[id!] ?? id!, key: id!, rest: rest !== undefined, optional: optional !== undefined, type: type! }; });
  const r = /^([=^])?(.*?)(\[\])?([?!])?$/.exec(result)!, [, how, base, , end] = r, whole = result.replace(/[?!]$/, ''), of = how === undefined ? null : base!;
  const nullable = end === undefined, generic = (a: { key: string; optional: boolean; rest: boolean }): boolean => of === a.key || (nullable && !a.optional && !a.rest);
  const letters = new Map<string, string>(), free = 'XYZUVW';
  for (const a of args) if (generic(a)) letters.set(a.key, free[letters.size]!);
  const params = args.map((a) => a.rest ? `...${a.id}: readonly ${a.type}[]` : `${a.id}${a.optional ? '?' : ''}: ${letters.get(a.key) ?? a.type}`).join(', ');
  const types = args.filter((a) => letters.has(a.key)).map((a) => `const ${letters.get(a.key)!} extends ${a.type}`).join(', ');
  const nulls = nullable ? [...letters].filter(([k]) => how !== '=' || k !== of || whole.endsWith('[]')).map(([, l]) => `Nulls<${l}>`) : end === '?' ? ['null'] : [];
  const value = of === null ? whole : how === '^' ? `Item<${letters.get(of)!}>` : whole.endsWith('[]') ? `ValueIn<${letters.get(of)!}>[]` : end === '!' ? `NonNullable<ValueIn<${letters.get(of)!}>>` : `ValueIn<${letters.get(of)!}>`;
  const passed = `[${args.map((a) => (a.rest ? `...${a.id}` : a.id)).join(', ')}]`;
  return `export const ${camel(name)} = ${types === '' ? '' : `<${types}>`}(${params}): Expr<${[value, ...nulls].join(' | ')}> => ${call}('${name}', ${passed});`;
}
const nameOf = (line: string): string => line.split(' ')[0]!;
const out: string[] = [], known = new Set<string>();
function section(title: string, spec: string, call: string, table: { all(): readonly { readonly name: string; readonly doc?: FunctionDoc }[] }, own: readonly string[], more = ''): void {
  const docs = new Map(table.all().map((f) => [f.name, f.doc]));
  out.push(`// ---- ${title} ----`);
  for (const [name, text] of [...spec.trim().split('\n').filter((l) => l !== '').map((l) => [nameOf(l), define(l, call)] as const), ...own.map((n) => [n, OWN[n]!] as const)].sort((a, b) => (a[0] < b[0] ? -1 : 1))) {
    known.add(name);
    out.push(docOf(docs.get(name), more), text);
  }
}
const keys = Object.keys(OWN), has = (t: { get(n: string): unknown }) => (n: string): boolean => t.get(n) !== undefined;
const windows = ['lag', 'lead'], higher = keys.filter(has(registry.higherOrder)), aggregates = keys.filter((n) => registry.aggregate.get(n) !== undefined), scalars = keys.filter((n) => !windows.includes(n) && !higher.includes(n) && !aggregates.includes(n));
section('functions of one row', SCALAR, 'call', registry.scalar, scalars);
section('functions of arrays that take a function', '', 'higher', registry.higherOrder, higher);
section('aggregates', AGGREGATE, 'aggregate', registry.aggregate, aggregates);
section('window functions', WINDOW, 'window', registry.window, windows, '\n\nNeeds a window: call `.over(...)` on the result.');
export const missing = [...registry.scalar.all(), ...registry.higherOrder.all(), ...registry.aggregate.all(), ...registry.window.all()].map((f) => f.name).filter((n) => !known.has(n));
/** Other names of the functions, except those of functions of arrays that start with `list_`. */
const aliases = [registry.scalar, registry.higherOrder, registry.aggregate, registry.window].flatMap((t) => t.all().flatMap((f) => (f.aliases ?? []).filter((a) => !a.startsWith('list_') && !(a in RESERVED) && camel(a) !== camel(f.name)).map((a) => `export { ${camel(f.name)} as ${camel(a)} };`))).join('\n');
export const text = `// Generated by scripts/functions.ts from Apache DataFusion's documentation (Apache-2.0). Edit the source descriptions to update this file.
/* The built-in SQL functions. */
/* eslint-disable @typescript-eslint/no-explicit-any */
import type { Decimal, Interval } from '../arrow/datatype.ts';
import type { Expr, Literal, ValueIn } from './expr.ts';
import { aggregate, arrayOf, call, higher, window, within } from './calls.ts';
import type { Flat } from './types.ts';

type Text = string | Expr<string | null>;
type Num = number | bigint | Expr<number | Decimal | null>;
type Sum = Num | Expr<Interval | null>;
type Int = number | bigint | Expr<number | null>;
type Bool = boolean | Expr<boolean | null>;
type When = Date | Expr<Date | null>;
type Span = string | Expr<string | null>;
type Bytes = string | Uint8Array | Expr<string | Uint8Array | null>;
type List = readonly Literal[] | Expr<readonly any[] | null>;
type Any = Literal | Expr;
type Nulls<X> = Extract<ValueIn<X>, null>;
/** What the elements of an array stand for. */
type Item<X> = NonNullable<ValueIn<X>> extends readonly (infer E)[] ? E : any;
/** Key and value of a map. */
type Entry<X> = NonNullable<ValueIn<X>> extends ReadonlyMap<infer K, infer V> ? [K, V] : [any, any];
type Coalesced<A extends readonly unknown[]> = A extends readonly [infer Last] ? ValueIn<Last> : A extends readonly [infer First, ...infer Rest] ? NonNullable<ValueIn<First>> | Coalesced<Rest> : ValueIn<A[number]>;

${out.join('\n')}
export { variance as var };
${aliases}
`;
if (process.argv[1] === fileURLToPath(import.meta.url)) {
  if (missing.length > 0) throw new Error(`No types for: ${missing.join(', ')}`);
  writeFileSync(new URL('../src/api/functions.ts', import.meta.url), text);
}
