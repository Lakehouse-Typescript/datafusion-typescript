// Ported from Apache DataFusion's catalog/information_schema.rs and expr/logical_plan/information_schema.rs (Apache-2.0).
/* The schema `information_schema`, which describes the session, and the rows of the SHOW statements. */
import { RecordBatch } from '../arrow/batch.ts';
import { DataType as D, Field, type Schema, typeToString } from '../arrow/datatype.ts';
import { like } from '../arrow/like.ts';
import { type Raw, Scalar, Vector, maskToIndices, toVector } from '../arrow/vector.ts';
import { DataSourceExec, MemorySource } from '../exec/source.ts';
import { type PartitionStream, StreamingTableExec } from '../exec/stream.ts';
import { type Native, type Signature, type TypeClass, type TypeSignature, TIMEZONE_WILDCARD, native, nativeName, verifyArguments } from '../functions/signature.ts';
import type { AggregateFunction, FunctionDoc, ScalarFunction, WindowFunction } from '../functions/types.ts';
import { type ExtensionType, fieldTypeName } from '../logical/extension-types.ts';
import type { ShowKind } from '../logical/plan.ts';
import type { TableRef } from '../logical/schema.ts';
import type { ExecutionPlan, SessionState } from '../physical/plan.ts';
import { planErr } from '../util/errors.ts';
import type { CatalogProvider, SchemaProvider } from './catalog.ts';
import { INFO } from './info-schemas.ts';
import type { TableProvider } from './provider.ts';
import { StreamingTable } from './streaming.ts';

export const INFORMATION_SCHEMA = 'information_schema';
type Row = readonly Raw[];
function toBatch(s: Schema, rows: readonly Row[]): RecordBatch { return new RecordBatch(s, s.fields.map((f, i) => Vector.from(f.type, rows.map((r) => r[i]!))), rows.length); }

/** The tables of `information_schema`: their columns and how to find the rows. */
const TABLES: Readonly<Record<string, readonly [Schema, (o: Scope) => Row[] | Promise<Row[]>]>> = {
  tables: [INFO.tables, tableRows], views: [INFO.views, (o) => viewRows(o)], columns: [INFO.columns, (o) => columnRows(o)],
  df_settings: [INFO.verboseSettings, ({ state }) => settingRows(state, null)], schemata: [INFO.schemata, (o) => schemaRows(o)],
  routines: [INFO.routines, routineRows], parameters: [INFO.parameters, parameterRows],
};
/** What to describe: all catalogs, or one. */
interface Scope { readonly state: SessionState; readonly catalog: string | null; /** Whether `information_schema` lists itself. */ readonly itself: boolean }
function catalogsOf({ state, catalog }: Scope): (readonly [string, CatalogProvider])[] {
  if (catalog === null) return [...state.catalogs];
  const c = state.catalogs.get(catalog);
  if (c === undefined) throw planErr(`catalog '${catalog}' not found`);
  return [[catalog, c]];
}
const schemasOf = (c: CatalogProvider): (readonly [string, SchemaProvider])[] => c.schemaNames().flatMap((n) => { const s = n === INFORMATION_SCHEMA ? undefined : c.schema(n); return s === undefined ? [] : [[n, s] as const]; });
async function eachTable(o: Scope, f: (catalog: string, schema: string, name: string, table: TableProvider) => Row[]): Promise<Row[]> {
  const out: Row[] = [];
  for (const [c, catalog] of catalogsOf(o)) for (const [s, schema] of schemasOf(catalog)) for (const n of await schema.tableNames()) { const t = await schema.table(n); if (t !== undefined) out.push(...f(c, s, n, t)); }
  return out;
}
const TYPES = { base: 'BASE TABLE', view: 'VIEW', temporary: 'LOCAL TEMPORARY' };
async function tableRows(o: Scope): Promise<Row[]> {
  const out: Row[] = [];
  for (const [c] of catalogsOf(o)) {
    out.push(...await eachTable({ ...o, catalog: c }, (_, s, n, t) => [[c, s, n, TYPES[t.type ?? 'base']]]));
    if (o.itself) out.push(...Object.keys(TABLES).map((n) => [c, INFORMATION_SCHEMA, n, 'VIEW']));
  }
  return out;
}
const viewRows = (o: Scope): Promise<Row[]> => eachTable(o, (c, s, n, t) => [[c, s, n, t.definition ?? null]]);
const columnRows = (o: Scope): Promise<Row[]> => eachTable(o, (c, s, n, t) => t.schema.fields.map((f, i) => fullColumn([c, s, n], f, i, o.state.extensionTypes)));
const schemaRows = (o: Scope): Row[] => catalogsOf(o).flatMap(([c, catalog]) => schemasOf(catalog).map(([n, s]) => [c, n, s.owner ?? null, null, null, null, null]));
function settingRows({ config }: SessionState, name: string | null): Row[] {
  const all = config.entries();
  return (name === null ? all.sort((a, b) => (a.name < b.name ? -1 : 1)) : all.filter((e) => e.name === name)).map((e) => [e.name, e.value, e.description]);
}

const nullable = (f: Field): string => (f.nullable ? 'YES' : 'NO');
/** Digits, their base, and the scale of a numeric type. */
function precisionOf({ type: t }: Field): [number | null, number | null, number | null] {
  switch (t.kind) {
    case 'Int8': case 'UInt8': return [8, 2, null];
    case 'Int16': case 'UInt16': return [16, 2, null];
    case 'Int32': case 'UInt32': return [32, 2, null];
    case 'Float16': return [15, 2, null];
    case 'Float32': case 'Float64': return [24, 2, null];
    case 'Decimal128': return [t.precision, 10, t.scale];
    default: return [null, null, null];
  }
}
type Known = ReadonlyMap<string, ExtensionType>;
function fullColumn(table: readonly string[], f: Field, i: number, known: Known): Row {
  const k = f.type.kind, bytes = k === 'Utf8' || k === 'Binary' ? 2147483647 : k === 'LargeUtf8' || k === 'LargeBinary' ? 9223372036854775807n : null;
  return [...table, f.name, i, null, nullable(f), fieldTypeName(f, known), null, bytes, ...precisionOf(f), null, null];
}

type AnyFunction = ScalarFunction | AggregateFunction | WindowFunction;
/** A way to call a function: names of the argument types, and of the result where it is known. */
interface Overload { readonly args: readonly string[]; readonly returns: string | null }
interface Described { readonly name: string; readonly signature: Signature; readonly doc: FunctionDoc | undefined; readonly kind: 'SCALAR' | 'AGGREGATE' | 'WINDOW'; readonly overloads: () => readonly Overload[] }

/** A logical type with the physical types to try for it. */
interface Example { readonly name: string; readonly types: readonly Field['type'][] }
const examplesOf = (n: Native): Example => ({ name: n.native, types: [n.castFor(D.Null), n.castFor(D.LargeUtf8)] });
const exampleOf = (t: Field['type']): Example => {
  const name = nativeName(t);
  return name === 'String' || name === 'Binary' ? examplesOf(native[name]) : { name, types: [t.kind === 'Date64' ? D.Date32 : t] };
};
function classExamples(c: TypeClass): Example[] {
  if (typeof c !== 'string') return [examplesOf(c)];
  switch (c) {
    case 'Any': return [];
    case 'Timestamp': return [D.Timestamp('Nanosecond', null), D.Timestamp('Nanosecond', TIMEZONE_WILDCARD)].map(exampleOf);
    case 'Time': return [exampleOf(D.Time64('Nanosecond'))];
    case 'Interval': return [exampleOf(D.Interval('DayTime'))];
    case 'Duration': return [exampleOf(D.Duration('Nanosecond'))];
    case 'Integer': return [exampleOf(D.Int64)];
    case 'Float': return [exampleOf(D.Float64)];
    case 'Decimal': return [exampleOf(D.Decimal128(38, 10))];
    case 'Numeric': return [D.Float64, D.Int64, D.Decimal128(38, 10)].map(exampleOf);
    case 'Binary': return [exampleOf(D.Binary)];
  }
}
const combinations = <T>(lists: readonly (readonly T[])[]): T[][] => lists.reduce<T[][]>((all, l) => all.flatMap((a) => l.map((x) => [...a, x])), [[]]);
const repeat = <T>(x: T, n: number): T[] => Array.from({ length: n }, () => x);
/** Some argument lists that the signature stands for. */
function examples(s: TypeSignature): Example[][] {
  switch (s.kind) {
    case 'exact': return [s.types.map(exampleOf)];
    case 'oneOf': return s.options.flatMap(examples);
    case 'uniform': return s.types.map((t) => repeat(exampleOf(t), s.count));
    case 'coercible': return combinations(s.params.map((p) => [...new Map([p.to, ...p.from].flatMap(classExamples).map((e) => [e.name, e])).values()]));
    case 'variadic': return s.types.map((t) => [exampleOf(t)]);
    case 'numeric': return classExamples('Numeric').map((e) => repeat(e, s.count));
    case 'string': return [repeat(examplesOf(native.String), s.count)];
    default: return [];
  }
}
function overloadsOf(f: AnyFunction, returned: (fields: readonly Field[]) => Field): Overload[] {
  const lists = examples(f.signature.types), found = new Map<string, Overload>();
  if (lists.length === 0) return [{ args: [], returns: null }];
  for (const l of lists) {
    const args = l.map((e) => e.name), returns = new Set<string | null>();
    for (const types of combinations(l.map((e) => e.types))) {
      try { returns.add(nativeName(returned(verifyArguments(f, types.map((t, i) => new Field(`arg_${i}`, t)))).type)); } catch { /* These types do not fit. */ }
    }
    if (returns.size === 0) returns.add(null);
    for (const r of returns) found.set(JSON.stringify([args, r]), { args, returns: r });
  }
  return [...found.values()].sort((a, b) => compareLists(a.args, b.args) || compareText(a.returns, b.returns));
}
const compareText = (a: string | null, b: string | null): number => (a === b ? 0 : a === null || (b !== null && a < b) ? -1 : 1);
function compareLists(a: readonly string[], b: readonly string[]): number {
  for (let i = 0; i < a.length && i < b.length; i++) if (a[i] !== b[i]) return a[i]! < b[i]! ? -1 : 1;
  return a.length - b.length;
}
function functionsOf({ functions: r }: SessionState): Described[] {
  const of = <F extends AnyFunction>(t: { names(): readonly string[]; get(name: string): F | undefined }, kind: Described['kind'], returned: (f: F, fields: readonly Field[]) => Field): Described[] =>
    t.names().map((name) => { const f = t.get(name)!; return { name, signature: f.signature, doc: f.doc, kind, overloads: () => overloadsOf(f, (fields) => returned(f, fields)) }; });
  return [
    ...of(r.scalar, 'SCALAR', (f, fields) => { const a = { fields, types: fields.map((x) => x.type), scalars: fields.map(() => null) }; return f.returnField?.(a) ?? new Field(f.name, f.returnType(a)); }),
    ...of(r.aggregate, 'AGGREGATE', (f, fields) => f.returnField?.(fields) ?? new Field(f.name, f.returnType(fields.map((x) => x.type)))),
    ...of(r.window, 'WINDOW', (f, fields) => f.returnField(fields, f.name)),
  ];
}
function routineRows({ state }: Scope): Row[] {
  const c = state.config.get('catalog.default_catalog'), s = state.config.get('catalog.default_schema');
  const row = (name: string, fixed: boolean, type: string | null, kind: string, doc?: FunctionDoc): Row => [c, s, name, c, s, name, 'FUNCTION', fixed, type, kind, doc?.description ?? null, doc?.syntax ?? null];
  return [
    ...functionsOf(state).flatMap((f) => [...new Set(f.overloads().map((o) => o.returns))].map((t) => row(f.name, f.signature.volatility === 'immutable', t, f.kind, f.doc))),
    ...state.functions.table.names().map((n) => row(n, false, 'TABLE', 'TABLE')),
  ];
}
function parameterRows({ state }: Scope): Row[] {
  const c = state.config.get('catalog.default_catalog'), s = state.config.get('catalog.default_schema');
  return functionsOf(state).flatMap((f) => {
    const names = argumentNames(f.doc), many = f.signature.types.kind === 'variadic' || f.signature.types.kind === 'variadicAny';
    return f.overloads().flatMap((o, id): Row[] => {
      const row = (i: number, mode: string, name: string | null, type: string, variadic: boolean): Row => [c, s, f.name, i, mode, name, type, null, variadic, id & 255];
      return [...o.args.map((t, i) => row(i + 1, 'IN', names[i] ?? null, t, many)), ...(o.returns === null ? [] : [row(1, 'OUT', null, o.returns, false)])];
    });
  });
}
/** Names of the parameters, taken from the example of a call. */
function argumentNames(doc: FunctionDoc | undefined): readonly string[] {
  if (doc?.args !== undefined) return doc.args;
  const inner = /\((.*)\)/s.exec(doc?.syntax ?? '')?.[1] ?? '';
  return inner.replace(/[[\]]/g, '').split(',').map((x) => x.trim()).filter((x) => x !== '' && x !== '...');
}
function functionRows(state: SessionState, pattern: string | null): RecordBatch {
  const b = toBatch(INFO.functions, functionsOf(state).flatMap((f) => {
    const names = argumentNames(f.doc);
    return f.overloads().map((o): Row => [f.name, o.returns, o.args.map((_, i) => names[i] ?? null), o.args, f.kind, f.doc?.description ?? null, f.doc?.syntax ?? null]);
  }));
  return pattern === null ? b : b.take(maskToIndices(toVector(like(b.columns[0]!, Scalar.utf8(pattern), b.numRows, false, false), b.numRows)));
}

/** What `information_schema` resolves to when the session has it switched on. */
export class InformationSchema implements SchemaProvider {
  private readonly scope: Scope;
  /** Covers all catalogs unless one is given. */
  constructor(state: SessionState, catalog: string | null = null) { this.scope = { state, catalog, itself: true }; }
  tableNames(): readonly string[] { return Object.keys(TABLES); }
  table(name: string): TableProvider | undefined {
    const n = name.toLowerCase(), t = Object.hasOwn(TABLES, n) ? TABLES[n] : undefined;
    return t === undefined ? undefined : new StreamingTable(t[0], [streamOf(t[0], () => t[1](this.scope))]);
  }
}
const streamOf = (schema: Schema, rows: () => Row[] | Promise<Row[]>): PartitionStream => ({ schema, async *open() { yield toBatch(schema, await rows()); } });

const rowsPlan = (b: RecordBatch): ExecutionPlan => new DataSourceExec(new MemorySource([[b]], b.schema));
/** Plans SHOW and DESCRIBE. */
export async function planShow(what: ShowKind, state: SessionState): Promise<ExecutionPlan> {
  const scope: Scope = { state, catalog: null, itself: state.config.bool('catalog.information_schema') };
  switch (what.k) {
    case 'tables': return new StreamingTableExec(INFO.tables, [streamOf(INFO.tables, () => tableRows(scope))]);
    case 'describe': return rowsPlan(describe(what.schema, state.extensionTypes));
    case 'columns': {
      const name = state.resolve(what.table), { schema: s } = await tableNamed(state, name), at = [name.catalog!, name.schema!, name.table];
      if (what.detail === 'describe') return rowsPlan(describe(s, state.extensionTypes));
      return rowsPlan(what.detail === 'full' ? toBatch(INFO.columns, s.fields.map((f, i) => fullColumn(at, f, i, state.extensionTypes))) : toBatch(INFO.basicColumns, s.fields.map((f) => [...at, f.name, fieldTypeName(f, state.extensionTypes), nullable(f)])));
    }
    case 'createTable': { const r = state.resolve(what.table); return rowsPlan(toBatch(INFO.views, [[r.catalog, r.schema, r.table, (await tableNamed(state, r)).definition ?? null]])); }
    case 'variables': {
      const name = what.name === 'timezone' || what.name === 'time.zone' ? 'datafusion.execution.time_zone' : what.name, rows = settingRows(state, name);
      if (name !== null && rows.length === 0 && !name.startsWith('datafusion.runtime.')) throw planErr(`'${name}' is not a variable which can be viewed with 'SHOW'`);
      return rowsPlan(what.verbose ? toBatch(INFO.verboseSettings, rows) : toBatch(INFO.settings, rows));
    }
    case 'functions': return rowsPlan(functionRows(state, what.filter));
  }
}
const describe = (s: Schema, known: Known): RecordBatch => toBatch(INFO.describe, s.fields.map((f) => [f.name, fieldTypeName(f, known), nullable(f)]));
async function tableNamed(state: SessionState, name: TableRef): Promise<TableProvider> {
  const t = await state.findTable(name);
  if (t === null) throw planErr(`table '${name}' not found`);
  return t;
}
