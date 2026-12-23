// Ported from Apache DataFusion's logical_plan/plan.rs (Apache-2.0).
import { DataType as D, Field, type Metadata, type Schema, debugStr, isList, metaEquals, typeEquals, typeToString } from '../arrow/datatype.ts';
import type { Operator } from '../arrow/coercion.ts';
import { typeUnionCoercion } from '../arrow/coercion.ts';
import type { Scalar } from '../arrow/vector.ts';
import type { TableProvider } from '../catalog/provider.ts';
import { execErr, internalErr, planErr } from '../util/errors.ts';
import type { MetricCategory } from './explain-options.ts';
import { aggregateDeps, type Constraint, depsFromConstraints, extendTargets, joinDeps, projectDeps } from './deps.ts';
import {
  AliasExpr, ColumnExpr, type Expr, GroupingSetExpr, LiteralExpr, SortKey, SubqueryPlan, type VariableExpr, dedupe, exprEquals, exprKey, mapUp, scalarText, some, typeAndMetadata, unaliasNested, walk,
} from './expr.ts';
import { DFSchema, type FunctionalDependency, type QualifiedField, TableRef, refEquals } from './schema.ts';
import { castTo, fieldOf, qualifiedFieldOf, typeOf } from './types.ts';

export type JoinType = 'Inner' | 'Left' | 'Right' | 'Full' | 'LeftSemi' | 'RightSemi' | 'LeftAnti' | 'RightAnti' | 'LeftMark' | 'RightMark';
/** What a query means, as a tree: each node has its `kind`, its `inputs()` and its `schema`, and never changes. `toString()` prints the tree. */
export type LogicalPlan =
  | Projection | Filter | Window | Aggregate | Sort | Join | AsOfJoin | Repartition | Union | TableScan | EmptyRelation | SubqueryNode | SubqueryAlias | Limit | StatementNode
  | Values | Explain | Analyze | Distinct | DistinctOn | Dml | Ddl | CopyTo | Show | Unnest | RecursiveQuery | MaterializedCte | MaterializedCteScan;

const NO_EXPRS: readonly Expr[] = Object.freeze([]);
const NO_INPUTS: readonly LogicalPlan[] = Object.freeze([]);
const lit = (s: string): string => `${s.length}:${s}`;
const list = (es: readonly unknown[]): string => es.join(', ');
/** Row counts are plain numbers. The largest 64-bit one, which is not a safe integer, still prints exactly. */
const MAX_ROWS = 9223372036854775807n, rowsText = (n: number): string => String(n >= 2 ** 63 ? MAX_ROWS : n);

/** Behaviour every node of a logical plan shares. */
export abstract class PlanBase {
  abstract readonly kind: string;
  /** Columns the node produces. */
  abstract readonly schema: DFSchema;
  abstract inputs(): readonly LogicalPlan[];
  /** Expressions evaluated by this node itself. */
  expressions(): readonly Expr[] { return NO_EXPRS; }
  /** The same node over other expressions and inputs, given in the order of `expressions()` and `inputs()`. The schema is worked out again. */
  abstract rebuild(exprs: readonly Expr[], inputs: readonly LogicalPlan[]): LogicalPlan;
  /** The node's own line in a printed plan. */
  abstract label(): string;
  /** What distinguishes this node besides its expressions and inputs. */
  protected identity(): string { return ''; }
  private print: string | null = null;
  /** Text that is equal exactly when two plans are structurally equal. */
  fingerprint(): string {
    return (this.print ??= `${this.kind}(${this.identity()}|${this.expressions().map(exprKey).join(',')}|${this.inputs().map((p) => p.fingerprint()).join(',')})`);
  }
  private nested: readonly SubqueryPlan[] | null = null;
  private below: boolean | null = null;
  subqueries(): readonly SubqueryPlan[] {
    if (this.nested === null) {
      const out: SubqueryPlan[] = [];
      for (const e of this.expressions()) walk(e, (x) => { if ('subquery' in x) out.push(x.subquery); });
      this.nested = out.length === 0 ? NO_QUERIES : out;
    }
    return this.nested;
  }
  anySubqueries(): boolean { return (this.below ??= this.subqueries().length > 0 || this.inputs().some((p) => p.anySubqueries())); }
  /** The plan as indented text, one node a line. */
  displayIndent(withSchema = false): string {
    const out: string[] = [];
    const go = (p: LogicalPlan, depth: number): void => {
      out.push('  '.repeat(depth) + p.label() + (withSchema ? ` [${schemaText(p.schema)}]` : ''));
      for (const q of subqueriesOf(p)) go(new SubqueryNode(q), depth + 1);
      for (const i of p.inputs()) go(i, depth + 1);
    };
    go(this as unknown as LogicalPlan, 0);
    return out.join('\n');
  }
  toString(): string { return this.displayIndent(); }
}
export const schemaText = (s: DFSchema): string => s.fields.map(({ field: f }) => `${f.name}:${typeToString(f.type)}${f.nullable ? ';N' : ''}`).join(', ');
const NO_QUERIES: readonly SubqueryPlan[] = [];
/** Queries nested in the expressions of one node. */
export const subqueriesOf = (p: LogicalPlan): readonly SubqueryPlan[] => p.subqueries();
/** Whether a plan has queries nested in expressions anywhere. */
export const hasSubqueries = (p: LogicalPlan): boolean => p.anySubqueries();

const fieldsOf = (es: readonly Expr[], s: DFSchema): QualifiedField[] => es.map((e) => qualifiedFieldOf(e, s));
/** Position of the input column an expression passes through unchanged. */
export function passthrough(e: Expr, s: DFSchema): number | null {
  if (e.kind === 'alias') return passthrough(e.expr, s);
  if (e.kind !== 'column') return null;
  const i = s.matching(e.relation, e.name);
  return i.length === 0 ? null : i[0]!;
}

export class Projection extends PlanBase {
  readonly kind = 'projection';
  readonly exprs: readonly Expr[];
  readonly input: LogicalPlan;
  readonly schema: DFSchema;
  constructor(exprs: readonly Expr[], input: LogicalPlan, schema?: DFSchema) {
    super();
    this.exprs = exprs;
    this.input = input;
    if (schema === undefined) {
      const s = input.schema, deps = s.deps.length === 0 ? [] : projectDeps(s.deps, exprs.map((e) => passthrough(e, s) ?? -1), exprs.length);
      schema = new DFSchema(fieldsOf(exprs, s), s.metadata, deps).checkNames();
    } else if (schema.length !== exprs.length) throw planErr(`Projection has mismatch between number of expressions (${exprs.length}) and number of fields in schema (${schema.length})`);
    this.schema = schema;
  }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  override expressions(): readonly Expr[] { return this.exprs; }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): Projection { return new Projection(e, i[0]!); }
  label(): string { return `Projection:${this.exprs.map((e) => ` ${e}`).join(',')}`; }
}

const boolish = (k: Field['type']): boolean => k.kind === 'Boolean' || k.kind === 'Null' || (k.kind === 'Dictionary' && boolish(k.value));
export function firstWindow(e: Expr): Expr | null { let w: Expr | null = null; walk(e, (x) => { if (w !== null) return false; if (x.kind === 'window') w = x; return w === null; }); return w; }
export function noWindowFunctions(e: Expr, clause: string): void {
  const w = firstWindow(e);
  if (w !== null) throw planErr(`Window function calls are not allowed in ${clause}: '${w}'`);
}
export class Filter extends PlanBase {
  readonly kind = 'filter';
  readonly predicate: Expr;
  readonly input: LogicalPlan;
  constructor(predicate: Expr, input: LogicalPlan) {
    super();
    noWindowFunctions(predicate, 'filter predicates');
    let t = null;
    try { t = typeOf(predicate, input.schema); } catch { /* reported when the plan is analysed */ }
    if (t !== null && !boolish(t)) throw planErr(`Cannot create filter with non-boolean predicate '${predicate}' returning ${typeToString(t)}`);
    this.predicate = unaliasNested(predicate);
    this.input = input;
  }
  get schema(): DFSchema { return this.input.schema; }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  override expressions(): readonly Expr[] { return [this.predicate]; }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): Filter { return new Filter(e[0]!, i[0]!); }
  label(): string { return `Filter: ${this.predicate}`; }
}

function checkNesting(es: readonly Expr[]): void {
  for (const e of es) walk(e, (outer) => {
    if (outer.kind !== 'aggregate' && outer.kind !== 'window') return;
    for (const c of outer.children()) walk(c, (inner) => {
      const m = outer.kind === 'aggregate' ? (inner.kind === 'aggregate' ? 'Aggregate function calls cannot be nested' : inner.kind === 'window' ? 'Aggregate function calls cannot contain window function calls' : null)
        : inner.kind === 'window' ? 'Window function calls cannot be nested' : null;
      if (m !== null) throw planErr(`${m}: '${inner}' is nested inside '${outer}'`);
    });
  });
}
export class Window extends PlanBase {
  readonly kind = 'window';
  readonly exprs: readonly Expr[];
  readonly input: LogicalPlan;
  readonly schema: DFSchema;
  constructor(exprs: readonly Expr[], input: LogicalPlan) {
    super();
    checkNesting(exprs);
    this.exprs = exprs;
    this.input = input;
    const s = input.schema, fields = [...s.fields, ...fieldsOf(exprs, s)], deps: FunctionalDependency[] = [...extendTargets(s.deps, fields.length)];
    exprs.forEach((e, i) => {
      if (e.kind === 'window' && 'window' in e.func) {
        if (e.filter !== null) throw planErr(`FILTER clause can only be used with aggregate window functions. Found in '${e}'`);
        if (e.func.window.name === 'row_number' && e.partitionBy.length === 0) deps.push({ source: [s.length + i], target: fields.map((_, j) => j), nullable: false, single: true });
      }
    });
    this.schema = new DFSchema(fields, s.metadata, deps).checkNames();
  }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  override expressions(): readonly Expr[] { return this.exprs; }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): Window { return new Window(e, i[0]!); }
  label(): string { return `WindowAggr: windowExpr=[[${list(this.exprs)}]]`; }
}

// ---- GROUP BY ----
export const GROUPING_ID = '__grouping_id';
function setsLimit(n: number): void { if (n > 4096) throw planErr(`The number of grouping_set in grouping_sets exceeds the maximum limit 4096, found ${n}`); }
/** Every set a ROLLUP, CUBE or GROUPING SETS stands for. */
export function expandGroupingSet(g: GroupingSetExpr): (readonly Expr[])[] {
  if (g.type === 'GROUPING SETS') { setsLimit(g.sets.length); return [...g.sets]; }
  const es = g.sets[0]!, n = es.length;
  if (g.type === 'ROLLUP') { setsLimit((n * (n + 1)) / 2 + 1); return Array.from({ length: n + 1 }, (_, i) => es.slice(0, i)); }
  if (n >= 64) throw planErr('The size of the set must be less than 64');
  setsLimit(2 ** n);
  return Array.from({ length: 2 ** n }, (_, m) => es.filter((_e, i) => (m >> i) & 1));
}
/** Combines several grouping sets, or grouping sets next to plain expressions, into a single GROUPING SETS. */
export function mergeGroupingSets(group: readonly Expr[]): readonly Expr[] {
  if (group.length === 1 || !group.some((e) => e.kind === 'groupingSet')) return group;
  const parts = group.map((e): (readonly Expr[])[] => (e.kind === 'groupingSet' ? expandGroupingSet(e) : [[e]]));
  const sets = parts.reduce((l, r) => { setsLimit(l.length * r.length); return l.flatMap((a) => r.map((b) => { if (a.length + b.length > 65535) throw planErr(`The number of group_expression in grouping_set exceeds the maximum limit 65535, found ${a.length + b.length}`); return [...a, ...b]; })); });
  return [new GroupingSetExpr('GROUPING SETS', sets)];
}
/** The distinct expressions a GROUP BY list groups on. */
export function groupColumns(group: readonly Expr[]): Expr[] {
  const g = group[0];
  if (g?.kind === 'groupingSet') { if (group.length > 1) throw planErr('Invalid group by expressions, GroupingSet must be the only expression'); return g.distinct(); }
  return dedupe(group);
}
const maxOrdinal = (group: readonly Expr[]): number => {
  const g = group[0];
  if (g?.kind !== 'groupingSet' || g.type !== 'GROUPING SETS') return 0;
  const m = new Map<string, number>();
  for (const s of g.sets) { const k = s.map(exprKey).join(); m.set(k, (m.get(k) ?? 0) + 1); }
  return Math.max(0, Math.max(0, ...m.values()) - 1);
};
export function groupingIdType(n: number, ordinal: number): Field['type'] { const bits = n + (ordinal === 0 ? 0 : 32 - Math.clz32(ordinal)); return bits <= 8 ? D.UInt8 : bits <= 16 ? D.UInt16 : bits <= 32 ? D.UInt32 : D.UInt64; }

/** Key columns of grouping sets: null in rows of a set without them, and followed by a number that tells the sets apart. */
const setFields = (keys: readonly QualifiedField[], group: readonly Expr[]): QualifiedField[] => [
  ...keys.map((f) => ({ qualifier: f.qualifier, field: f.field.withNullable(true) })), { qualifier: null, field: new Field(GROUPING_ID, groupingIdType(keys.length, maxOrdinal(group)), false) },
];

export class Aggregate extends PlanBase {
  readonly kind = 'aggregate';
  readonly group: readonly Expr[];
  readonly aggs: readonly Expr[];
  readonly input: LogicalPlan;
  readonly schema: DFSchema;
  /** With a schema given, its fields are taken over and only the dependencies among them are found out again. */
  constructor(input: LogicalPlan, group: readonly Expr[], aggs: readonly Expr[], known?: DFSchema) {
    super();
    checkNesting([...group, ...aggs]);
    group = mergeGroupingSets(group);
    const s = input.schema, sets = group[0]?.kind === 'groupingSet', keys = groupColumns(group);
    if (group.length === 0 && aggs.length === 0) throw planErr('Aggregate requires at least one grouping or aggregate expression. Aggregate without grouping expressions nor aggregate expressions is logically equivalent to, but less efficient than, VALUES producing single row. Please use VALUES instead.');
    const schema = known ?? new DFSchema([...(sets ? setFields(fieldsOf(keys, s), group) : fieldsOf(keys, s)), ...fieldsOf(aggs, s)], s.metadata).checkNames();
    this.input = input;
    this.group = group;
    this.aggs = aggs;
    this.schema = sets ? schema : schema.withDeps(aggregateDeps(s, keys.map((k) => passthrough(k, s)), schema));
  }
  get hasSets(): boolean { return this.group[0]?.kind === 'groupingSet'; }
  /** Number of leading output columns that are group keys, with the grouping id. */
  get keyCount(): number { return this.schema.length - this.aggs.length; }
  /** The expression behind each output column. */
  outputExprs(): Expr[] { return [...groupColumns(this.group), ...(this.hasSets ? [new ColumnExpr(null, GROUPING_ID)] : []), ...this.aggs]; }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  override expressions(): readonly Expr[] { return [...this.group, ...this.aggs]; }
  protected override identity(): string { return String(this.group.length); }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): Aggregate { const n = this.group.length; return new Aggregate(i[0]!, e.slice(0, n), e.slice(n)); }
  label(): string { return `Aggregate: groupBy=[[${list(this.group)}]], aggr=[[${list(this.aggs)}]]`; }
}
export class Sort extends PlanBase {
  readonly kind = 'sort';
  readonly keys: readonly SortKey[];
  readonly input: LogicalPlan;
  readonly fetch: number | null;
  constructor(keys: readonly SortKey[], input: LogicalPlan, fetch: number | null = null) { super(); this.keys = keys; this.input = input; this.fetch = fetch; }
  get schema(): DFSchema { return this.input.schema; }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  override expressions(): readonly Expr[] { return this.keys.map((k) => k.expr); }
  protected override identity(): string { return this.keys.map((k) => `${k.asc}${k.nullsFirst}`).join() + String(this.fetch); }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): Sort { return new Sort(this.keys.map((k, j) => k.withExpr(e[j]!)), i[0]!, this.fetch); }
  label(): string { return `Sort: ${list(this.keys)}${this.fetch === null ? '' : `, fetch=${rowsText(this.fetch)}`}`; }
}

// ---- joins ----
export type JoinPair = readonly [left: Expr, right: Expr];
const nullable = (fs: readonly QualifiedField[]): QualifiedField[] => fs.map((f) => ({ qualifier: f.qualifier, field: f.field.withNullable(true) }));
function markField(s: DFSchema): QualifiedField {
  const qs: TableRef[] = [];
  for (const { qualifier: q } of s.fields) if (q !== null && !refEquals(q, qs[qs.length - 1] ?? null)) qs.push(q);
  return { qualifier: qs.length === 1 ? qs[0]! : null, field: new Field('mark', D.Boolean, true) };
}
export function joinSchema(l: DFSchema, r: DFSchema, t: JoinType): DFSchema {
  let fields: readonly QualifiedField[];
  switch (t) {
    case 'Inner': fields = [...l.fields, ...r.fields]; break;
    case 'Left': fields = [...l.fields, ...nullable(r.fields)]; break;
    case 'Right': fields = [...nullable(l.fields), ...r.fields]; break;
    case 'Full': fields = [...nullable(l.fields), ...nullable(r.fields)]; break;
    case 'LeftSemi': case 'LeftAnti': fields = l.fields; break;
    case 'RightSemi': case 'RightAnti': fields = r.fields; break;
    case 'LeftMark': fields = [...l.fields, markField(r)]; break;
    case 'RightMark': fields = [...r.fields, markField(l)]; break;
  }
  const meta = t.startsWith('Right') ? { ...l.metadata, ...r.metadata } : { ...r.metadata, ...l.metadata };
  return new DFSchema(fields, meta, joinDeps(l.deps, r.deps, t, l.length)).checkNames();
}
export interface JoinOptions {
  readonly on?: readonly JoinPair[];
  readonly filter?: Expr | null;
  readonly type?: JoinType;
  readonly using?: boolean;
  /** Null keys match each other. */
  readonly nullEqualsNull?: boolean;
  /** NOT IN semantics: a null on the right side removes every row. */
  readonly nullAware?: boolean;
  readonly nullAwareKeys?: number;
}
export class Join extends PlanBase {
  readonly kind = 'join';
  readonly left: LogicalPlan;
  readonly right: LogicalPlan;
  readonly on: readonly JoinPair[];
  readonly filter: Expr | null;
  readonly type: JoinType;
  readonly using: boolean;
  readonly nullEqualsNull: boolean;
  readonly nullAware: boolean;
  readonly nullAwareKeys: number;
  readonly schema: DFSchema;
  constructor(left: LogicalPlan, right: LogicalPlan, o: JoinOptions = {}) {
    super();
    this.left = left; this.right = right; this.on = o.on ?? []; this.filter = o.filter ?? null; this.type = o.type ?? 'Inner'; this.using = o.using ?? false;
    this.nullEqualsNull = o.nullEqualsNull ?? false; this.nullAware = o.nullAware ?? false; this.nullAwareKeys = o.nullAwareKeys ?? 0;
    this.schema = joinSchema(left.schema, right.schema, this.type);
  }
  with(o: JoinOptions & { left?: LogicalPlan; right?: LogicalPlan }): Join {
    return new Join(o.left ?? this.left, o.right ?? this.right, { on: this.on, filter: this.filter, type: this.type, using: this.using, nullEqualsNull: this.nullEqualsNull, nullAware: this.nullAware, nullAwareKeys: this.nullAwareKeys, ...o });
  }
  get isCross(): boolean { return this.on.length === 0 && this.filter === null && this.type === 'Inner'; }
  inputs(): readonly LogicalPlan[] { return [this.left, this.right]; }
  override expressions(): readonly Expr[] { return [...this.on.flat(), ...(this.filter ? [this.filter] : [])]; }
  protected override identity(): string { return `${this.type}${this.on.length}${this.using}${this.nullEqualsNull}${this.nullAware}${this.nullAwareKeys}`; }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): Join {
    return this.with({ left: i[0]!, right: i[1]!, on: this.on.map((_, j) => [e[2 * j]!, e[2 * j + 1]!]), filter: this.filter ? e[2 * this.on.length]! : null });
  }
  label(): string {
    const keys = this.on.map(([l, r]) => `${l} = ${r}`).join(', '), filter = this.filter ? ` Filter: ${this.filter}` : '';
    const na = !this.nullAware ? '' : this.nullAwareKeys <= 1 ? ' null_aware' : ` null_aware(value_keys=${this.nullAwareKeys})`, t = this.isCross ? 'Cross' : this.type;
    return this.using ? `${t} Join: Using ${keys}${filter}${na}` : `${t} Join:${keys !== '' || filter !== '' ? ` ${keys}${filter}` : ''}${na}`;
  }
}
/** The comparison that picks one row on the right for each row on the left. */
export interface AsOfMatch { readonly left: Expr; readonly op: Operator; readonly right: Expr }
export class AsOfJoin extends PlanBase {
  readonly kind = 'asofJoin';
  readonly left: LogicalPlan;
  readonly right: LogicalPlan;
  readonly on: readonly JoinPair[];
  readonly match: AsOfMatch;
  readonly using: boolean;
  readonly schema: DFSchema;
  constructor(left: LogicalPlan, right: LogicalPlan, on: readonly JoinPair[], match: AsOfMatch, using: boolean) {
    super();
    this.left = left; this.right = right; this.on = on; this.match = match; this.using = using;
    const s = joinSchema(left.schema, right.schema, 'Left'), n = left.schema.deps.length;
    this.schema = s.withDeps([...extendTargets(left.schema.deps, s.length), ...s.deps.slice(n)]);
  }
  inputs(): readonly LogicalPlan[] { return [this.left, this.right]; }
  override expressions(): readonly Expr[] { return [...this.on.flat(), this.match.left, this.match.right]; }
  protected override identity(): string { return `${this.on.length}${this.using}${this.match.op}`; }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): AsOfJoin {
    const n = this.on.length;
    return new AsOfJoin(i[0]!, i[1]!, this.on.map((_, j) => [e[2 * j]!, e[2 * j + 1]!]), { left: e[2 * n]!, op: this.match.op, right: e[2 * n + 1]! }, this.using);
  }
  label(): string { const { left, op, right } = this.match; return `AsOf Join: match=[${left} ${op} ${right}], constraint=${this.using ? 'Using' : 'On'}${this.on.length > 0 ? `, on=[${this.on.map(([l, r]) => `${l} = ${r}`).join(', ')}]` : ''}`; }
}

export type Partitioning =
  | { readonly k: 'roundRobin'; readonly n: number }
  | { readonly k: 'hash'; readonly exprs: readonly Expr[]; readonly n: number }
  | { readonly k: 'distributeBy'; readonly exprs: readonly Expr[] }
  | { readonly k: 'range'; readonly keys: readonly SortKey[]; readonly points: readonly (readonly Scalar[])[] };
export class Repartition extends PlanBase {
  readonly kind = 'repartition';
  readonly input: LogicalPlan;
  readonly scheme: Partitioning;
  constructor(input: LogicalPlan, scheme: Partitioning) { super(); this.input = input; this.scheme = scheme; }
  get schema(): DFSchema { return this.input.schema; }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  override expressions(): readonly Expr[] { const s = this.scheme; return s.k === 'hash' || s.k === 'distributeBy' ? s.exprs : s.k === 'range' ? s.keys.map((k) => k.expr) : NO_EXPRS; }
  protected override identity(): string { return this.label(); }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): Repartition {
    const s = this.scheme;
    return new Repartition(i[0]!, s.k === 'hash' || s.k === 'distributeBy' ? { ...s, exprs: e } : s.k === 'range' ? { ...s, keys: s.keys.map((k, j) => k.withExpr(e[j]!)) } : s);
  }
  label(): string {
    const s = this.scheme;
    switch (s.k) {
      case 'roundRobin': return `Repartition: RoundRobinBatch partition_count=${s.n}`;
      case 'hash': return `Repartition: Hash(${list(s.exprs)}) partition_count=${s.n}`;
      case 'distributeBy': return `Repartition: DistributeBy(${list(s.exprs)})`;
      case 'range': return `Repartition: Range([${list(s.keys)}], [${s.points.map((p) => `(${p.map(scalarText).join(', ')})`).join(', ')}], ${s.points.length + 1})`;
    }
  }
}

export const mergeMeta = (ms: readonly Metadata[]): Metadata => ms.reduce((a, b) => (Object.keys(a).length === 0 ? b : { ...a, ...b }), {} as Metadata);
function unionType(fields: readonly Field[]): Field['type'] {
  let t = fields[0]!.type;
  for (const f of fields.slice(1)) { const n = typeUnionCoercion(t, f.type); if (n === null) return fields[0]!.type; t = n; }
  return t;
}
function unionSchema(inputs: readonly LogicalPlan[]): DFSchema {
  if (inputs.length < 2) throw planErr('UNION requires at least two inputs');
  const first = inputs[0]!.schema, n = first.length, counts = new Map<string, number>();
  for (const i of inputs) if (i.schema.length !== n) throw planErr(`UNION queries have different number of columns: left has ${n} columns whereas right has ${i.schema.length} columns`);
  const fields = first.fields.map(({ field }, j) => {
    const fs = inputs.map((i) => i.schema.field(j)), c = counts.get(field.name);
    counts.set(field.name, (c ?? -1) + 1);
    return { qualifier: null, field: new Field(c === undefined ? field.name : `${field.name}_${c + 1}`, unionType(fs), fs.some((f) => f.nullable), mergeMeta(fs.map((f) => f.metadata))) };
  });
  return new DFSchema(fields, mergeMeta(inputs.map((i) => i.schema.metadata))).checkNames();
}
export class Union extends PlanBase {
  readonly kind = 'union';
  readonly plans: readonly LogicalPlan[];
  readonly schema: DFSchema;
  constructor(plans: readonly LogicalPlan[], schema: DFSchema = unionSchema(plans)) { super(); this.plans = plans; this.schema = schema; }
  /** Matches columns by name; a column missing from an input is null there. */
  static byName(inputs: readonly LogicalPlan[]): Union {
    const cols = new Map<string, (Field | null)[]>(), none = new Field('', D.Null, true);
    inputs.forEach((p, i) => { for (const { field } of p.schema.fields) { let l = cols.get(field.name); if (!l) cols.set(field.name, (l = inputs.map(() => null))); l[i] = field; } });
    const fields = [...cols].map(([name, fs]) => {
      const have = fs.filter((f): f is Field => f !== null);
      let t = unionType(fs.map((f) => f ?? none));
      if (t.kind === 'Null') t = have[0]!.type;
      return { qualifier: null, field: new Field(name, t, fs.some((f) => f === null || f.nullable), mergeMeta(have.map((f) => f.metadata))) };
    });
    const schema = new DFSchema(fields, mergeMeta(inputs.map((i) => i.schema.metadata)));
    return new Union(inputs.map((p) => new Projection(fields.map(({ field: { name } }) => (p.schema.has(null, name) ? new ColumnExpr(null, name) : new AliasExpr(NULL, name))), p, schema)), schema);
  }
  inputs(): readonly LogicalPlan[] { return this.plans; }
  rebuild(_: readonly Expr[], i: readonly LogicalPlan[]): Union {
    const s = this.schema;
    const same = i.every((p) => p.schema.length === s.length && p.schema.fields.every((f, j) => typeEquals(f.field.type, s.field(j).type)));
    return new Union(i, same ? s : undefined);
  }
  label(): string { return 'Union'; }
}

export class TableScan extends PlanBase {
  readonly kind = 'tableScan';
  readonly table: TableRef;
  readonly source: TableProvider;
  /** Indices of the columns read; null reads all of them. */
  readonly projection: readonly number[] | null;
  readonly filters: readonly Expr[];
  readonly fetch: number | null;
  readonly skip: number | null;
  readonly schema: DFSchema;
  constructor(table: TableRef, source: TableProvider, projection: readonly number[] | null = null, filters: readonly Expr[] = [], fetch: number | null = null, skip: number | null = null) {
    super();
    if (table.table === '') throw planErr('table_name cannot be empty');
    this.table = table; this.source = source; this.projection = projection; this.filters = filters; this.fetch = fetch; this.skip = skip;
    const s = source.schema, deps = depsFromConstraints(source.constraints ?? [], s.fields.length);
    this.schema = projection === null ? DFSchema.fromSchema(s, table, deps).checkNames()
      : new DFSchema(projection.map((i) => ({ qualifier: table, field: s.fields[i]! })), s.metadata, projectDeps(deps, projection, projection.length)).checkNames();
  }
  with(o: { projection?: readonly number[] | null; filters?: readonly Expr[]; fetch?: number | null; skip?: number | null }): TableScan {
    return new TableScan(this.table, this.source, o.projection === undefined ? this.projection : o.projection, o.filters ?? this.filters, o.fetch === undefined ? this.fetch : o.fetch, o.skip === undefined ? this.skip : o.skip);
  }
  /** Schema of every column of the table, for filters on columns that are not read. */
  get fullSchema(): DFSchema { return this.projection === null ? this.schema : DFSchema.fromSchema(this.source.schema, this.table); }
  inputs(): readonly LogicalPlan[] { return NO_INPUTS; }
  override expressions(): readonly Expr[] { return this.filters; }
  protected override identity(): string { return `${lit(this.table.toString())}${this.projection?.join() ?? '*'}|${this.fetch}|${this.skip}`; }
  rebuild(e: readonly Expr[]): TableScan { return this.with({ filters: e }); }
  label(): string {
    let s = `TableScan: ${this.table}`;
    if (this.projection !== null) s += ` projection=[${this.projection.map((i) => this.source.schema.fields[i]!.name).join(', ')}]`;
    if (this.filters.length > 0) {
      const r = this.source.supportsFilters?.(this.filters) ?? this.filters.map(() => 'unsupported' as const);
      for (const [k, name] of [['exact', 'full_filters'], ['inexact', 'partial_filters'], ['unsupported', 'unsupported_filters']] as const) {
        const fs = this.filters.filter((_, i) => r[i] === k);
        if (fs.length > 0) s += `, ${name}=[${list(fs)}]`;
      }
    }
    return s + (this.fetch === null ? '' : `, fetch=${rowsText(this.fetch)}`) + (this.skip === null ? '' : `, skip=${rowsText(this.skip)}`);
  }
}
export class EmptyRelation extends PlanBase {
  readonly kind = 'empty';
  readonly oneRow: boolean;
  readonly schema: DFSchema;
  constructor(oneRow: boolean, schema: DFSchema = DFSchema.empty()) { super(); this.oneRow = oneRow; this.schema = schema; }
  inputs(): readonly LogicalPlan[] { return NO_INPUTS; }
  protected override identity(): string { return `${this.oneRow}${lit(schemaKey(this.schema))}`; }
  rebuild(): EmptyRelation { return this; }
  label(): string { return `EmptyRelation: rows=${this.oneRow ? 1 : 0}`; }
}
const schemaKey = (s: DFSchema): string => s.fields.map((f) => `${f.qualifier ?? ''}.${lit(f.field.name)}${typeToString(f.field.type)}${f.field.nullable}`).join();
/** A query used as an operand; also the right side of a lateral join. */
export class SubqueryNode extends PlanBase {
  readonly kind = 'subquery';
  readonly query: SubqueryPlan;
  constructor(query: SubqueryPlan) { super(); this.query = query; }
  get schema(): DFSchema { return this.query.plan.schema; }
  inputs(): readonly LogicalPlan[] { return [this.query.plan]; }
  rebuild(_: readonly Expr[], i: readonly LogicalPlan[]): SubqueryNode { return new SubqueryNode(this.query.withPlan(i[0]!)); }
  label(): string { return 'Subquery:'; }
}
/** New names for repeated ones (`a`, `a:1`); null where the name stays. */
export function uniqueAliases(names: readonly string[]): (string | null)[] {
  const counts = new Map<string, number>(), seen = new Set<string>();
  return names.map((n) => {
    let name = n, c = counts.get(n) ?? 0;
    while (seen.has(name)) name = `${n}:${++c}`;
    counts.set(n, c);
    seen.add(name);
    return name === n ? null : name;
  });
}
export class SubqueryAlias extends PlanBase {
  readonly kind = 'subqueryAlias';
  readonly input: LogicalPlan;
  readonly alias: TableRef;
  readonly schema: DFSchema;
  constructor(input: LogicalPlan, alias: TableRef) {
    super();
    const names = uniqueAliases(input.schema.fields.map((f) => f.field.name));
    if (names.some((n) => n !== null)) input = new Projection(input.schema.fields.map((f, i) => { const c = new ColumnExpr(f.qualifier, f.field.name); return names[i] === null ? c : new AliasExpr(c, names[i]!, f.qualifier); }), input);
    this.input = input;
    this.alias = alias;
    this.schema = input.schema.requalify(alias).checkNames();
  }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  protected override identity(): string { return lit(this.alias.toString()); }
  rebuild(_: readonly Expr[], i: readonly LogicalPlan[]): SubqueryAlias { return new SubqueryAlias(i[0]!, this.alias); }
  label(): string { return `SubqueryAlias: ${this.alias}`; }
}
export class Limit extends PlanBase {
  readonly kind = 'limit';
  readonly skip: Expr | null;
  readonly fetch: Expr | null;
  readonly input: LogicalPlan;
  constructor(input: LogicalPlan, skip: Expr | null, fetch: Expr | null) { super(); this.input = input; this.skip = skip; this.fetch = fetch; }
  static of(input: LogicalPlan, skip: number, fetch: number | null): Limit { const n = (v: number): Expr => new LiteralExpr(int64(v >= 2 ** 63 ? MAX_ROWS : v)); return new Limit(input, skip === 0 ? null : n(skip), fetch === null ? null : n(fetch)); }
  get schema(): DFSchema { return this.input.schema; }
  /** Rows skipped; undefined when only known at run time. */
  skipCount(): number | undefined {
    const e = this.skip;
    if (e === null) return 0;
    if (e.kind !== 'literal' || e.value.type.kind !== 'Int64') return undefined;
    const v = (e.value.value ?? 0) as number | bigint;
    if (v < 0) throw planErr(`OFFSET must be >=0, '${v}' was provided`);
    return Number(v);
  }
  /** Rows kept; null for all, undefined when only known at run time. */
  fetchCount(): number | null | undefined {
    const e = this.fetch;
    if (e === null) return null;
    if (e.kind !== 'literal' || e.value.type.kind !== 'Int64') return undefined;
    const v = e.value.value as number | bigint | null;
    if (v === null) return null;
    if (v < 0) throw planErr(`LIMIT must be >= 0, '${v}' was provided`);
    return Number(v);
  }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  override expressions(): readonly Expr[] { return [...(this.skip ? [this.skip] : []), ...(this.fetch ? [this.fetch] : [])]; }
  protected override identity(): string { return `${this.skip !== null}${this.fetch !== null}`; }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): Limit { let j = 0; return new Limit(i[0]!, this.skip ? e[j++]! : null, this.fetch ? e[j]! : null); }
  label(): string {
    const show = (f: () => number | null | undefined, e: Expr | null): string => { let v; try { v = f(); } catch { v = undefined; } return v === undefined ? (e === null ? 'None' : String(e)) : v === null ? 'None' : e?.kind === 'literal' ? String(e.value.value ?? v) : String(v); };
    return `Limit: skip=${show(() => this.skipCount(), this.skip)}, fetch=${show(() => this.fetchCount(), this.fetch)}`;
  }
}

// ---- commands ----
export type StatementOp =
  | { readonly k: 'transactionStart'; readonly access: 'ReadOnly' | 'ReadWrite'; readonly isolation: string }
  | { readonly k: 'transactionEnd'; readonly conclusion: 'Commit' | 'Rollback'; readonly chain: boolean }
  | { readonly k: 'setVariable'; readonly variable: string; readonly value: string }
  | { readonly k: 'resetVariable'; readonly variable: string }
  | { readonly k: 'prepare'; readonly name: string; readonly fields: readonly Field[]; readonly input: LogicalPlan }
  | { readonly k: 'execute'; readonly name: string; readonly parameters: readonly Expr[] }
  | { readonly k: 'deallocate'; readonly name: string };
export class StatementNode extends PlanBase {
  readonly kind = 'statement';
  readonly op: StatementOp;
  readonly schema: DFSchema = DFSchema.empty();
  constructor(op: StatementOp) { super(); this.op = op; }
  inputs(): readonly LogicalPlan[] { return this.op.k === 'prepare' ? [this.op.input] : NO_INPUTS; }
  override expressions(): readonly Expr[] { return this.op.k === 'execute' ? this.op.parameters : NO_EXPRS; }
  protected override identity(): string { return this.label(); }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): StatementNode { const o = this.op; return new StatementNode(o.k === 'prepare' ? { ...o, input: i[0]! } : o.k === 'execute' ? { ...o, parameters: e } : o); }
  label(): string {
    const o = this.op;
    switch (o.k) {
      case 'transactionStart': return `TransactionStart: ${o.access} ${o.isolation}`;
      case 'transactionEnd': return `TransactionEnd: ${o.conclusion} chain:=${o.chain}`;
      case 'setVariable': return `SetVariable: set ${debugStr(o.variable)} to ${debugStr(o.value)}`;
      case 'resetVariable': return `ResetVariable: reset ${debugStr(o.variable)}`;
      case 'prepare': return `Prepare: ${debugStr(o.name)} [${o.fields.map(typeAndMetadata).join(', ')}]`;
      case 'execute': return `Execute: ${o.name} params=[${list(o.parameters)}]`;
      case 'deallocate': return `Deallocate: ${o.name}`;
    }
  }
}
export class Values extends PlanBase {
  readonly kind = 'values';
  readonly rows: readonly (readonly Expr[])[];
  readonly schema: DFSchema;
  constructor(rows: readonly (readonly Expr[])[], schema: DFSchema) { super(); this.rows = rows; this.schema = schema; }
  inputs(): readonly LogicalPlan[] { return NO_INPUTS; }
  override expressions(): readonly Expr[] { return this.rows.flat(); }
  protected override identity(): string { return `${this.schema.length}${lit(schemaKey(this.schema))}`; }
  rebuild(e: readonly Expr[]): Values {
    const n = this.schema.length, rows = this.rows.map((_, i) => e.slice(i * n, (i + 1) * n));
    return new Values(rows, this.schema);
  }
  label(): string { return `Values: ${this.rows.slice(0, 5).map((r) => `(${list(r)})`).join(', ')}${this.rows.length > 5 ? '...' : ''}`; }
}
export type ExplainFormat = 'indent' | 'tree' | 'pgjson' | 'graphviz';
export const EXPLAIN_SCHEMA = new DFSchema([{ qualifier: null, field: new Field('plan_type', D.Utf8, false) }, { qualifier: null, field: new Field('plan', D.Utf8, false) }]);
export class Explain extends PlanBase {
  readonly kind = 'explain';
  readonly plan: LogicalPlan;
  readonly verbose: boolean;
  readonly format: ExplainFormat;
  readonly statistics: boolean | null;
  readonly schema: DFSchema = EXPLAIN_SCHEMA;
  constructor(plan: LogicalPlan, verbose: boolean, format: ExplainFormat, statistics: boolean | null = null) { super(); this.plan = plan; this.verbose = verbose; this.format = format; this.statistics = statistics; }
  inputs(): readonly LogicalPlan[] { return [this.plan]; }
  protected override identity(): string { return `${this.verbose}${this.format}`; }
  rebuild(_: readonly Expr[], i: readonly LogicalPlan[]): Explain { return new Explain(i[0]!, this.verbose, this.format, this.statistics); }
  label(): string { return 'Explain'; }
}
export class Analyze extends PlanBase {
  readonly kind = 'analyze';
  readonly input: LogicalPlan;
  readonly verbose: boolean;
  readonly format: ExplainFormat;
  readonly level: 'summary' | 'dev' | null;
  readonly categories: readonly MetricCategory[] | null;
  readonly schema: DFSchema = EXPLAIN_SCHEMA;
  constructor(input: LogicalPlan, verbose: boolean, format: ExplainFormat = 'indent', level: 'summary' | 'dev' | null = null, categories: readonly MetricCategory[] | null = null) { super(); this.input = input; this.verbose = verbose; this.format = format; this.level = level; this.categories = categories; }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  protected override identity(): string { return `${this.verbose}${this.format}`; }
  rebuild(_: readonly Expr[], i: readonly LogicalPlan[]): Analyze { return new Analyze(i[0]!, this.verbose, this.format, this.level, this.categories); }
  label(): string { return 'Analyze'; }
}
export class Distinct extends PlanBase {
  readonly kind = 'distinct';
  readonly input: LogicalPlan;
  constructor(input: LogicalPlan) { super(); this.input = input; }
  get schema(): DFSchema { return this.input.schema; }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  rebuild(_: readonly Expr[], i: readonly LogicalPlan[]): Distinct { return new Distinct(i[0]!); }
  label(): string { return 'Distinct:'; }
}
export class DistinctOn extends PlanBase {
  readonly kind = 'distinctOn';
  readonly on: readonly Expr[];
  readonly select: readonly Expr[];
  readonly keys: readonly SortKey[] | null;
  readonly input: LogicalPlan;
  readonly schema: DFSchema;
  constructor(on: readonly Expr[], select: readonly Expr[], keys: readonly SortKey[] | null, input: LogicalPlan) {
    super();
    if (on.length === 0) throw planErr('No `ON` expressions provided');
    this.on = on; this.select = select; this.keys = keys; this.input = input;
    this.schema = new DFSchema(fieldsOf(select, input.schema), input.schema.metadata).checkNames();
    if (keys !== null && (on.length > keys.length || on.some((e, i) => !exprEquals(e, keys[i]!.expr)))) throw planErr('SELECT DISTINCT ON expressions must match initial ORDER BY expressions');
  }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  override expressions(): readonly Expr[] { return [...this.on, ...this.select, ...(this.keys ?? []).map((k) => k.expr)]; }
  protected override identity(): string { return `${this.on.length},${this.select.length},${this.keys?.map((k) => `${k.asc}${k.nullsFirst}`).join() ?? '-'}`; }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): DistinctOn {
    const a = this.on.length, b = a + this.select.length;
    return new DistinctOn(e.slice(0, a), e.slice(a, b), this.keys === null ? null : this.keys.map((k, j) => k.withExpr(e[b + j]!)), i[0]!);
  }
  label(): string { return `DistinctOn: on_expr=[[${list(this.on)}]], select_expr=[[${list(this.select)}]], sort_expr=[[${list(this.keys ?? [])}]]`; }
}

export type MergeActionPlan = { readonly k: 'update'; readonly assignments: readonly (readonly [string, Expr])[] } | { readonly k: 'insert'; readonly columns: readonly string[]; readonly values: readonly Expr[] } | { readonly k: 'delete' };
export interface MergeClausePlan { readonly when: 'MATCHED' | 'NOT MATCHED' | 'NOT MATCHED BY TARGET' | 'NOT MATCHED BY SOURCE'; readonly predicate: Expr | null; readonly action: MergeActionPlan }
export type WriteOp = { readonly k: 'append' | 'overwrite' | 'replace' | 'delete' | 'update' | 'ctas' | 'truncate' } | { readonly k: 'merge'; /** What expressions call the target table. */ readonly name: TableRef; readonly on: Expr; readonly clauses: readonly MergeClausePlan[] };
const WRITE_NAME: Record<WriteOp['k'], string> = { append: 'Insert Into', overwrite: 'Insert Overwrite', replace: 'Replace Into', delete: 'Delete', update: 'Update', ctas: 'Ctas', truncate: 'Truncate', merge: 'MergeInto' };
export const COUNT_SCHEMA = new DFSchema([{ qualifier: null, field: new Field('count', D.UInt64, false) }]);
export class Dml extends PlanBase {
  readonly kind = 'dml';
  readonly table: TableRef;
  readonly target: TableProvider;
  readonly op: WriteOp;
  readonly input: LogicalPlan;
  readonly schema: DFSchema = COUNT_SCHEMA;
  constructor(table: TableRef, target: TableProvider, op: WriteOp, input: LogicalPlan) { super(); this.table = table; this.target = target; this.op = op; this.input = input; }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  override expressions(): readonly Expr[] {
    const o = this.op;
    if (o.k !== 'merge') return NO_EXPRS;
    return [o.on, ...o.clauses.flatMap((c) => [...(c.predicate ? [c.predicate] : []), ...(c.action.k === 'update' ? c.action.assignments.map((a) => a[1]) : c.action.k === 'insert' ? c.action.values : [])])];
  }
  protected override identity(): string { return this.label(); }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): Dml {
    let o = this.op;
    if (o.k === 'merge') {
      let j = 1;
      o = { ...o, on: e[0]!, clauses: o.clauses.map((c) => ({ when: c.when, predicate: c.predicate ? e[j++]! : null, action: c.action.k === 'update' ? { k: 'update', assignments: c.action.assignments.map(([n]) => [n, e[j++]!] as const) } : c.action.k === 'insert' ? { ...c.action, values: c.action.values.map(() => e[j++]!) } : c.action })) };
    }
    return new Dml(this.table, this.target, o, i[0]!);
  }
  label(): string {
    const o = this.op;
    let s = `Dml: op=[${WRITE_NAME[o.k]}] table=[${this.table}]`;
    if (o.k === 'merge') s += ` on=[${o.on}] clauses=[${o.clauses.map((c) => `WHEN ${c.when}${c.predicate ? ` AND ${c.predicate}` : ''} THEN ${mergeText(c.action)}`).join(', ')}]`;
    return s;
  }
}
const quoteName = (s: string): string => new ColumnExpr(null, s).quoted();
function mergeText(a: MergeActionPlan): string {
  if (a.k === 'delete') return 'DELETE';
  return a.k === 'update' ? `UPDATE SET ${a.assignments.map(([n, e]) => `${quoteName(n)} = ${e}`).join(', ')}` : `INSERT${a.columns.length > 0 ? ` (${a.columns.map(quoteName).join(', ')})` : ''} VALUES (${list(a.values)})`;
}

export interface CreateExternalTable {
  readonly name: TableRef; readonly schema: DFSchema; readonly locations: readonly string[]; readonly fileType: string; readonly partitionColumns: readonly string[]; readonly ifNotExists: boolean; readonly orReplace: boolean;
  readonly temporary: boolean; readonly definition: string | null; readonly orders: readonly (readonly SortKey[])[]; readonly unbounded: boolean; readonly options: Readonly<Record<string, string>>; readonly constraints: readonly Constraint[]; readonly defaults: Readonly<Record<string, Expr>>;
}
export interface CreateFunctionPlan {
  readonly name: string; readonly orReplace: boolean; readonly temporary: boolean; readonly args: readonly { readonly name: string | null; readonly type: Field['type']; readonly default: Expr | null }[] | null; readonly returnType: Field['type'] | null;
  readonly language: string | null; readonly behavior: 'IMMUTABLE' | 'STABLE' | 'VOLATILE' | null; readonly body: Expr | null; readonly schema: string | null;
}
export type DdlOp =
  | ({ readonly k: 'createExternalTable' } & CreateExternalTable)
  | { readonly k: 'createMemoryTable'; readonly name: TableRef; readonly constraints: readonly Constraint[]; readonly input: LogicalPlan; readonly ifNotExists: boolean; readonly orReplace: boolean; readonly defaults: Readonly<Record<string, Expr>>; readonly temporary: boolean }
  | { readonly k: 'createView'; readonly name: TableRef; readonly input: LogicalPlan; readonly orReplace: boolean; readonly definition: string | null; readonly temporary: boolean; readonly ifNotExists?: boolean }
  | { readonly k: 'createSchema'; readonly name: string; readonly ifNotExists: boolean }
  | { readonly k: 'createCatalog'; readonly name: string; readonly ifNotExists: boolean }
  | { readonly k: 'createExternalCatalog'; readonly name: string; readonly type: string; readonly location: string | null; readonly ifNotExists: boolean; readonly orReplace: boolean; readonly options: Readonly<Record<string, string>> }
  | { readonly k: 'createIndex'; readonly name: string | null; readonly table: TableRef; readonly using: string | null; readonly columns: readonly SortKey[]; readonly unique: boolean; readonly ifNotExists: boolean }
  | { readonly k: 'dropTable' | 'dropView'; readonly name: TableRef; readonly ifExists: boolean }
  | { readonly k: 'dropSchema'; readonly name: string; readonly catalog: string | null; readonly ifExists: boolean; readonly cascade: boolean }
  | { readonly k: 'dropCatalog'; readonly name: string; readonly ifExists: boolean; readonly cascade: boolean }
  | ({ readonly k: 'createFunction' } & CreateFunctionPlan)
  | { readonly k: 'dropFunction'; readonly name: string; readonly ifExists: boolean };
export const refDebug = (r: TableRef): string => (r.catalog !== null ? `Full { catalog: ${debugStr(r.catalog)}, schema: ${debugStr(r.schema ?? '')}, table: ${debugStr(r.table)} }` : r.schema !== null ? `Partial { schema: ${debugStr(r.schema)}, table: ${debugStr(r.table)} }` : `Bare { table: ${debugStr(r.table)} }`);
export const constraintsText = (cs: readonly Constraint[]): string => `constraints=[${cs.map((c) => `${c.kind === 'unique' ? 'Unique' : 'PrimaryKey'}([${c.columns.join(', ')}])`).join(', ')}]`;
export class Ddl extends PlanBase {
  readonly kind = 'ddl';
  readonly op: DdlOp;
  constructor(op: DdlOp) { super(); this.op = op; }
  get schema(): DFSchema { return this.op.k === 'createExternalTable' ? this.op.schema : 'input' in this.op ? this.op.input.schema : DFSchema.empty(); }
  inputs(): readonly LogicalPlan[] { return 'input' in this.op ? [this.op.input] : NO_INPUTS; }
  protected override identity(): string { return this.label(); }
  rebuild(_: readonly Expr[], i: readonly LogicalPlan[]): Ddl { return 'input' in this.op ? new Ddl({ ...this.op, input: i[0]! }) : this; }
  label(): string {
    const o = this.op;
    switch (o.k) {
      case 'createExternalTable': return `CreateExternalTable: ${refDebug(o.name)}${o.constraints.length > 0 ? ` ${constraintsText(o.constraints)}` : ''}`;
      case 'createMemoryTable': return `CreateMemoryTable: ${refDebug(o.name)}${o.constraints.length > 0 ? ` ${constraintsText(o.constraints)}` : ''}`;
      case 'createView': return `CreateView: ${refDebug(o.name)}`;
      case 'createSchema': return `CreateCatalogSchema: ${debugStr(o.name)}`;
      case 'createCatalog': return `CreateCatalog: ${debugStr(o.name)}`;
      case 'createExternalCatalog': return `CreateExternalCatalog: ${debugStr(o.name)}`;
      case 'createIndex': return `CreateIndex: ${o.name === null ? 'None' : `Some(${debugStr(o.name)})`}`;
      case 'dropTable': return `DropTable: ${refDebug(o.name)} if not exist:=${o.ifExists}`;
      case 'dropView': return `DropView: ${refDebug(o.name)} if not exist:=${o.ifExists}`;
      case 'dropSchema': return `DropCatalogSchema: ${o.catalog === null ? `Bare { schema: ${debugStr(o.name)} }` : `Full { schema: ${debugStr(o.name)}, catalog: ${debugStr(o.catalog)} }`} if not exist:=${o.ifExists} cascade:=${o.cascade}`;
      case 'dropCatalog': return `DropCatalog: ${debugStr(o.name)} if not exist:=${o.ifExists}`;
      case 'createFunction': return `CreateFunction: name ${debugStr(o.name)}`;
      case 'dropFunction': return `DropFunction: name ${debugStr(o.name)}`;
    }
  }
}
export class CopyTo extends PlanBase {
  readonly kind = 'copy';
  readonly input: LogicalPlan;
  readonly url: string;
  readonly format: string;
  readonly partitionBy: readonly string[];
  readonly options: Readonly<Record<string, string>>;
  readonly schema: DFSchema = COUNT_SCHEMA;
  constructor(input: LogicalPlan, url: string, format: string, partitionBy: readonly string[], options: Readonly<Record<string, string>>) { super(); this.input = input; this.url = url; this.format = format; this.partitionBy = partitionBy; this.options = options; }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  protected override identity(): string { return this.label() + this.partitionBy.join(); }
  rebuild(_: readonly Expr[], i: readonly LogicalPlan[]): CopyTo { return new CopyTo(i[0]!, this.url, this.format, this.partitionBy, this.options); }
  label(): string { return `CopyTo: format=${this.format} output_url=${this.url} options: (${Object.entries(this.options).map(([k, v]) => `${k} ${v}`).join(', ')})`; }
}
export type ShowKind =
  | { readonly k: 'describe'; readonly schema: Schema }
  | { readonly k: 'tables' }
  | { readonly k: 'columns'; readonly table: TableRef; readonly detail: 'describe' | 'basic' | 'full' }
  | { readonly k: 'createTable'; readonly table: TableRef }
  | { readonly k: 'variables'; readonly name: string | null; readonly verbose: boolean }
  | { readonly k: 'functions'; readonly filter: string | null };
/** SHOW and DESCRIBE: rows about the session itself. */
export class Show extends PlanBase {
  readonly kind = 'show';
  readonly what: ShowKind;
  readonly schema: DFSchema;
  constructor(what: ShowKind, schema: DFSchema) { super(); this.what = what; this.schema = schema; }
  inputs(): readonly LogicalPlan[] { return NO_INPUTS; }
  protected override identity(): string { return JSON.stringify(this.what); }
  rebuild(): Show { return this; }
  label(): string {
    const w = this.what;
    switch (w.k) {
      case 'describe': return 'DescribeTable';
      case 'tables': return 'ShowTables';
      case 'columns': return w.detail === 'describe' ? 'DescribeTable' : 'ShowColumns';
      case 'createTable': return 'ShowCreateTable';
      case 'variables': return 'ShowVariables';
      case 'functions': return 'ShowFunctions';
    }
  }
}

// ---- unnest ----
/** Unnest `input` to `depth` levels under the name `output`. */
export interface Recursion { readonly input: ColumnExpr; readonly output: ColumnExpr; readonly depth: number }
/** What becomes of a row whose list is null (or empty): no output, one null row for nulls only, or one null row for both. */
export type UnnestNulls = 'drop' | 'preserve' | 'expandEmpty';
export interface UnnestOptions { readonly nulls: UnnestNulls; readonly recursions: readonly Recursion[] }
export interface ListColumn { readonly index: number; readonly name: string; readonly depth: number }
export class Unnest extends PlanBase {
  readonly kind = 'unnest';
  readonly input: LogicalPlan;
  readonly columns: readonly ColumnExpr[];
  readonly lists: readonly ListColumn[];
  readonly structs: readonly number[];
  /** Input column behind each output column. */
  readonly origin: readonly number[];
  readonly options: UnnestOptions;
  readonly schema: DFSchema;
  constructor(input: LogicalPlan, columns: readonly ColumnExpr[], options: UnnestOptions = { nulls: 'preserve', recursions: [] }) {
    super();
    if (columns.length === 0) throw planErr('unnest plan requires at least 1 column to unnest');
    const s = input.schema, lists: ListColumn[] = [], structs: number[] = [], origin: number[] = [], fields: QualifiedField[] = [], at = new Map(columns.map((c) => [s.indexOf(c.relation, c.name), c]));
    s.fields.forEach((qf, i) => {
      const c = at.get(i), f = qf.field;
      if (c === undefined) { fields.push(qf); origin.push(i); return; }
      const rec = options.recursions.filter((r) => exprEquals(r.input, c));
      const addList = (name: string, depth: number): void => {
        let e: Field | null = f;
        for (let d = 0; d < depth; d++) { if (e === null || !isList(e.type)) throw internalErr(`trying to unnest on invalid data type ${typeToString(e?.type ?? f.type)}`); e = (e.type as { item: Field }).item; }
        fields.push({ qualifier: null, field: e.withName(name).withNullable(true) });
        lists.push({ index: i, name, depth });
        origin.push(i);
      };
      if (rec.length > 0) for (const r of rec) addList(r.output.name, r.depth);
      else if (f.type.kind === 'Struct') {
        for (const x of f.type.fields) { fields.push({ qualifier: null, field: x.withName(`${c.name}.${x.name}`).withNullable(f.nullable || x.nullable) }); origin.push(i); }
        structs.push(i);
      } else addList(c.name, 1);
    });
    const listAt = new Set(lists.map((l) => l.index)), idx = (xs: readonly number[], noLists: boolean): number[] => origin.flatMap((o, i) => (xs.includes(o) && !(noLists && listAt.has(o)) ? [i] : []));
    const deps = s.deps.filter((d) => d.source.every((x) => !listAt.has(x) && !structs.includes(x))).map((d) => ({ ...d, source: idx(d.source, false), target: idx(d.target, true), single: listAt.size === 0 && d.single }));
    this.input = input; this.columns = columns; this.options = options; this.lists = lists; this.structs = structs; this.origin = origin;
    this.schema = new DFSchema(fields, s.metadata, deps).checkNames();
  }
  inputs(): readonly LogicalPlan[] { return [this.input]; }
  override expressions(): readonly Expr[] { return this.columns; }
  protected override identity(): string { return `${this.options.nulls}${this.lists.map((l) => `${lit(l.name)}${l.depth}`).join()}`; }
  rebuild(e: readonly Expr[], i: readonly LogicalPlan[]): Unnest { return new Unnest(i[0]!, e as readonly ColumnExpr[], this.options); }
  label(): string {
    const names = this.input.schema.qualifiedNames();
    return `Unnest: lists[${this.lists.map((l) => `${names[l.index]}|depth=${l.depth}`).join(', ')}] structs[${this.structs.map((i) => names[i]).join(', ')}]`;
  }
}

// ---- common table expressions ----
export class RecursiveQuery extends PlanBase {
  readonly kind = 'recursive';
  readonly name: string;
  readonly start: LogicalPlan;
  readonly step: LogicalPlan;
  readonly distinct: boolean;
  readonly schema: DFSchema;
  constructor(name: string, start: LogicalPlan, step: LogicalPlan, distinct: boolean) {
    super();
    const a = start.schema, b = step.schema;
    if (a.length !== b.length) throw planErr(`Non-recursive term and recursive term must have the same number of columns (${a.length} != ${b.length})`);
    this.name = name; this.start = start; this.step = step; this.distinct = distinct;
    this.schema = new DFSchema(a.fields.map((f, i) => ({ qualifier: f.qualifier, field: f.field.withNullable(f.field.nullable || b.field(i).nullable) })), a.metadata);
  }
  inputs(): readonly LogicalPlan[] { return [this.start, this.step]; }
  protected override identity(): string { return `${lit(this.name)}${this.distinct}`; }
  rebuild(_: readonly Expr[], i: readonly LogicalPlan[]): RecursiveQuery { return new RecursiveQuery(this.name, i[0]!, i[1]!, this.distinct); }
  label(): string { return `RecursiveQuery: is_distinct=${this.distinct}`; }
}
/** A CTE computed once and read by every `MaterializedCteScan` with the same id in `body`. */
export class MaterializedCte extends PlanBase {
  readonly kind = 'materializedCte';
  readonly id: number;
  readonly name: string;
  readonly cte: LogicalPlan;
  readonly body: LogicalPlan;
  constructor(id: number, name: string, cte: LogicalPlan, body: LogicalPlan) { super(); this.id = id; this.name = name; this.cte = cte; this.body = body; }
  get schema(): DFSchema { return this.body.schema; }
  inputs(): readonly LogicalPlan[] { return [this.cte, this.body]; }
  protected override identity(): string { return String(this.id); }
  rebuild(_: readonly Expr[], i: readonly LogicalPlan[]): MaterializedCte { return new MaterializedCte(this.id, this.name, i[0]!, i[1]!); }
  label(): string { return `MaterializedCte: name=${this.name}`; }
}
export class MaterializedCteScan extends PlanBase {
  readonly kind = 'materializedCteScan';
  readonly id: number;
  readonly name: string;
  readonly schema: DFSchema;
  constructor(id: number, name: string, schema: DFSchema) { super(); this.id = id; this.name = name; this.schema = schema; }
  inputs(): readonly LogicalPlan[] { return NO_INPUTS; }
  protected override identity(): string { return String(this.id); }
  rebuild(): MaterializedCteScan { return this; }
  label(): string { return `MaterializedCteScan: name=${this.name}`; }
}

// ---- walking and rewriting ----
/**
 * Rewrites the inputs of a node. The node keeps the schema it has, even if what is known of the inputs' columns (nullability, keys)
 * is different now. Rules see this, so a rule calls `recompute` where DataFusion does.
 */
export function mapInputs(p: LogicalPlan, f: (p: LogicalPlan) => LogicalPlan): LogicalPlan {
  const i = p.inputs();
  if (i.length === 0) return p;
  let changed = false;
  const n = i.map((x) => { const y = f(x); if (y !== x) changed = true; return y; });
  return changed ? withSchema(p.rebuild(p.expressions(), n), p.schema) : p;
}
/** Rewrites the expressions of a node. It keeps the schema it has, unless it is a projection. */
export function mapPlanExprs(p: LogicalPlan, f: (e: Expr) => Expr): LogicalPlan {
  const es = p.expressions();
  if (es.length === 0) return p;
  let changed = false;
  const n = es.map((x) => { const y = f(x); if (y !== x) changed = true; return y; });
  if (!changed) return p;
  const q = p.rebuild(n, p.inputs());
  return p.kind === 'projection' ? q : withSchema(q, p.schema);
}
export function planUp(p: LogicalPlan, f: (p: LogicalPlan) => LogicalPlan): LogicalPlan { return f(mapInputs(p, (x) => planUp(x, f))); }
export function planDown(p: LogicalPlan, f: (p: LogicalPlan) => LogicalPlan): LogicalPlan { return mapInputs(f(p), (x) => planDown(x, f)); }
/** Works out the schema of a node from its inputs and expressions. */
export const recompute = (p: LogicalPlan): LogicalPlan => p.rebuild(p.expressions(), p.inputs());
/** The same, but returns the same object when the schema was up to date. */
export function refresh(p: LogicalPlan): LogicalPlan {
  if (!Object.hasOwn(p, 'schema')) return p;
  const q = recompute(p);
  return q.schema.equals(p.schema) ? p : q;
}
/** Finds out again only the dependencies among the columns of an aggregate. */
export function refreshDeps(p: Aggregate): Aggregate {
  const q = new Aggregate(p.input, p.group, p.aggs, p.schema);
  return q.schema.equals(p.schema) ? p : q;
}
/** Whether two versions of a plan do the same, though more may be known of the columns of one. */
export const samePlan = (a: LogicalPlan, b: LogicalPlan): boolean => a === b || a.fingerprint() === b.fingerprint();
/** The node with another schema. A node that takes its schema from its input stays as it is. */
export function withSchema(p: LogicalPlan, schema: DFSchema): LogicalPlan {
  return p.schema === schema || !Object.hasOwn(p, 'schema') ? p : Object.assign(Object.create(Object.getPrototypeOf(p) as object) as LogicalPlan, p, { schema });
}
/** Rewrites the plan of each subquery inside an expression. */
export function mapSubqueries(e: Expr, f: (q: SubqueryPlan) => SubqueryPlan): Expr {
  return mapUp(e, (x) => {
    if (!('subquery' in x)) return x;
    const q = f(x.subquery);
    return q === x.subquery ? x : withSubquery(x, q);
  });
}
export function withSubquery(e: Extract<Expr, { subquery: SubqueryPlan }>, q: SubqueryPlan): Expr {
  switch (e.kind) {
    case 'inSubquery': return new (e.constructor as new (a: Expr, b: SubqueryPlan, c: boolean) => Expr)(e.expr, q, e.negated);
    case 'exists': return new (e.constructor as new (a: SubqueryPlan, b: boolean) => Expr)(q, e.negated);
    case 'scalarSubquery': return new (e.constructor as new (a: SubqueryPlan) => Expr)(q);
    case 'setComparison': return new (e.constructor as new (a: Expr, b: Operator, c: 'ANY' | 'ALL', d: SubqueryPlan) => Expr)(e.expr, e.op, e.quantifier, q);
  }
}
/** Bottom-up rewrite that also enters subqueries. */
export function planUpAll(p: LogicalPlan, f: (p: LogicalPlan) => LogicalPlan): LogicalPlan {
  const withInputs = mapInputs(p, (x) => planUpAll(x, f));
  return f(mapPlanExprs(withInputs, (e) => mapSubqueries(e, (q) => q.withPlan(planUpAll(q.plan, f)))));
}
/** Visits every node top-down, subqueries included. Return false to skip what is below a node. */
export function visitPlan(p: LogicalPlan, f: (p: LogicalPlan) => boolean | void): void {
  if (f(p) === false) return;
  for (const q of subqueriesOf(p)) visitPlan(q.plan, f);
  for (const i of p.inputs()) visitPlan(i, f);
}
export const planSome = (p: LogicalPlan, f: (p: LogicalPlan) => boolean): boolean => { let r = false; visitPlan(p, (x) => { r ||= f(x); return !r; }); return r; };

// ---- row counts ----
/** Whether an equality filter pins a unique key, so at most one row remains. */
function pinsKey(f: Filter): boolean {
  const s = f.input.schema, keys = s.deps.filter((d) => !(d.nullable && d.source.some((i) => s.field(i).nullable)) && d.single && d.target.length === s.length);
  if (keys.length === 0) return false;
  const eq = new Set<number>();
  const go = (e: Expr): void => {
    if (e.kind === 'alias') go(e.expr);
    else if (e.kind !== 'binary') return;
    else if (e.op === 'AND') { go(e.left); go(e.right); }
    else if (e.op === '=' && !exprEquals(e.left, e.right) && !(e.left.kind === 'column' && e.right.kind === 'column')) { const c = e.left.kind === 'column' ? e.left : e.right; if (c.kind === 'column') eq.add(s.indexOf(c.relation, c.name)); }
  };
  go(f.predicate);
  return keys.some((k) => k.source.every((c) => eq.has(c)));
}
/** Most rows a plan can return, or null when unbounded. */
export function maxRows(p: LogicalPlan): number | null {
  switch (p.kind) {
    case 'projection': case 'window': case 'repartition': case 'subqueryAlias': case 'distinct': case 'distinctOn': return maxRows(p.input);
    case 'filter': return pinsKey(p) ? 1 : maxRows(p.input);
    case 'aggregate': return p.group.every((e) => e.kind === 'literal') ? 1 : maxRows(p.input);
    case 'sort': { const n = maxRows(p.input); return p.fetch === null ? n : n === null ? p.fetch : Math.min(n, p.fetch); }
    case 'join': {
      switch (p.type) {
        case 'LeftSemi': case 'LeftAnti': case 'LeftMark': return maxRows(p.left);
        case 'RightSemi': case 'RightAnti': case 'RightMark': return maxRows(p.right);
      }
      const l = maxRows(p.left), r = maxRows(p.right);
      if (l === null || r === null) return null;
      if (r === 0 && (p.type === 'Left' || p.type === 'Full')) return l;
      if (l === 0 && (p.type === 'Right' || p.type === 'Full')) return r;
      return l * r;
    }
    case 'asofJoin': return maxRows(p.left);
    case 'union': { let n = 0; for (const i of p.plans) { const m = maxRows(i); if (m === null) return null; n += m; } return n; }
    case 'tableScan': return p.fetch;
    case 'empty': return p.oneRow ? 1 : 0;
    case 'limit': { try { return p.fetchCount() ?? null; } catch { return null; } }
    case 'values': return p.rows.length;
    default: return null;
  }
}
/** Fewest rows a plan is sure to return. */
export function minRows(p: LogicalPlan): number {
  switch (p.kind) {
    case 'projection': case 'window': case 'repartition': case 'subqueryAlias': return minRows(p.input);
    case 'aggregate': return p.group.length === 0 ? 1 : 0;
    case 'sort': return p.fetch === null ? minRows(p.input) : Math.min(p.fetch, minRows(p.input));
    case 'join':
      switch (p.type) {
        case 'Inner': return p.isCross ? minRows(p.left) * minRows(p.right) : 0;
        case 'Left': case 'LeftMark': return minRows(p.left);
        case 'Right': case 'RightMark': return minRows(p.right);
        case 'Full': return Math.max(minRows(p.left), minRows(p.right));
        default: return 0;
      }
    case 'asofJoin': return minRows(p.left);
    case 'union': return p.plans.reduce((n, i) => n + minRows(i), 0);
    case 'empty': return p.oneRow ? 1 : 0;
    case 'subquery': return minRows(p.query.plan);
    case 'limit': { try { const s = p.skipCount(), f = p.fetchCount(); if (s === undefined || f === undefined) return 0; const n = Math.max(0, minRows(p.input) - s); return f === null ? n : Math.min(n, f); } catch { return 0; } }
    case 'distinct': case 'distinctOn': return minRows(p.input) > 0 ? 1 : 0;
    case 'values': return p.rows.length;
    default: return 0;
  }
}

/** `VALUES` rows whose column types come from the rows themselves. */
export function valuesPlan(rows: readonly (readonly Expr[])[], resolve: (ts: readonly Field['type'][]) => Field['type'] | null, like?: DFSchema): Values {
  if (rows.length === 0) throw planErr('Values list cannot be empty');
  const n = like?.length ?? rows[0]!.length;
  if (n === 0) throw planErr('Values list cannot be zero length');
  rows.forEach((r, i) => { if (r.length !== n) throw planErr(`Inconsistent data length across values list: got ${r.length} values in row ${i} but expected ${n}`); });
  const s = like ?? DFSchema.empty(), fields: Field[] = [];
  for (let j = 0; j < n; j++) {
    if (like !== undefined) {
      const f = like.field(j);
      for (const r of rows) { const t = typeOf(r[j]!, s); if (!typeEquals(t, f.type) && !canConvert(r[j]!, f.type, s)) throw execErr(`Types don't match and no valid cast exists, received data of type ${typeToString(t)} for field of type ${typeToString(f.type)}`); }
      fields.push(f.withName(`column${j + 1}`));
      continue;
    }
    let common: Field['type'] | null = null, meta: Metadata | null = null, nul = false;
    for (let i = 0; i < rows.length; i++) {
      const f = fieldOf(rows[i]![j]!, s);
      if (meta === null) meta = f.metadata;
      else if (!metaEquals(meta, f.metadata)) throw planErr(`Inconsistent metadata across values list at row ${i} column ${j}. Was ${JSON.stringify(meta)} but found ${JSON.stringify(f.metadata)}`);
      nul ||= f.nullable;
      if (f.type.kind === 'Null') continue;
      if (common === null) common = f.type;
      else {
        const t = resolve([common, f.type]);
        if (t === null) throw planErr(`Inconsistent data type across values list at row ${i} column ${j}. Was ${typeToString(common)} but found ${typeToString(f.type)}`);
        common = t;
      }
    }
    fields.push(new Field(`column${j + 1}`, common ?? D.Null, common === null || nul, meta ?? undefined));
  }
  const out = rows.map((r) => r.map((e, j) => {
    const t = fields[j]!.type;
    return e.kind === 'literal' && e.value.type.kind === 'Null' ? new LiteralExpr(nullOf(t), e.metadata) : castTo(e, t, s);
  }));
  return new Values(out, new DFSchema(fields.map((field) => ({ qualifier: null, field }))));
}
const canConvert = (e: Expr, t: Field['type'], s: DFSchema): boolean => { try { castTo(e, t, s); return true; } catch { return false; } };
export const hasExpr = (p: LogicalPlan, f: (e: Expr) => boolean): boolean => p.expressions().some((e) => some(e, f));
export type { VariableExpr };
import { Scalar as ScalarClass } from '../arrow/vector.ts';
const int64 = (v: number | bigint): Scalar => ScalarClass.int64(v);
const nullOf = (t: Field['type']): Scalar => new ScalarClass(t, null);
const NULL = new LiteralExpr(ScalarClass.null());
