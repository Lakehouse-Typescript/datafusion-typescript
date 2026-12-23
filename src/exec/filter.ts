// Ported from Apache DataFusion's physical-plan/filter.rs (Apache-2.0).
/* Keeping the rows for which a condition is true. */
import type { RecordBatch } from '../arrow/batch.ts';
import { type Schema, isString, typeToString } from '../arrow/datatype.ts';
import { exactText } from '../arrow/intern.ts';
import { scalarEq } from '../arrow/scalar.ts';
import { Scalar, type Vector, maskToIndices } from '../arrow/vector.ts';
import type { Config } from '../session/config.ts';
import { internalErr, planErr } from '../util/errors.ts';
import type { Interval } from '../logical/interval.ts';
import type { ConstantExpr, EquivalenceProperties } from '../physical/equivalence.ts';
import { type PhysicalExpr, TRUE, columnsOf, conjoin, conjunctsOf, isTrue, test } from '../physical/expr.ts';
import { projectPartitioning } from '../physical/partitioning.ts';
import { type Cardinality, type ChildFilters, type DisplayFormat, ExecutionPlan, type FilterAnswer, type FilterOutcome, type FilterPhase, PlanProperties, type TaskContext, answerIfAll, passFilters, remapFilter } from '../physical/plan.ts';
import { ProjectionMapping, throughProjection } from '../physical/projection.ts';
import { analyze, hasRanges } from '../physical/ranges.ts';
import { type ColumnStatistics, type Precision, type Statistics, type StatisticsOf, UNKNOWN_COLUMN, exactly, inexact, inexactStatistics, isSingleton, least, limitStatistics, projectStatistics, roughly, scaled, statisticsOf } from '../physical/statistics.ts';
import { Coalescer } from './batches.ts';
import { limitInput } from './limit.ts';
import { type ProjectionExec, embedProjection, projectionOver, selectColumns } from './project.ts';

export interface FilterOptions { readonly projection?: readonly number[] | null; readonly selectivity?: number; readonly fetch?: number | null }
export class FilterExec extends ExecutionPlan {
  readonly name = 'FilterExec';
  readonly predicate: PhysicalExpr;
  readonly input: ExecutionPlan;
  /** Columns of the input that come out. */
  readonly projection: readonly number[] | null;
  /** Percentage of rows assumed to pass when nothing better is known. */
  readonly selectivity: number;
  override readonly fetch: number | null;
  constructor(predicate: PhysicalExpr, input: ExecutionPlan, { projection = null, selectivity = 20, fetch = null }: FilterOptions = {}) {
    super();
    const t = predicate.typeOf(input.schema);
    if (t.kind !== 'Boolean') throw planErr(`Filter predicate must return BOOLEAN values, got ${typeToString(t)}`);
    if (selectivity > 100) throw planErr(`Default filter selectivity value needs to be less than or equal to 100`);
    this.predicate = predicate;
    this.input = input;
    this.projection = projection;
    this.selectivity = selectivity;
    this.fetch = fetch;
  }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  private with(o: { readonly predicate?: PhysicalExpr; readonly input?: ExecutionPlan } & FilterOptions): FilterExec { return new FilterExec(o.predicate ?? this.predicate, o.input ?? this.input, { ...this, ...o }); }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return this.with({ input: c[0]! }); }
  withFilterProjection(projection: readonly number[] | null): FilterExec { return this.with({ projection }); }
  override withFetch(fetch: number | null): ExecutionPlan { return this.with({ fetch }); }
  protected computeProperties(): PlanProperties {
    const { input, predicate, projection } = this, { schema, properties: p } = input;
    let eq = input.equivalence.clone();
    const { columns } = filterStatistics(schema, statisticsOf(input), predicate, this.selectivity);
    for (const c of conjunctsOf(predicate)) if (c.kind === 'binary' && c.op === '=' && (c.left.kind === 'column' || c.right.kind === 'column')) eq.addEqual(c.left, c.right);
    eq.addConstants(columnsOf(predicate).filter((c) => isSingleton(columns[c.index]!)).map((expr) => ({ expr, constant: { uniform: columns[expr.index]!.min!.value } })));
    eq.addConstants(predicateConstants(input.equivalence, predicate));
    let { partitioning } = input;
    if (projection !== null) {
      const m = ProjectionMapping.ofIndices(projection, schema);
      partitioning = projectPartitioning(partitioning, m, eq);
      eq = eq.project(m, schema.project(projection));
    }
    return new PlanProperties(eq, partitioning, { emission: p.emission, boundedness: p.boundedness });
  }
  display(format: DisplayFormat): string {
    const { projection, fetch } = this, { fields } = this.input.schema;
    if (format === 'tree') return `${fetch === null ? '' : `fetch=${fetch}\n`}predicate=${this.predicate.sql()}`;
    return `FilterExec: ${this.predicate}${projection === null ? '' : `, projection=[${projection.map((i) => `${fields[i]!.name}@${i}`).join(', ')}]`}${fetch === null ? '' : `, fetch=${fetch}`}`;
  }
  override maintainsOrder(): readonly boolean[] { return [true]; }
  override expressions(): readonly PhysicalExpr[] { return [this.predicate]; }
  override get cardinality(): Cardinality { return 'lowerEqual'; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics {
    const s = filterStatistics(this.input.schema, of(this.input, partition), this.predicate, this.selectivity);
    return projectStatistics(this.fetch === null ? s : this.limited(s, this.fetch, partition), this.projection);
  }
  private limited(s: Statistics, fetch: number, partition: number | null): Statistics {
    if (s.rows !== null && s.rows.value <= fetch) return s;
    const n = this.input.partitioning.count, one = partition !== null || n <= 1;
    const r = limitStatistics(one ? s : inexactStatistics(s), one ? fetch : fetch * n);
    if (r.rows?.exact === true && r.rows.value === 0) return { rows: r.rows, bytes: exactly(0), columns: r.columns.map(() => EMPTY_COLUMN) };
    const columns = r.columns.map((c, i): ColumnStatistics => {
      const d = s.columns[i]!, noNulls = is(d.nulls, 0), single = noNulls && fetch > 0 && isSingleton(d);
      return {
        ...c, ...(single ? { min: d.min, max: d.max } : {}), nulls: noNulls ? d.nulls : capped(c.nulls, r.rows),
        distinct: is(d.distinct, 0) || (single && is(d.distinct, 1)) ? d.distinct : c.distinct,
      };
    });
    const { predicate: p } = this;
    if (p.kind === 'isNull' && !p.negated && p.expr.kind === 'column' && columns[p.expr.index] !== undefined) columns[p.expr.index] = { ...columns[p.expr.index]!, nulls: r.rows };
    return { ...r, columns };
  }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null {
    if (p.exprs.length < p.input.schema.fields.length) {
      const predicate = throughProjection(this.predicate, p.exprs, false);
      if (predicate !== null) return this.with({ predicate, input: projectionOver(p, this.input), projection: null });
    }
    return embedProjection(p, this.schema.fields.length, (columns) => this.with({ projection: this.projection === null ? columns : columns.map((i) => this.projection![i]!) }));
  }
  private get mapping(): ReadonlyMap<number, number> | null { return this.projection === null ? null : new Map(this.projection.map((to, from) => [from, to])); }
  override filtersForChildren(phase: FilterPhase, parent: readonly PhysicalExpr[], _config: Config): readonly ChildFilters[] {
    return [passFilters(parent, this.input, this.mapping, phase === 'pre' ? conjunctsOf(this.predicate) : [])];
  }
  override acceptFilters(phase: FilterPhase, o: FilterOutcome, _config: Config): FilterAnswer {
    if (phase !== 'pre') return answerIfAll(o);
    const { input, projection, fetch, mapping } = this;
    const left = o.parent.filter((f) => !f.by.every(Boolean)).map(({ filter }) => {
      const f = projection === null ? filter : remapFilter(filter, input.schema, mapping);
      if (f === null) throw internalErr(`Parent filter ${filter} references a column that is not in the FilterExec projection [${projection!.join(', ')}]`);
      return f;
    });
    const predicate = conjoin([...left, ...o.own[0]!.filter((f) => !f.supported).map((f) => f.filter)]) ?? TRUE;
    const handled = o.parent.map(() => true);
    if (isTrue(predicate)) return { handled, plan: selectColumns(fetch === null ? input : limitInput(input, fetch), projection) };
    return { handled, plan: predicate.equals(this.predicate) ? null : this.with({ predicate }) };
  }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { predicate, projection, fetch } = this, ready = new Coalescer(this.schema, ctx.batchSize, fetch), endless = this.input.isUnbounded;
    const share = ctx.analyze ? ctx.metrics(this).ratio('selectivity', partition, { level: 'summary' }) : null;
    for await (const b of this.input.execute(partition, ctx)) {
      const m = test(predicate, b), all = m instanceof Scalar;
      if (m.type.kind !== 'Boolean') throw internalErr('Cannot create filter_array from non-boolean predicates');
      share?.addRatio(0, b.numRows);
      if (all ? m.value === true : true) {
        const p = projection === null ? b : b.project(projection), rows = all ? null : maskToIndices(m as Vector);
        ready.push(rows === null || rows.length === b.numRows ? p : p.take(rows));
        // Rows do not wait for others that may come much later.
        if (endless) ready.finish();
      }
      for (let r = ready.take(); r !== null; r = ready.take()) { share?.addRatio(r.numRows, 0); yield r; }
      if (ready.isFull) break;
    }
    ready.finish();
    for (let r = ready.take(); r !== null; r = ready.take()) { share?.addRatio(r.numRows, 0); yield r; }
  }
}
/** Columns that `=` in the predicate ties to a constant. */
export function predicateConstants(input: EquivalenceProperties, predicate: PhysicalExpr): ConstantExpr[] {
  const out: ConstantExpr[] = [];
  for (const c of conjunctsOf(predicate)) {
    if (c.kind !== 'binary' || c.op !== '=') continue;
    const l = input.group.constantOf(c.left), r = input.group.constantOf(c.right);
    if (l !== null) out.push({ expr: c.right, constant: r ?? l }); else if (r !== null) out.push({ expr: c.left, constant: r });
  }
  return out;
}

const is = (p: Precision<number>, n: number): boolean => p !== null && p.exact && p.value === n;
export const EMPTY_COLUMN: ColumnStatistics = { ...UNKNOWN_COLUMN, nulls: exactly(0), distinct: exactly(0), bytes: exactly(0) };
const capped = (n: Precision<number>, rows: Precision<number>): Precision<number> => (rows === null ? inexact(n) : is(rows, 0) ? rows : least(inexact(n), rows));
const shrunk = (n: Precision<number>, share: number, rows: Precision<number>): Precision<number> => (is(rows, 0) ? rows : scaled(n, share));
const oneValue = (rows: Precision<number>): Precision<number> => (rows !== null && rows.value === 0 ? rows : rows?.exact === true ? exactly(1) : roughly(1));
/** What remains of the input's statistics after filtering. */
export function filterStatistics(schema: Schema, s: Statistics, predicate: PhysicalExpr, selectivity: number): Statistics {
  const parts = conjunctsOf(predicate), equal = equalities(parts);
  let share: number, rows: Precision<number>, columns: ColumnStatistics[];
  if (equal === null) { share = 0; rows = exactly(0); columns = s.columns.map(() => EMPTY_COLUMN); } else {
    const noNulls = nullRejecting(parts);
    if (hasRanges(predicate, schema)) {
      const a = analyze(predicate, schema, s.columns);
      share = a.selectivity;
      rows = scaled(s.rows, share);
      columns = a.ranges.map((r, i) => narrowed(r, s.columns[i]!, schema.fields[i]!.type, share, rows, noNulls.has(i)));
    } else {
      share = textSelectivity(predicate, schema, s, selectivity / 100) ?? guessedSelectivity(parts, s.columns, selectivity / 100);
      rows = scaled(s.rows, share);
      columns = inexactStatistics(s).columns.map((c, i) => ({ ...c, bytes: shrunk(c.bytes, share, rows), nulls: noNulls.has(i) ? exactly(0) : capped(c.nulls, rows), distinct: equal.has(i) ? oneValue(rows) : capped(c.distinct, rows) }));
    }
  }
  const most = matchLimit(parts, s);
  if (most !== null && rows !== null && rows.value > most) rows = roughly(most);
  return { rows, bytes: shrunk(s.bytes, share, rows), columns };
}
function narrowed(r: Interval | null, c: ColumnStatistics, type: Schema['fields'][number]['type'], share: number, rows: Precision<number>, noNulls: boolean): ColumnStatistics {
  if (r === null) { const none = exactly(Scalar.null(type)); return { nulls: exactly(0), min: none, max: none, sum: none, distinct: exactly(0), bytes: exactly(0) }; }
  const { lower, upper } = r, single = !lower.isNull && !upper.isNull && scalarEq(lower, upper);
  const bound = (v: Scalar): Precision<Scalar> => (v.isNull ? null : { value: v, exact: single });
  return { nulls: noNulls ? exactly(0) : capped(c.nulls, rows), min: bound(lower), max: bound(upper), sum: null, distinct: single ? oneValue(rows) : capped(c.distinct, rows), bytes: shrunk(c.bytes, share, rows) };
}
/** Columns compared to a literal with `=`, or null if no row can satisfy all of the comparisons. */
function equalities(parts: readonly PhysicalExpr[]): ReadonlySet<number> | null {
  const seen = new Map<number, Scalar>();
  for (const e of parts) {
    if (e.kind !== 'binary' || e.op !== '=') continue;
    for (const [c, v] of [[e.left, e.right], [e.right, e.left]] as const) {
      if (c.kind !== 'column' || v.kind !== 'literal' || v.value.isNull) continue;
      const old = seen.get(c.index);
      if (old !== undefined && !scalarEq(old, v.value)) return null;
      seen.set(c.index, v.value);
      break;
    }
  }
  return new Set(seen.keys());
}
function nullRejecting(parts: readonly PhysicalExpr[]): ReadonlySet<number> {
  const out = new Set<number>(), add = (e: PhysicalExpr): void => { if (e.kind === 'column') out.add(e.index); };
  for (const e of parts) {
    if (e.kind === 'like') { add(e.expr); add(e.pattern); } else if (e.kind === 'isNull') { if (e.negated) add(e.expr); } else if (e.kind === 'binary' && e.op !== 'AND' && e.op !== 'OR' && e.op !== 'IS DISTINCT FROM' && e.op !== 'IS NOT DISTINCT FROM') { add(e.left); add(e.right); }
  }
  return out;
}
/** The most rows that can match, from equality or IN on columns whose values are all different. */
function matchLimit(parts: readonly PhysicalExpr[], s: Statistics): number | null {
  let limit: number | null = null;
  for (const e of parts) {
    let column: PhysicalExpr | null = null;
    if (e.kind === 'inList') {
      if (e.negated || e.expr.kind !== 'column' || !e.list.every((x) => x.kind === 'literal')) continue;
      column = e.expr;
    } else if (e.kind === 'binary' && e.op === '=') {
      const [c, v] = e.left.kind === 'column' ? [e.left, e.right] : [e.right, e.left];
      if (c.kind === 'column' && v.kind === 'literal' && !v.value.isNull) column = c;
    }
    if (column?.kind !== 'column') continue;
    const c = s.columns[column.index];
    if (c === undefined || s.rows === null || c.distinct === null || c.nulls === null || c.distinct.value + c.nulls.value < s.rows.value) continue;
    const values = e.kind === 'inList' ? new Set(e.list.flatMap((x) => (x.kind === 'literal' && !x.value.isNull ? [exactText(x.value.value)] : []))).size : 1;
    limit = limit === null ? values : Math.min(limit, values);
  }
  return limit;
}
function guessedSelectivity(parts: readonly PhysicalExpr[], columns: readonly ColumnStatistics[], fallback: number): number {
  const distinct = (e: PhysicalExpr): number => (e.kind === 'column' ? columns[e.index]?.distinct?.value ?? 0 : 0);
  let share = 1, unknown = false;
  for (const e of parts) {
    const n = e.kind === 'binary' && e.op === '=' ? Math.max(distinct(e.left), distinct(e.right)) : 0;
    if (n > 0) share *= 1 / n; else unknown = true;
  }
  return unknown ? share * fallback : share;
}
/** For `text = 'x'` and LIKE. */
function textSelectivity(e: PhysicalExpr, schema: Schema, s: Statistics, fallback: number): number | null {
  let column: PhysicalExpr, literal: PhysicalExpr, negated: boolean;
  if (e.kind === 'binary' && (e.op === '=' || e.op === '!=')) { [column, literal] = e.left.kind === 'column' && e.right.kind === 'literal' ? [e.left, e.right] : [e.right, e.left]; negated = e.op === '!='; } else if (e.kind === 'like') { column = e.expr; literal = e.pattern; negated = e.negated; } else return null;
  if (column.kind !== 'column' || literal.kind !== 'literal' || !isString(schema.fields[column.index]!.type)) return null;
  const { value } = literal.value;
  if (value === null) return 0;
  if (typeof value !== 'string') return null;
  const c = s.columns[column.index]!, equal = c.distinct !== null && c.distinct.value > 0 ? 1 / c.distinct.value : fallback;
  let share = e.kind === 'like' ? likeSelectivity(value, e.ignoreCase, equal, fallback) : equal;
  if (negated) share = 1 - share;
  if (s.rows?.value === 0) return c.nulls === null ? share : 0;
  return s.rows !== null && c.nulls !== null ? (Math.max(s.rows.value - c.nulls.value, 0) * share) / s.rows.value : share;
}
function likeSelectivity(pattern: string, ignoreCase: boolean, equal: number, fallback: number): number {
  if (/^%+$/.test(pattern)) return 1;
  if (!/[%_]/.test(pattern.replace(/\\[^]/gu, ''))) return ignoreCase ? fallback : equal;
  return fallback * (pattern.startsWith('%') ? 1 : 0.5) * (/(?:^|[^\\])(?:\\[^])*%$/u.test(pattern) ? 1 : 0.5);
}
