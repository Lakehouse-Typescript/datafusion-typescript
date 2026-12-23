// Ported from Apache DataFusion's physical-expr/projection.rs (Apache-2.0).
/* Lists of output expressions, and how they rename the columns of what they read. */
import { DataType as D, Field, Schema, isInteger, typeEquals } from '../arrow/datatype.ts';
import { RecordBatch } from '../arrow/batch.ts';
import { Scalar, type Vector, toVector } from '../arrow/vector.ts';
import { getField } from '../functions/core.ts';
import { internalErr } from '../util/errors.ts';
import type { Metric } from './metrics.ts';
import { type ColumnStatistics, type Precision, type Statistics, UNKNOWN_COLUMN, castPrecision, exactly, primitiveWidth, roughly, times, timesScalar, toSumType, withByteSize } from './statistics.ts';
import { Column, Literal, type PhysicalExpr, PhysicalSortKey, ScalarCall, columnsOf, mapUp, widens } from './expr.ts';

/** One output column: what to compute and what to call it. */
export interface ProjectionExpr { readonly expr: PhysicalExpr; readonly name: string }
export const projectionText = (p: ProjectionExpr): string => (p.expr.toString() === p.name ? p.name : `${p.expr} as ${p.name}`);
export const columnProjection = (indices: readonly number[], s: Schema): ProjectionExpr[] => indices.map((i) => ({ expr: new Column(s.fields[i]!.name, i), name: s.fields[i]!.name }));
export function projectSchema(ps: readonly ProjectionExpr[], s: Schema): Schema {
  return new Schema(ps.map((p) => { const f = p.expr.field(s); return new Field(p.name, f.type, f.nullable, f.metadata); }), s.metadata);
}
/** Columns the expressions read, ascending. */
export const columnsRead = (es: readonly PhysicalExpr[]): number[] => [...new Set(es.flatMap((e) => e.columns))].sort((a, b) => a - b);
/** Computes the output columns for one batch. `times` measures each expression. */
export function projectBatch(ps: readonly ProjectionExpr[], out: Schema, b: RecordBatch, times: readonly Metric[] | null = null): RecordBatch {
  const n = b.numRows;
  return new RecordBatch(out, ps.map((p, i): Vector => { const stop = times?.[i]!.time(), v = toVector(p.expr.evaluate(b), n); stop?.(); return v; }), n);
}
/**
 * Moves an expression through a projection. `inline` replaces each column by the expression that computes it, going
 * towards the input; otherwise each column becomes the output column that passes it on, or the result is null.
 */
export function throughProjection(e: PhysicalExpr, ps: readonly ProjectionExpr[], inline: boolean): PhysicalExpr | null {
  if (inline) {
    return mapUp(e, (x) => {
      if (x.kind !== 'column') return x;
      const p = ps[x.index];
      if (p === undefined) throw internalErr(`Column index ${x.index} out of bounds for projected expressions of length ${ps.length}`);
      return p.expr.equals(x) ? x : p.expr;
    });
  }
  const at = new Map<string, Column>();
  ps.forEach((p, i) => { if (p.expr.kind === 'column' && !at.has(p.expr.key)) at.set(p.expr.key, new Column(p.name, i)); });
  if (columnsOf(e).some((c) => !at.has(c.key))) return null;
  return mapUp(e, (x) => (x.kind === 'column' ? at.get(x.key)! : x));
}
export interface ProjectionTarget { readonly expr: PhysicalExpr; readonly index: number }
/** Which output columns each input expression ends up in. */
export class ProjectionMapping {
  readonly entries: ReadonlyMap<string, { readonly source: PhysicalExpr; readonly targets: readonly ProjectionTarget[] }>;
  constructor(entries: Iterable<readonly [PhysicalExpr, readonly ProjectionTarget[]]>) {
    const m = new Map<string, { source: PhysicalExpr; targets: ProjectionTarget[] }>();
    for (const [source, targets] of entries) m.set(source.key, { source: m.get(source.key)?.source ?? source, targets: [...targets] });
    this.entries = m;
  }
  static of(ps: readonly ProjectionExpr[], input: Schema): ProjectionMapping {
    const m = new Map<string, readonly [PhysicalExpr, ProjectionTarget[]]>();
    const add = (source: PhysicalExpr, t: ProjectionTarget): void => { const e = m.get(source.key); if (e === undefined) m.set(source.key, [source, [t]]); else e[1].push(t); };
    ps.forEach(({ expr, name }, index) => {
      for (const c of columnsOf(expr)) if (input.fields[c.index]?.name !== c.name) throw internalErr(`Assertion failed: col.name() == matching_name: Input field name ${input.fields[c.index]?.name} does not match with the projection expression ${c.name}`);
      const target = new Column(name, index);
      add(expr, { expr: target, index });
      if (expr.kind !== 'call' || !expr.func.structFields || expr.returnField.type.kind !== 'Struct') return;
      const members = expr.returnField.type.fields;
      for (const f of expr.func.structFields(expr.args.map((a) => (a.kind === 'literal' ? a.value : null))) ?? []) {
        const field = members.find((x) => x.name === f.name);
        if (field !== undefined) add(expr.args[f.arg]!, { expr: new ScalarCall(getField, [target, new Literal(Scalar.utf8(f.name))], field, expr.session), index });
      }
    });
    return new ProjectionMapping(m.values());
  }
  static ofIndices(indices: readonly number[], s: Schema): ProjectionMapping { return ProjectionMapping.of(columnProjection(indices, s), s); }
  get(e: PhysicalExpr): readonly ProjectionTarget[] | null { return this.entries.get(e.key)?.targets ?? null; }
  /** The same mapping with its sources rewritten. Sources that become equal keep the last one's targets. */
  mapSources(f: (e: PhysicalExpr) => PhysicalExpr): ProjectionMapping { return new ProjectionMapping([...this.entries.values()].map((e) => [f(e.source), e.targets] as const)); }
}
/** Orderings after a table's columns moved: matched by name, cut off at the first column that is gone. */
export function projectOrdering(keys: readonly PhysicalSortKey[], s: Schema): PhysicalSortKey[] {
  const out: PhysicalSortKey[] = [];
  for (const k of keys) {
    if (columnsOf(k.expr).some((c) => s.indexOf(c.name) < 0)) break;
    out.push(k.withExpr(mapUp(k.expr, (x) => { if (x.kind !== 'column') return x; const i = s.indexOf(x.name); return i === x.index ? x : new Column(x.name, i); })));
  }
  return out;
}

/** Statistics of the columns that expressions compute from `input`. */
export function projectedStatistics(ps: readonly ProjectionExpr[], s: Statistics, input: Schema, out: Schema): Statistics {
  const { rows } = s;
  const columns = ps.map(({ expr }): ColumnStatistics => {
    if (expr.kind !== 'literal') return through(expr, s.columns, input);
    const { value } = expr, v = exactly(value);
    if (value.isNull) return { min: v, max: v, sum: v, distinct: exactly(0), nulls: rows?.exact === true ? rows : null, bytes: exactly(0) };
    const width = primitiveWidth(value.type), sum = toSumType(v);
    let total: Precision<Scalar> = null;
    if (sum !== null && rows !== null) { try { total = timesScalar(sum, castPrecision({ value: new Scalar(D.UInt64, rows.value), exact: rows.exact }, sum.value.type)); } catch { /* not a number */ } }
    return { min: v, max: v, sum: total, distinct: rows?.value === 0 ? rows : rows?.exact === true ? exactly(1) : roughly(1), nulls: exactly(0), bytes: width === null ? null : times(rows, exactly(width)) };
  });
  return { ...withByteSize(s, out), columns };
}
function through(e: PhysicalExpr, columns: readonly ColumnStatistics[], input: Schema): ColumnStatistics {
  if (e.kind === 'column') return columns[e.index] ?? UNKNOWN_COLUMN;
  if (e.kind !== 'cast') return UNKNOWN_COLUMN;
  const c = through(e.expr, columns, input), from = e.expr.typeOf(input), to = e.to;
  if (typeEquals(from, to) || (c.min !== null && c.max !== null && typeEquals(c.min.value.type, to) && typeEquals(c.max.value.type, to))) return c;
  const converted = (p: Precision<Scalar>): Precision<Scalar> => { try { return castPrecision(p, to); } catch { return null; } };
  const min = converted(c.min), max = converted(c.max);
  const whole = [c.min, c.max, min, max].every((p) => p !== null && p.exact && isInteger(p.value.type) && !p.value.isNull);
  return widens(from, to) || whole ? { min, max, nulls: c.nulls, distinct: c.distinct, sum: null, bytes: null } : UNKNOWN_COLUMN;
}
