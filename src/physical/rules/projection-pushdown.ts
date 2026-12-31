// Ported from Apache DataFusion's physical-optimizer/projection_pushdown.rs (Apache-2.0).
/* Moves projections down, and lets joins compare values computed once per input row instead of once per pair. */
import { type ColumnIndex, JoinFilter, type Side, isExistence } from '../../exec/join-utils.ts';
import { projectWithAsync } from '../../exec/async.ts';
import { NestedLoopJoinExec } from '../../exec/join-nested.ts';
import { simplifyProjection } from '../../exec/project.ts';
import { Schema } from '../../arrow/datatype.ts';
import { internalErr } from '../../util/errors.ts';
import { Column, LambdaVariable, type PhysicalExpr, columnsOf, isVolatile, mapChildren, mapUp, some } from '../expr.ts';
import { type ExecutionPlan, transformDown, transformUp } from '../plan.ts';
import { type ProjectionExpr, columnProjection } from '../projection.ts';
import type { PhysicalRule } from './rule.ts';

/** Changes columns, and moves lambda parameters, which are numbered after the input columns. */
function remap(e: PhysicalExpr, before: number, after: number, column: (c: Column) => Column): PhysicalExpr {
  return mapUp(e, (x) => {
    if (x.kind === 'column') { const c = column(x); return c.equals(x) ? x : c; }
    if (x.kind !== 'lambdaVar' || before === after) return x;
    if (x.index < before) throw internalErr(`Lambda parameter ${x} precedes the ${before} input columns`);
    return new LambdaVariable(after + x.index - before, x.variable);
  });
}
interface Rewritten { readonly plan: ExecutionPlan; readonly filter: JoinFilter }
/** Has an input compute the parts of the condition that only need its columns. Null if there are none. */
function precompute(input: ExecutionPlan, other: Schema, side: Side, f: JoinFilter, alias: () => string): Rewritten | null {
  const { fields } = input.schema, exprs: ProjectionExpr[] = columnProjection(fields.map((_, i) => i), input.schema), columns: ColumnIndex[] = [...f.columns], width = columns.length;
  const uses = (e: PhysicalExpr, s: ColumnIndex['side']): boolean => some(e, (x) => x.kind === 'column' && columns[x.index]!.side === s);
  const rewrite = (e: PhysicalExpr): PhysicalExpr => {
    if (e.kind === 'lambda' || !uses(e, side)) return e;
    if (uses(e, side === 'left' ? 'right' : 'left') || isVolatile(e)) return mapChildren(e, rewrite);
    if (e.children().length === 0) return e;
    const name = alias();
    const own = remap(e, width, fields.length, (c) => { const { index } = columns[c.index]!; return new Column(fields[index]!.name, index); });
    columns.push({ side, index: exprs.length });
    exprs.push({ expr: own, name });
    return new Column(name, columns.length - 1);
  };
  const e = rewrite(f.expr);
  if (columns.length === width) return null;
  const plan = projectWithAsync(exprs, input), of = (c: ColumnIndex): Schema => (c.side === side ? plan.schema : other);
  return { plan, filter: new JoinFilter(remap(e, width, columns.length, (c) => c), columns, new Schema(columns.map((c) => of(c).fields[c.index]!))) };
}
/** Leaves out columns that the condition no longer reads. */
function trimFilter(f: JoinFilter, left: Schema, right: Schema): JoinFilter {
  const used = [...new Set(columnsOf(f.expr).map((c) => c.index))].sort((a, b) => a - b), columns = used.map((i) => f.columns[i]!);
  return new JoinFilter(remap(f.expr, f.columns.length, columns.length, (c) => new Column(c.name, used.indexOf(c.index))), columns, new Schema(columns.map((c) => (c.side === 'left' ? left : right).fields[c.index]!)));
}
function pushFilterParts(p: ExecutionPlan, alias: () => string): ExecutionPlan {
  if (!(p instanceof NestedLoopJoinExec) || p.type.endsWith('Mark') || p.filter === null) return p;
  const l = precompute(p.left, p.right.schema, 'left', p.filter, alias), left = l?.plan ?? p.left;
  const r = precompute(p.right, left.schema, 'right', l?.filter ?? p.filter, alias), right = r?.plan ?? p.right;
  const filter = r?.filter ?? l?.filter;
  if (filter === undefined) return p;
  const nl = p.left.schema.fields.length, nr = p.right.schema.fields.length, more = left.schema.fields.length - nl, range = (from: number, n: number): number[] => Array.from({ length: n }, (_, i) => from + i);
  const projection = p.projection !== null ? p.projection.map((i) => (i >= nl ? i + more : i)) : !isExistence(p.type) ? [...range(0, nl), ...range(nl + more, nr)] : range(0, p.type.startsWith('Left') ? nl : nr);
  return new NestedLoopJoinExec(left, right, trimFilter(filter, left.schema, right.schema), p.type, projection);
}
export const projectionPushdown: PhysicalRule = {
  name: 'ProjectionPushdown',
  optimize(p) {
    let n = 0;
    const alias = (): string => `join_proj_push_down_${++n}`;
    return transformDown(transformUp(p, (x) => pushFilterParts(x, alias)), simplifyProjection);
  },
};
