// Ported from Apache DataFusion's physical-optimizer/eliminate_constant_join.rs (Apache-2.0).
/* Replaces joins with a single row of constants by a projection. */
import type { Schema } from '../../arrow/datatype.ts';
import { PlaceholderRowExec } from '../../exec/basic.ts';
import { FilterExec } from '../../exec/filter.ts';
import { CrossJoinExec } from '../../exec/join-cross.ts';
import { NestedLoopJoinExec } from '../../exec/join-nested.ts';
import type { JoinFilter } from '../../exec/join-utils.ts';
import { ProjectionExec } from '../../exec/project.ts';
import { internalErr } from '../../util/errors.ts';
import { Column, type PhysicalExpr, mapUp, some } from '../expr.ts';
import { type ExecutionPlan, transformUp } from '../plan.ts';
import { simplifyExpr } from '../simplify.ts';
import type { PhysicalRule } from './rule.ts';

/** The literals of a plan that gives exactly one row of them. */
function constantRow(p: ExecutionPlan): PhysicalExpr[] | null {
  if (!(p instanceof ProjectionExec)) return null;
  const { input } = p, below = input instanceof PlaceholderRowExec ? (input.partitioning.count === 1 ? [] : null) : constantRow(input);
  if (below === null) return null;
  const row: PhysicalExpr[] = [];
  for (const { expr } of p.exprs) {
    try {
      const e = simplifyExpr(mapUp(expr, (x) => (x.kind === 'column' ? below[x.index] ?? x : x)), input.schema);
      if (e.kind !== 'literal') return null;
      row.push(e);
    } catch { return null; }
  }
  return row;
}
const passOn = (p: ExecutionPlan): PhysicalExpr[] => p.schema.fields.map((f, i) => new Column(f.name, i));
function eliminate(left: ExecutionPlan, right: ExecutionPlan, filter: JoinFilter | null, projection: readonly number[] | null, schema: Schema): ExecutionPlan | null {
  const l = constantRow(left), r = l === null ? constantRow(right) : null;
  if (l === null && r === null) return null;
  const sides = { left: l ?? passOn(left), right: r ?? passOn(right) }, both = [...sides.left, ...sides.right];
  const replace = (x: PhysicalExpr): PhysicalExpr => {
    if (x.kind !== 'column') return x;
    const from = filter?.columns[x.index];
    if (from === undefined) throw internalErr('Unmapped join filter column');
    const e = from.side === 'none' ? undefined : sides[from.side][from.index];
    if (e === undefined) throw internalErr('Join filter column out of range');
    return e;
  };
  const other = l === null ? left : right, input = filter === null ? other : new FilterExec(mapUp(filter.expr, replace), other);
  const out = projection === null ? both : projection.map((i) => both[i]!);
  return new ProjectionExec(out.map((expr, i) => ({ expr, name: schema.fields[i]!.name })), input, schema);
}
export const eliminateConstantJoin: PhysicalRule = {
  name: 'EliminateConstantJoin',
  optimize: (plan) => transformUp(plan, (p) => {
    if (p instanceof CrossJoinExec) return eliminate(p.left, p.right, null, null, p.schema) ?? p;
    if (!(p instanceof NestedLoopJoinExec) || p.type !== 'Inner' || (p.filter !== null && some(p.filter.expr, (e) => e.kind === 'lambda'))) return p;
    return eliminate(p.left, p.right, p.filter, p.projection, p.schema) ?? p;
  }),
};
