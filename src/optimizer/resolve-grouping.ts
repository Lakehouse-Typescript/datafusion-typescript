// Ported from Apache DataFusion's resolve_grouping_function.rs (Apache-2.0).
import { DataType as D, type DataType } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import { type AggregateExpr, AliasExpr, BinaryExpr, ColumnExpr, type Expr, LiteralExpr, exprKey } from '../logical/expr.ts';
import { Aggregate, GROUPING_ID, type LogicalPlan, Projection, groupColumns, planUpAll } from '../logical/plan.ts';
import { columnAt } from '../logical/builder.ts';
import { internalErr, planErr } from '../util/errors.ts';
import type { AnalyzerRule } from './analyzer.ts';

/** The call behind any aliases when it is `grouping(...)`. */
function groupingCall(e: Expr): AggregateExpr | null {
  if (e.kind === 'alias') return groupingCall(e.expr);
  return e.kind === 'aggregate' && e.func.name === 'grouping' ? e : null;
}
/** Builds the bits of `grouping(a, b)` from the id that says which keys a row was not grouped by. */
function fromId(call: AggregateExpr, keys: readonly Expr[], bits: ReadonlyMap<string, number>, idType: DataType | null): Expr {
  const { args } = call, missing = args.find((a) => !bits.has(exprKey(a)));
  if (missing !== undefined) throw planErr(`Argument ${missing} to grouping function is not in grouping columns ${keys.join(', ')}`);
  if (idType === null) return new LiteralExpr(Scalar.int32(0));
  const lit = (v: number | bigint): Expr => new LiteralExpr(new Scalar(idType, v)), id = new ColumnExpr(null, GROUPING_ID), n = args.length;
  const at = args.map((a) => bits.get(exprKey(a))!);
  if (n === bits.size && at.every((b, i) => b === n - 1 - i)) return new BinaryExpr(id, '&', lit(n < 53 ? 2 ** n - 1 : (1n << BigInt(n)) - 1n)).cast(D.Int32);
  if (n === 0) throw internalErr('Grouping sets should contains at least one element');
  const parts = at.map((bit, i): Expr => {
    const to = n - 1 - i, one = new BinaryExpr(id, '&', lit(bit < 53 ? 2 ** bit : 1n << BigInt(bit)));
    return bit < to ? new BinaryExpr(one, '<<', lit(to - bit)) : bit > to ? new BinaryExpr(one, '>>', lit(bit - to)) : one;
  });
  return parts.reduceRight((a, b) => new BinaryExpr(a, '|', b)).cast(D.Int32);
}
function resolve(p: LogicalPlan): LogicalPlan {
  if (p.kind !== 'aggregate' || !p.aggs.some((e) => groupingCall(e) !== null)) return p;
  const keys = p.hasSets ? groupColumns(p.group) : p.group, n = p.keyCount - (p.hasSets ? 1 : 0), bits = new Map<string, number>();
  for (let i = keys.length - 1; i >= 0; i--) bits.set(exprKey(keys[i]!), keys.length - 1 - i);
  const out: Expr[] = Array.from({ length: n }, (_, i) => columnAt(p.schema, i)), kept: Expr[] = [], idType = p.hasSets ? p.schema.field(n).type : null;
  p.aggs.forEach((e, i) => {
    const call = groupingCall(e), c = columnAt(p.schema, p.keyCount + i);
    if (call === null) { kept.push(e); out.push(c); } else out.push(e.kind === 'alias' ? new AliasExpr(fromId(call, keys, bits, idType), e.name, e.relation) : new AliasExpr(fromId(call, keys, bits, idType), c.name, c.relation));
  });
  return new Projection(out, new Aggregate(p.input, p.group, kept));
}
/** Replaces `grouping(...)` calls by arithmetic on the grouping id. */
export const resolveGrouping: AnalyzerRule = { name: 'resolve_grouping_function', analyze: (plan) => planUpAll(plan, resolve) };
