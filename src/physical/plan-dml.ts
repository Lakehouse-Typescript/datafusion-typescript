// Ported from Apache DataFusion's core/physical_planner.rs (Apache-2.0).
/* Plans INSERT, DELETE, UPDATE and TRUNCATE. Tables get conditions and assignments, not a plan of the rows to change. */
import { RecordBatch } from '../arrow/batch.ts';
import { DataType as D } from '../arrow/datatype.ts';
import { Scalar, toVector } from '../arrow/vector.ts';
import { DataSourceExec, MemorySource } from '../exec/source.ts';
import { ColumnExpr, type Expr, columnsOf, conjuncts, exprKey, mapUp } from '../logical/expr.ts';
import type { Dml, LogicalPlan } from '../logical/plan.ts';
import { TableRef } from '../logical/schema.ts';
import type { SessionState } from '../session/state.ts';
import { DataFusionError, notImpl } from '../util/errors.ts';
import type { ExecutionPlan } from './plan.ts';

/** Two references are the same table if every part that both give is equal. */
const sameTable = (a: TableRef, b: TableRef): boolean => a.table === b.table && (a.schema === null || b.schema === null || a.schema === b.schema) && (a.catalog === null || b.catalog === null || a.catalog === b.catalog);
export const stripQualifiers = (e: Expr): Expr => mapUp(e, (x) => (x.kind === 'column' && x.relation !== null ? new ColumnExpr(null, x.name) : x));
/** Inputs of a plan, itself first. Stops where `f` returns false. */
function walkInputs(p: LogicalPlan, f: (p: LogicalPlan) => boolean | void): boolean { return f(p) !== false && p.inputs().every((i) => walkInputs(i, f)); }

/** Conditions on the rows of a table, or null if no row can match. */
function conditions(input: LogicalPlan, target: TableRef, op: 'DELETE' | 'UPDATE'): Expr[] | null {
  const names = [target], found = new Map<string, Expr>(), refuse = (why: string): DataFusionError => notImpl(`${op} on table '${target}' ${why}`);
  walkInputs(input, (p) => { if (p.kind === 'subqueryAlias' && p.input.kind === 'tableScan' && sameTable(p.input.table, target)) names.push(new TableRef(p.alias.toString())); });
  const onTarget = (e: Expr): boolean => columnsOf(e).every(({ relation: r }) => r === null || names.some((n) => sameTable(r, n)));
  const add = (e: Expr): void => { const q = stripQualifiers(e), k = exprKey(q); if (!found.has(k)) found.set(k, q); };
  const some = walkInputs(input, (p) => {
    switch (p.kind) {
      case 'empty': if (!p.oneRow) return false; break;
      case 'join': throw refuse(`with an IN or an EXISTS subquery in its WHERE clause is not supported: the optimizer rewrites the subquery into a ${p.type} join, and the condition does not reach the table provider`);
      case 'filter': for (const e of conjuncts(p.predicate)) { if (!onTarget(e)) throw refuse('with a WHERE clause that references another table is not supported'); add(e); } return true;
      case 'tableScan': if (sameTable(p.table, target)) p.filters.flatMap(conjuncts).forEach(add); return true;
      case 'projection': case 'subqueryAlias': case 'sort': case 'repartition': case 'limit': case 'subquery': return true;
      default: break;
    }
    throw refuse(`is not supported: the statement plan contains "${p.label()}", and its effect on the rows cannot reach the table provider as a filter`);
  });
  return some ? [...found.values()] : null;
}
/** New values of an UPDATE. Columns that stay as they are do not count. */
function assignments(p: LogicalPlan): [string, Expr][] {
  let out: [string, Expr][] = [];
  walkInputs(p, (x) => {
    if (x.kind !== 'projection') return true;
    out = x.exprs.flatMap((e) => (e.kind !== 'alias' || (e.expr.kind === 'column' && e.expr.name === e.name) ? [] : [[e.name, stripQualifiers(e.expr)] as [string, Expr]]));
    return false;
  });
  return out;
}
function nothingChanged(node: Dml): ExecutionPlan {
  const s = node.schema.toArrow();
  return new DataSourceExec(new MemorySource([[new RecordBatch(s, [toVector(new Scalar(D.UInt64, 0), 1)], 1)]], s));
}
const KIND = { base: 'Base', view: 'View', temporary: 'Temporary' } as const;
/** `input` plans the rows to insert or to change. */
export async function planDml(node: Dml, state: SessionState, input: () => Promise<ExecutionPlan>): Promise<ExecutionPlan> {
  const { target, table } = node, { k } = node.op;
  /** A provider without a method for `op` gives undefined. */
  const named = async (op: string, f: () => Promise<ExecutionPlan | undefined>): Promise<ExecutionPlan> => {
    try {
      const p = await f();
      if (p === undefined) throw notImpl(`${op} not supported for ${KIND[target.type ?? 'base']} table`);
      return p;
    } catch (e) { throw e instanceof DataFusionError ? e.context(`${op} operation on table '${table}'`) : e; }
  };
  const rows = await input();
  switch (k) {
    case 'append': case 'overwrite': case 'replace':
      if (target.insertInto === undefined) throw notImpl('Insert into not implemented for this table');
      return target.insertInto(state, rows, k);
    case 'delete': case 'update': {
      const op = k === 'delete' ? 'DELETE' : 'UPDATE', filters = conditions(node.input, table, op);
      if (filters === null) return nothingChanged(node);
      return named(op, async () => (k === 'delete' ? target.deleteFrom?.(state, filters) : target.update?.(state, assignments(node.input), filters)));
    }
    case 'truncate': return named('TRUNCATE', async () => target.truncate?.(state));
    case 'merge': return named('MERGE INTO', async () => undefined);
    case 'ctas': throw notImpl('Unsupported logical plan: Dml(Ctas)');
  }
}
