import type { RecordBatch } from '../arrow/batch.ts';
import type { SortColumn } from '../arrow/sort.ts';
import type { Ordering } from '../physical/equivalence.ts';
import type { PhysicalSortKey } from '../physical/expr.ts';
import { throughProjection } from '../physical/projection.ts';
import type { ProjectionExec } from './project.ts';

/** Sort columns of a batch. */
export const sortColumns = (keys: Ordering, b: RecordBatch): SortColumn[] => keys.map((k) => ({ values: k.expr.column(b), descending: k.descending, nullsFirst: k.nullsFirst }));

/** Sort keys in terms of the input of a projection's output, or null where the projection drops what they need. */
export function keysThroughProjection(keys: Ordering, p: ProjectionExec): PhysicalSortKey[] | null {
  if (p.exprs.length >= p.input.schema.fields.length) return null;
  const out: PhysicalSortKey[] = [];
  for (const k of keys) { const e = throughProjection(k.expr, p.exprs, false); if (e === null) return null; out.push(k.withExpr(e)); }
  return out;
}
