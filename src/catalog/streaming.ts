// Ported from Apache DataFusion's catalog/streaming.rs (Apache-2.0).
import type { Schema } from '../arrow/datatype.ts';
import { type PartitionStream, StreamingTableExec } from '../exec/stream.ts';
import type { SortKey } from '../logical/expr.ts';
import { DFSchema } from '../logical/schema.ts';
import { EquivalenceProperties, ordering } from '../physical/equivalence.ts';
import { planSortKey } from '../physical/expr-planner.ts';
import { type Partitioning, projectPartitioning } from '../physical/partitioning.ts';
import type { ExecutionPlan, SessionState } from '../physical/plan.ts';
import { ProjectionMapping, projectOrdering } from '../physical/projection.ts';
import { planErr } from '../util/errors.ts';
import type { ScanRequest, TableProvider } from './provider.ts';

/** What is known about the rows of a `StreamingTable`. */
export interface StreamingTableOptions { readonly infinite?: boolean; /** Order of the rows in each partition. */ readonly sortOrder?: readonly SortKey[]; readonly partitioning?: Partitioning | null }
/** A table whose rows are made when a query reads them. */
export class StreamingTable implements TableProvider {
  readonly type = 'view';
  readonly schema: Schema;
  readonly partitions: readonly PartitionStream[];
  private readonly options: StreamingTableOptions;
  constructor(schema: Schema, partitions: readonly PartitionStream[], options: StreamingTableOptions = {}) {
    if (partitions.some((p) => !p.schema.equals(schema))) throw planErr('Mismatch between schema and batches');
    this.schema = schema;
    this.partitions = partitions;
    this.options = options;
  }
  async scan(session: SessionState, { projection, limit }: ScanRequest): Promise<ExecutionPlan> {
    const { infinite = false, sortOrder = [], partitioning = null } = this.options, { schema: s } = this;
    const full = DFSchema.fromSchema(s), ctx = { session: session.functionSession() }, keys = sortOrder.map((k) => planSortKey(k, full, ctx));
    const order = ordering(projection === null ? keys : projectOrdering(keys, s.project(projection)));
    const spread = partitioning === null || projection === null ? partitioning : projectPartitioning(partitioning, ProjectionMapping.ofIndices(projection, s), new EquivalenceProperties(s));
    return new StreamingTableExec(s, this.partitions, { projection, orderings: order === null ? [] : [order], infinite, fetch: limit, partitioning: spread });
  }
}
