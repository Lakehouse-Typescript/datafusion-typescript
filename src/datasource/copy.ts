// Ported from Apache DataFusion's core/physical_planner.rs (Apache-2.0).
/* COPY TO. */
import { TableUrl, storeOf } from '../catalog/url.ts';
import { FileGroup } from '../exec/file-group.ts';
import type { CopyTo } from '../logical/plan.ts';
import type { ExecutionPlan, SessionState } from '../physical/plan.ts';
import { configErr } from '../util/errors.ts';
import { formatFor, withCompression } from './format.ts';

/** A setting of the statement that is not one of the format. Null if it was not given. */
function flag({ options }: CopyTo, name: string): boolean | null {
  const v = Object.hasOwn(options, name) ? options[name]!.trim() : null;
  if (v !== null && v !== 'true' && v !== 'false') throw configErr(`provided value for '${name}' was not recognized: "${v}"`);
  return v === null ? null : v === 'true';
}
export async function planCopy(node: CopyTo, input: ExecutionPlan, state: SessionState): Promise<ExecutionPlan> {
  const target = TableUrl.parse(node.url), keep = flag(node, 'execution.keep_partition_by_columns') ?? state.config.bool('execution.keep_partition_by_columns');
  const single = flag(node, 'single_file_output') ?? (!target.isCollection && target.extension !== null), options = Object.fromEntries(Object.entries(node.options).filter(([k]) => k !== 'single_file_output')), format = formatFor(node.format, withCompression(node.format, options, [node.url]), state)!;
  return format.planWrite(input, state, 'append', {
    existing: new FileGroup([]), target, store: () => storeOf(state, target), schema: node.input.schema.toArrow(), partitionBy: node.partitionBy, keepPartitionColumns: keep, extension: format.fullExtension ?? format.extension, single,
  }, input.properties.ordering, node.url);
}
