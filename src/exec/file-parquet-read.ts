// Ported from Apache DataFusion's datasource-parquet/{opener,row_group_filter,page_filter,row_filter,sort,metrics}.rs (Apache-2.0).
/* Reading the Parquet files of one partition. */
import type { RecordBatch } from '../arrow/batch.ts';
import { openTableFile } from '../datasource/parquet/files.ts';
import { Column, mapUp } from '../physical/expr.ts';
import { projectBatch, projectSchema } from '../physical/projection.ts';
import { adaptExpr } from '../physical/schema-adapter.ts';
import { simplifyExpr } from '../physical/simplify.ts';
import type { PartitionedFile } from './file-group.ts';
import { readPlanOf } from './file-parquet-columns.ts';
import type { ParquetSource } from './file-parquet.ts';
import { type FileRun, forFile } from './file-scan.ts';

export function parquetReader(source: ParquetSource, { scan, ctx }: FileRun): (file: PartitionedFile) => AsyncGenerator<RecordBatch, void, undefined> {
  const { table, projection, options } = source, out = projectSchema(projection, table.all);
  return async function* (file) {
    const f = await openTableFile(ctx.state, scan.store, file, options, table.file);
    try {
      const es = projection.map((p) => simplifyExpr(adaptExpr(forFile(p.expr, table, file), table.file, f.schema), f.schema)), { columns, leaves } = readPlanOf(es, f), at = new Map(columns.map((c, i) => [c, i]));
      const ps = es.map((e, i) => ({ expr: mapUp(e, (x) => (x.kind === 'column' ? new Column(x.name, at.get(x.index)!) : x)), name: projection[i]!.name }));
      const rowGroups = f.rowGroups.filter((g) => { const c = g.meta.columns[0]!, start = c.dictionaryPageOffset ?? c.dataPageOffset; return file.range === null || (start >= file.range.start && start < file.range.end); }).map((g) => g.index);
      for await (const b of f.read({ columns, ...(leaves !== null && { leaves }), rowGroups, batchSize: ctx.batchSize })) yield projectBatch(ps, out, b);
    } finally { await f.close(); }
  };
}
