// Ported from Apache DataFusion's core/datasource/{dynamic_file,listing/table}.rs (Apache-2.0).
/* Queries that name a file or directory instead of a table: `SELECT * FROM 'data/*.parquet'`. */
import { Field } from '../arrow/datatype.ts';
import { type FileFormat, formatFor } from '../datasource/format.ts';
import type { SessionState } from '../physical/plan.ts';
import { ListingTable, PARTITION_TYPE, inferPartitions, inferSchema } from './listing.ts';
import type { TableProvider } from './provider.ts';
import { TableUrl } from './url.ts';

const COMPRESSED = new Set(['GZIP', 'GZ', 'BZIP2', 'BZ2', 'XZ', 'ZST', 'ZSTD']);
/** The format of the first file at a location, and how the names of its files end. Null if that is not known. */
async function formatAt(state: SessionState, url: TableUrl): Promise<{ readonly format: FileFormat; readonly extension: string } | null> {
  try {
    const parts = (await url.files(state, ''))[0]?.path.split('.');
    if (parts === undefined) return null;
    const last = parts.pop()!, compression = COMPRESSED.has(last.toUpperCase()) ? last : null, type = compression === null ? last : (parts.pop() ?? '');
    const format = formatFor(type, compression === null ? {} : { 'format.compression': compression }, state);
    return format === null ? null : { format, extension: compression === null ? type : `${type}.${compression}` };
  } catch { return null; }
}
/** The table of the files at a location, or null if there are none that can be read. */
export async function fileTable(location: string, state: SessionState): Promise<TableProvider | null> {
  let url: TableUrl;
  try { url = TableUrl.parse(location); } catch { return null; }
  const found = await formatAt(state, url);
  if (found === null) return null;
  const partitionColumns = (await inferPartitions(state, url, found.extension)).map((n) => new Field(n, PARTITION_TYPE)), options = { ...found, partitionColumns };
  return new ListingTable({ ...options, urls: [url], schema: await inferSchema(state, url, options) });
}
