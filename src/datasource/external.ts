// Ported from Apache DataFusion's core/datasource/{provider,listing_table_factory}.rs (Apache-2.0).
/* CREATE EXTERNAL TABLE. */
import { extname } from 'node:path';
import { Field, type Schema, typeEquals } from '../arrow/datatype.ts';
import { ListingTable, PARTITION_TYPE, checkPartitions, inferPartitions, inferSchema } from '../catalog/listing.ts';
import type { TableProvider } from '../catalog/provider.ts';
import { StreamTable } from '../catalog/stream.ts';
import { TableUrl } from '../catalog/url.ts';
import { columnsOf } from '../logical/expr.ts';
import type { CreateExternalTable } from '../logical/plan.ts';
import type { SessionState } from '../physical/plan.ts';
import { arrowErr, configErr, execErr, planErr } from '../util/errors.ts';
import { JsonFormat, formatFor, withCompression } from './format.ts';
import { mergeJsonNumbers } from './json.ts';
import { mergeSchemas } from './schema-merge.ts';

const TYPES = new Set(['PARQUET', 'CSV', 'JSON', 'NDJSON', 'AVRO', 'ARROW']);
export async function createExternalTable(op: CreateExternalTable, state: SessionState): Promise<TableProvider> {
  if (!TYPES.has(op.fileType.toUpperCase())) throw execErr(`Unable to find factory for ${op.fileType}`);
  if (op.unbounded || Object.entries(op.options).some(([k, v]) => k.toLowerCase() === 'unbounded' && v.toLowerCase() === 'true')) return StreamTable.create(op, state);
  return listingTable(op, state, op.locations.map((l) => TableUrl.parse(l)));
}
const sameFields = (a: Schema, b: Schema): boolean => a.fields.length === b.fields.length && a.fields.every((f, i) => { const g = b.fields[i]!; return f.name === g.name && f.nullable === g.nullable && typeEquals(f.type, g.type); });

export async function listingTable(op: CreateExternalTable, state: SessionState, urls: TableUrl[]): Promise<ListingTable> {
  const format = formatFor(op.fileType, withCompression(op.fileType, op.options, op.locations), state);
  if (format === null) throw configErr(`Unable to create table with format ${op.fileType}! Could not find FileFormat.`);
  const first = urls[0];
  if (first === undefined) throw planErr('CREATE EXTERNAL TABLE requires at least one location');
  const twice = urls.find((u, i) => urls.findIndex((x) => x.href === u.href && x.glob === u.glob) < i), elsewhere = urls.find((u) => u.origin !== first.origin);
  if (twice !== undefined) throw planErr(`Duplicate location '${twice}' in CREATE EXTERNAL TABLE`);
  if (elsewhere !== undefined) throw planErr(`All locations of a CREATE EXTERNAL TABLE must be on the same object store, but found '${first.origin}/' and '${elsewhere.origin}/'`);
  const extension = urls.length > 1 || first.isCollection ? '' : extname(op.locations[0]!), given = op.schema.fields.length === 0 ? null : op.schema.toArrow();
  let partitionColumns: Field[];
  if (given !== null) {
    partitionColumns = op.partitionColumns.map((n) => { const f = given.field(n); if (f === undefined) throw arrowErr(`Schema error: Unable to get field named "${n}". Valid fields: [${given.names().map((x) => `"${x}"`).join(', ')}]`); return f; });
  } else {
    const infer = op.partitionColumns.length === 0 && state.config.bool('execution.listing_table_factory_infer_partitions');
    partitionColumns = (infer ? await inferPartitions(state, first, extension) : op.partitionColumns).map((n) => new Field(n, PARTITION_TYPE));
  }
  const options = { format, extension, partitionColumns, sortOrder: op.orders };
  for (const u of urls) await checkPartitions(state, u, options);
  let schema = given;
  if (schema === null) {
    urls = urls.map((u) => (u.isFolder && u.glob === null ? u.withGlob(`*.${format.fullExtension ?? op.fileType.toLowerCase()}`) : u));
    for (const u of urls) {
      const s = await inferSchema(state, u, options);
      if (schema !== null && format instanceof JsonFormat && format.options.wideIntegers
        && schema.fields.length === s.fields.length && schema.fields.every((f, i) => f.name === s.fields[i]!.name)) {
        schema = mergeSchemas([schema, s], mergeJsonNumbers);
        continue;
      }
      if (schema !== null && !sameFields(schema, s)) throw planErr(`All locations of a CREATE EXTERNAL TABLE must have the same schema, but schema inferred from '${u}' differs from schema inferred from '${urls[0]!}'`);
      schema ??= s;
    }
    for (const c of op.orders.flatMap((o) => o.flatMap((k) => columnsOf(k.expr)))) if (schema!.indexOf(c.name) < 0) throw planErr(`Column ${c} is not in schema`);
  }
  const table = new ListingTable({ ...options, urls, schema: schema!, constraints: op.constraints, defaults: op.defaults, definition: op.definition });
  // A first query will report what is wrong with the files.
  try { await table.prepare(state); } catch { /* Statistics are only a help. */ }
  return table;
}
