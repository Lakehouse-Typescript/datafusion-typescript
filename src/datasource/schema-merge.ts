/* Putting the schemas of several files together. Ported from Apache Arrow (Apache-2.0). */
import { type DataType, Field, type Metadata, Schema, typeEquals, typeToString } from '../arrow/datatype.ts';
import { quoteIdent } from '../logical/schema.ts';
import { arrowErr, schemaErr } from '../util/errors.ts';

const fail = (m: string): Error => arrowErr(`Schema error: ${m}`);
function mergeMetadata(name: string, a: Metadata, b: Metadata): Metadata {
  for (const [k, v] of Object.entries(b)) if (a[k] !== undefined && a[k] !== v) throw fail(`Fail to merge field '${name}' due to conflicting metadata data value for key ${k}.\n                                    From value = ${v} does not match ${a[k]}`);
  return Object.keys(b).length === 0 ? a : { ...a, ...b };
}
type Promote = (a: DataType, b: DataType) => DataType | undefined;
function mergeType(name: string, a: DataType, b: DataType, promote?: Promote): DataType {
  if (a.kind === 'Null') return b;
  if (b.kind === 'Null') return a;
  const common = promote?.(a, b);
  if (common !== undefined) return common;
  const other = (kind: string): Error => fail(`Fail to merge schema field '${name}' because the from data_type = ${typeToString(b)} is not DataType::${kind}`);
  switch (a.kind) {
    case 'Struct': if (b.kind !== 'Struct') throw other('Struct'); return { ...a, fields: mergeFields([a.fields, b.fields], promote) };
    case 'List': case 'LargeList': if (b.kind !== a.kind) throw other(a.kind); return { ...a, item: mergeField(a.item, b.item, promote) };
    default: if (!typeEquals(a, b)) throw fail(`Fail to merge schema field '${name}' because the from data_type = ${typeToString(b)} does not equal ${typeToString(a)}`); return a;
  }
}
function mergeField(a: Field, b: Field, promote?: Promote): Field {
  if (a.equals(b)) return a;
  const metadata = mergeMetadata(a.name, a.metadata, b.metadata);
  return new Field(a.name, mergeType(a.name, a.type, b.type, promote), a.nullable || b.nullable || a.type.kind === 'Null' || b.type.kind === 'Null', metadata);
}
function mergeFields(lists: readonly (readonly Field[])[], promote?: Promote): Field[] {
  const out = new Map<string, Field>();
  for (const fields of lists) for (const f of fields) { const known = out.get(f.name); out.set(f.name, known === undefined ? f : mergeField(known, f, promote)); }
  return [...out.values()];
}
/** All fields of the schemas, in the order they first appear. By default, fields of the same name have the same type or are null. */
export function mergeSchemas(schemas: readonly Schema[], promote?: Promote): Schema {
  const metadata: Record<string, string> = {}, fields: Field[][] = [];
  for (const s of schemas) {
    for (const [k, v] of Object.entries(s.metadata)) {
      if (metadata[k] !== undefined && metadata[k] !== v) throw fail(`Fail to merge schema due to conflicting metadata. Key '${k}' has different values '${metadata[k]}' and '${v}'`);
      metadata[k] = v;
    }
    fields.push([...s.fields]);
  }
  return new Schema(mergeFields(fields, promote), metadata);
}
/** Fails if a file has two columns of one name. */
export function checkUniqueNames(s: Schema): void {
  const seen = new Set<string>();
  for (const { name } of s.fields) { if (seen.has(name)) throw schemaErr(`Schema contains duplicate unqualified field name ${quoteIdent(name)}`); seen.add(name); }
}
