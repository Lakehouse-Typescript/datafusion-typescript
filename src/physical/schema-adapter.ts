// Ported from Apache DataFusion's physical-expr-adapter/schema_rewriter.rs (Apache-2.0).
/* Files of one table may lack columns or store them with other types. Expressions over the table's schema are rewritten for each file. */
import { RecordBatch } from '../arrow/batch.ts';
import { castsStructs, nestedCastProblem } from '../arrow/coercion.ts';
import { type DataType, Field, Schema, type StructType, isDecimal, isList, typeEquals, typeToString } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import { arrowErr, execErr, planErr } from '../util/errors.ts';
import { Cast, Column, Literal, type PhysicalExpr, ScalarCall, mapDown, mapUp } from './expr.ts';
import { simplifyExpr } from './simplify.ts';

/** Puts constants in place of the columns they are the only value of. With a schema, they keep the column's metadata. */
export function replaceColumns(e: PhysicalExpr, values: ReadonlyMap<string, Scalar>, s: Schema | null = null): PhysicalExpr {
  if (values.size === 0) return e;
  return mapDown(e, (x) => { const v = x.kind === 'column' ? values.get(x.name) : undefined; return v === undefined ? null : new Literal(v, s?.field((x as Column).name)?.metadata); });
}

/** Rewrites an expression over the table's schema into one over the columns of a file, with casts and nulls where they differ. */
export function adaptExpr(e: PhysicalExpr, table: Schema, file: Schema): PhysicalExpr {
  const made = new Set<PhysicalExpr>();
  const keep = (x: PhysicalExpr): PhysicalExpr => { if (x.kind === 'cast' && x.to.kind === 'Struct') made.add(x); return x; };
  return mapUp(e, (x) => {
    if (x.kind === 'column') return keep(adaptColumn(x, table, file));
    if (x.kind !== 'call' || x.name !== 'get_field') return x;
    const missing = missingField(x, table, file);
    if (missing !== null) return missing;
    const narrow = narrowCast(x, table, file, made);
    return narrow === null ? x : keep(narrow);
  });
}
function adaptColumn(c: Column, table: Schema, file: Schema): PhysicalExpr {
  const want = table.field(c.name) ?? file.field(c.name);
  if (want === undefined) throw arrowErr(`Schema error: Unable to get field named "${c.name}". Valid fields: ${JSON.stringify(table.names()).replaceAll(',', ', ')}`);
  const i = file.indexOf(c.name);
  if (i < 0) {
    if (!want.nullable) throw execErr(`Non-nullable column '${c.name}' is missing from the physical schema`);
    return nullOf(want);
  }
  const have = file.fields[i]!, col = i === c.index ? c : new Column(c.name, i);
  if (want.equals(have)) return col;
  const problem = nestedCastProblem(c.name, have.type, want.type);
  if (problem !== null) throw execErr(`Cannot cast column '${c.name}' from '${typeToString(have.type)}' (physical data type) to '${typeToString(want.type)}' (logical data type): ${planErr(problem).message}`);
  return new Cast(col, want, true, false);
}
const nullOf = (f: Field): Literal => new Literal(Scalar.null(f.type), f.metadata);
/** A field that the file's struct does not have. */
function missingField(e: ScalarCall, table: Schema, file: Schema): PhysicalExpr | null {
  const [c, key] = e.args;
  if (c?.kind !== 'column' || key?.kind !== 'literal' || typeof key.value.value !== 'string') return null;
  const have = file.field(c.name)?.type, want = table.field(c.name)?.type;
  if (have?.kind !== 'Struct' || want?.kind !== 'Struct' || have.fields.some((f) => f.name === key.value.value)) return null;
  const f = want.fields.find((x) => x.name === key.value.value);
  return f === undefined ? null : nullOf(f);
}
/** Casts only the field that is read, not the whole struct around it. */
function narrowCast(e: ScalarCall, table: Schema, file: Schema, made: ReadonlySet<PhysicalExpr>): PhysicalExpr | null {
  const [c, ...keys] = e.args;
  if (c?.kind !== 'cast' || !made.has(c) || keys.length === 0 || c.to.kind !== 'Struct') return null;
  const path: string[] = [];
  for (const k of keys) { if (k.kind !== 'literal' || typeof k.value.value !== 'string') return null; path.push(k.value.value); }
  const from = c.expr.typeOf(file), want = fieldAt(c.to, path);
  if (from.kind !== 'Struct' || !(want instanceof Field)) return null;
  const have = fieldAt(from, path);
  if (have === null) return nullOf(want);
  if (!(have instanceof Field)) return null;
  if (needsWholeCast(have.type, want.type)) {
    const target = only(c.target, path);
    return target === null ? null : e.withChildren([new Cast(c.expr, target, true, c.safe), ...keys]);
  }
  const got = ScalarCall.of(e.func, [c.expr, ...keys], file, e.session), out = e.field(table);
  return have.equals(want) && got.field(file).equals(out) ? got : new Cast(got, out, true, c.safe);
}
/** The field at a path of names: null when there is none, false when the path leads through something that is not a struct. */
function fieldAt(t: StructType, path: readonly string[]): Field | null | false {
  const f = t.fields.find((x) => x.name === path[0]);
  if (f === undefined) return null;
  return path.length === 1 ? f : f.type.kind === 'Struct' ? fieldAt(f.type, path.slice(1)) : false;
}
/** A field with nothing but what lies on the path. */
function only(f: Field, path: readonly string[]): Field | null {
  if (path.length === 0) return f;
  const child = f.type.kind === 'Struct' ? f.type.fields.find((x) => x.name === path[0]) : undefined, inner = child === undefined ? null : only(child, path.slice(1));
  return inner === null ? null : f.withType({ kind: 'Struct', fields: [inner] });
}
const holdsType = (t: DataType, is: (t: DataType) => boolean): boolean => is(t) || partsOf(t).some((p) => holdsType(p, is));
function partsOf(t: DataType): DataType[] {
  if (isList(t)) return [t.item.type];
  switch (t.kind) {
    case 'Struct': return t.fields.map((f) => f.type);
    case 'Union': return t.fields.map((f) => f[1].type);
    case 'Map': return t.entries.type.kind === 'Struct' ? t.entries.type.fields.map((f) => f.type) : [];
    case 'Dictionary': return [t.value];
    default: return [];
  }
}
/** Decimals are cast inside their struct, since that cast fails on overflow and a cast of the bare value would not be the same. */
function needsWholeCast(have: DataType, want: DataType): boolean {
  const isStruct = (t: DataType): boolean => t.kind === 'Struct';
  if (typeEquals(have, want) || (isStruct(have) && isStruct(want)) || !(holdsType(have, isDecimal) || holdsType(want, isDecimal))) return false;
  return isDecimal(have) || isDecimal(want) || castsStructs(have, want) || !(holdsType(have, isStruct) || holdsType(want, isStruct));
}

/** Brings batches of a file into the table's schema. Null when they already have it. */
export function batchAdapter(table: Schema, file: Schema): ((b: RecordBatch) => RecordBatch) | null {
  if (table.fields.length === file.fields.length && table.fields.every((f, i) => f.equals(file.fields[i]!))) return null;
  const es = table.fields.map((f, i) => simplifyExpr(adaptExpr(new Column(f.name, i), table, file), table)), out = new Schema(es.map((e, i) => new Field(table.fields[i]!.name, e.typeOf(file), e.nullable(file), e.field(file).metadata)), table.metadata);
  return (b) => new RecordBatch(out, es.map((e) => e.column(b)), b.numRows);
}
