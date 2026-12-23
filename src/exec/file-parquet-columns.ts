// Ported from Apache DataFusion's datasource-parquet/{projection_read_plan,nested_schema_pruning}.rs (Apache-2.0).
/* Which parts of a file's columns expressions read. Structs are stored field by field, so the others need not be read. */
import { castsStructs } from '../arrow/coercion.ts';
import { type DataType, type Schema, isList, isNested } from '../arrow/datatype.ts';
import type { ArrowNode, ParquetFile } from '../datasource/parquet/index.ts';
import { type PhysicalExpr, some } from '../physical/expr.ts';

/** Columns read as a whole, single fields of structs, and columns cast to a type that may have fewer fields. */
interface ColumnUse { readonly whole: Set<number>; readonly paths: (readonly [number, readonly string[]])[]; readonly casts: (readonly [number, DataType])[] }
const LIST_TESTS: ReadonlySet<string> = new Set(['array_has', 'array_has_all', 'array_has_any']);
const testsLists = (e: PhysicalExpr): boolean => some(e, (x) => x.kind === 'isNull' || (x.kind === 'call' && LIST_TESTS.has(x.name)));
const nothing = (): ColumnUse => ({ whole: new Set(), paths: [], casts: [] });

/** Collects what an expression reads. False for one that cannot run on the columns of the file alone. */
function collect(e: PhysicalExpr, s: Schema, use: ColumnUse, o: { readonly lists: boolean; readonly fieldsOfCasts: boolean; readonly casts: boolean }): boolean {
  const usable = (t: DataType): boolean => !isNested(t) || (o.lists && isList(t));
  const column = (name: string): boolean => { const i = s.indexOf(name); if (i < 0) return false; use.whole.add(i); return usable(s.fields[i]!.type); };
  const visit = (x: PhysicalExpr): boolean => {
    if (x.kind === 'column') return column(x.name);
    if (x.kind === 'call') {
      if (x.name === 'input_file_name' || x.name === 'file_row_index') return false;
      if (x.name === 'get_field' && usable(x.returnField.type)) {
        const [from, ...keys] = x.args, path = keys.map((k) => (k.kind === 'literal' && typeof k.value.value === 'string' ? k.value.value : null));
        if (o.fieldsOfCasts && path.length > 0 && from!.kind === 'cast' && from!.expr.kind === 'column') {
          const i = s.indexOf(from!.expr.name);
          if (s.fields[i]?.type.kind === 'Struct' && hasPath(from!.to, path)) { use.casts.push([i, from!.to]); return true; }
        }
        if (from!.kind === 'column' && s.field(from!.name)?.type.kind !== 'Map') {
          const i = s.indexOf(from!.name);
          if (path.includes(null)) return column(from!.name);
          if (i < 0) return false;
          use.paths.push([i, path as string[]]);
          return true;
        }
      }
    }
    if (o.casts && x.kind === 'cast' && x.expr.kind === 'column') {
      const i = s.indexOf(x.expr.name);
      if (i >= 0 && castsStructs(s.fields[i]!.type, x.to)) { use.casts.push([i, x.to]); return true; }
    }
    let ok = true;
    for (const c of x.children()) ok = visit(c) && ok;
    return ok;
  };
  return visit(e);
}
function hasPath(t: DataType, path: readonly (string | null)[]): boolean {
  if (path.length === 0) return true;
  const f = t.kind === 'Struct' ? t.fields.find((x) => x.name === path[0]) : undefined;
  return f !== undefined && hasPath(f.type, path.slice(1));
}

/** Whether rows can be tested with the expression while a file is read, so that columns are decoded only for those that pass. */
export const canFilterRows = (e: PhysicalExpr, s: Schema): boolean => collect(e, s, nothing(), { lists: testsLists(e), fieldsOfCasts: false, casts: false });
/** What to read of a file. `columns` is ascending; `leaves` is null when they are read as a whole. */
export interface ReadPlan { readonly columns: readonly number[]; readonly leaves: readonly number[] | null }
export function readPlanOf(es: readonly PhysicalExpr[], file: ParquetFile): ReadPlan {
  const use = nothing();
  for (const e of es) collect(e, file.schema, use, { lists: true, fieldsOfCasts: false, casts: true });
  return planOf(use, file);
}
/** What to read to test rows with an expression, or null if that cannot be done. */
export function filterPlanOf(e: PhysicalExpr, file: ParquetFile): ReadPlan | null {
  const use = nothing();
  return collect(e, file.schema, use, { lists: testsLists(e), fieldsOfCasts: true, casts: false }) ? planOf(use, file) : null;
}
function planOf({ whole, paths, casts }: ColumnUse, file: ParquetFile): ReadPlan {
  const leaves = new Set<number>(), columns = new Set(whole);
  const add = (i: number, part: (n: ArrowNode) => readonly number[]): void => {
    columns.add(i);
    if (whole.has(i)) return;
    const l = part(file.nodes[i]!);
    if (l.length === 0) whole.add(i); else for (const x of l) leaves.add(x);
  };
  for (const [i, t] of casts) add(i, (n) => { const kept: number[] = []; return clip(n, t, kept) ? kept : []; });
  for (const [i, path] of paths) add(i, (n) => leavesAt(n, path));
  const sorted = [...columns].sort((a, b) => a - b);
  if (sorted.every((c) => whole.has(c))) return { columns: sorted, leaves: null };
  for (const c of whole) for (const l of leavesOf(file.nodes[c]!)) leaves.add(l);
  return { columns: sorted, leaves: [...leaves].sort((a, b) => a - b) };
}
export const leavesOf = (n: ArrowNode): number[] => (n.leaf !== null ? [n.leaf.index] : n.children.flatMap(leavesOf));
function leavesAt(n: ArrowNode, path: readonly string[]): number[] {
  if (path.length === 0) return leavesOf(n);
  const c = n.field.type.kind === 'Struct' ? n.children.find((x) => x.field.name === path[0]) : undefined;
  return c === undefined ? [] : leavesAt(c, path.slice(1));
}
/** Collects the leaves that a cast to `t` keeps. False when a struct would be left without any. */
function clip(n: ArrowNode, t: DataType, kept: number[]): boolean {
  const from = n.field.type;
  if (from.kind === 'Struct' && t.kind === 'Struct') {
    return n.children.every((c) => { const f = t.fields.find((x) => x.name === c.field.name), before = kept.length; return f === undefined || (clip(c, f.type, kept) && kept.length > before); });
  }
  if (isList(from) && isList(t) && from.kind === t.kind && n.children.length === 1) return clip(n.children[0]!, t.item.type, kept);
  kept.push(...leavesOf(n));
  return true;
}
