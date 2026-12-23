// Ported from Apache DataFusion's physical-expr/utils/guarantee.rs (Apache-2.0).
/* What a predicate says about single values of a column: rows can only pass if the column is, or is not, one of a set of constants. */
import { valueType } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import { scalarText } from '../logical/expr.ts';
import { type Column, type InList, type PhysicalExpr, conjunctsOf, scalarKey } from './expr.ts';

/** `column` must be one of `values`, or none of them when `negated`. */
export class Guarantee {
  readonly column: string;
  readonly negated: boolean;
  readonly values: readonly Scalar[];
  constructor(column: string, negated: boolean, values: readonly Scalar[]) { this.column = column; this.negated = negated; this.values = values; }
  toString(): string { return `${this.column} ${this.negated ? 'not in' : 'in'} (${this.values.map(scalarText).sort().join(', ')})`; }
}
interface Term { readonly column: Column; readonly negated: boolean; readonly values: readonly Scalar[] }
/** One term of the result so far. `values` is null when the predicate asks for two different values at once. */
interface Entry { readonly column: string; readonly negated: boolean; values: Map<string, Scalar> | null }

/** Everything a predicate guarantees about the rows that pass it. */
export function guaranteesOf(e: PhysicalExpr): Guarantee[] {
  const found = new Map<string, Entry>();
  const add = (t: Term): void => {
    const key = `${t.negated}${t.column.key}`, old = found.get(key), values = new Map(t.values.map((v) => [scalarKey(v), v]));
    if (old === undefined) found.set(key, { column: t.column.name, negated: t.negated, values });
    else if (old.values !== null && t.negated) for (const [k, v] of values) old.values.set(k, v);
    else if (old.values !== null) {
      for (const k of values.keys()) if (!old.values.has(k)) values.delete(k);
      old.values = values.size === 0 ? null : values;
    }
  };
  for (const c of conjunctsOf(e)) for (const t of termOf(c) ?? termsOf(c)) add(t);
  return [...found.values()].flatMap((g) => (g.values === null ? [] : [new Guarantee(g.column, g.negated, [...g.values.values()])]));
}
/** The guarantee of a single comparison. */
function termOf(e: PhysicalExpr): Term[] | null {
  if (e.kind === 'inList') { const t = listTerm(e); return t !== null ? [t] : structTerms(e) ?? []; }
  if (e.kind !== 'binary' || (e.op !== '=' && e.op !== '!=')) return null;
  const [c, v] = e.left.kind === 'column' ? [e.left, e.right] : [e.right, e.left];
  return c.kind === 'column' && v.kind === 'literal' ? [{ column: c, negated: e.op === '!=', values: [v.value] }] : null;
}
const listTerm = (e: InList): Term | null => { const values = literals(e.list); return e.expr.kind === 'column' && values !== null ? { column: e.expr, negated: e.negated, values } : null; };
function literals(es: readonly PhysicalExpr[]): Scalar[] | null {
  const out: Scalar[] = [];
  for (const e of es) { if (e.kind !== 'literal') return null; out.push(e.value); }
  return out;
}
/** The columns that every branch of an OR restricts to constants. */
function termsOf(e: PhysicalExpr): Term[] {
  const branches = alternatives(e).map((b) => conjunctsOf(b).flatMap((c) => (c.kind === 'inList' ? [listTerm(c)] : termOf(c) ?? []).filter((t): t is Term => t !== null && !t.negated)));
  if (branches.some((b) => b.length === 0 || new Set(b.map((t) => t.column.key)).size !== b.length)) return [];
  return branches[0]!.flatMap(({ column }) => {
    const same = branches.map((b) => b.find((t) => t.column.key === column.key));
    return same.every((t) => t !== undefined) ? [{ column, negated: false, values: same.flatMap((t) => t.values) }] : [];
  });
}
const alternatives = (e: PhysicalExpr): PhysicalExpr[] => (e.kind === 'binary' && e.op === 'OR' ? [...alternatives(e.left), ...alternatives(e.right)] : [e]);
/** `struct(a, b) IN (…)` restricts both columns. */
function structTerms(e: InList): Term[] | null {
  if (e.negated || e.list.length === 0 || e.expr.kind !== 'call') return null;
  const { func, args } = e.expr, fields = func.structFields?.(args.map((a) => (a.kind === 'literal' ? a.value : null))) ?? null, tuples = literals(e.list);
  if (fields === null || tuples === null || tuples.some((t) => t.type.kind !== 'Struct')) return null;
  const rows = tuples.filter((t) => !t.isNull), out: Term[] = [];
  for (const { name, arg } of fields) {
    const column = args[arg]!;
    if (column.kind !== 'column') return null;
    const values = rows.map((r) => fieldOf(r, name));
    if (values.length > 0 && values.every((v) => v !== null && !v.isNull)) out.push({ column, negated: false, values: values as Scalar[] });
  }
  return out;
}
function fieldOf(tuple: Scalar, name: string): Scalar | null {
  if (tuple.type.kind !== 'Struct') return null;
  const i = tuple.type.fields.findIndex((f) => f.name === name);
  return i < 0 ? null : new Scalar(valueType(tuple.type.fields[i]!.type), (tuple.value as readonly Scalar['value'][])[i]!);
}
