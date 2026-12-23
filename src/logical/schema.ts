import { Field, Schema, type Metadata, NO_META, debugStr, metaEquals, typeAlike, typeToString } from '../arrow/datatype.ts';
import { schemaErr } from '../util/errors.ts';

const BARE = /^[a-z_][a-z0-9_]*$/;
/** Quotes an identifier unless it can be written bare. */
export const quoteIdent = (s: string): string => (BARE.test(s) ? s : `"${s.replaceAll('"', '""')}"`);

/** Name of tables that were not given one, such as rows from JavaScript. */
export const PATHLESS = '?table?';
/** A possibly qualified table name. */
export class TableRef {
  readonly table: string;
  readonly schema: string | null;
  readonly catalog: string | null;
  constructor(table: string, schema: string | null = null, catalog: string | null = null) { this.table = table; this.schema = schema; this.catalog = catalog; }
  /** Splits a dotted name, honouring double quotes and lowercasing unquoted parts. */
  static parse(s: string): TableRef {
    const parts = splitIdent(s);
    const n = parts.length;
    return n > 3 || n === 0 ? new TableRef(s) : new TableRef(parts[n - 1]!, parts[n - 2] ?? null, parts[n - 3] ?? null);
  }
  toString(): string { return (this.catalog === null ? '' : this.catalog + '.') + (this.schema === null ? '' : this.schema + '.') + this.table; }
  quoted(): string { return [this.catalog, this.schema, this.table].filter((x): x is string => x !== null).map(quoteIdent).join('.'); }
  equals(o: TableRef | null): boolean { return o !== null && this.table === o.table && this.schema === o.schema && this.catalog === o.catalog; }
  /** Whether both could name the same table, ignoring parts that either leaves out. */
  matches(o: TableRef): boolean {
    return this.table === o.table && (this.schema === null || o.schema === null || this.schema === o.schema) && (this.catalog === null || o.catalog === null || this.catalog === o.catalog);
  }
}
export const refEquals = (a: TableRef | null, b: TableRef | null): boolean => (a === null ? b === null : a.equals(b));

export function splitIdent(s: string): string[] {
  const out: string[] = [];
  let i = 0;
  while (i <= s.length) {
    if (s[i] === '"') {
      let t = '';
      i++;
      for (; i < s.length; i++) { if (s[i] === '"') { if (s[i + 1] === '"') { t += '"'; i++; } else break; } else t += s[i]; }
      if (i >= s.length) return [s];
      out.push(t);
      i++;
      if (i < s.length && s[i] !== '.') return [s];
      if (i >= s.length) break;
      i++;
    } else {
      let j = s.indexOf('.', i);
      if (j < 0) j = s.length;
      out.push(s.slice(i, j).toLowerCase());
      if (j >= s.length) break;
      i = j + 1;
    }
  }
  return out;
}

/** A column of a logical plan, with the table it belongs to. */
export interface QualifiedField { readonly qualifier: TableRef | null; readonly field: Field }
/** `source` columns determine `target` columns: rows equal on the former are equal on the latter. */
export interface FunctionalDependency {
  readonly source: readonly number[];
  readonly target: readonly number[];
  /** Source columns may hold nulls. */
  readonly nullable: boolean;
  /** Each source value occurs once, rather than any number of times. */
  readonly single: boolean;
  /** Nulls count as equal to each other in the source columns, so the rule also covers rows holding nulls. */
  readonly nullsEqual?: boolean;
}

const sameList = (a: readonly number[], b: readonly number[]): boolean => a.length === b.length && a.every((x, i) => x === b[i]);
const sameDependency = (a: FunctionalDependency, b: FunctionalDependency): boolean =>
  sameList(a.source, b.source) && sameList(a.target, b.target) && a.nullable === b.nullable && a.single === b.single && (a.nullsEqual === true) === (b.nullsEqual === true);

const columnText = (q: TableRef | null, n: string): string => (q === null ? quoteIdent(n) : `${q.quoted()}.${quoteIdent(n)}`);

/** A schema whose fields may carry the name of the table they come from. */
export class DFSchema {
  readonly fields: readonly QualifiedField[];
  readonly metadata: Metadata;
  readonly deps: readonly FunctionalDependency[];
  private byName: Map<string, number[]> | null = null;
  private arrow: Schema | null = null;
  constructor(fields: readonly QualifiedField[], metadata: Metadata = NO_META, deps: readonly FunctionalDependency[] = []) { this.fields = fields; this.metadata = metadata; this.deps = deps; }
  static empty(): DFSchema { return new DFSchema([]); }
  static fromSchema(s: Schema, qualifier: TableRef | null = null, deps: readonly FunctionalDependency[] = []): DFSchema { return new DFSchema(s.fields.map((field) => ({ qualifier, field })), s.metadata, deps); }
  get length(): number { return this.fields.length; }
  toArrow(): Schema { return (this.arrow ??= new Schema(this.fields.map((f) => f.field), this.metadata)); }
  field(i: number): Field { return this.fields[i]!.field; }
  withDeps(deps: readonly FunctionalDependency[]): DFSchema { return new DFSchema(this.fields, this.metadata, deps); }
  requalify(q: TableRef | null): DFSchema { return new DFSchema(this.fields.map((f) => ({ qualifier: q, field: f.field })), this.metadata, this.deps); }
  /** Adds the fields of another schema that are not here yet. */
  merge(o: DFSchema): DFSchema {
    if (o.length === 0) return this;
    const more = o.fields.filter(({ qualifier: q, field: f }) => !(q === null ? this.lookup(f.name).length > 0 : this.lookup(f.name).some((i) => { const x = this.fields[i]!; return q.equals(x.qualifier) && x.field.equals(f); })));
    return more.length === 0 ? this : new DFSchema([...this.fields, ...more], { ...this.metadata, ...o.metadata }, this.deps);
  }
  join(o: DFSchema): DFSchema { return new DFSchema([...this.fields, ...o.fields], { ...this.metadata, ...o.metadata }); }

  private lookup(name: string): number[] {
    if (this.byName === null) {
      this.byName = new Map();
      for (let i = 0; i < this.fields.length; i++) { const n = this.fields[i]!.field.name, l = this.byName.get(n); if (l) l.push(i); else this.byName.set(n, [i]); }
    }
    return this.byName.get(name) ?? [];
  }
  /** Positions of fields that a reference could mean. */
  matching(q: TableRef | null, name: string): number[] {
    const l = this.lookup(name);
    return q === null ? l : l.filter((i) => { const x = this.fields[i]!.qualifier; return x !== null && q.matches(x); });
  }
  /** Position of a column, or -1. Among several unqualified matches, one without a qualifier wins; otherwise it is ambiguous. */
  tryIndexOf(q: TableRef | null, name: string): number {
    const l = this.matching(q, name);
    if (l.length === 0) {
      // A qualified reference may name a field whose own name contains the dot.
      return -1;
    }
    if (l.length === 1) return l[0]!;
    if (q !== null) { const exact = l.filter((i) => q.equals(this.fields[i]!.qualifier)); return exact[0] ?? l[0]!; }
    const bare = l.filter((i) => this.fields[i]!.qualifier === null);
    if (bare.length === 1) return bare[0]!;
    throw schemaErr(`Ambiguous reference to unqualified field ${quoteIdent(name)}`);
  }
  indexOf(q: TableRef | null, name: string): number {
    const i = this.tryIndexOf(q, name);
    if (i < 0) throw this.notFound(q, name);
    return i;
  }
  has(q: TableRef | null, name: string): boolean { return this.matching(q, name).length > 0; }
  /** Whether the exact qualifier and name are present. */
  hasExact(q: TableRef | null, name: string): boolean { return this.lookup(name).some((i) => refEquals(this.fields[i]!.qualifier, q)); }
  indexExact(q: TableRef | null, name: string): number { return this.lookup(name).find((i) => refEquals(this.fields[i]!.qualifier, q)) ?? -1; }
  fieldOf(q: TableRef | null, name: string): Field { return this.fields[this.indexOf(q, name)]!.field; }
  notFound(q: TableRef | null, name: string): Error {
    return fieldNotFound(q, name, this.fields.map((f) => ({ q: f.qualifier, name: f.field.name })));
  }
  /** Rejects two fields with the same name that cannot be told apart. */
  checkNames(): this {
    const qualified = new Set<string>(), bare = new Set<string>();
    for (const { qualifier: q, field: f } of this.fields) {
      if (q !== null) {
        const k = JSON.stringify([q.toString(), f.name]);
        if (qualified.has(k)) throw schemaErr(`Schema contains duplicate qualified field name ${columnText(q, f.name)}`);
        qualified.add(k);
      } else {
        if (bare.has(f.name)) throw schemaErr(`Schema contains duplicate unqualified field name ${quoteIdent(f.name)}`);
        bare.add(f.name);
      }
    }
    for (const { qualifier: q, field: f } of this.fields) {
      if (q !== null && bare.has(f.name)) throw schemaErr(`Schema contains qualified field name ${columnText(q, f.name)} and unqualified field name ${quoteIdent(f.name)} which would be ambiguous`);
    }
    return this;
  }
  /** Same fields, qualifiers, metadata and dependencies. */
  equals(o: DFSchema): boolean {
    return this === o || (this.length === o.length && this.fields.every((f, i) => { const g = o.fields[i]!; return refEquals(f.qualifier, g.qualifier) && f.field.equals(g.field); })
      && metaEquals(this.metadata, o.metadata) && this.deps.length === o.deps.length && this.deps.every((d, i) => sameDependency(d, o.deps[i]!)));
  }
  /** Same names, qualifiers and equivalent types. */
  equivalent(o: DFSchema): boolean {
    return this.length === o.length && this.fields.every((f, i) => { const g = o.fields[i]!; return refEquals(f.qualifier, g.qualifier) && f.field.name === g.field.name && typeAlike(f.field.type, g.field.type); });
  }
  /** Column names with their table, as plans print them. */
  qualifiedNames(): string[] { return this.fields.map((f) => (f.qualifier === null ? f.field.name : `${f.qualifier}.${f.field.name}`)); }
  toString(): string { return `fields:[${this.qualifiedNames().join(', ')}], metadata:{${Object.entries(this.metadata).map(([k, v]) => `${debugStr(k)}: ${debugStr(v)}`).join(', ')}}`; }
  describe(): string { return this.fields.map((f) => `${f.field.name}: ${typeToString(f.field.type)}`).join(', '); }
}

function levenshtein(a: string, b: string): number {
  let prev = Array.from({ length: b.length + 1 }, (_, i) => i);
  for (let i = 1; i <= a.length; i++) {
    const cur = [i];
    for (let j = 1; j <= b.length; j++) cur.push(Math.min(prev[j]! + 1, cur[j - 1]! + 1, prev[j - 1]! + (a[i - 1] === b[j - 1] ? 0 : 1)));
    prev = cur;
  }
  return prev[b.length]!;
}
const flat = (q: TableRef | null, n: string): string => (q === null ? n : `${q}.${n}`);
/** `No field named x. Did you mean y?`, in DataFusion's words. */
export function fieldNotFound(q: TableRef | null, name: string, fields: readonly { q: TableRef | null; name: string }[]): Error {
  const valid = fields.map((f) => (f.q?.table === PATHLESS ? { q: null, name: f.name } : f));
  const targets = [name.toLowerCase(), flat(q, name).toLowerCase()];
  let best: { d: number; len: number; v: { q: TableRef | null; name: string } } | null = null;
  for (const v of valid) {
    for (const t of targets) for (const n of [v.name.toLowerCase(), flat(v.q, v.name).toLowerCase()]) {
      const d = levenshtein(t, n), len = Math.max(t.length, n.length);
      if (len === 0 || d * 2 > len) continue;
      if (best === null || d < best.d || (d === best.d && len > best.len)) best = { d, len, v };
    }
  }
  let m = `No field named ${columnText(q, name)}${best === null ? '.' : `. Did you mean '${columnText(best.v.q, best.v.name)}'?`}`;
  const cased = valid.find((v) => v.name !== name && v.name.toLowerCase() === name.toLowerCase() && (q === null || (v.q !== null && q.matches(v.q))));
  if (cased) m += `\nColumn names are case sensitive. You can use double quotes to refer to the ${columnText(cased.q, cased.name)} column or disable the datafusion.sql_parser.enable_ident_normalization configuration.`;
  if (valid.length > 0) {
    const rest = valid.length - 20;
    m += `\nValid fields are ${valid.slice(0, 20).map((v) => columnText(v.q, v.name)).join(', ')}${rest > 0 ? ` and ${rest} other${rest === 1 ? '' : 's'}` : ''}.`;
  }
  return schemaErr(m);
}
export { columnText, levenshtein };
