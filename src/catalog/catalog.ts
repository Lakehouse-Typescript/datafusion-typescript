import { execErr } from '../util/errors.ts';
import type { TableProvider } from './provider.ts';

type Maybe<T> = T | undefined | Promise<T | undefined>;
/** A schema: named tables. Implement it to serve tables from somewhere else. */
export interface SchemaProvider {
  readonly owner?: string | null;
  tableNames(): readonly string[] | Promise<readonly string[]>;
  table(name: string): Maybe<TableProvider>;
  /** Adds a table. Leave it out for read-only schemas. */
  register?(name: string, table: TableProvider): void;
  /** Removes a table and returns it. */
  deregister?(name: string): TableProvider | undefined;
}
/** A catalog: named schemas. */
export interface CatalogProvider {
  schemaNames(): readonly string[];
  schema(name: string): SchemaProvider | undefined;
  registerSchema?(name: string, schema: SchemaProvider): void;
  /** Removes a schema; fails when it still has tables and `cascade` is false. */
  deregisterSchema?(name: string, cascade: boolean): SchemaProvider | undefined;
}
/** A schema whose tables are kept in memory. */
export class MemorySchema implements SchemaProvider {
  private readonly tables = new Map<string, TableProvider>();
  tableNames(): readonly string[] { return [...this.tables.keys()]; }
  table(name: string): TableProvider | undefined { return this.tables.get(name); }
  register(name: string, table: TableProvider): void {
    if (this.tables.has(name)) throw execErr(`The table ${name} already exists`);
    this.tables.set(name, table);
  }
  deregister(name: string): TableProvider | undefined { const t = this.tables.get(name); this.tables.delete(name); return t; }
}
/** A catalog whose schemas are kept in memory. */
export class MemoryCatalog implements CatalogProvider {
  private readonly schemas = new Map<string, SchemaProvider>();
  schemaNames(): readonly string[] { return [...this.schemas.keys()]; }
  schema(name: string): SchemaProvider | undefined { return this.schemas.get(name); }
  registerSchema(name: string, schema: SchemaProvider): void { this.schemas.set(name, schema); }
  deregisterSchema(name: string, cascade: boolean): SchemaProvider | undefined {
    const s = this.schemas.get(name);
    if (s === undefined) return undefined;
    const names = s.tableNames();
    if (!cascade && !(names instanceof Promise) && names.length > 0) throw execErr(`Cannot drop schema ${name} containing tables: ${names.join(', ')}`);
    this.schemas.delete(name);
    return s;
  }
}
