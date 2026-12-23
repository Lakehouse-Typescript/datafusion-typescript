import type { Field } from '../arrow/datatype.ts';
import type { Scalar } from '../arrow/vector.ts';
import { type CatalogProvider, MemoryCatalog, MemorySchema, type SchemaProvider } from '../catalog/catalog.ts';
import type { TableProvider } from '../catalog/provider.ts';
import { FunctionRegistry } from '../functions/registry.ts';
import type { FunctionSession } from '../functions/types.ts';
import type { Expr } from '../logical/expr.ts';
import type { LogicalPlan } from '../logical/plan.ts';
import { TableRef } from '../logical/schema.ts';
import type { Statement } from '../sql/ast.ts';
import { GENERIC, dialectOf } from '../sql/dialect.ts';
import { Parser } from '../sql/parser.ts';
import { StatementPlanner } from '../sql/planner-stmt.ts';
import { tableNames } from '../sql/resolve.ts';
import type { PlanSource } from '../sql/scope.ts';
import { planErr } from '../util/errors.ts';
import { Config } from './config.ts';

/** `@name` and `@@name` values in SQL. */
export interface VariableProvider { type(names: readonly string[]): Field | null; value(names: readonly string[]): Scalar }
let sessions = 0;

/** Everything a session knows: settings, catalogs, functions and prepared statements. */
export class SessionState {
  readonly id = `session-${++sessions}`;
  readonly config: Config;
  readonly catalogs = new Map<string, CatalogProvider>();
  readonly functions: FunctionRegistry;
  readonly prepared = new Map<string, { readonly fields: readonly Field[]; readonly plan: LogicalPlan }>();
  readonly variables: { user: VariableProvider | null; system: VariableProvider | null } = { user: null, system: null };
  constructor(config: Config = new Config(), functions: FunctionRegistry = new FunctionRegistry()) {
    this.config = config;
    this.functions = functions;
    if (config.bool('catalog.create_default_catalog_and_schema')) {
      const c = new MemoryCatalog();
      c.registerSchema(config.get('catalog.default_schema')!, new MemorySchema());
      this.catalogs.set(config.get('catalog.default_catalog')!, c);
    }
  }
  /** Fills in the default catalog and schema. */
  resolve(r: TableRef): TableRef { return r.catalog !== null ? r : new TableRef(r.table, r.schema ?? this.config.get('catalog.default_schema')!, this.config.get('catalog.default_catalog')!); }
  catalog(name: string): CatalogProvider {
    const c = this.catalogs.get(name);
    if (c === undefined) throw planErr(`failed to resolve catalog: ${name}`);
    return c;
  }
  schema(r: TableRef): SchemaProvider {
    const { catalog, schema } = this.resolve(r), s = this.catalog(catalog!).schema(schema!);
    if (s === undefined) throw planErr(`failed to resolve schema: ${schema}`);
    return s;
  }
  /** Finds a table, or null when there is none. */
  async findTable(r: TableRef): Promise<TableProvider | null> {
    let s: SchemaProvider;
    try { s = this.schema(r); } catch { return null; }
    return (await s.table(r.table)) ?? null;
  }
  /** Value of `@name` or `@@name`, or null without a provider for it. */
  variable(names: readonly string[]): Scalar | null {
    const p = names[0]?.startsWith('@@') ? this.variables.system : this.variables.user;
    return p === null ? null : p.value(names);
  }
  functionSession(): FunctionSession { return { now: BigInt(Date.now()) * 1_000_000n, timeZone: this.config.get('execution.time_zone'), get: (k) => this.config.get(k) }; }
  parse(sql: string): Statement[] {
    const d = dialectOf(this.config.get('sql_parser.dialect')!) ?? GENERIC;
    return new Parser(sql, d, this.config.num('sql_parser.recursion_limit')).statements();
  }
  /** Plans a statement without optimizing it. */
  async plan(s: Statement): Promise<LogicalPlan> {
    const tables = new Map<string, TableProvider>();
    const source = new SessionSource(this, tables), planner = new StatementPlanner(source);
    for (const n of tableNames(s)) {
      if (n.length > 3) continue;
      const r = this.resolve(planner.tableRef(n)), k = r.toString();
      if (tables.has(k)) continue;
      const t = await this.findTable(r);
      if (t !== null) tables.set(k, t);
    }
    return planner.statement(s);
  }
}
class SessionSource implements PlanSource {
  private readonly state: SessionState;
  private readonly tables: ReadonlyMap<string, TableProvider>;
  constructor(state: SessionState, tables: ReadonlyMap<string, TableProvider>) { this.state = state; this.tables = tables; }
  table(name: TableRef): TableProvider {
    const r = this.state.resolve(name), t = this.tables.get(r.toString());
    if (t === undefined) throw planErr(`table '${r}' not found`);
    return t;
  }
  tableFunction(name: string, args: readonly Expr[]): TableProvider {
    const f = this.state.functions.table.get(name);
    if (f === undefined) throw planErr(`table function '${name}' not found`);
    return f.call(args, this.state.functionSession());
  }
  scalar(name: string): ReturnType<PlanSource['scalar']> { return this.state.functions.scalar.get(name); }
  higherOrder(name: string): ReturnType<PlanSource['higherOrder']> { return this.state.functions.higherOrder.get(name); }
  aggregate(name: string): ReturnType<PlanSource['aggregate']> { return this.state.functions.aggregate.get(name); }
  window(name: string): ReturnType<PlanSource['window']> { return this.state.functions.window.get(name); }
  functionNames(kind: 'scalar' | 'higherOrder' | 'aggregate' | 'window'): readonly string[] { return this.state.functions[kind].names(); }
  variable(names: readonly string[]): Field | null { return (names[0]?.startsWith('@@') ? this.state.variables.system : this.state.variables.user)?.type(names) ?? null; }
  setting(key: string): string | null { return this.state.config.get(key); }
}
