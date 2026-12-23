import type { Field } from '../arrow/datatype.ts';
import type { Scalar } from '../arrow/vector.ts';
import { type CatalogProvider, MemoryCatalog, MemorySchema, type SchemaProvider } from '../catalog/catalog.ts';
import { fileTable } from '../catalog/dynamic-file.ts';
import { INFORMATION_SCHEMA, InformationSchema } from '../catalog/information-schema.ts';
import type { TableProvider } from '../catalog/provider.ts';
import { type FileStore, LOCAL } from '../datasource/store.ts';
import { GreedyMemoryPool, type MemoryPool, TrackingPool, UnboundedMemoryPool } from '../exec/memory.ts';
import { SharedMemoryPool } from '../exec/parallel/memory.ts';
import { DiskUsage } from '../exec/spill.ts';
import { datetimeFunctions, datetimeFunctionsFor } from '../functions/datetime.ts';
import { FunctionRegistry } from '../functions/registry.ts';
import { sparkFunctions, sparkFunctionsFor, sparkPlanner } from '../functions/spark/index.ts';
import type { FunctionSession, ScalarFunction, SyntaxFunctions } from '../functions/types.ts';
import type { Expr } from '../logical/expr.ts';
import type { ExtensionType } from '../logical/extension-types.ts';
import type { Bindings } from '../logical/params.ts';
import type { LogicalPlan } from '../logical/plan.ts';
import { DFSchema, TableRef } from '../logical/schema.ts';
import { createContext } from '../optimizer/context.ts';
import { simplifyExpr } from '../optimizer/simplify/index.ts';
import { Coercer } from '../optimizer/type-coercion.ts';
import type { Statement } from '../sql/ast.ts';
import { GENERIC, dialectOf } from '../sql/dialect.ts';
import { Parser } from '../sql/parser.ts';
import type { PhysicalRule } from '../physical/rules/rule.ts';
import type { StatisticsProvider } from '../physical/statistics.ts';
import { StatementPlanner } from '../sql/planner-stmt.ts';
import { tableNames } from '../sql/resolve.ts';
import { type PlanSource, Scope } from '../sql/scope.ts';
import { planErr } from '../util/errors.ts';
import { Config, QuerySession } from './config.ts';

/** `@name` and `@@name` values in SQL. */
export interface VariableProvider { type(names: readonly string[]): Field | null; value(names: readonly string[]): Scalar }
let sessions = 0;

/** Everything a session knows: settings, catalogs, functions and prepared statements. */
export class SessionState {
  readonly id = `session-${++sessions}`;
  readonly config: Config;
  readonly catalogs = new Map<string, CatalogProvider>();
  readonly functions: FunctionRegistry;
  /** Where the files of a URL are, by its scheme and host. */
  readonly stores = new Map<string, FileStore>([['file://', LOCAL]]);
  readonly prepared = new Map<string, { readonly fields: readonly Field[]; readonly plan: LogicalPlan }>();
  /** Asked for the statistics of an operator before the operator itself; the first answer counts. */
  readonly statistics: StatisticsProvider[] = [];
  readonly variables: { user: VariableProvider | null; system: VariableProvider | null } = { user: null, system: null };
  /** Extension types whose names are shown in place of how they are stored. None by default. */
  readonly extensionTypes = new Map<string, ExtensionType>();
  /** Rules that physical plans go through, when not the usual ones. */
  physicalRules: readonly PhysicalRule[] | null = null;
  /** Whether the name of a table that does not exist may be the location of files. */
  urlTables = false;
  /**
   * On how many threads queries run, and how many values one has to read so that others help. If memory is limited, `memory` is
   * the least that there must be for each thread, since all of them need some.
   */
  parallel: { readonly threads: number; readonly smallest: number; readonly memory: number } = { threads: 1, smallest: 3e6, memory: 1 << 24 };
  /** What this session's queries have on disk, for lack of memory. */
  readonly disk = new DiskUsage();
  /** Gives queries their memory. Set it to share a limit between sessions; `datafusion.runtime.memory_limit` replaces it. */
  pool: MemoryPool = new UnboundedMemoryPool();
  private poolLimit: string | null = null;
  /** What EXTRACT and SUBSTRING call, when it is not a built-in function. */
  syntax: SyntaxFunctions = {};
  /** The functions whose result type contains the session time zone, the zone they were made for, and what makes them for another. */
  private zoned: { readonly zone: string | null; readonly functions: readonly ScalarFunction[]; readonly make: (zone: string | null) => readonly ScalarFunction[] } = { zone: null, functions: datetimeFunctions, make: datetimeFunctionsFor };
  constructor(config: Config = new Config(), functions: FunctionRegistry = new FunctionRegistry()) {
    this.config = config;
    this.functions = functions;
    if (config.bool('catalog.create_default_catalog_and_schema')) {
      const c = new MemoryCatalog();
      c.registerSchema(config.get('catalog.default_schema')!, new MemorySchema());
      this.catalogs.set(config.get('catalog.default_catalog')!, c);
    }
  }
  /** The memory that queries starting now may use. */
  get memory(): MemoryPool {
    const text = this.config.get('runtime.memory_limit'), limit = this.config.bytes('runtime.memory_limit');
    if (text !== this.poolLimit) { if (limit !== null || this.poolLimit !== null) this.pool = limit === null ? new UnboundedMemoryPool() : new TrackingPool(this.parallel.threads > 1 ? new SharedMemoryPool(limit) : new GreedyMemoryPool(limit)); this.poolLimit = text; }
    return this.pool;
  }
  /** Fills in the default catalog and schema. */
  resolve(r: TableRef): TableRef { return r.catalog !== null ? r : new TableRef(r.table, r.schema ?? this.config.get('catalog.default_schema')!, this.config.get('catalog.default_catalog')!); }
  catalog(name: string): CatalogProvider {
    const c = this.catalogs.get(name);
    if (c === undefined) throw planErr(`failed to resolve catalog: ${name}`);
    return c;
  }
  schema(r: TableRef): SchemaProvider {
    const { catalog, schema } = this.resolve(r), c = this.catalog(catalog!);
    if (schema === INFORMATION_SCHEMA && this.config.bool('catalog.information_schema')) return new InformationSchema(this, this.config.bool('catalog.partition_information_schema') ? catalog : null);
    const s = c.schema(schema!);
    if (s === undefined) throw planErr(`failed to resolve schema: ${schema}`);
    return s;
  }
  /** Finds a table, or null when there is none. */
  async findTable(r: TableRef): Promise<TableProvider | null> {
    let s: SchemaProvider;
    try { s = this.schema(r); } catch { return null; }
    return (await s.table(r.table)) ?? (this.urlTables ? fileTable(r.table, this) : null);
  }
  /** Value of `@name` or `@@name`, or null without a provider for it. */
  variable(names: readonly string[]): Scalar | null {
    const p = names[0]?.startsWith('@@') ? this.variables.system : this.variables.user;
    return p === null ? null : p.value(names);
  }
  functionSession(): FunctionSession { return new QuerySession(this.config); }
  parse(sql: string): Statement[] {
    const d = dialectOf(this.config.get('sql_parser.dialect')!) ?? GENERIC;
    return new Parser(sql, d, this.config.num('sql_parser.recursion_limit')).statements();
  }
  /** Plans an expression in SQL over the columns of `schema`. It cannot have subqueries over tables. */
  expression(sql: string, schema: DFSchema): Expr {
    const { expr, alias } = new Parser(sql, dialectOf(this.config.get('sql_parser.dialect')!) ?? GENERIC, this.config.num('sql_parser.recursion_limit')).singleExpr();
    const planner = new StatementPlanner(new SessionSource(this, new Map(), null)), e = planner.checked(expr, schema, new Scope());
    return alias === null ? e : e.alias(planner.ident(alias));
  }
  /** Makes the date and time functions follow the session time zone, except those a user replaced. */
  followTimeZone(): void {
    const zone = this.config.get('execution.time_zone'), old = this.zoned;
    if (zone === old.zone) return;
    const functions = old.make(zone);
    functions.forEach((f, i) => this.functions.scalar.replace(old.functions[i]!, f));
    this.zoned = { ...old, zone, functions };
  }
  /** Adds the functions that behave as in Apache Spark. They replace functions of the same name, also where EXTRACT and SUBSTRING call them. */
  useSparkFunctions(): void {
    this.followTimeZone();
    const { zone, functions, make } = this.zoned, own = sparkFunctionsFor(zone), to = this.functions;
    for (const f of [...sparkFunctions.scalar, ...own]) to.scalar.add(f);
    for (const f of sparkFunctions.aggregate) to.aggregate.add(f);
    for (const f of sparkFunctions.higherOrder) to.higherOrder.add(f);
    for (const f of sparkFunctions.window) to.window.add(f);
    for (const f of sparkFunctions.table) to.table.add(f);
    this.syntax = sparkPlanner;
    this.zoned = { zone, functions: [...functions, ...own], make: (z) => [...make(z), ...sparkFunctionsFor(z)] };
  }
  /** Plans a statement without optimizing it. Values for its parameters are only needed for functions in FROM, which are called while planning. */
  async plan(s: Statement, parameters: Bindings | null = null): Promise<LogicalPlan> {
    this.followTimeZone();
    const tables = new Map<string, TableProvider>();
    const source = new SessionSource(this, tables, parameters), planner = new StatementPlanner(source);
    for (const n of tableNames(s, (i) => planner.ident(i))) {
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
  private readonly parameters: Bindings | null;
  constructor(state: SessionState, tables: ReadonlyMap<string, TableProvider>, parameters: Bindings | null) { this.state = state; this.tables = tables; this.parameters = parameters; }
  table(name: TableRef): TableProvider {
    const r = this.state.resolve(name), t = this.tables.get(r.toString());
    if (t === undefined) throw planErr(`table '${r}' not found${!this.state.urlTables && /[/.](parquet|csv|tsv|json|ndjson|arrow|avro)(\.\w+)?$/i.test(name.table) ? '. To query files by name, use new SessionContext({ filesAsTables: true })' : ''}`);
    return t;
  }
  tableFunction(name: string, args: readonly Expr[]): TableProvider {
    const f = this.state.functions.table.get(name);
    if (f === undefined) throw planErr(`table function '${name}' not found`);
    const s = DFSchema.empty(), ctx = createContext(this.state), coercer = new Coercer(s, this.state.config.get('execution.time_zone'));
    return f.call(args.map((a) => simplifyExpr(coercer.expr(this.parameters === null ? a : this.parameters.into(a)), s, ctx)), ctx.session);
  }
  scalar(name: string): ReturnType<PlanSource['scalar']> { return this.state.functions.scalar.get(name); }
  higherOrder(name: string): ReturnType<PlanSource['higherOrder']> { return this.state.functions.higherOrder.get(name); }
  aggregate(name: string): ReturnType<PlanSource['aggregate']> { return this.state.functions.aggregate.get(name); }
  window(name: string): ReturnType<PlanSource['window']> { return this.state.functions.window.get(name); }
  get syntax(): SyntaxFunctions { return this.state.syntax; }
  functionNames(kind: 'scalar' | 'higherOrder' | 'aggregate' | 'window'): readonly string[] { return this.state.functions[kind].names(); }
  variable(names: readonly string[]): Field | null { return (names[0]?.startsWith('@@') ? this.state.variables.system : this.state.variables.user)?.type(names) ?? null; }
  setting(key: string): string | null { return this.state.config.get(key); }
}
