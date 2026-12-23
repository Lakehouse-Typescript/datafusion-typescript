// Ported from Apache DataFusion's sql/src/statement.rs (Apache-2.0).
import { DataType as D, Field, Schema } from '../arrow/datatype.ts';
import { INFO } from '../catalog/info-schemas.ts';
import type { TableProvider } from '../catalog/provider.ts';
import { columnAt, project, scan } from '../logical/builder.ts';
import type { Constraint } from '../logical/deps.ts';
import { CastExpr, ColumnExpr, type Expr, PlaceholderExpr, type SortKey, columnsOf, literal, typeAndMetadata, walk } from '../logical/expr.ts';
import { Analyze, CopyTo, Ddl, type DdlOp, Dml, EmptyRelation, Explain, type ExplainFormat, type LogicalPlan, type MergeActionPlan, type MergeClausePlan, Show, type ShowKind, StatementNode, type StatementOp, visitPlan } from '../logical/plan.ts';
import { DFSchema, TableRef, fieldNotFound } from '../logical/schema.ts';
import { METRIC_CATEGORIES, type MetricCategory, explainFormat, metricCategories, metricLevel } from '../logical/explain-options.ts';
import { castTo, fieldOf } from '../logical/types.ts';
import { DataFusionError, configErr, execErr, notImpl, planErr, schemaErr, sqlErr } from '../util/errors.ts';
import type { ColumnDef, Ident, MergeClause, ObjectName, OptionList, OrderKey, Query, SqlExpr, SqlValue, Statement, TableConstraint, TableFactor } from './ast.ts';
import { lowerIdent, sqlBrief } from './planner-expr.ts';
import { QueryPlanner } from './planner-query.ts';
import { nameText } from './parser.ts';
import { Scope } from './scope.ts';

const EMPTY = DFSchema.empty();
type Of<K extends Statement['k']> = Extract<Statement, { k: K }>;
const nameOf = (n: ObjectName): string => n.map(lowerIdent).join('.');
const ZONE_NAMES = new Set(['timezone', 'time.zone']);
const settingName = (n: string): string => { const l = n.toLowerCase(); return ZONE_NAMES.has(l) ? 'datafusion.execution.time_zone' : l; };
/** Placeholders in the body of a function must name one of its arguments. */
function checkPlaceholders(e: Expr, args: number): void {
  const bad = (id: string): boolean => {
    if (!/^\$\d+$/.test(id)) throw planErr(`Unknown placeholder: ${id}`);
    return Number(id.slice(1)) < 1 || Number(id.slice(1)) > args;
  };
  walk(e, (x) => {
    if (x.kind === 'placeholder' && bad(x.id)) throw planErr(`Invalid placeholder, out of range: ${x.id}`);
    if (x.kind === 'scalarSubquery' || x.kind === 'exists' || x.kind === 'inSubquery' || x.kind === 'setComparison') visitPlan(x.subquery.plan, (p) => { for (const y of p.expressions()) checkPlaceholders(y, args); });
  });
}
/** Text of a value in SET and OPTIONS; null when it has none there. */
export function valueText(v: SqlValue): string | null {
  switch (v.k) {
    case 'string': case 'dollar': case 'unicode': case 'escaped': case 'number': return v.text;
    case 'bool': return String(v.value);
    default: return null;
  }
}
interface ExplainOptions { analyze: boolean; verbose: boolean; format: ExplainFormat | null; level: 'summary' | 'dev' | null; categories: readonly MetricCategory[] | null | undefined; statistics: boolean | null }
function explainOptions(s: Of<'explain'>): ExplainOptions {
  const o: ExplainOptions = { analyze: s.analyze, verbose: s.verbose, format: s.format === null ? null : explainFormat(s.format), level: null, categories: undefined, statistics: null };
  let explicit = false;
  for (const [raw, arg] of s.options) {
    const name = raw.toLowerCase();
    const flag = (): boolean => {
      if (arg === null) return true;
      const v = arg.toLowerCase();
      if (v === 'true' || v === 'on' || v === '1') return true;
      if (v === 'false' || v === 'off' || v === '0') return false;
      throw planErr(`expected boolean${/^[0-9]/.test(v) ? ' (0 or 1)' : ''} for EXPLAIN option ${name}, got '${v}'`);
    };
    const word = (): string => {
      if (arg === null) throw planErr(`EXPLAIN option ${name.toUpperCase()} requires an argument`);
      if (/^[0-9]/.test(arg)) throw planErr(`expected identifier or string for EXPLAIN option ${name}, got '${arg}'`);
      return arg;
    };
    switch (name) {
      case 'analyze': o.analyze = flag(); break;
      case 'verbose': o.verbose = flag(); break;
      case 'format': o.format = explainFormat(word()); break;
      case 'metrics': o.categories = metricCategories(word()); explicit = true; break;
      case 'level': o.level = metricLevel(word()); break;
      case 'summary': o.level = flag() ? 'summary' : 'dev'; break;
      case 'costs': o.statistics = flag(); break;
      case 'timing': {
        const on = flag(), now = explicit ? o.categories ?? null : null;
        if (now === null) o.categories = on ? null : METRIC_CATEGORIES.filter((c): c is MetricCategory => c !== 'timing');
        else o.categories = on ? [...new Set<MetricCategory>([...now, 'timing'])] : now.filter((c) => c !== 'timing');
        break;
      }
      case 'buffers': case 'wal': case 'settings': case 'generic_plan': case 'memory': throw notImpl(`EXPLAIN option ${name.toUpperCase()} is not supported by DataFusion; see METRICS for category filtering`);
      default: throw planErr(`unknown EXPLAIN option: ${raw}`);
    }
  }
  return o;
}
/** Types of `$1`, `$2`, ... in a plan; null where nothing tells the type. */
export function parameterFields(p: LogicalPlan): Map<string, Field | null> {
  const out = new Map<string, Field | null>(), counts = new Set<string>();
  visitPlan(p, (x) => {
    for (const e of x.expressions()) {
      if (x.kind === 'limit' && e instanceof PlaceholderExpr && e.field === null) counts.add(e.id);
      walk(e, (y) => {
        if (!(y instanceof PlaceholderExpr)) return;
        const old = out.get(y.id);
        if (y.field === null) { if (old === undefined) out.set(y.id, null); return; }
        if (old !== undefined && old !== null && typeAndMetadata(old) !== typeAndMetadata(y.field)) throw planErr(`Expected parameter of type ${typeAndMetadata(old)}, got ${typeAndMetadata(y.field)}: Conflicting types for id ${y.id}`);
        out.set(y.id, y.field);
      });
    }
  });
  for (const id of counts) if ((out.get(id) ?? null) === null) out.set(id, new Field('', D.Int64, true));
  return out;
}

/** Turns SQL statements into logical plans. */
export class StatementPlanner extends QueryPlanner {
  statement(s: Statement): LogicalPlan {
    const p = this.plan(s, new Scope());
    visitPlan(p, (x) => { for (const f of x.schema.fields) if (f.field.name.startsWith('__common_expr')) throw planErr(`${f.field.name} is a reserved DataFusion column name, please use another name`); });
    return p;
  }
  private plan(s: Statement, scope: Scope): LogicalPlan {
    const ddl = (op: DdlOp): Ddl => new Ddl(op), command = (op: StatementOp): StatementNode => new StatementNode(op);
    const show = (k: ShowKind, schema: Schema): Show => new Show(k, DFSchema.fromSchema(schema));
    const existing = (n: ObjectName): TableRef => { const r = this.tableRef(n); this.src.table(r); return r; };
    switch (s.k) {
      case 'query': return this.query(s.query, scope);
      case 'explain': return this.explain(s);
      case 'describe': return show({ k: 'columns', table: existing(s.table), detail: 'describe' }, INFO.describe);
      case 'describeQuery': return show({ k: 'describe', schema: this.query(s.query, new Scope()).schema.toArrow() }, INFO.describe);
      case 'showVariable': {
        const names = s.names.map(lowerIdent), verbose = names[names.length - 1] === 'verbose', name = (verbose ? names.slice(0, -1) : names).join('.');
        return show({ k: 'variables', name: name === 'all' ? null : name, verbose }, verbose ? INFO.verboseSettings : INFO.settings);
      }
      case 'showTables':
        if (s.extended) throw notImpl('SHOW TABLES EXTENDED not supported');
        if (s.full) throw notImpl('SHOW FULL TABLES not supported');
        if (s.rest) throw notImpl('SHOW TABLES FILTER not supported');
        return show({ k: 'tables' }, INFO.tables);
      case 'showColumns':
        if (s.rest) throw notImpl('SHOW COLUMNS with WHERE or LIKE is not supported');
        return show({ k: 'columns', table: existing(s.table), detail: s.full || s.extended ? 'full' : 'basic' }, s.full || s.extended ? INFO.columns : INFO.basicColumns);
      case 'showFunctions': if (s.rest) throw planErr('Unsupported SHOW FUNCTIONS filter'); return show({ k: 'functions', filter: s.like }, INFO.functions);
      case 'showCreate':
        if (s.object !== 'TABLE') throw notImpl('Only `SHOW CREATE TABLE  ...` statement is supported');
        return show({ k: 'createTable', table: existing(s.name) }, INFO.views);
      case 'set': return command({ k: 'setVariable', variable: settingName(nameOf(s.name)), value: this.setValue(s) });
      case 'reset': return command({ k: 'resetVariable', variable: settingName(s.name) });
      case 'createTable': return ddl(this.createTable(s, scope));
      case 'createExternalTable': return ddl(this.externalTable(s));
      case 'createExternalCatalog': return ddl({ k: 'createExternalCatalog', name: nameOf(s.name), type: s.type, location: s.location, ifNotExists: s.ifNotExists, orReplace: s.orReplace, options: options(s.options, (k) => k, false) });
      case 'createView': {
        if (s.unsupported !== null) throw notImpl(s.unsupported);
        if (s.ifNotExists) throw notImpl('If not exists not supported');
        if (s.columnOptions) throw planErr('Options not supported for view columns');
        return ddl({ k: 'createView', name: this.tableRef(s.name), input: this.columnAliases(this.query(s.query, new Scope()), s.columns), orReplace: s.orReplace, definition: s.text, temporary: s.temporary });
      }
      case 'createSchema': return ddl({ k: 'createSchema', name: nameOf(s.name), ifNotExists: s.ifNotExists });
      case 'createCatalog': return ddl({ k: 'createCatalog', name: nameOf(s.name), ifNotExists: s.ifNotExists });
      case 'createIndex': {
        const table = this.tableRef(s.table);
        return ddl({ k: 'createIndex', name: s.name === null ? null : nameOf(s.name), table, using: s.using, columns: this.sortKeys(s.columns, DFSchema.fromSchema(this.src.table(table).schema), scope, false), unique: s.unique, ifNotExists: s.ifNotExists });
      }
      case 'createFunction': return ddl(this.createFunction(s));
      case 'dropFunction': {
        if (s.names.length === 0) throw execErr('Function name not provided');
        return ddl({ k: 'dropFunction', name: functionName(s.names[0]!), ifExists: s.ifExists });
      }
      case 'drop': return ddl(this.drop(s));
      case 'prepare': {
        let fields = s.types.map((t) => this.typeField(t));
        const inner = new Scope();
        inner.params = fields;
        const input = this.plan(s.statement, inner);
        if (fields.length === 0) {
          const found = parameterFields(input), all = Array.from({ length: found.size }, (_, i) => found.get(`$${i + 1}`) ?? null);
          if (all.every((f): f is Field => f !== null)) fields = all;
        }
        return command({ k: 'prepare', name: lowerIdent(s.name), fields, input });
      }
      case 'execute':
        if (s.using) throw notImpl('Execute statement with USING is not supported');
        if (s.immediate) throw notImpl('Execute statement with IMMEDIATE is not supported');
        if (s.name === null) throw planErr('EXECUTE statement requires a name');
        return command({ k: 'execute', name: nameOf(s.name), parameters: s.params.map((e) => this.checked(e, EMPTY, scope)) });
      case 'deallocate': return command({ k: 'deallocate', name: lowerIdent(s.name) });
      case 'begin': {
        let access: 'ReadOnly' | 'ReadWrite' = 'ReadWrite', isolation = 'Serializable';
        for (const m of s.modes) {
          if (m === 'READ ONLY') access = 'ReadOnly';
          else if (m === 'READ WRITE') access = 'ReadWrite';
          else isolation = m.replace('ISOLATION LEVEL ', '').toLowerCase().replace(/(^| )(.)/g, (_, _b: string, c: string) => c.toUpperCase());
        }
        return command({ k: 'transactionStart', access, isolation });
      }
      case 'commit': return command({ k: 'transactionEnd', conclusion: 'Commit', chain: s.chain });
      case 'rollback':
        if (s.savepoint) throw planErr('Savepoints not supported');
        return command({ k: 'transactionEnd', conclusion: 'Rollback', chain: s.chain });
      case 'insert': return this.insert(s);
      case 'update': return this.update(s);
      case 'delete': return this.delete(s);
      case 'merge': return this.merge(s);
      case 'truncate': {
        if (s.names.length !== 1) throw notImpl('TRUNCATE with multiple tables is not supported');
        if (s.unsupported !== null) throw notImpl(`TRUNCATE with ${s.unsupported} is not supported`);
        const table = this.tableRef(s.names[0]!);
        return new Dml(table, this.src.table(table), { k: 'truncate' }, new EmptyRelation(false));
      }
      case 'copy': return this.copy(s);
      case 'other': throw notImpl(`Unsupported SQL statement: ${s.text}`);
    }
  }
  private explain(s: Of<'explain'>): LogicalPlan {
    const o = explainOptions(s), input = this.statement(s.statement);
    if (input.kind === 'explain') throw planErr('Nested EXPLAINs are not supported');
    if (o.verbose && o.format !== null) throw planErr('EXPLAIN VERBOSE with FORMAT is not supported');
    if (!o.analyze && o.level !== null) throw planErr('EXPLAIN option LEVEL requires ANALYZE');
    if (!o.analyze && o.categories !== undefined) throw planErr('EXPLAIN option METRICS requires ANALYZE');
    if (o.analyze && o.statistics !== null) throw planErr('EXPLAIN option COSTS cannot be combined with ANALYZE');
    const format = o.verbose ? 'indent' : o.format ?? (o.analyze ? 'indent' : explainFormat(this.src.setting('datafusion.explain.format') ?? 'indent'));
    if (!o.analyze) return new Explain(input, o.verbose, format, o.statistics);
    if (format === 'pgjson' && this.src.setting('datafusion.explain.show_statistics') === 'true') throw planErr('EXPLAIN ANALYZE with FORMAT pgjson does not support show_statistics');
    if (format === 'tree' || format === 'graphviz') throw planErr(`EXPLAIN ANALYZE with FORMAT ${format} is not supported`);
    return new Analyze(input, o.verbose, format, o.level, o.categories === undefined ? null : o.categories ?? METRIC_CATEGORIES);
  }
  private setValue(s: Of<'set'>): string {
    if (s.scope !== null) throw notImpl('SET with scope modifiers is not supported');
    if (s.values.length !== 1) throw planErr('SET only supports single value assignment');
    const v = s.values[0]!;
    if (v.k === 'ident') return lowerIdent(v.id);
    if (v.k === 'value') { const t = valueText(v.value); if (t === null) throw planErr(`Unsupported value ${v.value.k === 'null' ? 'Null' : sqlBrief(v)}`); return t; }
    if (v.k === 'unary') { if (v.op !== '+' && v.op !== '-') throw planErr(`Unsupported unary op ${v.op}`); return `${v.op}${sqlBrief(v.expr)}`; }
    throw planErr(`Unsupported expr ${sqlBrief(v)}`);
  }

  // ---- definitions ----
  private columns(cols: readonly ColumnDef[]): Schema {
    return new Schema(cols.map((c) => {
      if (c.type === null) throw notImpl('Unsupported SQL type Unspecified');
      return this.typeField(c.type).withName(this.ident(c.name)).withNullable(!c.options.some((o) => o.k === 'notNull'));
    }));
  }
  private defaults(cols: readonly ColumnDef[], scope: Scope): Record<string, Expr> {
    const out: Record<string, Expr> = {};
    for (const c of cols) for (const o of c.options) if (o.k === 'default') {
      out[this.ident(c.name)] = this.checked(o.expr, EMPTY, scope);
      break;
    }
    return out;
  }
  private constraints(own: readonly TableConstraint[], cols: readonly ColumnDef[], s: DFSchema): Constraint[] {
    const inline = cols.flatMap((c) => c.options.flatMap((o): TableConstraint[] => (o.k === 'unique' || o.k === 'primaryKey' ? [{ k: o.k, columns: [c.name] }] : o.k === 'other' && / constraints are not /.test(o.what) ? [{ k: 'other', what: o.what }] : [])));
    return [...own, ...inline].map((c): Constraint => {
      if (c.k === 'other') throw planErr(c.what);
      const what = c.k === 'primaryKey' ? 'primary key' : 'unique constraint';
      return { kind: c.k, columns: c.columns.map((n) => { const name = this.ident(n), i = s.fields.findIndex((f) => f.field.name === name); if (i < 0) throw planErr(`Column for ${what} not found in schema: ${name}`); return i; }) };
    });
  }
  private createTable(s: Of<'createTable'>, scope: Scope): DdlOp {
    if (s.temporary) throw notImpl('Temporary tables not supported');
    if (s.unsupported !== null) throw notImpl(s.unsupported);
    if (s.like !== null) throw notImpl('Like not supported');
    const defaults = this.defaults(s.columns, scope), schema = DFSchema.fromSchema(this.columns(s.columns));
    let input: LogicalPlan;
    if (s.columns.length > 0) scope.table = schema;
    if (s.query === null) input = new EmptyRelation(false, schema);
    else {
      input = this.query(s.query, scope);
      if (s.columns.length > 0) {
        const from = input.schema;
        if (schema.length !== from.length) throw planErr(`Mismatch: ${schema.length} columns specified, but result has ${from.length} columns`);
        input = project(input, schema.fields.map((f, i) => new CastExpr(columnAt(from, i), new Field('', f.field.type, true), false).alias(f.field.name)));
      }
    }
    return { k: 'createMemoryTable', name: this.tableRef(s.name), constraints: this.constraints(s.constraints, s.columns, input.schema), input, ifNotExists: s.ifNotExists, orReplace: s.orReplace, defaults, temporary: s.temporary };
  }
  private externalTable(s: Of<'createExternalTable'>): DdlOp {
    const opts = options(s.options, optionKey, false), codec = opts['format.compression'];
    if (codec !== undefined) {
      if (!['GZIP', 'GZ', 'BZIP2', 'BZ2', 'XZ', 'ZST', 'ZSTD', '', 'UNCOMPRESSED'].includes(codec.toUpperCase())) throw notImpl(`Unsupported file compression type ${codec.toUpperCase()}`);
      if (['PARQUET', 'AVRO', 'ARROW'].includes(s.fileType) && !['', 'UNCOMPRESSED'].includes(codec.toUpperCase())) throw planErr('File compression type cannot be set for PARQUET, AVRO, or ARROW files.');
    }
    const scope = new Scope(), defaults = this.defaults(s.columns, scope), schema = DFSchema.fromSchema(this.columns(s.columns));
    schema.checkNames();
    const orders = s.orders.map((o) => this.fileOrder(o, schema, scope)), name = this.tableRef(s.name), constraints = this.constraints(s.constraints, s.columns, schema);
    if (s.locations.length === 0) throw planErr('CREATE EXTERNAL TABLE requires at least one location');
    return { k: 'createExternalTable', name, schema, locations: s.locations, fileType: s.fileType, partitionColumns: s.partitionColumns, ifNotExists: s.ifNotExists, orReplace: s.orReplace, temporary: s.temporary, definition: s.text, orders, unbounded: s.unbounded, options: opts, constraints, defaults };
  }
  /** WITH ORDER: columns are checked later when the file tells the schema. */
  private fileOrder(keys: readonly OrderKey[], s: DFSchema, scope: Scope): SortKey[] {
    if (s.length === 0) return this.looseSortKeys(keys, scope);
    const out = this.sortKeys(keys, s, scope, true);
    for (const k of out) for (const c of columnsOf(k.expr)) if (!s.has(c.relation, c.name)) throw planErr(`Column ${c} is not in schema`);
    return out;
  }
  private createFunction(s: Of<'createFunction'>): DdlOp {
    if (s.returnsTable) throw notImpl('RETURNS SETOF in CREATE FUNCTION is not supported');
    const returnType = s.returns === null ? null : this.typeField(s.returns).type;
    const args = s.args.map((a) => ({ name: a.name?.value ?? null, type: this.typeField(a.type).type, default: a.default === null ? null : this.checked(a.default, EMPTY, new Scope()) }));
    const first = args.findIndex((a) => a.default !== null);
    if (first >= 0 && args.slice(first).some((a) => a.default === null)) throw planErr('Non-default arguments cannot follow default arguments.');
    const name = functionName(s.name), unnamed = args.filter((a) => a.name === null).length;
    if (unnamed !== 0 && unnamed !== args.length) throw planErr('All function arguments must use either named or positional style.');
    const scope = new Scope();
    scope.params = args.map((a) => new Field(a.name ?? '', a.type, true));
    const body = s.body === null ? null : this.checked(s.body, EMPTY, scope);
    for (const e of [...args.map((a) => a.default), body]) if (e !== null) checkPlaceholders(e, args.length);
    return { k: 'createFunction', name, orReplace: s.orReplace, temporary: s.temporary, args, returnType, language: s.language?.value ?? null, behavior: s.behavior, body, schema: null };
  }
  private drop(s: Of<'drop'>): DdlOp {
    if (s.names.length === 0) throw sqlErr('Missing table name.');
    if (s.names.length > 1) throw sqlErr('Multiple objects not supported');
    const n = s.names[0]!;
    switch (s.object) {
      case 'TABLE': return { k: 'dropTable', name: this.tableRef(n), ifExists: s.ifExists };
      case 'VIEW': return { k: 'dropView', name: this.tableRef(n), ifExists: s.ifExists };
      case 'SCHEMA': {
        const r = this.tableRef(n);
        if (r.catalog !== null) throw sqlErr('Invalid schema specifier (has 3 parts)');
        return { k: 'dropSchema', name: r.table, catalog: r.schema, ifExists: s.ifExists, cascade: s.cascade };
      }
      case 'DATABASE': return { k: 'dropCatalog', name: nameOf(n), ifExists: s.ifExists, cascade: s.cascade };
      case 'OTHER': throw notImpl('Only `DROP TABLE/VIEW/SCHEMA/CATALOG/DATABASE  ...` statement is supported currently');
    }
  }

  // ---- writes ----
  private copy(s: Of<'copy'>): LogicalPlan {
    let input: LogicalPlan, ref: TableRef | null = null;
    if ('k' in s.source) input = this.query(s.source as Query, new Scope());
    else { const n = s.source as ObjectName; ref = this.tableRef(n); input = scan(TableRef.parse(nameOf(n)), this.src.table(ref)); }
    const opts = options(s.options, optionKey, true), known = (f: string): string | null => { const l = f.toLowerCase(); return FILE_TYPES.has(l) ? l : null; };
    let format = s.fileType === null ? null : known(s.fileType);
    if (format === null) {
      const file = s.target.slice(s.target.lastIndexOf('/') + 1), dot = file.lastIndexOf('.');
      if (dot <= 0) throw configErr('Format not explicitly set and unable to get file extension! Use STORED AS to define file format.');
      const ext = file.slice(dot + 1);
      format = known(ext);
      if (format === null) throw planErr(`There is no registered file format with ext ${ext.toLowerCase()}`);
    }
    return new CopyTo(input, s.target, format, s.partitionedBy.map((c) => input.schema.field(input.schema.indexOf(ref, c)).name), opts);
  }
  private insert(s: Of<'insert'>): LogicalPlan {
    if (s.unsupported !== null) throw planErr(s.unsupported);
    if (s.source === null) throw planErr('Inserts without a source not supported');
    const table = this.tableRef(s.table), source = this.src.table(table), schema = DFSchema.fromSchema(source.schema);
    const at: (number | null)[] = schema.fields.map((_, i) => (s.columns.length === 0 ? i : null));
    const fields = s.columns.length === 0 ? schema.fields.map((f) => f.field) : s.columns.map((n, i) => {
      if (n.length !== 1) throw notImpl(`Multi-part column names in INSERT not supported: ${nameText(n)}`);
      const name = this.ident(n[0]!), j = schema.tryIndexOf(null, name);
      if (j < 0) throw schema.notFound(null, name);
      if (at[j] !== null) throw schemaErr(`Schema contains duplicate unqualified field name ${new ColumnExpr(null, name).quoted()}`);
      at[j] = i;
      return schema.field(j);
    });
    const scope = new Scope(), params: (Field | null)[] = [], b = s.source.body;
    if (b.k === 'values') for (const row of b.rows) row.forEach((v, i) => {
      if (v.k !== 'value' || v.value.k !== 'placeholder') return;
      const text = v.value.text, n = /^\d+$/.test(text.slice(1)) ? Number(text.slice(1)) : null;
      if (n === null) throw planErr(`Can't parse placeholder: ${text}`);
      if (n === 0) throw planErr(`Invalid placeholder, zero is not a valid index: ${text}`);
      if (fields[i] === undefined) throw planErr(`Placeholder $${i + 1} refers to a non existent column`);
      while (params.length < n) params.push(null);
      params[n - 1] = fields[i]!;
    });
    scope.params = params;
    scope.table = DFSchema.fromSchema(new Schema(fields));
    const input = this.query(s.source, scope), from = input.schema;
    if (fields.length !== from.length) throw planErr("Column count doesn't match insert query!");
    const values = at.map((v, i) => {
      const target = schema.field(i);
      let e = v !== null ? castTo(columnAt(from, v), target.type, from) : castTo(source.columnDefault?.(target.name) ?? literal(null), target.type, EMPTY);
      if (target.metadata['ARROW:extension:name'] !== undefined && JSON.stringify(fieldOf(e, from).metadata) !== JSON.stringify(target.metadata)) e = new CastExpr(e.kind === 'cast' ? e.expr : e, target, false);
      return e.alias(target.name);
    });
    const plan = project(input, values);
    if (s.overwrite && s.orReplace) throw planErr('Conflicting insert operations: `overwrite` and `replace_into` cannot both be true');
    return new Dml(table, source, { k: s.overwrite ? 'overwrite' : s.orReplace ? 'replace' : 'append' }, plan);
  }
  private update(s: Of<'update'>): LogicalPlan {
    if (s.from.length > 1) throw notImpl('Multiple tables in UPDATE SET FROM not yet supported');
    if (s.from.length > 0) throw notImpl('UPDATE ... FROM is not supported');
    if (s.unsupported !== null) throw /limit/.test(s.unsupported) ? notImpl(s.unsupported) : planErr(s.unsupported);
    const r = s.table.relation;
    if (r.k !== 'table') throw planErr('Cannot update non-table relation!');
    const table = this.tableRef(r.name), target = this.src.table(table), schema = DFSchema.fromSchema(target.schema, table), scope = new Scope();
    const set = new Map(s.assignments.map((a) => {
      if (a.tuple) throw planErr('Tuples are not supported');
      const n = a.target as ObjectName, name = n[n.length - 1]!.value;
      schema.indexOf(null, name);
      return [name, a.value] as const;
    }));
    const source = this.where(s.where, this.fromTables([s.table], scope), scope);
    const exprs = schema.fields.map(({ qualifier, field }) => {
      const v = set.get(field.name);
      if (v === undefined) return new ColumnExpr(r.alias === null ? qualifier : new TableRef(this.ident(r.alias.name)), field.name).alias(field.name);
      let e = this.checked(v, source.schema, scope);
      if (e.kind === 'placeholder' && e.field === null) e = new PlaceholderExpr(e.id, field);
      return castTo(e, field.type, source.schema).alias(field.name);
    });
    return new Dml(table, target, { k: 'update' }, project(source, exprs));
  }
  private delete(s: Of<'delete'>): LogicalPlan {
    if (s.tables.length > 0) throw planErr('DELETE <TABLE> not supported');
    if (s.unsupported !== null) throw planErr(s.unsupported);
    if (s.limit !== null) throw planErr('Delete-limit clause is not supported');
    if (s.from.length !== 1) throw notImpl(`DELETE FROM only supports single table, got ${s.from.length}`);
    const t = s.from[0]!;
    if (t.joins.length > 0) throw notImpl('DELETE FROM only supports single table, got: joins');
    if (t.relation.k !== 'table') throw notImpl(`DELETE FROM only supports single table, got: ${t.relation.k}`);
    const table = this.tableRef(t.relation.name), target = this.src.table(table);
    return new Dml(table, target, { k: 'delete' }, this.where(s.where, scan(table, target), new Scope()));
  }
  private merge(s: Of<'merge'>): LogicalPlan {
    if (s.unsupported !== null) throw notImpl(s.unsupported);
    if (s.clauses.length === 0) throw planErr('MERGE INTO requires at least one WHEN clause');
    const into: TableFactor = s.into;
    if (into.k !== 'table') throw planErr('Cannot MERGE INTO non-table relation!');
    if (into.alias !== null && into.alias.columns.length > 0) throw notImpl('MERGE target alias column lists are not supported');
    if (into.args !== null || into.ordinality || into.sample !== null || into.partitioned) throw notImpl('MERGE target table modifiers are not supported');
    const table = this.tableRef(into.name), target: TableProvider = this.src.table(table), name = into.alias === null ? table : new TableRef(this.ident(into.alias.name));
    const own = DFSchema.fromSchema(target.schema, name), scope = new Scope(), source = this.fromTables([{ relation: s.source, joins: [] }], scope);
    if (source.schema.fields.some((f) => f.qualifier !== null && sameTable(f.qualifier, name))) throw planErr(`MERGE target qualifier '${name}' conflicts with a source qualifier`);
    const all = own.join(source.schema), on = this.checked(s.on, all, scope);
    return new Dml(table, target, { k: 'merge', name, on, clauses: s.clauses.map((c) => this.mergeClause(c, all, own, name, scope)) }, source);
  }
  private mergeClause(c: MergeClause, all: DFSchema, own: DFSchema, target: TableRef, scope: Scope): MergeClausePlan {
    const predicate = c.predicate === null ? null : this.checked(c.predicate, all, scope), a = c.action;
    const column = (n: ObjectName): string => {
      if (n.length > 1 && !sameTable(this.tableRef(n.slice(0, -1)), target)) throw planErr(`MERGE assignment target '${nameText(n)}' must reference target table '${target}'`);
      return this.ident(n[n.length - 1]!);
    };
    const once = (names: readonly string[], what: string): void => { const d = names.find((n, i) => names.indexOf(n) !== i); if (d !== undefined) throw planErr(`Duplicate column '${d}' in MERGE ${what}`); };
    let action: MergeActionPlan;
    if (a.k === 'delete') action = { k: 'delete' };
    else if (a.k === 'update') {
      const assignments = a.assignments.map((x) => {
        if (x.tuple) throw planErr('Tuples are not supported');
        const n = column(x.target as ObjectName);
        own.indexOf(null, n);
        return [n, this.checked(x.value, all, scope)] as const;
      });
      once(assignments.map((x) => x[0]), 'UPDATE');
      action = { k: 'update', assignments };
    } else {
      const columns = a.columns.map(column);
      once(columns, 'INSERT');
      for (const n of columns) own.indexOf(null, n);
      const values = a.values ?? [], expected = columns.length === 0 ? own.length : columns.length;
      if (values.length !== expected) throw planErr(`MERGE INSERT has ${expected} column(s) but ${values.length} value(s)`);
      action = { k: 'insert', columns, values: values.map((v) => this.checked(v, all, scope)) };
    }
    return { when: c.when, predicate, action };
  }
  /** Sort keys whose columns are not known yet. */
  private looseSortKeys(keys: readonly OrderKey[], scope: Scope): SortKey[] {
    return keys.flatMap((k) => this.sortKeys([k], new DFSchema(looseColumns(k.expr, (i) => this.ident(i)).map((n) => ({ qualifier: null, field: new Field(n, D.Null, true) }))), scope, false));
  }
}
/** Operators whose meaning depends on the types of their operands. */
const TYPED = new Set(['||', '@>', '<@']);
/** The columns of an expression whose table is not known yet. */
function looseColumns(e: SqlExpr, ident: (i: Ident) => string): string[] {
  const out = new Set<string>();
  const go = (x: unknown): void => {
    if (Array.isArray(x)) { x.forEach(go); return; }
    if (x === null || typeof x !== 'object') return;
    const n = x as { k?: string; id?: Ident; op?: string };
    if (n.k === 'binary' && TYPED.has(n.op!)) { const before = out.size; Object.values(x).forEach(go); if (out.size > before) throw fieldNotFound(null, [...out][before]!, []); return; }
    if (n.k === 'ident' && n.id !== undefined) out.add(ident(n.id)); else Object.values(x).forEach(go);
  };
  go(e);
  return [...out];
}
const FILE_TYPES = new Set(['parquet', 'csv', 'json', 'arrow', 'avro']);
const sameTable = (a: TableRef, b: TableRef): boolean => a.table === b.table && (a.schema ?? 'public') === (b.schema ?? 'public') && (a.catalog ?? 'datafusion') === (b.catalog ?? 'datafusion');
const optionKey = (k: string): string => (k.includes('.') ? k : `format.${k}`).toLowerCase();
function options(list: OptionList, key: (k: string) => string, repeat: boolean): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of list) {
    // As in DataFusion, the check sees the name as written, so only dotted names are caught.
    if (!repeat && Object.hasOwn(out, k)) throw planErr(`Option ${k} is specified multiple times`);
    const t = valueText(v);
    if (t === null) throw planErr(`Unsupported Value ${v.k === 'null' ? 'NULL' : 'text' in v ? v.text : ''}`);
    out[key(k)] = t;
  }
  return out;
}
function functionName(n: ObjectName): string {
  if (n.length === 0) throw execErr('Function should have name');
  if (n.length > 1) throw notImpl('Qualified functions are not supported');
  return n[0]!.value;
}
