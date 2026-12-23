/* Runs the statements that change a session: CREATE, DROP, SET, PREPARE. */
import type { RecordBatch } from '../arrow/batch.ts';
import { castVector } from '../arrow/cast.ts';
import { Scalar } from '../arrow/vector.ts';
import { type CatalogProvider, MemoryCatalog, MemorySchema } from '../catalog/catalog.ts';
import { MemTable } from '../catalog/memory.ts';
import type { TableProvider } from '../catalog/provider.ts';
import { ViewTable } from '../catalog/view.ts';
import { type Expr, LiteralExpr } from '../logical/expr.ts';
import { type CreateExternalTable, type CreateFunctionPlan, type Ddl, type LogicalPlan, type StatementNode, EmptyRelation } from '../logical/plan.ts';
import { TableRef, type DFSchema } from '../logical/schema.ts';
import { replaceParameters } from '../logical/params.ts';
import { parameterFields } from '../sql/planner-stmt.ts';
import { configErr, execErr, notImpl, planErr, schemaErr } from '../util/errors.ts';
import type { SessionState } from './state.ts';

/** What running a statement needs from the engine. */
export interface StatementHost {
  readonly state: SessionState;
  optimize(plan: LogicalPlan, options?: { readonly keepNow?: boolean }): LogicalPlan;
  coerce(plan: LogicalPlan): LogicalPlan;
  collect(plan: LogicalPlan): Promise<RecordBatch[][]>;
  /** Folds an expression without columns. */
  constant(e: Expr): Expr;
  externalTable(op: CreateExternalTable): Promise<TableProvider>;
  externalCatalog?(op: { readonly name: string; readonly type: string; readonly location: string | null; readonly options: Readonly<Record<string, string>> }): Promise<CatalogProvider>;
  createFunction?(op: CreateFunctionPlan): Promise<void> | void;
}
const both = "'IF NOT EXISTS' cannot coexist with 'REPLACE'";
function uniqueNames(schema: DFSchema): void {
  const seen = new Set<string>();
  for (const f of schema.fields) {
    if (seen.has(f.field.name)) throw schemaErr(`Schema contains duplicate unqualified field name ${/^[a-z_][a-z0-9_]*$/.test(f.field.name) ? f.field.name : `"${f.field.name.replaceAll('"', '""')}"`}`);
    seen.add(f.field.name);
  }
}
function register(state: SessionState, name: TableRef, table: TableProvider): void {
  const s = state.schema(name);
  if (s.register === undefined) throw execErr('schema provider does not support registering tables');
  s.register(name.table, table);
}
function deregister(state: SessionState, name: TableRef): void { state.schema(name).deregister?.(name.table); }
async function dropIf(state: SessionState, name: TableRef, type: 'base' | 'view'): Promise<boolean> {
  const t = await state.findTable(name);
  if (t === null || (t.type ?? 'base') !== type) return false;
  deregister(state, name);
  return true;
}
/** Runs a CREATE or DROP. Returns false for statements the engine has no use for, such as CREATE INDEX. */
export async function runDdl(host: StatementHost, node: Ddl): Promise<boolean> {
  const { state } = host, o = node.op;
  switch (o.k) {
    case 'createExternalTable': {
      const exists = (await state.findTable(o.name)) !== null;
      if (o.temporary) throw notImpl('Temporary tables not supported');
      if (exists) {
        if (o.ifNotExists && o.orReplace) throw execErr(both);
        if (o.ifNotExists) return true;
        if (!o.orReplace) throw execErr(`External table '${o.name}' already exists`);
        await dropIf(state, o.name, 'base');
      }
      register(state, o.name, await host.externalTable(o));
      return true;
    }
    case 'createMemoryTable': {
      const input = host.optimize(o.input);
      if (o.temporary) throw notImpl('Temporary tables not supported');
      const exists = (await state.findTable(o.name)) !== null;
      if (exists) {
        if (o.ifNotExists && o.orReplace) throw execErr(both);
        if (o.ifNotExists) return true;
        if (!o.orReplace) throw execErr(`Table '${o.name}' already exists`);
      }
      uniqueNames(input.schema);
      if (exists) deregister(state, o.name);
      register(state, o.name, new MemTable(input.schema.toArrow(), await host.collect(input), { constraints: o.constraints, defaults: o.defaults }));
      return true;
    }
    case 'createView': {
      const exists = (await state.findTable(o.name)) !== null;
      if (o.temporary) throw notImpl('Temporary views not supported');
      if (exists && !o.orReplace) throw execErr(`Table '${o.name}' already exists`);
      const input = host.coerce(o.input);
      uniqueNames(input.schema);
      if (exists) deregister(state, o.name);
      register(state, o.name, new ViewTable(input, o.definition));
      return true;
    }
    case 'createSchema': {
      const parts = o.name.split('.');
      if (parts.length > 2) throw execErr(`Unable to parse catalog from ${o.name}`);
      const name = parts.length === 1 ? state.config.get('catalog.default_catalog')! : parts[0]!, schema = parts.at(-1)!, catalog = state.catalogs.get(name);
      if (catalog === undefined) throw execErr(`Missing ${parts.length === 1 ? 'default ' : ''}catalog '${name}'`);
      if (catalog.schema(schema) !== undefined) { if (o.ifNotExists) return true; throw execErr(`Schema '${schema}' already exists`); }
      if (catalog.registerSchema === undefined) throw notImpl('Registering new schemas is not supported');
      catalog.registerSchema(schema, new MemorySchema());
      return true;
    }
    case 'createCatalog':
      if (state.catalogs.has(o.name)) { if (o.ifNotExists) return true; throw execErr(`Catalog '${o.name}' already exists`); }
      state.catalogs.set(o.name, new MemoryCatalog());
      return true;
    case 'createExternalCatalog': {
      if (state.catalogs.has(o.name)) {
        if (o.ifNotExists && o.orReplace) throw execErr(both);
        if (o.ifNotExists) return true;
        if (!o.orReplace) throw execErr(`External catalog '${o.name}' already exists`);
      }
      if (host.externalCatalog === undefined) throw execErr(`Unable to find catalog factory for ${o.type}`);
      state.catalogs.set(o.name, await host.externalCatalog(o));
      return true;
    }
    case 'dropTable': case 'dropView': {
      const view = o.k === 'dropView';
      if (!(await dropIf(state, o.name, view ? 'view' : 'base')) && !o.ifExists) throw execErr(`${view ? 'View' : 'Table'} '${o.name}' doesn't exist.`);
      return true;
    }
    case 'dropSchema': {
      const c = state.catalogs.get(o.catalog ?? state.config.get('catalog.default_catalog')!);
      if (c?.deregisterSchema?.(o.name, o.cascade) === undefined && !o.ifExists) throw execErr(`Schema '${o.catalog === null ? '' : `${o.catalog}.`}${o.name}' doesn't exist.`);
      return true;
    }
    case 'dropCatalog': {
      const schemas = state.catalogs.get(o.name)?.schemaNames() ?? [];
      if (!o.cascade && schemas.length > 0) throw execErr(`Cannot drop catalog containing schemas: ${schemas.join(', ')}`);
      if (!state.catalogs.delete(o.name) && !o.ifExists) throw execErr(`Catalog '${o.name}' doesn't exist.`);
      return true;
    }
    case 'createFunction':
      if (host.createFunction === undefined) throw configErr('Function factory has not been configured');
      await host.createFunction(o);
      return true;
    case 'dropFunction': {
      const f = state.functions;
      const found = [f.scalar.remove(o.name), f.aggregate.remove(o.name), f.window.remove(o.name), f.higherOrder.remove(o.name), f.table.remove(o.name)].some((x) => x !== undefined);
      if (!found && !o.ifExists) throw execErr('Function does not exist');
      return true;
    }
    case 'createIndex': return false;
  }
}
/** Runs SET, RESET, PREPARE, EXECUTE and DEALLOCATE. Returns the plan of the prepared query for EXECUTE, an empty plan for the others, and null for transactions. */
export function runStatement(host: StatementHost, node: StatementNode): LogicalPlan | null {
  const { state } = host, o = node.op;
  switch (o.k) {
    case 'setVariable': state.config.set(o.variable, o.value); return new EmptyRelation(false);
    case 'resetVariable': state.config.reset(o.variable); return new EmptyRelation(false);
    case 'prepare': {
      if (o.fields.length > 0) {
        const n = parameterFields(o.input).size;
        if (n !== o.fields.length) throw planErr(`Prepare specifies ${o.fields.length} data types but query has ${n} parameters`);
      }
      const plan = host.optimize(o.input, { keepNow: true });
      if (state.prepared.has(o.name)) throw execErr(`Prepared statement '${o.name}' already exists`);
      state.prepared.set(o.name, { fields: o.fields, plan });
      return new EmptyRelation(false);
    }
    case 'execute': {
      const p = state.prepared.get(o.name);
      if (p === undefined) throw execErr(`Prepared statement '${o.name}' does not exist`);
      let values = o.parameters.map((e) => {
        const v = host.constant(e);
        if (!(v instanceof LiteralExpr)) throw notImpl(`Unsupported parameter type: ${v}`);
        return v;
      });
      if (p.fields.length > 0) {
        if (values.length !== p.fields.length) throw execErr(`Prepared statement '${o.name}' expects ${p.fields.length} parameters, but ${values.length} provided`);
        values = values.map((v, i) => new LiteralExpr(Scalar.fromVector(castVector(v.value.toVector(1), p.fields[i]!.type), 0), v.metadata));
      }
      return replaceParameters(p.plan, values);
    }
    case 'deallocate':
      if (!state.prepared.delete(o.name)) throw execErr(`Prepared statement '${o.name}' does not exist`);
      return new EmptyRelation(false);
    case 'transactionStart': case 'transactionEnd': return null;
  }
}
