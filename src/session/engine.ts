/* Runs statements and queries for a session. */
import { RecordBatch } from '../arrow/batch.ts';
import type { TableProvider } from '../catalog/provider.ts';
import { createExternalTable } from '../datasource/external.ts';
import { mergePartitions } from '../exec/batches.ts';
import type { PlanStage } from '../exec/explain.ts';
import { distribute } from '../exec/parallel/distribute.ts';
import type { Expr } from '../logical/expr.ts';
import { type Bindings, replaceParameters } from '../logical/params.ts';
import { type CreateExternalTable, EmptyRelation, Explain, type LogicalPlan } from '../logical/plan.ts';
import { DFSchema } from '../logical/schema.ts';
import { createContext } from '../optimizer/context.ts';
import { analyzePlan, coerceTypes, optimizePlan } from '../optimizer/index.ts';
import { simplifyExpr } from '../optimizer/simplify/index.ts';
import { type ExecutionPlan, TaskContext } from '../physical/plan.ts';
import { type ExplainedStages, PhysicalPlanner } from '../physical/planner.ts';
import type { Statement } from '../sql/ast.ts';
import { DataFusionError, notImpl, planErr, tooDeep } from '../util/errors.ts';
import { type StatementHost, runDdl, runStatement } from './ddl.ts';
import type { SessionState } from './state.ts';

export interface RunOptions { readonly signal?: AbortSignal | null }
/** Takes a statement through its stages: text, logical plan, optimized plan, operators, rows. `SessionContext` is built on it. */
export class Engine implements StatementHost {
  readonly state: SessionState;
  constructor(state: SessionState) { this.state = state; }

  parseOne(sql: string): Statement {
    const all = this.state.parse(sql);
    if (all.length > 1) throw notImpl('The context currently only supports a single SQL statement');
    if (all.length === 0) throw planErr('No SQL statements were provided in the query string');
    return all[0]!;
  }
  /** Runs what a statement does to the session, if anything. The plan it returns gives the rows of the result. */
  async begin(p: LogicalPlan): Promise<LogicalPlan> {
    if (p.kind === 'ddl') return (await runDdl(this, p)) ? new EmptyRelation(false) : p;
    return p.kind === 'statement' ? runStatement(this, p) ?? p : p;
  }
  /** Plans a statement with the values for its parameters, and runs `begin` for it. */
  async sql(statement: string | Statement, parameters: Bindings | null = null): Promise<LogicalPlan> {
    try {
      const p = await this.state.plan(typeof statement === 'string' ? this.parseOne(statement) : statement, parameters);
      if (parameters === null) return await this.begin(p);
      const q = replaceParameters(p, parameters);
      parameters.checkUsed();
      return await this.begin(q);
    } catch (e) { throw tooDeep(e); }
  }

  optimize(p: LogicalPlan, options: { readonly keepNow?: boolean } = {}): LogicalPlan {
    try { return p.kind === 'explain' ? this.explained(p).plan : optimizePlan(p, this.state, options); } catch (e) { throw tooDeep(e); }
  }
  coerce(p: LogicalPlan): LogicalPlan { return coerceTypes(p, this.state); }
  constant(e: Expr): Expr { return simplifyExpr(e, DFSchema.empty(), createContext(this.state)); }
  externalTable(op: CreateExternalTable): Promise<TableProvider> { return createExternalTable(op, this.state); }

  /** Optimizes the plan of an EXPLAIN and takes notes: of every step if they are wanted, or if one fails. */
  private explained(e: Explain, every = e.verbose && e.format === 'indent'): { readonly plan: Explain; readonly notes: ExplainedStages } {
    const stages: PlanStage[] = [{ name: 'initial_logical_plan', text: e.plan.toString() }];
    const add = (name: string, p: LogicalPlan): void => { stages.push({ name, text: p.toString() }); };
    const observe = every ? (_: unknown, rule: string, p: LogicalPlan): void => add(`logical_plan after ${rule}`, p) : undefined;
    let plan = e.plan;
    try {
      const analyzed = analyzePlan(plan, this.state, observe && { observe });
      add('analyzed_logical_plan', analyzed);
      plan = optimizePlan(analyzed, this.state, { analyzed: true, ...(observe && { observe }) });
    } catch (x) {
      if (!(x instanceof DataFusionError) || x.wrapped === null) throw x;
      if (!every) return this.explained(e, true);
      stages.push({ name: `logical_plan after ${x.wrapped.by}`, text: x.wrapped.error.message });
      return { plan: e, notes: { stages, failed: true } };
    }
    return { plan: new Explain(plan, e.verbose, e.format, e.statistics), notes: { stages, failed: false } };
  }
  /** The operators that a plan runs as. */
  async physical(p: LogicalPlan): Promise<ExecutionPlan> {
    const planner = new PhysicalPlanner(this.state);
    try {
      if (p.kind !== 'explain') return await planner.create(optimizePlan(p, this.state));
      const { plan, notes } = this.explained(p);
      return await planner.create(plan, notes);
    } catch (e) { throw tooDeep(e); }
  }

  private context({ signal = null }: RunOptions): TaskContext { return new TaskContext(this.state, this.state.functionSession(), { signal }); }
  /** Rows of a plan as they are produced. Leaving the loop stops the query. */
  async *stream(p: ExecutionPlan, options: RunOptions = {}): AsyncGenerator<RecordBatch, void, undefined> {
    const ctx = this.context(options), { signal } = ctx, rows = mergePartitions(distribute(p, ctx), ctx);
    // A query that is aborted closes its files at once, even if nobody asks for another batch.
    const stop = (): void => { rows.return().catch(() => {}).finally(() => { ctx.end(); }); };
    signal?.addEventListener('abort', stop, { once: true });
    try {
      yield* rows;
      // The rows end early, which must not look like the end of the result.
      signal?.throwIfAborted();
    } catch (e) { throw tooDeep(e); } finally { signal?.removeEventListener('abort', stop); ctx.end(); }
  }
  /** All batches, by partition. Those without rows count too: they show when a table is made from the result. */
  async partitions(p: ExecutionPlan, options: RunOptions = {}): Promise<RecordBatch[][]> {
    const ctx = this.context(options);
    try {
      const here = distribute(p, ctx, true);
      return await Promise.all(Array.from({ length: p.partitioning.count }, async (_, i) => { const out: RecordBatch[] = []; for await (const b of here.execute(i, ctx)) out.push(b); return out; }));
    } catch (e) { throw tooDeep(e); } finally { ctx.end(); }
  }
  async collect(p: LogicalPlan): Promise<RecordBatch[][]> { return this.partitions(await this.physical(p)); }
}
