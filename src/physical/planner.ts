// Ported from Apache DataFusion's core/physical_planner.rs (Apache-2.0).
/* Turns an optimized logical plan into operators. */
import { RecordBatch } from '../arrow/batch.ts';
import { Schema, typeEquals, typeToString } from '../arrow/datatype.ts';
import { scalarEq } from '../arrow/scalar.ts';
import { Scalar, Vector } from '../arrow/vector.ts';
import { planShow } from '../catalog/information-schema.ts';
import { planCopy } from '../datasource/copy.ts';
import { AsyncFuncExec, extractAsync } from '../exec/async.ts';
import { EmptyExec, PlaceholderRowExec } from '../exec/basic.ts';
import { MaterializedCteExec, MaterializedCteScanExec, ScalarSubqueryExec } from '../exec/cte.ts';
import { AnalyzeExec, ExplainExec, type PlanStage } from '../exec/explain.ts';
import { FilterExec } from '../exec/filter.ts';
import { GlobalLimitExec, LocalLimitExec } from '../exec/limit.ts';
import { RepartitionExec } from '../exec/partition.ts';
import { ProjectionExec } from '../exec/project.ts';
import { RecursiveQueryExec } from '../exec/recursive.ts';
import { SortExec } from '../exec/sort.ts';
import { DataSourceExec, MemorySource } from '../exec/source.ts';
import { UnionExec } from '../exec/union.ts';
import { UnnestExec } from '../exec/unnest.ts';
import { tryCastLiteral } from '../logical/cast-preimage.ts';
import { type Expr, type ScalarSubqueryExpr, type SubqueryPlan, walk } from '../logical/expr.ts';
import { type Analyze, type Explain, type LogicalPlan, MaterializedCte, MaterializedCteScan, type Partitioning as LogicalPartitioning, type Projection, type Values, mapInputs, mapPlanExprs, mapSubqueries, planSome } from '../logical/plan.ts';
import { metricCategories } from '../logical/explain-options.ts';
import { graphvizPlan, pgJsonPlan } from '../logical/plan-text.ts';
import type { SessionState } from '../session/state.ts';
import { sizeGrown } from '../arrow/size.ts';
import { DataFusionError, arrowErr, internalErr, notImpl, planErr } from '../util/errors.ts';
import { indentText, treeText } from './display.ts';
import { ordering } from './equivalence.ts';
import { type ExprContext, planExpr, planExprs, planSortKey } from './expr-planner.ts';
import { SubqueryResults } from './expr.ts';
import { type PhysicalObserver, optimizePhysical } from './optimizer.ts';
import { HashPartitioning, type Partitioning, RangePartitioning, RoundRobin } from './partitioning.ts';
import { physicalName, planGroupBy } from './plan-aggregate.ts';
import { planDml, stripQualifiers } from './plan-dml.ts';
import { planAsOfJoin, planJoin } from './plan-join.ts';
import { planWindow } from './plan-window.ts';
import type { ExecutionPlan } from './plan.ts';
import type { ProjectionExpr } from './projection.ts';
import type { PhysicalContext } from './rules/rule.ts';
import { statisticsWith } from './statistics.ts';

/** What the optimizer left of an EXPLAIN: the stages it went through, and whether it got to the end. */
export interface ExplainedStages { readonly stages: readonly PlanStage[]; readonly failed: boolean }
let ctes = 0;
/** Gives every materialized CTE an id of its own. A view that is read twice brings the same ids twice. */
function renumberCtes(p: LogicalPlan): LogicalPlan {
  if (!planSome(p, (x) => x.kind === 'materializedCte')) return p;
  const go = (x: LogicalPlan, ids: ReadonlyMap<number, number>): LogicalPlan => {
    if (x.kind === 'materializedCteScan') { const id = ids.get(x.id); return id === undefined ? x : new MaterializedCteScan(id, x.name, x.schema); }
    if (x.kind === 'materializedCte') { const id = --ctes; return new MaterializedCte(id, x.name, go(x.cte, ids), go(x.body, new Map(ids).set(x.id, id))); }
    return mapPlanExprs(mapInputs(x, (i) => go(i, ids)), (e) => mapSubqueries(e, (q) => q.withPlan(go(q.plan, ids))));
  };
  return go(p, new Map());
}
/** Scalar subqueries that do not depend on the row, so that they can run first. */
function freeSubqueries(p: LogicalPlan): SubqueryPlan[] {
  const found: SubqueryPlan[] = [], visit = (x: LogicalPlan): void => {
    for (const e of x.expressions()) walk(e, (y: Expr) => { if (y.kind === 'scalarSubquery' && (y as ScalarSubqueryExpr).subquery.outerRefs.length === 0) found.push((y as ScalarSubqueryExpr).subquery); });
    x.inputs().forEach(visit);
  };
  visit(p);
  return found;
}
const slotKey = (q: SubqueryPlan): string => q.plan.fingerprint();
const NO_ROWS = new RecordBatch(new Schema([]), [], 1);

export class PhysicalPlanner {
  private readonly state: SessionState;
  private readonly base: ExprContext;
  constructor(state: SessionState) { this.state = state; this.base = { session: state.functionSession(), variable: (n) => state.variable(n) }; }
  private get rules(): PhysicalContext { return { config: this.state.config, statistics: statisticsWith(this.state.statistics) }; }

  /** The plan to run. `explained` belongs to an EXPLAIN at the root. */
  async create(p: LogicalPlan, explained: ExplainedStages | null = null): Promise<ExecutionPlan> {
    if (p.kind === 'explain') return this.explain(p, explained ?? { stages: [], failed: false });
    if (p.kind === 'analyze') return this.analyze(p);
    return this.optimize(await this.initial(p));
  }
  optimize(p: ExecutionPlan, observe?: PhysicalObserver): ExecutionPlan { return optimizePhysical(p, this.rules, observe, this.state.physicalRules ?? undefined); }
  /** The plan before optimization. */
  initial(p: LogicalPlan): Promise<ExecutionPlan> { return this.withSubqueries(renumberCtes(p)); }

  private async withSubqueries(p: LogicalPlan): Promise<ExecutionPlan> {
    const slots = new Map<string, number>(), plans: ExecutionPlan[] = [];
    if (this.state.config.bool('optimizer.enable_physical_uncorrelated_scalar_subquery')) {
      for (const q of freeSubqueries(p)) {
        const k = slotKey(q);
        if (slots.has(k)) continue;
        const plan = await this.withSubqueries(q.plan);
        slots.set(k, plans.length);
        plans.push(plan);
      }
    }
    if (plans.length === 0) return this.plan(p, this.base);
    const results = new SubqueryResults();
    return new ScalarSubqueryExec(await this.plan(p, { ...this.base, subqueries: { slot: (q) => slots.get(slotKey(q)) ?? null, results } }), plans, results);
  }
  private async plan(p: LogicalPlan, ctx: ExprContext): Promise<ExecutionPlan> {
    const { config } = this.state, input = (i = 0): Promise<ExecutionPlan> => this.plan(p.inputs()[i]!, ctx);
    switch (p.kind) {
      case 'tableScan': return p.source.scan(this.state, { projection: p.projection, filters: p.filters.map(stripQualifiers), limit: p.fetch, ...(p.skip === null ? {} : { skip: p.skip }) });
      case 'values': return valuesPlan(p, ctx);
      case 'empty': return new (p.oneRow ? PlaceholderRowExec : EmptyExec)(p.schema.toArrow());
      case 'show': return planShow(p.what, this.state);
      case 'copy': return planCopy(p, await input(), this.state);
      case 'dml': return planDml(p, this.state, input);
      case 'projection': return projectionPlan(p, await input(), ctx);
      case 'filter': {
        const below = await input(), selectivity = config.num('optimizer.default_filter_selectivity'), e = planExpr(p.predicate, p.input.schema, ctx), later = extractAsync([e], below);
        return later === null ? new FilterExec(e, below, { selectivity }) : new FilterExec(later.exprs[0]!, new AsyncFuncExec(later.calls, below), { selectivity, projection: below.schema.fields.map((_, i) => i) });
      }
      case 'aggregate': return planGroupBy(p, await input(), config, ctx);
      case 'window': return planWindow(p, await input(), config, ctx);
      case 'sort': {
        const below = await input(), keys = ordering(p.keys.map((k) => planSortKey(k, p.input.schema, ctx)));
        if (keys === null) throw internalErr('SortExec requires at least one sort expression');
        return new SortExec(keys, below, { fetch: p.fetch });
      }
      case 'repartition': return new RepartitionExec(await input(), partitioningOf(p.scheme, p.input, ctx));
      case 'limit': {
        const below = await input(), skip = p.skipCount(), fetch = p.fetchCount();
        if (skip === undefined) throw notImpl(`Unsupported OFFSET expression: ${p.skip}`);
        if (fetch === undefined) throw notImpl(`Unsupported LIMIT expression: ${p.fetch}`);
        return new GlobalLimitExec(below.partitioning.count === 1 || fetch === null ? below : new LocalLimitExec(below, fetch + skip), skip, fetch);
      }
      case 'subqueryAlias': return input();
      case 'union': return UnionExec.of(await this.all(p.inputs(), ctx));
      case 'join': { const [l, r] = await this.all(p.inputs(), ctx); return planJoin(p, l!, r!, config, ctx); }
      case 'asofJoin': { const [l, r] = await this.all(p.inputs(), ctx); return planAsOfJoin(p, l!, r!, ctx); }
      case 'unnest': return new UnnestExec(await input(), { lists: p.lists, structs: p.structs, nulls: p.options.nulls }, p.schema.toArrow());
      case 'recursive': { const [start, step] = await this.all(p.inputs(), ctx); return new RecursiveQueryExec(p.name, p.schema.toArrow(), start!, step!, p.distinct); }
      case 'materializedCte': {
        const [cte, body] = await this.all(p.inputs(), ctx);
        if (!planSome(p.body, (x) => x.kind === 'materializedCteScan' && x.id === p.id)) return body!;
        if (cte!.properties.boundedness !== 'bounded') throw planErr(`MATERIALIZED CTE ${p.name} reads an unbounded source, which cannot be materialized`);
        return new MaterializedCteExec(p.id, p.name, cte!, body!);
      }
      case 'materializedCteScan': return new MaterializedCteScanExec(p.id, p.name, p.schema.toArrow(), config.num('execution.target_partitions'));
      // Its outer references are refused first.
      case 'subquery': await input(); throw notImpl('Physical plan does not support undecorrelated Subquery');
      case 'statement': throw notImpl(`Unsupported logical plan: Statement(${STATEMENTS[p.op.k]})`);
      case 'ddl': throw notImpl(`Unsupported logical plan: ${DDL[p.op.k] ?? p.op.k[0]!.toUpperCase() + p.op.k.slice(1)}`);
      case 'explain': throw internalErr('Unsupported logical plan: Explain must be root of the plan');
      case 'analyze': throw internalErr('Unsupported logical plan: Analyze must be root of the plan');
      case 'distinct': case 'distinctOn': throw internalErr('Unsupported logical plan: Distinct should be replaced to Aggregate');
    }
  }
  private async all(ps: readonly LogicalPlan[], ctx: ExprContext): Promise<ExecutionPlan[]> { const out: ExecutionPlan[] = []; for (const p of ps) out.push(await this.plan(p, ctx)); return out; }

  private async explain(e: Explain, { stages: before, failed }: ExplainedStages): Promise<ExecutionPlan> {
    const { config } = this.state, { statistics: of } = this.rules, schema = e.schema.toArrow(), stages: PlanStage[] = [], done = (verbose = e.verbose): ExecutionPlan => new ExplainExec(schema, stages, verbose);
    if (failed) { stages.push(...before); return done(true); }
    const add = (name: string, text: string): void => { stages.push({ name, text }); };
    if (e.format === 'tree') { add('physical_plan', treeText(this.optimize(await this.initial(e.plan)), config.num('explain.tree_maximum_render_width'))); return done(); }
    if (e.format === 'pgjson' || e.format === 'graphviz') { add('logical_plan', (e.format === 'pgjson' ? pgJsonPlan : graphvizPlan)(e.plan)); return done(); }
    if (!config.bool('explain.physical_plan_only')) { stages.push(...before); add('logical_plan', e.plan.toString()); }
    if (config.bool('explain.logical_plan_only')) return done();
    const statistics = e.statistics ?? config.bool('explain.show_statistics'), withSchema = config.bool('explain.show_schema');
    const show = (name: string, p: ExecutionPlan, extra: boolean): void => {
      add(name, indentText(p, { verbose: e.verbose, statistics: statistics ? of : false, schema: withSchema }));
      if (!extra || !e.verbose) return;
      if (!statistics) add(`${name}_with_stats`, indentText(p, { verbose: true, statistics: of }));
      if (!withSchema) add(`${name}_with_schema`, indentText(p, { verbose: true, schema: true }));
    };
    let first: ExecutionPlan;
    try { first = await this.initial(e.plan); } catch (x) { if (!(x instanceof DataFusionError)) throw x; add('physical_plan_error', x.message); return done(); }
    show('initial_physical_plan', first, true);
    try { show('physical_plan', this.optimize(first, (rule, p) => show(`physical_plan after ${rule}`, p, false)), true); } catch (x) {
      if (!(x instanceof DataFusionError) || x.wrapped === null) throw x;
      add(`physical_plan after ${x.wrapped.by}`, x.wrapped.error.message);
    }
    return done();
  }
  private async analyze(a: Analyze): Promise<ExecutionPlan> {
    const { config } = this.state, input = await this.create(a.input), categories = a.categories === null ? metricCategories(config.get('explain.analyze_categories')!) : a.categories;
    return new AnalyzeExec(input, a.schema.toArrow(), {
      verbose: a.verbose, format: a.format, statistics: config.bool('explain.show_statistics') && this.rules.statistics,
      levels: (a.level ?? config.get('explain.analyze_level')) === 'dev' ? ['summary', 'dev'] : ['summary'], categories,
    });
  }
}
const STATEMENTS = { transactionStart: 'TransactionStart', transactionEnd: 'TransactionEnd', setVariable: 'SetVariable', resetVariable: 'ResetVariable', prepare: 'Prepare', execute: 'Execute', deallocate: 'Deallocate' } as const;
const DDL: Readonly<Record<string, string>> = { createSchema: 'CreateCatalogSchema', dropSchema: 'DropCatalogSchema' };

/** VALUES: every row is known now. */
function valuesPlan(p: Values, ctx: ExprContext): ExecutionPlan {
  const { schema, rows } = p, s = schema.toArrow();
  if (rows.length === 0) throw planErr('Values list cannot be empty');
  const cells = rows.map((r) => planExprs(r, schema, ctx).map((e) => {
    const v = e.evaluate(NO_ROWS);
    if (v instanceof Scalar) return v;
    if (v.length !== 1) throw planErr('Cannot have array values in a values list');
    return Scalar.fromVector(v, 0);
  }));
  const columns = s.fields.map((f, i) => {
    const vs = cells.map((r) => r[i]!), odd = vs.find((v) => !typeEquals(v.type, f.type));
    if (odd !== undefined) throw internalErr(`Column ${f.name} has type ${typeToString(odd.type)} in one row and ${typeToString(f.type)} in others`);
    if (!f.nullable && vs.some((v) => v.isNull)) throw arrowErr(`Invalid argument error: Column '${f.name}' is declared as non-nullable but contains null values`);
    const v = Vector.from(f.type, vs.map((x) => x.value));
    sizeGrown(v);
    return v;
  });
  return new DataSourceExec(new MemorySource([[new RecordBatch(s, columns, rows.length)]], s));
}
function projectionPlan(p: Projection, input: ExecutionPlan, ctx: ExprContext): ExecutionPlan {
  const s = p.input.schema, name = (e: Expr): string => (e.kind === 'column' && s.has(e.relation, e.name) ? input.schema.fields[s.indexOf(e.relation, e.name)]!.name : physicalName(e));
  const exprs: ProjectionExpr[] = p.exprs.map((e) => ({ expr: planExpr(e, s, ctx), name: name(e) })), later = extractAsync(exprs.map((e) => e.expr), input);
  return later === null ? new ProjectionExec(exprs, input, p.schema.toArrow()) : new ProjectionExec(exprs.map((e, i) => ({ expr: later.exprs[i]!, name: e.name })), new AsyncFuncExec(later.calls, input), p.schema.toArrow());
}
function partitioningOf(p: LogicalPartitioning, { schema }: LogicalPlan, ctx: ExprContext): Partitioning {
  switch (p.k) {
    case 'roundRobin': return new RoundRobin(p.n);
    case 'hash': return new HashPartitioning(planExprs(p.exprs, schema, ctx), p.n);
    case 'distributeBy': throw notImpl('Physical plan does not support DistributeBy partitioning');
    case 'range': {
      const o = ordering(p.keys.map((k) => planSortKey(k, schema, ctx)));
      if (o === null) throw planErr('Range partitioning requires non-empty ordering');
      const types = o.map((k) => k.expr.typeOf(schema.toArrow()));
      return RangePartitioning.of(o, p.points.map((point, i) => point.slice(0, o.length).map((v, j) => {
        const t = types[j]!, to = typeEquals(v.type, t) ? v : tryCastLiteral(v, t), back = to === v ? v : to && tryCastLiteral(to, v.type);
        if (to === null || back === null || !scalarEq(back, v)) throw planErr(`Range output partitioning split point ${i} value ${j} with type ${typeToString(v.type)} cannot be represented exactly as ordering expression type ${typeToString(t)}`);
        return to;
      })));
    }
  }
}
