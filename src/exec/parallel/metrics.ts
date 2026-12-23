/* What workers have measured, and the filters that they found, for EXPLAIN ANALYZE. */
import { DynamicFilter, HashLookup, KeyRoute, type PhysicalExpr, mapUp } from '../../physical/expr.ts';
import { Metric } from '../../physical/metrics.ts';
import { type ExecutionPlan, type TaskContext, everyPlan } from '../../physical/plan.ts';
import { JoinTable } from '../join-table.ts';
import { type Known, NO_ROUTE } from './classes.ts';
import { ExchangeExec } from './exchange.ts';
import { pack, unpack } from './ship.ts';

type PackedMetric = Pick<Metric, 'name' | 'kind' | 'options' | 'value' | 'other' | 'full'>;
/** Metrics by the number of the operator in the original plan. */
type PackedMetrics = readonly (readonly [plan: number, metrics: readonly PackedMetric[]])[];
export interface Report { readonly metrics: PackedMetrics; /** What dynamic filters have become, by their place in `filtersOf`. */ readonly filters: readonly (readonly [filter: number, expr: unknown])[] }

const BUILD: ReadonlySet<string> = new Set(['build_input_rows', 'build_input_batches']);
/** Whether what a join read as its left input was a copy, which another thread counts. */
const readsCopy = (p: ExecutionPlan, ctx: TaskContext): boolean => p.children[0] instanceof ExchangeExec && p.children[0].route === 'copy' && !(ctx.peers?.partitionsOf(p) ?? [0]).includes(0);
function packMetrics(origins: ReadonlyMap<ExecutionPlan, number>, ctx: TaskContext): PackedMetrics {
  return [...origins].flatMap(([p, i]) => {
    const every = ctx.recordedFor(p)?.all ?? [], all = every.some((m) => BUILD.has(m.name)) && readsCopy(p, ctx) ? every.filter((m) => !BUILD.has(m.name)) : every;
    return all.length === 0 ? [] : [[i, all.map(({ name, kind, options, value, other, full }) => ({ name, kind, options, value, other, full }))] as const];
  });
}
/** Adds them to those of the session's own thread. */
function addMetrics(packed: PackedMetrics, plans: readonly ExecutionPlan[], ctx: TaskContext): void {
  for (const [i, metrics] of packed) {
    const { all } = ctx.metrics(plans[i]!);
    for (const { name, kind, options, value, other, full } of metrics) { const m = new Metric(name, kind, options); m.value = value; m.other = other; m.full = full; all.push(m); }
  }
}
/** Gives the operators of the original plan what those that ran here in their place have measured. */
export function moveMetrics(origins: ReadonlyMap<ExecutionPlan, ExecutionPlan>, ctx: TaskContext): void {
  for (const [p, from] of origins) if (p !== from) ctx.metrics(from).all.push(...ctx.recordedFor(p)?.all ?? []);
}
/** The dynamic filters of a plan, each once. */
export function filtersOf(p: ExecutionPlan): readonly DynamicFilter[] {
  const out: DynamicFilter[] = [];
  for (const x of everyPlan(p)) for (const f of x.dynamicFilters()) if (!out.some((o) => o.sharesStateWith(f))) out.push(f);
  return out;
}
/** A filter that only shows what it does. The keys that it looks for can be many. */
const shown = (e: PhysicalExpr): PhysicalExpr => mapUp(e, (x) => (x.kind === 'hashLookup' ? new HashLookup(x.keys, new JoinTable([], 0, false), x.bitmap) : x.kind === 'keyRoute' ? new KeyRoute(x.keys, NO_ROUTE, x.text) : x));
export function report(origins: ReadonlyMap<ExecutionPlan, number>, filters: readonly DynamicFilter[], known: Known, ctx: TaskContext): Report {
  return { metrics: packMetrics(origins, ctx), filters: filters.flatMap((f, i) => (f.generation === 1 ? [] : [[i, pack(shown(f.current), known)] as const])) };
}
export function addReport(r: Report, plans: readonly ExecutionPlan[], filters: readonly DynamicFilter[], known: Known, ctx: TaskContext): void {
  addMetrics(r.metrics, plans, ctx);
  for (const [i, e] of r.filters) filters[i]!.update(unpack(e, known) as PhysicalExpr);
}
