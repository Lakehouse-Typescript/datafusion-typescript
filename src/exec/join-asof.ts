// Ported from Apache DataFusion's physical-plan/joins/asof_join.rs (Apache-2.0).
/* Joining each row to the nearest one in time, or by any other value with an order. */
import type { RecordBatch } from '../arrow/batch.ts';
import { type Schema, isFloat, typeEquals, typeToString } from '../arrow/datatype.ts';
import { canHash } from '../logical/builder.ts';
import { planErr } from '../util/errors.ts';
import { type Ordering, type OrderingRequirements, hardRequirement, ordering } from '../physical/equivalence.ts';
import { type PhysicalExpr, PhysicalSortKey, columnsOf, isVolatile } from '../physical/expr.ts';
import { type InputDistributions, projectPartitioning } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, PlanProperties, type TaskContext } from '../physical/plan.ts';
import { ProjectionMapping } from '../physical/projection.ts';
import { type Statistics, type StatisticsOf, UNKNOWN_COLUMN } from '../physical/statistics.ts';
import { type ColumnIndex, type JoinOn, type JoinShape, checkProjection, chosen, joinShape, onTree, projectionList } from './join-utils.ts';
import { type ProjectionExec, embedProjection } from './project.ts';
import { runAsOfJoin } from './join-asof-run.ts';

/** `left op right` must hold; among the rows on the right for which it does, the one nearest to the left value is taken. */
export interface AsOfMatchExpr { readonly left: PhysicalExpr; readonly op: string; readonly right: PhysicalExpr }
export class AsOfJoinExec extends ExecutionPlan {
  readonly name = 'AsOfJoinExec';
  readonly left: ExecutionPlan;
  readonly right: ExecutionPlan;
  readonly on: JoinOn;
  readonly match: AsOfMatchExpr;
  readonly projection: readonly number[] | null;
  /** The output without the projection. */
  readonly shape: JoinShape;
  private readonly sorts: readonly [Ordering, Ordering];
  constructor(left: ExecutionPlan, right: ExecutionPlan, on: JoinOn, match: AsOfMatchExpr, projection: readonly number[] | null = null) {
    super();
    validate(left, right, on, match);
    this.left = left; this.right = right; this.on = on; this.match = match; this.projection = projection;
    this.shape = joinShape(left.schema, right.schema, 'Left');
    checkProjection(this.shape.schema, projection);
    const by = (keys: readonly PhysicalExpr[], last: PhysicalExpr): Ordering => ordering([...keys.map((e) => new PhysicalSortKey(e, false, true)), new PhysicalSortKey(last, match.op.startsWith('<'), true)])!;
    this.sorts = [by(on.map((p) => p[0]), match.left), by(on.map((p) => p[1]), match.right)];
  }
  get children(): readonly ExecutionPlan[] { return [this.left, this.right]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new AsOfJoinExec(c[0]!, c[1]!, this.on, this.match, this.projection); }
  /** The output columns, after the projection. */
  get columns(): readonly ColumnIndex[] { return chosen(this.shape.columns, this.projection); }
  protected computeProperties(): PlanProperties {
    const { left: { schema, equivalence, partitioning }, shape, projection } = this, m = ProjectionMapping.ofIndices(schema.fields.map((_, i) => i), schema);
    const eq = equivalence.project(m, shape.schema), p = projectPartitioning(partitioning, m, equivalence);
    if (projection === null) return new PlanProperties(eq, p);
    const chosenColumns = ProjectionMapping.ofIndices(projection, shape.schema);
    return new PlanProperties(eq.project(chosenColumns, shape.schema.project(projection)), projectPartitioning(p, chosenColumns, eq));
  }
  display(format: DisplayFormat): string {
    const { left, op, right } = this.match, on = onTree(this.on), match = `${left.sql()} ${op} ${right.sql()}`;
    return format === 'tree' ? `on=${on}\nmatch=${match}\n` : `AsOfJoinExec: on=[${on}], match=[${match}]${projectionList(this.shape.schema, this.projection)}`;
  }
  override inputDistribution(): InputDistributions { return { each: ['unspecified', 'single'] }; }
  override inputOrdering(): readonly OrderingRequirements[] { return this.sorts.map(hardRequirement); }
  override maintainsOrder(): readonly boolean[] { return [true, false]; }
  override expressions(): readonly PhysicalExpr[] { return [...this.on.flat(), this.match.left, this.match.right]; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics {
    const l = of(this.left, partition);
    return { rows: l.rows, bytes: null, columns: this.columns.map((c) => (c.side === 'left' ? l.columns[c.index]! : UNKNOWN_COLUMN)) };
  }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null {
    return this.projection !== null ? null : embedProjection(p, this.schema.fields.length, (projection) => new AsOfJoinExec(this.left, this.right, this.on, this.match, projection));
  }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { return runAsOfJoin(this, partition, ctx); }
}
function validate(left: ExecutionPlan, right: ExecutionPlan, on: JoinOn, m: AsOfMatchExpr): void {
  const fail = (s: string): Error => planErr(`AsOfJoinExec ${s}`);
  if (m.op !== '<' && m.op !== '<=' && m.op !== '>' && m.op !== '>=') throw fail(`requires <, <=, >, or >=, found ${m.op}`);
  if (left.isUnbounded || right.isUnbounded) throw fail('requires bounded inputs');
  if (isVolatile(m.left) || isVolatile(m.right)) throw fail('match expression must be deterministic');
  if (on.some(([l, r]) => isVolatile(l) || isVolatile(r))) throw fail('equality expressions must be deterministic');
  const refers = (e: PhysicalExpr, s: Schema, name: string): void => {
    const cs = columnsOf(e), wrong = cs.find((c) => s.fields[c.index]?.name !== c.name);
    if (cs.length === 0) throw fail(`${name} expression must reference its input`);
    if (wrong !== undefined) throw fail(`${name} expression references column ${wrong} outside its input`);
  };
  refers(m.left, left.schema, 'left match');
  refers(m.right, right.schema, 'right match');
  for (const [l, r] of on) {
    refers(l, left.schema, 'left equality');
    refers(r, right.schema, 'right equality');
    const a = l.typeOf(left.schema), b = r.typeOf(right.schema);
    if (!typeEquals(a, b)) throw fail(`equality expression types differ: ${typeToString(a)} and ${typeToString(b)}`);
    if (!canHash(a)) throw fail(`equality expressions have unsupported hash type ${typeToString(a)}`);
    if (isFloat(a)) throw fail(`equality expressions do not support floating-point type ${typeToString(a)}`);
  }
  const a = m.left.typeOf(left.schema), b = m.right.typeOf(right.schema);
  if (!typeEquals(a, b)) throw fail(`match expression types differ: ${typeToString(a)} and ${typeToString(b)}`);
}
