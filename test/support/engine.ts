/* Runs SQL the way a user would, for tests. */
import { formatBatches } from '../../src/arrow/batch.ts';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { Config } from '../../src/session/config.ts';
import { Engine } from '../../src/session/engine.ts';
import { SessionState } from '../../src/session/state.ts';
import type { ExecutionPlan } from '../../src/physical/plan.ts';
import { indentText } from '../../src/physical/display.ts';

export class TestSession {
  readonly engine: Engine;
  /** Settings without their `datafusion.` prefix. */
  constructor(settings: Readonly<Record<string, string | number | boolean>> = {}) {
    const config = new Config();
    for (const [k, v] of Object.entries(settings)) config.set(`datafusion.${k}`, String(v));
    this.engine = new Engine(new SessionState(config));
  }
  get state(): SessionState { return this.engine.state; }
  /** The operators a query runs as. */
  async plan(sql: string): Promise<ExecutionPlan> { return this.engine.physical(await this.engine.sql(sql)); }
  async batches(sql: string): Promise<RecordBatch[]> { const out: RecordBatch[] = []; for await (const b of this.engine.stream(await this.plan(sql))) out.push(b); return out; }
  /** Values of the result, row by row. */
  async rows(sql: string): Promise<unknown[][]> { return (await this.batches(sql)).flatMap((b) => Array.from({ length: b.numRows }, (_, i) => b.columns.map((c) => c.get(i)))); }
  /** The result as a table drawn with lines. */
  async table(sql: string): Promise<string> { const p = await this.plan(sql), out: RecordBatch[] = []; for await (const b of this.engine.stream(p)) out.push(b); return formatBatches(out, p.schema); }
  /** The physical plan as EXPLAIN shows it. */
  async explain(sql: string): Promise<string> { return indentText(await this.plan(sql)).trimEnd(); }
}
