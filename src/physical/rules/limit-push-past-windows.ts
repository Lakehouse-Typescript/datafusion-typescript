// Ported from Apache DataFusion's physical-optimizer/limit_pushdown_past_window.rs (Apache-2.0).
/* Limits the sort below a window when a limit above it needs only the first rows. */
import { SortPreservingMergeExec } from '../../exec/merge.ts';
import { SortExec } from '../../exec/sort.ts';
import { type ExecutionPlan, transformDown } from '../plan.ts';
import { inputRows, minFetch } from './row-bound.ts';
import type { PhysicalRule } from './rule.ts';

const TOO_MANY = 2 ** 64;
/** Goes down the plan and remembers how many rows the operators above need. */
class Descent {
  private limit: number | null = null;
  /** Rows after the limit that windows on the way look at. */
  private lookahead = 0;
  private belowWindow = false;
  private restart(limit: number | null = null): void { this.limit = limit; this.lookahead = 0; this.belowWindow = false; }
  /** The operator, with a limit if it is a sort that needs one. */
  visit(p: ExecutionPlan): ExecutionPlan {
    const b = p.limitBehavior, merges = p instanceof SortPreservingMergeExec;
    if (p.children.length > 1) this.restart();
    else if (typeof b === 'object' && 'limit' in b) this.restart(inputRows(b.limit));
    else if (merges && !this.belowWindow) this.restart(p.fetch);
    else if (typeof b === 'object' && 'window' in b) {
      if (b.window === null) { this.restart(); return p; }
      this.belowWindow = true;
      const { minRows, frameEnd, relative } = b.window;
      if (minRows !== null && this.limit !== null) this.limit = Math.max(this.limit, minRows);
      this.lookahead += frameEnd + relative;
    } else if (this.belowWindow && (merges || p instanceof SortExec)) {
      const rows = this.limit === null ? null : this.limit + this.lookahead, fetch = rows === null || rows >= TOO_MANY ? null : minFetch(rows, p.fetch);
      this.restart(merges ? fetch ?? p.fetch : null);
      return fetch === null ? p : p.withFetch(fetch)!;
    } else if (b === 'stops' || (b === 'merge' && p.fetch !== null)) this.restart();
    return p;
  }
}
export const limitPushPastWindows: PhysicalRule = {
  name: 'LimitPushPastWindows',
  optimize(plan, { config }) {
    const d = new Descent();
    return config.bool('optimizer.enable_window_limits') ? transformDown(plan, (p) => d.visit(p)) : plan;
  },
};
