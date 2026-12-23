/* Tests of single optimizer rules by the plan they leave. With DATAFUSION_PYTHON set, the expected plans are compared with the real engine too. */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import type { LogicalPlan } from '../../src/logical/plan.ts';
import { analyze } from '../../src/optimizer/analyzer.ts';
import { createContext } from '../../src/optimizer/context.ts';
import { applyRule } from '../../src/optimizer/rule.ts';
import { analyzerRules, optimizerRules } from '../../src/optimizer/rules.ts';
import { runDdl, runStatement, type StatementHost } from '../../src/session/ddl.ts';
import { SessionState } from '../../src/session/state.ts';
import { DataFusionError } from '../../src/util/errors.ts';
import { oracle, python } from './oracle.ts';

/** The start of a message, which is where the engines agree; longer ones go on with advice. */
const error = (message: string): string => `! ${message.split('\n')[0]}`;
const SAME = '(same)', trim = (s: string): string => s.replace(/[ \t]+$/gm, '').trimEnd();
/** A session after statements that need no files. Tables stay empty. */
export async function sessionWith(setup: readonly string[]): Promise<SessionState> {
  const state = new SessionState();
  const host: StatementHost = { state, optimize: (p) => p, coerce: (p) => p, collect: () => Promise.resolve([[]]), constant: (e) => e, externalTable: () => Promise.reject(new Error('no files here')) };
  for (const s of setup.flatMap((x) => state.parse(x))) {
    const p = await state.plan(s);
    if (p.kind === 'ddl') await runDdl(host, p); else if (p.kind === 'statement') runStatement(host, p);
  }
  return state;
}
/** The plan as a rule leaves it when it first changes something, `(same)` if it never does, or the error that ends planning. */
export async function planAfter(state: SessionState, rule: string, sql: string): Promise<string> {
  let found: string | null = null, before = '';
  const see = (name: string, p: LogicalPlan): void => { const now = trim(p.displayIndent()); if (name === rule && now !== before) found ??= now; before = now; };
  try {
    const ctx = createContext(state), start = await state.plan(state.parse(sql)[0]!);
    see('', start);
    let p = analyze(start, analyzerRules, ctx, see);
    for (let pass = 0; pass < state.config.num('optimizer.max_passes'); pass++) for (const r of optimizerRules) { p = applyRule(p, r, ctx); see(r.name, p); }
  } catch (e) {
    if (!(e instanceof DataFusionError)) throw e;
    let first = e;
    while (first.cause instanceof DataFusionError) first = first.cause;
    return found ?? error(first.message);
  }
  return found ?? SAME;
}
/** The same from the real engine, for each query. */
function theirs(rule: string, setup: readonly string[], queries: readonly string[]): string[] {
  return oracle([...setup, ...queries.map((q) => `EXPLAIN VERBOSE ${q}`)]).slice(setup.length).map((r) => {
    if ('error' in r) return error(r.error);
    const names = r.cols[0]!.map(String), plans = r.cols[1]!.map(String), failed = names.findIndex((n) => n.endsWith('failed'));
    const at = names.findIndex((n, i) => n === `logical_plan after ${rule}` && plans[i] !== 'SAME TEXT AS ABOVE'), plan = plans[at];
    if (plan === undefined) return failed < 0 ? SAME : error(plans[failed]!);
    return /^(Error|\w+ error|This feature)[\w ]*: /.test(plan) ? error(plan) : trim(plan);
  });
}
/**
 * Tests a rule with a list of cases separated by blank lines. The first line of a case is the query; below it, indented, stands the
 * plan the rule leaves when it first changes something, or `(same)`, or `! ` and the first line of an error.
 */
export function testRule(rule: string, setup: readonly string[], cases: string): void {
  test(rule, async () => {
    const state = await sessionWith(setup), list = cases.trim().split(/\n\s*\n/).map((c) => c.split('\n') as [string, ...string[]]);
    const real = python === '' ? null : theirs(rule, setup, list.map(([sql]) => sql));
    for (const [i, [sql, ...lines]] of list.entries()) {
      const want = lines.map((l) => l.replace(/^ {2}/, '')).join('\n');
      if (real !== null) assert.equal(real[i], want, `real engine: ${sql}`);
      assert.equal(await planAfter(state, rule, sql), want, sql);
    }
  });
}
