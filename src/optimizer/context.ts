import { fieldOf, nullableOf, typeOf } from '../logical/types.ts';
import { evaluateConstant } from '../physical/expr-planner.ts';
import type { SessionState } from '../session/state.ts';
import type { OptimizeContext } from './rule.ts';

/** What the rules may use while optimizing one query of a session. */
export function createContext(state: SessionState, foldNow = true): OptimizeContext {
  let n = 0;
  const session = state.functionSession();
  return {
    config: state.config, functions: state.functions, session, foldNow,
    alias: (prefix) => `${prefix}_${++n}`,
    reserveAlias(used) { n = Math.max(n, used); },
    evaluate: (e) => evaluateConstant(e, { session, variable: (names) => state.variable(names) }),
    info: (s) => ({ session, keepNow: !foldNow, typeOf: (e) => typeOf(e, s), nullable: (e) => nullableOf(e, s), field: (e) => fieldOf(e, s) }),
  };
}
