import type { Field } from '../arrow/datatype.ts';
import type { TableProvider } from '../catalog/provider.ts';
import type { AggregateFunction, HigherOrderFunction, ScalarFunction, SyntaxFunctions, WindowFunction } from '../functions/types.ts';
import type { Expr } from '../logical/expr.ts';
import type { LogicalPlan } from '../logical/plan.ts';
import { DFSchema, type TableRef } from '../logical/schema.ts';
import type { Ident, WindowSpec } from './ast.ts';

/** Everything the SQL planner needs to know about a session. */
export interface PlanSource {
  /** Finds a table, or throws an error that says it is missing. */
  table(name: TableRef): TableProvider;
  tableFunction(name: string, args: readonly Expr[]): TableProvider;
  scalar(name: string): ScalarFunction | undefined;
  higherOrder(name: string): HigherOrderFunction | undefined;
  aggregate(name: string): AggregateFunction | undefined;
  window(name: string): WindowFunction | undefined;
  /** What EXTRACT and SUBSTRING call, when it is not a built-in function. */
  readonly syntax: SyntaxFunctions;
  /** Names for "did you mean" hints. */
  functionNames(kind: 'scalar' | 'higherOrder' | 'aggregate' | 'window'): readonly string[];
  /** Type of `@name`, or null when the variable is unknown. */
  variable(names: readonly string[]): Field | null;
  /** A session setting as text; null when it is unset. */
  setting(key: string): string | null;
}
export type NamedWindow = { readonly name: string; readonly ident: Ident; readonly spec: WindowSpec | Ident };

/** What names mean at one place in a query. */
export class Scope {
  params: readonly (Field | null)[] = [];
  ctes = new Map<string, LogicalPlan>();
  /** Schemas of enclosing queries, innermost last. */
  outer: DFSchema[] = [];
  /** Tables to the left in the same FROM, which LATERAL may use. */
  from: DFSchema | null = null;
  /** Column types of the table being created or inserted into. */
  table: DFSchema | null = null;
  /** Names of the left side of a set operation, which name unnamed columns on the right. */
  left: DFSchema | null = null;
  lambdas: ReadonlyMap<string, Field> = new Map();
  windows: readonly NamedWindow[] | null = null;
  clone(): Scope {
    const s = new Scope();
    s.params = this.params; s.ctes = new Map(this.ctes); s.outer = [...this.outer]; s.from = this.from; s.table = this.table; s.left = this.left; s.lambdas = this.lambdas; s.windows = this.windows;
    return s;
  }
  swapFrom(s: DFSchema | null): DFSchema | null { const old = this.from; this.from = s; return old; }
  /** Runs `f` with the columns of an enclosing query in view. */
  within<T>(s: DFSchema, f: () => T): T { this.outer.push(s); try { return f(); } finally { this.outer.pop(); } }
}
