import type { TableProvider } from '../catalog/provider.ts';
import type { Expr } from '../logical/expr.ts';
import { aggregateFunctions } from './aggregate/index.ts';
import { arrayFunctions } from './array.ts';
import { coreFunctions } from './core.ts';
import { cryptoFunctions } from './crypto.ts';
import { datetimeFunctions } from './datetime.ts';
import { encodingFunctions } from './encoding.ts';
import { higherOrderFunctions } from './higher-order.ts';
import { mapFunctions } from './map.ts';
import { mathFunctions } from './math.ts';
import { regexpFunctions } from './regexp.ts';
import { seriesFunctions } from './series.ts';
import { stringFunctions } from './string.ts';
import type { AggregateFunction, FunctionSession, HigherOrderFunction, ScalarFunction, WindowFunction } from './types.ts';
import { unicodeFunctions } from './unicode.ts';
import { windowFunctions } from './window.ts';

/** A function in FROM, such as `generate_series(1, 10)`. */
export interface TableFunction { readonly name: string; call(args: readonly Expr[], session: FunctionSession): TableProvider }
type Named = { readonly name: string; readonly aliases?: readonly string[] };

/** Functions by name and alias. */
export class FunctionTable<F extends Named> {
  private readonly byName: Map<string, F>;
  constructor(fs: Iterable<F> | FunctionTable<F>) {
    this.byName = fs instanceof FunctionTable ? new Map(fs.byName) : new Map();
    if (!(fs instanceof FunctionTable)) for (const f of fs) this.add(f);
  }
  /** Adds or replaces a function; returns the one its name stood for. */
  add(f: F): F | undefined {
    const old = this.byName.get(f.name);
    this.byName.set(f.name, f);
    for (const a of f.aliases ?? []) this.byName.set(a, f);
    return old;
  }
  /** Puts `f` in the place of `old`, under every name that still stands for it. */
  replace(old: F, f: F): void { for (const [name, g] of this.byName) if (g === old) this.byName.set(name, f); }
  remove(name: string): F | undefined {
    const f = this.byName.get(name);
    if (f === undefined) return undefined;
    for (const n of [f.name, ...(f.aliases ?? [])]) if (this.byName.get(n) === f) this.byName.delete(n);
    return f;
  }
  get(name: string): F | undefined { return this.byName.get(name); }
  /** Every name, aliases included. */
  names(): readonly string[] { return [...this.byName.keys()]; }
  /** Every function once. */
  all(): readonly F[] { return [...new Set(this.byName.values())]; }
}
/** The functions that a session finds by name. */
export class FunctionRegistry {
  readonly scalar: FunctionTable<ScalarFunction>;
  readonly aggregate: FunctionTable<AggregateFunction>;
  readonly window: FunctionTable<WindowFunction>;
  readonly higherOrder: FunctionTable<HigherOrderFunction>;
  readonly table: FunctionTable<TableFunction>;
  constructor(from: FunctionRegistry | null = null) {
    this.scalar = new FunctionTable(from?.scalar ?? [...coreFunctions, ...datetimeFunctions, ...encodingFunctions, ...mathFunctions, ...regexpFunctions, ...cryptoFunctions, ...unicodeFunctions, ...stringFunctions, ...arrayFunctions, ...mapFunctions]);
    this.aggregate = new FunctionTable(from?.aggregate ?? aggregateFunctions);
    this.window = new FunctionTable(from?.window ?? windowFunctions);
    this.higherOrder = new FunctionTable(from?.higherOrder ?? higherOrderFunctions);
    this.table = new FunctionTable(from?.table ?? seriesFunctions);
  }
}
