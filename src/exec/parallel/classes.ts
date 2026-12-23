/* Everything that a plan is made of and that all threads have: classes by number, and functions and constants by name. */
import * as batch from '../../arrow/batch.ts';
import * as datatype from '../../arrow/datatype.ts';
import * as vector from '../../arrow/vector.ts';
import * as intern from '../../arrow/intern.ts';
import * as crypto from '../../datasource/parquet/crypto-options.ts';
import * as store from '../../datasource/store.ts';
import { aggregateFunctions } from '../../functions/aggregate/index.ts';
import { datetimeFunctions, datetimeFunctionsFor } from '../../functions/datetime.ts';
import { FunctionRegistry } from '../../functions/registry.ts';
import { sparkFunctions, sparkFunctionsFor } from '../../functions/spark/index.ts';
import * as logicalExpr from '../../logical/expr.ts';
import * as interval from '../../logical/interval.ts';
import * as calls from '../../physical/aggregate.ts';
import * as equivalence from '../../physical/equivalence.ts';
import * as expr from '../../physical/expr.ts';
import * as keyRange from '../../physical/key-range.ts';
import * as order from '../../physical/order.ts';
import * as partitioning from '../../physical/partitioning.ts';
import * as plan from '../../physical/plan.ts';
import * as projection from '../../physical/projection.ts';
import * as pruning from '../../physical/pruning.ts';
import * as config from '../../session/config.ts';
import { internalErr } from '../../util/errors.ts';
import * as time from '../../util/time.ts';
import * as aggregate from '../aggregate.ts';
import * as groupBy from '../aggregate-group.ts';
import * as asOf from '../join-asof.ts';
import * as basic from '../basic.ts';
import * as buffer from '../buffer.ts';
import * as cross from '../join-cross.ts';
import * as cte from '../cte.ts';
import * as fileGroup from '../file-group.ts';
import * as fileScan from '../file-scan.ts';
import * as fileText from '../file-text.ts';
import * as filter from '../filter.ts';
import * as hashJoin from '../join-hash.ts';
import * as joinTable from '../join-table.ts';
import * as joinUtils from '../join-utils.ts';
import * as limit from '../limit.ts';
import * as merge from '../merge.ts';
import * as mergeJoin from '../join-merge.ts';
import * as nested from '../join-nested.ts';
import * as parquet from '../file-parquet.ts';
import * as partition from '../partition.ts';
import * as partitionedTopK from '../partitioned-topk.ts';
import * as piecewise from '../join-piecewise.ts';
import * as project from '../project.ts';
import * as recursive from '../recursive.ts';
import * as requirement from '../requirement.ts';
import * as sort from '../sort.ts';
import * as source from '../source.ts';
import * as symmetric from '../join-symmetric.ts';
import * as union from '../union.ts';
import * as unnest from '../unnest.ts';
import * as window from '../window.ts';
import * as windowExpr from '../window-expr.ts';
import * as windowFrame from '../window-frame.ts';
import * as exchange from './exchange.ts';

type Class = abstract new (...args: never[]) => object;
const isClass = (x: unknown): x is Class => typeof x === 'function' && x.prototype !== undefined && /^class\b/.test(Function.prototype.toString.call(x));

const modules: readonly object[] = [
  batch, calls, config, crypto, groupBy, interval, logicalExpr, datatype, vector, intern, store, equivalence, expr, keyRange, order, partitioning, plan, projection, pruning, time, aggregate, asOf, basic, buffer, cross, cte, fileGroup, fileScan, fileText,
  filter, hashJoin, joinTable, joinUtils, limit, merge, mergeJoin, nested, parquet, partition, partitionedTopK, piecewise, project, recursive, requirement, sort, source, symmetric, union, unnest, window,
  windowExpr, windowFrame, exchange,
];
/** The classes whose instances can go to another thread. All threads have them in the same order. */
export const classes: readonly Class[] = [...new Set(modules.flatMap((m) => Object.keys(m).sort().map((k) => (m as Record<string, unknown>)[k]).filter(isClass)))];
export const classIds: ReadonlyMap<unknown, number> = new Map(classes.map((c, i) => [c.prototype as unknown, i]));

/** Stands for the function of a `KeyRoute` where only its text is of interest. */
export const NO_ROUTE = (): Int32Array => { throw internalErr('This filter is only there to be shown'); };
/** Constants that code may compare by identity, or that are used so often that one copy is better. */
const constants: Readonly<Record<string, object>> = {
  ...Object.fromEntries(Object.entries(datatype.DataType).filter(([, t]) => typeof t === 'object').map(([k, t]) => [`type ${k}`, t as object])),
  local: store.LOCAL, route: NO_ROUTE, true: expr.TRUE, false: expr.FALSE,
};
type Named = { readonly name: string };
const tables = new Map<string | null, Known>();
/** Objects that every thread has, by a name that is the same everywhere, and the other way round. */
export interface Known { readonly byName: ReadonlyMap<string, object>; readonly names: ReadonlyMap<object, string> }
/** Built-in functions and constants, for sessions in a time zone. */
export function knownFor(zone: string | null): Known {
  const have = tables.get(zone);
  if (have !== undefined) return have;
  const byName = new Map<string, object>(Object.entries(constants)), all = new FunctionRegistry();
  const add = (kind: string, fs: readonly Named[]): void => { fs.forEach((f, i) => byName.set(`${kind} ${i} ${f.name}`, f)); };
  add('scalar', all.scalar.all()); add('aggregate', aggregateFunctions); add('window', all.window.all()); add('higher', all.higherOrder.all());
  add('spark scalar', sparkFunctions.scalar); add('spark aggregate', sparkFunctions.aggregate); add('spark window', sparkFunctions.window); add('spark higher', sparkFunctions.higherOrder);
  add('zone', zone === null ? datetimeFunctions : datetimeFunctionsFor(zone)); add('spark zone', sparkFunctionsFor(zone));
  for (const f of [...aggregateFunctions, ...sparkFunctions.aggregate]) byName.set(`traits ${f.name}`, calls.traitsOf(f));
  const known = { byName, names: new Map([...byName].map(([k, v]) => [v, k])) };
  tables.set(zone, known);
  return known;
}
