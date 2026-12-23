/* The functions of Apache DataFusion's datafusion-spark crate, which behave as in Apache Spark. They replace built-in functions of the same name. */
import type { TableFunction } from '../registry.ts';
import type { AggregateFunction, HigherOrderFunction, ScalarFunction, SyntaxFunctions, WindowFunction } from '../types.ts';
import { aggregateFunctions } from './aggregate.ts';
import { conversionFunctions, conversionFunctionsFor } from './conversion.ts';
import { datetimeFunctions } from './datetime.ts';
import { mathFunctions } from './math.ts';
import { stringFunctions } from './string.ts';

const scalar: readonly ScalarFunction[] = [...conversionFunctions, ...datetimeFunctions, ...mathFunctions, ...stringFunctions];
export const sparkFunctions: {
  readonly scalar: readonly ScalarFunction[]; readonly aggregate: readonly AggregateFunction[]; readonly higherOrder: readonly HigherOrderFunction[];
  readonly window: readonly WindowFunction[]; readonly table: readonly TableFunction[];
} = { scalar, aggregate: aggregateFunctions, higherOrder: [], window: [], table: [] };

const named = (name: string): ScalarFunction | undefined => scalar.find((f) => f.name === name);
/** What the syntax of EXTRACT and SUBSTRING calls. */
export const sparkPlanner: SyntaxFunctions = { extract: named('date_part'), substring: named('substring') };
/** The functions whose result type contains the session time zone. They need to be made again when it changes. */
export const sparkFunctionsFor: (zone: string | null) => readonly ScalarFunction[] = conversionFunctionsFor;
