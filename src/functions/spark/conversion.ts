import type { ScalarFunction } from '../types.ts';

/** The functions whose result type contains the session time zone, made for one zone. */
export const conversionFunctionsFor = (_zone: string | null): readonly ScalarFunction[] => [];
export const conversionFunctions: readonly ScalarFunction[] = conversionFunctionsFor(null);
