import { DataFusionError } from './util/errors.ts';

export { DataFusionError, type ErrorCode } from './util/errors.ts';

/** Match DataFusionError and optionally narrow its code. */
export function isDataFusionError<Code extends DataFusionError['code']>(
  error: unknown, code: Code, ...others: Code[]
): error is DataFusionError & { readonly code: Code };
export function isDataFusionError(
  error: unknown, ...codes: DataFusionError['code'][]
): error is DataFusionError;
export function isDataFusionError(
  error: unknown, ...codes: DataFusionError['code'][]
): error is DataFusionError {
  return error instanceof DataFusionError &&
    (codes.length === 0 || codes.includes(error.code));
}
