/** Which part of the engine raised an error. Mirrors DataFusion's error variants. */
export type ErrorCode =
  | 'SQL_PARSE' | 'PLAN' | 'SCHEMA' | 'EXECUTION' | 'ARROW' | 'NOT_IMPLEMENTED' | 'CONFIGURATION' | 'INTERNAL'
  | 'RESOURCES' | 'IO' | 'EXTERNAL' | 'OPTIMIZER' | 'PARQUET' | 'CANCELLED' | 'SUBSTRAIT';

const PREFIX: Record<ErrorCode, string> = {
  SQL_PARSE: 'SQL error: ', PLAN: 'Error during planning: ', SCHEMA: 'Schema error: ', EXECUTION: 'Execution error: ',
  ARROW: 'Arrow error: ', NOT_IMPLEMENTED: 'This feature is not implemented: ', CONFIGURATION: 'Invalid or Unsupported Configuration: ',
  INTERNAL: 'Internal error: ', RESOURCES: 'Resources exhausted: ', IO: 'IO error: ', EXTERNAL: 'External error: ', OPTIMIZER: '',
  PARQUET: 'Parquet error: ', CANCELLED: 'Cancelled: ', SUBSTRAIT: 'Substrait error: ',
};

/** Every error the engine throws on purpose. `code` is stable and safe to branch on; `detail` is the message without its prefix. */
export class DataFusionError extends Error {
  readonly code: ErrorCode;
  readonly detail: string;
  /** The outermost line of context, and the error without it. */
  readonly wrapped: { readonly by: string; readonly error: DataFusionError } | null;
  constructor(code: ErrorCode, detail: string, options?: { cause?: unknown }, wrapped: DataFusionError['wrapped'] = null) {
    super(PREFIX[code] + detail, options);
    this.name = 'DataFusionError';
    this.code = code;
    this.detail = detail;
    this.wrapped = wrapped;
  }
  /** Wraps the error with a line of context. It keeps its code unless another is given. */
  context(description: string, code = this.code): DataFusionError {
    const e = new DataFusionError(code, this.detail, { cause: this }, { by: description, error: this });
    e.message = `${description}\ncaused by\n${this.message}`;
    return e;
  }
}

export const planErr = (m: string): DataFusionError => new DataFusionError('PLAN', m);
export const execErr = (m: string): DataFusionError => new DataFusionError('EXECUTION', m);
export const schemaErr = (m: string): DataFusionError => new DataFusionError('SCHEMA', m);
export const arrowErr = (m: string): DataFusionError => new DataFusionError('ARROW', m);
export const castErr = (m: string): DataFusionError => new DataFusionError('ARROW', `Cast error: ${m}`);
export const computeErr = (m: string): DataFusionError => new DataFusionError('ARROW', `Compute error: ${m}`);
export const notImpl = (m: string): DataFusionError => new DataFusionError('NOT_IMPLEMENTED', m);
export const configErr = (m: string): DataFusionError => new DataFusionError('CONFIGURATION', m);
export const internalErr = (m: string): DataFusionError => new DataFusionError('INTERNAL',
  `${m}.\nThis issue was likely caused by a bug in datafusion-typescript's code. Please help us to resolve this by filing a bug report in our issue tracker.`);
export const sqlErr = (m: string): DataFusionError => new DataFusionError('SQL_PARSE', `ParserError("${m}")`);
/** Turns the error for a full call stack into one of the engine. */
export function tooDeep(e: unknown): unknown {
  return e instanceof RangeError && e.message.startsWith('Maximum call stack') ? new DataFusionError('RESOURCES', 'The query has too many steps on top of each other. Run a part of it first and go on with the result', { cause: e }) : e;
}
