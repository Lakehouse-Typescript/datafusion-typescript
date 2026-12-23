import { Field, type DataType } from '../../arrow/datatype.ts';
import { Scalar, type Datum, type Vector } from '../../arrow/vector.ts';
import { signature, type TypeSignature } from '../signature.ts';
import { mapBound } from '../string.ts';
import type { FunctionDoc, FunctionSession, ReturnArgs, ScalarFunction } from '../types.ts';

/** Whether the session wants errors where Spark otherwise gives NULL or wraps around. */
export const ansiMode = (s: FunctionSession): boolean => s.get('datafusion.execution.enable_ansi_mode') === 'true';
/** A result that is null only when an argument can be. */
export const nullableLike = (name: string, type: DataType, { fields }: ReturnArgs): Field => new Field(name, type, fields.some((f) => f.nullable));
/** Runs `f` on a column without encoding. A scalar is a column of one row. */
export const onPlain = (d: Datum, f: (v: Vector) => Vector): Datum => (d instanceof Scalar ? Scalar.fromVector(f(d.toVector(1).plain()), 0) : f(d.plain()));
export const docs = (section: string) => (description: string, syntax: string, example?: string): FunctionDoc => ({ description, syntax, section, ...(example ? { example } : {}) });
export const always = (t: DataType) => (): DataType => t;
/** A function whose result is null only when an argument can be. */
export const plainFunction = (name: string, types: TypeSignature, returns: (types: readonly DataType[]) => DataType, invoke: ScalarFunction['invoke'], rest: Partial<ScalarFunction> = {}): ScalarFunction => ({
  name, signature: signature(types), returnType: (a) => returns(a.types), returnField: (a) => nullableLike(name, returns(a.types), a), invoke, ...rest,
});
/** One that maps its first argument. `bind` prepares the map with the others. */
export const strict = (name: string, types: TypeSignature, returns: (types: readonly DataType[]) => DataType, bind: Parameters<typeof mapBound>[2], rest: Partial<ScalarFunction> = {}): ScalarFunction =>
  plainFunction(name, types, returns, (args, ctx) => mapBound(args, ctx, bind), rest);
