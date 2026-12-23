import { Field, type DataType } from '../../arrow/datatype.ts';
import { Scalar, type Datum, type Vector } from '../../arrow/vector.ts';
import type { FunctionDoc, FunctionSession, ReturnArgs } from '../types.ts';

/** Whether the session wants errors where Spark otherwise gives NULL or wraps around. */
export const ansiMode = (s: FunctionSession): boolean => s.get('datafusion.execution.enable_ansi_mode') === 'true';
/** A result that is null only when an argument can be. */
export const nullableLike = (name: string, type: DataType, { fields }: ReturnArgs): Field => new Field(name, type, fields.some((f) => f.nullable));
/** Runs `f` on a column without encoding. A scalar is a column of one row. */
export const onPlain = (d: Datum, f: (v: Vector) => Vector): Datum => (d instanceof Scalar ? Scalar.fromVector(f(d.toVector(1).plain()), 0) : f(d.plain()));
export const docs = (section: string) => (description: string, syntax: string, example?: string): FunctionDoc => ({ description, syntax, section, ...(example ? { example } : {}) });
