/* The types that tie JavaScript rows to Arrow columns. */
import { DataFusionError } from '../util/errors.ts';
import { type DataType, type Decimal, Field, type Interval, Schema, type ValueOf } from '../arrow/datatype.ts';

/** A row whose columns are not known to the compiler. */
export type Row = Record<string, unknown>;
/** `T` written out member by member. Unlike an interface, this fits `Row`, and so a frame of an interface fits a frame of any rows. */
export type Members<T> = { [K in keyof T]: T[K] };
/** Shows a computed object type with its members, in editors and in declaration files. */
export type Flat<T> = { [K in keyof T]: T[K] } & {};

declare const REQUIRED: unique symbol;
/** A column type without nulls. Make one with `notNull`. */
export interface NotNull<D extends DataType = DataType> { readonly type: D; readonly nullable: false; readonly [REQUIRED]?: true }
/** Says that a column has no nulls: `{ id: notNull(DataType.Int64), name: DataType.Utf8 }`. */
export const notNull = <D extends DataType>(type: D): NotNull<D> => ({ type, nullable: false });

/** Names and types of columns: a plain object such as `{ id: DataType.Int64 }`, or an Arrow `Schema`. */
export type SchemaLike = Schema | Readonly<Record<string, DataType | NotNull>>;
/** The rows of a table with this schema. */
export type RowOf<S extends SchemaLike> = S extends Schema ? Row : { -readonly [K in keyof S]: S[K] extends NotNull<infer D> ? ValueOf<D> : ValueOf<S[K]> | null };
export function toSchema(s: SchemaLike): Schema {
  if (s instanceof Schema) return s;
  return new Schema(Object.entries(s).map(([name, t]) => ('kind' in t ? new Field(name, t) : new Field(name, t.type, false))));
}

/** What a JavaScript value reads back as after it was stored in a column. */
export type Stored<V> =
  unknown extends V ? unknown
  : V extends undefined | null ? null
  : V extends bigint ? number | Decimal
  : V extends Decimal | Interval ? string
  : V extends string | number | boolean | Date ? V
  : V extends Uint8Array | ArrayBuffer ? Uint8Array
  : V extends ReadonlyMap<infer K, infer W> ? Map<Stored<K>, Stored<W>>
  : V extends readonly (infer E)[] ? Stored<E>[]
  : V extends ArrayBufferView ? number[]
  : V extends object ? StoredRow<V>
  : V;
/** The row that a frame made of rows of type `T` has: fields that may be `undefined` can be null. Without known fields, as for `any`, it is a `Row`. */
export type StoredRow<T> = 0 extends 1 & T ? Row : [keyof T] extends [never] ? Row : { -readonly [K in keyof T]-?: Stored<T[K]> } & {};

/** What can be stored in a column whose rows hold `V`: a decimal can be given as a number, for example, and a date as text. */
export type Input<V> =
  unknown extends V ? unknown
  : V extends Decimal ? string | number | bigint
  : V extends Interval ? string | number | bigint
  : V extends number ? number | bigint
  : V extends Date ? Date | string
  : V extends Uint8Array ? Uint8Array | ArrayBuffer
  : V extends string | boolean | null ? V
  : V extends ReadonlyMap<infer K, infer W> ? ReadonlyMap<Input<K>, Input<W>> | (K extends string ? { readonly [name: string]: Input<W> } : never)
  : V extends readonly (infer E)[] ? ArrayLike<Input<E>>
  : V extends object ? { readonly [K in keyof V]?: Input<V[K]> | undefined }
  : V;
/** A row that a table with this schema takes. Columns that can be null may be missing. */
export type InputRow<S extends SchemaLike> = S extends Schema ? object
  : { readonly [K in keyof S as S[K] extends NotNull ? K : never]: S[K] extends NotNull<infer D> ? Input<ValueOf<D>> : never } & { readonly [K in keyof S as S[K] extends NotNull ? never : K]?: Input<ValueOf<S[K]>> | null | undefined };

/** How rows show values that JavaScript has no exact counterpart for. */
export interface RowOptions {
  /**
   * 64-bit integers as `number` (the default) or as `bigint`. As numbers, a value beyond 2^53 is an error rather than a
   * slightly different number. TypeScript cannot tell such columns from others with numbers, so with `bigint` all are `number | bigint`.
   */
  readonly integers?: 'number' | 'bigint' | undefined;
  /** Decimals as text with all their digits (the default) or as the closest `number`. */
  readonly decimals?: 'string' | 'number' | undefined;
  /** Dates and timestamps as `Date` (the default), which counts milliseconds, or as ISO text with all digits. A timestamp without a time zone is taken as UTC. */
  readonly dates?: 'date' | 'string' | undefined;
}
type Chosen<O, K extends keyof RowOptions> = K extends keyof O ? O[K] : undefined;
/** Whether an option has nothing but the value `V`. Otherwise a value can come in either form. */
type Always<Option, V> = [Exclude<Option, V>] extends [never] ? true : false;
type Converted<V, O> =
  unknown extends V ? unknown
  : V extends number ? ('bigint' extends Chosen<O, 'integers'> ? number | bigint : V)
  : V extends Decimal ? ('number' extends Chosen<O, 'decimals'> ? (Always<Chosen<O, 'decimals'>, 'number'> extends true ? number : V | number) : V)
  : V extends string ? V
  : V extends Date ? ('string' extends Chosen<O, 'dates'> ? (Always<Chosen<O, 'dates'>, 'string'> extends true ? string : V | string) : V)
  : V extends null | boolean | Uint8Array ? V
  : V extends ReadonlyMap<infer K, infer W> ? Map<Converted<K, O>, Converted<W, O>>
  : V extends readonly (infer E)[] ? Converted<E, O>[]
  : V extends object ? { [K in keyof V]: Converted<V[K], O> }
  : V;
/** Rows of type `T` as the options show them. */
export type RowsAs<T, O> = [keyof O & keyof RowOptions] extends [never] ? T : { [K in keyof T]: Converted<T[K], O> };
/** Makes a misspelled option an error where options are generic. */
export type Only<O, Known> = O & { readonly [K in Exclude<keyof O, keyof Known>]: never };
/**
 * A decimal as rows have it, from a text or number: `decimal('2.50')`. It is that text, marked as a number, for rows that are written by hand
 * where the type `Decimal` is asked for.
 */
export function decimal(value: string | number | bigint): Decimal {
  const s = String(value);
  if (!/^-?\d+(\.\d+)?$/.test(s)) throw new DataFusionError('PLAN', `${JSON.stringify(s)} is no decimal`);
  return s as Decimal;
}
