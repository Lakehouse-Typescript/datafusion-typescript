/* The types that tie JavaScript rows to Arrow columns. */
import { type DataType, Field, Schema, type ValueOf } from '../arrow/datatype.ts';

/** A row whose columns are not known to the compiler. */
export type Row = Record<string, unknown>;
/** Shows a computed object type with its members. */
export type Flat<T> = { [K in keyof T]: T[K] };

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
  : V extends bigint ? number
  : V extends string | number | boolean | Date ? V
  : V extends Uint8Array | ArrayBuffer ? Uint8Array
  : V extends ReadonlyMap<infer K, infer W> ? Map<Stored<K>, Stored<W>>
  : V extends readonly (infer E)[] ? Stored<E>[]
  : V extends ArrayBufferView ? number[]
  : V extends object ? StoredRow<V>
  : V;
/** The row that a frame made of rows of type `T` has: fields that may be `undefined` can be null. */
export type StoredRow<T> = { -readonly [K in keyof T]-?: Stored<T[K]> };

/** How rows show values that JavaScript has no exact counterpart for. */
export interface RowOptions {
  /**
   * 64-bit integers as `number` (the default) or as `bigint`. As numbers, a value beyond 2^53 is an error rather than a
   * slightly different number.
   */
  readonly integers?: 'number' | 'bigint';
  /** Decimals as text with all their digits (the default) or as the closest `number`. */
  readonly decimals?: 'string' | 'number';
  /** Dates and timestamps as `Date` (the default), which counts milliseconds, or as ISO text with all digits. A timestamp without a time zone is taken as UTC. */
  readonly dates?: 'date' | 'string';
}
type Converted<V, O extends RowOptions> =
  unknown extends V ? unknown
  : V extends number ? (O extends { readonly integers: 'bigint' } ? number | bigint : V)
  : V extends string ? (O extends { readonly decimals: 'number' } ? string | number : V)
  : V extends Date ? (O extends { readonly dates: 'string' } ? string : V)
  : V extends null | boolean | Uint8Array ? V
  : V extends ReadonlyMap<infer K, infer W> ? Map<Converted<K, O>, Converted<W, O>>
  : V extends readonly (infer E)[] ? Converted<E, O>[]
  : V extends object ? { [K in keyof V]: Converted<V[K], O> }
  : V;
/** Rows of type `T` as the options show them. */
export type RowsAs<T, O extends RowOptions> = RowOptions extends O ? T : { [K in keyof T]: Converted<T[K], O> };
