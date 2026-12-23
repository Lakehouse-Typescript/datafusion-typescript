// Ported from Apache DataFusion's sql/src/planner.rs (Apache-2.0).
import { DataType as D, type DataType, Field, type TimeUnit } from '../arrow/datatype.ts';
import { notImpl, planErr } from '../util/errors.ts';
import type { Ident, SqlType } from './ast.ts';
import { identText, nameText } from './parser.ts';

export interface TypeOptions { readonly normalize: (i: Ident) => string; readonly varcharLength: boolean; readonly stringView: boolean; readonly timeZone: string | null }

/** SQL text of a type, for messages. */
export function typeText(t: SqlType): string {
  switch (t.k) {
    case 'plain': {
      const zone = t.tz === 'with' ? ' WITH TIME ZONE' : t.tz === 'without' ? ' WITHOUT TIME ZONE' : '', args = t.max ? '(MAX)' : t.args.length > 0 ? `(${t.args.join(',')})` : '';
      return `${t.tz === 'tz' ? `${t.name}TZ` : t.name}${args}${zone}${t.unsigned ? ' UNSIGNED' : ''}`;
    }
    case 'array': return `${typeText(t.item)}[${t.size ?? ''}]`;
    case 'struct': return `STRUCT<${t.fields.map((f) => (f.name === null ? typeText(f.type) : `${identText(f.name)} ${typeText(f.type)}`)).join(', ')}>`;
    case 'map': return `Map(${typeText(t.key)}, ${typeText(t.value)})`;
    case 'interval': return `INTERVAL${t.fields === null ? '' : ` ${t.fields}`}${t.precision === null ? '' : `(${t.precision})`}`;
    case 'custom': return `${nameText(t.name)}${t.args.length > 0 ? `(${t.args.join(', ')})` : ''}`;
  }
}
const UNIT: Record<number, TimeUnit> = { 0: 'Second', 3: 'Millisecond', 6: 'Microsecond', 9: 'Nanosecond' };
export function decimalType(p: number | undefined, s: number | undefined): DataType {
  if (p === undefined && s !== undefined) throw planErr('Cannot specify only scale for decimal data type');
  const precision = p ?? 38, scale = s ?? (p === undefined ? 10 : 0);
  if (precision === 0 || precision > 76 || Math.abs(scale) > precision) throw planErr(`Decimal(precision = ${precision}, scale = ${scale}) should satisfy \`0 < precision <= 76\`, and \`scale <= precision\`.`);
  return precision > 38 ? D.Decimal256(precision, scale) : D.Decimal128(precision, scale);
}
const EXT = 'ARROW:extension:name', EXT_META = 'ARROW:extension:metadata';
/** The field a SQL type stands for; its name is empty. */
export function sqlField(t: SqlType, o: TypeOptions): Field {
  if (t.k === 'plain' && t.name === 'UUID') return new Field('', D.FixedSizeBinary(16), true, { [EXT]: 'arrow.uuid' });
  if (t.k === 'plain' && t.name === 'JSON') return new Field('', D.Utf8, true, { [EXT]: 'arrow.json', [EXT_META]: '' });
  if (t.k === 'array') {
    const item = sqlField(t.item, o).withName('item');
    if (t.size !== null && t.size > 2147483647) throw planErr(`Array size must be a positive 32 bit integer, got ${t.size}`);
    return new Field('', t.size === null ? D.List(item) : D.FixedSizeList(item, t.size), true);
  }
  if (t.k === 'custom' && t.name.length === 1 && t.name[0]!.value.toUpperCase() === 'ARRAY' && t.args.length === 0) throw notImpl('Arrays with unspecified type is not supported');
  return new Field('', simple(t, o), true);
}
function simple(t: SqlType, o: TypeOptions): DataType {
  const no = (): Error => notImpl(`Unsupported SQL type ${typeText(t)}`);
  switch (t.k) {
    case 'interval': if (t.fields !== null || t.precision !== null) throw no(); return D.Interval('MonthDayNano');
    case 'struct': return D.Struct(t.fields.map((f, i) => sqlField(f.type, o).withName(f.name === null ? `c${i}` : o.normalize(f.name))));
    case 'map': return D.Map(sqlField(t.key, o).type, sqlField(t.value, o).type);
    case 'array': case 'custom': throw no();
    case 'plain': break;
  }
  const u = t.unsigned, text = o.stringView ? D.Utf8View : D.Utf8;
  switch (t.name) {
    case 'BOOLEAN': case 'BOOL': return D.Boolean;
    case 'TINYINT': return u ? D.UInt8 : D.Int8;
    case 'UTINYINT': return D.UInt8;
    case 'SMALLINT': case 'INT2': return u ? D.UInt16 : D.Int16;
    case 'USMALLINT': return D.UInt16;
    case 'INT': case 'INTEGER': case 'INT4': return u ? D.UInt32 : D.Int32;
    case 'BIGINT': case 'INT8': return u ? D.UInt64 : D.Int64;
    case 'UBIGINT': return D.UInt64;
    case 'VARCHAR': case 'NVARCHAR': case 'CHARACTER VARYING': case 'CHAR VARYING':
      if ((t.args.length > 0 || t.max) && !o.varcharLength) throw planErr('does not support Varchar with length, please set `support_varchar_with_length` to be true');
      return text;
    case 'CHAR': case 'TEXT': case 'STRING': return text;
    case 'FLOAT': case 'REAL': case 'FLOAT4': if (u) throw no(); return D.Float32;
    case 'DOUBLE': if (u) throw no(); if (t.args.length > 0) throw notImpl(`Unsupported SQL type (precision/scale not supported) ${typeText(t)}`); return D.Float64;
    case 'DOUBLE PRECISION': case 'FLOAT8': if (u) throw no(); return D.Float64;
    case 'TIMESTAMP': {
      const unit = UNIT[t.args[0] ?? 9];
      if (unit === undefined) throw no();
      return D.Timestamp(unit, t.tz === 'with' || t.tz === 'tz' ? o.timeZone : null);
    }
    case 'DATE': return D.Date32;
    case 'TIME': if (t.args.length > 0 || t.tz === 'with' || t.tz === 'tz') throw no(); return D.Time64('Nanosecond');
    case 'NUMERIC': case 'DECIMAL': if (u) throw no(); return decimalType(t.args[0], t.args[1]);
    case 'BYTEA': return D.Binary;
    case 'BLOB': case 'BINARY': case 'VARBINARY': case 'BYTES': if (t.args.length > 0 || t.max) throw no(); return D.Binary;
    default: throw no();
  }
}
