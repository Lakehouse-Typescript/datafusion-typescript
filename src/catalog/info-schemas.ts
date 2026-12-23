import { DataType as D, Field, Schema, type DataType } from '../arrow/datatype.ts';

const table = (...cols: readonly (readonly [name: string, type: DataType, nullable?: boolean])[]): Schema => new Schema(cols.map(([n, t, nullable = false]) => new Field(n, t, nullable)));
const S = D.Utf8, U = D.UInt64, B = D.Boolean, L = D.List(new Field('item', D.Utf8, true));

/** Column layouts of `information_schema` and of the SHOW commands. */
export const INFO = {
  tables: table(['table_catalog', S], ['table_schema', S], ['table_name', S], ['table_type', S]),
  views: table(['table_catalog', S], ['table_schema', S], ['table_name', S], ['definition', S, true]),
  describe: table(['column_name', S], ['data_type', S], ['is_nullable', S]),
  basicColumns: table(['table_catalog', S], ['table_schema', S], ['table_name', S], ['column_name', S], ['data_type', S], ['is_nullable', S]),
  columns: table(['table_catalog', S], ['table_schema', S], ['table_name', S], ['column_name', S], ['ordinal_position', U], ['column_default', S, true], ['is_nullable', S], ['data_type', S], ['character_maximum_length', U, true], ['character_octet_length', U, true], ['numeric_precision', U, true], ['numeric_precision_radix', U, true], ['numeric_scale', U, true], ['datetime_precision', U, true], ['interval_type', S, true]),
  schemata: table(['catalog_name', S], ['schema_name', S], ['schema_owner', S, true], ['default_character_set_catalog', S, true], ['default_character_set_schema', S, true], ['default_character_set_name', S, true], ['sql_path', S, true]),
  settings: table(['name', S], ['value', S, true]),
  verboseSettings: table(['name', S], ['value', S, true], ['description', S, true]),
  routines: table(['specific_catalog', S], ['specific_schema', S], ['specific_name', S], ['routine_catalog', S], ['routine_schema', S], ['routine_name', S], ['routine_type', S], ['is_deterministic', B, true], ['data_type', S, true], ['function_type', S, true], ['description', S, true], ['syntax_example', S, true]),
  parameters: table(['specific_catalog', S], ['specific_schema', S], ['specific_name', S], ['ordinal_position', U], ['parameter_mode', S], ['parameter_name', S, true], ['data_type', S], ['parameter_default', S, true], ['is_variadic', B], ['rid', D.UInt8]),
  functions: table(['function_name', S], ['return_type', S, true], ['parameters', L, true], ['parameter_types', L, true], ['function_type', S, true], ['description', S, true], ['syntax_example', S, true]),
} as const satisfies Record<string, Schema>;
