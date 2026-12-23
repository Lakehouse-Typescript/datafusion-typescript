/* Arrow extension types: columns whose metadata gives their values a meaning beyond how they are stored. */
import type { Field } from '../arrow/datatype.ts';
import { typeToString } from '../arrow/datatype.ts';

export interface ExtensionType {
  /** Value of the metadata key `ARROW:extension:name`, such as `arrow.uuid`. */
  readonly name: string;
  /** What DESCRIBE, SHOW COLUMNS and `information_schema` call the type, when that is not how it is stored. */
  readonly displayName?: string;
}
/** The extension types that Arrow itself defines. */
export const canonicalExtensionTypes: readonly ExtensionType[] = [
  { name: 'arrow.uuid', displayName: 'UUID' }, { name: 'arrow.json', displayName: 'JSON' }, { name: 'arrow.fixed_shape_tensor' }, { name: 'arrow.variable_shape_tensor' },
  { name: 'arrow.opaque' }, { name: 'arrow.bool8' }, { name: 'arrow.timestamp_with_offset' },
];
/** Name of a column's type for a reader, given the extension types a session knows. */
export const fieldTypeName = (f: Field, known: ReadonlyMap<string, ExtensionType>): string => known.get(f.metadata['ARROW:extension:name'] ?? '')?.displayName ?? typeToString(f.type);
