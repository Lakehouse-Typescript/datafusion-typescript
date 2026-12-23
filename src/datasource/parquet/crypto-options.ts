// Ported from the encryption options in Apache DataFusion's common/config.rs (Apache-2.0).
/* Settings for encrypted Parquet files, with the names and error messages of DataFusion's `format.crypto.*`. Keys are given in hexadecimal digits. */
import { external } from '../../session/config.ts';
import { configErr, internalErr } from '../../util/errors.ts';
import type { EncryptionKey, FileDecryption, FileEncryption } from './crypto.ts';

const HEX = /^[0-9a-fA-F]$/;
function unhex(text: string, what: string, end = ''): Uint8Array {
  const b = Buffer.from(text, 'utf8'), bad = [...b].findIndex((c) => !HEX.test(String.fromCharCode(c)));
  if (b.length % 2 === 1) throw configErr(`${what}: Odd number of digits${end}`);
  if (bad >= 0) throw configErr(`${what}: Invalid character '${String.fromCharCode(b[bad]!)}' at position ${bad}${end}`);
  return Buffer.from(text, 'hex');
}
const cut = (s: string, at: string): readonly [string, string] => { const i = s.indexOf(at); return i < 0 ? [s, ''] : [s.slice(0, i), s.slice(i + at.length)]; };

/** What is set for writing or for reading, as text. */
class Part {
  readonly file: Map<string, string>;
  readonly columns = new Map<string, Map<string, string>>();
  private readonly kind: 'Encryption' | 'Decryption';
  private readonly forColumns: readonly string[];
  constructor(kind: Part['kind'], defaults: Readonly<Record<string, string>>, forColumns: readonly string[]) { this.kind = kind; this.file = new Map(Object.entries(defaults)); this.forColumns = forColumns; }
  set(key: string, value: string): void {
    const [before, column] = cut(key, '::'), name = cut(before, '.')[0];
    if (key.includes('::')) {
      if (!this.forColumns.includes(name)) throw configErr(`Config value "${name}" not found on Column${this.kind}Properties`);
      let c = this.columns.get(column);
      if (c === undefined) this.columns.set(column, (c = new Map()));
      c.set(name, value);
      return;
    }
    const old = this.file.get(name);
    if (old === undefined) throw configErr(`Config value "${name}" not found on ConfigFile${this.kind}Properties`);
    const flag = old === 'true' || old === 'false', v = flag ? value.toLowerCase() : value;
    if (flag && v !== 'true' && v !== 'false') throw external('provided string was not `true` or `false`', value, 'bool');
    this.file.set(name, v);
  }
  text(name: string): string { return this.file.get(name)!; }
  is(name: string): boolean { return this.text(name) === 'true'; }
}

export class CryptoSettings {
  private writing: Part | null = null;
  private reading: Part | null = null;
  private factory: string | null = null;
  /** Takes a setting by its name without `crypto.`. */
  set(key: string, value: string): void {
    const [name, rest] = cut(key, '.');
    switch (name) {
      case 'file_encryption': (this.writing ??= new Part('Encryption', { encrypt_footer: 'true', footer_key_as_hex: '', footer_key_metadata_as_hex: '', aad_prefix_as_hex: '', store_aad_prefix: 'false' }, ['column_key_as_hex', 'column_metadata_as_hex'])).set(rest, value); break;
      case 'file_decryption': (this.reading ??= new Part('Decryption', { footer_key_as_hex: '', aad_prefix_as_hex: '', footer_signature_verification: 'true' }, ['column_key_as_hex'])).set(rest, value); break;
      case 'factory_id': this.factory = value; break;
      case 'factory_options': break;
      default: throw configErr(`Config value "${name}" not found on ParquetEncryptionOptions`);
    }
  }
  /** Sources of keys can be named, but there are none. */
  checkFactory(): void { if (this.factory !== null) throw internalErr(`No Parquet encryption factory found for id '${this.factory}'`); }
  /** The keys for writing. Null if files shall not be encrypted. */
  encryption(): FileEncryption | null {
    const w = this.writing, of = 'from ConfigFileEncryptionProperties';
    if (w === null) { this.checkFactory(); return null; }
    const key = unhex(w.text('footer_key_as_hex'), `Unable to decode hex footer key ${of}`), metadata = w.text('footer_key_metadata_as_hex'), prefix = w.text('aad_prefix_as_hex');
    return {
      footerKey: { key, metadata: metadata === '' ? null : unhex(metadata, `Unable to decode hex footer key metadata ${of}`) },
      columnKeys: new Map([...w.columns].map(([name, c]): [string, EncryptionKey] => {
        const k = unhex(c.get('column_key_as_hex') ?? '', `Unable to decode hex encryption key for column ${name}`), m = c.get('column_metadata_as_hex');
        return [name, { key: k, metadata: m === undefined ? null : unhex(m, `Unable to decode hex column metadata for column ${name}`) }];
      })),
      aadPrefix: prefix === '' ? null : unhex(prefix, `Unable to decode hex AAD prefix ${of}`), storeAadPrefix: w.is('store_aad_prefix'), encryptFooter: w.is('encrypt_footer'),
    };
  }
  /** The keys for reading. Null if none were given. */
  decryption(): FileDecryption | null {
    const r = this.reading, of = 'from ConfigFileDecryptionProperties';
    if (r === null) { this.checkFactory(); return null; }
    const columnKeys = new Map([...r.columns].map(([name, c]) => [name, unhex(c.get('column_key_as_hex') ?? '', `Could not decode hex column key ${of} for column name ${name}`, '.')])), prefix = r.text('aad_prefix_as_hex');
    return {
      footerKey: unhex(r.text('footer_key_as_hex'), `Could not decode hex footer key ${of}`, '.'), columnKeys, verifyFooter: r.is('footer_signature_verification'),
      aadPrefix: prefix === '' ? null : unhex(prefix, `Could not decode hex AAD prefix ${of}`, '.'),
    };
  }
}
