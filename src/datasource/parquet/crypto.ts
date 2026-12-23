/* Ported from Apache Arrow parquet-rs (Apache-2.0). Modular encryption: every part of a file is sealed by itself, with the key of its column or of the footer. */
import { createCipheriv, createDecipheriv, randomBytes, timingSafeEqual } from 'node:crypto';
import { ThriftReader } from '../../util/thrift.ts';
import { eofErr, parquetErr, readColumnMeta, readFileCrypto, readFileMeta, writeColumnMeta, writeFileCrypto, writeFileMeta, type ColumnChunkMeta, type ColumnKey, type EncryptionAlgorithm, type FileCrypto, type FileMeta, type LeafColumn, type RowGroupMeta } from './format.ts';

/** What reading an encrypted file takes. Keys have 16 or 32 bytes. */
export interface FileDecryption {
  readonly footerKey: Uint8Array;
  /** Keys of columns that have their own, by column path. */
  readonly columnKeys?: ReadonlyMap<string, Uint8Array>;
  /** Names the file. Needed if the writer used one without storing it; otherwise makes sure that the file is the right one. */
  readonly aadPrefix?: Uint8Array | null;
  /** Checks the signature of a footer that is signed only. True by default. */
  readonly verifyFooter?: boolean;
}
/** An AES key of 16 or 32 bytes. */
export interface EncryptionKey {
  readonly key: Uint8Array;
  /** Stored in the file, so that readers know which key they need. */
  readonly metadata?: Uint8Array | null;
}
/** How a Parquet file is encrypted when it is written. */
export interface FileEncryption {
  readonly footerKey: EncryptionKey;
  /** Keys by column path. Columns without one stay readable. If there are none at all, all columns use the key of the footer. */
  readonly columnKeys?: ReadonlyMap<string, EncryptionKey>;
  readonly aadPrefix?: Uint8Array | null;
  readonly storeAadPrefix?: boolean;
  /** False leaves the footer readable and signs it. True by default. */
  readonly encryptFooter?: boolean;
  /** `AES_GCM_CTR_V1` is faster and does not notice when pages were changed. */
  readonly algorithm?: EncryptionAlgorithm;
}

/** Kinds of sealed parts. The number is mixed into a part's tag, so that parts cannot be exchanged. */
export const PART = { footer: 0, columnMeta: 1, dataPage: 2, dictionaryPage: 3, dataPageHeader: 4, dictionaryPageHeader: 5, columnIndex: 6, offsetIndex: 7, bloomHeader: 8, bloomBits: 9 } as const;
type Part = (typeof PART)[keyof typeof PART];
/** Page number of the dictionary. */
export const DICTIONARY = -1;

const LENGTH = 4, NONCE = 12, TAG = 16, MAX_ORDINAL = 32767, NOTHING = new Uint8Array(0);
/** Bytes that sealing adds. */
export const SEAL = LENGTH + NONCE + TAG;
const lengthAt = (b: Uint8Array, p: number): number => (b[p]! | (b[p + 1]! << 8) | (b[p + 2]! << 16) | (b[p + 3]! << 24)) >>> 0;
/** Size of the sealed part at the start of `b`. */
export const sealedLength = (b: Uint8Array): number => LENGTH + lengthAt(b, 0);
/** The first block of counter mode, which counts from 1. */
const counter = (nonce: Uint8Array): Uint8Array => { const iv = new Uint8Array(16); iv.set(nonce); iv[15] = 1; return iv; };

/** An AES key. Sealed parts consist of a length, a nonce, the encrypted bytes and, but in counter mode, a tag. */
class Key {
  private readonly bytes: Uint8Array;
  private readonly name: 'aes-128' | 'aes-256';
  constructor(bytes: Uint8Array, use: 'Decryptor' | 'Encryptor') {
    if (bytes.length !== 16 && bytes.length !== 32) throw parquetErr(`Error creating RingGcmBlock${use} with unsupported key length: ${bytes.length}`);
    this.bytes = bytes;
    this.name = bytes.length === 16 ? 'aes-128' : 'aes-256';
  }
  open(b: Uint8Array, aad: Uint8Array, counting: boolean): Uint8Array {
    const n = b.length < LENGTH ? 0 : lengthAt(b, 0), tag = counting ? 0 : TAG;
    if (n < NONCE + tag || n > b.length - LENGTH) throw eofErr(`Encrypted part of ${n} bytes does not fit in ${b.length} bytes`);
    const nonce = b.subarray(LENGTH, LENGTH + NONCE), end = LENGTH + n - tag, text = b.subarray(LENGTH + NONCE, end);
    if (counting) return createDecipheriv(`${this.name}-ctr`, this.bytes, counter(nonce)).update(text);
    const d = createDecipheriv(`${this.name}-gcm`, this.bytes, nonce, { authTagLength: TAG }).setAAD(aad).setAuthTag(b.subarray(end, end + TAG)), out = d.update(text);
    try { d.final(); } catch { throw parquetErr('External: ring::error::Unspecified'); }
    return out;
  }
  seal(text: Uint8Array, aad: Uint8Array, counting: boolean): Uint8Array {
    const nonce = randomBytes(NONCE), length = Buffer.alloc(LENGTH);
    length.writeUInt32LE(NONCE + text.length + (counting ? 0 : TAG));
    if (counting) return Buffer.concat([length, nonce, createCipheriv(`${this.name}-ctr`, this.bytes, counter(nonce)).update(text)]);
    const c = createCipheriv(`${this.name}-gcm`, this.bytes, nonce, { authTagLength: TAG }).setAAD(aad), body = c.update(text);
    c.final();
    return Buffer.concat([length, nonce, body, c.getAuthTag()]);
  }
  /** The tag alone, which signs a readable text. */
  sign(text: Uint8Array, nonce: Uint8Array, aad: Uint8Array): Uint8Array {
    const c = createCipheriv(`${this.name}-gcm`, this.bytes, nonce, { authTagLength: TAG }).setAAD(aad);
    c.update(text);
    c.final();
    return c.getAuthTag();
  }
}
const footerAad = (file: Uint8Array): Uint8Array => Buffer.concat([file, Uint8Array.of(PART.footer)]);
const ordinal = (n: number, what: string): number => { if (n > MAX_ORDINAL) throw parquetErr(`Encrypted parquet files can't have more than ${MAX_ORDINAL} ${what}: ${n}`); return n; };

/** Opens and seals the parts of one column chunk. */
export class ColumnCipher {
  private readonly key: Key;
  private readonly counting: boolean;
  private readonly column: number;
  /** The file, the kind of part, the row group, the column and the page. */
  private readonly aad: Uint8Array;
  constructor(key: Key, file: Uint8Array, counting: boolean, rowGroup: number, column: number) {
    this.key = key;
    this.counting = counting;
    this.column = column;
    ordinal(rowGroup, 'row groups');
    ordinal(column, 'columns');
    this.aad = Buffer.concat([file, Uint8Array.of(0, rowGroup & 255, rowGroup >> 8, column & 255, column >> 8, 0, 0)]);
  }
  private name(part: Part, page: number): Uint8Array {
    const { aad } = this, at = aad.length - 7, paged = part === PART.dataPage || part === PART.dataPageHeader;
    aad[at] = part;
    if (!paged) return aad.subarray(0, at + 5);
    ordinal(page, 'pages per column chunk');
    aad[at + 5] = page & 255;
    aad[at + 6] = page >> 8;
    return aad;
  }
  open(part: Part, sealed: Uint8Array, page = 0): Uint8Array { return this.key.open(sealed, this.name(part, page), this.counting && (part === PART.dataPage || part === PART.dictionaryPage)); }
  seal(part: Part, text: Uint8Array, page = 0): Uint8Array { return this.key.seal(text, this.name(part, page), this.counting && (part === PART.dataPage || part === PART.dictionaryPage)); }
  /** Opens the page header at the reader's position and moves the reader to the body. */
  header(r: ThriftReader, page: number): ThriftReader {
    const rest = r.buf.subarray(r.pos, r.end);
    let opened: Uint8Array;
    try { opened = this.open(page === DICTIONARY ? PART.dictionaryPageHeader : PART.dataPageHeader, rest, page); }
    catch { throw parquetErr(`Error decrypting page header for column ${this.column}, decryption key may be wrong`); }
    r.pos += sealedLength(rest);
    return new ThriftReader(opened);
  }
  body(sealed: Uint8Array, page: number): Uint8Array { return this.open(page === DICTIONARY ? PART.dictionaryPage : PART.dataPage, sealed, page); }
}

// ---- reading ----

/** Opens the parts of a file with the keys that were given. */
export class FileDecryptor {
  private readonly keys: FileDecryption;
  private readonly aad: Uint8Array;
  private readonly counting: boolean;
  private readonly footer: Key;
  constructor(keys: FileDecryption, file: FileCrypto) {
    if (file.aadUnique === null) throw parquetErr('AAD unique file identifier is not set');
    this.keys = keys;
    this.aad = Buffer.concat([keys.aadPrefix ?? file.aadPrefix ?? NOTHING, file.aadUnique]);
    this.counting = file.algorithm === 'AES_GCM_CTR_V1';
    if (keys.footerKey.length !== 16 && keys.footerKey.length !== 32) throw parquetErr(`Invalid footer key. Error creating RingGcmBlockDecryptor with unsupported key length: ${keys.footerKey.length}`);
    this.footer = new Key(keys.footerKey, 'Decryptor');
  }
  openFooter(sealed: Uint8Array): Uint8Array {
    try { return this.footer.open(sealed, footerAad(this.aad), false); } catch { throw parquetErr('Provided footer key and AAD were unable to decrypt parquet footer'); }
  }
  /** Checks that a readable footer, which ends with a nonce and a tag, is what the writer signed. */
  checkFooter(footer: Uint8Array): void {
    const end = footer.length - NONCE - TAG;
    if (end < 0) throw eofErr('Footer is too short for a signature');
    const tag = footer.subarray(end + NONCE), computed = this.footer.sign(footer.subarray(0, end), footer.subarray(end, end + NONCE), footerAad(this.aad));
    if (!timingSafeEqual(tag, computed)) throw parquetErr(`Footer signature verification failed. Computed: [${computed.join(', ')}], Expected: [${tag.join(', ')}]`);
  }
  has(key: ColumnKey): boolean { return key.path === null || this.keys.columnKeys?.has(key.path.join('.')) === true; }
  /** The cipher of a column chunk. */
  column(key: ColumnKey, rowGroup: number, column: number): ColumnCipher {
    let k = this.footer;
    if (key.path !== null) {
      const name = key.path.join('.'), bytes = this.keys.columnKeys?.get(name);
      if (bytes === undefined) throw parquetErr(`No column decryption key set for encrypted column '${name}'`);
      k = new Key(bytes, 'Decryptor');
    }
    return new ColumnCipher(k, this.aad, this.counting, rowGroup, column);
  }
}

/** The metadata of a file whose footer is sealed, or readable with sealed parts in it. Columns whose key is missing keep the little the footer says about them. */
export function readSealedFileMeta(footer: Uint8Array, sealed: boolean, keys: FileDecryption | null): FileMeta {
  if (keys === null) { if (sealed) throw parquetErr('Parquet file has an encrypted footer but decryption properties were not provided'); return readFileMeta(footer); }
  let decryptor: FileDecryptor | null = null, meta: FileMeta;
  if (sealed) {
    const r = new ThriftReader(footer), file = readFileCrypto(r);
    if (file.needsPrefix && (keys.aadPrefix ?? null) === null) throw parquetErr('Parquet file was encrypted with an AAD prefix that is not stored in the file, but no AAD prefix was provided in the file decryption properties');
    decryptor = new FileDecryptor(keys, file);
    meta = readFileMeta(decryptor.openFooter(footer.subarray(r.pos)));
  } else {
    meta = readFileMeta(footer);
    if (meta.crypto === null) return meta;
    decryptor = new FileDecryptor(keys, meta.crypto);
    if (keys.verifyFooter !== false) decryptor.checkFooter(footer);
  }
  const d = decryptor, numbered = meta.rowGroups.some((g) => g.ordinal !== null);
  const open = (g: RowGroupMeta, index: number, c: ColumnChunkMeta, leaf: LeafColumn): ColumnChunkMeta => {
    if (c.sealed === null) return c;
    const name = leaf.path.join('.'), rowGroup = numbered ? g.ordinal : index;
    if (c.crypto === null) throw parquetErr(`No crypto_metadata is set for column '${name}', which has encrypted metadata`);
    if (!d.has(c.crypto)) return c;
    if (rowGroup === null) throw parquetErr(`Row group ordinal is required to decrypt column metadata for column '${name}', but the file's row-group ordinals are inconsistent`);
    if (rowGroup < 0) throw parquetErr(`Row group ordinal ${rowGroup} is invalid (must be non-negative) for decrypting column metadata for column '${name}'`);
    let text: Uint8Array;
    try { text = d.column(c.crypto, rowGroup, leaf.index).open(PART.columnMeta, c.sealed); } catch { throw parquetErr(`Unable to decrypt column '${name}', perhaps the column key is wrong?`); }
    return { ...readColumnMeta(text, c), sealed: null };
  };
  return { ...meta, decryptor, rowGroups: meta.rowGroups.map((g, i) => ({ ...g, columns: g.columns.map((c, l) => open(g, i, c, meta.leaves[l]!)) })) };
}

// ---- writing ----

/** Seals the parts of a new file. */
export class FileEncryptor {
  readonly sealsFooter: boolean;
  private readonly o: FileEncryption;
  private readonly crypto: FileCrypto;
  private readonly aad: Uint8Array;
  private readonly footerKey: Key;
  private readonly keys = new Map<string, Key>();
  constructor(o: FileEncryption, leaves: readonly LeafColumn[]) {
    const names = new Set(leaves.map((l) => l.path.join('.'))), unknown = [...(o.columnKeys?.keys() ?? [])].filter((c) => !names.has(c)).sort(), prefix = o.aadPrefix ?? null, stored = o.storeAadPrefix === true;
    if (unknown.length > 0) throw parquetErr(`The following columns with encryption keys specified were not found in the schema: ${unknown.join(', ')}`);
    this.o = o;
    this.sealsFooter = o.encryptFooter !== false;
    this.crypto = { algorithm: o.algorithm ?? 'AES_GCM_V1', aadPrefix: stored ? prefix : null, aadUnique: randomBytes(8), needsPrefix: prefix === null ? null : !stored };
    this.aad = Buffer.concat([prefix ?? NOTHING, this.crypto.aadUnique!]);
    this.footerKey = new Key(o.footerKey.key, 'Encryptor');
    for (const [name, k] of o.columnKeys ?? []) this.keys.set(name, new Key(k.key, 'Encryptor'));
  }
  /** Which key a column has. Null for one that stays readable. */
  private keyOf(leaf: LeafColumn): ColumnKey | null {
    if (this.keys.size === 0) return { path: null, metadata: null };
    const k = this.o.columnKeys!.get(leaf.path.join('.'));
    return k === undefined ? null : { path: leaf.path, metadata: k.metadata ?? null };
  }
  /** The cipher of a column chunk. Null for a column that stays readable. */
  column(leaf: LeafColumn, rowGroup: number): ColumnCipher | null {
    const k = this.keyOf(leaf);
    if (rowGroup > MAX_ORDINAL) throw parquetErr(`Parquet with encryption does not support more than ${MAX_ORDINAL} row groups per file (currently: ${rowGroup})`);
    return k === null ? null : new ColumnCipher(k.path === null ? this.footerKey : this.keys.get(k.path.join('.'))!, this.aad, this.crypto.algorithm === 'AES_GCM_CTR_V1', rowGroup, leaf.index);
  }
  /** The bytes of the footer. */
  footer(meta: FileMeta): Uint8Array {
    const { sealsFooter, o, crypto, footerKey, aad } = this, metadata = o.footerKey.metadata ?? null;
    const rowGroups = meta.rowGroups.map((g, i) => ({
      ...g,
      columns: g.columns.map((c, l): ColumnChunkMeta => {
        const leaf = meta.leaves[l]!, key = this.keyOf(leaf);
        // What the key of the footer protects needs no second layer inside of a sealed footer.
        return key === null || (key.path === null && sealsFooter) ? { ...c, crypto: key } : { ...c, crypto: key, sealed: this.column(leaf, i)!.seal(PART.columnMeta, writeColumnMeta(c, leaf)) };
      }),
    }));
    if (sealsFooter) return Buffer.concat([writeFileCrypto(crypto, metadata), footerKey.seal(writeFileMeta({ ...meta, rowGroups }), footerAad(aad), false)]);
    const text = writeFileMeta({ ...meta, rowGroups, crypto, signingKey: metadata }), nonce = randomBytes(NONCE);
    return Buffer.concat([text, nonce, footerKey.sign(text, nonce, footerAad(aad))]);
  }
}
