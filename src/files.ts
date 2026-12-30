/* What `import ... from 'datafusion-typescript/files'` gives: readers and writers of file formats that work without a session. */
export { type AvroCodec, type AvroReadOptions, AvroReader, type AvroWriteOptions, AvroWriter, avroSchemaOf, inferAvroSchema, readAvro } from './datasource/avro.ts';
export { type Compression, compress, decompress } from './datasource/compression.ts';
export { type CsvInferOptions, type CsvOptions, type CsvQuoteStyle, type CsvReadOptions, type CsvWriteOptions, CsvWriter, inferCsvSchema, readCsv } from './datasource/csv.ts';
export { IpcFileReader, IpcStreamReader, type IpcCompression, type IpcReadOptions, type IpcWriteOptions, IpcWriter } from './datasource/ipc.ts';
export { type JsonOptions, type JsonInputOptions, type JsonReadOptions, type JsonWriteOptions, JsonWriter, inferJsonSchema, readJson } from './datasource/json.ts';
export {
  type BloomFilter, type Codec, type ColumnChunkMeta, type ColumnStatistics, type ColumnWriteOptions, type Compression as ParquetCompression, type Encoding, type EncryptionKey, type FileDecryption, type FileEncryption, type FileMeta, type LeafColumn, type LogicalType, type OpenOptions, type PageStatistics, ParquetFile, ParquetWriter,
  type ParquetWriteOptions, type PhysicalType, type ReadOptions as ParquetReadOptions, type RowGroup, type RowGroupMeta, type RowRange, type SchemaNode, arrowSchemaOf, openParquet, parseCompression as parseParquetCompression, toParquetSchema, writeParquet,
} from './datasource/parquet/index.ts';
export { type ByteSink, type ByteSource, type RangeSource, FileSink, FileSource, MemorySink, MemorySource } from './datasource/source.ts';
export { type FileInfo, type FileStore, LocalStore } from './datasource/store.ts';
