# Changelog

## 0.1.0

The first version, a port of Apache DataFusion 56.0.0:

- SQL with DataFusion's dialect, optimizer, plans, functions and messages, and the Spark functions.
- Typed DataFrames, SQL templates with parameters, functions and tables in TypeScript.
- Parquet (with encryption, bloom filters and page indexes), CSV, JSON, Arrow and Avro, compressed or not, to read and to write.
- Memory limits with spilling to disk, and queries that can be stopped.
- Worker threads for large queries.
- A command line like `datafusion-cli`.
