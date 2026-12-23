/* What `import ... from 'datafusion-typescript/engine'` gives: the parts of the engine, for those who add to it. */
export { type CatalogProvider, MemoryCatalog, MemorySchema, type SchemaProvider } from './catalog/catalog.ts';
export { MemTable, type MemTableOptions } from './catalog/memory.ts';
export type { FilterSupport, ScanRequest, TableProvider } from './catalog/provider.ts';
export { ListingTable, type ListingTableOptions } from './catalog/listing.ts';
export { StreamingTable, type StreamingTableOptions } from './catalog/streaming.ts';
export { ViewTable } from './catalog/view.ts';
export { FairSpillPool, GreedyMemoryPool, type MemoryPool, MemoryReservation, TrackingPool, UnboundedMemoryPool } from './exec/memory.ts';
export { DataSourceExec, type DataSource, MemorySource as BatchSource } from './exec/source.ts';
export { type PartitionStream, StreamingTableExec, type StreamingOptions } from './exec/stream.ts';
export { FunctionRegistry, type FunctionTable, type TableFunction } from './functions/registry.ts';
export type {
  Accumulator, AggregateArgs, AggregateFunction, CallContext, FunctionDoc, FunctionSession, HigherOrderFunction, ReturnArgs, ScalarFunction, SyntaxFunctions, WindowArgs, WindowEvaluator, WindowFunction, WindowPartition, WindowRows,
} from './functions/types.ts';
export * as signature from './functions/signature.ts';
export * as plans from './logical/builder.ts';
export * as exprs from './logical/expr.ts';
export * as nodes from './logical/plan.ts';
export type { Expr as LogicalExpr } from './logical/expr.ts';
export type { LogicalPlan } from './logical/plan.ts';
export { DFSchema, type QualifiedField, TableRef } from './logical/schema.ts';
export { analyzePlan, optimizePlan } from './optimizer/index.ts';
export { type DisplayFormat, ExecutionPlan, PlanProperties, TaskContext, planText } from './physical/plan.ts';
export { EquivalenceProperties } from './physical/equivalence.ts';
export type { Distribution, Partitioning } from './physical/partitioning.ts';
export type { PhysicalExpr } from './physical/expr.ts';
export type { ColumnStatistics, Statistics } from './physical/statistics.ts';
export { Config, type SettingEntry, type SettingKey } from './session/config.ts';
export { Engine } from './session/engine.ts';
export { SessionState, type VariableProvider } from './session/state.ts';
export type { Statement } from './sql/ast.ts';
export { Parser } from './sql/parser.ts';
