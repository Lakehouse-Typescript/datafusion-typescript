import type { DFSchema } from './schema.ts';
export interface LogicalPlan { readonly schema: DFSchema; fingerprint(): string }
