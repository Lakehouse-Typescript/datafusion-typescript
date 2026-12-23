import type { AnalyzerRule } from './analyzer.ts';
import { eliminateCommonExpressions } from './common-expressions.ts';
import { eliminateAggregateDistinct, replaceDistinctAggregate, singleDistinctToGroupBy } from './distinct.ts';
import { eliminateDuplicatedExpr, eliminateFilter, eliminateGroupByConstant, eliminateLimit } from './eliminate.ts';
import { propagateEmptyRelation } from './empty.ts';
import { eliminateJoin } from './eliminate-join.ts';
import { eliminateCrossJoin, eliminateOuterJoin, extractEquijoinPredicate, filterNullJoinKeys } from './joins.ts';
import { decorrelateLateralJoin } from './lateral.ts';
import { extractLeafExpressions, pushDownLeafProjections } from './leaf-expressions.ts';
import { optimizeProjections } from './optimize-projections.ts';
import { resolveLambdaVariables } from './lambda-variables.ts';
import { resolveGrouping } from './resolve-grouping.ts';
import { pushDownFilter } from './push-down-filter.ts';
import { pushDownLimit } from './push-down-limit.ts';
import type { OptimizerRule } from './rule.ts';
import { decorrelatePredicateSubquery, scalarSubqueryToJoin } from './subqueries.ts';
import { rewriteSetComparison } from './set-comparison.ts';
import { simplifyExpressions } from './simplify/index.ts';
import { typeCoercion } from './type-coercion.ts';
import { optimizeUnions, unionsToFilter } from './unions.ts';

/** Steps every plan goes through, in order. */
export const analyzerRules: readonly AnalyzerRule[] = [
  resolveGrouping,
  typeCoercion,
  resolveLambdaVariables,
];
/** Rules in the order they run in each pass. The order matters: it is DataFusion's. */
export const optimizerRules: readonly OptimizerRule[] = [
  rewriteSetComparison,
  optimizeUnions,
  unionsToFilter,
  simplifyExpressions,
  replaceDistinctAggregate,
  eliminateJoin,
  decorrelatePredicateSubquery,
  scalarSubqueryToJoin,
  decorrelateLateralJoin,
  extractEquijoinPredicate,
  eliminateDuplicatedExpr,
  eliminateFilter,
  eliminateCrossJoin,
  eliminateLimit,
  propagateEmptyRelation,
  filterNullJoinKeys,
  eliminateOuterJoin,
  pushDownLimit,
  pushDownFilter,
  eliminateAggregateDistinct,
  singleDistinctToGroupBy,
  eliminateGroupByConstant,
  eliminateCommonExpressions,
  extractLeafExpressions,
  pushDownLeafProjections,
  optimizeProjections,
];
