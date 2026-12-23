import type { AnalyzerRule } from './analyzer.ts';
import type { OptimizerRule } from './rule.ts';

/** Steps every plan goes through, in order. */
export const analyzerRules: readonly AnalyzerRule[] = [
  // todo resolve_grouping_function
  // todo type_coercion
  // todo resolve_lambda_variables
];
/** Rules in the order they run in each pass. The order matters: it is DataFusion's. */
export const optimizerRules: readonly OptimizerRule[] = [
  // todo rewrite_set_comparison
  // todo optimize_unions
  // todo unions_to_filter
  // todo simplify_expressions
  // todo replace_distinct_aggregate
  // todo eliminate_join
  // todo decorrelate_predicate_subquery
  // todo scalar_subquery_to_join
  // todo decorrelate_lateral_join
  // todo extract_equijoin_predicate
  // todo eliminate_duplicated_expr
  // todo eliminate_filter
  // todo eliminate_cross_join
  // todo eliminate_limit
  // todo propagate_empty_relation
  // todo filter_null_join_keys
  // todo eliminate_outer_join
  // todo push_down_limit
  // todo push_down_filter
  // todo eliminate_aggregate_distinct
  // todo single_distinct_aggregation_to_group_by
  // todo eliminate_group_by_constant
  // todo common_sub_expression_eliminate
  // todo extract_leaf_expressions
  // todo push_down_leaf_projections
  // todo optimize_projections
];
