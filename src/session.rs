//! A session without those errors of DataFusion 56 that can be avoided.
//!
//! `tests/sql/session.rs` has queries for each of them. It fails as soon as DataFusion answers them
//! right, so that the code for this error can go.

mod correlated;
mod functions;
mod keys;
mod order;
mod partitions;
mod refused;
mod samples;
mod set_operations;
mod statement;
mod totals;
mod using;
mod values;

use std::sync::Arc;

use ::datafusion::common::NullEquality;
use ::datafusion::common::config::ConfigOptions;
use ::datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use ::datafusion::error::Result as DfResult;
use ::datafusion::execution::SessionStateBuilder;
use ::datafusion::logical_expr::{Expr, JoinType, LogicalPlan};
use ::datafusion::optimizer::{
    Analyzer, AnalyzerRule, ApplyOrder, Optimizer, OptimizerConfig, OptimizerRule,
};
use ::datafusion::physical_optimizer::PhysicalOptimizerRule;
use ::datafusion::physical_optimizer::optimizer::{
    ConfigOnlyContext, PhysicalOptimizer, PhysicalOptimizerContext,
};
use ::datafusion::physical_plan::ExecutionPlan;
use ::datafusion::physical_plan::aggregates::AggregateExec;
use ::datafusion::physical_plan::sorts::sort::SortExec;
use ::datafusion::prelude::{SessionConfig, SessionContext};

use self::correlated::Decorrelate;
use self::keys::{LeaveOutAddedGroups, RightKeys, WithRightKeys};
use self::order::RightOrders;
use self::partitions::FewerPartitions;
use self::refused::{KeepOnError, SecondTry};
use self::samples::Samples;
use self::set_operations::{CountEqualRows, MarkOtherJoins, RefuseLostRows};
pub use self::statement::create_logical_plan;
use self::totals::CompareTotals;
use self::using::MergedColumns;
use self::values::{RightConversions, RightValues};
use super::exec::ProtiumExec;

/// A session with this configuration in which DataFusion 56 gives fewer wrong answers, and
/// [`ProtiumExec`](crate::ProtiumExec) skips more. It avoids these errors:
///
/// - If the result of a `GROUP BY` is joined and grouped again, a later `GROUP BY` or `ORDER BY`
///   ignores columns, `DISTINCT` does nothing, joins lose rows, and window functions count too few
///   rows. See <https://github.com/apache/datafusion/issues/27112>.
/// - `ORDER BY n, k` ignores `k` in some queries if the rows are in the order of `n` already.
/// - Nulls match in `a = b` if the query also has a join with `IS NOT DISTINCT FROM`. See
///   <https://github.com/apache/datafusion/issues/25704> and
///   <https://github.com/apache/datafusion/issues/27215>.
/// - A condition without columns, such as `0 < (SELECT count(*) FROM t)`, does not remove the row
///   of an aggregate without `GROUP BY`. See
///   <https://github.com/apache/datafusion/issues/26545>.
/// - Window functions with `ROWS` do not count all rows if the query has a `LIMIT`. See
///   <https://github.com/apache/datafusion/issues/27457>.
/// - `GROUP BY` with `ORDER BY` and `LIMIT` returns the wrong groups if a number is `NaN`.
/// - The sum of a constant column after a join is the one from before the join. See
///   <https://github.com/apache/datafusion/pull/28730>.
/// - An aggregate with `FILTER` over the result of another aggregate returns that result. See
///   <https://github.com/apache/datafusion/pull/27307>.
/// - Subqueries that use columns from outside take another column with the same name, and forget
///   conditions after `HAVING`. See <https://github.com/apache/datafusion/issues/28751>.
/// - `INTERSECT ALL` and `EXCEPT ALL` do not count equal rows, and `TABLESAMPLE` reads all rows.
/// - `UNION` in a recursive query loses rows if several columns are texts, or several are true or
///   false. The session reports those queries and checks for nulls in the inputs when several
///   keys can be null.
/// - An anti join with the same table twice can push a filter to the wrong side of an outer join.
/// - A condition of a join is forgotten if one side of it becomes a constant, such as
///   `b.flag = (c.x IS NULL)` with `WHERE c.x > 0`.
/// - Queries with several joins can wait for ever if a scan uses the filters of the joins. See
///   <https://github.com/apache/datafusion/issues/28034>.
/// - `ORDER BY` with `max`, `min` or `count` as a window function does not sort, and neither do some
///   joins of two sorted subqueries. See <https://github.com/apache/datafusion/issues/27422>
///   and <https://github.com/apache/datafusion/issues/25052>.
/// - `count(*) OVER ()` next to another window function counts only the rows of a `LIMIT`. See
///   <https://github.com/apache/datafusion/issues/26617>.
/// - `AT TIME ZONE` does not change the time. See
///   <https://github.com/apache/datafusion/issues/25941>.
/// - `price = 99999.99` does not find this price in a column of decimals, and
///   `coalesce(price, 99999.99)` is another number. See
///   <https://github.com/apache/datafusion/issues/28053>. Numbers with more than 15 digits are an
///   error next to decimals and texts, unless they are in quotes. The same rules apply to
///   decimal fields of tuples in `IN` and `NOT IN`. In `round(price * 0.5, 2)`, cast the literal
///   to a decimal or the price to a double to choose how to multiply.
/// - A fractional `RANGE` is rounded to the scale of a decimal sort key.
/// - `stop - start <= INTERVAL '3 days'` finds longer times too. See
///   <https://github.com/apache/datafusion/issues/26671>. Intervals are compared by their length
///   here, and a month has 30 days.
/// - `RANGE 7 PRECEDING` over dates means 7 months, and a condition such as
///   `shipped - ordered > 3` fails.
/// - `path ~ 'C:\\'` finds paths without the backslash. See
///   <https://github.com/apache/datafusion/issues/26924>.
///
/// For this it turns off the options `optimizer.enable_join_dynamic_filter_pushdown`,
/// `optimizer.enable_leaf_expression_pushdown`, `optimizer.enable_topk_aggregation`,
/// `optimizer.enable_window_limits` and `sql_parser.map_string_types_to_utf8view`, turns on
/// `sql_parser.collect_spans`, sets `execution.time_zone` to `+00:00` if it is not set, and changes
/// the rules of the optimizer. Rules that you add to the session are not changed.
///
/// Use [`create_logical_plan`] for piped aggregates. The first error can still occur in
/// `WITH … AS MATERIALIZED` and in data frames:
/// `DataFrame::aggregate` adds columns that do not depend on the others, and it can leave out one
/// that is not used later. Write such a query in SQL, with a subquery in `FROM`.
///
/// Only without the filters of joins, `ORDER BY` with `LIMIT`, `min` and `max` tell a
/// [`ProtiumExec`](crate::ProtiumExec) while it reads which rows they still need.
///
/// With more than 16 CPUs, queries that read few rows have fewer partitions than there are CPUs,
/// because that is faster. They have as many as you want if the option
/// `execution.target_partitions` is another number than that of the CPUs.
pub fn session_context(mut config: SessionConfig) -> SessionContext {
    let options = config.options_mut();
    options.optimizer.enable_join_dynamic_filter_pushdown = false;
    options.optimizer.enable_leaf_expression_pushdown = false;
    options.optimizer.enable_topk_aggregation = false;
    options.optimizer.enable_window_limits = false;
    options.sql_parser.collect_spans = true;
    options.sql_parser.map_string_types_to_utf8view = false;
    if options.execution.time_zone.is_none() {
        options.execution.time_zone = "+00:00".parse().ok();
    }
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_relation_planners(vec![
            Arc::new(RightKeys),
            Arc::new(Samples),
            Arc::new(MergedColumns),
        ])
        .with_analyzer_rules(analyzer_rules())
        .with_optimizer_rules(logical_rules())
        .with_physical_optimizer_rules(physical_rules())
        .with_query_planner(Arc::new(FewerPartitions::new(SecondTry)))
        .build();
    SessionContext::new_with_state(state)
}

fn analyzer_rules() -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    let mut rules = Analyzer::new().rules;
    // The rule for `grouping(price < 10.5)` has to find this group before it is changed.
    let conversion = rules.iter().position(|it| it.name() == "type_coercion");
    rules.insert(conversion.unwrap_or_default(), Arc::new(RightValues));
    rules.insert(0, Arc::new(LeaveOutAddedGroups));
    rules.push(Arc::new(RightConversions));
    rules.push(Arc::new(RightKeys));
    rules.push(Arc::new(RefuseLostRows));
    rules
}

fn logical_rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let mut rules = Optimizer::new().rules;
    // `= ANY` and the like have to be `EXISTS` before, and `EXISTS` not a join yet.
    let decorrelation = |rule: &Arc<dyn OptimizerRule + Send + Sync>| {
        rule.name() == "decorrelate_predicate_subquery"
    };
    if let Some(position) = rules.iter().position(decorrelation) {
        rules.insert(position, Arc::new(CompareTotals));
    }
    for rule in &mut rules {
        let is_wrong_for = match rule.name() {
            "decorrelate_lateral_join"
            | "decorrelate_predicate_subquery"
            | "scalar_subquery_to_join" => {
                *rule = Arc::new(Decorrelate(Arc::clone(rule)));
                continue;
            }
            "eliminate_cross_join" => has_inner_join_with_special_keys,
            "extract_equijoin_predicate" => is_join_with_equal_nulls,
            "push_down_filter" => must_keep_filter,
            "eliminate_duplicated_expr"
            | "eliminate_join"
            | "optimize_projections"
            | "replace_distinct_aggregate" => {
                *rule = Arc::new(WithRightKeys(Arc::clone(rule)));
                continue;
            }
            "common_sub_expression_eliminate"
            | "optimize_unions"
            | "single_distinct_aggregation_to_group_by" => {
                *rule = Arc::new(KeepOnError(Arc::clone(rule)));
                continue;
            }
            _ => continue,
        };
        *rule = Arc::new(Except {
            rule: Arc::clone(rule),
            is_wrong_for,
        });
    }
    rules.insert(0, Arc::new(CountEqualRows));
    rules.push(Arc::new(MarkOtherJoins));
    rules
}

/// A rule that is not applied to the parts of a plan for which it is wrong.
#[derive(Debug)]
struct Except {
    rule: Arc<dyn OptimizerRule + Send + Sync>,
    is_wrong_for: fn(&LogicalPlan) -> DfResult<bool>,
}

impl OptimizerRule for Except {
    fn name(&self) -> &str {
        self.rule.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.rule.apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> DfResult<Transformed<LogicalPlan>> {
        if (self.is_wrong_for)(&plan)? {
            return Ok(Transformed::no(plan));
        }
        self.rule.rewrite(plan, config)
    }
}

/// Such a join has the keys of `IS NOT DISTINCT FROM`. The rule would add those of `=` to them.
fn is_join_with_equal_nulls(plan: &LogicalPlan) -> DfResult<bool> {
    Ok(
        matches!(plan, LogicalPlan::Join(join) if join.null_equality == NullEquality::NullEqualsNull),
    )
}

/// The rule compares nulls in all joins of a query as in the last one, and forgets a key such as
/// `true = t.x`, which has a column on one side only.
fn has_inner_join_with_special_keys(plan: &LogicalPlan) -> DfResult<bool> {
    let is_special =
        |(left, right): &(Expr, Expr)| !left.any_column_refs() || !right.any_column_refs();
    any_part(plan, |part| {
        matches!(part, LogicalPlan::Join(join)
            if join.join_type == JoinType::Inner
                && (join.null_equality == NullEquality::NullEqualsNull
                    || join.on.iter().any(is_special)))
    })
}

fn any_part(plan: &LogicalPlan, is_it: impl Fn(&LogicalPlan) -> bool) -> DfResult<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|part| {
        found = is_it(part);
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

/// An aggregate without `GROUP BY`, or with a total from `ROLLUP`, has a row for no input too. So
/// the rule must not apply a condition on its result to its input.
fn must_keep_filter(plan: &LogicalPlan) -> DfResult<bool> {
    let LogicalPlan::Filter(filter) = plan else {
        return Ok(false);
    };
    let mut input = &filter.input;
    while let LogicalPlan::Filter(filter) = input.as_ref() {
        input = &filter.input;
    }
    // A predicate on a key can reach the wrong copy of a table, turning an earlier
    // outer join into an inner join. Keep it above an anti join with overlapping names.
    if let LogicalPlan::Join(join) = input.as_ref()
        && join.join_type == JoinType::LeftAnti
    {
        return Ok(join.right.schema().iter().any(|(table, field)| {
            table.is_some_and(|name| {
                join.left
                    .schema()
                    .has_column_with_qualified_name(name, field.name())
            })
        }));
    }
    Ok(matches!(
        input.as_ref(),
        LogicalPlan::Aggregate(aggregate)
            if matches!(aggregate.group_expr[..], [] | [Expr::GroupingSet(_)])
    ))
}

fn physical_rules() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    let mut rules = PhysicalOptimizer::new().rules;
    for rule in &mut rules {
        if rule.name() == "aggregate_statistics" {
            *rule = Arc::new(OwnStatistics(Arc::clone(rule)));
        }
    }
    // This rule leaves out sorts.
    if let Some(place) = rules
        .iter()
        .position(|rule| rule.name() == "EnsureRequirements")
    {
        rules.insert(place, Arc::new(RightOrders));
    }
    // This rule asks the scans for the order of a sort.
    if let Some(place) = rules.iter().position(|rule| rule.name() == "PushdownSort") {
        rules.insert(place, Arc::new(TellLimits));
    }
    rules
}

/// Tells every scan of a file how many rows the next sort above it keeps.
#[derive(Debug)]
struct TellLimits;

impl PhysicalOptimizerRule for TellLimits {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(tell_limit(plan, None)?.data)
    }

    fn name(&self) -> &str {
        "tell_limits"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn tell_limit(
    plan: Arc<dyn ExecutionPlan>,
    limit: Option<usize>,
) -> DfResult<Transformed<Arc<dyn ExecutionPlan>>> {
    if let (Some(scan), Some(limit)) = (plan.downcast_ref::<ProtiumExec>(), limit) {
        let scan = scan.clone().with_sort_limit(limit);
        return Ok(Transformed::yes(Arc::new(scan)));
    }
    let limit = match plan.is::<SortExec>() {
        true => plan.fetch(),
        false => limit,
    };
    plan.map_children(|child| tell_limit(child, limit))
}

/// Answers an aggregate from statistics only if they are its own.
///
/// DataFusion takes the statistics of the input of a join for those of its result, and the answer
/// of the next aggregate without `FILTER` for the one of an aggregate with it.
#[derive(Debug)]
struct OwnStatistics(Arc<dyn PhysicalOptimizerRule + Send + Sync>);

impl PhysicalOptimizerRule for OwnStatistics {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let is_misleading = |part: &Arc<dyn ExecutionPlan>| {
            let aggregate = part.downcast_ref::<AggregateExec>();
            part.name().ends_with("JoinExec")
                || aggregate.is_some_and(|it| it.filter_expr().iter().any(Option::is_some))
        };
        if !plan.exists(|part| Ok(is_misleading(part)))? {
            return self.0.optimize_with_context(plan, context);
        }
        let plan = plan.map_children(|child| {
            let child = self.optimize_with_context(child, context)?;
            Ok(Transformed::yes(child))
        })?;
        Ok(plan.data)
    }

    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }
}
