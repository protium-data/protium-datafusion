//! `INTERSECT ALL` and `EXCEPT ALL` that count equal rows, and `UNION` in recursive queries.

use std::sync::Arc;

use ::datafusion::arrow::datatypes::DataType;
use ::datafusion::common::config::ConfigOptions;
use ::datafusion::common::tree_node::Transformed;
use ::datafusion::common::{Column, ExprSchema, NullEquality, UnnestOptions, plan_err};
use ::datafusion::error::Result as DfResult;
use ::datafusion::functions::expr_fn::coalesce;
use ::datafusion::functions_aggregate::expr_fn::{array_agg, count};
use ::datafusion::functions_nested::expr_fn::{array_repeat, array_slice, range};
use ::datafusion::logical_expr::{
    Aggregate, Distinct, Expr, Join, JoinConstraint, JoinType, LogicalPlan, LogicalPlanBuilder,
    cast, col, lit, when,
};
use ::datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter;
use ::datafusion::optimizer::{AnalyzerRule, ApplyOrder, OptimizerConfig, OptimizerRule};

use super::functions::require_non_null;

/// How many copies of a row are made at once.
const CHUNK: i64 = 8192;

/// Counts the equal rows for `INTERSECT ALL` and `EXCEPT ALL`.
///
/// DataFusion plans them as a join that asks only whether the right input has an equal row. This
/// rule groups the equal rows of both inputs, joins the groups, and repeats every row as often as
/// the two counts say.
///
/// A join with `IS NOT DISTINCT FROM` for all columns gets the same form as those joins later, but
/// has to keep its meaning. So this must be the first rule, and [`MarkOtherJoins`] the last one.
#[derive(Debug)]
pub(super) struct CountEqualRows;

impl OptimizerRule for CountEqualRows {
    fn name(&self) -> &str {
        "count_equal_rows"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> DfResult<Transformed<LogicalPlan>> {
        let join = match plan {
            LogicalPlan::Join(join) if compares_all_columns(&join) => join,
            plan => return Ok(Transformed::no(plan)),
        };
        // This is how DataFusion plans INTERSECT and EXCEPT without ALL.
        if matches!(join.left.as_ref(), LogicalPlan::Distinct(Distinct::All(_))) {
            return Ok(Transformed::yes(mark(join)));
        }
        // PREPARE applies the rules before both sides have the same types.
        let schema = Arc::clone(&join.schema);
        match TypeCoercionRewriter::new(&schema).coerce_join(join)? {
            LogicalPlan::Join(join) => count_equal_rows(join, config).map(Transformed::yes),
            plan => Ok(Transformed::no(plan)),
        }
    }
}

fn count_equal_rows(join: Join, config: &dyn OptimizerConfig) -> DfResult<LogicalPlan> {
    let name = |name| config.alias_generator().next(name);
    let columns = join.left.schema().columns();
    let (left_count, right_count) = (name("__count"), name("__count"));
    let mut left_values = vec![count(lit(1)).alias(&left_count)];
    let right_values = vec![count(lit(1)).alias(&right_count)];
    let (mut left_groups, mut right_groups) = (Vec::new(), Vec::new());
    let (mut on, mut rows) = (Vec::new(), Vec::new());
    let (mut lists, mut results) = (Vec::new(), Vec::new());
    for ((left, right), column) in join.on.into_iter().zip(&columns) {
        let right_key = name("__key");
        right_groups.push(right.alias(&right_key));
        if let Expr::Column(_) = left {
            rows.push(left.clone());
            results.push(left.clone());
            left_groups.push(left.clone());
            on.push((left, col(right_key)));
            continue;
        }
        // The column has another type than the one for comparing it, in which different values can
        // be equal: '7' and '007' are the same number.
        let (left_key, values) = (name("__key"), name("__values"));
        left_values.push(array_agg(Expr::from(column.clone())).alias(&values));
        let mut value = col(&values);
        let field = join.left.schema().field_from_column(column)?;
        if !field.is_nullable() {
            // There is always a value, but DataFusion does not know it.
            rows.push(col(&left_key));
            let same = cast(col(&left_key), field.data_type().clone());
            value = coalesce(vec![value, same]);
        }
        results.push(value.alias_qualified(column.relation.clone(), &column.name));
        lists.push(Column::from_name(values));
        left_groups.push(left.alias(&left_key));
        on.push((col(left_key), col(right_key)));
    }
    let left = Aggregate::try_new(join.left, left_groups, left_values)?;
    let right = Aggregate::try_new(join.right, right_groups, right_values)?;
    let groups = Join::try_new(
        Arc::new(LogicalPlan::Aggregate(left)),
        Arc::new(LogicalPlan::Aggregate(right)),
        on,
        None,
        JoinType::Left,
        JoinConstraint::On,
        NullEquality::NullEqualsNull,
        false,
    )?;

    // The right count is null if the right input has no equal row.
    let (left, right) = (col(left_count), col(right_count));
    let copies = match join.join_type {
        JoinType::LeftAnti => {
            when(right.clone().is_null(), left.clone()).otherwise(left - right)?
        }
        _ => smaller(left, right)?,
    };
    let options = UnnestOptions::new().with_preserve_nulls(false);
    let groups = LogicalPlanBuilder::from(LogicalPlan::Join(groups));
    if !lists.is_empty() {
        let first = |list: &Column| {
            let values = Expr::from(list.clone());
            array_slice(values, lit(1_i64), copies.clone(), None).alias(&list.name)
        };
        rows.extend(lists.iter().map(first));
        return groups
            .project(rows)?
            .unnest_columns_with_options(lists, options)?
            .project(results)?
            .build();
    }
    let columns: Vec<_> = columns.into_iter().map(Expr::from).collect();
    let (total, start, copy) = (name("__copies"), name("__start"), name("__copy"));
    let starts = range(lit(0_i64), copies.clone(), lit(CHUNK)).alias(&start);
    let chunk = smaller(col(&total) - col(&start), lit(CHUNK))?;
    let chunk = array_repeat(lit(true), chunk).alias(&copy);
    groups
        .project(rows.into_iter().chain([copies.alias(total), starts]))?
        .unnest_column_with_options(start, options.clone())?
        .project(columns.iter().cloned().chain([chunk]))?
        .unnest_column_with_options(copy, options)?
        .project(columns)?
        .build()
}

/// `right` if one of them is null.
fn smaller(left: Expr, right: Expr) -> DfResult<Expr> {
    when(left.clone().lt(right.clone()), left).otherwise(right)
}

/// Marks the joins that [`CountEqualRows`] must leave alone when the rules are applied again.
#[derive(Debug)]
pub(super) struct MarkOtherJoins;

impl OptimizerRule for MarkOtherJoins {
    fn name(&self) -> &str {
        "mark_other_joins"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> DfResult<Transformed<LogicalPlan>> {
        Ok(match plan {
            LogicalPlan::Join(join) if compares_all_columns(&join) => Transformed::yes(mark(join)),
            plan => Transformed::no(plan),
        })
    }
}

/// DataFusion reads this number only in the joins for `NOT IN`.
fn mark(join: Join) -> LogicalPlan {
    LogicalPlan::Join(join.with_null_aware_value_keys(1))
}

/// Whether an unmarked join has the form of `INTERSECT ALL` or `EXCEPT ALL`.
fn compares_all_columns(join: &Join) -> bool {
    let left = join.left.schema().columns();
    let right = join.right.schema().columns();
    let columns = left.iter().zip(&right);
    matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
        && join.null_equality == NullEquality::NullEqualsNull
        && join.filter.is_none()
        && !join.null_aware
        && join.null_aware_value_keys == 0
        && join.on.len() == left.len()
        && join.on.len() == right.len()
        && (join.on.iter().zip(columns))
            .all(|(key, (left, right))| is_column(&key.0, left) && is_column(&key.1, right))
}

/// Whether `key` is `column`, also if it is converted to the type of the other side.
fn is_column(mut key: &Expr, column: &Column) -> bool {
    while let Expr::Cast(cast) = key {
        key = &cast.expr;
    }
    matches!(key, Expr::Column(it) if it == column)
}

/// Refuses a `UNION` in a recursive query that can lose rows.
///
/// DataFusion numbers the different rows, and drops a new one if its number is not the largest so
/// far. That happens after two rows with the same hash value. The one of a row with several texts
/// does not depend on their order: `('x', 'a', 'b')` and `('x', 'b', 'a')` have the same. Nor does
/// it for nulls. The working table can mark even a constant as nullable, so check both inputs
/// for actual nulls before DataFusion can discard a row.
#[derive(Debug)]
pub(super) struct RefuseLostRows;

impl AnalyzerRule for RefuseLostRows {
    fn name(&self) -> &str {
        "refuse_lost_rows"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        Ok(plan.transform_up_with_subqueries(check_union)?.data)
    }
}

fn check_union(plan: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
    let LogicalPlan::RecursiveQuery(mut query) = plan else {
        return Ok(Transformed::no(plan));
    };
    if !query.is_distinct {
        return Ok(Transformed::no(LogicalPlan::RecursiveQuery(query)));
    }
    let ignores_order = |data_type: &&DataType| {
        !data_type.is_primitive() && !matches!(data_type, DataType::Utf8View | DataType::BinaryView)
    };
    let others = query.schema.fields().iter().skip(1);
    let nullable = others.clone().filter(|field| field.is_nullable()).count();
    let others = others.map(|it| it.data_type()).filter(ignores_order);
    let (flags, texts): (Vec<_>, Vec<_>) = others.partition(|it| **it == DataType::Boolean);
    if flags.len() > 1 || texts.len() > 1 {
        return plan_err!(
            "UNION in a recursive query can lose rows if several columns are texts, or several \
             are true or false. Use UNION ALL if the recursion stops without removing duplicates, \
             or arrow_cast(column, 'Utf8View') for all texts if they are never null"
        );
    }
    if nullable < 2 {
        return Ok(Transformed::no(LogicalPlan::RecursiveQuery(query)));
    }
    query.static_term = check_nulls(query.static_term)?;
    query.recursive_term = check_nulls(query.recursive_term)?;
    Ok(Transformed::yes(LogicalPlan::RecursiveQuery(query)))
}

fn check_nulls(input: Arc<LogicalPlan>) -> DfResult<Arc<LogicalPlan>> {
    let keys = input
        .schema()
        .iter()
        .skip(1)
        .filter(|(_, field)| field.is_nullable())
        .map(|(table, field)| Expr::Column(Column::new(table.cloned(), field.name())).is_null());
    let Some(has_null) = keys.reduce(Expr::or) else {
        return Ok(input);
    };
    let plan = LogicalPlanBuilder::from(Arc::unwrap_or_clone(input))
        .filter(require_non_null(has_null))?
        .build()?;
    Ok(Arc::new(plan))
}
