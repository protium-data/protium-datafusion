//! Subqueries that use columns from outside of them.

use std::collections::BTreeSet;
use std::sync::Arc;

use ::datafusion::common::alias::AliasGenerator;
use ::datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use ::datafusion::common::{Column, NullEquality, Spans};
use ::datafusion::error::Result as DfResult;
use ::datafusion::logical_expr::utils::{conjunction, split_conjunction, split_conjunction_owned};
use ::datafusion::logical_expr::{
    Aggregate, BinaryExpr, Distinct, Expr, Filter, Join, JoinType, LogicalPlan, Operator,
    Projection, Subquery, Window, binary_expr, ident,
};
use ::datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use super::totals::has_subqueries;

/// Applies a rule that turns subqueries into joins only where the result is right.
///
/// The rule moves conditions on columns from outside, such as `t.x = outer.y`, out of the subquery.
/// Where it fails, this type first moves them up in the subquery and gives new names to the columns
/// that they compare. It avoids these errors of the rule:
///
/// - It finds the column `t.x` by its name only, and takes another one with the same name. See
///   <https://github.com/apache/datafusion/issues/28751>. For `(x, y) IN (SELECT a.k, b.k …)` it
///   compares both with `a.k`.
/// - It does not find columns above a join of the subquery.
/// - It groups by the columns of a condition such as `t.x + 1 = outer.y` and not by `t.x + 1`.
/// - An aggregate without `GROUP BY` disturbs it also where nothing comes from outside: it gives up
///   for `IN`, and returns too many rows for `LATERAL`. See
///   <https://github.com/apache/datafusion/issues/28018> and
///   <https://github.com/apache/datafusion/issues/27800>.
/// - It forgets conditions of `JOIN LATERAL ... ON` that are already keys of the join.
/// - It returns wrong rows for some subqueries with `HAVING` or, after `LATERAL`, `DISTINCT`. These
///   are an error instead.
#[derive(Debug)]
pub(super) struct Decorrelate(pub(super) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for Decorrelate {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.0.apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> DfResult<Transformed<LogicalPlan>> {
        let lateral = match &plan {
            LogicalPlan::Join(join) if is_lateral(&join.right) => Some(join.join_type),
            _ => None,
        };
        let plan = match plan {
            LogicalPlan::Join(join) if lateral.is_some() => {
                LogicalPlan::Join(with_keys_as_filter(join))
            }
            plan if has_subqueries(&plan)? => {
                let rename = |part: LogicalPlan| part.map_expressions(with_unique_names);
                let plan = plan.map_subqueries(|it| it.transform_down_with_subqueries(rename))?;
                rename(plan.data)?.data
            }
            plan => return self.0.rewrite(plan, config),
        };
        let mut has_wrong_rows = false;
        let mut is_misleading = false;
        let as_written = map_subqueries(plan.clone(), |subquery| {
            has_wrong_rows |= Above::default().joins_wrong_rows(&subquery, lateral);
            is_misleading |= has_misleading_names(&subquery)?;
            hide_independent(subquery)
        })?;
        if has_wrong_rows {
            return Ok(Transformed::no(plan));
        }
        let mut first = Ok(Transformed::no(plan.clone()));
        if !is_misleading {
            first = self.0.rewrite(as_written.data, config);
        }
        if !self.is_done(&first)? {
            let names = config.alias_generator();
            let raised =
                map_subqueries(plan.clone(), |subquery| raise_conditions(subquery, names))?;
            let second = self.0.rewrite(raised.data, config);
            if self.is_done(&second)? {
                first = second;
            }
        }
        match first {
            Ok(result) if result.transformed => show(result.data),
            // After an error too: the plan can become simpler before the rule gets it again.
            _ => Ok(Transformed::no(plan)),
        }
    }
}

impl Decorrelate {
    /// Whether joins have replaced the subqueries. The rule says so also if it changed nothing, or if
    /// a join compares a column that its inputs do not have.
    fn is_done(&self, result: &DfResult<Transformed<LogicalPlan>>) -> DfResult<bool> {
        let plan = match result {
            Ok(result) if result.transformed => &result.data,
            _ => return Ok(false),
        };
        // The values are for another rule. DataFusion computes those that use nothing from outside.
        let is_for_values = self.0.name() == "scalar_subquery_to_join";
        let mut is_done = true;
        plan.apply_expressions(|expr| {
            expr.apply(|part| {
                is_done &= match part {
                    Expr::ScalarSubquery(value) => {
                        !is_for_values || value.outer_ref_columns.is_empty()
                    }
                    Expr::Exists(_) | Expr::InSubquery(_) => is_for_values,
                    _ => true,
                };
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(is_done && has_all_columns(plan)?)
    }
}

/// Whether the inputs of all joins have the columns that they compare.
fn has_all_columns(plan: &LogicalPlan) -> DfResult<bool> {
    let mut has_all = true;
    plan.apply(|part| {
        if let LogicalPlan::Join(join) = part {
            let schemas = [join.left.schema(), join.right.schema()];
            let has_column = |column: &&Column| schemas.iter().any(|it| it.has_column(column));
            let mut columns = join.filter.iter().flat_map(Expr::column_refs);
            has_all &= columns.all(|it| has_column(&it));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(has_all)
}

fn is_lateral(input: &LogicalPlan) -> bool {
    match input {
        LogicalPlan::Subquery(_) => true,
        LogicalPlan::SubqueryAlias(alias) => is_lateral(&alias.input),
        _ => false,
    }
}

fn with_keys_as_filter(mut join: Join) -> Join {
    let equals = match join.null_equality {
        NullEquality::NullEqualsNothing => Operator::Eq,
        NullEquality::NullEqualsNull => Operator::IsNotDistinctFrom,
    };
    let keys = std::mem::take(&mut join.on).into_iter();
    let keys = keys.map(|(left, right)| binary_expr(left, equals, right));
    join.filter = conjunction(keys.chain(join.filter.take()));
    join
}

/// What a subquery does with the rows of one of its parts.
#[derive(Clone, Default)]
struct Above {
    has_condition: bool,
    /// Whether a condition uses columns from outside.
    compares_outer: bool,
    /// For everything that removes equal rows, the columns of the part that it compares.
    distinct: Vec<BTreeSet<Column>>,
}

impl Above {
    /// Whether the rule would return wrong rows, whatever the names of the columns are.
    fn joins_wrong_rows(mut self, part: &LogicalPlan, lateral: Option<JoinType>) -> bool {
        if part.all_out_ref_exprs().is_empty() {
            return false;
        }
        let mut found = false;
        match part {
            LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty() => {
                // The rule cannot tell a total that `HAVING` removes from one without rows. This
                // makes no difference if the join returns nulls for both.
                let returns_nulls = lateral == Some(JoinType::Left) && !self.compares_outer;
                found = self.has_condition && !returns_nulls;
            }
            LogicalPlan::Aggregate(aggregate) => {
                if aggregate.aggr_expr.is_empty() {
                    self.add_distinct(part);
                }
                self.rename(part, &aggregate.group_expr);
            }
            LogicalPlan::Distinct(_) => self.add_distinct(part),
            LogicalPlan::Projection(projection) => self.rename(part, &projection.expr),
            LogicalPlan::SubqueryAlias(alias) => {
                let columns = alias.input.schema().columns().into_iter();
                self.rename(part, &columns.map(Expr::Column).collect::<Vec<_>>());
            }
            LogicalPlan::Filter(filter) => {
                let conditions = split_conjunction(&filter.predicate).into_iter();
                let (equal, others) = conditions
                    .filter(|it| it.contains_outer())
                    .partition::<Vec<_>, _>(|it| compares_one_value(it));
                self.has_condition = true;
                self.compares_outer |= !equal.is_empty() || !others.is_empty();
                // Equal rows remain for each value of a column that is compared but not returned.
                let has_one_value = |column| equal.iter().any(|it| is_column_equal(it, column));
                found = lateral.is_some()
                    && others.iter().flat_map(|it| it.column_refs()).any(|column| {
                        let is_returned = self.distinct.iter().all(|it| it.contains(column));
                        !is_returned && !has_one_value(column)
                    });
            }
            _ => {}
        }
        let mut inputs = part.inputs().into_iter();
        found || inputs.any(|input| self.clone().joins_wrong_rows(input, lateral))
    }

    fn add_distinct(&mut self, part: &LogicalPlan) {
        let columns = part.schema().columns();
        self.distinct.push(columns.into_iter().collect());
    }

    /// Goes on below a part with the columns `inputs`.
    fn rename(&mut self, part: &LogicalPlan, inputs: &[Expr]) {
        let names = part.schema().columns();
        for columns in &mut self.distinct {
            let compared = names.iter().zip(inputs);
            let compared = compared.filter(|(name, _)| columns.contains(name));
            let compared = compared.filter_map(|(_, input)| as_column(input));
            *columns = compared.cloned().collect();
        }
    }
}

fn as_column(part: &Expr) -> Option<&Column> {
    match part {
        Expr::Alias(alias) => as_column(&alias.expr),
        part => part.try_as_col(),
    }
}

/// Changes the subqueries in the expressions of a plan or after `LATERAL`, and those inside of them.
fn map_subqueries(
    plan: LogicalPlan,
    mut change: impl FnMut(LogicalPlan) -> DfResult<Transformed<LogicalPlan>>,
) -> DfResult<Transformed<LogicalPlan>> {
    let mut change = |part| match part {
        LogicalPlan::Subquery(_) => change(part),
        part => Ok(Transformed::no(part)),
    };
    match plan {
        LogicalPlan::Join(join) if is_lateral(&join.right) => {
            let mut inputs = 0;
            LogicalPlan::Join(join).map_children(|input| {
                inputs += 1;
                match inputs {
                    1 => Ok(Transformed::no(input)),
                    _ => input.transform_up_with_subqueries(&mut change),
                }
            })
        }
        plan => plan.map_subqueries(|part| part.transform_up_with_subqueries(&mut change)),
    }
}

/// Gives names to the columns of `(x, y) IN (SELECT a.k, b.k …)` that are all different.
fn with_unique_names(expr: Expr) -> DfResult<Transformed<Expr>> {
    expr.transform_down(|part| {
        let Expr::InSubquery(mut part) = part else {
            return Ok(Transformed::no(part));
        };
        let columns = part.subquery.subquery.schema().columns();
        let names: BTreeSet<_> = columns.iter().map(Column::name).collect();
        let has_twins = names.len() < columns.len();
        if has_twins {
            let columns = columns.into_iter().enumerate();
            let columns = columns.map(|(i, it)| Expr::Column(it).alias(format!("column{i}")));
            let input = Arc::clone(&part.subquery.subquery);
            let plan = Projection::try_new(columns.collect(), input)?;
            part.subquery.subquery = Arc::new(LogicalPlan::Projection(plan));
        }
        Ok(Transformed::new_transformed(
            Expr::InSubquery(part),
            has_twins,
        ))
    })
}

/// Hides the parts of a subquery that use nothing from outside.
fn hide_independent(subquery: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
    let subquery = subquery.map_children(|plan| {
        plan.transform_down(|part| {
            Ok(match part.all_out_ref_exprs().is_empty() {
                true => Transformed::new(hide(part)?, true, TreeNodeRecursion::Jump),
                false => Transformed::no(part),
            })
        })
    })?;
    Ok(Transformed::yes(subquery.data))
}

fn raise_conditions(
    subquery: LogicalPlan,
    names: &Arc<AliasGenerator>,
) -> DfResult<Transformed<LogicalPlan>> {
    subquery.map_children(|part| {
        let raised = Raised::new(part, names)?;
        Ok(Transformed::yes(raised.with_conditions()?))
    })
}

/// Whether the rule could take a wrong column for one that is compared with a column from outside.
fn has_misleading_names(subquery: &LogicalPlan) -> DfResult<bool> {
    let mut columns = BTreeSet::new();
    let mut compared = BTreeSet::new();
    let mut compares_computed = false;
    let mut has_groups = false;
    let mut unseen = Vec::new();
    subquery.apply_children(|plan| {
        plan.apply(|part| {
            let is_independent = part.all_out_ref_exprs().is_empty();
            let is_seen = !unseen.iter().any(|it| std::ptr::eq(*it, part));
            if is_seen || !is_independent {
                columns.extend(part.schema().columns());
            }
            if is_independent {
                return Ok(TreeNodeRecursion::Jump);
            }
            has_groups |= matches!(part, LogicalPlan::Aggregate(_) | LogicalPlan::Distinct(_));
            match part {
                LogicalPlan::Filter(filter) => {
                    let conditions = split_conjunction(&filter.predicate).into_iter();
                    for condition in conditions.filter(|it| it.contains_outer()) {
                        name_compared(condition.clone(), |part| {
                            compared.extend(part.column_refs().into_iter().cloned());
                            compares_computed |= !matches!(part, Expr::Column(_));
                            part
                        })?;
                    }
                }
                // No condition above can use the other side of `INTERSECT` or `EXCEPT`.
                LogicalPlan::Join(join)
                    if matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti) =>
                {
                    unseen.push(join.right.as_ref());
                }
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })
    })?;
    let has_twin = |it: &Column| columns.iter().any(|c| c.name == it.name && c != it);
    Ok(has_groups && compares_computed || compared.iter().any(has_twin))
}

/// Replaces the parts of a condition that use only columns of the subquery.
fn name_compared(condition: Expr, mut name: impl FnMut(Expr) -> Expr) -> DfResult<Expr> {
    let condition = condition.transform_down(|part| {
        if part.contains_outer() {
            return Ok(Transformed::no(part));
        }
        let part = match part.any_column_refs() {
            true => name(part),
            false => part,
        };
        Ok(Transformed::new(part, true, TreeNodeRecursion::Jump))
    })?;
    Ok(condition.data)
}

/// The rules do not look into a [`LogicalPlan::Subquery`] inside of a subquery.
fn hide(part: LogicalPlan) -> DfResult<LogicalPlan> {
    let columns = part.schema().columns();
    let hidden = LogicalPlan::Subquery(Subquery {
        subquery: Arc::new(part),
        outer_ref_columns: Vec::new(),
        spans: Spans::new(),
    });
    // The rule for `IN` asks the first part of the subquery for the names of its columns.
    match columns.is_empty() {
        true => Ok(hidden),
        false => project(columns, hidden),
    }
}

fn show(plan: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
    let plan = plan.transform_down_with_subqueries(|part| {
        part.map_children(|mut input| {
            let mut is_shown = false;
            while let LogicalPlan::Subquery(subquery) = &input
                && subquery.outer_ref_columns.is_empty()
            {
                input = LogicalPlan::clone(&subquery.subquery);
                is_shown = true;
            }
            Ok(Transformed::new_transformed(input, is_shown))
        })
    })?;
    Ok(Transformed::yes(plan.data))
}

fn project(columns: Vec<Column>, input: LogicalPlan) -> DfResult<LogicalPlan> {
    let columns = columns.into_iter().map(Expr::Column).collect();
    let projection = Projection::try_new(columns, Arc::new(input))?;
    Ok(LogicalPlan::Projection(projection))
}

/// A part of a subquery with the conditions on columns from outside moved up as far as possible.
struct Raised {
    plan: LogicalPlan,
    /// The columns of the part. The plan has more, which only the conditions use.
    columns: Vec<Column>,
    conditions: Vec<Expr>,
}

impl Raised {
    fn new(plan: LogicalPlan, names: &Arc<AliasGenerator>) -> DfResult<Self> {
        let columns = plan.schema().columns();
        if plan.all_out_ref_exprs().is_empty() {
            return Ok(Self {
                plan: hide(plan)?,
                columns,
                conditions: Vec::new(),
            });
        }
        let mut raises = inputs_to_raise_from(&plan).into_iter();
        if let LogicalPlan::Filter(filter) = plan {
            return Self::from_filter(filter, names);
        }
        let only_equal = matches!(plan, LogicalPlan::Aggregate(_) | LogicalPlan::Distinct(_));
        let partitions = match &plan {
            LogicalPlan::Window(window) => Some(partition_columns(window)),
            _ => None,
        };
        let mut conditions = Vec::new();
        let plan =
            plan.map_children(|input| {
                let mut input = Self::new(input, names)?;
                if raises.next() == Some(true) {
                    let (raised, others) = input.conditions.into_iter().partition::<Vec<_>, _>(
                        |it| match &partitions {
                            Some(columns) => uses_only(it, &input.plan, columns),
                            None => !only_equal || compares_one_value(it),
                        },
                    );
                    input.conditions = others;
                    input.columns.extend(compared_columns(&raised));
                    conditions.extend(raised);
                }
                Ok(Transformed::yes(input.with_conditions()?))
            })?;
        let compared = compared_columns(&conditions).into_iter().map(Expr::Column);
        let plan = match plan.data {
            LogicalPlan::Projection(mut projection) => {
                projection.expr.extend(compared);
                let projection = Projection::try_new(projection.expr, projection.input)?;
                LogicalPlan::Projection(projection)
            }
            LogicalPlan::Aggregate(mut aggregate) => {
                aggregate.group_expr.extend(compared);
                let Aggregate {
                    input,
                    group_expr,
                    aggr_expr,
                    ..
                } = aggregate;
                LogicalPlan::Aggregate(Aggregate::try_new(input, group_expr, aggr_expr)?)
            }
            LogicalPlan::SubqueryAlias(alias) => {
                for condition in &mut conditions {
                    *condition = name_compared(condition.clone(), |column| match column {
                        Expr::Column(it) => {
                            Expr::Column(Column::new(Some(alias.alias.clone()), it.name))
                        }
                        other => other,
                    })?;
                }
                LogicalPlan::SubqueryAlias(alias).recompute_schema()?
            }
            plan => plan.recompute_schema()?,
        };
        Ok(Self {
            plan,
            columns,
            conditions,
        })
    }

    fn from_filter(filter: Filter, names: &Arc<AliasGenerator>) -> DfResult<Self> {
        let input = Self::new(Arc::unwrap_or_clone(filter.input), names)?;
        let mut conditions = input.conditions;
        let mut compared = Vec::new();
        let mut others = Vec::new();
        for condition in split_conjunction_owned(filter.predicate) {
            if !condition.contains_outer() {
                others.push(condition);
                continue;
            }
            conditions.push(name_compared(condition, |part| {
                let name = names.next("__compared");
                compared.push(part.alias(&name));
                ident(name)
            })?);
        }
        let mut plan = input.plan;
        if let Some(others) = conjunction(others) {
            plan = LogicalPlan::Filter(Filter::try_new(others, Arc::new(plan))?);
        }
        let present = plan.schema().columns().into_iter().map(Expr::Column);
        let compared = present.chain(compared).collect();
        let plan = Projection::try_new(compared, Arc::new(plan))?;
        Ok(Self {
            plan: LogicalPlan::Projection(plan),
            columns: input.columns,
            conditions,
        })
    }

    fn with_conditions(self) -> DfResult<LogicalPlan> {
        let mut plan = self.plan;
        if let Some(conditions) = conjunction(self.conditions) {
            plan = LogicalPlan::Filter(Filter::try_new(conditions, Arc::new(plan))?);
        }
        match plan.schema().fields().len() == self.columns.len() {
            true => Ok(plan),
            false => project(self.columns, plan),
        }
    }
}

/// The inputs whose conditions have the same effect above the plan.
fn inputs_to_raise_from(plan: &LogicalPlan) -> Vec<bool> {
    if plan.contains_outer_reference() {
        return Vec::new();
    }
    match plan {
        LogicalPlan::Projection(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Window(_)
        | LogicalPlan::Distinct(Distinct::All(_)) => vec![true],
        LogicalPlan::Aggregate(aggregate) => {
            let mut groups = aggregate.group_expr.iter();
            let has_sets = groups.any(|group| matches!(group, Expr::GroupingSet(_)));
            vec![!aggregate.group_expr.is_empty() && !has_sets]
        }
        LogicalPlan::Join(join) => match join.join_type {
            JoinType::Inner => vec![true, true],
            JoinType::Full => vec![false, false],
            JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
                vec![true, false]
            }
            JoinType::Right | JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                vec![false, true]
            }
        },
        _ => Vec::new(),
    }
}

/// The columns that have one value in every partition of all window functions.
fn partition_columns(window: &Window) -> BTreeSet<Column> {
    let functions = window.window_expr.iter().map(|function| {
        let keys = match function {
            Expr::WindowFunction(function) => function.params.partition_by.as_slice(),
            _ => &[],
        };
        let columns = keys.iter().filter_map(Expr::try_as_col);
        columns.cloned().collect::<BTreeSet<_>>()
    });
    let common = functions.reduce(|a, b| a.intersection(&b).cloned().collect());
    common.unwrap_or_default()
}

/// Whether the parts that a condition compares are computed from these columns of the plan only.
fn uses_only(condition: &Expr, plan: &LogicalPlan, columns: &BTreeSet<Column>) -> bool {
    let is_computed_from = |compared: &&Column| match named_part(plan, compared) {
        Some(part) => part.column_refs().iter().all(|it| columns.contains(*it)),
        None => false,
    };
    condition.column_refs().iter().all(is_computed_from)
}

/// The part of a condition that got this name.
fn named_part<'a>(plan: &'a LogicalPlan, name: &Column) -> Option<&'a Expr> {
    match plan {
        LogicalPlan::Window(window) => named_part(&window.input, name),
        LogicalPlan::Projection(projection) => projection.expr.iter().find_map(|it| match it {
            Expr::Alias(alias) if alias.name == name.name => Some(alias.expr.as_ref()),
            _ => None,
        }),
        _ => None,
    }
}

/// Whether a condition holds for only one value from the subquery.
fn compares_one_value(condition: &Expr) -> bool {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = condition else {
        return false;
    };
    let are_separate = |a: &Expr, b: &Expr| !a.contains_outer() && !b.any_column_refs();
    matches!(op, Operator::Eq | Operator::IsNotDistinctFrom)
        && (are_separate(left, right) || are_separate(right, left))
}

/// Whether a condition says that the column is equal to a value from outside.
fn is_column_equal(condition: &Expr, column: &Column) -> bool {
    let Expr::BinaryExpr(BinaryExpr { left, right, .. }) = condition else {
        return false;
    };
    let is_same = |side: &Expr| side.try_as_col() == Some(column);
    compares_one_value(condition) && (is_same(left) || is_same(right))
}

fn compared_columns(conditions: &[Expr]) -> BTreeSet<Column> {
    let columns = conditions.iter().flat_map(Expr::column_refs);
    columns.cloned().collect()
}
