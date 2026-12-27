//! Orders of rows that DataFusion 56 gets wrong. The development version has corrections.
//!
//! It leaves out a sort if it takes the rows for sorted, and it is wrong about that in three cases:
//!
//! - Rows in the order of a unique column `n` are in the order of `n, k` too. It knows the unique
//!   columns by their places, but does not change the places if a projection moves the columns: in
//!   `SELECT count(*) AS n, k FROM t GROUP BY k` it takes `n` for unique instead of `k`.
//! - `max(x) OVER (ORDER BY ts)` can only grow, but DataFusion forgets that nulls come first. With
//!   `ROWS 3 PRECEDING` it can also become smaller.
//! - If both sides of a join are sorted, the rows that belong to one row on the right have the order
//!   of the left side. DataFusion takes this for the order of all rows with equal keys.
//!
//! And it puts the `LIMIT` of a sort below `count(*) OVER ()`, which then counts only these rows.

use std::sync::Arc;
use std::{fmt, mem};

use ::datafusion::common::config::ConfigOptions;
use ::datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use ::datafusion::common::{Constraint, Constraints, JoinType, Statistics};
use ::datafusion::error::Result as DfResult;
use ::datafusion::execution::TaskContext;
use ::datafusion::logical_expr::SetMonotonicity;
use ::datafusion::physical_expr::expressions::Column;
use ::datafusion::physical_expr::utils::collect_columns;
use ::datafusion::physical_expr::window::{
    PlainAggregateWindowExpr, SlidingAggregateWindowExpr, WindowExpr,
};
use ::datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use ::datafusion::physical_optimizer::PhysicalOptimizerRule;
use ::datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use ::datafusion::physical_plan::aggregates::AggregateExec;
use ::datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
};
use ::datafusion::physical_plan::joins::HashJoinExec;
use ::datafusion::physical_plan::limit::GlobalLimitExec;
use ::datafusion::physical_plan::projection::ProjectionExec;
use ::datafusion::physical_plan::sorts::sort::SortExec;
use ::datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use ::datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use ::datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    SendableRecordBatchStream,
};

/// Hides from the next rules what is not true, and moves limits away from window functions.
#[derive(Debug)]
pub(super) struct RightOrders;

impl PhysicalOptimizerRule for RightOrders {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let plan = plan.transform_up(|plan| {
            if let Some(columns) = columns_before_changing_ones(&plan)? {
                return Ok(Transformed::yes(Hide::above(
                    plan,
                    What::OrderFrom(columns),
                )));
            }
            if let Some(join) = plan.downcast_ref::<HashJoinExec>()
                && matches!(join.join_type(), JoinType::Inner | JoinType::Right)
                && can_be_sorted(join.left())?
                && can_be_sorted(join.right())?
            {
                let mut is_left = true;
                return plan.map_children(|input| match mem::take(&mut is_left) {
                    true => Ok(Transformed::yes(Hide::above(input, What::OrderFrom(0)))),
                    false => Ok(Transformed::no(input)),
                });
            }
            if let Some(sort) = plan.downcast_ref::<SortExec>()
                && let Some(rows) = sort.fetch()
                && has_windows(sort.input())
            {
                // A later rule gives it to the sort again.
                let sort = Arc::new(sort.with_fetch(None));
                let limit = GlobalLimitExec::new(sort, 0, Some(rows));
                return Ok(Transformed::yes(Arc::new(limit) as _));
            }
            Ok(Transformed::no(plan))
        })?;
        let plan = plan.data;
        let mut count = 0;
        plan.apply(|part| {
            count += lengths_of_orders(part).len();
            Ok(TreeNodeRecursion::Continue)
        })?;
        // A sort is left out only if the rows are in another order already.
        if count < 2 {
            return Ok(plan);
        }
        Ok(hide_moved_keys(plan, false)?.data)
    }

    fn name(&self) -> &str {
        "right_orders"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The number of columns before those of window functions, if DataFusion takes one of these for
/// sorted, but it is not.
fn columns_before_changing_ones(plan: &Arc<dyn ExecutionPlan>) -> DfResult<Option<usize>> {
    let Some(windows) = window_functions(plan) else {
        return Ok(None);
    };
    let mut is_wrong = false;
    for window in windows {
        let function = window.as_any();
        let function = if let Some(plain) = function.downcast_ref::<PlainAggregateWindowExpr>() {
            // It is the same for all rows, or grows from null.
            let is_total = plain.get_window_frame().end_bound.is_unbounded();
            let is_right = is_total || !window.field()?.is_nullable();
            (!is_right).then(|| plain.get_aggregate_expr())
        } else {
            let sliding = function.downcast_ref::<SlidingAggregateWindowExpr>();
            sliding.map(SlidingAggregateWindowExpr::get_aggregate_expr)
        };
        is_wrong |= function
            .is_some_and(|function| function.set_monotonicity() != SetMonotonicity::NotMonotonic);
    }
    let columns = plan.schema().fields().len().checked_sub(windows.len());
    Ok(columns.filter(|_| is_wrong))
}

fn window_functions(plan: &Arc<dyn ExecutionPlan>) -> Option<&[Arc<dyn WindowExpr>]> {
    let bounded = plan.downcast_ref::<BoundedWindowAggExec>();
    let window = plan.downcast_ref::<WindowAggExec>();
    bounded
        .map(BoundedWindowAggExec::window_expr)
        .or_else(|| window.map(WindowAggExec::window_expr))
}

/// Whether the rows have an order, or a part of the plan needs one. The sorts for it are not in the
/// plan yet.
fn can_be_sorted(plan: &Arc<dyn ExecutionPlan>) -> DfResult<bool> {
    plan.exists(|part| {
        let mut needed = part.required_input_ordering().into_iter().flatten();
        Ok(part.output_ordering().is_some() || needed.next().is_some())
    })
}

/// Whether the rows come from window functions, in their order.
fn has_windows(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let inputs = plan.maintains_input_order().into_iter();
    let mut inputs = inputs.zip(plan.children());
    window_functions(plan).is_some() || inputs.any(|(is_kept, input)| is_kept && has_windows(input))
}

/// Hides the unique columns from the parts of a plan that mix them up. `is_sorted` tells whether a
/// part above needs an order of several columns.
fn hide_moved_keys(
    plan: Arc<dyn ExecutionPlan>,
    is_sorted: bool,
) -> DfResult<Transformed<Arc<dyn ExecutionPlan>>> {
    let is_sorted = is_sorted || lengths_of_orders(&plan).iter().any(|length| *length > 1);
    let plan = plan.map_children(|input| hide_moved_keys(input, is_sorted))?;
    if !is_sorted || !mixes_up_keys(&plan.data) {
        return Ok(plan);
    }
    let hide = |input| Ok(Transformed::yes(Hide::above(input, What::Keys)));
    plan.data.map_children(hide)
}

/// The number of columns of each order that this part of a plan makes or needs.
fn lengths_of_orders(part: &Arc<dyn ExecutionPlan>) -> Vec<usize> {
    let mut lengths = Vec::new();
    let is_unordered = |input: &&Arc<dyn ExecutionPlan>| input.output_ordering().is_none();
    if let Some(sort) = part.downcast_ref::<SortExec>() {
        lengths.push(sort.expr().len());
    } else if part.children().iter().all(is_unordered) {
        // Files and window functions can have an order of their own.
        lengths.extend(part.output_ordering().map(|order| order.len()));
    }
    if let Some(aggregate) = part.downcast_ref::<AggregateExec>() {
        let functions = aggregate.aggr_expr().iter();
        let orders = functions.map(|function| function.order_bys().len());
        lengths.extend(orders.filter(|length| *length > 0));
    }
    // This part only repeats the last sort of the query.
    if !part.is::<OutputRequirementExec>() {
        let needed = part.required_input_ordering().into_iter().flatten();
        lengths.extend(needed.map(|order| order.first().len()));
    }
    lengths
}

/// Whether a projection or a `GROUP BY` has a unique column that is another one in its input.
fn mixes_up_keys(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let (columns, groups): (Vec<&Arc<dyn PhysicalExpr>>, _) =
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            let columns = projection.expr().iter().map(|column| &column.expr);
            (columns.collect(), None)
        } else if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
            let groups = aggregate.group_expr().expr();
            let columns = groups.iter().map(|(column, _)| column);
            (columns.collect(), Some(groups.len()))
        } else {
            return false;
        };
    let is_from = |place: &usize, column: usize| {
        let source = columns
            .get(*place)
            .and_then(|it| it.downcast_ref::<Column>());
        source.is_some_and(|source| source.index() == column)
    };
    let input = plan.children().into_iter().next();
    let input_keys = input.map(|input| input.equivalence_properties().constraints());
    let is_right = |key: &[usize]| {
        // The groups are different ones, so all their columns together are unique.
        groups == Some(key.len())
            || input_keys
                .into_iter()
                .flat_map(|keys| keys.iter())
                .any(|input_key| {
                    let mut input_columns = places(input_key).iter();
                    input_columns.all(|column| key.iter().any(|place| is_from(place, *column)))
                })
    };
    let keys = plan.equivalence_properties().constraints();
    keys.iter().any(|key| !is_right(places(key)))
}

fn places(key: &Constraint) -> &[usize] {
    match key {
        Constraint::PrimaryKey(places) | Constraint::Unique(places) => places,
    }
}

/// Has the rows of its input, but hides something that DataFusion knows about them.
#[derive(Debug)]
struct Hide {
    input: Arc<dyn ExecutionPlan>,
    what: What,
    properties: Arc<PlanProperties>,
}

#[derive(Clone, Copy, Debug)]
enum What {
    /// Which columns are unique.
    Keys,
    /// The order by the column with this number and by later ones.
    OrderFrom(usize),
}

impl Hide {
    fn above(input: Arc<dyn ExecutionPlan>, what: What) -> Arc<dyn ExecutionPlan> {
        let properties = input.properties().as_ref().clone();
        let properties = Arc::new(match what {
            What::Keys => properties.with_constraints(Constraints::default()),
            What::OrderFrom(column) => {
                let mut equivalences = input.equivalence_properties().clone();
                let is_before = |part: &&PhysicalSortExpr| {
                    let mut columns = collect_columns(&part.expr).into_iter();
                    columns.all(|it| it.index() < column)
                };
                let orders = equivalences.oeq_class().iter();
                let orders = orders.map(|order| order.iter().take_while(is_before).cloned());
                let orders: Vec<_> = orders.map(Vec::from_iter).collect();
                equivalences.clear_orderings();
                equivalences.add_orderings(orders);
                properties.with_eq_properties(equivalences)
            }
        });
        Arc::new(Self {
            input,
            what,
            properties,
        })
    }
}

impl DisplayAs for Hide {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for Hide {
    fn name(&self) -> &str {
        match self.what {
            What::Keys => "WithoutKeys",
            What::OrderFrom(_) => "WithoutOrder",
        }
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    /// Otherwise a part above could ask for the hidden order, or change the order of the input.
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![matches!(self.what, What::Keys)]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        inputs: &[Arc<Statistics>],
        _: &StatisticsArgs,
    ) -> DfResult<Arc<Statistics>> {
        let input = inputs.first().cloned();
        Ok(input.unwrap_or_else(|| Arc::new(Statistics::new_unknown(&self.schema()))))
    }

    fn gather_filters_for_pushdown(
        &self,
        _: FilterPushdownPhase,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        _: &ConfigOptions,
    ) -> DfResult<FilterDescription> {
        FilterDescription::from_children(filters, &self.children())
    }

    fn handle_child_pushdown_result(
        &self,
        _: FilterPushdownPhase,
        result: ChildPushdownResult,
        _: &ConfigOptions,
    ) -> DfResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        Ok(FilterPushdownPropagation::if_all(result))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let input = children.into_iter().next();
        let what = self.what;
        Ok(input.map_or(self, |input| Self::above(input, what)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}
