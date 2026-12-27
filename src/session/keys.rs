//! Which columns of a result are unique.
//!
//! A column that is unique before a join can have equal values after it. DataFusion 56 still takes
//! it for unique if the rows are grouped by it and other columns. It then leaves out group and sort
//! columns, and window functions count rows with equal values one by one. The development version
//! has a correction, see <https://github.com/apache/datafusion/issues/27112>.

use std::cell::Cell;
use std::fmt;
use std::sync::Arc;

use ::datafusion::common::config::ConfigOptions;
use ::datafusion::common::tree_node::{Transformed, TreeNode};
use ::datafusion::common::{
    DFSchema, DFSchemaRef, Dependency, FunctionalDependence, FunctionalDependencies, NullEquality,
    aggregate_functional_dependencies, get_required_group_by_exprs_indices,
};
use ::datafusion::error::Result as DfResult;
use ::datafusion::logical_expr::builder::add_group_by_exprs_from_dependencies;
use ::datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use ::datafusion::logical_expr::utils::{grouping_set_to_exprlist, passthrough_field_index};
use ::datafusion::logical_expr::{
    Aggregate, Distinct, Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore,
};
use ::datafusion::optimizer::optimize_projections::OptimizeProjections;
use ::datafusion::optimizer::{
    AnalyzerRule, ApplyOrder, OptimizerConfig, OptimizerContext, OptimizerRule,
};
use ::datafusion::sql::sqlparser::ast::TableFactor;

use super::any_part;
use super::using::{unknown_outside, with_plain_names, without_merged_names};

/// Plans the relations of a query with the right keys. The planner chooses the rows of a window
/// function by them, and accepts columns that are missing in `GROUP BY`.
#[derive(Debug)]
pub(super) struct RightKeys;

thread_local! {
    /// Whether the next relation comes from [`RightKeys`] itself.
    static IS_OWN: Cell<bool> = const { Cell::new(false) };
}

impl RelationPlanner for RightKeys {
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> DfResult<RelationPlanning> {
        if IS_OWN.replace(false) {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        }
        let unknown_outside = unknown_outside(&relation);
        // This calls the function again with the same relation.
        IS_OWN.set(true);
        let plan = context.plan(relation);
        IS_OWN.set(false);
        let plan = with_plain_names(without_merged_names(plan?, unknown_outside)?)?;
        // A view can come from a `DataFrame`.
        let mut plan = without_added_groups(plan)?;
        if has_wrong_keys(&plan)? {
            plan = match with_right_keys(without_relations(plan)?)? {
                // The planner of `LATERAL` needs the name of the relation at the top.
                LogicalPlan::SubqueryAlias(mut alias) => {
                    alias.input = Arc::new(Relation::plan(Arc::unwrap_or_clone(alias.input)));
                    LogicalPlan::SubqueryAlias(alias)
                }
                plan => Relation::plan(plan),
            };
        }
        let relation = PlannedRelation::new(plan, None);
        Ok(RelationPlanning::Planned(Box::new(relation)))
    }
}

/// A relation of a SQL query for which DataFusion computes wrong keys.
///
/// It computes the keys of a plan again if the plan is a view or has parameters. The parts above
/// this one still get the right ones then. The analyzer takes it out of the plan.
#[derive(Clone, Debug, Eq, Hash, PartialEq, PartialOrd)]
struct Relation(LogicalPlan);

impl Relation {
    fn plan(input: LogicalPlan) -> LogicalPlan {
        let node = Arc::new(Self(input));
        LogicalPlan::Extension(Extension { node })
    }

    fn input(plan: &LogicalPlan) -> Option<&LogicalPlan> {
        let LogicalPlan::Extension(plan) = plan else {
            return None;
        };
        let relation = plan.node.as_any().downcast_ref::<Self>();
        relation.map(|relation| &relation.0)
    }
}

impl UserDefinedLogicalNodeCore for Relation {
    fn name(&self) -> &str {
        "RightKeys"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.0]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.0.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name())
    }

    fn with_exprs_and_inputs(&self, _: Vec<Expr>, inputs: Vec<LogicalPlan>) -> DfResult<Self> {
        let input = inputs.into_iter().next();
        with_right_keys(input.unwrap_or_else(|| self.0.clone())).map(Self)
    }
}

pub(super) fn without_relations(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    if !any_part(&plan, |part| Relation::input(part).is_some())? {
        return Ok(plan);
    }
    let plan = plan.transform_down_with_subqueries(|part| {
        let input = Relation::input(&part).cloned();
        Ok(input.map_or_else(|| Transformed::no(part), Transformed::yes))
    })?;
    Ok(plan.data)
}

/// With the right keys, DataFusion rejects a subquery that can have several rows for one value.
impl AnalyzerRule for RightKeys {
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        with_right_keys(plan)
    }

    fn name(&self) -> &str {
        "right_keys"
    }
}

/// Comes before the other rules.
#[derive(Debug)]
pub(super) struct LeaveOutAddedGroups;

impl AnalyzerRule for LeaveOutAddedGroups {
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        let plan = without_merged_names(plan, |_| true)?;
        without_relations(without_added_groups(plan)?)
    }

    fn name(&self) -> &str {
        "leave_out_added_groups"
    }
}

/// A rule of DataFusion that uses keys, with the right ones.
#[derive(Debug)]
pub(super) struct WithRightKeys(pub(super) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for WithRightKeys {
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
        // Such a rule gets all parts of a plan one by one, and uses the keys of these two kinds.
        if self.apply_order().is_some() {
            let uses_keys = matches!(plan, LogicalPlan::Distinct(_) | LogicalPlan::Sort(_));
            let plan = if uses_keys {
                with_right_keys(plan)?
            } else {
                plan
            };
            return self.0.rewrite(plan, config);
        }
        let plan = self.0.rewrite(with_right_keys(plan)?, config)?;
        // `CREATE TABLE AS` optimizes a plan two times.
        plan.map_data(with_right_keys)
    }
}

/// Leaves out the group columns that DataFusion has added because of a wrong key.
///
/// `DataFrame::aggregate` adds the columns that depend on the groups of the program. After the keys
/// are corrected, no rule knows any more that the wrong ones are not needed.
fn without_added_groups(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    let has_added_groups = |part: &LogicalPlan| match part {
        LogicalPlan::Aggregate(aggregate) => has_added_groups(aggregate),
        _ => false,
    };
    if !any_part(&plan, has_added_groups)? {
        return Ok(plan);
    }
    // `DISTINCT` needs all columns, also if the rows are different without it.
    let plan = plan.transform_up_with_subqueries(|part| {
        if let LogicalPlan::Distinct(Distinct::All(input)) = &part {
            let right = with_right_keys(input.as_ref().clone())?;
            let mut keys = right.schema().functional_dependencies().iter();
            if keys.any(|key| is_unique(key, right.schema())) {
                return Ok(Transformed::yes(input.as_ref().clone()));
            }
        }
        Ok(Transformed::no(part))
    })?;
    let plan = OptimizeProjections::new().rewrite(plan.data, &OptimizerContext::new())?;
    Ok(plan.data)
}

fn is_unique(key: &FunctionalDependence, schema: &DFSchema) -> bool {
    key.mode == Dependency::Single && key.is_valid_across_nulls(schema)
}

/// Whether the last group columns can be such ones. A program can also have written them itself, but
/// then DataFusion leaves them out too.
fn has_added_groups(aggregate: &Aggregate) -> bool {
    let schema = aggregate.input.schema();
    let groups = group_fields(aggregate);
    let needed = |schema: &DFSchema| get_required_group_by_exprs_indices(schema, &groups);
    let are_added_after = |count| {
        let groups = aggregate.group_expr.iter().take(count).cloned().collect();
        let groups = add_group_by_exprs_from_dependencies(groups, schema);
        groups.is_ok_and(|groups| groups == aggregate.group_expr)
    };
    needed(schema).is_some_and(|needed| needed.len() < groups.len())
        && (1..aggregate.group_expr.len()).any(are_added_after)
        && with_right_keys(aggregate.input.as_ref().clone())
            .is_ok_and(|right| needed(right.schema()) != needed(schema))
}

/// Corrects the keys of all parts of a plan if DataFusion computes wrong ones for one of them.
fn with_right_keys(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    if !has_wrong_keys(&plan)? {
        return Ok(plan);
    }
    let plan = plan.transform_up_with_subqueries(|mut part| {
        let keys = match &part {
            LogicalPlan::Aggregate(aggregate) => keys_of_groups(aggregate),
            part => {
                let part = part.clone().recompute_schema()?;
                part.schema().functional_dependencies().clone()
            }
        };
        let schema = match &mut part {
            LogicalPlan::Aggregate(part) => &mut part.schema,
            LogicalPlan::AsOfJoin(part) => &mut part.schema,
            LogicalPlan::Join(part) => &mut part.schema,
            LogicalPlan::Projection(part) => &mut part.schema,
            LogicalPlan::SubqueryAlias(part) => &mut part.schema,
            LogicalPlan::Unnest(part) => &mut part.schema,
            LogicalPlan::Window(part) => &mut part.schema,
            // These have the schema of their input, or no keys.
            _ => return Ok(Transformed::no(part)),
        };
        let corrected = schema.as_ref().clone().with_functional_dependencies(keys)?;
        *schema = Arc::new(corrected);
        Ok(Transformed::yes(part))
    })?;
    Ok(plan.data)
}

/// Whether DataFusion computes wrong keys for a part of this plan.
fn has_wrong_keys(plan: &LogicalPlan) -> DfResult<bool> {
    any_part(plan, |part| {
        let LogicalPlan::Aggregate(aggregate) = part else {
            return false;
        };
        let schema = aggregate.input.schema();
        if schema.functional_dependencies().is_empty() || is_grouping_set(aggregate) {
            return false;
        }
        let groups = group_fields(aggregate);
        let keys = aggregate_functional_dependencies(schema, &groups, &aggregate.schema);
        keys != keys_of_groups(aggregate)
    })
}

fn is_grouping_set(aggregate: &Aggregate) -> bool {
    matches!(aggregate.group_expr[..], [Expr::GroupingSet(_)])
}

/// The group columns of an aggregate. Each of them is there one time, like in the schema.
fn group_columns(aggregate: &Aggregate) -> Vec<&Expr> {
    grouping_set_to_exprlist(&aggregate.group_expr).unwrap_or_default()
}

/// The column of the input for each group column that is one.
fn group_fields(aggregate: &Aggregate) -> Vec<Option<usize>> {
    let schema = aggregate.input.schema();
    let groups = group_columns(aggregate).into_iter();
    groups
        .map(|group| passthrough_field_index(group, schema))
        .collect()
}

/// The keys of the result of an aggregate, as the development version of DataFusion has them.
fn keys_of_groups(aggregate: &Aggregate) -> FunctionalDependencies {
    let columns = group_columns(aggregate);
    let count = columns.len();
    if count == 0 || is_grouping_set(aggregate) {
        return FunctionalDependencies::empty();
    }
    let input = aggregate.input.schema();
    let groups = group_fields(aggregate);
    let place = |field: &usize| groups.iter().position(|group| *group == Some(*field));
    let all: Vec<usize> = (0..aggregate.schema.fields().len()).collect();
    let mut keys = Vec::new();
    for key in input.functional_dependencies().iter() {
        let places: Option<Vec<usize>> = key.source_indices.iter().map(place).collect();
        let Some(mut places) = places else {
            continue;
        };
        places.sort_unstable();
        let known = known_fields(key, input);
        let dependent: Vec<usize> = (0..count)
            .filter(|place| depends_on(columns[*place], &known, input))
            .collect();
        // One group for each value of the key, only if nothing else makes more groups of it.
        let is_unique = key.mode == Dependency::Single || dependent.len() == count;
        let (mode, targets) = if is_unique {
            (Dependency::Single, all.clone())
        } else {
            (Dependency::Multi, dependent)
        };
        keys.push(
            FunctionalDependence::new(places, targets, key.nullable)
                .with_mode(mode)
                .with_null_equality(key.null_equality),
        );
    }
    if !keys.iter().any(|key| is_unique(key, &aggregate.schema)) {
        let mut whole: Vec<usize> = (0..count).collect();
        let valid = |key: &&FunctionalDependence| key.is_valid_across_nulls(&aggregate.schema);
        for key in keys.iter().filter(valid) {
            if key.source_indices.iter().all(|place| whole.contains(place)) {
                whole.retain(|place| {
                    key.source_indices.contains(place) || !key.target_indices.contains(place)
                });
            }
        }
        let is_nullable = |place: &usize| aggregate.schema.field(*place).is_nullable();
        let nullable = whole.iter().any(is_nullable);
        keys.push(
            FunctionalDependence::new(whole, all, nullable)
                .with_mode(Dependency::Single)
                .with_null_equality(NullEquality::NullEqualsNull),
        );
    }
    FunctionalDependencies::new(keys)
}

/// The columns that always have the same value for the same value of a key.
fn known_fields(key: &FunctionalDependence, schema: &DFSchema) -> Vec<usize> {
    let is_part = |other: &&FunctionalDependence| {
        let mut fields = other.source_indices.iter();
        fields.all(|field| key.source_indices.contains(field))
            && (other.null_equality == key.null_equality || other.is_valid_across_nulls(schema))
    };
    let parts = schema.functional_dependencies().iter().filter(is_part);
    parts
        .flat_map(|other| &other.target_indices)
        .copied()
        .collect()
}

/// Whether a group column always has the same value for the same values of these columns.
fn depends_on(group: &Expr, fields: &[usize], schema: &DFSchema) -> bool {
    let has_subquery = group.exists(|part| {
        Ok(matches!(
            part,
            Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::OuterReferenceColumn(..)
                | Expr::ScalarSubquery(_)
                | Expr::SetComparison(_)
        ))
    });
    has_subquery.is_ok_and(|has_subquery| !has_subquery)
        && !group.is_volatile()
        && group.column_refs().into_iter().all(|column| {
            let field = schema.index_of_column(column);
            field.is_ok_and(|field| fields.contains(&field))
        })
}
