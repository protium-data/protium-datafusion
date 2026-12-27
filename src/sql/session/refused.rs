//! Queries that DataFusion 56 refuses although it can run them.

use std::sync::Arc;

use ::datafusion::catalog::Session;
use ::datafusion::common::tree_node::Transformed;
use ::datafusion::error::Result as DfResult;
use ::datafusion::execution::context::QueryPlanner;
use ::datafusion::execution::{SessionState, SessionStateBuilder};
use ::datafusion::logical_expr::LogicalPlan;
use ::datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use ::datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use ::datafusion::physical_plan::ExecutionPlan;
use ::datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use async_trait::async_trait;

/// Plans a query a second time if an optimization fails, with the rules that every plan needs.
///
/// Errors like <https://github.com/apache/datafusion/issues/28240> then only cost some speed.
#[derive(Debug)]
pub(super) struct SecondTry;

#[async_trait]
impl QueryPlanner for SecondTry {
    async fn create_physical_plan(
        &self,
        plan: &LogicalPlan,
        session: &dyn Session,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let planner = DefaultPhysicalPlanner::default();
        // The plan of an `EXPLAIN` only shows the error of its query.
        let query = match plan {
            LogicalPlan::Explain(explain) => &explain.plan,
            plan => plan,
        };
        let error = match planner.create_physical_plan(query, session).await {
            Ok(_) if matches!(plan, LogicalPlan::Explain(_)) => {
                return planner.create_physical_plan(plan, session).await;
            }
            Ok(plan) => return Ok(plan),
            Err(error) => error,
        };
        let Some(state) = session.as_any().downcast_ref() else {
            return Err(error);
        };
        let state = with_needed_rules(state);
        let second = planner.create_physical_plan(plan, &state).await;
        second.map_err(|_| error)
    }
}

/// A plan cannot run without these physical rules, or cannot be cancelled.
const NEEDED_RULES: [&str; 4] = [
    "EnsureCooperative",
    "EnsureRequirements",
    "OutputRequirements",
    "join_selection",
];

/// Leaves out the other rules of DataFusion, but none that were added to the session.
fn with_needed_rules(state: &SessionState) -> SessionState {
    let mut optional = PhysicalOptimizer::new().rules;
    optional.retain(|rule| !NEEDED_RULES.contains(&rule.name()));
    let mut rules = state.physical_optimizers().to_vec();
    rules.retain(|rule| optional.iter().all(|other| other.name() != rule.name()));
    let mut config = state.config().clone();
    let options = config.options_mut();
    // The new session has the tables of the old one. It must not replace them by an empty catalog.
    options.catalog.create_default_catalog_and_schema = false;
    options.optimizer.repartition_sorts = false;
    // Refuses a column that can only be null according to the optimized plan.
    options.execution.skip_physical_aggregate_schema_check = true;
    SessionStateBuilder::new_from_existing(state.clone())
        .with_config(config)
        .with_physical_optimizer_rules(rules)
        .build()
}

/// Leaves a plan as it is if the rule fails. If the rule gets every part of a plan, that is only so
/// for aggregates and unions, because a copy of every part takes time.
#[derive(Debug)]
pub(super) struct KeepOnError(pub(super) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for KeepOnError {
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
        let can_fail = matches!(plan, LogicalPlan::Aggregate(_) | LogicalPlan::Union(_));
        if self.apply_order().is_some() && !can_fail {
            return self.0.rewrite(plan, config);
        }
        let before = plan.clone();
        let result = self.0.rewrite(plan, config);
        Ok(result.unwrap_or_else(|_| Transformed::no(before)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datafusion_has_the_needed_rules() {
        let rules = PhysicalOptimizer::new().rules;
        for name in NEEDED_RULES {
            assert!(rules.iter().any(|rule| rule.name() == name), "{name}");
        }
    }
}
