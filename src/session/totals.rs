//! Subqueries that are an aggregate without `GROUP BY`.

use std::sync::Arc;

use ::datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use ::datafusion::common::{Column, Spans};
use ::datafusion::error::Result as DfResult;
use ::datafusion::logical_expr::expr_rewriter::NamePreserver;
use ::datafusion::logical_expr::{
    Expr, Filter, LogicalPlan, Operator, Projection, Subquery, SubqueryAlias, and, binary_expr,
    lit, when,
};
use ::datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

/// Replaces `EXISTS`, `IN` and `HAVING` for subqueries that are one row, such as `SELECT count(*)
/// FROM t WHERE t.x = outer.y`, by comparisons with values.
///
/// DataFusion joins the counts of all `t.x`, where a count of nothing does not exist. It is
/// prepared for it only if the subquery is a value. For `EXISTS` and `IN`, it forgets rows or gives
/// up, and it forgets many conditions after `HAVING`.
#[derive(Debug)]
pub(super) struct CompareTotals;

impl OptimizerRule for CompareTotals {
    fn name(&self) -> &str {
        "compare_totals"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> DfResult<Transformed<LogicalPlan>> {
        if !has_subqueries(&plan)? {
            return Ok(Transformed::no(plan));
        }
        let names = NamePreserver::new(&plan);
        plan.map_expressions(|part| {
            let name = names.save(&part);
            let part = part.transform_up(replace)?;
            Ok(part.update_data(|part| name.restore(part)))
        })
    }
}

pub(super) fn has_subqueries(plan: &LogicalPlan) -> DfResult<bool> {
    let mut found = false;
    plan.apply_subqueries(|_| {
        found = true;
        Ok(TreeNodeRecursion::Stop)
    })?;
    Ok(found)
}

fn replace(part: Expr) -> DfResult<Transformed<Expr>> {
    let subquery = match &part {
        Expr::Exists(exists) => &exists.subquery,
        Expr::InSubquery(test) => &test.subquery,
        Expr::ScalarSubquery(subquery) => subquery,
        _ => return Ok(Transformed::no(part)),
    };
    let Some(total) = Total::new(&subquery.subquery)? else {
        return Ok(Transformed::no(part));
    };
    let Total { plan, having } = total;
    let uses_outer = !plan.all_out_ref_exprs().is_empty();
    let replaced = match (part, having) {
        (Expr::Exists(exists), None) => lit(!exists.negated),
        (Expr::Exists(exists), Some(having)) if uses_outer => match exists.negated {
            true => having.is_not_true(),
            false => having.is_true(),
        },
        (Expr::InSubquery(test), having) if uses_outer && plan.schema().fields().len() == 1 => {
            let operator = match test.negated {
                true => Operator::NotEq,
                false => Operator::Eq,
            };
            let test_of_row = binary_expr(*test.expr, operator, value(plan));
            match having {
                Some(having) => when(having, test_of_row).otherwise(lit(test.negated))?,
                None => test_of_row,
            }
        }
        (Expr::ScalarSubquery(_), Some(having)) if uses_outer => when(having, value(plan)).end()?,
        (part, _) => return Ok(Transformed::no(part)),
    };
    Ok(Transformed::yes(replaced))
}

fn value(plan: LogicalPlan) -> Expr {
    Expr::ScalarSubquery(Subquery {
        outer_ref_columns: plan.all_out_ref_exprs(),
        subquery: Arc::new(plan),
        spans: Spans::new(),
    })
}

/// Whether a subquery in the condition uses columns of the rows that the condition is for.
fn has_subquery_with_columns(filter: &Filter) -> DfResult<bool> {
    let mut found = false;
    let columns = filter.input.schema();
    let mut look_for_columns = |part: &Expr| {
        if let Expr::OuterReferenceColumn(_, column) = part {
            found |= columns.has_column(column);
        }
        Ok(TreeNodeRecursion::Continue)
    };
    LogicalPlan::Filter(filter.clone()).apply_subqueries(|subquery| {
        subquery.apply_with_subqueries(|plan| {
            plan.apply_expressions(|part| part.apply(&mut look_for_columns))
        })
    })?;
    Ok(found)
}

/// An aggregate without `GROUP BY`, which has one row, and the condition for this row.
struct Total {
    plan: LogicalPlan,
    having: Option<Expr>,
}

impl Total {
    fn new(plan: &LogicalPlan) -> DfResult<Option<Self>> {
        let input = match plan {
            LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty() => {
                return Ok(Some(Self {
                    plan: plan.clone(),
                    having: None,
                }));
            }
            LogicalPlan::Projection(projection) => &projection.input,
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Filter(filter) if !has_subquery_with_columns(filter)? => &filter.input,
            _ => return Ok(None),
        };
        let Some(mut total) = Self::new(input)? else {
            return Ok(None);
        };
        match plan {
            LogicalPlan::Filter(filter) => {
                let condition = total.outside(filter.predicate.clone())?;
                total.having = Some(match total.having {
                    Some(having) => and(having, condition),
                    None => condition,
                });
            }
            LogicalPlan::Projection(projection) => {
                let input = Arc::new(total.plan);
                let projection = Projection::try_new(projection.expr.clone(), input)?;
                total.plan = LogicalPlan::Projection(projection);
            }
            LogicalPlan::SubqueryAlias(alias) => {
                let alias = SubqueryAlias::try_new(Arc::new(total.plan), alias.alias.clone())?;
                total.plan = LogicalPlan::SubqueryAlias(alias);
            }
            _ => {}
        }
        Ok(Some(total))
    }

    /// The same condition outside of the subquery.
    fn outside(&self, condition: Expr) -> DfResult<Expr> {
        let condition = condition.transform_up(|part| {
            Ok(match part {
                Expr::Column(column) => Transformed::yes(value(self.column(column)?)),
                Expr::OuterReferenceColumn(_, column) => Transformed::yes(Expr::Column(column)),
                part => Transformed::no(part),
            })
        })?;
        Ok(condition.data)
    }

    fn column(&self, column: Column) -> DfResult<LogicalPlan> {
        let columns = vec![Expr::Column(column)];
        let projection = Projection::try_new(columns, Arc::new(self.plan.clone()))?;
        Ok(LogicalPlan::Projection(projection))
    }
}
