//! Samples of a table with `TABLESAMPLE`. DataFusion 56 ignores it and reads all rows.

use ::datafusion::common::plan_err;
use ::datafusion::error::Result as DfResult;
use ::datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use ::datafusion::logical_expr::sqlparser::ast::{
    TableFactor, TableSample, TableSampleKind, TableSampleQuantity, TableSampleUnit,
};
use ::datafusion::logical_expr::{Expr, LogicalPlanBuilder, lit};
use ::datafusion::prelude::{ident, random};

/// Plans samples of a share of the rows, and of a number of rows.
#[derive(Debug)]
pub(super) struct Samples;

impl RelationPlanner for Samples {
    fn plan_relation(
        &self,
        mut relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> DfResult<RelationPlanning> {
        let (sample, alias) = match &mut relation {
            TableFactor::Table { sample, alias, .. }
            | TableFactor::Derived { sample, alias, .. } => (sample.take(), alias),
            _ => return Ok(RelationPlanning::Original(Box::new(relation))),
        };
        let Some(
            TableSampleKind::BeforeTableAlias(sample) | TableSampleKind::AfterTableAlias(sample),
        ) = sample
        else {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        };
        // DataFusion gives this name to the sample.
        let alias = alias.take();
        let rows = LogicalPlanBuilder::from(context.plan(relation)?);
        let Some(size) = size(&sample) else {
            return plan_err!(
                "{sample} is not supported. Write TABLESAMPLE (10 PERCENT), \
                 TABLESAMPLE (100 ROWS) or WHERE random() < 0.1"
            );
        };
        let sample = PlannedRelation::new(any_rows(rows, size)?.build()?, alias);
        Ok(RelationPlanning::Planned(Box::new(sample)))
    }
}

enum Size {
    Share(f64),
    Rows(usize),
}

/// The size of a sample, if it is one of a supported kind.
fn size(sample: &TableSample) -> Option<Size> {
    let TableSample {
        name,
        quantity: Some(TableSampleQuantity { value, unit, .. }),
        seed: None,
        bucket: None,
        offset: None,
        ..
    } = sample
    else {
        return None;
    };
    let number = value.to_string();
    match (unit, name) {
        (Some(TableSampleUnit::Rows), _) => number.parse().ok().map(Size::Rows),
        // `BERNOULLI (10)` is 10 percent in PostgreSQL, but `(10)` is 10 rows in DuckDB.
        (Some(TableSampleUnit::Percent), _) | (None, Some(_)) => {
            let percent: f64 = number.parse().ok()?;
            let share = Size::Share(percent / 100.0);
            (0.0..=100.0).contains(&percent).then_some(share)
        }
        (None, None) => None,
    }
}

/// So many of the rows, each with the same chance.
///
/// The random numbers are a column. With `ORDER BY random() LIMIT 10`, DataFusion computes other
/// ones to merge the rows of several threads, and so prefers those of small stripes. And it applies
/// `random() < 0.1` to the rows of a subquery before it groups them.
fn any_rows(rows: LogicalPlanBuilder, size: Size) -> DfResult<LogicalPlanBuilder> {
    let columns = rows.schema().columns().into_iter().map(Expr::Column);
    let columns: Vec<_> = columns.collect();
    let place = "__place";
    let places = columns.iter().cloned().chain([random().alias(place)]);
    let rows = rows.project(places.collect::<Vec<_>>())?;
    let rows = match size {
        Size::Share(share) => rows.filter(ident(place).lt(lit(share)))?,
        Size::Rows(number) => rows
            .sort([ident(place).sort(true, false)])?
            .limit(0, Some(number))?,
    };
    rows.project(columns)
}
