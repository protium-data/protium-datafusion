//! Fewer partitions than CPUs for queries that read few rows.
//!
//! Every partition of a query needs its own tables of groups and its own buffers, and sends rows to
//! all partitions of the next step. With many CPUs this can take longer than the work on the rows.

use std::sync::Arc;

use ::datafusion::catalog::Session;
use ::datafusion::catalog::default_table_source::source_as_provider;
use ::datafusion::common::config::ConfigOptions;
use ::datafusion::common::stats::Precision;
use ::datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use ::datafusion::error::Result as DfResult;
use ::datafusion::execution::SessionState;
use ::datafusion::execution::context::QueryPlanner;
use ::datafusion::logical_expr::{Expr, JoinType, LogicalPlan, Operator};
use ::datafusion::physical_plan::ExecutionPlan;
use async_trait::async_trait;

use crate::ProtiumTableProvider;
use protium::DEFAULT_PAGE_ROWS;

/// Every query uses all CPUs of a computer that has no more of them.
const LEAST: usize = 16;

/// Functions that need little time for a row.
const FAST_FUNCTIONS: [&str; 18] = [
    "abs",
    "avg",
    "ceil",
    "character_length",
    "coalesce",
    "count",
    "date_bin",
    "date_part",
    "date_trunc",
    "floor",
    "lower",
    "max",
    "min",
    "nullif",
    "octet_length",
    "round",
    "sum",
    "upper",
];

/// Plans queries that read few rows with fewer partitions than CPUs.
///
/// A session with another number of partitions than CPUs keeps it.
#[derive(Debug)]
pub(super) struct FewerPartitions<Planner> {
    planner: Planner,
    cpus: usize,
}

impl<Planner> FewerPartitions<Planner> {
    pub(super) fn new(planner: Planner) -> Self {
        let cpus = ConfigOptions::default().execution.target_partitions;
        Self { planner, cpus }
    }

    /// Another session for a query, if it is faster with fewer partitions.
    fn session_for(&self, query: &LogicalPlan, session: &SessionState) -> Option<SessionState> {
        if self.cpus <= LEAST || session.config().target_partitions() != self.cpus {
            return None;
        }
        let number = best_number(rows_to_read(query)?);
        (number < self.cpus).then(|| {
            let mut session = session.clone();
            let options = session.config_mut().options_mut();
            options.execution.target_partitions = number;
            session
        })
    }
}

#[async_trait]
impl<Planner: QueryPlanner + Send + Sync> QueryPlanner for FewerPartitions<Planner> {
    async fn create_physical_plan(
        &self,
        plan: &LogicalPlan,
        session: &dyn Session,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let state = session.as_any().downcast_ref();
        let fewer = state.and_then(|state| self.session_for(plan, state));
        let session = fewer.as_ref().map_or(session, |state| state);
        self.planner.create_physical_plan(plan, session).await
    }
}

/// With twice as many partitions each has half of the rows, but there is twice as much other work.
/// The best number therefore grows like the square root of the rows. On a computer with 48 cores it
/// was about 8 for one million rows, 16 for 4 million, and 24 for 16 million.
fn best_number(rows: usize) -> usize {
    (rows / DEFAULT_PAGE_ROWS).isqrt().max(LEAST)
}

/// The rows in all tables of a query, or `None` if it can have much more work than they suggest.
fn rows_to_read(query: &LogicalPlan) -> Option<usize> {
    let mut rows = Some(0_usize);
    let result = query.apply_with_subqueries(|part| {
        rows = rows.and_then(|rows| rows.checked_add(rows_of(part)?));
        Ok(match rows {
            Some(_) => TreeNodeRecursion::Continue,
            None => TreeNodeRecursion::Stop,
        })
    });
    result.ok().and(rows)
}

fn rows_of(part: &LogicalPlan) -> Option<usize> {
    let mut is_fast = true;
    part.apply_expressions(|expression| {
        expression.apply(|part| {
            is_fast &= is_fast_expression(part);
            Ok(match is_fast {
                true => TreeNodeRecursion::Continue,
                false => TreeNodeRecursion::Stop,
            })
        })
    })
    .ok()?;
    match part {
        _ if !is_fast => None,
        LogicalPlan::TableScan(scan) => {
            let table = source_as_provider(&scan.source).ok()?;
            // The statistics have more than the rows, and take some time.
            if let Some(table) = table.downcast_ref::<ProtiumTableProvider>() {
                return usize::try_from(table.total_rows()).ok();
            }
            match table.statistics()?.num_rows {
                Precision::Exact(rows) => Some(rows),
                Precision::Inexact(_) | Precision::Absent => None,
            }
        }
        // Other joins can have many more rows than their tables.
        LogicalPlan::Join(join) => {
            let finds_rows = matches!(
                join.join_type,
                JoinType::LeftSemi
                    | JoinType::RightSemi
                    | JoinType::LeftAnti
                    | JoinType::RightAnti
                    | JoinType::LeftMark
                    | JoinType::RightMark
            );
            (finds_rows && !join.on.is_empty() && join.filter.is_none()).then_some(0)
        }
        LogicalPlan::Aggregate(_)
        | LogicalPlan::Analyze(_)
        | LogicalPlan::Distinct(_)
        | LogicalPlan::EmptyRelation(_)
        | LogicalPlan::Explain(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Projection(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Subquery(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Union(_)
        | LogicalPlan::Values(_) => Some(0),
        _ => None,
    }
}

fn is_fast_expression(expression: &Expr) -> bool {
    match expression {
        Expr::AggregateFunction(call) => FAST_FUNCTIONS.contains(&call.func.name()),
        Expr::ScalarFunction(call) => FAST_FUNCTIONS.contains(&call.func.name()),
        Expr::BinaryExpr(binary) => !matches!(
            binary.op,
            Operator::RegexMatch
                | Operator::RegexIMatch
                | Operator::RegexNotMatch
                | Operator::RegexNotIMatch
        ),
        Expr::HigherOrderFunction(_)
        | Expr::SimilarTo(_)
        | Expr::Unnest(_)
        | Expr::WindowFunction(_) => false,
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use ::datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use ::datafusion::catalog::TableProvider;
    use ::datafusion::common::Statistics;
    use ::datafusion::execution::{SessionStateBuilder, SessionStateDefaults};
    use ::datafusion::logical_expr::TableType;
    use ::datafusion::physical_plan::ExecutionPlanProperties;
    use ::datafusion::physical_plan::empty::EmptyExec;
    use ::datafusion::prelude::{SessionConfig, SessionContext};
    use tempfile::NamedTempFile;

    use super::super::refused::SecondTry;
    use super::*;
    use protium::DataType::I64;
    use protium::{CoderRegistry, CoderSpec, ColumnData, ColumnSpec, LogicalColumn, ProtiumWriter};

    /// A table that has no rows, but says that it has some.
    #[derive(Debug)]
    struct Table {
        rows: Option<usize>,
        /// How many partitions the last query wanted.
        partitions: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl TableProvider for Table {
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("x", DataType::Int64, true),
                Field::new("s", DataType::Utf8, true),
            ]))
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        fn statistics(&self) -> Option<Statistics> {
            let mut statistics = Statistics::new_unknown(&self.schema());
            statistics.num_rows = Precision::Exact(self.rows?);
            Some(statistics)
        }

        async fn scan(
            &self,
            session: &dyn Session,
            projection: Option<&[usize]>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> DfResult<Arc<dyn ExecutionPlan>> {
            let partitions = session.config().target_partitions();
            self.partitions.store(partitions, Ordering::Relaxed);
            let schema = match projection {
                Some(columns) => Arc::new(self.schema().project(columns)?),
                None => self.schema(),
            };
            Ok(Arc::new(EmptyExec::new(schema)))
        }
    }

    /// A session that wants `most` partitions on a computer with 96 CPUs.
    fn session(most: usize) -> SessionContext {
        let planner = FewerPartitions {
            planner: SecondTry,
            cpus: 96,
        };
        let state = SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(most))
            .with_default_features()
            .with_query_planner(Arc::new(planner))
            .build();
        SessionContext::new_with_state(state)
    }

    /// The number of partitions for a query of these tables.
    async fn partitions(query: &str, most: usize) -> usize {
        let session = session(most);
        let partitions = Arc::new(AtomicUsize::new(0));
        for (name, rows) in [
            ("small", Some(1_000_000)),
            ("large", Some(16_000_000)),
            ("huge", Some(1_000_000_000)),
            ("unknown", None),
        ] {
            let partitions = Arc::clone(&partitions);
            let table = Table { rows, partitions };
            session.register_table(name, Arc::new(table)).unwrap();
        }
        let plan = session.sql(query).await.unwrap();
        plan.create_physical_plan().await.unwrap();
        partitions.load(Ordering::Relaxed)
    }

    #[tokio::test]
    async fn queries_of_few_rows_use_fewer_partitions() {
        for (number, query) in [
            (
                16,
                "SELECT s, sum(x) FROM small GROUP BY s ORDER BY 2 LIMIT 9",
            ),
            (
                16,
                "SELECT DISTINCT upper(s) FROM small WHERE x % 7 = 1 OR s LIKE '%a'",
            ),
            (
                16,
                "SELECT * FROM small WHERE x IN (SELECT x FROM small WHERE s = 'a')",
            ),
            (
                16,
                "SELECT * FROM small WHERE x > (SELECT avg(x) FROM small)",
            ),
            (16, "SELECT x FROM small UNION ALL SELECT 1"),
            (
                16,
                "EXPLAIN SELECT s, count(DISTINCT x) FROM small GROUP BY s",
            ),
            (31, "SELECT s, sum(x) FROM large GROUP BY s"),
            (32, "SELECT x FROM small UNION ALL SELECT x FROM large"),
            (96, "SELECT s, sum(x) FROM huge GROUP BY s"),
            (96, "SELECT s, sum(x) FROM unknown GROUP BY s"),
            (96, "SELECT * FROM small WHERE x IN (SELECT x FROM unknown)"),
        ] {
            assert_eq!(partitions(query, 96).await, number, "{query}");
        }
    }

    #[tokio::test]
    async fn queries_that_can_need_much_time_use_all_cpus() {
        for query in [
            "SELECT count(*) FROM small a JOIN small b ON a.x = b.x",
            "SELECT count(*) FROM small a, small b WHERE a.x + b.x = 1",
            "SELECT * FROM small a WHERE EXISTS (SELECT 1 FROM small b WHERE a.x = b.x AND a.s < b.s)",
            "SELECT sum(x) OVER (PARTITION BY s ORDER BY x) FROM small",
            "SELECT median(x) FROM small",
            "SELECT s, count(*) FROM small WHERE levenshtein(s, 'text') < 3 GROUP BY s",
            "SELECT s, count(*) FROM small WHERE s ~ '(a|b)+c' GROUP BY s",
            "SELECT s, count(*) FROM small WHERE s SIMILAR TO '(a|b)+c' GROUP BY s",
            "SELECT unnest([x, x + 1]) FROM small",
            "WITH RECURSIVE r AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM r WHERE x < 9) \
             SELECT * FROM small WHERE x IN (SELECT x FROM r)",
        ] {
            assert_eq!(partitions(query, 96).await, 96, "{query}");
        }
    }

    #[tokio::test]
    async fn sessions_can_choose_the_number_of_partitions() {
        let query = "SELECT s, sum(x) FROM small GROUP BY s";
        assert_eq!(partitions(query, 95).await, 95);
        assert_eq!(partitions(query, 1).await, 1);
    }

    #[tokio::test]
    async fn files_know_how_many_rows_they_have() {
        let file = NamedTempFile::new().unwrap();
        let columns = vec![ColumnSpec::primitive(
            "x",
            I64,
            vec![CoderSpec::new("pcodec")],
        )];
        let registry = CoderRegistry::default();
        let schema = protium::Schema::new(columns);
        let mut writer = ProtiumWriter::new(file.as_file(), schema, &registry).unwrap();
        let column = LogicalColumn::Primitive(ColumnData::I64(vec![1, 2, 2]));
        writer.write_column("x", column).unwrap();
        writer.finish().unwrap();

        let session = session(96);
        let table = ProtiumTableProvider::try_new(file.path()).unwrap();
        session.register_table("file", Arc::new(table)).unwrap();
        let plan = session.sql("SELECT x, count(*) FROM file GROUP BY x");
        let plan = plan.await.unwrap().create_physical_plan().await.unwrap();
        assert_eq!(plan.output_partitioning().partition_count(), LEAST);
    }

    #[test]
    fn datafusion_has_the_fast_functions() {
        let functions = SessionStateDefaults::default_scalar_functions();
        let aggregates = SessionStateDefaults::default_aggregate_functions();
        let mut names = functions.iter().map(|it| it.name());
        let mut all = aggregates.iter().map(|it| it.name()).collect::<Vec<_>>();
        all.extend(names.by_ref());
        for name in FAST_FUNCTIONS {
            assert!(all.contains(&name), "{name}");
        }
    }
}
