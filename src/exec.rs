//! The scan of a `.protium` file as a DataFusion [`ExecutionPlan`].
//!
//! The stripes are divided among a few partitions, not more than the session wants, and
//! every partition reads its stripes one after the other: the next one when the batch of the
//! one before has been taken. So the number of threads and the memory do not depend on how
//! many stripes a file has, and a query with a limit stops early.
//!
//! Operators such as `ORDER BY` with a limit find out while the query runs which rows they do
//! not need. The scan asks for that before it reads a stripe, and before every column of it.

use std::fmt;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;

use ::datafusion::common::Statistics;
use ::datafusion::common::config::ConfigOptions;
use ::datafusion::common::tree_node::TreeNodeRecursion;
use ::datafusion::error::{DataFusionError, Result as DfResult};
use ::datafusion::execution::TaskContext;
use ::datafusion::physical_expr::expressions::Column;
use ::datafusion::physical_expr::utils::{conjunction_opt, reassign_expr_columns};
use ::datafusion::physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
use ::datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, apply_expression_roots,
};
use ::datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use ::datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use ::datafusion::physical_plan::statistics::StatisticsArgs;
use ::datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    SortOrderPushdownResult,
};
use arrow::datatypes::SchemaRef;

use super::dynamic::{self, Best, DynamicFilter};
use super::filter::Condition;
use super::pruning::ProtiumPruningStatistics;
use protium::FileMetadata;

mod stream;

use stream::{HeadStart, Stripes};

/// Reads columns of a `.protium` file. See [`ProtiumTableProvider`](super::ProtiumTableProvider).
///
/// Only the wanted columns are read, and only in stripes that can have matching rows. Without
/// any column, as for `count(*)`, the batches have nothing but their number of rows.
#[derive(Debug, Clone)]
pub struct ProtiumExec {
    path: PathBuf,
    /// The header and the footer, which were read once for all partitions. The schema of a
    /// file in catalog mode is in here too.
    metadata: FileMetadata,
    /// The Arrow schema of all columns in the file.
    table: SchemaRef,
    /// The columns to read, and their fields.
    columns: Vec<usize>,
    schema: SchemaRef,
    /// The stripes to read. The others cannot have matching rows, or a limit does not need them.
    stripes: Vec<usize>,
    /// Which of `stripes` every partition reads.
    partitions: Vec<Range<usize>>,
    /// No partition returns more rows than this. There are no conditions then.
    limit: Option<usize>,
    /// Pages where no row meets these are left out.
    conditions: Vec<Condition>,
    /// What the operators above need while the query runs.
    dynamic_filter: Option<Arc<DynamicFilter>>,
    /// The rows that an `ORDER BY` puts first.
    best: Option<Best>,
    /// How many rows an `ORDER BY` with `LIMIT` keeps, if that is known.
    sort_limit: Option<usize>,
    head_start: Arc<HeadStart>,
    statistics: Arc<Statistics>,
    /// The statistics of the stripes.
    pruning_stats: Arc<ProtiumPruningStatistics>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ProtiumExec {
    /// Read `columns`, or all of them, from `stripes` of the file at `path`.
    ///
    /// `metadata`, `table`, `statistics` and `pruning_stats` are those of the whole file.
    pub(super) fn new(
        path: PathBuf,
        metadata: FileMetadata,
        table: SchemaRef,
        columns: Option<&[usize]>,
        stripes: Vec<usize>,
        statistics: Statistics,
        pruning_stats: Arc<ProtiumPruningStatistics>,
    ) -> DfResult<Self> {
        let mut statistics = statistics.project(columns.as_ref());
        if stripes.len() < metadata.stripe_row_counts().len() {
            statistics = statistics.to_inexact();
        }
        let all = || (0..table.fields().len()).collect();
        let columns = columns.map_or_else(all, <[usize]>::to_vec);
        let schema = Arc::new(table.project(&columns)?);
        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Ok(Self {
            path,
            metadata,
            table,
            columns,
            schema,
            partitions: vec![0..stripes.len(); 1],
            stripes,
            limit: None,
            conditions: Vec::new(),
            dynamic_filter: None,
            best: None,
            sort_limit: None,
            head_start: Arc::default(),
            statistics: Arc::new(statistics),
            pruning_stats,
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Return only rows that a query with these conditions needs: pages where no row meets
    /// all of them are left out, and other rows can be. They are checked in this order.
    pub(super) fn with_conditions(mut self, conditions: Vec<Condition>) -> Self {
        if !conditions.is_empty() {
            // The statistics also describe the rows that are left out.
            self.statistics = Arc::new(Arc::unwrap_or_clone(self.statistics).to_inexact());
        }
        self.conditions = conditions;
        self
    }

    /// Return at most this many rows from every partition.
    pub(super) fn with_limit(mut self, limit: Option<usize>) -> Self {
        self.limit = limit;
        self
    }

    /// Say that the next `ORDER BY` above the scan keeps this many rows.
    pub(super) fn with_sort_limit(mut self, rows: usize) -> Self {
        self.sort_limit = Some(rows);
        self
    }

    /// Whether an operator can know after a page which rows it does not need. A sort does not
    /// know that before it has as many rows as it keeps.
    fn can_learn_from_a_page(&self) -> bool {
        let page_rows = self.metadata.page_rows();
        self.sort_limit.is_none_or(|limit| limit <= page_rows)
    }

    /// Divide the stripes among up to `count` partitions with about as many rows.
    pub(super) fn with_partitions(mut self, count: usize) -> Self {
        let rows = |stripe: &usize| self.metadata.stripe_row_counts()[*stripe] as u128;
        let total: u128 = self.stripes.iter().map(rows).sum();
        let count = count.min(self.stripes.len()).max(1);
        let mut partitions = Vec::with_capacity(count);
        let (mut start, mut seen) = (0, 0);
        for (i, stripe) in self.stripes.iter().enumerate() {
            seen += rows(stripe);
            let end = i + 1;
            let missing = count - partitions.len() - 1;
            let full = seen * count as u128 >= total * (partitions.len() as u128 + 1);
            // Every partition that follows gets a stripe too.
            if missing > 0 && (full || self.stripes.len() - end == missing) {
                partitions.push(start..end);
                start = end;
            }
        }
        partitions.push(start..self.stripes.len());
        let partitioning = Partitioning::UnknownPartitioning(partitions.len());
        let properties = Arc::unwrap_or_clone(self.properties);
        self.properties = Arc::new(properties.with_partitioning(partitioning));
        self.partitions = partitions;
        self
    }

    /// The stripes that are read, counted from 0. Statistics and filters show that the
    /// others have no matching rows, or a limit does not need them.
    pub fn stripes(&self) -> &[usize] {
        &self.stripes
    }
}

impl DisplayAs for ProtiumExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let names: Vec<_> = self
            .schema
            .fields()
            .iter()
            .map(|field| field.name())
            .collect();
        write!(
            f,
            "ProtiumExec: path={}, stripes={}/{}, partitions={}, columns={names:?}",
            self.path.display(),
            self.stripes.len(),
            self.metadata.stripe_row_counts().len(),
            self.partitions.len(),
        )?;
        if let Some(best) = self.best {
            let order = ["ASC", "DESC"][usize::from(best.is_largest)];
            let name = self.table.field(best.column).name();
            write!(f, ", stripe order={name} {order}")?;
        }
        if let Some(limit) = self.limit {
            write!(f, ", limit={limit}")?;
        }
        for (i, condition) in self.conditions.iter().enumerate() {
            let before = if i == 0 { ", filter=" } else { " AND " };
            write!(f, "{before}{condition}")?;
        }
        if let Some(filter) = &self.dynamic_filter {
            let before = [", filter=", " AND "][usize::from(!self.conditions.is_empty())];
            write!(f, "{before}{filter}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ProtiumExec {
    fn name(&self) -> &str {
        "ProtiumExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        let conditions = self.conditions.iter().map(Condition::expression);
        // Operators do not fill in a filter that nobody has.
        let filters = self.dynamic_filter.iter().map(|filter| filter.expression());
        apply_expression_roots(conditions.chain(filters), f)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal(
                "ProtiumExec has no children".into(),
            ))
        }
    }

    /// Without the filter: tasks of the run before could still change it.
    fn reset_state(self: Arc<Self>) -> DfResult<Arc<dyn ExecutionPlan>> {
        let mut scan = Arc::unwrap_or_clone(self);
        scan.dynamic_filter = None;
        scan.head_start = Arc::default();
        scan.metrics = ExecutionPlanMetricsSet::new();
        Ok(Arc::new(scan))
    }

    /// Read those stripes first that have the first rows of an `ORDER BY`, as far as the
    /// statistics tell. With a limit, they often rule out all others.
    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DfResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        let column = |e: &PhysicalSortExpr| e.expr.downcast_ref::<Column>().map(Column::index);
        let Some((first, column)) = order.first().and_then(|e| Some((e, column(e)?))) else {
            return Ok(SortOrderPushdownResult::Unsupported);
        };
        // A limit without an order takes the first rows of the file.
        if self.limit.is_some() || !self.can_learn_from_a_page() {
            return Ok(SortOrderPushdownResult::Unsupported);
        }
        let best = Best {
            column: self.columns[column],
            is_largest: first.options.descending,
        };
        let mut scan = self.clone();
        best.sort_stripes(&mut scan.stripes, &self.table, &self.pruning_stats);
        // Every partition gets some of the best.
        let count = self.partitions.len();
        let sorted = std::mem::take(&mut scan.stripes);
        scan.partitions.clear();
        for partition in 0..count {
            let start = scan.stripes.len();
            let stripes = sorted.iter().skip(partition).step_by(count);
            scan.stripes.extend(stripes);
            scan.partitions.push(start..scan.stripes.len());
        }
        scan.best = Some(best);
        let inner = Arc::new(scan);
        Ok(SortOrderPushdownResult::Inexact { inner })
    }

    /// Take the filters that change while the query runs. The others came with `scan` already.
    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        result: ChildPushdownResult,
        config: &ConfigOptions,
    ) -> DfResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let filters = result.parent_filters.into_iter();
        let filters: Vec<_> = filters.map(|parent| parent.filter).collect();
        // Rows that do not meet them can be returned, so the operators must check them, too.
        let answer = vec![PushedDown::No; filters.len()];
        let answer = FilterPushdownPropagation::with_parent_pushdown_result(answer);
        // A limit counts all rows. With the filters of joins, see `dynamic`, a query can hang.
        let has_joins = config.optimizer.enable_join_dynamic_filter_pushdown;
        if phase == FilterPushdownPhase::Pre || self.limit.is_some() || has_joins {
            return Ok(answer);
        }
        let filters = filters.into_iter();
        let filters = filters.filter(|filter| dynamic::is_usable(filter, &self.schema));
        let filters = filters.map(|filter| reassign_expr_columns(filter, &self.table));
        let Some(filter) = conjunction_opt(filters.collect::<DfResult<Vec<_>>>()?) else {
            return Ok(answer);
        };
        let mut scan = self.clone();
        scan.statistics = Arc::new(Arc::unwrap_or_clone(scan.statistics).to_inexact());
        let (table, statistics) = (Arc::clone(&self.table), Arc::clone(&self.pruning_stats));
        let filter = DynamicFilter::new(filter, self.best, table, statistics);
        scan.dynamic_filter = Some(Arc::new(filter));
        Ok(answer.with_updated_node(Arc::new(scan)))
    }

    /// The statistics of the columns that are read. With an exact number of rows and exact
    /// minima and maxima, DataFusion answers `count(*)`, `min` and `max` without reading any
    /// data.
    fn statistics_from_inputs(
        &self,
        _: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> DfResult<Arc<Statistics>> {
        Ok(match args.partition() {
            Some(_) if self.partitions.len() > 1 => Arc::new(Statistics::new_unknown(&self.schema)),
            _ => Arc::clone(&self.statistics),
        })
    }

    /// `output_rows`, and how many stripes and pages were left out because of a filter.
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let Some(stripes) = self.partitions.get(partition) else {
            return Err(DataFusionError::Internal(format!(
                "ProtiumExec: partition {partition} out of range (have {})",
                self.partitions.len()
            )));
        };
        if partition == 0 {
            let skipped = self.metadata.stripe_row_counts().len() - self.stripes.len();
            let count = MetricBuilder::new(&self.metrics).counter("stripes_skipped", partition);
            count.add(skipped);
        }
        let stripes = &self.stripes[stripes.clone()];
        Ok(Box::pin(Stripes::new(self.clone(), partition, stripes)))
    }
}
