//! Filters that become stricter while a query runs.
//!
//! `ORDER BY time DESC LIMIT 10` needs only the rows that are later than the tenth one so far.
//! The sort gives the scan a filter, and changes it when it gets better rows. `max(time)` does
//! the same. Both check the rows themselves, too.
//!
//! A join could say which keys its first table has. But if a scan takes that filter, queries
//! with several joins can wait for ever with DataFusion 56, see
//! <https://github.com/apache/datafusion/issues/28034>. Nothing tells which filters are those of
//! joins, so the scan takes none while joins may make some.

use std::cmp::Ordering;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError, TryLockError};

use ::datafusion::common::Column as ColumnName;
use ::datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use ::datafusion::common::{Result as DfResult, ScalarValue};
use ::datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use ::datafusion::logical_expr::{Accumulator, Operator};
use ::datafusion::physical_expr::PhysicalExpr;
use ::datafusion::physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, DynamicFilterPhysicalExpr, Literal,
};
use ::datafusion::physical_expr_common::physical_expr::{
    snapshot_generation, snapshot_physical_expr,
};
use ::datafusion::physical_optimizer::pruning::PruningStatistics;
use arrow::array::{Array, ArrayRef, AsArray, DictionaryArray};
use arrow::compute::{SortOptions, filter, rank};
use arrow::datatypes::{Schema, SchemaRef, UInt32Type};

use super::filter::Condition;
use super::pruning::{ProtiumPruningStatistics, can_match, keeps_order};

/// The rows with the largest or the smallest values of a column are the best ones.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Best {
    /// A column of the file.
    pub(super) column: usize,
    pub(super) is_largest: bool,
}

impl Best {
    /// A sort that starts with the largest times has a filter such as `time > 17`, which
    /// becomes stricter with every later row.
    fn of_filter(filter: &Arc<dyn PhysicalExpr>, table: &Schema) -> Option<Self> {
        let mut best = None;
        filter
            .apply(|e| {
                if let Some(comparison) = e.downcast_ref::<BinaryExpr>()
                    && matches!(comparison.op(), Operator::Gt | Operator::Lt)
                    && let Some(column) = ordered_column(comparison.left(), table)
                {
                    best = Some(Self {
                        column: column.index(),
                        is_largest: *comparison.op() == Operator::Gt,
                    });
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .ok()?;
        best
    }

    /// The best of some values. `None` if all of them are null, or if they have no order.
    pub(super) fn among(self, values: ArrayRef) -> Option<ScalarValue> {
        let values = match values.as_dictionary_opt() {
            Some(dictionary) => used_values(dictionary)?,
            None => values,
        };
        if values.data_type().is_nested() {
            return None;
        }
        let mut best: Box<dyn Accumulator> = if self.is_largest {
            Box::new(MaxAccumulator::try_new(values.data_type()).ok()?)
        } else {
            Box::new(MinAccumulator::try_new(values.data_type()).ok()?)
        };
        best.update_batch(&[values]).ok()?;
        best.evaluate().ok().filter(|value| !value.is_null())
    }

    /// The better value comes first, and no value last.
    pub(super) fn compare(self, a: Option<&ScalarValue>, b: Option<&ScalarValue>) -> Ordering {
        match (a, b) {
            (Some(a), Some(b)) => {
                let order = a.partial_cmp(b).unwrap_or(Ordering::Equal);
                if self.is_largest {
                    order.reverse()
                } else {
                    order
                }
            }
            _ => b.is_some().cmp(&a.is_some()),
        }
    }

    /// Put the stripes with the best rows first, as far as the statistics know them.
    pub(super) fn sort_stripes(
        self,
        stripes: &mut [usize],
        table: &SchemaRef,
        statistics: &ProtiumPruningStatistics,
    ) {
        let column = ColumnName::from_name(table.field(self.column).name());
        let bounds = if self.is_largest {
            statistics.max_values(&column)
        } else {
            statistics.min_values(&column)
        };
        let options = SortOptions {
            descending: self.is_largest,
            nulls_first: false,
        };
        if let Some(bounds) = bounds
            && let Ok(ranks) = rank(&bounds, Some(options))
        {
            stripes.sort_by_key(|&stripe| ranks[stripe]);
        }
    }
}

/// The column whose order `e` has. `UNION ALL` converts columns if one of them has other
/// numbers, or no nulls.
fn ordered_column<'a>(e: &'a Arc<dyn PhysicalExpr>, table: &Schema) -> Option<&'a Column> {
    let Some(cast) = e.downcast_ref::<CastExpr>() else {
        return e.downcast_ref();
    };
    let from = cast.expr().data_type(table).ok()?;
    let column = ordered_column(cast.expr(), table)?;
    keeps_order(&from, cast.cast_type()).then_some(column)
}

/// The values of a dictionary that some rows have, each of them once.
fn used_values(rows: &DictionaryArray<UInt32Type>) -> Option<ArrayRef> {
    let mut is_used = vec![false; rows.values().len()];
    for key in rows.keys().iter().flatten() {
        is_used[key as usize] = true;
    }
    filter(rows.values(), &is_used.into()).ok()
}

/// Such a filter. All partitions of a scan share it.
#[derive(Debug)]
pub(super) struct DynamicFilter {
    /// Refers to the fields of `table`, the columns of the file.
    filter: Arc<dyn PhysicalExpr>,
    /// The rows that a sort above puts first, if it has asked for them.
    best: Option<Best>,
    table: SchemaRef,
    statistics: Arc<ProtiumPruningStatistics>,
    /// How many stripes have been opened.
    opened: AtomicUsize,
    last: Mutex<Arc<Needed>>,
}

/// What a dynamic filter said at some time.
#[derive(Debug, Default)]
pub(super) struct Needed {
    /// Another one for every change of the filter.
    generation: u64,
    /// Whether the operator has not said anything yet, because it has not got enough rows.
    pub(super) is_waiting: bool,
    /// What rows must meet.
    pub(super) condition: Option<Condition>,
    /// Which stripes can have such rows, if the statistics tell.
    stripes: Option<Arc<Vec<bool>>>,
    /// How many stripes had been opened when the statistics were asked for the last time.
    asked_after: Option<usize>,
    /// Whether the filter has changed since then.
    is_old: bool,
    /// Which rows make the condition stricter.
    pub(super) best: Option<Best>,
}

impl DynamicFilter {
    pub(super) fn new(
        filter: Arc<dyn PhysicalExpr>,
        best: Option<Best>,
        table: SchemaRef,
        statistics: Arc<ProtiumPruningStatistics>,
    ) -> Self {
        Self {
            filter,
            best,
            table,
            statistics,
            opened: AtomicUsize::new(0),
            last: Mutex::default(),
        }
    }

    /// Say that a stripe is being opened.
    pub(super) fn add_opened(&self) {
        self.opened.fetch_add(1, Relaxed);
    }

    pub(super) fn expression(&self) -> &Arc<dyn PhysicalExpr> {
        &self.filter
    }

    /// What the filter says now. If somebody else is looking, this can be what it said `before`,
    /// which stays right, because it only gets stricter.
    fn needed(&self, before: &Arc<Needed>) -> DfResult<Arc<Needed>> {
        let mut last = match self.last.try_lock() {
            Err(TryLockError::WouldBlock) if before.condition.is_some() => {
                return Ok(Arc::clone(before));
            }
            Err(TryLockError::Poisoned(e)) => e.into_inner(),
            Ok(last) => last,
            Err(_) => self.last.lock().unwrap_or_else(PoisonError::into_inner),
        };
        let generation = snapshot_generation(&self.filter);
        if generation != last.generation || last.is_old && self.can_ask(&last) {
            *last = Arc::new(self.look(generation, &last)?);
        }
        Ok(Arc::clone(&last))
    }

    /// Whether to ask the statistics again. That takes time for every stripe of the file, so with
    /// many of them only when twice as many have been opened.
    fn can_ask(&self, last: &Needed) -> bool {
        const FEW: usize = 64;
        let is_time = |after: usize| self.opened.load(Relaxed) >= 2 * after;
        self.statistics.num_containers() <= FEW || last.asked_after.is_none_or(is_time)
    }

    fn look(&self, generation: u64, last: &Needed) -> DfResult<Needed> {
        let filter = snapshot_physical_expr(Arc::clone(&self.filter))?;
        let mut needed = Needed {
            generation,
            is_waiting: is_true(&filter),
            best: self.best,
            ..Needed::default()
        };
        if !needed.is_waiting {
            if self.can_ask(last) {
                needed.asked_after = Some(self.opened.load(Relaxed));
                needed.stripes = can_match(&filter, &self.table, &self.statistics).map(Arc::new);
            } else {
                // This stays right, too.
                needed.asked_after = last.asked_after;
                needed.stripes = last.stripes.clone();
                needed.is_old = true;
            }
            needed.best = self.best.or(Best::of_filter(&filter, &self.table));
            needed.condition = Some(Condition::new(filter, &self.table)?);
        }
        Ok(needed)
    }
}

/// An operator starts with this filter.
fn is_true(filter: &Arc<dyn PhysicalExpr>) -> bool {
    let literal = filter.downcast_ref::<Literal>();
    literal.is_some_and(|l| *l.value() == ScalarValue::Boolean(Some(true)))
}

/// Whether a filter on the fields of `schema` changes while the query runs, and is right.
///
/// DataFusion 56 mixes up the columns if a key is a part of another one, as in
/// `ORDER BY a * b, a`: <https://github.com/apache/datafusion/issues/26029>. And in lists and
/// structs `max` takes a null for the largest value, but the filter for the smallest one.
pub(super) fn is_usable(filter: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    let mut is_dynamic = false;
    let is_wrong = filter.exists(|e| {
        if !e.is::<DynamicFilterPhysicalExpr>() {
            return Ok(false);
        }
        is_dynamic = true;
        let keys = e.children();
        for key in &keys {
            if key.data_type(schema)?.is_nested() {
                return Ok(true);
            }
            for other in keys.iter().filter(|other| *other != key) {
                if other.exists(|part| Ok(part == *key))? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    });
    is_dynamic && !is_wrong.unwrap_or(true)
}

/// With the part that is used, after the query.
impl fmt::Display for DynamicFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let needed = self.needed(&Arc::default());
        match needed.as_ref().map(|needed| &needed.condition) {
            Ok(Some(condition)) => write!(f, "DynamicFilter [ {condition} ]"),
            _ => write!(f, "DynamicFilter [ empty ]"),
        }
    }
}

impl Needed {
    pub(super) fn can_match(&self, stripe: usize) -> bool {
        self.stripes.as_ref().is_none_or(|stripes| stripes[stripe])
    }
}

/// What a reader knows of the dynamic filter of a scan, if that has one.
#[derive(Clone)]
pub(super) struct Watch {
    filter: Option<Arc<DynamicFilter>>,
    pub(super) needed: Arc<Needed>,
}

impl Watch {
    /// For a reader that has not asked yet.
    pub(super) fn new(filter: Option<Arc<DynamicFilter>>) -> Self {
        Self {
            filter,
            needed: Arc::default(),
        }
    }

    /// Look at what the filter says now. Returns whether that has changed.
    pub(super) fn update(&mut self) -> DfResult<bool> {
        let Some(filter) = &self.filter else {
            return Ok(false);
        };
        let before = self.needed.generation;
        if snapshot_generation(&filter.filter) == before && !self.needed.is_old {
            return Ok(false);
        }
        self.needed = filter.needed(&self.needed)?;
        Ok(self.needed.generation != before)
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;

    use ::datafusion::physical_expr::expressions::lit;
    use tempfile::NamedTempFile;

    use super::*;
    use crate::ProtiumTableProvider;
    use protium::schema::encodings::default_encodings;
    use protium::{
        CoderRegistry, ColumnData, ColumnSpec, DataType, LogicalColumn, LogicalType, ProtiumWriter,
    };

    /// A filter on a file with the numbers from 0, one in every stripe.
    fn watch(stripes: i64) -> (NamedTempFile, Arc<DynamicFilterPhysicalExpr>, Watch) {
        let file = NamedTempFile::new().unwrap();
        let i64 = LogicalType::Primitive {
            data_type: DataType::I64,
        };
        let column = ColumnSpec::new("x", i64.clone(), default_encodings(&i64));
        let schema = protium::Schema::new(vec![column]);
        let output = File::create(file.path()).unwrap();
        let mut writer = ProtiumWriter::new(output, schema, &CoderRegistry::default()).unwrap();
        for number in 0..stripes {
            let numbers = LogicalColumn::Primitive(ColumnData::I64(vec![number]));
            writer.write_column("x", numbers).unwrap();
            writer.finish_stripe().unwrap();
        }
        writer.finish().unwrap();
        let provider = ProtiumTableProvider::try_new(file.path()).unwrap();
        let table = Arc::clone(provider.arrow_schema());
        let x = Arc::new(Column::new("x", 0));
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![x], lit(true)));
        let statistics = Arc::clone(&provider.pruning_stats);
        let dynamic = DynamicFilter::new(Arc::clone(&filter) as _, None, table, statistics);
        (file, filter, Watch::new(Some(Arc::new(dynamic))))
    }

    #[test]
    fn statistics_of_many_stripes_are_not_asked_after_every_change() {
        for (stripes, are_few) in [(64, true), (65, false)] {
            let (_file, filter, mut watch) = watch(stripes);
            let limit = |limit: i64| {
                let x = Arc::new(Column::new("x", 0));
                let condition = BinaryExpr::new(x, Operator::Lt, lit(limit));
                filter.update(Arc::new(condition)).unwrap();
            };
            let open = |watch: &Watch, count| {
                (0..count).for_each(|_| watch.filter.as_ref().unwrap().add_opened());
            };
            assert!(watch.update().unwrap() && watch.needed.is_waiting);
            open(&watch, 3);
            limit(20);
            assert!(watch.update().unwrap());
            assert!(watch.needed.can_match(19) && !watch.needed.can_match(20));

            // The condition is always the new one.
            open(&watch, 2);
            limit(10);
            assert!(watch.update().unwrap());
            let condition = watch.needed.condition.as_ref().unwrap();
            assert_eq!(condition.to_string(), "x@0 < 10");
            assert_eq!(watch.needed.can_match(15), !are_few);

            open(&watch, 1);
            assert!(!watch.update().unwrap());
            assert!(watch.needed.can_match(9) && !watch.needed.can_match(15));
        }
    }
}
