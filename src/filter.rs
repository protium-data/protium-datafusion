//! Reading only the pages of a stripe that hold rows which a query wants.
//!
//! The conditions of a query are checked one after the other, on nothing but the columns
//! that they need. Pages where no row meets them are left out when further columns are
//! read. DataFusion checks all conditions again, so it is safe to return more rows than
//! necessary, for example when a condition cannot be computed here.

use std::collections::HashMap;
use std::fmt;
use std::io::{Read, Seek};
use std::ops::Range;
use std::sync::Arc;

use ::datafusion::error::{DataFusionError, Result as DfResult};
use ::datafusion::physical_expr::PhysicalExpr;
use ::datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, BooleanBufferBuilder, DictionaryArray, UInt32Array,
};
use arrow::compute::{FilterBuilder, and, and_not, prep_null_mask_filter, take};
use arrow::datatypes::{SchemaRef, UInt32Type};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};

use super::dynamic::{Best, Watch};
use protium::LogicalType;
use protium::ProtiumReader;
use protium::arrow::to_arrow_array_as;

/// What the rows of a query must meet, or a part of it.
#[derive(Debug, Clone)]
pub(super) struct Condition {
    /// Refers to the fields of `schema`.
    expression: Arc<dyn PhysicalExpr>,
    /// The columns of the file that the expression needs.
    columns: Vec<usize>,
    /// The fields of `columns`.
    schema: SchemaRef,
}

impl Condition {
    /// `expression` refers to the fields of `table`, which are the columns of the file.
    pub(super) fn new(expression: Arc<dyn PhysicalExpr>, table: &SchemaRef) -> DfResult<Self> {
        let mut columns: Vec<usize> = collect_columns(&expression)
            .iter()
            .map(|column| column.index())
            .collect();
        columns.sort_unstable();
        let schema = Arc::new(table.project(&columns)?);
        Ok(Self {
            expression: reassign_expr_columns(expression, &schema)?,
            columns,
            schema,
        })
    }

    pub(super) fn expression(&self) -> &Arc<dyn PhysicalExpr> {
        &self.expression
    }

    pub(super) fn columns(&self) -> &[usize] {
        &self.columns
    }

    /// Which of `count` rows meet the condition. `arrays` has their values in `columns`.
    fn check(&self, arrays: Vec<ArrayRef>, count: usize) -> DfResult<BooleanArray> {
        // The same value always gives the same answer.
        if let [array] = &arrays[..]
            && let Some((values, places)) = distinct_values(array)
        {
            let count = values.len();
            let matches = self.evaluate(vec![values], count)?;
            return Ok(take(&matches, &places, None)?.as_boolean().clone());
        }
        self.evaluate(arrays, count)
    }

    fn evaluate(&self, arrays: Vec<ArrayRef>, count: usize) -> DfResult<BooleanArray> {
        let options = RecordBatchOptions::new().with_row_count(Some(count));
        let batch = RecordBatch::try_new_with_options(Arc::clone(&self.schema), arrays, &options)?;
        let matches = self.expression.evaluate(&batch)?.into_array(count)?;
        let matches = matches.as_boolean_opt().ok_or_else(|| {
            DataFusionError::Internal(format!("{} is not a condition", self.expression))
        })?;
        Ok(match matches.null_count() {
            0 => matches.clone(),
            _ => prep_null_mask_filter(matches),
        })
    }
}

/// The values of a dictionary, as an array of the same type, and where the value of every row
/// is in it. `None` if this is not a dictionary, or if there are not fewer values than rows.
fn distinct_values(array: &ArrayRef) -> Option<(ArrayRef, UInt32Array)> {
    let dictionary = array.as_dictionary_opt::<UInt32Type>()?;
    let keys = dictionary.keys();
    let count = dictionary.values().len();
    if count >= keys.len() {
        return None;
    }
    let null = u32::try_from(count).ok()?;
    let (each, places): (UInt32Array, UInt32Array) = match keys.null_count() {
        0 => ((0..null).collect::<Vec<_>>().into(), keys.clone()),
        _ => (
            (0..null).map(Some).chain([None]).collect(),
            keys.iter().map(|key| Some(key.unwrap_or(null))).collect(),
        ),
    };
    let values = DictionaryArray::try_new(each, Arc::clone(dictionary.values())).ok()?;
    Some((Arc::new(values), places))
}

/// A stripe that is being read.
struct Stripe<R: Read + Seek> {
    reader: ProtiumReader<R>,
    /// The types that the columns of the file should have.
    table: SchemaRef,
    number: usize,
    /// How many of its rows are wanted, from its start.
    rows: usize,
    page_rows: usize,
    /// How many of its pages have been read with all wanted columns.
    pages_read: usize,
}

impl<R: Read + Seek> Stripe<R> {
    fn pages(&self) -> usize {
        self.rows.div_ceil(self.page_rows)
    }

    fn rows_of(&self, page: usize) -> Range<usize> {
        let start = page * self.page_rows;
        start..self.rows.min(start + self.page_rows)
    }

    fn has_dictionary(&self, column: usize) -> bool {
        match &self.reader.schema().columns[column].logical_type {
            LogicalType::Nullable { inner } => matches!(**inner, LogicalType::Dictionary { .. }),
            logical_type => matches!(logical_type, LogicalType::Dictionary { .. }),
        }
    }

    fn read(&mut self, column: usize, pages: &[usize]) -> DfResult<ArrayRef> {
        let ranges: Vec<_> = pages.iter().map(|&page| self.rows_of(page)).collect();
        let field = self.table.field(column);
        let values = self
            .reader
            .read_rows_at_stripe(field.name(), self.number, &ranges);
        let logical_type = &self.reader.schema().columns[column].logical_type;
        values
            .and_then(|values| to_arrow_array_as(values, logical_type, field.data_type()))
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }
}

/// Some of the rows that match, and which of them also meet some conditions.
#[derive(Clone)]
struct Sample {
    /// Where these rows are in the arrays.
    rows: UInt32Array,
    matches: BooleanArray,
}

/// Some pages of a stripe.
#[derive(Clone)]
struct Pages {
    numbers: Vec<usize>,
    /// Which rows of these pages meet the conditions that were checked.
    matches: BooleanArray,
    /// Conditions that were not checked, because they rule out none of the pages.
    unchecked: Vec<Condition>,
    /// What `unchecked` says about some rows.
    sample: Option<Sample>,
    /// The columns that were read. They have the rows of these pages.
    arrays: HashMap<usize, ArrayRef>,
    /// What it said when the rows were checked the last time.
    dynamic_filter: Watch,
}

impl Pages {
    fn has(&self, columns: &[usize]) -> bool {
        columns.iter().all(|c| self.arrays.contains_key(c))
    }

    /// Where the rows of every page are in the arrays, and how many of them match.
    fn places<R: Read + Seek>(&self, stripe: &Stripe<R>) -> Vec<(Range<usize>, usize)> {
        let mut end = 0;
        let place = |&page: &usize| {
            let (start, rows) = (end, stripe.rows_of(page).len());
            end += rows;
            (start..end, self.matches.slice(start, rows).true_count())
        };
        self.numbers.iter().map(place).collect()
    }

    /// The values of some columns in all rows. If a column has not been read yet, the pages
    /// without a match are dropped first.
    fn columns<R: Read + Seek>(
        &mut self,
        stripe: &mut Stripe<R>,
        columns: &[usize],
    ) -> DfResult<Vec<ArrayRef>> {
        for &column in columns {
            if !self.arrays.contains_key(&column) {
                self.drop_without_match(stripe)?;
                let array = stripe.read(column, &self.numbers)?;
                self.arrays.insert(column, array);
            }
        }
        let arrays = columns
            .iter()
            .map(|column| Arc::clone(&self.arrays[column]));
        Ok(arrays.collect())
    }

    fn drop_without_match<R: Read + Seek>(&mut self, stripe: &Stripe<R>) -> DfResult<()> {
        let mut kept = Vec::new();
        let mut keep = BooleanBufferBuilder::new(self.matches.len());
        for (&page, (rows, matches)) in self.numbers.iter().zip(self.places(stripe)) {
            keep.append_n(rows.len(), matches > 0);
            if matches > 0 {
                kept.push(page);
            }
        }
        if kept.len() < self.numbers.len() {
            let keep = BooleanArray::new(keep.finish(), None);
            let keep = FilterBuilder::new(&keep).optimize().build();
            for array in self.arrays.values_mut() {
                *array = keep.filter(array)?;
            }
            self.set_matches(keep.filter(&self.matches)?.as_boolean().clone());
            self.numbers = kept;
        }
        Ok(())
    }

    fn set_matches(&mut self, matches: BooleanArray) {
        self.matches = matches;
        self.sample = None;
    }

    /// Leave out the rows that do not meet `condition`, if that can rule out a page. Otherwise
    /// it `stays`, because together with the next conditions it can.
    fn check<R: Read + Seek>(
        &mut self,
        stripe: &mut Stripe<R>,
        condition: &Condition,
        stays: bool,
    ) -> DfResult<()> {
        self.columns(stripe, &condition.columns)?;
        // Rows that cannot be checked here may match.
        if let Ok(sample) = self.sample_with(condition) {
            let rules_out = self.can_rule_out_a_page(stripe, &sample);
            if rules_out || stays {
                self.unchecked.push(condition.clone());
                self.sample = Some(sample);
            }
            if rules_out {
                self.check_all()?;
            }
        }
        Ok(())
    }

    /// Leave out the rows that do not meet a condition which was not checked yet.
    fn check_all(&mut self) -> DfResult<()> {
        for condition in std::mem::take(&mut self.unchecked) {
            if let Ok(matches) = condition.check(self.known(&condition), self.matches.len()) {
                self.set_matches(and(&self.matches, &matches)?);
            }
        }
        Ok(())
    }

    /// The columns of a condition, which were all read.
    fn known(&self, condition: &Condition) -> Vec<ArrayRef> {
        let columns = condition.columns.iter();
        columns.map(|c| Arc::clone(&self.arrays[c])).collect()
    }

    /// One row in 16, and whether it matches and meets the conditions, also `condition`.
    fn sample_with(&self, condition: &Condition) -> DfResult<Sample> {
        let mut sample = match &self.sample {
            Some(sample) => sample.clone(),
            None => {
                let rows = (0..self.matches.len() as u32).step_by(16);
                let rows = rows.collect::<Vec<_>>().into();
                let matches = take(&self.matches, &rows, None)?.as_boolean().clone();
                let mut sample = Sample { rows, matches };
                for condition in &self.unchecked {
                    self.check_sample(&mut sample, condition)?;
                }
                sample
            }
        };
        self.check_sample(&mut sample, condition)?;
        Ok(sample)
    }

    fn check_sample(&self, sample: &mut Sample, condition: &Condition) -> DfResult<()> {
        let some = self.known(condition).into_iter();
        let some = some.map(|array| take(&array, &sample.rows, None));
        let matches = condition.check(some.collect::<Result<_, _>>()?, sample.rows.len())?;
        sample.matches = and(&sample.matches, &matches)?;
        Ok(())
    }

    /// Whether less than a quarter of the rows meet the conditions that were not checked.
    fn is_met_by_few(&self) -> bool {
        let few = |s: &Sample| s.matches.true_count() * 4 < s.matches.len();
        !self.unchecked.is_empty() && self.sample.as_ref().is_none_or(few)
    }

    /// Whether there can be a page where no row matches. One where a row of the sample does has
    /// to be read.
    fn can_rule_out_a_page<R: Read + Seek>(&self, stripe: &Stripe<R>, sample: &Sample) -> bool {
        let places = self.places(stripe).into_iter();
        let mut places = places.filter(|(_, matches)| *matches > 0);
        places.any(|(rows, _)| {
            let place = |row: usize| {
                sample
                    .rows
                    .values()
                    .partition_point(|&r| (r as usize) < row)
            };
            let (start, end) = (place(rows.start), place(rows.end));
            sample.matches.slice(start, end - start).true_count() == 0
        })
    }

    /// Look for the rows that are still needed, if the dynamic filter has changed, and if that
    /// can save reading some pages of `columns`.
    fn check_again<R: Read + Seek>(
        &mut self,
        stripe: &mut Stripe<R>,
        columns: &[usize],
    ) -> DfResult<()> {
        if !self.dynamic_filter.update()? {
            return Ok(());
        }
        let needed = Arc::clone(&self.dynamic_filter.needed);
        let Some(condition) = &needed.condition else {
            return Ok(());
        };
        let is_other = |c: &usize| !condition.columns.contains(c) && !self.arrays.contains_key(c);
        // The operator checks the rows itself.
        if columns.iter().any(is_other) {
            self.check(stripe, condition, false)?;
        }
        Ok(())
    }

    /// The rows of `count` pages with matches: those with the best values, or the first ones.
    fn choose<R: Read + Seek>(
        &self,
        stripe: &Stripe<R>,
        best: Option<Best>,
        count: usize,
    ) -> DfResult<BooleanArray> {
        let mut pages = Vec::new();
        for (rows, matches) in self.places(stripe) {
            if matches == 0 {
                continue;
            }
            let value = match best {
                Some(best) => {
                    let values = self.arrays[&best.column].slice(rows.start, rows.len());
                    let matches = self.matches.slice(rows.start, rows.len());
                    best.among(arrow::compute::filter(&values, &matches)?)
                }
                None => None,
            };
            pages.push((rows, value));
        }
        if let Some(best) = best {
            pages.sort_by(|(_, a), (_, b)| best.compare(a.as_ref(), b.as_ref()));
        }
        pages.truncate(count);
        pages.sort_by_key(|(rows, _)| rows.start);
        let mut chosen = BooleanBufferBuilder::new(self.matches.len());
        for (rows, _) in pages {
            chosen.append_n(rows.start - chosen.len(), false);
            chosen.append_n(rows.len(), true);
        }
        chosen.append_n(self.matches.len() - chosen.len(), false);
        Ok(BooleanArray::new(chosen.finish(), None))
    }

    /// The matching rows with `columns`, whose fields are in `schema`. The dynamic filter is
    /// asked again before every column that is read.
    fn read<R: Read + Seek>(
        mut self,
        stripe: &mut Stripe<R>,
        columns: &[usize],
        schema: &SchemaRef,
    ) -> DfResult<RecordBatch> {
        for i in 0..columns.len() {
            if !self.has(&columns[i..]) {
                self.check_again(stripe, &columns[i..])?;
            }
            if self.matches.true_count() == 0 {
                return Ok(RecordBatch::new_empty(Arc::clone(schema)));
            }
            self.columns(stripe, &columns[i..=i])?;
        }
        stripe.pages_read += self.numbers.len();
        let mut arrays = self.columns(stripe, columns)?;
        let count = self.matches.true_count();
        if count < self.matches.len() {
            let matches = FilterBuilder::new(&self.matches).optimize().build();
            for array in &mut arrays {
                *array = matches.filter(array)?;
            }
        }
        let options = RecordBatchOptions::new().with_row_count(Some(count));
        let schema = Arc::clone(schema);
        Ok(RecordBatch::try_new_with_options(schema, arrays, &options)?)
    }
}

/// The rows of a stripe that a query wants and that have not been read yet, and maybe others.
pub(super) struct WantedRows<R: Read + Seek> {
    stripe: Stripe<R>,
    pages: Pages,
}

impl<R: Read + Seek> WantedRows<R> {
    /// The first `rows` rows of a stripe. `table` has the types that the columns of the file
    /// should have.
    pub(super) fn new(
        reader: ProtiumReader<R>,
        stripe: usize,
        rows: usize,
        table: &SchemaRef,
        dynamic_filter: Watch,
    ) -> Self {
        let stripe = Stripe {
            page_rows: reader.metadata().page_rows(),
            reader,
            table: Arc::clone(table),
            number: stripe,
            rows,
            pages_read: 0,
        };
        Self {
            pages: Pages {
                numbers: (0..stripe.pages()).collect(),
                matches: vec![true; rows].into(),
                unchecked: Vec::new(),
                sample: None,
                arrays: HashMap::new(),
                dynamic_filter,
            },
            stripe,
        }
    }

    /// Leave out rows that do not meet the conditions, if that can save reading some pages of
    /// `columns` afterwards. They are checked in this order.
    pub(super) fn check(&mut self, conditions: &[Condition], columns: &[usize]) -> DfResult<()> {
        for (i, condition) in conditions.iter().enumerate() {
            self.pages.columns(&mut self.stripe, &condition.columns)?;
            // If nothing is left to read, checking twice would only take time.
            let is_last = conditions[i + 1..]
                .iter()
                .all(|c| self.pages.has(&c.columns));
            if is_last && self.pages.has(columns) {
                break;
            }
            self.pages.check(&mut self.stripe, condition, true)?;
            if self.pages.matches.true_count() == 0 {
                break;
            }
        }
        Ok(())
    }

    /// Whether nothing at all has been read.
    pub(super) fn is_untouched(&self) -> bool {
        self.pages.arrays.is_empty() && self.stripe.pages_read == 0
    }

    /// How many pages have been read with all wanted columns.
    pub(super) fn pages_read(&self) -> usize {
        self.stripe.pages_read
    }

    pub(super) fn unread_pages(&self) -> usize {
        self.stripe.pages() - self.stripe.pages_read
    }

    /// Whether no rows are wanted any more.
    pub(super) fn is_empty(&self) -> bool {
        self.pages.matches.true_count() == 0
    }

    /// The wanted rows of up to `count` pages: those with the best values if `best` says which
    /// values are, and otherwise the first ones.
    pub(super) fn read(
        &mut self,
        best: Option<Best>,
        count: usize,
        columns: &[usize],
        schema: &SchemaRef,
    ) -> DfResult<RecordBatch> {
        let is_divided = |pages: &Pages| !pages.has(columns) && count < pages.numbers.len();
        if is_divided(&self.pages) {
            self.pages.check_again(&mut self.stripe, columns)?;
            if let Some(best) = best {
                self.pages.columns(&mut self.stripe, &[best.column])?;
                // Only the values of rows that match count. If many do, most values are theirs.
                if self.pages.is_met_by_few() {
                    self.pages.check_all()?;
                }
            }
            // Every page needs the whole dictionary, so it is read once for all of them.
            let has_dictionary = |column: &usize| self.stripe.has_dictionary(*column);
            let shared: Vec<_> = columns.iter().copied().filter(has_dictionary).collect();
            self.pages.columns(&mut self.stripe, &shared)?;
            self.stripe.reader.cache_distinct_rows(true);
        }
        let mut pages = self.pages.clone();
        let mut chosen = vec![true; pages.matches.len()].into();
        // If all columns have been read now, nothing is saved by leaving pages for later.
        if is_divided(&pages) {
            chosen = pages.choose(&self.stripe, best, count)?;
            pages.set_matches(and(&pages.matches, &chosen)?);
        }
        let matches = and_not(&self.pages.matches, &chosen)?;
        self.pages.set_matches(matches);
        pages.read(&mut self.stripe, columns, schema)
    }
}

impl fmt::Display for Condition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.expression.fmt(f)
    }
}
