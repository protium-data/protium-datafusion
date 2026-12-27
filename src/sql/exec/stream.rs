//! The rows of a partition of a scan, stripe by stripe.
//!
//! Operators such as `ORDER BY` with a limit find out while the query runs which rows they do
//! not need, see [`dynamic`](crate::sql::dynamic). The sooner they know, the less is read. So the
//! stripes and pages with the best rows are read first, a few pages at a time, and partitions
//! that have nothing to go by wait until others have read a page.

use std::collections::VecDeque;
use std::fs::File;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker, ready};

use ::datafusion::error::{DataFusionError, Result as DfResult};
use ::datafusion::execution::RecordBatchStream;
use ::datafusion::physical_plan::metrics::{Count, MetricBuilder};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use futures_core::Stream;

use super::ProtiumExec;
use crate::core::file::ProtiumReader;
use crate::sql::dynamic::Watch;
use crate::sql::filter::WantedRows;

/// The batches of a partition: one for every stripe, or a few if a filter changes while the
/// query runs.
///
/// A batch is read when it is asked for, on the thread that asks, like the other operators of
/// DataFusion compute theirs.
pub(super) struct Stripes {
    scan: ProtiumExec,
    /// The stripes that have not been opened.
    left: VecDeque<usize>,
    open: Option<OpenStripe>,
    filter: Watch,
    /// Whether to let other tasks go on first.
    yields: bool,
    /// How many rows the limit still allows.
    missing: usize,
    output_rows: Count,
    stripes_skipped: Count,
    pages_skipped: Count,
}

struct OpenStripe {
    number: usize,
    rows: WantedRows<File>,
}

impl Stripes {
    /// Read `stripes` in a partition of `scan`.
    pub(super) fn new(scan: ProtiumExec, partition: usize, stripes: &[usize]) -> Self {
        let count = |name| MetricBuilder::new(&scan.metrics).counter(name, partition);
        Self {
            left: stripes.iter().copied().collect(),
            open: None,
            filter: Watch::new(scan.dynamic_filter.clone()),
            yields: false,
            missing: scan.limit.unwrap_or(usize::MAX),
            output_rows: MetricBuilder::new(&scan.metrics).output_rows(partition),
            stripes_skipped: count("stripes_skipped"),
            pages_skipped: count("pages_skipped"),
            scan,
        }
    }

    /// The next rows, or `None` at the end.
    fn poll_rows(&mut self, context: &Context<'_>) -> Poll<DfResult<Option<RecordBatch>>> {
        while self.missing > 0 {
            if std::mem::take(&mut self.yields) {
                context.waker().wake_by_ref();
                return Poll::Pending;
            }
            self.update_filter()?;
            let head_start = Arc::clone(&self.scan.head_start);
            let mut reader = None;
            if self.filter.needed.is_waiting && self.scan.can_learn_from_a_page() {
                reader = head_start.join(context);
                if reader.is_none() {
                    return Poll::Pending;
                }
            }
            let Some(mut open) = self.next_stripe()? else {
                break;
            };
            let pages = self.pages_at_once(&open);
            let (best, scan) = (self.filter.needed.best, &self.scan);
            let batch = open.rows.read(best, pages, &scan.columns, &scan.schema)?;
            // This thread is the first to go on with some of those that have waited.
            self.yields = reader.is_some() && head_start.end();
            if open.rows.is_empty() {
                self.pages_skipped.add(open.rows.unread_pages());
            } else {
                self.open = Some(open);
            }
            if batch.num_rows() > 0 {
                self.missing -= batch.num_rows();
                self.output_rows.add(batch.num_rows());
                return Poll::Ready(Ok(Some(batch)));
            }
        }
        Poll::Ready(Ok(None))
    }

    /// See what the filter says now. If that shows which rows are the best, the stripes with
    /// them come next.
    fn update_filter(&mut self) -> DfResult<()> {
        let before = self.filter.needed.best;
        self.filter.update()?;
        let best = self.filter.needed.best;
        if let Some(best) = best.filter(|_| best != before) {
            let left = self.left.make_contiguous();
            best.sort_stripes(left, &self.scan.table, &self.scan.pruning_stats);
        }
        Ok(())
    }

    /// The stripe that is open, or else the next one that can have rows which are still
    /// needed.
    fn next_stripe(&mut self) -> DfResult<Option<OpenStripe>> {
        let needed = &self.filter.needed;
        if let Some(open) = self.open.take() {
            if needed.can_match(open.number) {
                return Ok(Some(open));
            }
            if open.rows.is_untouched() {
                self.stripes_skipped.add(1);
            } else {
                self.pages_skipped.add(open.rows.unread_pages());
            }
        }
        while let Some(stripe) = self.left.pop_front() {
            if needed.can_match(stripe) {
                return self.open(stripe).map(Some);
            }
            self.stripes_skipped.add(1);
        }
        Ok(None)
    }

    fn open(&self, stripe: usize) -> DfResult<OpenStripe> {
        let scan = &self.scan;
        let file = File::open(&scan.path)?;
        let reader = ProtiumReader::from_metadata(file, scan.metadata.clone())
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let rows = scan.metadata.stripe_rows(stripe) as usize;
        let rows = rows.min(self.missing);
        if let Some(filter) = &scan.dynamic_filter {
            filter.add_opened();
        }
        let filter = Watch::new(scan.dynamic_filter.clone());
        let mut rows = WantedRows::new(reader, stripe, rows, &scan.table, filter);
        rows.check(&scan.conditions, &scan.columns)?;
        Ok(OpenStripe {
            number: stripe,
            rows,
        })
    }

    /// How many pages of a stripe to read before the filter is asked again: only a few while
    /// their rows can make it so strict that the others are not needed.
    fn pages_at_once(&self, open: &OpenStripe) -> usize {
        let needed = &self.filter.needed;
        let is_first = self.output_rows.value() == 0;
        if needed.is_waiting && is_first && self.scan.can_learn_from_a_page() {
            return 1;
        }
        // An operator that needs more rows than those of a page needs many.
        if needed.is_waiting || needed.best.is_none() {
            return usize::MAX;
        }
        // Not always a single one, because every read takes some time of its own.
        open.rows.pages_read().max(1)
    }
}

impl Stream for Stripes {
    type Item = DfResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let batch = ready!(self.poll_rows(context));
        // A query can read several files.
        let batch = batch.map_err(|e| {
            let file = format!("reading '{}'", self.scan.path.display());
            e.context(file)
        });
        Poll::Ready(batch.transpose())
    }
}

impl RecordBatchStream for Stripes {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.scan.schema)
    }
}

/// How many partitions read their first rows at the same time. More of them hardly make a
/// dynamic filter stricter.
const FIRST_READERS: usize = 8;

/// Lets a few partitions read their first rows while the others wait. What the dynamic filter
/// says then often saves them nearly all of their work.
///
/// They wait only while rows are being read, not for a partition that nobody asks for more.
#[derive(Debug)]
pub(super) struct HeadStart(Mutex<Option<Readers>>);

#[derive(Debug, Default)]
struct Readers {
    count: usize,
    /// The partitions to wake when one of the readers is done.
    waiting: Vec<Waker>,
}

/// A partition that reads while others can be waiting. They go on when this is dropped.
struct Reader<'a>(&'a HeadStart);

impl Default for HeadStart {
    fn default() -> Self {
        Self(Mutex::new(Some(Readers::default())))
    }
}

impl HeadStart {
    /// `None` if the caller has to wait. Then it is woken when it can go on.
    fn join(&self, context: &Context<'_>) -> Option<Reader<'_>> {
        let mut readers = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(readers) = &mut *readers {
            if readers.count == FIRST_READERS {
                readers.waiting.push(context.waker().clone());
                return None;
            }
            readers.count += 1;
        }
        Some(Reader(self))
    }

    /// Let all others go on. Returns whether some have waited.
    fn end(&self) -> bool {
        let mut readers = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let waiting = readers.take().map(|readers| readers.waiting);
        let waiting = waiting.unwrap_or_default();
        let have_waited = !waiting.is_empty();
        waiting.into_iter().for_each(Waker::wake);
        have_waited
    }
}

impl Drop for Reader<'_> {
    fn drop(&mut self) {
        self.0.end();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    use super::*;

    #[derive(Default)]
    struct CountWakes(AtomicUsize);

    impl Wake for CountWakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn partitions_wait_until_the_first_of_the_readers_is_done() {
        let wakes = Arc::new(CountWakes::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let context = Context::from_waker(&waker);
        let head_start = HeadStart::default();

        let mut readers: Vec<_> = (0..FIRST_READERS)
            .map(|_| head_start.join(&context).unwrap())
            .collect();
        assert!(head_start.join(&context).is_none());
        assert!(head_start.join(&context).is_none());
        assert_eq!(wakes.0.load(Ordering::Relaxed), 0);

        // Also if it has failed: then it is dropped, too.
        readers.pop();
        assert_eq!(wakes.0.load(Ordering::Relaxed), 2);
        for _ in 0..2 * FIRST_READERS {
            readers.push(head_start.join(&context).unwrap());
        }
        assert!(!head_start.end());
    }
}
