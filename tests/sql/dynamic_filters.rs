//! Operators tell the scan while the query runs which rows they do not need any more. That must
//! save work, and must never change an answer.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arbtest::arbitrary::{Result, Unstructured};
use arbtest::arbtest;
use datafusion::arrow::array::{
    ArrayRef, DictionaryArray, Float64Array, Int64Array, ListArray, StringArray,
    TimestampMillisecondArray,
};
use datafusion::arrow::datatypes::{Int64Type, UInt32Type};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::datasource::MemTable;
use datafusion::error::Result as DfResult;
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, col, lit};
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase,
};
use datafusion::physical_plan::{ExecutionPlan, SortOrderPushdownResult, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use protium::arrow::{from_arrow_array, schema_from_arrow};
use protium::{CoderRegistry, ProtiumReader, ProtiumWriter};
use protium_datafusion::{ProtiumExec, ProtiumTableProvider, session_context};
use tempfile::TempDir;

use super::table::below;

/// Write a file with a stripe for each of `stripes`.
fn write(path: &Path, page_rows: usize, stripes: &[RecordBatch]) {
    write_with_groups(path, page_rows, stripes, vec![]);
}

fn write_with_groups(
    path: &Path,
    page_rows: usize,
    stripes: &[RecordBatch],
    groups: Vec<Vec<String>>,
) {
    let schema = schema_from_arrow(&stripes[0].schema()).unwrap();
    let schema = schema.with_column_groups(groups);
    let file = File::create(path).unwrap();
    let mut writer = ProtiumWriter::new(file, schema.clone(), &CoderRegistry::default())
        .unwrap()
        .with_page_rows(page_rows);
    for stripe in stripes {
        for (spec, array) in schema.columns.iter().zip(stripe.columns()) {
            let column = from_arrow_array(array, &spec.logical_type).unwrap();
            writer.write_column(&spec.name, column).unwrap();
        }
        writer.finish_stripe().unwrap();
    }
    writer.finish().unwrap();
}

/// A table with the column `y`.
fn one_column(values: impl IntoIterator<Item = Option<i64>>) -> RecordBatch {
    let values: Int64Array = values.into_iter().collect();
    RecordBatch::try_from_iter_with_nullable([("y", Arc::new(values) as ArrayRef, true)]).unwrap()
}

fn context(partitions: usize, files: &[(&str, &Path)]) -> SessionContext {
    // With larger batches, the rows that meet a condition are collected first.
    let config = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_batch_size(1);
    let context = session_context(config);
    register(&context, files);
    context
}

fn register(context: &SessionContext, files: &[(&str, &Path)]) {
    for (name, path) in files {
        let table = ProtiumTableProvider::try_new(path).unwrap();
        context.register_table(*name, Arc::new(table)).unwrap();
    }
}

fn texts(batches: &[RecordBatch]) -> Vec<String> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let values = batch.columns().iter();
            let values = values.map(|column| match column.is_null(row) {
                true => "null".into(),
                false => array_value_to_string(column, row).unwrap(),
            });
            rows.push(values.collect::<Vec<_>>().join("|"));
        }
    }
    rows
}

async fn rows(context: &SessionContext, query: &str) -> DfResult<Vec<String>> {
    Ok(texts(&context.sql(query).await?.collect().await?))
}

/// The scans of a plan.
fn scans(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn ExecutionPlan>> {
    if plan.is::<ProtiumExec>() {
        return vec![Arc::clone(plan)];
    }
    plan.children().into_iter().flat_map(scans).collect()
}

/// A query after it was executed: its rows, and how many stripes and pages were left out.
struct Executed {
    rows: Vec<String>,
    /// How many rows the scans returned.
    rows_read: usize,
    stripes_skipped: usize,
    pages_skipped: usize,
    /// The plan as text, with the filters at the end of the query.
    plan: String,
    scans: Vec<Arc<dyn ExecutionPlan>>,
}

async fn execute(context: &SessionContext, query: &str) -> Executed {
    let plan = context.sql(query).await.unwrap();
    let plan = plan.create_physical_plan().await.unwrap();
    let batches = collect(Arc::clone(&plan), context.task_ctx()).await;
    let scans = scans(&plan);
    let metrics = scans.iter().filter_map(|scan| scan.metrics());
    let metrics: Vec<_> = metrics.collect();
    let count = |name| {
        let counts = metrics.iter().filter_map(|m| m.sum_by_name(name));
        counts.map(|count| count.as_usize()).sum()
    };
    Executed {
        rows: texts(&batches.unwrap()),
        rows_read: metrics.iter().filter_map(|m| m.output_rows()).sum(),
        stripes_skipped: count("stripes_skipped"),
        pages_skipped: count("pages_skipped"),
        plan: displayable(plan.as_ref()).indent(false).to_string(),
        scans,
    }
}

fn one_thread() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

/// Ten stripes with ten pages of ten rows. `id` numbers the rows, and most of the other columns
/// have the same order.
fn write_ordered(path: &Path) {
    let stripe = |stripe: i64| {
        let ids = 100 * stripe..100 * (stripe + 1);
        let text = |id: i64| format!("text {id:04}");
        let texts: StringArray = ids.clone().map(|id| Some(text(id))).collect();
        let long = ids.clone().map(|id| Some(text(id) + &"-".repeat(300)));
        let dictionary: DictionaryArray<UInt32Type> =
            texts.iter().map(|t| t.map(|t| &t[..8])).collect();
        // The order is not that of the numbers, and some have no order at all.
        let float = |id: i64| match id % 100 {
            7 => f64::NAN,
            8 => f64::NEG_INFINITY,
            _ => -(id as f64),
        };
        let columns: [(&str, ArrayRef); 7] = [
            ("id", Arc::new(Int64Array::from_iter(ids.clone()))),
            ("t", Arc::new(texts)),
            ("long", Arc::new(long.collect::<StringArray>())),
            ("d", Arc::new(dictionary)),
            (
                "time",
                Arc::new(TimestampMillisecondArray::from_iter_values(ids.clone())),
            ),
            (
                "f",
                Arc::new(Float64Array::from_iter(ids.clone().map(float))),
            ),
            (
                "n",
                Arc::new(Int64Array::from_iter(
                    ids.map(|id| (id >= 200 && id % 2 == 0).then_some(id)),
                )),
            ),
        ];
        RecordBatch::try_from_iter_with_nullable(columns.map(|(n, c)| (n, c, n == "n"))).unwrap()
    };
    write(path, 10, &(0..10).map(stripe).collect::<Vec<_>>());
}

/// Only the best page of the best stripe is read where all others are worse.
#[test]
fn an_order_with_a_limit_reads_the_best_pages_only() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    write_ordered(&path);
    let runtime = one_thread();
    let ids = |ids: &mut dyn Iterator<Item = i64>| ids.map(|id| id.to_string()).collect();
    for partitions in [1, 3, 20] {
        let context = context(partitions, &[("t", &path)]);
        // The numbers are how many of the 10 stripes and of the 100 pages may be read.
        type Ids = Vec<String>;
        let queries: [(&str, Ids, usize, usize); 13] = [
            ("id DESC", ids(&mut (990..1000).rev()), 1, 1),
            ("id", ids(&mut (0..10)), 1, 1),
            ("id DESC, t", ids(&mut (990..1000).rev()), 1, 1),
            ("t DESC", ids(&mut (990..1000).rev()), 1, 1),
            ("t", ids(&mut (0..10)), 1, 1),
            ("time DESC", ids(&mut (990..1000).rev()), 1, 1),
            // Values like `text 099`, which ten rows have.
            ("d DESC, id", ids(&mut (990..1000)), 1, 1),
            ("d, id", ids(&mut (0..10)), 1, 1),
            // Only the rows of the first page show which others are not needed.
            ("id + 1", ids(&mut (0..10)), 10, 1),
            // The statistics have no texts that are so long, but the pages are compared.
            ("long", ids(&mut (0..10)), 10, 10),
            // Nulls come first or last.
            (
                "n DESC NULLS LAST",
                ids(&mut (980..1000).rev().step_by(2).map(|id| id - 1)),
                1,
                2,
            ),
            ("n NULLS FIRST, id", ids(&mut (0..10)), 10, 10),
            // The largest number is NaN.
            (
                "f DESC, id",
                ids(&mut (0..10).map(|i| 100 * i + 7)),
                10,
                100,
            ),
        ];
        for (order, expected, stripes, pages) in queries {
            let query = format!("SELECT id, long FROM t ORDER BY {order} LIMIT 10");
            let found = runtime.block_on(execute(&context, &query));
            let ids = found.rows.iter().map(|row| row.split('|').next().unwrap());
            assert!(ids.eq(&expected), "{query}: {:?}", found.rows);
            let stripes_read = 10 - found.stripes_skipped;
            assert!(stripes_read <= stripes, "{query}: {stripes_read} stripes");
            let pages_read = 10 * stripes_read - found.pages_skipped;
            assert!(pages_read <= pages, "{query}: {pages_read} pages");
        }
    }
}

/// The pages of a stripe are read in several steps, the best ones first.
#[test]
fn an_order_with_a_limit_finds_all_rows() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    // Every number up to 299, in no order.
    let numbers: Vec<i64> = (0..300).map(|row| row * 37 % 300).collect();
    let stripe = |numbers: &[i64]| {
        let column = |factor| {
            let values = numbers.iter().map(|number| number * factor);
            Arc::new(Int64Array::from_iter(values)) as ArrayRef
        };
        RecordBatch::try_from_iter([("a", column(1)), ("b", column(2))]).unwrap()
    };
    write(
        &path,
        7,
        &numbers.chunks(100).map(stripe).collect::<Vec<_>>(),
    );
    let runtime = one_thread();
    for partitions in [1, 3] {
        let context = context(partitions, &[("t", &path)]);
        for limit in [1, 2, 5, 10, 20, 50, 100, 200, 299, 400] {
            for (order, first, step) in [("a", 0, 1), ("a DESC", 299, -1)] {
                let query = format!("SELECT a, b FROM t ORDER BY {order} LIMIT {limit}");
                let row = |i| first + step * i;
                let expected = (0..limit.min(300)).map(|i| format!("{}|{}", row(i), 2 * row(i)));
                let found = runtime.block_on(rows(&context, &query)).unwrap();
                assert!(found.iter().cloned().eq(expected), "{query}: {found:?}");
            }
        }
    }
}

/// Of columns that repeat together, a file has only the distinct rows. The steps need different
/// ones of them.
#[test]
fn an_order_with_a_limit_finds_all_rows_of_column_groups() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    let numbers: Vec<i64> = (0..2_000).map(|row| row * 37 % 2_000).collect();
    let text = |number: i64| format!("text {}", number * number % 101);
    let stripe = |numbers: &[i64]| {
        let texts = |end: &str| {
            let texts = numbers.iter().map(|&number| Some(text(number) + end));
            Arc::new(texts.collect::<StringArray>()) as ArrayRef
        };
        let numbers = Arc::new(Int64Array::from(numbers.to_vec())) as ArrayRef;
        let columns = [("a", numbers), ("b", texts("")), ("c", texts("!"))];
        RecordBatch::try_from_iter(columns).unwrap()
    };
    let stripes: Vec<_> = numbers.chunks(1_000).map(stripe).collect();
    write_with_groups(&path, 20, &stripes, vec![vec!["b".into(), "c".into()]]);
    let reader = ProtiumReader::new(File::open(&path).unwrap(), &CoderRegistry::default());
    assert_eq!(reader.unwrap().stripe_column_groups(1).len(), 1);
    let context = context(1, &[("t", &path)]);
    for limit in [1, 5, 20, 500] {
        for condition in ["true", "b <> 'text 0'"] {
            let query = format!("SELECT a, b, c FROM t WHERE {condition} ORDER BY a LIMIT {limit}");
            let found = one_thread().block_on(rows(&context, &query)).unwrap();
            let wanted = (0..2_000).filter(|a| condition == "true" || a % 101 != 0);
            let expected = wanted.map(|a| format!("{a}|{0}|{0}!", text(a))).take(limit);
            assert!(found.iter().cloned().eq(expected), "{query}: {found:?}");
        }
    }
}

/// `UNION ALL` converts the column of one of the files, because only the other one has nulls.
#[test]
fn an_order_of_two_files_reads_the_best_pages_only() {
    let folder = TempDir::new().unwrap();
    let [path, few] = ["t.protium", "few.protium"].map(|name| folder.path().join(name));
    write_ordered(&path);
    write(&few, 10, &[one_column([Some(345), None, Some(2_000)])]);
    let context = context(1, &[("t", &path), ("few", &few)]);
    for tables in [
        "SELECT id FROM t UNION ALL SELECT y FROM few",
        "SELECT id::int AS id FROM t UNION ALL SELECT y FROM few",
    ] {
        let query = format!("SELECT * FROM ({tables}) ORDER BY id DESC NULLS LAST LIMIT 3");
        let found = one_thread().block_on(execute(&context, &query));
        assert_eq!(found.rows, ["2000", "999", "998"], "{query}");
        // One page shows which ones are the best.
        assert!(found.stripes_skipped >= 8, "{query}\n{}", found.plan);
    }
}

/// Checking a condition in the scan only takes time if the pages are needed anyway.
#[test]
fn conditions_that_many_rows_meet_are_not_checked_twice() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    let column = || Arc::new(Int64Array::from_iter(0..1_000)) as ArrayRef;
    // Every number, in no order.
    let mixed = Arc::new(Int64Array::from_iter((0..1_000).map(|id| id * 377 % 1_000)));
    let rows = [("id", column()), ("n", column()), ("mixed", mixed as _)];
    write(&path, 200, &[RecordBatch::try_from_iter(rows).unwrap()]);
    let context = context(1, &[("t", &path)]);
    for (condition, matches, rows_read) in [
        ("id % 5 = 3", 200, 1_000),
        ("id % 5 <> 3", 800, 1_000),
        ("id % 5 <> 3 AND id % 50 = 7", 20, 20),
        // Half of the rows meet each of them, but hardly any both.
        ("mixed BETWEEN 500 AND 501", 2, 2),
        ("mixed > 499 AND id < 1000 AND mixed + 1 < 503", 2, 2),
        // The first one fails for some rows, and counts as if all rows meet it.
        (
            "(1000 / (id - 5) < 0 AND id > 5 OR id <> 5) AND id = 7",
            1,
            1,
        ),
        // Only some pages have few such rows.
        ("(id < 400 OR id % 100 = 99)", 406, 406),
    ] {
        let query = format!("SELECT count(n) FROM t WHERE {condition}");
        let found = one_thread().block_on(execute(&context, &query));
        assert_eq!(found.rows, [matches.to_string()], "{query}");
        assert_eq!(found.rows_read, rows_read, "{query}");
    }
}

#[test]
fn aggregates_find_the_smallest_and_the_largest_values() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    write_ordered(&path);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (values, expected) in [
        ("max(id), min(id)", "993|3"),
        // Only the second value is a column.
        ("max(id + 1), min(id)", "994|3"),
        ("max(length(t)), max(id)", "9|993"),
        // The first stripes have nothing but nulls.
        ("min(id), max(n + 1), max(n)", "3|null|null"),
        ("min(t), min(n + 1), count(n)", "text 0003|null|0"),
        ("max(d), min(time)", "text 099|1970-01-01T00:00:00.003"),
    ] {
        let query = format!("SELECT {values} FROM t WHERE id % 10 = 3");
        for partitions in [1, 2, 10] {
            let context = context(partitions, &[("t", &path)]);
            let found = runtime.block_on(rows(&context, &query)).unwrap();
            assert_eq!(found, [expected], "{query}, {partitions} partitions");
        }
    }
}

/// `max` takes a null in a list for the largest value.
#[test]
fn aggregates_of_lists_find_the_largest_value() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    let stripe = |list: Vec<Option<i64>>| {
        let lists = ListArray::from_iter_primitive::<Int64Type, _, _>([Some(list)]);
        let one = Int64Array::from(vec![1]);
        let columns = [
            ("l", Arc::new(lists) as ArrayRef),
            ("z", Arc::new(one) as _),
        ];
        RecordBatch::try_from_iter_with_nullable(columns.map(|(n, c)| (n, c, true))).unwrap()
    };
    let lists = (0..9).map(|i| vec![Some(i)]).chain([vec![None]]);
    write(&path, 10, &lists.map(stripe).collect::<Vec<_>>());
    let context = context(1, &[("t", &path)]);
    let query = "SELECT max(l) FILTER (WHERE z = 1), min(l) FILTER (WHERE z = 1) FROM t";
    let found = one_thread().block_on(rows(&context, query)).unwrap();
    assert_eq!(found, ["[]|[0]"]);
}

/// An aggregate says which value is the best so far.
#[test]
fn aggregates_read_few_stripes() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    write_ordered(&path);
    let runtime = one_thread();
    for (query, expected, stripes, pages) in [
        ("SELECT min(id) FROM t WHERE id % 10 = 3", "3", 1, 10),
        ("SELECT max(t) FROM t WHERE id % 10 = 3", "text 0993", 4, 40),
    ] {
        for partitions in [2, 3] {
            let context = context(partitions, &[("t", &path)]);
            let found = runtime.block_on(execute(&context, query));
            assert_eq!(found.rows, [expected], "{query}");
            let stripes_read = 10 - found.stripes_skipped;
            let pages_read = 10 * stripes_read - found.pages_skipped;
            let is_enough = stripes_read <= stripes && pages_read <= pages;
            assert!(
                is_enough,
                "{query}: {pages_read} pages of {stripes_read} stripes"
            );
        }
    }
}

/// If a scan takes the filters of joins, a query with several joins can wait for ever:
/// <https://github.com/apache/datafusion/issues/28034>.
#[test]
fn scans_take_no_filters_of_joins() {
    let folder = TempDir::new().unwrap();
    let [path, few] = ["t.protium", "few.protium"].map(|name| folder.path().join(name));
    write_ordered(&path);
    write(&few, 10, &[one_column([Some(345), Some(347), None])]);
    let files: [(&str, &Path); 2] = [("t", &path), ("few", &few)];
    let join = "SELECT id FROM t JOIN few ON id = y";
    let order = "SELECT id FROM t JOIN few ON id = y ORDER BY id LIMIT 9";
    let config = SessionConfig::new().with_target_partitions(4);
    let ours = session_context(config.clone());
    // Here nothing tells which filter is that of the order.
    let others = SessionContext::new_with_config(config);
    register(&ours, &files);
    register(&others, &files);
    for (context, query, has_filter) in [
        (&ours, join, false),
        (&ours, order, true),
        (&others, join, false),
        (&others, order, false),
    ] {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let mut found = runtime.block_on(execute(context, query));
        found.rows.sort();
        assert_eq!(found.rows, ["345", "347"], "{query}");
        let scan = found
            .scans
            .iter()
            .find(|scan| scan.schema().column_with_name("id").is_some());
        let scan = displayable(scan.unwrap().as_ref()).one_line().to_string();
        assert_eq!(
            scan.contains("DynamicFilter"),
            has_filter,
            "{query}: {scan}"
        );
    }
}

/// DataFusion mixes up the columns in the filter of such an order: here, it would compare `x`
/// instead of `a`.
#[test]
fn a_key_of_an_order_can_be_a_part_of_another_one() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    let column = |value: fn(i64) -> i64| Arc::new(Int64Array::from_iter((0..100).map(value)));
    let columns = [
        ("x", column(|row| -row) as ArrayRef),
        ("y", column(|row| -row)),
        ("a", column(|row| row)),
        ("b", column(|row| row % 3)),
    ];
    write(&path, 10, &[RecordBatch::try_from_iter(columns).unwrap()]);
    let context = context(1, &[("t", &path)]);
    for (order, expected) in [
        ("a + b % 2 DESC, b", ["99|0", "97|1", "98|2"]),
        ("a DESC, a + b", ["99|0", "98|2", "97|1"]),
        ("abs(a - 50), a", ["50|2", "49|1", "51|0"]),
    ] {
        let query = format!("SELECT a, b FROM t ORDER BY {order} LIMIT 3");
        let found = one_thread().block_on(rows(&context, &query)).unwrap();
        assert_eq!(found, expected, "{query}");
    }
}

/// The smallest and the largest number of a stripe do not say whether it has a zero, which is
/// the only number that becomes `false`.
#[test]
fn an_order_can_convert_a_column() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    write(
        &path,
        10,
        &[[5, 6, 7], [-5, 0, 5]].map(|y| one_column(y.map(Some))),
    );
    let context = context(1, &[("t", &path)]);
    for (query, expected) in [
        ("SELECT y FROM t ORDER BY y::boolean LIMIT 1", "0"),
        ("SELECT y FROM t ORDER BY y::text LIMIT 1", "-5"),
        ("SELECT y FROM t ORDER BY -y LIMIT 1", "7"),
    ] {
        let found = one_thread().block_on(rows(&context, query)).unwrap();
        assert_eq!(found, [expected], "{query}");
    }
}

#[test]
fn a_plan_shows_the_order_of_the_stripes_and_the_filter() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    write_ordered(&path);
    let context = context(1, &[("t", &path)]);
    let query = "SELECT id FROM t ORDER BY id DESC NULLS LAST LIMIT 2";
    let plan = one_thread().block_on(execute(&context, query)).plan;
    let end = ", stripe order=id DESC, filter=DynamicFilter [ id@0 > 998 ]\n";
    assert!(plan.ends_with(end), "{plan}");
}

/// What the scan was told in one run says nothing about the next one.
/// The pages here have ten rows. A sort that keeps more of them cannot say after a page which
/// ones it does not need, so the others are not made to wait for it.
#[test]
fn only_small_limits_change_the_order_of_the_stripes() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("ordered.protium");
    write_ordered(&path);
    let context = context(4, &[("t", &path)]);
    let is_ordered = |query: &str| {
        let executed = one_thread().block_on(execute(&context, query));
        let first = executed.rows[0].clone();
        (first, executed.plan.contains("stripe order=id DESC"))
    };
    let best = |limit| format!("SELECT id FROM t ORDER BY id DESC LIMIT {limit}");
    assert_eq!(is_ordered(&best(10)), ("999".into(), true));
    assert_eq!(is_ordered(&best(11)), ("999".into(), false));
    // The sort next to the scan counts.
    let query = format!("SELECT id FROM ({}) ORDER BY id LIMIT 11", best(10));
    assert_eq!(is_ordered(&query), ("990".into(), true));
}

#[test]
fn a_plan_can_be_executed_again() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    write_ordered(&path);
    let context = context(4, &[("t", &path)]);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (query, expected) in [
        (
            "SELECT id FROM t ORDER BY id DESC LIMIT 2",
            &["999", "998"][..],
        ),
        ("SELECT max(id) FROM t WHERE id % 10 = 3", &["993"]),
    ] {
        let plan = runtime.block_on(async {
            let plan = context.sql(query).await?;
            plan.create_physical_plan().await
        });
        let mut plan = plan.unwrap();
        for _ in 0..3 {
            let found = runtime.block_on(collect(Arc::clone(&plan), context.task_ctx()));
            assert_eq!(texts(&found.unwrap()), expected, "{query}");
            plan = reset_plan_states(plan).unwrap();
            let scan = displayable(scans(&plan)[0].as_ref()).one_line().to_string();
            assert!(!scan.contains("DynamicFilter"), "{scan}");
        }
    }
}

/// The rows of a limit are taken before they are sorted.
#[test]
fn an_order_of_the_rows_of_a_limit_does_not_change_them() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    write_ordered(&path);
    let context = context(1, &[("t", &path)]);
    for (limited, expected) in [
        ("SELECT id FROM t LIMIT 30", ["29", "28"]),
        ("SELECT id FROM t WHERE id > 150 LIMIT 30", ["180", "179"]),
        ("SELECT id FROM t ORDER BY id LIMIT 30", ["29", "28"]),
    ] {
        let query = format!("SELECT id FROM ({limited}) ORDER BY id DESC LIMIT 2");
        let found = one_thread().block_on(rows(&context, &query));
        assert_eq!(found.unwrap(), expected, "{query}");
    }

    // DataFusion 56 does not even ask such a scan.
    for (query, has_limit) in [
        ("SELECT id FROM t LIMIT 30", true),
        ("SELECT id FROM t", false),
    ] {
        let scan = &one_thread().block_on(execute(&context, query)).scans[0];
        let id = col("id", &scan.schema()).unwrap();
        let order = [PhysicalSortExpr::new_default(Arc::clone(&id)).desc()];
        let answer = scan.try_pushdown_sort(&order).unwrap();
        let is_refused = matches!(answer, SortOrderPushdownResult::Unsupported);
        assert_eq!(is_refused, has_limit, "{query}");
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![id], lit(true)));
        let result = ChildPushdownResult {
            parent_filters: vec![ChildFilterPushdownResult {
                filter,
                child_results: Vec::new(),
            }],
            self_filters: Vec::new(),
        };
        let phase = FilterPushdownPhase::Post;
        let config = context.copied_config();
        let answer = scan.handle_child_pushdown_result(phase, result, config.options());
        let is_refused = answer.unwrap().updated_node.is_none();
        assert_eq!(is_refused, has_limit, "{query}");
    }
}

/// Such a value is another one every time. A scan that compared it, too, would prefer some rows.
#[test]
fn an_order_by_random_numbers_leaves_out_nothing() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    write_ordered(&path);
    let context = context(1, &[("t", &path)]);
    let runtime = one_thread();
    for query in [
        "SELECT id FROM t ORDER BY random() LIMIT 1",
        "SELECT id, random() AS r FROM t ORDER BY r LIMIT 1",
        "SELECT max(id + random()) FROM t",
    ] {
        let found = runtime.block_on(execute(&context, query));
        assert_eq!(found.rows.len(), 1, "{query}");
        assert_eq!((found.stripes_skipped, found.pages_skipped), (0, 0));
    }
}

/// A part of a recursive query is executed many times. What it found the last time says
/// nothing about the next time.
#[test]
fn recursive_queries_find_all_rows() {
    let folder = TempDir::new().unwrap();
    let path = folder.path().join("t.protium");
    write_ordered(&path);
    let query = "WITH RECURSIVE r AS (
            SELECT 0 AS step, CAST(0 AS BIGINT) AS largest, CAST(0 AS BIGINT) AS last
            UNION ALL
            SELECT step + 1, m, i FROM r
            CROSS JOIN (SELECT max(id) AS m FROM t WHERE id % 7 = 0)
            CROSS JOIN (SELECT id AS i FROM t WHERE id % 7 = 1 ORDER BY id DESC LIMIT 1)
            WHERE step < 4
        ) SELECT step, largest, last FROM r ORDER BY step";
    for partitions in [1, 4] {
        let context = context(partitions, &[("t", &path)]);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let found = runtime.block_on(rows(&context, query)).unwrap();
        let expected = ["0|0|0", "1|994|995", "2|994|995", "3|994|995", "4|994|995"];
        assert_eq!(found, expected, "{partitions} partitions");
    }
}

/// Up to 300 rows in some stripes. Many values are equal, and some are null.
fn random_stripes(u: &mut Unstructured) -> Result<Vec<RecordBatch>> {
    let most_rows = [3, 60][below(u, 2)];
    let null_percent = [0, 10, 60][below(u, 3)];
    let numbers = [3, 12, 100][below(u, 3)];
    // Then the statistics rule out many stripes.
    let is_sorted = below(u, 2) == 0;
    let mut start = 0;
    let mut stripes = Vec::new();
    for stripe in 0..1 + below(u, 5) {
        let rows = 1 + below(u, most_rows);
        let number = |u: &mut Unstructured| {
            let number = below(u, numbers) as i64;
            let first = if is_sorted { 10 * stripe as i64 } else { 0 };
            (below(u, 100) >= null_percent).then_some(first + number)
        };
        let mut column = || (0..rows).map(|_| number(u)).collect::<Vec<_>>();
        let (k, t, d, f, time) = (column(), column(), column(), column(), column());
        // The order of the hours is not that of the days.
        let time = time
            .into_iter()
            .map(|v| Some(v? * 10 * 3_600_000))
            .collect::<Vec<_>>();
        let text = |v: Option<i64>| v.map(|v| format!("{v:03}"));
        let float = |v: i64| match v {
            5 => f64::NAN,
            6 => f64::NEG_INFINITY,
            // Not both zeros: they are equal for a limit, but not for a sort.
            7 => -0.0,
            v => v as f64 - 9.5,
        };
        let d: Vec<_> = d.into_iter().map(text).collect();
        let d: DictionaryArray<UInt32Type> = d.iter().map(Option::as_deref).collect();
        let columns: [(&str, ArrayRef, bool); 6] = [
            ("k", Arc::new(Int64Array::from(k)), true),
            (
                "t",
                Arc::new(StringArray::from_iter(t.into_iter().map(text))),
                true,
            ),
            ("d", Arc::new(d), true),
            (
                "f",
                Arc::new(Float64Array::from_iter(f.into_iter().map(|v| v.map(float)))),
                true,
            ),
            (
                "time",
                Arc::new(TimestampMillisecondArray::from(time)),
                true,
            ),
            (
                "row",
                Arc::new(Int64Array::from_iter(start..start + rows as i64)),
                false,
            ),
        ];
        start += rows as i64;
        stripes.push(RecordBatch::try_from_iter_with_nullable(columns).unwrap());
    }
    Ok(stripes)
}

const COLUMNS: [&str; 5] = ["k", "t", "d", "time", "f"];

fn pick<'a>(u: &mut Unstructured, options: &[&'a str]) -> &'a str {
    options[below(u, options.len())]
}

/// A query on the tables `l` and `r`. Its answer is always the same, also with its limit.
fn random_query(u: &mut Unstructured, with_large_results: bool) -> String {
    let (key, other) = (pick(u, &COLUMNS), pick(u, &COLUMNS));
    let equal = pick(u, &["=", "=", "IS NOT DISTINCT FROM"]);
    let mut on = format!("l.{key} {equal} r.{key}");
    match below(u, 6) {
        0 => on += &format!(" AND l.{other} {equal} r.{other}"),
        1 => on += " AND l.row < r.row",
        _ => {}
    }
    let join = pick(u, &["", "LEFT ", "RIGHT ", "FULL "]);
    let query = below(u, 8);
    let condition = |u: &mut Unstructured, table: &str| match below(u, 6) {
        0 => format!("{table}.row % {} = 0", 1 + below(u, 40)),
        1 => format!("{table}.k {} {}", pick(u, &["<", ">", "="]), below(u, 50)),
        2 => format!(
            "{table}.{} IS {}NULL",
            pick(u, &COLUMNS),
            pick(u, &["", "NOT "])
        ),
        _ => "true".into(),
    };
    let (left, right) = (condition(u, "l"), condition(u, "r"));
    let is = pick(u, &["", "NOT "]);
    let group = pick(u, &COLUMNS);
    let left_rows = "l.k, l.t, l.d, l.f, l.time, l.row AS a, l.row AS b";
    let right_rows = "r.k, r.t, r.d, r.f, r.time, r.row AS a, r.row AS b";
    let (query, columns) = match query {
        0 | 1 => {
            let sides: Vec<_> = COLUMNS.iter().map(|c| [pick(u, &["l", "r"]), c]).collect();
            let columns: Vec<_> = sides.iter().map(|side| side.join(".")).collect();
            let columns = columns.join(", ");
            let tables = format!(
                "(SELECT * FROM l WHERE {left}) l {join}JOIN (SELECT * FROM r WHERE {right}) r"
            );
            let query = format!("SELECT {columns}, l.row AS a, r.row AS b FROM {tables} ON {on}");
            (query, &COLUMNS[..])
        }
        2 => {
            let (side, rows) = [("LEFT", left_rows), ("RIGHT", right_rows)][below(u, 2)];
            let join = pick(u, &["SEMI", "ANTI"]);
            (
                format!("SELECT {rows} FROM l {side} {join} JOIN r ON {on}"),
                &COLUMNS[..],
            )
        }
        3 => (
            format!(
                "SELECT {left_rows} FROM l
                WHERE {left} AND l.{key} {is}IN (SELECT r.{key} FROM r WHERE {right})"
            ),
            &COLUMNS[..],
        ),
        4 => (
            format!(
                "SELECT {left_rows} FROM l
                WHERE {left} AND {is}EXISTS (SELECT 1 FROM r WHERE {on} AND {right})"
            ),
            &COLUMNS[..],
        ),
        5 => {
            let set = pick(
                u,
                &["INTERSECT", "EXCEPT", "INTERSECT ALL", "UNION", "UNION ALL"],
            );
            let query = format!(
                "SELECT l.{group} AS k, 0 AS a, 0 AS b FROM l WHERE {left}
                {set} SELECT r.{group}, 0, 0 FROM r WHERE {right}"
            );
            (query, &COLUMNS[..1])
        }
        6 => (
            format!(
                "SELECT l.{group} AS k, count(*) AS a, 0 AS b FROM l WHERE {left} GROUP BY l.{group}"
            ),
            &COLUMNS[..1],
        ),
        _ => {
            let limited = format!("(SELECT * FROM l ORDER BY row LIMIT {})", below(u, 100));
            let table = pick(u, &["l", "l", &limited]).to_string();
            let query = format!("SELECT {left_rows} FROM {table} AS l WHERE {left}");
            (query, &COLUMNS[..])
        }
    };
    let order = |u: &mut Unstructured| {
        let mut value = pick(u, columns).to_string();
        if below(u, 4) == 0 {
            let computed = [
                "-k",
                "k % 5",
                "k::text",
                "length(t)",
                "abs(f)",
                "time::time",
            ];
            value = pick(u, &computed[..if columns.len() == 1 { 3 } else { 6 }]).into();
        }
        let direction = pick(u, &["", " DESC"]);
        let nulls = pick(u, &["", " NULLS FIRST", " NULLS LAST"]);
        (value, format!("{direction}{nulls}"))
    };
    let ((first, direction), (second, direction_2)) = (order(u), order(u));
    let column = pick(u, columns);
    let limit = 1 + below(u, 30);
    let table = format!("({query})");
    // Where the numbers of the rows are not unique, there is only `k`.
    let last = "a, b, k";
    match below(u, 7) {
        0 => format!("SELECT count(*), max({column}), min({column}) FROM {table}"),
        1 => format!("SELECT max({first}), min({column}) FROM {table}"),
        2 | 3 => format!("SELECT {first} FROM {table} ORDER BY 1{direction} LIMIT {limit}"),
        4 => format!(
            "SELECT * FROM {table}
            ORDER BY {first}{direction}, {second}{direction_2}, {last} LIMIT {limit}"
        ),
        5 if with_large_results => {
            format!("SELECT * FROM {table} ORDER BY {first}{direction}, {last}")
        }
        _ => format!("SELECT * FROM {table} ORDER BY {first}{direction}, {last} LIMIT {limit}"),
    }
}

async fn compare(u: &mut Unstructured<'_>, folder: &Path) -> Result<()> {
    let batch_size = [1, 50, 8_192][below(u, 3)];
    let mut config = SessionConfig::new()
        .with_target_partitions(1 + below(u, 12))
        .with_batch_size(batch_size);
    let options = config.options_mut();
    // Whether joins divide the rows of both tables.
    if below(u, 2) == 0 {
        options.optimizer.hash_join_single_partition_threshold = 0;
        options.optimizer.hash_join_single_partition_threshold_rows = 0;
    }
    let files = session_context(config.clone());
    let config = config.set_bool("datafusion.optimizer.enable_dynamic_filter_pushdown", false);
    let memory = session_context(config);
    for name in ["l", "r"] {
        let path = folder.join(name);
        let stripes = random_stripes(u)?;
        write(&path, [1, 7, 16_384][below(u, 3)], &stripes);
        let table = ProtiumTableProvider::try_new(&path).unwrap();
        files.register_table(name, Arc::new(table)).unwrap();
        let table = MemTable::try_new(stripes[0].schema(), vec![stripes]).unwrap();
        memory.register_table(name, Arc::new(table)).unwrap();
    }
    for _ in 0..8 {
        let query = random_query(u, batch_size > 1);
        // DataFusion does not support every query, and finds no plan for some that it does.
        let Ok(expected) = rows(&memory, &query).await else {
            continue;
        };
        let found = files.sql(&query).await.unwrap();
        let Ok(plan) = found.create_physical_plan().await else {
            continue;
        };
        let found = collect(Arc::clone(&plan), files.task_ctx()).await;
        let plan = displayable(plan.as_ref()).indent(false);
        assert_eq!(texts(&found.unwrap()), expected, "{query}\n{plan}");
    }
    Ok(())
}

#[test]
fn joins_and_orders_have_the_same_answers_as_in_memory() {
    let folder = TempDir::new().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let test = arbtest(|u| runtime.block_on(compare(u, folder.path())));
    if std::env::var_os("ARBTEST_BUDGET_MS").is_none() {
        test.budget_ms(3_000);
    }
}
