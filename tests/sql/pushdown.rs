//! Stripe-level predicate pushdown tests for Protium + DataFusion.
//!
//! Two categories of tests:
//!
//! **A. Correctness** — verifies that pruning does not drop matching rows.
//!    Each test creates a multi-stripe `.protium` file with a controlled value
//!    distribution, runs a SQL query with a WHERE clause, and asserts the
//!    exact result set.
//!
//! **B. Pruning effectiveness** — verifies that stripes are actually skipped.
//!    We inspect `ProtiumExec::stripes` after `scan()` to confirm that the
//!    expected stripes are left out, rather than relying purely on result
//!    correctness.

use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, Int32Array, Int64Array, StringArray};
use datafusion::catalog::TableProvider;
use datafusion::common::stats::Precision;
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::physical_expr::create_physical_expr;
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionContext, col, lit};
use protium::{
    CoderRegistry, CoderSpec, ColumnData, ColumnSpec, DataType, DateUnit, LogicalColumn,
    LogicalType, ProtiumWriter, Schema, TimeUnit,
};
use protium_datafusion::{ProtiumExec, ProtiumTableProvider};
use tempfile::NamedTempFile;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

macro_rules! tokio_run {
    ($body:expr) => {{
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("tokio runtime")
            .block_on($body)
    }};
}

fn int64_pipeline() -> Vec<CoderSpec> {
    vec![
        CoderSpec::new("delta"),
        CoderSpec::new("leb128"),
        CoderSpec::new("zstd"),
    ]
}

fn int32_pipeline() -> Vec<CoderSpec> {
    vec![
        CoderSpec::new("delta"),
        CoderSpec::new("leb128"),
        CoderSpec::new("zstd"),
    ]
}

fn utf8_pipeline() -> Vec<Vec<CoderSpec>> {
    vec![
        vec![
            CoderSpec::new("delta"),
            CoderSpec::new("leb128"),
            CoderSpec::new("zstd"),
        ],
        vec![CoderSpec::new("zstd")],
    ]
}

/// Write a `.protium` file with multiple stripes, one per `stripe_values` entry.
/// Each stripe holds a single I64 column named `"val"`.
fn write_i64_stripes(path: &Path, stripe_values: &[Vec<i64>]) {
    let schema = Schema::new(vec![ColumnSpec::new(
        "val",
        LogicalType::Primitive {
            data_type: DataType::I64,
        },
        vec![int64_pipeline()],
    )]);
    let registry = CoderRegistry::default();
    let file = std::fs::File::create(path).expect("create file");
    let mut w = ProtiumWriter::new(file, schema, &registry).expect("writer");
    for values in stripe_values {
        w.write_column(
            "val",
            LogicalColumn::Primitive(ColumnData::I64(values.clone())),
        )
        .expect("write_column");
        w.finish_stripe().expect("finish_stripe");
    }
    w.finish().expect("finish");
}

/// Write a `.protium` file with multiple stripes, one per `stripe_values` entry.
/// Each stripe holds a single I32 column named `"val"`.
fn write_i32_stripes(path: &Path, stripe_values: &[Vec<i32>]) {
    let schema = Schema::new(vec![ColumnSpec::new(
        "val",
        LogicalType::Primitive {
            data_type: DataType::I32,
        },
        vec![int32_pipeline()],
    )]);
    let registry = CoderRegistry::default();
    let file = std::fs::File::create(path).expect("create file");
    let mut w = ProtiumWriter::new(file, schema, &registry).expect("writer");
    for values in stripe_values {
        w.write_column(
            "val",
            LogicalColumn::Primitive(ColumnData::I32(values.clone())),
        )
        .expect("write_column");
        w.finish_stripe().expect("finish_stripe");
    }
    w.finish().expect("finish");
}

/// Collect all `i64` values from column 0 across all batches, in order.
fn collect_i64(batches: &[arrow::record_batch::RecordBatch]) -> Vec<i64> {
    let mut out = Vec::new();
    for b in batches {
        if b.num_rows() == 0 {
            continue;
        }
        let arr = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array");
        for i in 0..arr.len() {
            out.push(arr.value(i));
        }
    }
    out
}

/// Collect all `i32` values from column 0 across all batches, in order.
fn collect_i32(batches: &[arrow::record_batch::RecordBatch]) -> Vec<i32> {
    let mut out = Vec::new();
    for b in batches {
        if b.num_rows() == 0 {
            continue;
        }
        let arr = b
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Int32Array");
        for i in 0..arr.len() {
            out.push(arr.value(i));
        }
    }
    out
}

/// Collect all `String` values from column 0 across all batches.
fn collect_str(batches: &[arrow::record_batch::RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for b in batches {
        if b.num_rows() == 0 {
            continue;
        }
        let arr = b
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        for i in 0..arr.len() {
            out.push(arr.value(i).to_string());
        }
    }
    out
}

/// Total row count across all batches.
fn total_rows(batches: &[arrow::record_batch::RecordBatch]) -> usize {
    batches.iter().map(|b| b.num_rows()).sum()
}

/// Run a SQL query on `path` and collect all result batches.
async fn run_sql(path: &Path, query: &str) -> Vec<arrow::record_batch::RecordBatch> {
    let provider = ProtiumTableProvider::try_new(path).expect("ProtiumTableProvider::try_new");
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider))
        .expect("register_table");
    let df = ctx.sql(query).await.expect("sql parse/plan");
    df.collect().await.expect("collect")
}

/// The stripes that a scan with this filter reads.
async fn stripes_read(path: &Path, filter: Expr) -> Vec<usize> {
    let provider = ProtiumTableProvider::try_new(path).expect("try_new");
    let ctx = SessionContext::new();

    // Use the session's state to call scan() directly with the filter.
    let state = ctx.state();
    let plan = TableProvider::scan(&provider, &state, None, &[filter], None)
        .await
        .expect("scan");

    // Downcast to ProtiumExec.
    let exec = plan.downcast_ref::<ProtiumExec>().expect("ProtiumExec");
    exec.stripes().to_vec()
}

// ---------------------------------------------------------------------------
// A. Correctness tests
// ---------------------------------------------------------------------------

/// Test A1: WHERE val > 1000 returns only rows from the high-value stripe.
///
/// Stripe 0: 0..100, stripe 1: 500..600, stripe 2: 5000..6000.
/// The predicate should keep only stripe 2.
#[test]
fn correctness_a1_greater_than() {
    let tmp = NamedTempFile::new().unwrap();
    let stripe0: Vec<i64> = (0..100).collect();
    let stripe1: Vec<i64> = (500..600).collect();
    let stripe2: Vec<i64> = (5000..6000).collect();
    write_i64_stripes(tmp.path(), &[stripe0, stripe1, stripe2]);

    let batches = tokio_run!(run_sql(tmp.path(), "SELECT val FROM t WHERE val > 1000"));
    let mut vals = collect_i64(&batches);
    vals.sort_unstable();
    assert_eq!(
        vals.len(),
        1000,
        "should return exactly stripe 2's 1000 rows"
    );
    assert_eq!(vals[0], 5000);
    assert_eq!(vals[999], 5999);
}

/// Test A2: WHERE val BETWEEN 50 AND 70 returns only matching rows from stripe 0.
#[test]
fn correctness_a2_between() {
    let tmp = NamedTempFile::new().unwrap();
    let stripe0: Vec<i64> = (0..100).collect();
    let stripe1: Vec<i64> = (500..600).collect();
    let stripe2: Vec<i64> = (5000..6000).collect();
    write_i64_stripes(tmp.path(), &[stripe0, stripe1, stripe2]);

    let batches = tokio_run!(run_sql(
        tmp.path(),
        "SELECT val FROM t WHERE val BETWEEN 50 AND 70"
    ));
    let mut vals = collect_i64(&batches);
    vals.sort_unstable();
    // 50..=70 inclusive = 21 values
    assert_eq!(vals.len(), 21);
    assert_eq!(vals[0], 50);
    assert_eq!(vals[20], 70);
}

/// Test A3: WHERE str_col = 'banana' with stripes whose lexicographic min/max
/// exclude 'banana' for two of three stripes.
#[test]
fn correctness_a3_string_equality() {
    let tmp = NamedTempFile::new().unwrap();
    // Stripe 0: words starting with 'a' (lexicographically below 'banana')
    // Stripe 1: words that include 'banana' (lex range spans 'banana')
    // Stripe 2: words starting with 'c' (lexicographically above 'banana')
    let schema = Schema::new(vec![ColumnSpec::new(
        "val",
        LogicalType::Utf8,
        utf8_pipeline(),
    )]);
    let registry = CoderRegistry::default();
    let file = std::fs::File::create(tmp.path()).expect("create file");
    let mut w = ProtiumWriter::new(file, schema, &registry).expect("writer");

    // Stripe 0: apple, avocado — max is 'avocado' < 'banana'
    w.write_column("val", LogicalColumn::utf8(["apple", "avocado"]).unwrap())
        .expect("write stripe 0");
    w.finish_stripe().expect("finish stripe 0");

    // Stripe 1: banana, blueberry — spans 'banana'
    w.write_column("val", LogicalColumn::utf8(["banana", "blueberry"]).unwrap())
        .expect("write stripe 1");
    w.finish_stripe().expect("finish stripe 1");

    // Stripe 2: cherry, coconut — min is 'cherry' > 'banana'
    w.write_column("val", LogicalColumn::utf8(["cherry", "coconut"]).unwrap())
        .expect("write stripe 2");
    w.finish().expect("finish");

    let batches = tokio_run!(run_sql(
        tmp.path(),
        "SELECT val FROM t WHERE val = 'banana'"
    ));
    let vals = collect_str(&batches);
    assert_eq!(vals, vec!["banana"]);
}

/// Test A4: WHERE val IS NULL returns 0 rows for a non-nullable column.
#[test]
fn correctness_a4_is_null_non_nullable() {
    let tmp = NamedTempFile::new().unwrap();
    let stripe0: Vec<i64> = (0..100).collect();
    write_i64_stripes(tmp.path(), &[stripe0]);

    let batches = tokio_run!(run_sql(tmp.path(), "SELECT val FROM t WHERE val IS NULL"));
    assert_eq!(total_rows(&batches), 0);
}

/// Test A5: Compound predicate WHERE val > 5 AND val < 10 works correctly.
#[test]
fn correctness_a5_compound_predicate() {
    let tmp = NamedTempFile::new().unwrap();
    let stripe0: Vec<i32> = (0..20).collect();
    let stripe1: Vec<i32> = (100..120).collect();
    write_i32_stripes(tmp.path(), &[stripe0, stripe1]);

    let batches = tokio_run!(run_sql(
        tmp.path(),
        "SELECT val FROM t WHERE val > 5 AND val < 10"
    ));
    let mut vals = collect_i32(&batches);
    vals.sort_unstable();
    // 6, 7, 8, 9 from stripe 0 only (stripe 1's range 100..120 is entirely above 10)
    assert_eq!(vals, vec![6, 7, 8, 9]);
}

/// Test A6: Predicate that excludes ALL stripes returns 0 rows.
#[test]
fn correctness_a6_all_stripes_excluded() {
    let tmp = NamedTempFile::new().unwrap();
    let stripe0: Vec<i64> = (0..100).collect();
    let stripe1: Vec<i64> = (500..600).collect();
    write_i64_stripes(tmp.path(), &[stripe0, stripe1]);

    let batches = tokio_run!(run_sql(
        tmp.path(),
        "SELECT val FROM t WHERE val > 999999999"
    ));
    assert_eq!(total_rows(&batches), 0, "all stripes should be pruned");
}

// ---------------------------------------------------------------------------
// B. Pruning effectiveness tests
// ---------------------------------------------------------------------------

/// Test B1: Verify stripe 0 and 1 are pruned when only stripe 2 matches.
#[test]
fn pruning_b1_one_stripe_left() {
    let tmp = NamedTempFile::new().unwrap();
    let stripe0: Vec<i64> = (0..100).collect();
    let stripe1: Vec<i64> = (500..600).collect();
    let stripe2: Vec<i64> = (5000..6000).collect();
    write_i64_stripes(tmp.path(), &[stripe0, stripe1, stripe2]);

    // WHERE val > 1000 → only stripe 2 can match (stripe 0 max=99, stripe 1 max=599)
    let filter = col("val").gt(lit(1000i64));
    let keep = tokio_run!(stripes_read(tmp.path(), filter));

    assert_eq!(keep, vec![2], "only stripe 2 should survive pruning");
}

/// Test B2: No pruning when filter can't rule out any stripe.
#[test]
fn pruning_b2_no_stripes_pruned() {
    let tmp = NamedTempFile::new().unwrap();
    let stripe0: Vec<i64> = (0..100).collect();
    let stripe1: Vec<i64> = (500..600).collect();
    write_i64_stripes(tmp.path(), &[stripe0, stripe1]);

    // WHERE val > 0 → both stripes potentially match (stripe 0 max=99, stripe 1 max=599)
    // Stripe 0 has values 1..99 > 0, so it can't be pruned.
    let filter = col("val").gt(lit(0i64));
    let keep = tokio_run!(stripes_read(tmp.path(), filter));
    // Both stripes should be kept.
    assert_eq!(keep.len(), 2, "both stripes should survive");
    assert!(keep.contains(&0));
    assert!(keep.contains(&1));
}

/// Test B3: All stripes pruned when predicate is impossible.
#[test]
fn pruning_b3_all_pruned() {
    let tmp = NamedTempFile::new().unwrap();
    let stripe0: Vec<i64> = (0..100).collect();
    let stripe1: Vec<i64> = (500..600).collect();
    write_i64_stripes(tmp.path(), &[stripe0, stripe1]);

    // WHERE val > 1000000 — neither stripe has values that high
    let filter = col("val").gt(lit(1_000_000i64));
    let keep = tokio_run!(stripes_read(tmp.path(), filter));
    // Should be empty (all pruned).
    assert!(keep.is_empty(), "all stripes should be pruned: {keep:?}");
}

/// Test B4: Direct PruningStatistics API — verify min/max arrays are correct.
///
/// This tests `ProtiumPruningStatistics` in isolation from DataFusion's planner.
#[test]
fn pruning_b4_statistics_api() {
    use datafusion::common::Column;
    use datafusion::physical_optimizer::pruning::PruningStatistics;

    let tmp = NamedTempFile::new().unwrap();
    let stripe0: Vec<i64> = (0..100).collect(); // min=0,  max=99
    let stripe1: Vec<i64> = (500..600).collect(); // min=500, max=599
    let stripe2: Vec<i64> = (5000..6000).collect(); // min=5000, max=5999
    write_i64_stripes(tmp.path(), &[stripe0, stripe1, stripe2]);

    let provider = ProtiumTableProvider::try_new(tmp.path()).expect("try_new");

    // Access the pruning_stats field via the public accessor.
    let stats = provider.pruning_stats();
    let col = Column::from_name("val");

    // min_values should be an Int64Array with [0, 500, 5000]
    let min_arr = stats.min_values(&col).expect("min_values should be Some");
    assert_eq!(min_arr.len(), 3);
    let min_arr = min_arr
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64Array");
    assert_eq!(min_arr.value(0), 0);
    assert_eq!(min_arr.value(1), 500);
    assert_eq!(min_arr.value(2), 5000);

    // max_values should be [99, 599, 5999]
    let max_arr = stats.max_values(&col).expect("max_values should be Some");
    let max_arr = max_arr
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64Array");
    assert_eq!(max_arr.value(0), 99);
    assert_eq!(max_arr.value(1), 599);
    assert_eq!(max_arr.value(2), 5999);
}

/// Test B5: PruningPredicate evaluated against ProtiumPruningStatistics directly.
///
/// Creates a `PruningPredicate` for `val > 1000` and runs it against the stats.
/// This verifies the full pipeline without a DataFusion query context.
#[test]
fn pruning_b5_predicate_eval() {
    let tmp = NamedTempFile::new().unwrap();
    let stripe0: Vec<i64> = (0..100).collect(); // max=99  < 1000 → prune
    let stripe1: Vec<i64> = (500..600).collect(); // max=599 < 1000 → prune
    let stripe2: Vec<i64> = (5000..6000).collect(); // min=5000 > 1000 → keep
    write_i64_stripes(tmp.path(), &[stripe0, stripe1, stripe2]);

    let provider = ProtiumTableProvider::try_new(tmp.path()).expect("try_new");
    let arrow_schema = provider.arrow_schema();
    let stats = provider.pruning_stats();

    // Build the DFSchema and physical expr for `val > 1000`.
    let df_schema = DFSchema::try_from(arrow_schema.as_ref().clone()).expect("DFSchema");
    let filter = col("val").gt(lit(1000i64));
    let exec_props = datafusion::execution::context::ExecutionProps::new();
    let context = PhysicalPlanningContext::default();
    let phys_expr = create_physical_expr(&filter, &df_schema, &exec_props, &context);

    let builder = PruningPredicateBuilder::new().with_file_schema(Arc::clone(arrow_schema));
    let pp = builder
        .try_build(phys_expr.expect("phys_expr"))
        .expect("PP");
    let keep = pp.prune(stats).expect("prune");

    assert_eq!(keep, vec![false, false, true]);
}

// ---------------------------------------------------------------------------
// C. Files without stats fall back gracefully
// ---------------------------------------------------------------------------

/// Test C1: A `.protium` file written with `with_stats_disabled()` still returns
/// correct query results (no crashes; pruning conservatively keeps all stripes).
#[test]
fn fallback_c1_stats_disabled() {
    let tmp = NamedTempFile::new().unwrap();
    let schema = Schema::new(vec![ColumnSpec::new(
        "val",
        LogicalType::Primitive {
            data_type: DataType::I64,
        },
        vec![int64_pipeline()],
    )]);
    let registry = CoderRegistry::default();
    let file = std::fs::File::create(tmp.path()).expect("create");
    let mut w = ProtiumWriter::new(file, schema, &registry)
        .expect("writer")
        .with_stats_disabled();

    for start in [0i64, 500, 5000] {
        w.write_column(
            "val",
            LogicalColumn::Primitive(ColumnData::I64((start..start + 100).collect())),
        )
        .expect("write");
        w.finish_stripe().expect("finish_stripe");
    }
    w.finish().expect("finish");

    // Should return the right rows — no crash, just conservative (no pruning).
    let batches = tokio_run!(run_sql(tmp.path(), "SELECT val FROM t WHERE val > 1000"));
    let mut vals = collect_i64(&batches);
    vals.sort_unstable();
    assert_eq!(vals.len(), 100);
    assert_eq!(vals[0], 5000);
    assert_eq!(vals[99], 5099);
}

// ---------------------------------------------------------------------------
// D. Catalog mode — same correctness as standard mode
// ---------------------------------------------------------------------------

/// Test D1: Catalog-mode file produces correct query results with pruning.
#[test]
fn catalog_d1_correctness() {
    use protium::catalog::Catalog;

    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path()).expect("open catalog");

    let tmp = NamedTempFile::new().unwrap();
    let schema = Schema::new(vec![ColumnSpec::new(
        "val",
        LogicalType::Primitive {
            data_type: DataType::I64,
        },
        vec![int64_pipeline()],
    )]);
    let registry = CoderRegistry::default();
    let file = std::fs::File::create(tmp.path()).expect("create");

    let mut w = catalog
        .open_writer(file, schema, &registry)
        .expect("open_writer");
    // Two stripes: one below threshold, one above.
    w.write_column(
        "val",
        LogicalColumn::Primitive(ColumnData::I64((0i64..100).collect())),
    )
    .expect("write stripe 0");
    w.finish_stripe().expect("finish_stripe 0");
    w.write_column(
        "val",
        LogicalColumn::Primitive(ColumnData::I64((5000i64..6000).collect())),
    )
    .expect("write stripe 1");
    w.finish().expect("finish");

    // ProtiumTableProvider::try_new_with_catalog reads catalog-mode files using the
    // catalog as the resolver for the schema hash.
    let resolver = catalog.resolver();
    let provider = ProtiumTableProvider::try_new_with_catalog(tmp.path(), move |h| resolver(h))
        .expect("try_new_with_catalog");

    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider))
        .expect("register");
    let batches = tokio_run!(async move {
        let df = ctx
            .sql("SELECT val FROM t WHERE val > 1000")
            .await
            .expect("sql");
        df.collect().await.expect("collect")
    });

    let mut vals = collect_i64(&batches);
    vals.sort_unstable();
    assert_eq!(vals.len(), 1000);
    assert_eq!(vals[0], 5000);
}

/// The provider parses the footer once; partitions must reuse it. Parsing it
/// again for every stripe makes a scan quadratic in the stripe count. Damaging
/// the footer on disk after registration makes any re-read fail its CRC.
#[test]
fn scan_does_not_reread_footer() {
    let tmp = NamedTempFile::new().unwrap();
    write_i64_stripes(tmp.path(), &[vec![1, 2, 3], vec![4, 5, 6], vec![7, 8, 9]]);
    let provider = ProtiumTableProvider::try_new(tmp.path()).unwrap();

    // The 21-byte trailer follows the footer, so this lands inside the footer.
    let mut bytes = std::fs::read(tmp.path()).unwrap();
    let in_footer = bytes.len() - 22;
    bytes[in_footer] ^= 0xff;
    std::fs::write(tmp.path(), &bytes).unwrap();
    assert!(ProtiumTableProvider::try_new(tmp.path()).is_err());

    let batches = tokio_run!(async {
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(provider)).unwrap();
        let df = ctx.sql("SELECT * FROM t WHERE val >= 2").await.unwrap();
        df.collect().await.unwrap()
    });
    let mut values = collect_i64(&batches);
    values.sort_unstable();
    assert_eq!(values, (2..=9).collect::<Vec<i64>>());
}

// ---------------------------------------------------------------------------
// Dictionaries
// ---------------------------------------------------------------------------

/// Three stripes of dictionary columns: `x` holds floats, `s` strings. Values grow
/// from stripe to stripe.
fn write_dictionary_stripes(path: &Path) {
    let dictionary = |inner| LogicalType::Dictionary {
        inner: Box::new(inner),
    };
    let float = LogicalType::Primitive {
        data_type: DataType::F64,
    };
    let schema = Schema::new(vec![
        ColumnSpec::new(
            "x",
            dictionary(float),
            vec![vec![CoderSpec::new("pcodec")], int32_pipeline()],
        ),
        ColumnSpec::new(
            "s",
            dictionary(LogicalType::Utf8),
            [utf8_pipeline(), vec![int32_pipeline()]].concat(),
        ),
    ]);
    let registry = CoderRegistry::default();
    let file = std::fs::File::create(path).expect("create file");
    let mut w = ProtiumWriter::new(file, schema, &registry).expect("writer");
    for stripe in 0..3 {
        let rows = (0..100).map(|row| stripe * 10 + row % 4);
        let x = rows.clone().map(|v| f64::from(v) - 10.5).collect();
        let s = rows.map(|v| format!("v{v:02}"));
        let x = LogicalColumn::dict_encode_primitive(ColumnData::F64(x)).expect("dictionary");
        w.write_column("x", x).expect("write_column");
        w.write_column("s", LogicalColumn::dict_encode_utf8(s).unwrap())
            .expect("write_column");
        w.finish_stripe().expect("finish_stripe");
    }
    w.finish().expect("finish");
}

#[test]
fn range_filters_skip_stripes_of_dictionary_columns() {
    let tmp = NamedTempFile::new().expect("tempfile");
    write_dictionary_stripes(tmp.path());
    let keep = |filter| tokio_run!(stripes_read(tmp.path(), filter));
    assert_eq!(keep(col("x").gt(lit(5.0))), vec![2]);
    assert_eq!(keep(col("x").lt(lit(-8.0))), vec![0]);
    assert_eq!(keep(col("s").gt(lit("v10"))), vec![1, 2]);
}

/// `starts_with` becomes a pattern with a backslash.
#[test]
fn patterns_with_escaped_wildcards_find_all_rows() {
    let tmp = NamedTempFile::new().unwrap();
    let schema = Schema::new(vec![ColumnSpec::new(
        "val",
        LogicalType::Utf8,
        utf8_pipeline(),
    )]);
    let file = std::fs::File::create(tmp.path()).unwrap();
    let mut w = ProtiumWriter::new(file, schema, &CoderRegistry::default()).unwrap();
    for texts in [["100%", "100% sure"], ["my_name", "my_names"]] {
        w.write_column("val", LogicalColumn::utf8(texts).unwrap())
            .unwrap();
        w.finish_stripe().unwrap();
    }
    w.finish().unwrap();

    let found = |filter: &str| {
        let query = format!("SELECT val FROM t WHERE {filter} ORDER BY val");
        collect_str(&tokio_run!(run_sql(tmp.path(), &query)))
    };
    assert_eq!(found(r"val LIKE '100\%'"), ["100%"]);
    assert_eq!(found(r"val LIKE 'my\_name%'"), ["my_name", "my_names"]);
    assert_eq!(found("starts_with(val, '100%')"), ["100%", "100% sure"]);
    assert_eq!(found(r"val NOT LIKE 'my\_%'"), ["100%", "100% sure"]);

    // Other patterns skip stripes.
    let keep = |filter| tokio_run!(stripes_read(tmp.path(), filter));
    assert_eq!(keep(col("val").like(lit("my%"))), [1]);
}

#[test]
fn filters_on_booleans_skip_stripes() {
    let tmp = NamedTempFile::new().expect("tempfile");
    let schema = Schema::new(vec![
        ColumnSpec::bool("a", vec![CoderSpec::new("pcodec")]),
        ColumnSpec::nullable(
            "b",
            LogicalType::Bool,
            vec![vec![CoderSpec::new("pcodec")]; 2],
        ),
    ]);
    let registry = CoderRegistry::default();
    let file = std::fs::File::create(tmp.path()).expect("create file");
    let mut w = ProtiumWriter::new(file, schema, &registry).expect("writer");
    // Only false, only true, and both.
    for values in [vec![false; 9], vec![true; 9], vec![true, false, true]] {
        let nullable = LogicalColumn::Nullable {
            present: [vec![false], vec![true; values.len() - 1]].concat(),
            value: Box::new(LogicalColumn::Bool(values[1..].to_vec())),
        };
        w.write_column("a", LogicalColumn::Bool(values))
            .expect("write_column");
        w.write_column("b", nullable).expect("write_column");
        w.finish_stripe().expect("finish_stripe");
    }
    w.finish().expect("finish");

    let keep = |filter| tokio_run!(stripes_read(tmp.path(), filter));
    for name in ["a", "b"] {
        assert_eq!(keep(col(name)), vec![1, 2]);
        assert_eq!(keep(!col(name)), vec![0, 2]);
        assert_eq!(keep(col(name).eq(lit(true))), vec![1, 2]);
        assert_eq!(keep(col(name).not_eq(lit(true))), vec![0, 2]);
    }
}

#[test]
fn filters_on_dates_skip_stripes() {
    let tmp = NamedTempFile::new().expect("tempfile");
    let zone = Some("UTC".to_string());
    let column = |name: &str, logical_type: LogicalType| {
        let encodings = protium::schema::encodings::default_encodings(&logical_type);
        ColumnSpec::new(name, logical_type, encodings)
    };
    let schema = Schema::new(vec![
        column(
            "day",
            LogicalType::Date {
                unit: DateUnit::Days,
            },
        ),
        column(
            "ms",
            LogicalType::Date {
                unit: DateUnit::Millis,
            },
        ),
        column(
            "ts",
            LogicalType::Datetime {
                unit: TimeUnit::Micros,
                timezone: zone.clone(),
            },
        ),
    ]);
    let registry = CoderRegistry::default();
    let file = std::fs::File::create(tmp.path()).expect("create file");
    let mut w = ProtiumWriter::new(file, schema, &registry).expect("writer");
    // 0..=9, 10..=19 and 20..=29.
    for first in [0, 10, 20] {
        let values: Vec<i64> = (first..first + 10).collect();
        let days = values.iter().map(|&v| v as i32).collect();
        for (name, data) in [
            ("day", LogicalColumn::Date32 { values: days }),
            (
                "ms",
                LogicalColumn::Date64 {
                    values: values.clone(),
                },
            ),
            ("ts", LogicalColumn::Datetime { values }),
        ] {
            w.write_column(name, data).expect("write_column");
        }
        w.finish_stripe().expect("finish_stripe");
    }
    w.finish().expect("finish");

    let provider = ProtiumTableProvider::try_new(tmp.path()).expect("try_new");
    let stats = provider.statistics().expect("statistics").column_statistics;
    let keep = |filter| tokio_run!(stripes_read(tmp.path(), filter));
    let micros = |v| ScalarValue::TimestampMicrosecond(Some(v), zone.as_deref().map(Arc::from));
    let scalars: [(&str, &dyn Fn(i64) -> ScalarValue); 3] = [
        ("day", &|v| ScalarValue::Date32(Some(v as i32))),
        ("ms", &|v| ScalarValue::Date64(Some(v))),
        ("ts", &micros),
    ];
    for ((name, scalar), stats) in scalars.into_iter().zip(stats) {
        let value = |v| lit(scalar(v));
        assert_eq!(keep(col(name).gt(value(15))), vec![1, 2], "{name}");
        assert_eq!(keep(col(name).lt(value(10))), vec![0], "{name}");
        assert_eq!(keep(col(name).eq(value(25))), vec![2], "{name}");
        assert_eq!(stats.min_value, Precision::Exact(scalar(0)), "{name}");
        assert_eq!(stats.max_value, Precision::Exact(scalar(29)), "{name}");
    }
}

/// DataFusion's math functions do not accept dictionaries of numbers.
#[test]
fn math_works_on_dictionary_floats() {
    let tmp = NamedTempFile::new().expect("tempfile");
    write_dictionary_stripes(tmp.path());
    // x is -10.5 ..= -7.5, -0.5 ..= 2.5 and 9.5 ..= 12.5, each value 25 times.
    let query = "SELECT max(abs(x)), median(x), min(-x), arrow_typeof(x) FROM t GROUP BY 4";
    let batches = tokio_run!(run_sql(tmp.path(), query));
    let table = arrow::util::pretty::pretty_format_batches(&batches)
        .expect("format")
        .to_string();
    let cells: Vec<&str> = table
        .lines()
        .nth(3)
        .expect("row")
        .split('|')
        .map(str::trim)
        .collect();
    assert_eq!(cells[1..5], ["12.5", "1.0", "-12.5", "Float64"]);
}

/// How many rows and stripes a query with this condition reads. The file has a table `t`.
fn rows_and_stripes(path: &Path, condition: &str) -> (usize, usize) {
    fn stripes(plan: &dyn ExecutionPlan) -> usize {
        match plan.downcast_ref::<ProtiumExec>() {
            Some(scan) => scan.stripes().len(),
            None => plan.children().iter().map(|p| stripes(p.as_ref())).sum(),
        }
    }
    let context = SessionContext::new();
    let table = ProtiumTableProvider::try_new(path).unwrap();
    context.register_table("t", Arc::new(table)).unwrap();
    tokio_run!(async {
        let query = format!("SELECT * FROM t WHERE {condition}");
        let query = context.sql(&query).await.unwrap();
        let plan = query.create_physical_plan().await.unwrap();
        let batches = collect(Arc::clone(&plan), context.task_ctx()).await;
        (total_rows(&batches.unwrap()), stripes(plan.as_ref()))
    })
}

fn with_defaults(name: &str, logical_type: LogicalType) -> ColumnSpec {
    let encodings = protium::schema::encodings::default_encodings(&logical_type);
    ColumnSpec::new(name, logical_type, encodings)
}

const I64: LogicalType = LogicalType::Primitive {
    data_type: DataType::I64,
};

/// The guide of the program has a table of the conditions that can skip stripes.
#[test]
fn conditions_of_the_guide_skip_stripes() {
    let tmp = NamedTempFile::new().unwrap();
    let nullable_text = LogicalType::Nullable {
        inner: Box::new(LogicalType::Utf8),
    };
    let schema = Schema::new(vec![
        with_defaults("cell", I64),
        with_defaults("name", nullable_text),
        with_defaults("ts", LogicalType::Utf8),
        with_defaults(
            "at",
            LogicalType::Datetime {
                unit: TimeUnit::Seconds,
                timezone: Some("UTC".into()),
            },
        ),
        with_defaults("id", LogicalType::Uuid),
    ]);
    let file = std::fs::File::create(tmp.path()).unwrap();
    let mut w = ProtiumWriter::new(file, schema, &CoderRegistry::default()).unwrap();
    for (cell, name) in [
        (1, Some("abc")),
        (9, Some("abd")),
        (10, Some("xabc")),
        (12, None),
    ] {
        let name = LogicalColumn::Nullable {
            present: vec![name.is_some()],
            value: Box::new(LogicalColumn::utf8(name).unwrap()),
        };
        let ts = LogicalColumn::utf8([format!("2026-01-{cell:02}T08:00:00Z")]).unwrap();
        for (column, values) in [
            (
                "cell",
                LogicalColumn::Primitive(ColumnData::I64(vec![cell])),
            ),
            ("name", name),
            ("ts", ts),
            (
                "at",
                LogicalColumn::Datetime {
                    // 2026-01-01T08:00:00Z is the first one.
                    values: vec![1_767_254_400 + (cell - 1) * 86_400],
                },
            ),
            ("id", LogicalColumn::Uuid(vec![cell as u128])),
        ] {
            w.write_column(column, values).unwrap();
        }
        w.finish_stripe().unwrap();
    }
    w.finish().unwrap();

    for (condition, rows, stripes) in [
        ("cell = 9", 1, 1),
        ("cell < 9", 1, 1),
        ("cell <= 9", 2, 2),
        ("cell > 9", 2, 2),
        ("cell >= 10", 2, 2),
        ("cell BETWEEN 9 AND 10", 2, 2),
        ("cell IN (9, 12)", 2, 2),
        ("cell > 9.5", 2, 2),
        ("cell > '9'", 2, 2),
        // The last stripe has only a null.
        ("name LIKE 'abc%'", 1, 2),
        ("starts_with(name, 'abc')", 1, 2),
        ("name IS NULL", 1, 1),
        ("name IS NOT NULL", 3, 3),
        ("ts >= '2026-01-09' AND ts < '2026-01-10'", 1, 1),
        ("at >= '2026-01-09' AND at < '2026-01-10'", 1, 1),
        ("at::date = '2026-01-09'", 1, 1),
        ("date_trunc('day', at) = '2026-01-09'", 1, 1),
        ("cell = 1 OR cell = 12", 2, 2),
        ("NOT (cell > 9)", 2, 2),
        ("id = X'00000000000000000000000000000009'", 1, 1),
        ("id > X'00000000000000000000000000000009'", 2, 2),
        // These can skip a stripe only if it has no other values.
        ("cell <> 9", 3, 3),
        ("cell NOT IN (9, 10)", 2, 2),
        // These read everything.
        ("name LIKE '%abc'", 2, 4),
        ("name ILIKE 'ABC%'", 1, 4),
        ("coalesce(name, 'x') = 'x'", 1, 4),
        ("cell + 1 = 10", 1, 4),
        ("abs(cell) = 9", 1, 4),
        ("ts::date = '2026-01-09'", 1, 4),
        ("date_trunc('day', ts) = '2026-01-09'", 1, 4),
    ] {
        let found = rows_and_stripes(tmp.path(), condition);
        assert_eq!(found, (rows, stripes), "{condition}");
    }
}

/// DataFusion and Arrow must round times before 1970 in the same way.
#[test]
fn times_before_1970_can_be_converted_to_seconds() {
    let tmp = NamedTempFile::new().unwrap();
    let time = LogicalType::Datetime {
        unit: TimeUnit::Millis,
        timezone: None,
    };
    let schema = Schema::new(vec![with_defaults("at", time)]);
    let file = std::fs::File::create(tmp.path()).unwrap();
    let mut w = ProtiumWriter::new(file, schema, &CoderRegistry::default()).unwrap();
    for values in [vec![-1500, -1000, -999], vec![-1, 0, 999]] {
        w.write_column("at", LogicalColumn::Datetime { values })
            .unwrap();
        w.finish_stripe().unwrap();
    }
    w.finish().unwrap();

    let second = "arrow_cast(at, 'Timestamp(Second, None)')";
    let (all, _) = rows_and_stripes(tmp.path(), "true");
    let count = |op: &str| {
        let condition = format!("{second} {op} '1970-01-01T00:00:00'");
        rows_and_stripes(tmp.path(), &condition).0
    };
    // What the conversion itself gives, without a condition that could be changed.
    let is_zero = format!("coalesce({second}::text, '') = '1970-01-01T00:00:00'");
    let (expected, _) = rows_and_stripes(tmp.path(), &is_zero);
    assert_eq!(count("="), expected);
    assert_eq!(count("<") + count("=") + count(">"), all);
}

/// 23:00 comes before 07:00 of the next day, so the first and the last time in a stripe do not
/// say which times of the day it has.
#[test]
fn conversions_that_change_the_order_find_all_rows() {
    let tmp = NamedTempFile::new().unwrap();
    let time = LogicalType::Datetime {
        unit: TimeUnit::Seconds,
        timezone: Some("UTC".into()),
    };
    let schema = Schema::new(vec![with_defaults("at", time), with_defaults("n", I64)]);
    let file = std::fs::File::create(tmp.path()).unwrap();
    let mut w = ProtiumWriter::new(file, schema, &CoderRegistry::default()).unwrap();
    // 08:00, 23:00 and 07:00 of the next day, from 2026-01-01 on and from 2026-01-03 on.
    for day in [1_767_225_600, 1_767_398_400] {
        let values = [8, 23, 31].map(|hour| day + hour * 3600).to_vec();
        w.write_column("at", LogicalColumn::Datetime { values })
            .unwrap();
        let numbers = ColumnData::I64(vec![-5, 0, 5]);
        w.write_column("n", LogicalColumn::Primitive(numbers))
            .unwrap();
        w.finish_stripe().unwrap();
    }
    w.finish().unwrap();

    for (condition, rows, stripes) in [
        ("at::time > '12:00'", 2, 2),
        ("at::time = '23:00'", 2, 2),
        ("NOT n::boolean", 2, 2),
        ("n::boolean = false", 2, 2),
        ("n::boolean < true", 2, 2),
        (
            "TRY_CAST(at::bigint AS TINYINT) IS NOT DISTINCT FROM NULL",
            6,
            2,
        ),
        // These keep the order.
        ("at::date = '2026-01-04'", 1, 1),
        ("at::date < '2026-01-03'", 3, 1),
        (
            "arrow_cast(at, 'Timestamp(Millisecond, None)') > '2026-01-03'",
            3,
            1,
        ),
        ("at > '2026-01-03'", 3, 1),
        ("n::double < -5.5", 0, 0),
    ] {
        let found = rows_and_stripes(tmp.path(), condition);
        assert_eq!(found, (rows, stripes), "{condition}");
    }
}

/// There is no 128 with 8 bits, so the opposite of -128 is -128.
#[test]
fn the_smallest_integer_has_no_opposite() {
    let tmp = NamedTempFile::new().unwrap();
    let data_type = DataType::I8;
    let schema = Schema::new(vec![with_defaults(
        "n",
        LogicalType::Primitive { data_type },
    )]);
    let file = std::fs::File::create(tmp.path()).unwrap();
    let mut w = ProtiumWriter::new(file, schema, &CoderRegistry::default()).unwrap();
    for values in [vec![-128, -128], vec![1, 2]] {
        w.write_column("n", LogicalColumn::Primitive(ColumnData::I8(values)))
            .unwrap();
        w.finish_stripe().unwrap();
    }
    w.finish().unwrap();

    for (condition, rows) in [
        ("-n < 0", 4),
        ("-n = -128", 2),
        ("-n >= -1", 1),
        ("n > 0", 2),
    ] {
        let found = rows_and_stripes(tmp.path(), condition).0;
        assert_eq!(found, rows, "{condition}");
    }
}
