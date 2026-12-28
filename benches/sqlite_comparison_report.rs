//! Query-latency comparison: Protium (via DataFusion) vs SQLite.
//!
//! Builds an identical 8-column, 10 000-row dataset in both a `.protium` file
//! (single-stripe and 10-stripe variants) and a SQLite table, then runs a
//! shared query suite on each engine. Wall-clock is measured as the median
//! of 3 repeated executions. Every query result is compared row-for-row
//! (or count-for-count) between Protium and SQLite before timing numbers are
//! accepted.
//!
//! Run:
//!   cargo bench --bench sqlite_comparison_report

use std::fmt::Write as FmtWrite;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[path = "../tests/common/results.rs"]
mod results;

use datafusion::prelude::SessionContext;
use protium::{
    CoderRegistry, CoderSpec, ColumnData, ColumnSpec, LogicalColumn, ProtiumWriter, Schema,
};
use protium_datafusion::ProtiumTableProvider;
use rusqlite::types::Value;
use rusqlite::{Connection, params};
use tempfile::NamedTempFile;

// ---------------------------------------------------------------------------
// Deterministic 8-column dataset  (10 000 rows)
// ---------------------------------------------------------------------------

const N_ROWS: usize = 10_000;

/// One row of the synthetic dataset.
#[derive(Clone, Debug)]
struct Row {
    watch_id: i64,
    event_time: i64,
    region_id: i64,
    user_id: i64,
    url_len: i64,
    is_refresh: i64,    // 0 or 1 (no bool in SQLite ints; mapped i64)
    response_time: f64, // ms, narrow-range float
    cost_cents: f64,    // cents, wider range
}

fn gen_dataset(n: usize) -> Vec<Row> {
    let mut rows = Vec::with_capacity(n);
    let mut rng = 0xCAFE_BABE_u64;
    let lcg = |r: &mut u64| -> u64 {
        *r = r
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        *r
    };

    for i in 0..n {
        let _ = lcg(&mut rng);
        let watch_id = 7_000_000_000_i64 + i as i64;
        let event_time = 1_373_890_000_i64 + (lcg(&mut rng) % 86_400) as i64;
        let region_id =
            [10, 229, 583, 42, 9999, 1, 77, 229, 42, 229][(lcg(&mut rng) % 10) as usize];
        let user_id = (lcg(&mut rng) % 500_000) as i64;
        let url_len = 20 + (lcg(&mut rng) % 300) as i64;
        let is_refresh = (lcg(&mut rng) % 5 == 0) as i64;
        let response_time = 50.0 + (lcg(&mut rng) % 950) as f64 + 0.1 * (lcg(&mut rng) % 10) as f64;
        let cost_cents = (lcg(&mut rng) % 10_000) as f64 / 100.0;
        rows.push(Row {
            watch_id,
            event_time,
            region_id,
            user_id,
            url_len,
            is_refresh,
            response_time,
            cost_cents,
        });
    }
    rows
}

// ---------------------------------------------------------------------------
// Protium schema + writer helper
// ---------------------------------------------------------------------------

fn int_pipe() -> Vec<CoderSpec> {
    vec![
        CoderSpec::new("delta"),
        CoderSpec::new("leb128"),
        CoderSpec::new("zstd"),
    ]
}

fn float_pipe() -> Vec<CoderSpec> {
    vec![CoderSpec::new("gorilla"), CoderSpec::new("zstd")]
}

fn build_schema() -> Schema {
    Schema::new(vec![
        ColumnSpec::primitive("watchid", protium::DataType::I64, int_pipe()),
        ColumnSpec::primitive("eventtime", protium::DataType::I64, int_pipe()),
        ColumnSpec::primitive("regionid", protium::DataType::I64, int_pipe()),
        ColumnSpec::primitive("userid", protium::DataType::I64, int_pipe()),
        ColumnSpec::primitive("urllen", protium::DataType::I64, int_pipe()),
        ColumnSpec::primitive("isrefresh", protium::DataType::I64, int_pipe()),
        ColumnSpec::primitive("responsetime", protium::DataType::F64, float_pipe()),
        ColumnSpec::primitive("costcents", protium::DataType::F64, float_pipe()),
    ])
}

/// Write a single-stripe Protium file for `rows`.
fn write_protium_single(rows: &[Row]) -> NamedTempFile {
    let tmp = NamedTempFile::new().expect("tempfile");
    let reg = CoderRegistry::default();
    let schema = build_schema();
    let mut w = ProtiumWriter::new(tmp.as_file().try_clone().unwrap(), schema, &reg)
        .expect("ProtiumWriter::new");

    let col = |v: Vec<i64>| LogicalColumn::Primitive(ColumnData::I64(v));
    let flt = |v: Vec<f64>| LogicalColumn::Primitive(ColumnData::F64(v));

    w.write_column("watchid", col(rows.iter().map(|r| r.watch_id).collect()))
        .unwrap();
    w.write_column(
        "eventtime",
        col(rows.iter().map(|r| r.event_time).collect()),
    )
    .unwrap();
    w.write_column("regionid", col(rows.iter().map(|r| r.region_id).collect()))
        .unwrap();
    w.write_column("userid", col(rows.iter().map(|r| r.user_id).collect()))
        .unwrap();
    w.write_column("urllen", col(rows.iter().map(|r| r.url_len).collect()))
        .unwrap();
    w.write_column(
        "isrefresh",
        col(rows.iter().map(|r| r.is_refresh).collect()),
    )
    .unwrap();
    w.write_column(
        "responsetime",
        flt(rows.iter().map(|r| r.response_time).collect()),
    )
    .unwrap();
    w.write_column(
        "costcents",
        flt(rows.iter().map(|r| r.cost_cents).collect()),
    )
    .unwrap();
    w.finish().unwrap();
    tmp
}

/// Write a 10-stripe Protium file for `rows` (~1 000 rows/stripe).
fn write_protium_multi(rows: &[Row]) -> NamedTempFile {
    let stripe_size = rows.len() / 10;
    let tmp = NamedTempFile::new().expect("tempfile");
    let reg = CoderRegistry::default();
    let schema = build_schema();
    let mut w = ProtiumWriter::new(tmp.as_file().try_clone().unwrap(), schema, &reg)
        .expect("ProtiumWriter::new");

    let col = |v: Vec<i64>| LogicalColumn::Primitive(ColumnData::I64(v));
    let flt = |v: Vec<f64>| LogicalColumn::Primitive(ColumnData::F64(v));

    for chunk in rows.chunks(stripe_size) {
        w.write_column("watchid", col(chunk.iter().map(|r| r.watch_id).collect()))
            .unwrap();
        w.write_column(
            "eventtime",
            col(chunk.iter().map(|r| r.event_time).collect()),
        )
        .unwrap();
        w.write_column("regionid", col(chunk.iter().map(|r| r.region_id).collect()))
            .unwrap();
        w.write_column("userid", col(chunk.iter().map(|r| r.user_id).collect()))
            .unwrap();
        w.write_column("urllen", col(chunk.iter().map(|r| r.url_len).collect()))
            .unwrap();
        w.write_column(
            "isrefresh",
            col(chunk.iter().map(|r| r.is_refresh).collect()),
        )
        .unwrap();
        w.write_column(
            "responsetime",
            flt(chunk.iter().map(|r| r.response_time).collect()),
        )
        .unwrap();
        w.write_column(
            "costcents",
            flt(chunk.iter().map(|r| r.cost_cents).collect()),
        )
        .unwrap();
        w.finish_stripe().unwrap();
    }
    w.finish().unwrap();
    tmp
}

// ---------------------------------------------------------------------------
// SQLite helper
// ---------------------------------------------------------------------------

fn build_sqlite(rows: &[Row]) -> NamedTempFile {
    let tmp = NamedTempFile::new().expect("tempfile");
    let conn = Connection::open(tmp.path()).expect("sqlite open");

    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;",
    )
    .expect("pragmas");

    conn.execute_batch(
        "CREATE TABLE hits (
            watchid      INTEGER,
            eventtime    INTEGER,
            regionid     INTEGER,
            userid       INTEGER,
            urllen       INTEGER,
            isrefresh    INTEGER,
            responsetime REAL,
            costcents    REAL
        );",
    )
    .expect("create table");

    conn.execute_batch("BEGIN TRANSACTION;").expect("begin");
    {
        let mut stmt = conn
            .prepare("INSERT INTO hits VALUES (?1,?2,?3,?4,?5,?6,?7,?8)")
            .expect("prepare");
        for row in rows {
            stmt.execute(params![
                row.watch_id,
                row.event_time,
                row.region_id,
                row.user_id,
                row.url_len,
                row.is_refresh,
                row.response_time,
                row.cost_cents,
            ])
            .expect("insert");
        }
    }
    conn.execute_batch("COMMIT;").expect("commit");
    tmp
}

// ---------------------------------------------------------------------------
// Timing helpers
// ---------------------------------------------------------------------------

/// Compare each result after stopping its timer.
fn median3<R>(mut run: impl FnMut() -> R, check: impl Fn(&R)) -> Duration {
    let mut times = [Duration::ZERO; 3];
    for time in &mut times {
        let start = Instant::now();
        let result = run();
        *time = start.elapsed();
        check(&result);
    }
    times.sort_unstable();
    times[1]
}

fn fmt_ms(d: Duration) -> String {
    format!("{:.1} ms", d.as_secs_f64() * 1000.0)
}

fn ratio_label(protium: Duration, sqlite: Duration) -> String {
    let h = protium.as_secs_f64();
    let s = sqlite.as_secs_f64();
    if h <= s {
        format!("protium {:.1}x faster", s / h.max(1e-9))
    } else {
        format!("protium {:.1}x slower", h / s.max(1e-9))
    }
}

// ---------------------------------------------------------------------------
// Query helpers — Protium side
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

async fn protium_query(path: &Path, sql: &str) -> Vec<arrow::record_batch::RecordBatch> {
    let provider = ProtiumTableProvider::try_new(path).expect("ProtiumTableProvider::try_new");
    let ctx = SessionContext::new();
    ctx.register_table("hits", Arc::new(provider))
        .expect("register_table");
    let df = ctx.sql(sql).await.expect("sql parse");
    df.collect().await.expect("collect")
}

// ---------------------------------------------------------------------------
// The queries
// ---------------------------------------------------------------------------

/// Description + SQL as executed on both engines (table name = `hits`).
struct Query {
    id: u8,
    description: &'static str,
    sql: &'static str,
}

fn queries() -> Vec<Query> {
    vec![
        Query {
            id: 1,
            description: "count(*) — full scan / metadata",
            sql: "SELECT count(*) FROM hits",
        },
        Query {
            id: 2,
            description: "max(eventtime) — column scan",
            sql: "SELECT max(eventtime) FROM hits",
        },
        Query {
            id: 3,
            description: "watchid WHERE eventtime > 9999999999 — all-pruned filter",
            sql: "SELECT watchid FROM hits WHERE eventtime > 9999999999",
        },
        Query {
            id: 4,
            description: "count(*) WHERE eventtime > 1373893800 — partial filter",
            sql: "SELECT count(*) FROM hits WHERE eventtime > 1373893800",
        },
        Query {
            id: 5,
            description: "count(*) WHERE regionid = 9999999 — no-match filter",
            sql: "SELECT count(*) FROM hits WHERE regionid = 9999999",
        },
        Query {
            id: 6,
            description: "count(*) WHERE regionid = 229 — high-cardinality hit",
            sql: "SELECT count(*) FROM hits WHERE regionid = 229",
        },
        Query {
            id: 7,
            description: "count(*), avg(eventtime) grouped and ordered by regionid, first five",
            sql: "SELECT regionid, count(*), avg(eventtime) FROM hits GROUP BY regionid ORDER BY regionid LIMIT 5",
        },
    ]
}

// ---------------------------------------------------------------------------
// Reference query

fn sqlite_query(conn: &Connection, sql: &str) -> Vec<Vec<Value>> {
    let mut stmt = conn.prepare(sql).expect("prepare");
    let columns = stmt.column_count();
    stmt.query_map([], |row| (0..columns).map(|i| row.get(i)).collect())
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("read all SQLite values")
}

// ---------------------------------------------------------------------------
// Main test
// ---------------------------------------------------------------------------

fn main() {
    let commit_hash = std::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|_| "unknown".into());

    let rustc_version = std::process::Command::new("rustc")
        .arg("--version")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|_| "unknown".into());

    // ------------------------------------------------------------------
    // 1. Build dataset
    // ------------------------------------------------------------------
    let rows = gen_dataset(N_ROWS);

    // ------------------------------------------------------------------
    // 2. Write both engines
    // ------------------------------------------------------------------
    eprintln!("Building Protium single-stripe file...");
    let protium_single = write_protium_single(&rows);
    eprintln!("Building Protium 10-stripe file...");
    let protium_multi = write_protium_multi(&rows);
    eprintln!("Building SQLite database...");
    let sq_file = build_sqlite(&rows);

    // Re-open SQLite for queries (read-only is fine via open()).
    let sq_conn = Connection::open(sq_file.path()).expect("sqlite reopen");
    // Warm SQLite page cache.
    sq_conn.execute_batch("PRAGMA cache_size = 4096;").ok();

    // Protium: single warm-up query to initialise tokio, JIT, etc.
    let _ = tokio_run!(protium_query(
        protium_single.path(),
        "SELECT count(*) FROM hits"
    ));

    // ------------------------------------------------------------------
    // 3. Run query suite
    // ------------------------------------------------------------------
    let qs = queries();

    // Each element: (query_id, protium_single_time, protium_multi_time, sq_time, label)
    struct TimedRow {
        q: usize,
        description: String,
        protium_single: Duration,
        protium_multi: Duration,
        sq: Duration,
        protium_single_rows: usize,
    }

    let mut timed: Vec<TimedRow> = Vec::new();

    for q in &qs {
        eprintln!("Query #{}: {}", q.id, q.description);
        let reference = sqlite_query(&sq_conn, q.sql);
        let measure = |file: &Path| {
            median3(
                || tokio_run!(protium_query(file, q.sql)),
                |batches| {
                    assert!(
                        results::matches(&reference, batches),
                        "Query #{} on {} disagrees with SQLite: {batches:?} vs {reference:?}",
                        q.id,
                        file.display()
                    )
                },
            )
        };
        let t_protium_s = measure(protium_single.path());
        let t_protium_m = measure(protium_multi.path());
        let t_sq = median3(
            || sqlite_query(&sq_conn, q.sql),
            |rows| assert_eq!(rows, &reference),
        );

        timed.push(TimedRow {
            q: q.id as usize,
            description: q.description.to_string(),
            protium_single: t_protium_s,
            protium_multi: t_protium_m,
            sq: t_sq,
            protium_single_rows: reference.len(),
        });
    }

    // ------------------------------------------------------------------
    // 4. Build report
    // ------------------------------------------------------------------
    let mut report = String::new();
    writeln!(&mut report, "# Protium vs SQLite query-latency comparison").unwrap();
    writeln!(&mut report).unwrap();
    writeln!(&mut report, "**Commit**: {commit_hash}").unwrap();
    writeln!(
        &mut report,
        "**Hardware**: {}/{}",
        std::env::consts::OS,
        std::env::consts::ARCH
    )
    .unwrap();
    writeln!(&mut report, "**Rust**: {rustc_version}").unwrap();
    writeln!(&mut report, "**Build**: --release").unwrap();
    writeln!(
        &mut report,
        "**SQLite version (bundled via rusqlite 0.32)**: {}",
        rusqlite::version()
    )
    .unwrap();
    writeln!(&mut report).unwrap();

    writeln!(&mut report, "## Summary").unwrap();
    writeln!(&mut report).unwrap();
    writeln!(
        &mut report,
        "Dataset: {} rows × 8 columns (deterministic synthetic, ClickBench shape).",
        N_ROWS
    )
    .unwrap();
    writeln!(
        &mut report,
        "Each cell is the **median** of 3 executions.  \
        Correctness is asserted before any timing is accepted:  \
        all rows and values must match between Protium and SQLite for every query."
    )
    .unwrap();
    writeln!(&mut report).unwrap();

    // Summary bullets filled after we have all numbers
    let total_protium_single: Duration = timed.iter().map(|r| r.protium_single).sum();
    let total_protium_multi: Duration = timed.iter().map(|r| r.protium_multi).sum();
    let total_sq: Duration = timed.iter().map(|r| r.sq).sum();

    writeln!(&mut report, "- Total latency across all {} queries: Protium single-stripe {}, Protium 10-stripe {}, SQLite {}.",
        timed.len(),
        fmt_ms(total_protium_single),
        fmt_ms(total_protium_multi),
        fmt_ms(total_sq)
    ).unwrap();

    let sq_fastest = timed.iter().filter(|r| r.sq <= r.protium_single).count();
    let protium_fastest = timed.iter().filter(|r| r.protium_single < r.sq).count();
    writeln!(&mut report, "- SQLite was faster on {sq_fastest}/{} queries; Protium (single-stripe) was faster on {protium_fastest}/{}.",
        timed.len(), timed.len()).unwrap();

    // Best single-stripe query speedup
    if let Some(best) = timed
        .iter()
        .max_by_key(|r| r.sq.as_nanos() / r.protium_single.as_nanos().max(1))
        && best.protium_single < best.sq
    {
        writeln!(
            &mut report,
            "- Largest Protium advantage: query #{} — {:.1}x faster than SQLite.",
            best.q,
            best.sq.as_secs_f64() / best.protium_single.as_secs_f64().max(1e-12)
        )
        .unwrap();
    }

    if let Some(worst) = timed
        .iter()
        .max_by_key(|r| r.protium_single.as_nanos() / r.sq.as_nanos().max(1))
        && worst.protium_single > worst.sq
    {
        writeln!(
            &mut report,
            "- Largest SQLite advantage: query #{} — {:.1}x faster than Protium.",
            worst.q,
            worst.protium_single.as_secs_f64() / worst.sq.as_secs_f64().max(1e-12)
        )
        .unwrap();
    }

    writeln!(&mut report).unwrap();

    writeln!(&mut report, "## Methodology").unwrap();
    writeln!(&mut report).unwrap();
    writeln!(
        &mut report,
        "- Dataset: {} deterministic synthetic rows, 8 columns.",
        N_ROWS
    )
    .unwrap();
    writeln!(&mut report, "- Columns: watchid (monotone i64), eventtime (narrow-range i64), regionid (low-cardinality i64), userid (wide-range i64), urllen (narrow int), isrefresh (0/1 int), responsetime (narrow-range f64), costcents (f64).").unwrap();
    writeln!(&mut report, "- Protium files: single-stripe (all rows in one stripe) and 10-stripe (~1 000 rows/stripe, default pipeline for each column).").unwrap();
    writeln!(&mut report, "- SQLite: WAL mode, NORMAL synchronous, no indexes beyond rowid, `bundled` feature (SQLite {}).", rusqlite::version()).unwrap();
    writeln!(&mut report, "- Timing: median of 3 runs. SQLite reuses its connection. Each Protium run includes creating a runtime and session.").unwrap();
    writeln!(
        &mut report,
        "- Protium engine: DataFusion via `ProtiumTableProvider`; tokio multi-thread runtime."
    )
    .unwrap();
    writeln!(
        &mut report,
        "- No SQLite indexes added — would unfairly favour SQLite."
    )
    .unwrap();
    writeln!(&mut report).unwrap();

    writeln!(&mut report, "## Results").unwrap();
    writeln!(&mut report).unwrap();
    writeln!(&mut report,
        "| # | Query | Rows returned | protium (single) | protium (10-stripe) | SQLite | Ratio (single vs SQLite) |"
    ).unwrap();
    writeln!(&mut report, "|---|---|---:|---:|---:|---:|---|").unwrap();

    for r in &timed {
        let ratio = ratio_label(r.protium_single, r.sq);
        writeln!(
            &mut report,
            "| {} | `{}` | {} | {} | {} | {} | {} |",
            r.q,
            r.description,
            r.protium_single_rows,
            fmt_ms(r.protium_single),
            fmt_ms(r.protium_multi),
            fmt_ms(r.sq),
            ratio,
        )
        .unwrap();
    }

    // ------------------------------------------------------------------
    // 5. Print and persist
    // ------------------------------------------------------------------
    print!("{report}");

    std::fs::create_dir_all("target").ok();
    std::fs::write("target/sqlite-comparison.md", &report).expect("write report");
}
