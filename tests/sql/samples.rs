//! `TABLESAMPLE`, which DataFusion ignores.

use datafusion::prelude::SessionConfig;
use protium_datafusion::session_context;

use super::session::{check, rows};

/// The parts are read in parallel.
const T: &str = "CREATE VIEW t AS SELECT value AS id, true AS few FROM range(100)
    UNION ALL SELECT value AS id, false AS few FROM range(100, 10000)";

#[tokio::test]
async fn samples_have_the_wanted_size() {
    check(
        &[T],
        &[
            ("SELECT count(*) FROM t TABLESAMPLE (0 PERCENT)", &["0"]),
            ("SELECT count(*) FROM t TABLESAMPLE BERNOULLI (0)", &["0"]),
            (
                "SELECT count(*) BETWEEN 4000 AND 6000 FROM t TABLESAMPLE SYSTEM (50.0 PERCENT)",
                &["true"],
            ),
            ("SELECT count(*) FROM t TABLESAMPLE (7 ROWS)", &["7"]),
            (
                "SELECT count(*), count(x.id) FROM t x TABLESAMPLE (7 ROWS) JOIN t ON x.id = t.id",
                &["7 7"],
            ),
            (
                "SELECT count(x), count(DISTINCT s.x) FROM t AS s(x, y) TABLESAMPLE (7 ROWS)",
                &["7 7"],
            ),
            (
                "SELECT count(*) FROM (SELECT id FROM t WHERE id >= 50) s TABLESAMPLE (7 ROWS)
                    WHERE s.id >= 50",
                &["7"],
            ),
            (
                "WITH c AS (SELECT * FROM t WHERE few) SELECT count(*) FROM c TABLESAMPLE (70 ROWS)
                    WHERE few",
                &["70"],
            ),
            (
                "SELECT count(*) FROM t WHERE id IN (SELECT id FROM t TABLESAMPLE (7 ROWS))",
                &["7"],
            ),
        ],
    )
    .await;
    let ours = session_context(SessionConfig::new());
    rows(&ours, T).await;
    // The sample is from the rows of the subquery, and not from those that it reads.
    for subquery in [
        "SELECT id % 1000 AS id, count(*) AS n FROM t GROUP BY 1",
        "SELECT DISTINCT id % 1000 AS id, 10 AS n FROM t",
        "SELECT unnest(range(0, 1000)) AS id, 10 AS n",
        "SELECT id, 10 AS n FROM t ORDER BY id LIMIT 1000",
    ] {
        let query = format!(
            "SELECT count(*) BETWEEN 300 AND 700, min(n), max(n)
                FROM ({subquery}) s TABLESAMPLE (50 PERCENT)"
        );
        assert_eq!(rows(&ours, &query).await, ["true 10 10"], "{subquery}");
    }
    for sample in ["(100 PERCENT)", "BERNOULLI (100)", "(20000 ROWS)"] {
        let query = format!("SELECT count(*), min(id), max(id) FROM t TABLESAMPLE {sample}");
        assert_eq!(rows(&ours, &query).await, ["10000 0 9999"], "{sample}");
    }
    assert_eq!(
        rows(&ours, "SELECT * FROM t TABLESAMPLE (3 ROWS)")
            .await
            .len(),
        3
    );
}

/// One row in a hundred is from the small part. `ORDER BY random() LIMIT 1000` takes all of them.
#[tokio::test]
async fn every_row_has_the_same_chance() {
    let ours = session_context(SessionConfig::new().with_target_partitions(4));
    rows(&ours, T).await;
    for sample in ["(1000 ROWS)", "(10 PERCENT)"] {
        let query = format!("SELECT count(*) < 40 FROM t TABLESAMPLE {sample} WHERE few");
        assert_eq!(rows(&ours, &query).await, ["true"], "{sample}");
    }
}

#[tokio::test]
async fn other_samples_are_an_error() {
    let ours = session_context(SessionConfig::new());
    rows(&ours, T).await;
    for sample in [
        "TABLESAMPLE (10)",
        "TABLESAMPLE (101 PERCENT)",
        "TABLESAMPLE (-1 ROWS)",
        "TABLESAMPLE (10 PERCENT) REPEATABLE (42)",
        "TABLESAMPLE (BUCKET 1 OUT OF 10)",
    ] {
        let error = ours.sql(&format!("SELECT * FROM t {sample}")).await;
        let error = error.unwrap_err().to_string();
        let message = format!("{sample} is not supported. Write TABLESAMPLE (10 PERCENT)");
        assert!(error.contains(&message), "{error}");
    }
}
