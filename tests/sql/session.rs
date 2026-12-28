//! The errors of DataFusion that `session_context` avoids.

use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::prelude::{SessionConfig, SessionContext};
use protium_datafusion::session_context;

/// The rows of a query, with a space between two values.
pub(super) async fn rows(context: &SessionContext, query: &str) -> Vec<String> {
    let result = context.sql(query).await.expect(query);
    let mut rows = Vec::new();
    for batch in result.collect().await.expect(query) {
        let options = FormatOptions::new().with_null("null");
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column, &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let values = columns.iter().map(|column| column.value(row).to_string());
            rows.push(values.collect::<Vec<_>>().join(" "));
        }
    }
    rows
}

/// A session of `session_context`, and one of DataFusion, with these tables.
pub(super) async fn sessions(tables: &[&str]) -> [SessionContext; 2] {
    let config = SessionConfig::new().with_target_partitions(4);
    let ours = session_context(config.clone());
    let sessions = [ours, SessionContext::new_with_config(config)];
    for session in &sessions {
        for table in tables {
            rows(session, table).await;
        }
    }
    sessions
}

/// Checks the answers of `session_context`, and that DataFusion alone gives others. If it does not
/// any more, the code for this error in `src/session.rs` can go.
pub(super) async fn check(tables: &[&str], queries: &[(&str, &[&str])]) {
    let [ours, plain] = sessions(tables).await;
    for (query, expected) in queries {
        assert_eq!(rows(&ours, query).await, *expected, "{query}");
        // Some answers are wrong only if the threads run in a certain order.
        let mut attempts = 0;
        while rows(&plain, query).await == *expected {
            attempts += 1;
            assert!(attempts < 100, "DataFusion has no error in {query}");
        }
    }
}

#[tokio::test]
async fn keys_are_not_unique_after_a_join() {
    let tables = [
        "CREATE TABLE regions AS SELECT value % 4 AS region FROM range(8)",
        "CREATE TABLE events AS SELECT value % 4 AS region, value % 100 AS id FROM range(200)",
        "CREATE VIEW ids AS SELECT r.region, e.id
            FROM (SELECT region FROM regions GROUP BY region) r JOIN events e ON r.region = e.region
            GROUP BY r.region, e.id",
    ];
    check(
        &tables,
        &[
            (
                "SELECT region, id FROM ids ORDER BY region DESC, id LIMIT 3",
                &["3 3", "3 7", "3 11"],
            ),
            (
                "SELECT count(*) FROM (SELECT DISTINCT region FROM ids)",
                &["4"],
            ),
            (
                "SELECT count(regions.region) FROM regions JOIN ids ON regions.region = ids.region",
                &["200"],
            ),
        ],
    )
    .await;
}

/// Keep the join results in both sessions. DataFusion 56.1 preserves the comparison
/// of each key when it combines joins and filters.
async fn check_joins(tables: &[&str], queries: &[(&str, &[&str])]) {
    for session in sessions(tables).await {
        for (query, expected) in queries {
            assert_eq!(rows(&session, query).await, *expected, "{query}");
        }
    }
}

#[tokio::test]
async fn nulls_match_only_in_is_not_distinct_from() {
    let tables = [
        "CREATE TABLE a(x INT, y INT) AS VALUES (1, 1), (NULL, 2), (NULL, NULL)",
        "CREATE TABLE b(x INT, y INT) AS VALUES (1, 1), (NULL, 2), (NULL, NULL)",
    ];
    check_joins(
        &tables,
        &[
            (
                "SELECT count(*) FROM a JOIN b ON a.x = b.x JOIN b c ON a.y IS NOT DISTINCT FROM c.y",
                &["1"],
            ),
            (
                "SELECT count(*) FROM a JOIN b ON a.y IS NOT DISTINCT FROM b.y WHERE a.x = b.x",
                &["1"],
            ),
            (
                "SELECT (SELECT count(*) FROM a JOIN b ON a.x = b.x
                    JOIN b c ON a.y IS NOT DISTINCT FROM c.y)",
                &["1"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn joins_with_a_constant_keep_their_condition() {
    let tables = [
        "CREATE TABLE a(d INT NOT NULL) AS VALUES (1), (2), (3)",
        "CREATE TABLE b(flag BOOLEAN, v INT) AS VALUES (true, 1), (false, 2), (NULL, 3)",
        "CREATE TABLE c(k INT NOT NULL, x INT NOT NULL) AS VALUES (1, 1), (2, 2), (9, 9)",
    ];
    check_joins(
        &tables,
        &[(
            "SELECT a.d, c.x, b.v FROM a LEFT JOIN c ON a.d = c.k JOIN b ON
                    b.flag = (c.x IS NULL) WHERE c.x > 0 ORDER BY d",
            &["1 1 2", "2 2 2"],
        )],
    )
    .await;
}

#[tokio::test]
async fn conditions_without_columns_remove_totals() {
    let tables = ["CREATE TABLE t(x INT) AS VALUES (1), (2), (3)"];
    check(
        &tables,
        &[
            (
                "SELECT n FROM (SELECT count(*) AS n FROM t) WHERE 3 < (SELECT max(x) FROM t)",
                &[],
            ),
            (
                "SELECT n FROM (SELECT 'all' AS name, sum(x) AS n FROM t) WHERE name = 'none'",
                &[],
            ),
            (
                "SELECT n FROM (SELECT 'all' AS name, count(*) AS n FROM t HAVING count(*) < 9)
                    WHERE name = 'none'",
                &[],
            ),
            (
                "SELECT x, n FROM (SELECT x, count(*) AS n FROM t GROUP BY ROLLUP (x))
                    WHERE 3 < (SELECT max(x) FROM t)",
                &[],
            ),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn windows_with_a_limit_count_all_rows() {
    // The parts have different numbers of rows with the same `id % 500`, and are read in parallel.
    let parts = [0, 1250, 2500, 3750].map(|first| {
        let last = first + 1250;
        format!("SELECT value AS id FROM range({first}, {last})")
    });
    let tables = [&*format!("CREATE VIEW t AS {}", parts.join(" UNION ALL "))];
    let query = "SELECT count(*) FROM (SELECT id, row_number() OVER
            (PARTITION BY id % 500 ORDER BY id ROWS UNBOUNDED PRECEDING) AS n FROM t LIMIT 1000)
        WHERE n <> id / 500 + 1";
    check(&tables, &[(query, &["0"])]).await;
}

#[tokio::test]
async fn groups_with_nan_do_not_replace_others() {
    let tables =
        ["CREATE TABLE t(x DOUBLE) AS VALUES ('NaN'), (1.5), (2.5), (3.5), ('NaN'), (4.5)"];
    check(
        &tables,
        &[
            (
                "SELECT DISTINCT x FROM t ORDER BY x LIMIT 2",
                &["1.5", "2.5"],
            ),
            (
                "SELECT x FROM t GROUP BY x ORDER BY x LIMIT 2",
                &["1.5", "2.5"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn sums_of_a_constant_count_the_rows_after_a_join() {
    let tables = [
        "CREATE TABLE a(k INT) AS VALUES (1), (2), (2)",
        "CREATE TABLE b(k INT) AS VALUES (2), (2), (3)",
    ];
    let query = |join| {
        format!("SELECT sum(one) FROM (SELECT k, 1 AS one FROM a) a {join} JOIN b ON a.k = b.k")
    };
    let [inner, left, right] = [query("INNER"), query("LEFT"), query("RIGHT")];
    check(
        &tables,
        &[(&inner, &["4"]), (&left, &["5"]), (&right, &["4"])],
    )
    .await;
}

#[tokio::test]
async fn aggregates_with_a_filter_have_an_answer_of_their_own() {
    check(
        &["CREATE TABLE t(x INT) AS VALUES (1), (2), (3), (4), (NULL), (2)"],
        &[
            (
                "SELECT sum(n) FILTER (WHERE n < 3) FROM (SELECT count(*) AS n FROM t)",
                &["null"],
            ),
            (
                "SELECT max(n) FILTER (WHERE n < 3) FROM (SELECT count(*) AS n FROM t)",
                &["null"],
            ),
        ],
    )
    .await;
}

/// The errors are rare. All other queries have to be as fast as with DataFusion alone.
#[tokio::test]
async fn other_queries_have_the_plan_of_datafusion() {
    let config = SessionConfig::new().with_target_partitions(4);
    let ours = session_context(config.clone());
    let plain = SessionContext::new_with_config(config);
    for context in [&ours, &plain] {
        for table in ["a", "b", "c"] {
            let numbers = "SELECT value AS x, value % 5 AS y FROM range(100)";
            rows(context, &format!("CREATE TABLE {table} AS {numbers}")).await;
        }
    }
    for query in [
        "SELECT a.x FROM a, b, c WHERE a.x = c.x AND b.y = c.y
            INTERSECT SELECT x FROM a",
        "SELECT a.x FROM a, b, c WHERE a.x = c.x AND b.y = c.y AND EXISTS
            (SELECT 1 FROM b d WHERE d.x IS NOT DISTINCT FROM a.y)",
        "SELECT DISTINCT x, y FROM (SELECT x, y, sum(x) FROM a GROUP BY x, y)",
        "SELECT a.y FROM a JOIN (SELECT y FROM b GROUP BY y) b ON a.y = b.y",
        "SELECT y, sum(x) FROM a GROUP BY y HAVING y > 2 AND sum(x) > 5 ORDER BY y LIMIT 2",
        "SELECT count(*), max(x) FROM a",
    ] {
        let query = format!("EXPLAIN {query}");
        assert_eq!(rows(&ours, &query).await, rows(&plain, &query).await);
    }
}
