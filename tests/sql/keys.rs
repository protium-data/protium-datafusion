//! Columns that are unique before a join, or in another place of a result, see `session_context`.

use datafusion::error::DataFusionError;
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::prelude::{JoinType, SessionConfig, SessionContext, col, lit};
use protium_datafusion::session_context;

use super::session::{check, rows};

/// `u` has one row for each `k`, and `g` one for each `k` and `x`.
const TABLES: [&str; 3] = [
    "CREATE TABLE t(k INT, x INT) AS VALUES
        (1, 10), (1, 11), (1, 11), (2, 10), (2, 12), (-3, 10), (NULL, 10), (NULL, 13)",
    "CREATE VIEW u AS SELECT k, count(*) AS n, max(x) AS most FROM t GROUP BY k",
    "CREATE VIEW g AS SELECT u.k, t.x FROM u JOIN t ON u.k = t.k GROUP BY u.k, t.x",
];

#[tokio::test]
async fn groups_by_a_column_that_was_unique_before_a_join() {
    for (from, groups) in [
        ("u JOIN t ON u.k = t.k", "5"),
        ("t JOIN u ON u.k = t.k", "5"),
        ("u LEFT JOIN t ON u.k = t.k", "6"),
        ("t RIGHT JOIN u ON u.k = t.k", "6"),
        ("u CROSS JOIN t", "16"),
        ("u JOIN t ON true", "16"),
        ("u JOIN t ON u.k < t.k", "5"),
        ("u, t WHERE u.k = t.k", "5"),
        ("u JOIN t USING (k)", "5"),
        ("u JOIN t ON u.k = t.k JOIN t s ON u.k = s.k", "5"),
        ("(SELECT DISTINCT k FROM t) u JOIN t ON u.k = t.k", "5"),
        ("u CROSS JOIN (SELECT x FROM t GROUP BY x) t", "16"),
    ] {
        let below = format!("SELECT u.k, t.x FROM {from} GROUP BY u.k, t.x");
        let again = format!("SELECT count(*) FROM (SELECT k, x FROM ({below}) GROUP BY k, x)");
        let distinct = format!("SELECT count(*) FROM (SELECT DISTINCT x, k FROM ({below}))");
        check(&TABLES, &[(&again, &[groups]), (&distinct, &[groups])]).await;
    }
    check(
        &TABLES,
        &[
            (
                "SELECT count(*) FROM (SELECT k FROM g GROUP BY k, x HAVING count(*) = 1)",
                &["5"],
            ),
            (
                "SELECT count(*) FROM (SELECT k, x + 1 FROM g GROUP BY k, x + 1)",
                &["5"],
            ),
            (
                "SELECT count(*) FROM (SELECT DISTINCT u.k, t.x FROM u JOIN t ON u.k = t.k) g
                    JOIN (SELECT k, x FROM g GROUP BY k, x) h ON g.k = h.k",
                &["9"],
            ),
            (
                "WITH h AS (SELECT k AS a, x AS b FROM g GROUP BY k, x)
                    SELECT (SELECT count(*) FROM h) + count(*) FROM h JOIN h i ON h.a = i.a",
                &["14"],
            ),
            (
                "SELECT count(*) FROM (SELECT k FROM g GROUP BY k, x
                    UNION ALL SELECT k FROM g GROUP BY x, k)",
                &["10"],
            ),
            (
                "SELECT u.k, l.n FROM u, LATERAL
                    (SELECT count(*) AS n FROM (SELECT k, x FROM g GROUP BY k, x) h WHERE h.k = u.k) l
                    WHERE u.k > 0 ORDER BY u.k",
                &["1 2", "2 2"],
            ),
            // The optimizer makes new groups for these two.
            (
                "SELECT count(*) FROM (SELECT DISTINCT k FROM
                    (SELECT DISTINCT u.k, t.x FROM u JOIN t ON u.k = t.k))",
                &["3"],
            ),
            (
                "SELECT l.k, l.x FROM (SELECT 1 AS low) s, LATERAL
                    (SELECT u.k, t.x FROM u JOIN t ON u.k = t.k WHERE u.n >= s.low GROUP BY u.k, t.x) l
                    ORDER BY l.k, l.x DESC",
                &["-3 10", "1 11", "1 10", "2 12", "2 10"],
            ),
        ],
    )
    .await;
}

/// DataFusion computes the keys again for the plan of a view and for parameters. It optimizes the
/// one of a new table two times.
#[tokio::test]
async fn plans_that_are_used_again_keep_the_right_keys() {
    let mut tables = TABLES.to_vec();
    tables.extend([
        "CREATE VIEW h AS SELECT k FROM g GROUP BY k, x",
        "CREATE VIEW numbered AS SELECT count(*) OVER (ORDER BY k) AS n FROM g",
        "CREATE TABLE made AS SELECT k FROM g GROUP BY k, x",
        "PREPARE groups(INT) AS
            SELECT count(*) FROM (SELECT k FROM g WHERE x > $1 GROUP BY k, x)",
    ]);
    check(
        &tables,
        &[
            ("SELECT count(*) FROM h", &["5"]),
            (
                "SELECT count(*) FROM h i JOIN h j ON i.k = j.k WHERE i.k = 1",
                &["4"],
            ),
            (
                "SELECT * FROM numbered ORDER BY n LIMIT 3",
                &["1", "3", "3"],
            ),
            ("SELECT count(*) FROM made", &["5"]),
            ("EXECUTE groups(0)", &["5"]),
        ],
    )
    .await;
}

#[tokio::test]
async fn windows_by_a_column_that_was_unique_before_a_join() {
    check(
        &TABLES,
        &[
            (
                "SELECT k, count(*) OVER (ORDER BY k) AS n FROM g ORDER BY k, n",
                &["-3 1", "1 3", "1 3", "2 5", "2 5"],
            ),
            (
                "SELECT k, sum(x) OVER (ORDER BY k DESC) AS n FROM g ORDER BY k, n",
                &["-3 53", "1 43", "1 43", "2 22", "2 22"],
            ),
            (
                "SELECT k, x, count(*) OVER (PARTITION BY k ORDER BY k) AS n FROM g ORDER BY k, x",
                &["-3 10 1", "1 10 2", "1 11 2", "2 10 2", "2 12 2"],
            ),
            (
                "SELECT count(*) OVER w AS n FROM (SELECT x, k AS j FROM g WHERE x < 12)
                    WINDOW w AS (ORDER BY j) ORDER BY n",
                &["1", "3", "3", "4"],
            ),
            (
                "SELECT count(*) FROM (SELECT x FROM g QUALIFY count(*) OVER (ORDER BY k) = 3)",
                &["2"],
            ),
            (
                "SELECT x FROM t WHERE k IN (SELECT n FROM
                    (SELECT max(x) AS x, count(*) OVER (ORDER BY k) AS n FROM g GROUP BY k, x))",
                &["10", "11", "11"],
            ),
        ],
    )
    .await;
}

/// DataFusion takes the first column of these results for unique, because `k` was the first one.
#[tokio::test]
async fn rows_in_the_order_of_a_count_are_sorted_again() {
    let tables = [
        "CREATE TABLE t AS SELECT value % 50 AS k, value % 7 AS x FROM range(100)",
        "CREATE VIEW top AS SELECT count(*) AS n, k FROM t GROUP BY k ORDER BY n LIMIT 99",
    ];
    check(
        &tables,
        &[
            (
                "SELECT n, k FROM top ORDER BY n, k LIMIT 3",
                &["2 0", "2 1", "2 2"],
            ),
            (
                "SELECT count(*) AS n, k, rank() OVER (ORDER BY count(*)) AS r
                    FROM t GROUP BY k ORDER BY n, k DESC LIMIT 3",
                &["2 49 1", "2 48 1", "2 47 1"],
            ),
            (
                "SELECT count(*) FROM (SELECT k, row_number() OVER (ORDER BY n, k) AS r FROM top)
                    WHERE r = k + 1",
                &["50"],
            ),
            (
                "SELECT first_value(k ORDER BY n, k), last_value(k ORDER BY n, k) FROM top",
                &["0 49"],
            ),
            (
                "SELECT n, k FROM (SELECT count(*) AS n, max(x) AS x, k FROM t GROUP BY k
                    ORDER BY n, x LIMIT 99) ORDER BY n, k LIMIT 3",
                &["2 0", "2 1", "2 2"],
            ),
        ],
    )
    .await;
}

/// These would repeat rows, or show any of several values.
#[tokio::test]
async fn columns_that_are_not_unique_are_not_accepted_as_unique() {
    let context = session_context(SessionConfig::new());
    let numbers = "CREATE TABLE t(k INT NOT NULL, x INT NOT NULL) AS VALUES (1, 10), (1, 11)";
    for table in [numbers, TABLES[1], TABLES[2]] {
        rows(&context, table).await;
    }
    for (query, expected) in [
        (
            "SELECT k, (SELECT g.x FROM g WHERE g.k = t.k) FROM t",
            // After the analyzer, only debug builds would find it.
            "plan after Analyzer\ncaused by\nError during planning: Correlated scalar subquery \
             must be aggregated to return at most one row",
        ),
        (
            "SELECT k, x FROM g GROUP BY k",
            "column \"g.x\" must appear in the GROUP BY clause",
        ),
    ] {
        let result = async { context.sql(query).await?.collect().await };
        let error: DataFusionError = result.await.unwrap_err();
        assert!(error.to_string().contains(expected), "{query}: {error}");
    }
}

/// Columns that really depend on a key do not need `GROUP BY`, and are left out of it.
#[tokio::test]
async fn unique_columns_stay_unique() {
    let config = SessionConfig::new().with_target_partitions(4);
    let ours = session_context(config.clone());
    let plain = SessionContext::new_with_config(config);
    let keys = "CREATE TABLE p(k INT PRIMARY KEY, x INT) AS VALUES (1, 10), (2, 20), (3, 20)";
    for context in [&ours, &plain] {
        for table in TABLES.iter().chain([&keys]) {
            rows(context, table).await;
        }
    }
    for (query, expected) in [
        (
            "SELECT k, most FROM u GROUP BY k ORDER BY k",
            &["-3 10", "1 11", "2 12", "null 13"][..],
        ),
        (
            "SELECT u.k, most, count(*) FROM u JOIN t ON u.k = t.k GROUP BY u.k ORDER BY u.k",
            &["-3 10 1", "1 11 3", "2 12 2"],
        ),
        (
            "SELECT k, most, count(*) FROM (SELECT u.k, u.most, t.x FROM u JOIN t ON u.k = t.k
                GROUP BY u.k, u.most, t.x) GROUP BY k ORDER BY k",
            &["-3 10 1", "1 11 2", "2 12 2"],
        ),
        (
            "SELECT k, x, count(*) FROM p GROUP BY k ORDER BY k",
            &["1 10 1", "2 20 1", "3 20 1"],
        ),
        (
            "SELECT p.k, p.x, sum(t.x) FROM p JOIN t ON p.k = t.k GROUP BY p.k ORDER BY p.k",
            &["1 10 32", "2 20 22"],
        ),
        ("SELECT count(*) FROM (SELECT DISTINCT k FROM u)", &["4"]),
        (
            "SELECT k, count(*) OVER (ORDER BY k) FROM u ORDER BY k",
            &["-3 1", "1 2", "2 3", "null 4"],
        ),
        (
            "SELECT count(*) AS n, k FROM t GROUP BY k ORDER BY n DESC, k LIMIT 2",
            &["3 1", "2 2"],
        ),
    ] {
        assert_eq!(rows(&ours, query).await, expected, "{query}");
        let query = format!("EXPLAIN {query}");
        assert_eq!(rows(&ours, &query).await, rows(&plain, &query).await);
    }
    // Here, columns that are not unique make no difference. The frame is the one of the query.
    for (query, expected) in [
        (
            "SELECT count(*) OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) AS n FROM g ORDER BY n",
            &["1", "2", "3", "4", "5"][..],
        ),
        (
            "SELECT u.k, l.x FROM u, LATERAL (SELECT x FROM g WHERE g.k = u.k) l ORDER BY u.k, l.x",
            &["-3 10", "1 10", "1 11", "2 10", "2 12"],
        ),
        (
            "SELECT k, x FROM (SELECT * FROM g WHERE x < 0) GROUP BY k, x",
            &[],
        ),
    ] {
        assert_eq!(rows(&ours, query).await, expected, "{query}");
        assert_eq!(rows(&plain, query).await, expected, "{query}");
    }
}

/// `DataFrame::aggregate` adds the columns that depend on a group. A program does not know of them.
#[tokio::test]
async fn data_frames_group_only_by_the_columns_of_the_program() {
    let context = session_context(SessionConfig::new());
    for table in TABLES {
        rows(&context, table).await;
    }
    let (t, u) = (context.table("t").await, context.table("u").await);
    let u = u.unwrap().select([col("k").alias("j")]).unwrap();
    let joined = u.join(t.unwrap(), JoinType::Inner, &["j"], &["k"], None);
    let groups = joined.unwrap().aggregate(vec![col("j"), col("x")], vec![]);
    let again = groups
        .unwrap()
        .aggregate(vec![col("j")], vec![count(lit(1)).alias("n")])
        .unwrap();
    for counts in [again.clone(), again.distinct().unwrap()] {
        let counts = counts.select([col("j"), col("n")]).unwrap();
        assert_eq!(counts.clone().count().await.unwrap(), 3);
        context.deregister_table("counts").unwrap();
        context
            .register_table("counts", counts.into_view())
            .unwrap();
        let counts = rows(&context, "SELECT * FROM counts ORDER BY j").await;
        assert_eq!(counts, ["-3 1", "1 2", "2 2"]);
    }
}
