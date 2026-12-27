//! Sorts and limits next to window functions and joins.

use datafusion::prelude::SessionConfig;
use protium_datafusion::session_context;

use super::session::{check, rows};

const PRICES: &str = "CREATE TABLE prices(price INT, place INT) AS VALUES
    (5, NULL), (9, 2), (1, NULL), (7, 1)";

#[tokio::test]
async fn running_aggregates_are_sorted_if_the_query_asks_for_it() {
    let running = "SELECT price, max(nullif(price, 1)) OVER (ORDER BY price) AS m FROM prices";
    let moving = "SELECT price, max(price) OVER (ORDER BY price DESC
        ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS m FROM prices";
    check(
        &[PRICES],
        &[
            (
                &format!("{running} ORDER BY m, price"),
                &["5 5", "7 7", "9 9", "1 null"],
            ),
            (&format!("{running} ORDER BY m LIMIT 1"), &["5 5"]),
            (
                &format!("SELECT m FROM ({moving}) ORDER BY m"),
                &["5", "7", "9", "9"],
            ),
            (
                &format!("SELECT m, row_number() OVER (ORDER BY m) FROM ({moving})"),
                &["5 1", "7 2", "9 3", "9 4"],
            ),
            (
                "SELECT count(*) OVER (PARTITION BY price > 5 ORDER BY price
                    ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS c FROM prices ORDER BY c",
                &["1", "1", "2", "2"],
            ),
        ],
    )
    .await;

    // With one thread, the groups come from the order of the rows.
    let session = session_context(SessionConfig::new().with_target_partitions(1));
    let query = "SELECT c, count(*) FROM
        (SELECT count(*) OVER (PARTITION BY value % 500 ORDER BY value
            ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS c FROM range(9000))
        GROUP BY c ORDER BY c";
    let expected = ["1 500", "2 500", "3 500", "4 7500"];
    assert_eq!(rows(&session, query).await, expected);
}

#[tokio::test]
async fn joins_of_sorted_rows_are_sorted_by_the_columns_of_both() {
    let tables = [
        "CREATE TABLE customers(id INT, revenue INT) AS VALUES (1, 100), (2, 300), (3, 200)",
        "CREATE TABLE orders(customer INT, amount INT) AS VALUES
            (1, 50), (2, 50), (3, 50), (1, 40), (3, 30), (2, 20)",
        "CREATE VIEW a AS SELECT id, row_number() OVER (ORDER BY revenue DESC) AS n FROM customers",
        "CREATE VIEW b AS SELECT customer, rank() OVER (ORDER BY amount DESC) AS place FROM orders",
    ];
    check(
        &tables,
        &[
            (
                "SELECT place, n, id FROM b JOIN a ON id = customer ORDER BY place, n",
                &["1 1 2", "1 2 3", "1 3 1", "4 3 1", "5 2 3", "6 1 2"],
            ),
            (
                "SELECT place, n, id FROM b JOIN a ON id = customer ORDER BY place, n LIMIT 1",
                &["1 1 2"],
            ),
            (
                "SELECT id, row_number() OVER (ORDER BY place, n) FROM b JOIN a ON id = customer",
                &["2 1", "3 2", "1 3", "1 4", "3 5", "2 6"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn totals_count_all_rows_if_there_is_a_limit() {
    let parts = "CREATE VIEW parts AS SELECT 1 AS g UNION ALL SELECT 2 UNION ALL SELECT 3";
    check(
        &[parts],
        &[
            (
                "SELECT g, count(*) OVER (PARTITION BY g), count(*) OVER () FROM parts
                    ORDER BY g LIMIT 1",
                &["1 1 3"],
            ),
            (
                "SELECT g, count(*) OVER (PARTITION BY g), sum(g) OVER () FROM parts
                    ORDER BY g LIMIT 1 OFFSET 1",
                &["2 1 6"],
            ),
        ],
    )
    .await;
}

/// A sort with a limit keeps only the best rows in memory.
#[tokio::test]
async fn sorts_above_window_functions_keep_their_limit() {
    let session = session_context(SessionConfig::new().with_target_partitions(4));
    let table = "CREATE TABLE t AS SELECT value % 7 AS g, value AS x FROM range(100)";
    rows(&session, table).await;
    for query in [
        "SELECT g, x, count(*) OVER () AS total FROM t ORDER BY x DESC LIMIT 3",
        "SELECT g, x, row_number() OVER (PARTITION BY g ORDER BY x) AS n FROM t
            ORDER BY x DESC LIMIT 3",
        "SELECT * FROM (SELECT g, x, max(x) OVER (PARTITION BY g ORDER BY x) AS m FROM t)
            WHERE m > 5 ORDER BY x DESC LIMIT 3",
    ] {
        let plan = rows(&session, &format!("EXPLAIN {query}")).await.join("\n");
        assert!(plan.contains("TopK(fetch=3)"), "{plan}");
    }
}
