//! Queries that DataFusion 56 can answer without reporting that it lost a row or a digit.

use super::session::{check, rows, sessions};
use super::statement::{ours, plain, session};

const PRICES: &str = "CREATE TABLE a(k BIGINT, price DECIMAL(12,2)) AS VALUES
    (1, '1234567.89'), (2, '1.10'), (2, '2.20')";
const EVENTS: &str = "CREATE TABLE b(k BIGINT, ts BIGINT) AS VALUES (2,1), (2,2), (3,3)";

#[tokio::test]
async fn tuple_members_compare_as_decimals() {
    check(
        &[PRICES],
        &[
            (
                "SELECT k FROM a WHERE (price,k) IN ((1234567.89,1),(1.10,2)) ORDER BY k",
                &["1", "2"],
            ),
            (
                "SELECT k FROM a WHERE (price,k) IN ((1234567.89,1),(NULL,2))",
                &["1"],
            ),
            (
                "SELECT k FROM a WHERE (k,price) NOT IN ((1,1234567.89),(2,1.10))",
                &["2"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn rounding_decimal_products_requires_an_explicit_type() {
    let [ours, plain] = sessions(&[PRICES]).await;
    for product in ["price * 0.5", "0.5 * price"] {
        let query = format!("SELECT max(round({product}, 2)) FROM a");
        assert_ne!(
            rows(&plain, &query).await,
            ["617283.95"],
            "DataFusion has no error"
        );
        let err = ours.sql(&query).await.unwrap().collect().await.unwrap_err();
        assert!(err.to_string().contains("DECIMAL"), "{err}");
    }
    assert_eq!(
        rows(
            &ours,
            "SELECT max(round(price * 0.5::decimal(2,1), 2)) FROM a"
        )
        .await,
        ["617283.95"]
    );
    assert_eq!(
        rows(&ours, "SELECT max(round(price::double * 0.5, 2)) FROM a").await,
        ["617283.94"]
    );
}

#[tokio::test]
async fn decimal_window_bounds_keep_their_scale() {
    let prices = "CREATE TABLE t(p DECIMAL(4,1)) AS VALUES ('1.0'), ('1.1'), ('1.2')";
    check(
        &[prices],
        &[
            (
                "SELECT count(*) OVER (ORDER BY p RANGE 0.15 PRECEDING) FROM t ORDER BY p",
                &["1", "2", "2"],
            ),
            (
                "SELECT count(*) OVER (ORDER BY p RANGE BETWEEN CURRENT ROW AND 0.15 FOLLOWING)
                    FROM t ORDER BY p",
                &["2", "2", "1"],
            ),
            (
                "SELECT count(*) OVER (ORDER BY p DESC RANGE BETWEEN 15e-2 PRECEDING AND
                    0.05 FOLLOWING) FROM t ORDER BY p",
                &["2", "2", "1"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn nullable_fields_in_a_recursive_union_must_not_lose_rows() {
    let [ours, plain] = sessions(&[]).await;
    let start = "WITH RECURSIVE t(a,b,c) AS (VALUES (1,NULL,2),(1,2,NULL),(1,5,6),(1,7,8)),
        r AS (SELECT * FROM t";
    let query = format!("{start} UNION SELECT * FROM r) SELECT count(*) FROM r");
    assert_ne!(rows(&plain, &query).await, ["4"], "DataFusion has no error");
    let err = ours.sql(&query).await.unwrap().collect().await.unwrap_err();
    assert!(err.to_string().contains("UNION ALL"), "{err}");
    let later = "WITH RECURSIVE r(a,b,c) AS (SELECT 0, 0 AS b, 0 AS c
        UNION SELECT t.* FROM r CROSS JOIN
            (VALUES (1,NULL,2), (1,2,NULL), (1,5,6), (1,7,8)) t(a,b,c) WHERE r.a=0)
        SELECT count(*) FROM r";
    assert_ne!(rows(&plain, later).await, ["5"], "DataFusion has no error");
    let err = ours.sql(later).await.unwrap().collect().await.unwrap_err();
    assert!(err.to_string().contains("UNION ALL"), "{err}");
    let all = format!("{start} UNION ALL SELECT * FROM r WHERE false) SELECT count(*) FROM r");
    assert_eq!(rows(&ours, &all).await, ["4"]);
}

#[tokio::test]
async fn pipe_joins_must_not_count_only_the_left_keys() {
    let ctx = session(&[PRICES, EVENTS]).await;
    for (join, count) in [("FULL", "6"), ("RIGHT", "5")] {
        let query =
            format!("SELECT * FROM a |> {join} JOIN b USING (k) |> AGGREGATE count(k) AS n");
        assert_ne!(plain(&ctx, &query).await.unwrap(), format!("n: {count}"));
        let err = ours(&ctx, &query).await.unwrap_err();
        assert!(err.to_string().contains("USING"), "{err}");
        let query = format!("SELECT count(k) AS n FROM a {join} JOIN b USING (k)");
        assert_eq!(ours(&ctx, &query).await.unwrap(), format!("n: {count}"));
    }
    let on = "FROM a |> FULL JOIN b ON a.k = b.k |> AGGREGATE count(*) AS n";
    assert_eq!(ours(&ctx, on).await.unwrap(), "n: 6");
    let inner = "FROM a |> JOIN b USING (k) |> AGGREGATE count(k) AS n";
    assert_eq!(ours(&ctx, inner).await.unwrap(), "n: 4");
}

#[tokio::test]
async fn anti_join_with_a_repeated_table_keeps_unmatched_rows() {
    let [ours, plain] = sessions(&[PRICES, EVENTS]).await;
    let query = "SELECT count(*) AS n FROM a LEFT JOIN b USING (k)
        LEFT ANTI JOIN b USING (k) WHERE a.k > 0";
    assert_ne!(rows(&plain, query).await, ["1"], "DataFusion has no error");
    assert_eq!(rows(&ours, query).await, ["1"]);
    let safe = query.replace("ANTI JOIN b", "ANTI JOIN b AS c");
    assert_eq!(rows(&ours, &safe).await, ["1"]);
}

#[tokio::test]
async fn piped_grouping_must_keep_all_group_keys() {
    let ctx = session(&[EVENTS]).await;
    let groups = "SELECT u.k, b.ts FROM (SELECT k FROM b GROUP BY k) u
        JOIN b ON u.k = b.k GROUP BY u.k, b.ts";
    let count = "|> AGGREGATE count(*) AS n GROUP BY k, ts |> AGGREGATE count(*) AS n";
    let query = format!("{groups} {count}");
    assert_ne!(plain(&ctx, &query).await.unwrap(), "n: 3");
    assert_eq!(ours(&ctx, &query).await.unwrap(), "n: 3");
    let subquery = format!("SELECT * FROM ({groups}) {count}");
    assert_eq!(ours(&ctx, &subquery).await.unwrap(), "n: 3");
}
