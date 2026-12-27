//! Subqueries that DataFusion alone refuses or answers wrongly, and `session_context` does not.

use super::refused::{check, sessions};
use super::session::rows;

#[tokio::test]
async fn in_accepts_aggregates_of_aggregates() {
    check(&[
        (
            "SELECT x FROM t WHERE x IN (SELECT max(n) FROM (SELECT count(*) AS n FROM u))",
            &["4"],
        ),
        (
            "SELECT x FROM t WHERE x NOT IN (SELECT max(n) FROM (SELECT count(*) AS n FROM u))
                ORDER BY x",
            &["1", "2", "2", "3"],
        ),
        (
            "SELECT x, x IN (SELECT max(n) FROM (SELECT count(*) AS n FROM u)) FROM t ORDER BY x, y",
            &["1 false", "2 false", "2 false", "3 false", "4 true", "null null"],
        ),
        (
            "SELECT x FROM t WHERE x IN (SELECT min(a) FROM u UNION SELECT 2) ORDER BY x",
            &["1", "2", "2"],
        ),
        (
            "SELECT x FROM t WHERE x IN (SELECT max(a) FROM u WHERE a IN
                (SELECT max(n) - 2 FROM (SELECT count(*) AS n FROM u)))",
            &["2", "2"],
        ),
        // Only a part of the subquery uses a column from outside.
        (
            "SELECT x, y FROM t WHERE x IN
                (SELECT max(a + n) FROM u, (SELECT count(*) - 4 AS n FROM u) WHERE a = t.x)
                ORDER BY x, y",
            &["1 4", "2 2", "2 3"],
        ),
    ])
    .await;
}

#[tokio::test]
async fn lateral_joins_with_an_aggregate_have_the_right_rows() {
    check(&[
        (
            "SELECT t.x, s.a, s.n FROM t, LATERAL (SELECT * FROM
                (SELECT a FROM u WHERE a = t.x), (SELECT count(*) AS n FROM u) z) s ORDER BY 1, 2",
            &["1 1 4", "2 2 4", "2 2 4", "2 2 4", "2 2 4"],
        ),
        (
            "SELECT t.x, s.a, s.n FROM t, LATERAL (SELECT * FROM
                (SELECT a FROM u WHERE a = t.x), (SELECT count(*) AS n FROM t) z) s ORDER BY 1, 2",
            &["1 1 6", "2 2 6", "2 2 6", "2 2 6", "2 2 6"],
        ),
        (
            "SELECT t.x, s.a, s.n FROM t LEFT JOIN LATERAL (SELECT * FROM
                (SELECT a FROM u WHERE a = t.x), (SELECT count(*) AS n FROM u) z) s ON true
                WHERE t.x IS NULL OR t.x < 4 ORDER BY 1, 2",
            &[
                "1 1 4",
                "2 2 4",
                "2 2 4",
                "2 2 4",
                "2 2 4",
                "3 null null",
                "null null null",
            ],
        ),
    ])
    .await;
}

#[tokio::test]
async fn columns_with_the_same_name_are_told_apart() {
    check(&[
        (
            "SELECT x FROM t WHERE x IN (SELECT v.a FROM u, (SELECT 4 AS a) v WHERE u.a = t.x)",
            &[],
        ),
        (
            "SELECT x FROM t WHERE x NOT IN (SELECT v.a FROM u, (SELECT 4 AS a) v WHERE u.a = t.x)
                ORDER BY x",
            &["1", "2", "2", "3", "4", "null"],
        ),
        (
            "SELECT x FROM t WHERE EXISTS
                (SELECT v.a FROM u, (SELECT 4 AS a) v WHERE u.a = t.x AND v.a = t.y)",
            &["1"],
        ),
        (
            "SELECT t.x, s.b FROM t, LATERAL
                (SELECT v.b FROM u, (SELECT 7 AS b) v WHERE u.b = t.x * 10) s ORDER BY t.x",
            &["1 7", "2 7", "2 7", "3 7", "4 7"],
        ),
        (
            "SELECT t.x, s.b FROM t LEFT JOIN LATERAL
                (SELECT z.b FROM (SELECT b FROM u WHERE a = t.y) z, (SELECT a FROM u) w
                    WHERE w.a = t.x) s ON true
                WHERE t.x < 3 ORDER BY t.y, s.b",
            &["2 30", "2 30", "2 40", "2 40", "2 null", "1 null"],
        ),
        (
            "SELECT x, (SELECT count(z.b) FROM (SELECT b FROM u WHERE a + 1 = t.x) z, u) FROM t
                ORDER BY x, y",
            &["1 0", "2 4", "2 4", "3 8", "4 0", "null 0"],
        ),
    ])
    .await;
}

#[tokio::test]
async fn in_compares_every_column_with_its_own() {
    let tables = [
        "CREATE TABLE a(k BIGINT) AS VALUES (1), (2), (3)",
        "CREATE TABLE b(k BIGINT) AS VALUES (2), (3), (9)",
    ];
    let pairs = "(SELECT a.k, b.k FROM a JOIN b ON a.k = b.k - 1)";
    super::session::check(
        &tables,
        &[
            (
                &format!("SELECT k FROM a WHERE (k, k + 1) IN {pairs} ORDER BY k"),
                &["1", "2"],
            ),
            (
                &format!("SELECT k FROM a WHERE (k, k + 1) NOT IN {pairs}"),
                &["3"],
            ),
            (
                &format!("SELECT k FROM a WHERE k IN (SELECT k FROM b WHERE (k, k + 1) IN {pairs})"),
                &["2"],
            ),
            (
                &format!("SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE (1, b.k) IN {pairs}) AND k > 2"),
                &["3"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_subquery_has_one_result_if_its_condition_converts_a_column() {
    check(&[
        (
            "SELECT x, (SELECT count(*) FROM u WHERE a % 2 = t.y % 2) FROM t WHERE x < 3
                ORDER BY x, y",
            &["1 2", "2 2", "2 2"],
        ),
        (
            "SELECT x, (SELECT sum(b) FROM u WHERE b % 20 = t.y * 5) FROM t ORDER BY x, y",
            &["1 null", "2 40", "2 null", "3 40", "4 null", "null null"],
        ),
        // Without an error, but with several rows for one of `t`.
        (
            "SELECT x, (SELECT count(*) FROM u WHERE a::boolean = (t.y > 2)) FROM t ORDER BY x, y",
            &["1 4", "2 0", "2 4", "3 0", "4 0", "null 4"],
        ),
    ])
    .await;
}

#[tokio::test]
async fn a_total_has_a_row_also_if_there_is_nothing_to_count() {
    check(&[
        (
            "SELECT x FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE a::bigint = t.x)
                ORDER BY x",
            &["1", "2", "2", "3", "4", "null"],
        ),
        (
            "SELECT x FROM t WHERE NOT EXISTS
                (SELECT * FROM (SELECT max(b) FROM u WHERE a > t.x) z)",
            &[],
        ),
        (
            "SELECT EXISTS (SELECT count(*) FROM u WHERE a = t.x + 1) FROM t WHERE x = 3",
            &["true"],
        ),
        (
            "SELECT x, y FROM t WHERE x - 3 IN (SELECT count(*) FROM u WHERE a = t.x)",
            &["3 2"],
        ),
        (
            "SELECT x, y FROM t WHERE y NOT IN (SELECT max(b) FROM u WHERE a = t.x) ORDER BY x, y",
            &["1 4", "2 2", "2 3"],
        ),
        (
            "SELECT x, x IN (SELECT max(b) / 10 FROM u WHERE a = t.x) AS found FROM t
                ORDER BY x, y",
            &[
                "1 true",
                "2 false",
                "2 false",
                "3 null",
                "4 null",
                "null null",
            ],
        ),
        (
            "SELECT x, y FROM t WHERE x > ALL (SELECT count(*) FROM u WHERE a = t.x) ORDER BY x",
            &["3 2", "4 1"],
        ),
        (
            "SELECT x, x > ANY (SELECT count(*) FROM u WHERE a = t.x) FROM t ORDER BY x, y",
            &[
                "1 false",
                "2 false",
                "2 false",
                "3 true",
                "4 true",
                "null null",
            ],
        ),
        // In a subquery, too.
        (
            "SELECT a, b FROM u WHERE EXISTS (SELECT 1 FROM t WHERE x = u.a AND
                EXISTS (SELECT count(*) FROM u v WHERE v.a::bigint = t.y)) ORDER BY b",
            &["1 10", "2 30", "2 40"],
        ),
    ])
    .await;
}

#[tokio::test]
async fn conditions_after_having_can_use_columns_from_outside() {
    let having = "FROM u WHERE a = t.x HAVING count(*) < t.y";
    let exists = |not| {
        format!("SELECT x, y FROM t WHERE {not} EXISTS (SELECT count(*) {having}) ORDER BY x, y")
    };
    let [with, without] = [exists(""), exists("NOT")];
    let value = format!("SELECT x, y, (SELECT count(*) {having}) FROM t ORDER BY x, y");
    let is_in = format!("SELECT x, 0 IN (SELECT count(*) {having}) FROM t ORDER BY x, y");
    check(&[
        (&with, &["1 4", "2 3", "3 2", "4 1", "null 5"]),
        (&without, &["2 2"]),
        (
            &value,
            &["1 4 1", "2 2 null", "2 3 2", "3 2 0", "4 1 0", "null 5 0"],
        ),
        (
            &is_in,
            &[
                "1 false",
                "2 false",
                "2 false",
                "3 true",
                "4 true",
                "null true",
            ],
        ),
        (
            "SELECT x, (SELECT m FROM (SELECT count(*) AS n, max(b) AS m FROM u WHERE a = t.x
                HAVING count(*) < 2) z WHERE z.n < t.y) FROM t ORDER BY x, y",
            &["1 10", "2 null", "2 null", "3 null", "4 null", "null null"],
        ),
    ])
    .await;
}

#[tokio::test]
async fn conditions_after_having_are_not_forgotten() {
    check(&[
        (
            "SELECT x, (SELECT max(b) FROM u WHERE a = t.x HAVING count(*) < 2) FROM t
                ORDER BY x, y",
            &["1 10", "2 null", "2 null", "3 null", "4 null", "null null"],
        ),
        (
            "SELECT x FROM t WHERE 50 >
                (SELECT max(b) FROM u WHERE a = t.x HAVING count(*) < 2)",
            &["1"],
        ),
        (
            "SELECT x FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE a = t.x
                HAVING count(*) < (SELECT count(*) - 2 FROM u)) ORDER BY x",
            &["1", "3", "4", "null"],
        ),
        (
            "SELECT x FROM t WHERE EXISTS (SELECT 1 FROM u WHERE a = t.x
                HAVING count(*) < (SELECT max(v.y) FROM t v WHERE v.x = t.x)) ORDER BY x",
            &["1", "2", "2", "3", "4"],
        ),
    ])
    .await;
}

#[tokio::test]
async fn lateral_joins_keep_the_condition_after_on() {
    // The other optimizations have to change these subqueries first.
    check(&[
        (
            "SELECT t.x, s.n FROM t LEFT JOIN LATERAL
                (SELECT count(*) AS n FROM
                    (SELECT b, row_number() OVER (ORDER BY b) AS row FROM u WHERE a = t.x) z) s
                ON t.x = s.n ORDER BY t.x, t.y",
            &["1 1", "2 2", "2 2", "3 null", "4 null", "null null"],
        ),
        (
            "SELECT t.x, s.a FROM t LEFT JOIN LATERAL
                (SELECT v.a FROM u v LEFT JOIN (SELECT a, b FROM u WHERE a = t.x) z ON v.b = z.b
                    WHERE z.a > 0) s
                ON t.y = s.a ORDER BY t.x, t.y, s.a",
            &[
                "1 null",
                "2 2",
                "2 2",
                "2 null",
                "3 null",
                "4 null",
                "null null",
            ],
        ),
    ])
    .await;
}

#[tokio::test]
async fn conditions_on_a_partition_can_come_after_its_window_functions() {
    check(&[
        (
            "SELECT t.x, s.a, s.b FROM t, LATERAL (SELECT a, b FROM
                (SELECT a, b, row_number() OVER (PARTITION BY a ORDER BY b) AS i FROM u
                    WHERE a > t.x) z WHERE i = 1) s
                ORDER BY t.x, t.y, s.a",
            &["1 2 30", "1 5 20", "2 5 20", "2 5 20", "3 5 20", "4 5 20"],
        ),
        (
            "SELECT t.x, s.n FROM t, LATERAL (SELECT n FROM
                (SELECT count(*) OVER (PARTITION BY a, b) AS n, sum(b) OVER (PARTITION BY a) AS m
                    FROM u WHERE a % 4 > t.x) z) s",
            &["1 1", "1 1"],
        ),
    ])
    .await;
}

/// DataFusion leaves one of them for another rule.
#[tokio::test]
async fn a_query_can_have_several_subqueries() {
    let queries: [(&str, &[&str]); 6] = [
        (
            "SELECT x, y, 100.0 * (SELECT sum(b) FROM u WHERE u.a = t.x AND u.b > 10)
                / (SELECT sum(b) FROM u) AS share FROM t ORDER BY x, y",
            &[
                "1 4 null",
                "2 2 70.0",
                "2 3 70.0",
                "3 2 null",
                "4 1 null",
                "null 5 null",
            ],
        ),
        (
            "SELECT x, coalesce((SELECT max(b) FROM u WHERE a = t.x AND b < 40),
                (SELECT max(b) FROM u)) FROM t ORDER BY x, y",
            &["1 10", "2 30", "2 30", "3 40", "4 40", "null 40"],
        ),
        (
            "SELECT x, y FROM t WHERE EXISTS (SELECT 1 FROM u WHERE a = t.x)
                AND y < (SELECT max(b) / 10 FROM u WHERE a = t.x AND b < 40)",
            &["2 2"],
        ),
        (
            "SELECT x, y FROM t WHERE y > (SELECT min(a) FROM u)
                AND EXISTS (SELECT 1 FROM u v JOIN u w ON v.a = w.a WHERE v.a = t.x) ORDER BY x, y",
            &["1 4", "2 2", "2 3"],
        ),
        (
            "SELECT x FROM t WHERE x NOT IN (SELECT a FROM u WHERE b > 10)
                AND y > (SELECT count(*) FROM u WHERE a = t.x AND b > 10) ORDER BY x",
            &["1", "3", "4"],
        ),
        (
            "SELECT x, y IN (SELECT a FROM u WHERE b > t.x * 10),
                y > (SELECT avg(a) FROM u WHERE a = t.x AND b < 40) FROM t WHERE x < 4 ORDER BY x, y",
            &["1 false true", "2 true false", "2 false true", "3 true null"],
        ),
    ];
    let [ours, _] = sessions().await;
    for (query, expected) in queries {
        assert_eq!(rows(&ours, query).await, *expected, "{query}");
    }
}

/// The rule fails until the condition that is always false is gone.
#[tokio::test]
async fn a_rule_gets_a_subquery_again_when_it_is_simpler() {
    let subquery = "FROM (SELECT count(*) AS n, count(DISTINCT b) AS m FROM u) q
        CROSS JOIN (SELECT a FROM u WHERE t.x >= b AND a BETWEEN 3 AND 2 GROUP BY a) r
        WHERE q.m = t.x AND q.m <> 3";
    let values = format!("SELECT x, (SELECT sum(q.n) {subquery}) FROM t WHERE x < 3 ORDER BY x");
    let rest =
        format!("SELECT x FROM t WHERE NOT EXISTS (SELECT 1 {subquery}) AND x > 2 ORDER BY x");
    let [ours, _] = sessions().await;
    assert_eq!(rows(&ours, &values).await, ["1 null", "2 null", "2 null"]);
    assert_eq!(rows(&ours, &rest).await, ["3", "4"]);
}

#[tokio::test]
async fn a_subquery_can_have_set_operations() {
    let queries: [(&str, &[&str]); 4] = [
        (
            "SELECT x, y FROM t WHERE EXISTS
                (SELECT a, b FROM u v WHERE v.a > t.x EXCEPT SELECT a, b FROM u WHERE a = 5)",
            &["1 4"],
        ),
        (
            "SELECT x, y FROM t WHERE x IN
                (SELECT a FROM u v WHERE v.a >= t.y INTERSECT SELECT a FROM u WHERE b > 10)",
            &["2 2"],
        ),
        (
            "SELECT x, y FROM t WHERE NOT EXISTS
                (SELECT a FROM u v WHERE v.a <> t.x EXCEPT SELECT a FROM u WHERE b > 30)
                ORDER BY x, y",
            &["null 5"],
        ),
        (
            "SELECT x, y FROM t WHERE EXISTS
                (SELECT a FROM u v WHERE v.a = t.x INTERSECT ALL SELECT a FROM u WHERE b = 10)",
            &["1 4"],
        ),
    ];
    let [ours, _] = sessions().await;
    for (query, expected) in queries {
        assert_eq!(rows(&ours, query).await, *expected, "{query}");
    }
}

/// The other types of errors must not cost queries that DataFusion answers.
#[tokio::test]
async fn queries_with_equal_names_and_a_harmless_condition_have_an_answer() {
    let queries: [(&str, &[&str]); 5] = [
        (
            "SELECT x, y FROM t WHERE x IN (SELECT n FROM
                (SELECT a, count(*) OVER (PARTITION BY a) AS n FROM u WHERE a >= t.x) z)
                ORDER BY x, y",
            &["1 4", "2 2", "2 3"],
        ),
        (
            "SELECT x, y FROM t WHERE x IN (SELECT n FROM (SELECT a, count(*) OVER
                (PARTITION BY a) AS n FROM u WHERE a % 3 IS NOT DISTINCT FROM t.x) z)
                ORDER BY x, y",
            &["1 4", "2 2", "2 3"],
        ),
        (
            "SELECT t.x, s.n FROM t, LATERAL (SELECT DISTINCT a AS n FROM u WHERE a >= t.x) s
                WHERE t.x > 1 ORDER BY t.x, t.y, s.n",
            &["2 2", "2 5", "2 2", "2 5", "3 5", "4 5"],
        ),
        (
            "SELECT t.x, s.n FROM t, LATERAL
                (SELECT DISTINCT 7 AS n FROM u WHERE a = t.x AND a < t.y) s ORDER BY t.x, t.y",
            &["1 7", "2 7"],
        ),
        (
            "SELECT x, y FROM t WHERE (x, y) IN (SELECT a, b / 10 + 3 FROM u,
                (SELECT count(*) AS n FROM u) z WHERE n > 1)",
            &["1 4"],
        ),
    ];
    let [ours, _] = sessions().await;
    for (query, expected) in queries {
        assert_eq!(rows(&ours, query).await, *expected, "{query}");
    }
}

/// Neither DataFusion nor we can do these. If that changes, the answers have to be checked.
#[tokio::test]
async fn subqueries_that_no_join_can_replace_are_an_error() {
    let [ours, plain] = sessions().await;
    let wrong_answers = [
        "SELECT t.x, s.max FROM t, LATERAL
            (SELECT max(b) AS max FROM u WHERE a = t.x HAVING count(*) > 1) s",
        "SELECT t.x, s.n FROM t LEFT JOIN LATERAL
            (SELECT count(*) AS n FROM u WHERE a = t.x HAVING count(*) < t.y) s ON true",
        "SELECT t.x, s.odd FROM t, LATERAL (SELECT DISTINCT a % 2 AS odd FROM u WHERE a < t.y) s",
    ];
    for query in wrong_answers {
        rows(&plain, query).await;
    }
    let refused = [
        // The second `w` is not the first one.
        "SELECT w.x FROM t w WHERE EXISTS (SELECT 1 FROM (SELECT count(*) AS x FROM u
            WHERE a = w.x) w WHERE w.x < (SELECT max(v.y) FROM t v WHERE v.x = w.x))",
        // The condition does not hold for the rows of `v` without a partner.
        "SELECT x FROM t WHERE NOT EXISTS (SELECT 1 FROM u v LEFT JOIN
            (SELECT a, b FROM u WHERE a = t.x) z ON v.b = z.b)",
        "SELECT x FROM t WHERE NOT EXISTS (SELECT 1 FROM
            (SELECT a, b FROM u WHERE a = t.x) z RIGHT JOIN u v ON v.b = z.b)",
        "SELECT x FROM t WHERE NOT EXISTS (SELECT 1 FROM u v FULL JOIN
            (SELECT a, b FROM u WHERE a = t.x) z ON v.b = z.b)",
        // Several groups of `a` belong to one row of `t`.
        "SELECT x FROM t WHERE x IN (SELECT count(*) FROM u WHERE a < t.y GROUP BY a % 2)",
        "SELECT x, (SELECT count(*) FROM (SELECT DISTINCT a % 2 FROM u WHERE a < t.y) z) FROM t",
        "SELECT x FROM t WHERE x IN (SELECT count(*) FROM u WHERE a < t.y)",
        // The condition removes rows of a partition.
        "SELECT x FROM t WHERE x IN (SELECT n FROM (SELECT b, count(*) OVER (PARTITION BY a) AS n
            FROM u WHERE b > t.y) z)",
        "SELECT x FROM t WHERE x IN (SELECT n FROM (SELECT count(*) OVER (PARTITION BY a) AS n,
            sum(b) OVER (PARTITION BY b) FROM u WHERE a > t.y) z)",
    ];
    for query in wrong_answers.iter().chain(&refused) {
        let result = ours.sql(query).await.unwrap().collect().await;
        assert!(result.is_err(), "{query}");
    }
}

#[tokio::test]
async fn other_subqueries_have_the_plan_of_datafusion() {
    let [ours, plain] = sessions().await;
    for query in [
        "SELECT x FROM t WHERE x IN (SELECT a FROM u)",
        "SELECT x FROM t WHERE x NOT IN (SELECT a FROM u WHERE b > 10)",
        "SELECT x, x IN (SELECT a FROM u) FROM t",
        "SELECT x FROM t WHERE x IN (SELECT max(a) FROM u GROUP BY b) OR y = 5",
        "SELECT x FROM t WHERE x IN (SELECT a FROM u WHERE b > t.y)",
        "SELECT x FROM t WHERE x IN (SELECT count(*) FROM u)",
        "SELECT x FROM t WHERE (x, y) IN (SELECT a, b FROM u)",
        "SELECT x FROM t WHERE x = ANY (SELECT a FROM u WHERE b > t.y)",
        "SELECT x FROM t WHERE EXISTS (SELECT 1 FROM u WHERE a = t.x AND b > 10)",
        "SELECT x FROM t WHERE NOT EXISTS (SELECT * FROM u JOIN t s ON s.x = u.a WHERE a = t.x)",
        "SELECT x FROM t WHERE y > (SELECT count(*) FROM u WHERE a = t.x)",
        "SELECT t.x, s.n FROM t, LATERAL (SELECT count(*) AS n FROM u WHERE a = t.x) s",
        "SELECT t.x, s.a FROM t LEFT JOIN LATERAL (SELECT a FROM u WHERE a = t.x) s ON true",
    ] {
        let query = format!("EXPLAIN {query}");
        // The names of subqueries end with different numbers.
        let plan = async |session| {
            let plan = rows(session, &query).await.join("\n");
            plan.replace(|c: char| c.is_ascii_digit(), "")
        };
        assert_eq!(plan(&ours).await, plan(&plain).await, "{query}");
    }
}
