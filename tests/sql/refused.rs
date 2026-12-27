//! Queries that DataFusion alone refuses, and `session_context` does not.

use datafusion::prelude::{SessionConfig, SessionContext};
use protium_datafusion::session_context;

use super::session::rows;

/// Our session, and the one of DataFusion, with the tables `t` and `u`.
pub(super) async fn sessions() -> [SessionContext; 2] {
    let config = SessionConfig::new().with_target_partitions(4);
    let sessions = [
        session_context(config.clone()),
        SessionContext::new_with_config(config),
    ];
    for session in &sessions {
        for table in [
            "CREATE TABLE t(x INT, y INT) AS VALUES (1, 4), (2, 3), (3, 2), (4, 1), (NULL, 5), (2, 2)",
            "CREATE TABLE u(a INT, b INT) AS VALUES (1, 10), (5, 20), (2, 30), (2, 40)",
        ] {
            rows(session, table).await;
        }
    }
    sessions
}

/// Checks our answers, and that DataFusion alone has none or another one. If it does not any more,
/// the code for this error in `src/session/` can go.
pub(super) async fn check(queries: &[(&str, &[&str])]) {
    let [ours, plain] = sessions().await;
    for (query, expected) in queries {
        assert_eq!(rows(&ours, query).await, *expected, "{query}");
        // Some queries are a panic in tests.
        let (plain, query) = (plain.clone(), query.to_string());
        let task = tokio::spawn(async move {
            plain.sql(&query).await.unwrap().collect().await.unwrap();
            rows(&plain, &query).await
        });
        let answer = task.await.ok();
        assert!(
            answer.is_none_or(|rows| rows != *expected),
            "DataFusion answers this query of {expected:?} rightly"
        );
    }
}

#[tokio::test]
async fn optimizations_that_fail_are_left_out() {
    check(&[
        (
            "SELECT x, count(DISTINCT x) FROM t GROUP BY x, CAST(x AS VARCHAR) ORDER BY x",
            &["1 1", "2 1", "3 1", "4 1", "null 0"],
        ),
        (
            "SELECT o, v, sum(o) OVER (ORDER BY v) AS w
                FROM (SELECT x AS o, x AS v FROM t UNION ALL SELECT a AS o, a AS v FROM u)
                WHERE o > 2 ORDER BY v, w, o",
            &["3 3 3", "4 4 7", "5 5 12"],
        ),
        (
            "SELECT more, count(*)
                FROM (SELECT CASE WHEN x > n THEN x ELSE n END AS more
                    FROM (SELECT x, count(*) AS n FROM t GROUP BY x))
                GROUP BY more ORDER BY more",
            &["1 2", "2 1", "3 1", "4 1"],
        ),
        (
            "SELECT DISTINCT b.x, a.y + u.b AS sum FROM t a CROSS JOIN t b FULL JOIN u ON b.y = u.a
                WHERE a.x IS NULL ORDER BY b.x DESC NULLS LAST, sum DESC NULLS LAST LIMIT 2",
            &["4 15", "3 45"],
        ),
        (
            "SELECT 1 AS k UNION ALL SELECT DISTINCT 2 UNION ALL SELECT 0.5 ORDER BY k",
            &["0.5", "1.0", "2.0"],
        ),
    ])
    .await;
}

#[tokio::test]
async fn both_keys_of_using_can_be_distinct() {
    check(&[(
        "SELECT DISTINCT t.x, v.x FROM t FULL JOIN (SELECT a AS x FROM u) v USING (x)
            ORDER BY t.x, v.x",
        &["1 1", "2 2", "3 null", "4 null", "null 5", "null null"],
    )])
    .await;
}

#[tokio::test]
async fn explain_shows_the_plan_that_runs() {
    let [ours, plain] = sessions().await;
    let query = "EXPLAIN SELECT o, v, sum(o) OVER (ORDER BY v) AS w
        FROM (SELECT x AS o, x AS v FROM t UNION ALL SELECT a AS o, a AS v FROM u)
        ORDER BY v, w, o";
    let shows_plan = |rows: Vec<String>| rows.iter().any(|row| row.contains("UnionExec"));
    assert!(shows_plan(rows(&ours, query).await));
    assert!(!shows_plan(rows(&plain, query).await));
}

/// Queries that DataFusion cannot run at all have its message.
#[tokio::test]
async fn the_first_error_is_the_one_that_is_shown() {
    let [ours, plain] = sessions().await;
    let query = "SELECT x FROM t WHERE x IN (SELECT a FROM u WHERE b > t.y ORDER BY b LIMIT 1)";
    let mut errors = Vec::new();
    for session in [ours, plain] {
        let result = session.sql(query).await.unwrap().collect().await;
        errors.push(result.unwrap_err().find_root().to_string());
    }
    assert!(
        errors[0].starts_with("This feature is not implemented"),
        "{}",
        errors[0]
    );
    assert_eq!(errors[0], errors[1]);
}
