//! Joins with `USING` and `NATURAL`, for which queries need `create_logical_plan`.
//!
//! The expected answers are those of DuckDB 2.0.1, except for the places of the columns of `*`.

use datafusion::prelude::SessionConfig;
use protium_datafusion::session_context;

use super::statement::{check, ours, plain, session};

const TABLES: [&str; 7] = [
    "CREATE TABLE a(x INT, k INT, s TEXT) AS VALUES (10, 1, 'p'), (20, 2, 'q'), (30, NULL, 'r')",
    "CREATE TABLE b(k BIGINT, y INT, s TEXT)
        AS VALUES (2, 200, 't'), (3, 300, 'u'), (NULL, 400, 'v')",
    "CREATE TABLE c(k INT, z INT) AS VALUES (1, 1000), (3, 3000), (6, 6000)",
    "CREATE TABLE d(l INT, q INT) AS VALUES (1, 1), (3, 2), (3, 3)",
    "CREATE TABLE m(k INT, j INT, v INT) AS VALUES (1, 1, 100), (1, 2, 200), (2, 1, 300)",
    "CREATE TABLE n(j INT, k INT, w INT) AS VALUES (1, 1, 11), (2, 2, 22), (NULL, 1, 33)",
    "CREATE TABLE z AS SELECT * FROM a",
];

#[tokio::test]
async fn a_name_without_a_table_is_the_merged_column() {
    let context = session(&TABLES).await;
    let queries = [
        (
            "SELECT k, x, y FROM a FULL JOIN b USING (k)",
            "k x y: - - 400, - 30 -, 1 10 -, 2 20 200, 3 - 300",
        ),
        (
            "SELECT k, x, y FROM a RIGHT JOIN b USING (k)",
            "k x y: - - 400, 2 20 200, 3 - 300",
        ),
        (
            "SELECT k, a.k AS l, b.k AS r FROM a FULL JOIN b USING (k)",
            "k l r: - - -, - - -, 1 1 -, 2 2 2, 3 - 3",
        ),
        (
            "SELECT k, x, z FROM a NATURAL FULL JOIN c",
            "k x z: - 30 -, 1 10 1000, 2 20 -, 3 - 3000, 6 - 6000",
        ),
        (
            "SELECT k, j, v, w FROM m FULL JOIN n USING (k, j)",
            "k j v w: 1 - - 33, 1 1 100 11, 1 2 200 -, 2 1 300 -, 2 2 - 22",
        ),
        (
            "SELECT k + 1 AS n FROM a FULL JOIN b USING (k) WHERE k = 3",
            "n: 4",
        ),
        (
            "SELECT x, y FROM a JOIN b USING (k) WHERE k = 2",
            "x y: 20 200",
        ),
        (
            "SELECT k, count(*) AS n FROM a FULL JOIN b USING (k) GROUP BY k HAVING k > 1",
            "k n: 2 1, 3 1",
        ),
        (
            "SELECT count(k) AS n, sum(k) AS t FROM a FULL JOIN b USING (k)",
            "n t: 3 6",
        ),
        (
            "SELECT DISTINCT k FROM a RIGHT JOIN b USING (k)",
            "k: -, 2, 3",
        ),
        (
            "SELECT x, y FROM a FULL JOIN b USING (k) QUALIFY count(*) OVER (PARTITION BY k) = 1",
            "x y: - 300, 10 -, 20 200",
        ),
        (
            "SELECT x, y FROM a RIGHT JOIN b USING (k) ORDER BY k DESC NULLS LAST",
            "x y: - 300, 20 200, - 400",
        ),
        (
            "SELECT x, y, q FROM a FULL JOIN b USING (k) JOIN d ON k = l",
            "x y q: - 300 2, - 300 3, 10 - 1",
        ),
        ("SELECT max(k) FROM a FULL JOIN b USING (k)", "max(k): 3"),
        (
            "SELECT * FROM (SELECT x, k + 1, y FROM a RIGHT JOIN b USING (k)) t",
            "x k + Int64(1) y: - - 400, - 4 300, 20 3 200",
        ),
        // DuckDB needs a cast here.
        (
            "SELECT k, t, u FROM (SELECT DATE '2026-01-05' AS k, 1 AS t) a
                FULL JOIN (SELECT '2026-01-06' AS k, 2 AS u) b USING (k)",
            "k t u: 2026-01-05 1 -, 2026-01-06 - 2",
        ),
    ];
    check(&context, &queries).await;
}

/// DataFusion shows the column of the table whose name is the first in the alphabet, also after a
/// `LEFT JOIN`.
#[tokio::test]
async fn a_star_has_the_merged_column_once() {
    let context = session(&TABLES).await;
    let queries = [
        (
            "SELECT * FROM a FULL JOIN c USING (k)",
            "x k s z: - 3 - 3000, - 6 - 6000, 10 1 p 1000, 20 2 q -, 30 - r -",
        ),
        (
            "SELECT * FROM a RIGHT JOIN c USING (k)",
            "x k s z: - 3 - 3000, - 6 - 6000, 10 1 p 1000",
        ),
        (
            "SELECT * FROM z LEFT JOIN c USING (k)",
            "x k s z: 10 1 p 1000, 20 2 q -, 30 - r -",
        ),
        (
            "SELECT * FROM m NATURAL FULL JOIN n",
            "k j v w: 1 - - 33, 1 1 100 11, 1 2 200 -, 2 1 300 -, 2 2 - 22",
        ),
        (
            "SELECT * FROM z LEFT JOIN c USING (k) LEFT JOIN b USING (k) WHERE k = 1",
            "x k s z y s: 10 1 p 1000 - -",
        ),
        (
            "SELECT * FROM (a FULL JOIN c USING (k)) AS t",
            "x k s z: - 3 - 3000, - 6 - 6000, 10 1 p 1000, 20 2 q -, 30 - r -",
        ),
        (
            "SELECT * FROM a RIGHT JOIN c USING (k) CROSS JOIN d",
            "x k s z l q: - 3 - 3000 1 1, - 3 - 3000 3 2, - 3 - 3000 3 3, - 6 - 6000 1 1,\
             \x20- 6 - 6000 3 2, - 6 - 6000 3 3, 10 1 p 1000 1 1, 10 1 p 1000 3 2, 10 1 p 1000 3 3",
        ),
        // This is not the merged column.
        (
            "SELECT * FROM a FULL JOIN b USING (k) JOIN c ON y = z / 10",
            "x k s y s k z: - 3 - 300 u 3 3000",
        ),
    ];
    check(&context, &queries).await;
}

/// `SessionContext::sql` finds `k` in `k + 1`, but not in these.
#[tokio::test]
async fn calculations_have_the_merged_column() {
    let context = session(&TABLES).await;
    let queries = [
        (
            "SELECT -k AS n, x FROM a FULL JOIN b USING (k) ORDER BY -k, x",
            "n x: -3 -, -2 20, -1 10, - 30, - -",
        ),
        ("SELECT -k FROM a JOIN m USING (k)", "(- k): -1, -1, -2"),
        (
            "SELECT sum(x * -k) AS n FROM a LEFT JOIN b USING (k)",
            "n: -50",
        ),
        (
            "SELECT k, count(*) AS n FROM a JOIN m USING (k) GROUP BY k HAVING -k < -1",
            "k n: 2 1",
        ),
        (
            "SELECT s || '!' AS n, NOT (k > 1) AS o FROM a JOIN z USING (s, k)",
            "n o: p! true, q! false",
        ),
        (
            "WITH t AS (SELECT -k AS n FROM a JOIN c USING (k)) SELECT * FROM t",
            "n: -1",
        ),
    ];
    check(&context, &queries).await;
}

/// With `a.k` in the result, `SessionContext::sql` takes it for `k` in these.
#[tokio::test]
async fn columns_of_the_result_are_not_the_merged_column() {
    let context = session(&TABLES).await;
    let queries = [
        (
            "SELECT a.k, count(k) AS n FROM a FULL JOIN c USING (k) GROUP BY a.k HAVING count(k) > 0
                ORDER BY sum(k)",
            "k n: 1 1, 2 1, - 2",
        ),
        (
            "SELECT c.k, x FROM a LEFT JOIN c USING (k) WHERE x < 30 ORDER BY -(k + 0)",
            "k x: - 20, 1 10",
        ),
        (
            "SELECT a.*, z FROM a FULL JOIN c USING (k) ORDER BY abs(k - 3), z",
            "x k s z: - - - 3000, 20 2 q -, 10 1 p 1000, - - - 6000, 30 - r -",
        ),
        (
            "SELECT a.k, z FROM a FULL JOIN c USING (k) QUALIFY max(k) OVER () = 6",
            "k z: - -, - 3000, - 6000, 1 1000, 2 -",
        ),
    ];
    check(&context, &queries).await;
    // They are the same here.
    let query = "SELECT a.k, count(*) AS n FROM a LEFT JOIN m USING (k) GROUP BY a.k HAVING k > 0
        ORDER BY k + 0";
    assert_eq!(ours(&context, query).await.unwrap(), "k n: 1 2, 2 1");
}

/// A semi or anti join has the columns of one table only, and its condition stays there, also if the
/// other table has the same name.
#[tokio::test]
async fn semi_and_anti_joins_keep_their_condition() {
    let context = session(&TABLES).await;
    for (query, expected) in [
        (
            "SELECT * FROM a LEFT SEMI JOIN (SELECT k FROM a WHERE x > 10) USING (k)",
            "x k s: 20 2 q",
        ),
        (
            "SELECT * FROM a LEFT ANTI JOIN (SELECT k FROM a WHERE x > 10) USING (k)",
            "x k s: 10 1 p, 30 - r",
        ),
        (
            "SELECT * FROM (SELECT k FROM a WHERE x > 10) RIGHT ANTI JOIN a USING (k)",
            "x k s: 10 1 p, 30 - r",
        ),
        (
            "SELECT count(*) AS n FROM a NATURAL LEFT ANTI JOIN (SELECT k FROM a WHERE x > 10)",
            "n: 2",
        ),
        (
            "SELECT k, x FROM a LEFT SEMI JOIN c USING (k) WHERE k < 3",
            "k x: 1 10",
        ),
    ] {
        for answer in [ours(&context, query).await, plain(&context, query).await] {
            assert_eq!(answer.expect(query), expected, "{query}");
        }
    }
    let queries = [
        (
            "SELECT k, x, y FROM a FULL JOIN b USING (k) LEFT ANTI JOIN c USING (k)",
            "k x y: - - 400, - 30 -, 2 20 200",
        ),
        (
            "SELECT k, z FROM a FULL JOIN b USING (k) RIGHT SEMI JOIN c USING (k) WHERE k > 1",
            "k z: 3 3000",
        ),
        (
            "SELECT k, x, y FROM a LEFT SEMI JOIN (SELECT k FROM a WHERE x < 30) USING (k)
                FULL JOIN b USING (k) WHERE k > 0",
            "k x y: 1 10 -, 2 20 200, 3 - 300",
        ),
    ];
    check(&context, &queries).await;
}

#[tokio::test]
async fn queries_in_queries_have_the_merged_column() {
    let context = session(&TABLES).await;
    let queries = [
        (
            "WITH t AS (SELECT k, y FROM a FULL JOIN b USING (k))
                SELECT k, y, z FROM t JOIN c USING (k)",
            "k y z: 1 - 1000, 3 300 3000",
        ),
        (
            "SELECT k FROM a FULL JOIN b USING (k) UNION ALL SELECT k FROM c",
            "k: -, -, 1, 1, 2, 3, 3, 6",
        ),
        (
            "SELECT l, (SELECT count(*) FROM a FULL JOIN b USING (k) WHERE k = l) AS n FROM d",
            "l n: 1 1, 3 1, 3 1",
        ),
        // DataFusion takes the `k` outside of the subquery, also with an `INNER JOIN`.
        (
            "SELECT k FROM c WHERE EXISTS (SELECT 1 FROM a JOIN c AS t USING (k) WHERE k = c.k)",
            "k: 1",
        ),
        (
            "SELECT k, (SELECT max(k) FROM a JOIN b USING (k)) AS m FROM c",
            "k m: 1 2, 3 2, 6 2",
        ),
        (
            "SELECT k FROM c WHERE k IN (SELECT k FROM a FULL JOIN b USING (k) WHERE k > 1)",
            "k: 3",
        ),
        (
            "SELECT k FROM c WHERE k = (SELECT k FROM a FULL JOIN b USING (k) ORDER BY k LIMIT 1)",
            "k: 1",
        ),
        (
            "SELECT c.k, x FROM c CROSS JOIN LATERAL
                (SELECT x FROM a LEFT JOIN b USING (k) WHERE k = c.k - 2)",
            "k x: 3 10",
        ),
    ];
    check(&context, &queries).await;

    // `k` and `a.k` are the same here.
    for (query, expected) in [
        (
            "SELECT l, (SELECT k FROM a JOIN m USING (k) WHERE v > 200 GROUP BY a.k) AS f FROM d",
            "l f: 1 2, 3 2, 3 2",
        ),
        (
            "SELECT l FROM d WHERE l IN (SELECT a.k FROM a JOIN m USING (k) GROUP BY k)",
            "l: 1",
        ),
    ] {
        for answer in [ours(&context, query).await, plain(&context, query).await] {
            assert_eq!(answer.expect(query), expected, "{query}");
        }
    }
}

/// All kinds of joins of three tables give the same as with `ON` and `coalesce`.
#[tokio::test]
async fn joins_of_three_tables_are_like_joins_with_conditions() {
    // With duplicates, nulls, and keys that one, two or all tables have.
    let context = session(&[
        "CREATE TABLE a AS SELECT value AS x, nullif(value % 5, 4) - 1 AS k FROM range(7)",
        "CREATE TABLE b AS SELECT nullif(value % 6, 5)::INT AS k, value AS y FROM range(8)",
        "CREATE TABLE c AS SELECT nullif(value % 4, 3) * 2 AS k, value AS z FROM range(5)",
    ])
    .await;
    let merged = |kind: &str, left: &str, right: &str| match kind {
        "FULL" => format!("coalesce({left}, {right})"),
        "RIGHT" => right.to_string(),
        _ => left.to_string(),
    };
    let kinds = ["INNER", "LEFT", "RIGHT", "FULL"];
    let pairs = kinds.map(|first| kinds.map(|second| (first, second)));
    for (first, second) in pairs.into_iter().flatten() {
        let ab = merged(first, "a.k", "b.k");
        let left = (
            format!("a {first} JOIN b USING (k) {second} JOIN c USING (k)"),
            format!("a {first} JOIN b ON a.k = b.k {second} JOIN c ON {ab} = c.k"),
            merged(second, &ab, "c.k"),
        );
        let right = (
            format!("c {second} JOIN (a {first} JOIN b USING (k)) USING (k)"),
            format!("c {second} JOIN (a {first} JOIN b ON a.k = b.k) ON c.k = {ab}"),
            merged(second, "c.k", &ab),
        );
        for (tables, same, k) in [left, right] {
            let columns = "a.k AS a, b.k AS b, c.k AS c, x, y, z";
            for (query, expected) in [
                (
                    format!("SELECT k, {columns} FROM {tables} WHERE k IS NULL OR k <> 2"),
                    format!("SELECT {k} AS k, {columns} FROM {same} WHERE {k} IS NULL OR {k} <> 2"),
                ),
                (
                    format!("SELECT k, count(x) AS n FROM {tables} GROUP BY k HAVING k < 3"),
                    format!(
                        "SELECT {k} AS k, count(x) AS n FROM {same} GROUP BY {k} HAVING {k} < 3"
                    ),
                ),
                (
                    format!("SELECT k, x, y, z FROM (SELECT * FROM {tables}) t"),
                    format!("SELECT {k} AS k, x, y, z FROM {same}"),
                ),
            ] {
                let expected = plain(&context, &expected).await.expect(&expected);
                let answer = ours(&context, &query).await.expect(&query);
                assert_eq!(answer, expected, "{query}");
            }
        }
    }
}

#[tokio::test]
async fn other_statements_have_the_merged_column() {
    let context = session(&TABLES).await;
    let query = "SELECT k, x, y FROM a FULL JOIN b USING (k)";
    let expected = "k x y: - - 400, - 30 -, 1 10 -, 2 20 200, 3 - 300";
    for (statement, result) in [
        (format!("CREATE TABLE t AS {query}"), "SELECT * FROM t"),
        (format!("CREATE VIEW v AS {query}"), "SELECT * FROM v"),
        (format!("PREPARE p AS {query}"), "EXECUTE p"),
    ] {
        ours(&context, &statement).await.expect(&statement);
        let answer = plain(&context, result).await.unwrap();
        assert_eq!(answer, expected, "{statement}");
    }
    let view = context.table_provider("v").await.unwrap();
    let text = "CREATE VIEW v AS SELECT k, x, y FROM a FULL JOIN b USING(k)";
    assert_eq!(view.get_table_definition(), Some(text));
}

#[tokio::test]
async fn names_can_have_capital_letters() {
    let context = session(&TABLES).await;
    let query = "SELECT K, A.X FROM A RIGHT JOIN b USING (K) WHERE K > 2";
    assert_eq!(ours(&context, query).await.unwrap(), "k x: 3 -");

    let option = "datafusion.sql_parser.enable_ident_normalization";
    let context = session_context(SessionConfig::new().set_bool(option, false));
    for table in [
        "CREATE TABLE A(Id INT, x INT) AS VALUES (1, 10)",
        "CREATE TABLE a(Id INT, id INT) AS VALUES (2, 20)",
    ] {
        plain(&context, table).await.unwrap();
    }
    let query = "SELECT Id, id, x FROM A FULL JOIN a USING (Id) WHERE Id < 3";
    let answer = ours(&context, query).await.unwrap();
    assert_eq!(answer, "Id id x: 1 - 10, 2 20 -");
}

#[tokio::test]
async fn names_with_several_meanings_are_errors() {
    let context = session(&TABLES).await;
    for (query, message) in [
        (
            "SELECT k FROM a FULL JOIN b USING (k) CROSS JOIN c",
            "Ambiguous reference",
        ),
        (
            "SELECT x FROM a FULL JOIN b USING (k) CROSS JOIN c WHERE k = 1",
            "Ambiguous reference",
        ),
        (
            "SELECT x FROM a FULL JOIN b USING (k) JOIN c ON k = c.k",
            "Ambiguous reference",
        ),
        (
            "SELECT z FROM c WHERE EXISTS (SELECT 1 FROM a JOIN b USING (k), c AS t WHERE k = c.k)",
            "Ambiguous reference",
        ),
        (
            "SELECT k FROM m FULL JOIN n USING (j)",
            "Ambiguous reference",
        ),
        (
            "SELECT * FROM (SELECT b.k, a.k FROM a FULL JOIN b USING (k)) WHERE k = 1",
            "Ambiguous reference",
        ),
        (
            "SELECT DISTINCT k FROM a FULL JOIN b USING (k) ORDER BY a.k",
            "must appear in select list",
        ),
        ("SELECT q FROM a NATURAL FULL JOIN b", "No field named q"),
    ] {
        let error = ours(&context, query).await.expect_err(query).to_string();
        assert!(error.contains(message), "{query}: {error}");
    }
}

/// A time without a time zone is one in the time zone of the session, as in the join.
#[tokio::test]
async fn times_have_the_time_zone_of_the_session() {
    let context = session(&[
        "SET datafusion.execution.time_zone = '+08:00'",
        "CREATE TABLE a AS SELECT arrow_cast('2026-01-01T09:00:00', 'Timestamp(s)') AS k",
        "CREATE TABLE b AS SELECT arrow_cast('2026-01-01T00:00:00Z', 'Timestamp(s, \"UTC\")') AS k",
    ])
    .await;
    let query = "SELECT k FROM a FULL JOIN b USING (k)";
    let expected = "k: 2026-01-01T08:00:00+08:00, 2026-01-01T09:00:00+08:00";
    assert_eq!(ours(&context, query).await.unwrap(), expected);
}

/// Only the queries that need it have another plan, and all others are as fast as before.
#[tokio::test]
async fn other_queries_have_the_plan_of_datafusion() {
    let context = session(&TABLES).await;
    for query in [
        "SELECT a.k, b.k FROM a FULL JOIN b USING (k)",
        "SELECT x FROM a FULL JOIN b USING (k) WHERE b.k IS NULL",
        "SELECT b.k, count(*) AS n FROM a RIGHT JOIN b USING (k) GROUP BY b.k",
        "SELECT coalesce(a.k, b.k) AS k, x FROM a FULL JOIN b ON a.k = b.k ORDER BY k, x",
        "SELECT k, x, y FROM a JOIN b USING (k)",
        "SELECT k, x, y FROM z LEFT JOIN b USING (k)",
        "SELECT * FROM a LEFT JOIN b USING (k)",
        "SELECT * FROM z JOIN b USING (k)",
        "SELECT * FROM a JOIN b USING (k) JOIN c USING (k)",
        "SELECT DISTINCT * FROM z JOIN b USING (k) ORDER BY b.k, x",
        "SELECT k, count(*) AS n FROM a LEFT JOIN b USING (k)
            GROUP BY k HAVING k > 1 ORDER BY k LIMIT 2",
        "SELECT x FROM a NATURAL JOIN c ORDER BY k",
        "SELECT a.k, b.k FROM (SELECT a.*, b.* FROM a FULL JOIN b USING (k))",
    ] {
        let query = format!("EXPLAIN {query}");
        let expected = plain(&context, &query).await.expect(&query);
        let answer = ours(&context, &query).await.expect(&query);
        assert_eq!(answer, expected, "{query}");
    }
}
