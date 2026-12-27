//! Statements for which `create_logical_plan` is needed in a session of `session_context`.

use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::error::Result;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use protium_datafusion::{create_logical_plan, session_context};

pub(super) async fn session(tables: &[&str]) -> SessionContext {
    let context = session_context(SessionConfig::new().with_target_partitions(4));
    for table in tables {
        plain(&context, table).await.expect(table);
    }
    context
}

/// The names of the columns and the rows, for example `k x: 1 10, 2 -`. The rows of a query without
/// `ORDER BY` are sorted.
pub(super) async fn ours(context: &SessionContext, query: &str) -> Result<String> {
    let plan = create_logical_plan(&context.state(), query).await?;
    answer(context, plan, query).await
}

pub(super) async fn plain(context: &SessionContext, query: &str) -> Result<String> {
    let plan = context.state().create_logical_plan(query).await?;
    answer(context, plan, query).await
}

async fn answer(context: &SessionContext, plan: LogicalPlan, query: &str) -> Result<String> {
    let result = context.execute_logical_plan(plan).await?;
    let names = result.schema().fields().iter();
    let names: Vec<_> = names.map(|field| field.name().clone()).collect();
    let mut rows = Vec::new();
    for batch in result.collect().await? {
        let options = FormatOptions::new().with_null("-");
        let columns = batch.columns().iter();
        let columns = columns.map(|column| ArrayFormatter::try_new(column, &options).unwrap());
        let columns: Vec<_> = columns.collect();
        for row in 0..batch.num_rows() {
            let values = columns.iter().map(|column| column.value(row).to_string());
            rows.push(values.collect::<Vec<_>>().join(" "));
        }
    }
    if !query.contains("ORDER BY") {
        rows.sort();
    }
    Ok(format!("{}: {}", names.join(" "), rows.join(", ")))
}

/// Checks the answers, and that `SessionContext::sql` has others or an error. If it does not any
/// more, the code for this in `src/session/statement.rs` or `using.rs` can go.
pub(super) async fn check(context: &SessionContext, queries: &[(&str, &str)]) {
    for (query, expected) in queries {
        let answer = ours(context, query).await.expect(query);
        assert_eq!(answer, *expected, "{query}");
        let answer = plain(context, query).await;
        assert!(
            answer.is_err() || answer.unwrap() != *expected,
            "DataFusion has no error in {query}"
        );
    }
}

const TABLE: &str = "CREATE TABLE t(g INT, y INT) AS VALUES
    (1, 10), (1, 21), (2, 5), (2, 8), (3, 1)";

#[tokio::test]
async fn rows_are_in_the_order_that_a_query_asks_for() {
    let context = session(&[TABLE]).await;
    let queries = [
        // The key is the number of a calculation.
        (
            "SELECT g, 2 * g FROM t GROUP BY g ORDER BY 2 DESC",
            "g Int64(2) * t.g: 3 6, 2 4, 1 2",
        ),
        (
            "SELECT g, sum(y) / count(*) FROM t GROUP BY g ORDER BY 2, 1 LIMIT 2",
            "g sum(t.y) / count(*): 3 1, 2 6",
        ),
        (
            "SELECT max(n) AS m FROM
                (SELECT g, g + 1, count(*) AS n FROM t GROUP BY g ORDER BY 2 DESC LIMIT 1)",
            "m: 1",
        ),
        // A column has the name of one that the key uses.
        (
            "SELECT -y AS y FROM t ORDER BY -y",
            "y: -21, -10, -8, -5, -1",
        ),
        (
            "SELECT g, sum(y) AS y FROM t GROUP BY g ORDER BY sum(y)",
            "g y: 3 1, 2 13, 1 31",
        ),
        (
            "SELECT y > 9 AS y, avg(y) AS m FROM t GROUP BY 1 ORDER BY avg(y) DESC",
            "y m: true 15.5, false 4.666666666666667",
        ),
        (
            "SELECT -y AS y, row_number() OVER (ORDER BY y) AS n FROM t
                ORDER BY row_number() OVER (ORDER BY y) DESC LIMIT 2",
            "y n: -21 5, -10 4",
        ),
        (
            "SELECT g, sum(y) AS y, sum(y) / count(*) FROM t GROUP BY g ORDER BY 3 DESC",
            "g y sum(t.y) / count(*): 1 31 15, 2 13 6, 3 1 1",
        ),
        (
            "SELECT g, sum(y) AS y FROM t GROUP BY g ORDER BY abs(sum(y) - 12), g LIMIT 2",
            "g y: 2 13, 3 1",
        ),
        // Its two queries need different changes.
        (
            "SELECT * FROM (SELECT g, sum(y) AS y FROM t GROUP BY g ORDER BY sum(y) LIMIT 1)
                UNION ALL SELECT * FROM (SELECT g, 2 * g FROM t GROUP BY g ORDER BY 2 DESC LIMIT 1)
                ORDER BY y",
            "g y: 3 1, 3 6",
        ),
    ];
    check(&context, &queries).await;

    // These need no change.
    for (query, expected) in [
        (
            "SELECT g, count(*) AS n FROM t GROUP BY g ORDER BY 2 DESC, 1",
            "g n: 1 2, 2 2, 3 1",
        ),
        (
            "SELECT g, count(*) AS n FROM t GROUP BY g ORDER BY sum(y) DESC",
            "g n: 1 2, 2 2, 3 1",
        ),
        (
            "SELECT y AS old, 10 - y AS y FROM t ORDER BY y",
            "old y: 21 -11, 10 0, 8 2, 5 5, 1 9",
        ),
        (
            "SELECT DISTINCT ON (g) g, -y AS n FROM t ORDER BY g, -y",
            "g n: 1 -21, 2 -8, 3 -1",
        ),
    ] {
        for answer in [ours(&context, query).await, plain(&context, query).await] {
            assert_eq!(answer.expect(query), expected, "{query}");
        }
    }
    // It must not call `random` again for the order.
    let query = "SELECT value, random() FROM range(100) GROUP BY value ORDER BY 2";
    let answer = ours(&context, query).await.expect(query);
    let (_, rows) = answer.split_once(": ").unwrap();
    let values = rows.split([' ', ',']).filter(|it| it.contains("0."));
    let values: Vec<f64> = values.map(|value| value.parse().unwrap()).collect();
    assert!(values.is_sorted() && values.len() > 90, "{answer}");
}

#[tokio::test]
async fn no_part_of_a_statement_is_ignored() {
    let context = session(&[TABLE]).await;
    let all = "g y: 1 10, 1 21, 2 5, 2 8, 3 1";
    check(&context, &[("FROM t", all)]).await;
    for clause in [
        "PREWHERE g > 1",
        "CONNECT BY g = y",
        "GROUP BY g, y WITH ROLLUP",
        "GROUP BY g, y GROUPING SETS ((g), (y))",
    ] {
        for query in [
            format!("SELECT * FROM t {clause}"),
            format!("SELECT count(*) FROM (SELECT * FROM t {clause})"),
            format!("SELECT * FROM t UNION ALL SELECT * FROM t {clause}"),
            format!("EXPLAIN SELECT * FROM t {clause}"),
        ] {
            let error = ours(&context, &query).await.expect_err(&query).to_string();
            assert!(error.contains("is not supported"), "{query}: {error}");
        }
    }
}
