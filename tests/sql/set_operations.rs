//! `INTERSECT ALL`, `EXCEPT ALL` and `UNION` in recursive queries, see
//! `src/session/set_operations.rs`.
//!
//! The expected answers are those of DuckDB 2.0.1.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array, ListArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Int64Type, Schema};
use datafusion::prelude::SessionConfig;
use protium::arrow::{from_arrow_array, schema_from_arrow};
use protium::{CoderRegistry, ProtiumWriter};
use protium_datafusion::{ProtiumTableProvider, session_context};
use tempfile::NamedTempFile;

use super::session::{check, rows, sessions};

const TABLES: [&str; 3] = [
    "CREATE TABLE a(k INT, s TEXT, f DOUBLE) AS VALUES (1, 'x', 0.5), (1, 'x', 0.5), (1, 'x', 0.5),
        (2, 'y', NULL), (2, 'y', NULL), (NULL, 'z', 'NaN'), (NULL, 'z', 'NaN'), (-3, NULL, 1.0)",
    "CREATE TABLE b(k BIGINT, s TEXT, f DOUBLE) AS VALUES (1, 'x', 0.5), (2, 'y', NULL),
        (2, 'x', NULL), (NULL, 'z', 'NaN'), (4, 'x', 2.0), (4, 'x', 2.0)",
    "CREATE TABLE c AS SELECT * FROM b WHERE k > 9",
];

#[tokio::test]
async fn equal_rows_are_counted() {
    check(
        &TABLES,
        &[
            (
                "SELECT s FROM a EXCEPT ALL SELECT s FROM b ORDER BY s",
                &["y", "z", "null"],
            ),
            (
                "SELECT s FROM a INTERSECT ALL SELECT s FROM b ORDER BY s",
                &["x", "x", "x", "y", "z"],
            ),
            (
                "SELECT f FROM a EXCEPT ALL SELECT f FROM b ORDER BY f",
                &["0.5", "0.5", "1.0", "NaN"],
            ),
            (
                "SELECT f FROM a INTERSECT ALL SELECT f FROM b ORDER BY f",
                &["0.5", "NaN", "null", "null"],
            ),
            (
                "SELECT * FROM a EXCEPT ALL SELECT * FROM b ORDER BY k",
                &[
                    "-3 null 1.0",
                    "1 x 0.5",
                    "1 x 0.5",
                    "2 y null",
                    "null z NaN",
                ],
            ),
            (
                "SELECT * FROM a INTERSECT ALL SELECT * FROM b ORDER BY k",
                &["1 x 0.5", "2 y null", "null z NaN"],
            ),
        ],
    )
    .await;
    // Rows only once, and tables without rows.
    let [ours, _] = sessions(&TABLES).await;
    for (query, expected) in [
        ("SELECT s FROM a EXCEPT ALL SELECT s FROM c", 8),
        ("SELECT s FROM c EXCEPT ALL SELECT s FROM a", 0),
        ("SELECT s FROM a INTERSECT ALL SELECT s FROM c", 0),
        ("SELECT * FROM a EXCEPT ALL SELECT * FROM a", 0),
        ("SELECT * FROM a INTERSECT ALL SELECT * FROM a", 8),
        ("SELECT k FROM a WHERE k < 0 EXCEPT ALL SELECT k FROM b", 1),
    ] {
        assert_eq!(rows(&ours, query).await.len(), expected, "{query}");
    }
}

/// The result has the type of the first query, as in `INTERSECT` and `EXCEPT` of DataFusion.
#[tokio::test]
async fn both_sides_can_have_other_types() {
    check(
        &TABLES,
        &[
            (
                "SELECT k, arrow_typeof(k) FROM (SELECT k FROM a EXCEPT ALL SELECT k FROM b)
                    ORDER BY k",
                &["-3 Int32", "1 Int32", "1 Int32", "null Int32"],
            ),
            (
                "SELECT f * 2 AS f FROM a WHERE f > 0 EXCEPT ALL SELECT 1 ORDER BY f",
                &["1.0", "1.0", "2.0", "NaN", "NaN"],
            ),
            (
                "SELECT n, arrow_typeof(n) FROM (SELECT '01' AS n FROM a EXCEPT ALL
                    SELECT k FROM b) LIMIT 1",
                &["01 Utf8"],
            ),
            (
                "SELECT count(*), count(DISTINCT zip) FROM (SELECT * FROM
                    (VALUES ('007'), ('07'), ('7'), ('5')) t(zip) INTERSECT ALL
                    SELECT * FROM (VALUES (5), (7), (7)) u)",
                &["3 3"],
            ),
            (
                "SELECT count(*), min(k), max(k) FROM (SELECT '0' || (value % 2) AS k
                    FROM range(20000) EXCEPT ALL SELECT 0 FROM range(10))",
                &["19990 00 01"],
            ),
            (
                "SELECT count(*), max(day) FROM (SELECT DATE '2026-01-01' AS day FROM a
                    INTERSECT ALL SELECT TIMESTAMP '2026-01-01 00:00:00' FROM b)",
                &["6 2026-01-01"],
            ),
            (
                "SELECT NULL AS n FROM a INTERSECT ALL SELECT k FROM b",
                &["null"],
            ),
        ],
    )
    .await;
}

/// '7' and '007' are the same number, but not the same text.
#[tokio::test]
async fn values_stay_as_they_are_if_the_other_side_has_another_type() {
    let [ours, _] = sessions(&TABLES).await;
    for (query, expected) in [
        (
            "SELECT zip FROM (VALUES ('007'), ('7'), ('5')) t(zip) EXCEPT ALL
                SELECT * FROM (VALUES (5), (8)) u ORDER BY zip",
            &["007", "7"][..],
        ),
        (
            "SELECT * FROM (VALUES ('01', '1'), ('1', '01'), ('1', '1')) t(a, b) EXCEPT ALL
                SELECT 5, 5 ORDER BY a, b",
            &["01 1", "1 01", "1 1"],
        ),
        (
            "SELECT * FROM (VALUES (9007199254740993), (9007199254740992)) t(n) EXCEPT ALL
                SELECT 0.5 ORDER BY n",
            &["9007199254740992", "9007199254740993"],
        ),
    ] {
        assert_eq!(rows(&ours, query).await, expected, "{query}");
    }
}

/// The condition becomes a filter of the scan. Then DataFusion cannot apply one of its rules.
#[tokio::test]
async fn conditions_of_joins_can_use_a_set_operation() {
    let config = SessionConfig::new().with_target_partitions(4);
    let ours = session_context(config);
    let numbers = |numbers: Vec<i64>| Arc::new(Int64Array::from(numbers)) as ArrayRef;
    let columns = [
        ("k", numbers(vec![1, 1, 2, 4])),
        ("n", numbers(vec![1, 2, 2, 4])),
    ];
    let columns = RecordBatch::try_from_iter(columns).unwrap();
    let schema = schema_from_arrow(&columns.schema()).unwrap();
    let file = NamedTempFile::new().unwrap();
    let mut writer = ProtiumWriter::new(&file, schema.clone(), &CoderRegistry::default()).unwrap();
    for (spec, array) in schema.columns.iter().zip(columns.columns()) {
        let column = from_arrow_array(array, &spec.logical_type).unwrap();
        writer.write_column(&spec.name, column).unwrap();
    }
    writer.finish().unwrap();
    let table = ProtiumTableProvider::try_new(file.path()).unwrap();
    ours.register_table("t", Arc::new(table)).unwrap();
    let query = "WITH q AS (SELECT k FROM t INTERSECT ALL SELECT n FROM t)
        SELECT o.k, o.n, a.n FROM t o LEFT JOIN t a ON o.k = a.k AND a.k IN (SELECT k FROM q)
        ORDER BY 1, 2, 3";
    let expected = ["1 1 1", "1 1 2", "1 2 1", "1 2 2", "2 2 2", "4 4 4"];
    assert_eq!(rows(&ours, query).await, expected);
}

#[tokio::test]
async fn several_set_operations_follow_each_other() {
    check(
        &TABLES,
        &[
            (
                "SELECT s FROM a EXCEPT ALL SELECT s FROM b EXCEPT ALL SELECT 'y' ORDER BY s",
                &["z", "null"],
            ),
            (
                "SELECT s FROM a EXCEPT ALL SELECT s FROM b INTERSECT ALL SELECT 'x'
                    UNION ALL SELECT s FROM b ORDER BY s",
                &[
                    "x", "x", "x", "x", "x", "x", "y", "y", "y", "z", "z", "z", "null",
                ],
            ),
            (
                "(SELECT s FROM a UNION ALL SELECT s FROM b) EXCEPT ALL SELECT s FROM a ORDER BY s",
                &["x", "x", "x", "x", "y", "z"],
            ),
            (
                "SELECT s FROM a EXCEPT ALL (SELECT s FROM a EXCEPT SELECT 'x') ORDER BY s",
                &["x", "x", "x", "y", "z"],
            ),
            (
                "SELECT s FROM a EXCEPT ALL SELECT s FROM b EXCEPT SELECT 'z' ORDER BY s",
                &["y", "null"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_set_operation_can_be_in_many_places() {
    let except = "SELECT s FROM a EXCEPT ALL SELECT s FROM b";
    check(
        &TABLES,
        &[
            (
                &format!("SELECT s, count(*) FROM ({except}) GROUP BY s ORDER BY s"),
                &["y 1", "z 1", "null 1"],
            ),
            (
                &format!("{except} ORDER BY s LIMIT 2 OFFSET 1"),
                &["z", "null"],
            ),
            (
                "WITH d AS (SELECT s FROM a INTERSECT ALL SELECT s FROM b)
                    SELECT x.s, count(*) FROM d x JOIN d y ON x.s = y.s GROUP BY x.s ORDER BY x.s",
                &["x 9", "y 1", "z 1"],
            ),
            (
                &format!("SELECT s, row_number() OVER (ORDER BY s) FROM ({except}) ORDER BY s"),
                &["y 1", "z 2", "null 3"],
            ),
            (
                &format!("SELECT count(*) FROM b WHERE s IN ({except} WHERE k = 1)"),
                &["6"],
            ),
            (
                &format!(
                    "SELECT count(*) FROM a WHERE
                        (SELECT count(*) FROM ({except}) d WHERE d.s = a.s) = 1"
                ),
                &["4"],
            ),
            (
                "SELECT s FROM (SELECT s, k FROM a EXCEPT ALL SELECT s, k FROM b) WHERE k > 0
                    ORDER BY s",
                &["x", "x", "y"],
            ),
            (
                "SELECT x.s, y.s FROM a x JOIN a y ON x.k = y.k AND x.s = 'y'
                    EXCEPT ALL SELECT 'y', 'y' AS t",
                &["y y", "y y", "y y"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn rows_can_have_many_copies() {
    let [ours, _] = sessions(&[]).await;
    let numbers = |k, rows| format!("SELECT {k} AS k FROM range({rows})");
    let (three, two) = (numbers("value % 3", 30_000), numbers("value % 2", 18_000));
    let (less, more) = (numbers("1", 8192), numbers("1", 8193));
    for (query, expected) in [
        (format!("{three} EXCEPT ALL {two}"), "12000 0 2 21000"),
        (format!("{three} INTERSECT ALL {two}"), "18000 0 1 9000"),
        (format!("{more} INTERSECT ALL {less}"), "8192 1 1 8192"),
        (format!("{less} INTERSECT ALL {more}"), "8192 1 1 8192"),
        (format!("{more} INTERSECT ALL {more}"), "8193 1 1 8193"),
        (format!("{more} EXCEPT ALL {less}"), "1 1 1 1"),
        (format!("{more} EXCEPT ALL SELECT 2"), "8193 1 1 8193"),
    ] {
        let query = format!("SELECT count(*), min(k), max(k), sum(k) FROM ({query})");
        assert_eq!(rows(&ours, &query).await, [expected], "{query}");
    }
}

/// The rules are applied a second time to these queries.
#[tokio::test]
async fn views_new_tables_and_prepared_queries_are_right_too() {
    let [ours, _] = sessions(&TABLES).await;
    for statement in [
        "CREATE VIEW d AS SELECT k FROM a EXCEPT ALL SELECT k FROM b",
        "CREATE TABLE e AS SELECT k FROM a EXCEPT ALL SELECT k FROM b",
        "CREATE TABLE f AS SELECT * FROM d",
        "PREPARE g(INT) AS SELECT k FROM a EXCEPT ALL SELECT k FROM b WHERE k < $1",
    ] {
        rows(&ours, statement).await;
    }
    for query in [
        "SELECT * FROM d",
        "SELECT * FROM e",
        "SELECT * FROM f",
        "EXECUTE g(2)",
    ] {
        let mut answer = rows(&ours, query).await;
        answer.sort();
        let expected = match query {
            "EXECUTE g(2)" => vec!["-3", "1", "1", "2", "2", "null", "null"],
            _ => vec!["-3", "1", "1", "null"],
        };
        assert_eq!(answer, expected, "{query}");
    }
}

/// The result is a table with the same columns, also if they are never null.
#[tokio::test]
async fn the_schema_stays() {
    let ours = session_context(SessionConfig::new().with_target_partitions(4));
    let lists = [Some(vec![Some(1)]), Some(vec![Some(1)]), Some(vec![None])];
    let small = ListArray::from_iter_primitive::<Int32Type, _, _>(lists.clone());
    let lists = lists.map(|list| list.map(|it| it.into_iter().map(|it| it.map(i64::from))));
    let large = ListArray::from_iter_primitive::<Int64Type, _, _>(lists);
    let field = |name: &str, data_type: &DataType| Field::new(name, data_type.clone(), false);
    let batch = |columns: Vec<Arc<dyn datafusion::arrow::array::Array>>| {
        let fields = ["N", "list"].into_iter().zip(&columns);
        let fields: Vec<_> = fields
            .map(|(name, it)| field(name, it.data_type()))
            .collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    };
    let first = batch(vec![
        Arc::new(Int32Array::from(vec![5, 5, 6])),
        Arc::new(small),
    ]);
    let second = batch(vec![
        Arc::new(Int64Array::from(vec![5, 7, 8])),
        Arc::new(large),
    ]);
    let schema = first.schema();
    ours.register_batch("a", first).unwrap();
    ours.register_batch("b", second).unwrap();
    for (query, expected) in [
        (
            "SELECT * FROM a EXCEPT ALL SELECT * FROM b",
            vec!["5 [1]", "6 [null]"],
        ),
        (
            "SELECT * FROM a INTERSECT ALL SELECT * FROM b",
            vec!["5 [1]"],
        ),
        (
            "SELECT * FROM a EXCEPT ALL SELECT * FROM a WHERE \"N\" = 6",
            vec!["5 [1]", "5 [1]"],
        ),
    ] {
        let mut answer = rows(&ours, query).await;
        answer.sort();
        assert_eq!(answer, expected, "{query}");
        let result = ours.sql(query).await.unwrap();
        let plan = result.create_physical_plan().await.unwrap();
        assert_eq!(plan.schema(), schema, "{query}");
        let table = format!("CREATE OR REPLACE TABLE c AS {query}");
        rows(&ours, &table).await;
        assert_eq!(rows(&ours, "SELECT * FROM c").await.len(), expected.len());
    }
    // The methods of a DataFrame have the same plan.
    let table = |name: &'static str| ours.table(name);
    let (a, b) = (table("a").await.unwrap(), table("b").await.unwrap());
    let except = a.clone().except(b.clone()).unwrap();
    let intersect = a.intersect(b).unwrap();
    assert_eq!(except.count().await.unwrap(), 2);
    assert_eq!(intersect.count().await.unwrap(), 1);
}

/// `IS NOT DISTINCT FROM` for all columns is the join of `INTERSECT ALL` in DataFusion.
#[tokio::test]
async fn other_joins_and_set_operations_have_the_plan_of_datafusion() {
    let [ours, plain] = sessions(&TABLES).await;
    let same = "a.k IS NOT DISTINCT FROM b.k AND a.s IS NOT DISTINCT FROM b.s
        AND a.f IS NOT DISTINCT FROM b.f";
    let one = "(SELECT s FROM a) a";
    let other = "(SELECT s FROM b) b";
    let queries = [
        "SELECT * FROM a INTERSECT SELECT * FROM b".to_string(),
        "SELECT k, s FROM a EXCEPT SELECT k, s FROM b".to_string(),
        "SELECT s FROM a UNION ALL SELECT s FROM b".to_string(),
        format!("SELECT * FROM a LEFT SEMI JOIN b ON {same}"),
        format!("SELECT * FROM a LEFT ANTI JOIN b ON {same}"),
        format!("SELECT * FROM {one} LEFT SEMI JOIN {other} ON a.s IS NOT DISTINCT FROM b.s"),
        format!(
            "SELECT * FROM {one} WHERE EXISTS (SELECT 1 FROM b WHERE b.s IS NOT DISTINCT FROM a.s)"
        ),
        format!("SELECT * FROM {one} WHERE s NOT IN (SELECT s FROM b)"),
        "SELECT s FROM a EXCEPT SELECT s FROM b UNION ALL SELECT s FROM a".to_string(),
    ];
    for query in &queries {
        let explain = format!("EXPLAIN {query}");
        assert_eq!(rows(&ours, &explain).await, rows(&plain, &explain).await);
        // The rules are applied a second time to a new table and a prepared query.
        rows(&ours, &format!("CREATE OR REPLACE TABLE d AS {query}")).await;
        rows(&ours, &format!("PREPARE p AS {query}")).await;
        let (mut expected, mut table, mut prepared) = (
            rows(&plain, query).await,
            rows(&ours, "SELECT * FROM d").await,
            rows(&ours, "EXECUTE p").await,
        );
        rows(&ours, "DEALLOCATE p").await;
        expected.sort();
        table.sort();
        prepared.sort();
        assert_eq!(table, expected, "{query}");
        assert_eq!(prepared, expected, "{query}");
    }
}

#[tokio::test]
async fn a_recursive_union_that_can_lose_rows_is_an_error() {
    let tables = ["CREATE TABLE links AS SELECT * FROM
        (VALUES ('x', 'a', 'b'), ('x', 'b', 'a'), ('x', 'a', 'a')) links(net, start, stop)"];
    let [ours, plain] = sessions(&tables).await;
    let reachable = |start: &str| {
        format!(
            "WITH RECURSIVE paths AS (SELECT {start} FROM links UNION
                SELECT p.net, p.start, l.stop FROM paths p JOIN links l ON p.stop = l.start)
            SELECT count(*) FROM paths"
        )
    };
    let texts = reachable("net, start, stop");
    assert_eq!(rows(&plain, &texts).await, ["3"], "DataFusion has no error");
    let error = ours.sql(&texts).await.unwrap().collect().await.unwrap_err();
    assert!(error.to_string().contains("can lose rows"), "{error}");
    let view = |name: &str| format!("arrow_cast({name}, 'Utf8View') AS {name}");
    let views = ["net", "start", "stop"].map(view).join(", ");
    assert_eq!(rows(&ours, &reachable(&views)).await, ["4"]);

    // A text and a flag cannot change places, but two flags can.
    let query = |flag: &str| {
        format!(
            "WITH RECURSIVE r AS (SELECT * FROM (VALUES (1, {flag}, true), (1, 'y', false)) t(a, b, c)
                UNION SELECT * FROM r WHERE a > 9) SELECT count(*) FROM r"
        )
    };
    assert_eq!(rows(&ours, &query("'x'")).await, ["2"]);
    let query = query("false").replace("'y'", "true");
    let error = ours.sql(&query).await.unwrap().collect().await.unwrap_err();
    assert!(error.to_string().contains("can lose rows"), "{error}");
}
