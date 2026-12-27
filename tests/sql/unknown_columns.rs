//! Files as later versions may write them: a column that this version cannot read must not hide
//! the others, and must never be taken for something else.
//!
//! The core library also tests these schema changes without SQL.

use std::path::Path;
use std::sync::Arc;

use datafusion::prelude::SessionContext;
use protium_datafusion::ProtiumTableProvider;

const ROWS: i64 = 1000;

/// What is new in the column "new" of `tests/files/unknown-<i>.protium`: only its encodings or
/// also its type, and what errors say.
const FILES: [(bool, &str); 8] = [
    (true, "shiny"),
    (true, "Bytes"),
    (true, "expects 1"),
    (false, "ipv6"),
    (false, "bf16"),
    (false, "picos"),
    (false, "ipv6"),
    (false, "i64"),
];

#[tokio::test]
async fn sql_works_around_a_column_that_is_not_known() {
    for (i, (known, reason)) in FILES.into_iter().enumerate() {
        let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/files");
        let path = folder.join(format!("unknown-{i}.protium"));
        let table = ProtiumTableProvider::try_new(&path).unwrap();
        let context = SessionContext::new();
        context.register_table("t", Arc::new(table)).unwrap();
        let run = async |query: &str| context.sql(query).await?.collect().await;
        let query = "SELECT count(*), max(number) FROM t WHERE text = 'east'";
        assert_eq!(run(query).await.unwrap()[0].num_rows(), 1, "{i}");
        // What the footer does not answer is an error. Above all, a column of an unknown
        // type must not be taken for one without values.
        for (query, answer) in [
            ("SELECT * FROM t", None),
            ("SELECT count(DISTINCT new) FROM t", None),
            ("SELECT count(new) FROM t", known.then_some(ROWS)),
            (
                "SELECT count(*) FROM t WHERE new IS NULL",
                known.then_some(0),
            ),
        ] {
            match (run(query).await, answer) {
                (Err(error), _) => {
                    let error = error.to_string();
                    assert!(error.contains(reason), "{i}: {query}: {error}");
                }
                (Ok(result), Some(count)) => {
                    let counts = result[0].column(0).to_data();
                    assert_eq!(counts.buffer::<i64>(0)[0], count, "{i}: {query}");
                }
                (Ok(_), None) => panic!("{i}: {query} has a result"),
            }
        }
    }
}
