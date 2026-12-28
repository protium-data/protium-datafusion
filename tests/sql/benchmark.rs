//! The SQLite benchmark must catch incorrect values even when row counts agree.

#[path = "../common/results.rs"]
mod results;

use std::sync::Arc;

use arrow::array::{Float64Array, Int64Array};
use arrow::record_batch::RecordBatch;
use rusqlite::types::Value::{Integer, Null, Real};

#[test]
fn the_second_group_can_have_a_wrong_average() {
    let batch = RecordBatch::try_from_iter([
        ("group", Arc::new(Int64Array::from(vec![1, 2])) as _),
        ("average", Arc::new(Float64Array::from(vec![2.0, 3.0])) as _),
    ])
    .unwrap();
    let expected = vec![vec![Integer(1), Real(2.0)], vec![Integer(2), Real(4.0)]];
    assert!(!results::matches(&expected, &[batch]));
}

#[test]
fn empty_batches_and_nulls_preserve_the_position_of_the_next_row() {
    let batch = RecordBatch::try_from_iter([(
        "count",
        Arc::new(Int64Array::from(vec![None, Some(0)])) as _,
    )])
    .unwrap();
    let batches = [batch.slice(0, 0), batch.slice(0, 1), batch.slice(1, 1)];
    assert!(results::matches(&[vec![Null], vec![Integer(0)]], &batches));
    assert!(!results::matches(&[vec![Integer(0)], vec![Null]], &batches));
    assert!(!results::matches(&[vec![Null]], &batches));
    assert!(!results::matches(&[vec![Null], vec![Real(0.0)]], &batches));
}
