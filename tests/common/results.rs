//! Compare the numeric queries of the SQLite benchmark outside the timer.

use arrow::array::{Float64Array, Int64Array};
use arrow::record_batch::RecordBatch;
use rusqlite::types::Value;

pub fn matches(expected: &[Vec<Value>], batches: &[RecordBatch]) -> bool {
    let mut rows = expected.iter();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let Some(values) = rows.next() else {
                return false;
            };
            if values.len() != batch.num_columns() {
                return false;
            }
            for (value, array) in values.iter().zip(batch.columns()) {
                let equal = if array.is_null(row) {
                    *value == Value::Null
                } else {
                    // The only average is over small integers whose sum fits
                    // exactly in f64. Both engines divide that sum by the count.
                    match value {
                        Value::Integer(n) => array
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .is_some_and(|a| a.value(row) == *n),
                        Value::Real(x) => array
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .is_some_and(|a| a.value(row) == *x),
                        _ => false,
                    }
                };
                if !equal {
                    return false;
                }
            }
        }
    }
    rows.next().is_none()
}
