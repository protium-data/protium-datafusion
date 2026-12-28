//! Functions that change the values of a query before it compares them.

use std::sync::{Arc, LazyLock};

use ::datafusion::arrow::array::PrimitiveArray;
use ::datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, DurationNanosecondType, Float64Type, IntervalMonthDayNano,
    IntervalMonthDayNanoType, IntervalUnit, TimeUnit,
};
use ::datafusion::common::cast::{as_boolean_array, as_primitive_array};
use ::datafusion::common::{ScalarValue, exec_err, internal_err};
use ::datafusion::error::Result as DfResult;
use ::datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarUDF, Volatility, cast, create_udf, lit,
};

const INTERVAL: DataType = DataType::Interval(IntervalUnit::MonthDayNano);

/// The length of an interval. As in PostgreSQL and DuckDB, a month has 30 days.
pub(super) fn length(interval: Expr, kind: &DataType) -> Expr {
    static LENGTH: LazyLock<ScalarUDF> = LazyLock::new(|| {
        create_udf(
            "length_of_interval",
            vec![INTERVAL],
            DataType::Duration(TimeUnit::Nanosecond),
            Volatility::Immutable,
            Arc::new(|args| match args {
                [intervals] => change_all::<IntervalMonthDayNanoType, DurationNanosecondType>(
                    intervals,
                    nanoseconds,
                ),
                _ => internal_err!("length_of_interval needs one interval"),
            }),
        )
    });
    let interval = match *kind == INTERVAL {
        true => interval,
        false => cast(interval, INTERVAL),
    };
    LENGTH.call(vec![interval])
}

fn nanoseconds(interval: IntervalMonthDayNano) -> i64 {
    let days = i64::from(interval.months) * 30 + i64::from(interval.days);
    let length = days.saturating_mul(24 * 3_600_000_000_000);
    length.saturating_add(interval.nanoseconds)
}

/// The numbers that calculations should give, see [`round`].
pub(super) fn rounded(numbers: Expr, places: i32) -> Expr {
    static ROUNDED: LazyLock<ScalarUDF> = LazyLock::new(|| {
        create_udf(
            "round_to_15_digits",
            vec![DataType::Float64, DataType::Int32],
            DataType::Float64,
            Volatility::Immutable,
            Arc::new(|args| match args {
                [
                    numbers,
                    ColumnarValue::Scalar(ScalarValue::Int32(Some(places))),
                ] => change_all::<Float64Type, Float64Type>(numbers, |it| round(it, *places)),
                _ => internal_err!("round_to_15_digits needs a number of places"),
            }),
        )
    });
    ROUNDED.call(vec![numbers, lit(places)])
}

/// The number that a calculation should give: as a float, 0.06 + 0.01 is 0.06999999999999999, and
/// with 15 digits it is 0.07.
///
/// A number stays as it is if it does not have so many decimal places with 15 digits.
pub(super) fn round(number: f64, places: i32) -> f64 {
    let size = number.abs().log10().floor();
    // It is infinite for 0.
    if !size.is_finite() {
        return number;
    }
    match 14 - size as i32 {
        with_15_digits if with_15_digits < places => number,
        // The powers of ten up to this one have no error.
        with_15_digits @ 0..=22 => {
            let power = 10_f64.powi(with_15_digits);
            (number * power).round() / power
        }
        _ => format!("{number:.14e}").parse().unwrap_or(number),
    }
}

fn change_all<From: ArrowPrimitiveType, To: ArrowPrimitiveType>(
    values: &ColumnarValue,
    change: impl Fn(From::Native) -> To::Native,
) -> DfResult<ColumnarValue> {
    let array = values.to_array(1)?;
    let changed: PrimitiveArray<To> = as_primitive_array::<From>(&array)?.unary(change);
    Ok(match values {
        ColumnarValue::Scalar(_) => {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&changed, 0)?)
        }
        ColumnarValue::Array(_) => ColumnarValue::Array(Arc::new(changed)),
    })
}

/// The check must run before recursive UNION removes duplicates. Mark it volatile
/// so the optimizer cannot move it out of the recursion.
pub(super) fn require_non_null(has_null: Expr) -> Expr {
    static CHECK: LazyLock<ScalarUDF> = LazyLock::new(|| {
        create_udf(
            "check_recursive_union",
            vec![DataType::Boolean],
            DataType::Boolean,
            Volatility::Volatile,
            Arc::new(|args| {
                let found = match args {
                    [ColumnarValue::Array(values)] => as_boolean_array(values)?.true_count() > 0,
                    [ColumnarValue::Scalar(ScalarValue::Boolean(Some(found)))] => *found,
                    _ => return internal_err!("Expected a boolean for recursive UNION"),
                };
                if found {
                    return exec_err!(
                        "UNION in a recursive query can lose rows with nulls. \
                         Use UNION ALL only if the recursion stops without removing duplicates"
                    );
                }
                Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
            }),
        )
    });
    CHECK.call(vec![has_null])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calculated_numbers_lose_their_errors() {
        for (calculated, number) in [
            (0.06 + 0.01, 0.07),
            (0.1 + 0.2, 0.3),
            (0.1 * 1.1, 0.11),
            (-0.1 * 1.1, -0.11),
            (1.1 * 1.1 * 1e9, 1.21e9),
            (7e-9 * 1.1, 7.7e-9),
            (1.1e-30 * 3.0, 3.3e-30),
        ] {
            assert_ne!(calculated, number);
            assert_eq!(round(calculated, 2), number);
        }
    }

    #[test]
    fn other_numbers_stay() {
        for number in [
            0.0,
            -0.0,
            1.0,
            0.07,
            99999.99,
            1234567890123.45,
            1e-300,
            f64::MAX,
            f64::NEG_INFINITY,
        ] {
            assert_eq!(round(number, 2).to_bits(), number.to_bits(), "{number}");
        }
        assert!(round(f64::NAN, 2).is_nan());
        // These have more than 15 digits, and the decimals next to them can have them too.
        assert_eq!(round(1234567890123456.8, 2), 1234567890123456.8);
        assert_eq!(round(0.12345678901234567, 17), 0.12345678901234567);
        assert_eq!(round(0.12345678901234567, 4), 0.123456789012346);
    }
}
