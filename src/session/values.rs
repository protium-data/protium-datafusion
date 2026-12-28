//! Values that DataFusion 56 takes for others.
//!
//! - It reads `99999.99` as a 64-bit float, and makes the decimal 99999.990000000005240 of it.
//! - It compares the days of two intervals before their hours, so 100 hours are less than
//!   `INTERVAL '1 day'`.
//! - In `shipped - ordered > 3` the 3 are days, but it compares them with a duration and fails.
//! - In `ORDER BY day RANGE BETWEEN 7 PRECEDING AND CURRENT ROW` it takes the 7 for months.
//! - It replaces `path ~ 'C:\\'` by a `LIKE` in which the backslash has another meaning.

use std::sync::Arc;
use std::{iter, mem};

use ::datafusion::arrow::datatypes::DataType;
use ::datafusion::common::config::ConfigOptions;
use ::datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use ::datafusion::common::{DFSchema, ScalarValue, plan_err};
use ::datafusion::error::Result as DfResult;
use ::datafusion::logical_expr::expr::{InList, ScalarFunction, WindowFunction};
use ::datafusion::logical_expr::expr_rewriter::NamePreserver;
use ::datafusion::logical_expr::simplify::SimplifyContext;
use ::datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use ::datafusion::logical_expr::utils::merge_schema;
use ::datafusion::logical_expr::{
    Between, BinaryExpr, Case, Cast, Expr, ExprSchemable, LogicalPlan, Operator, TryCast,
    WindowFrameBound, WindowFrameUnits, cast, lit,
};
use ::datafusion::optimizer::AnalyzerRule;
use ::datafusion::optimizer::simplify_expressions::ExprSimplifier;

use super::functions::{length, round, rounded};

/// Gives the values in a query the meaning that they have there. It has to come before the rule
/// that makes the types of two values equal.
#[derive(Debug)]
pub(super) struct RightValues;

impl AnalyzerRule for RightValues {
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        rewrite(plan, |expression, schema| {
            Ok(match expression {
                Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                    Operator::Eq
                    | Operator::NotEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom => compare(vec![left, right], schema, true)?,
                    Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
                        compare(vec![left, right], schema, false)?
                    }
                    Operator::RegexMatch
                    | Operator::RegexIMatch
                    | Operator::RegexNotMatch
                    | Operator::RegexNotIMatch => keep_backslashes(right),
                    _ => false,
                },
                Expr::Between(Between {
                    expr, low, high, ..
                }) => compare(vec![expr, low, high], schema, false)?,
                Expr::InList(InList { expr, list, .. }) => {
                    let tuple = matches!(expr.as_ref(), Expr::ScalarFunction(call)
                        if call.func.name() == "struct");
                    let values = iter::once(expr.as_mut()).chain(list).collect();
                    if tuple {
                        compare_fields(values, schema)?
                    } else {
                        compare(values, schema, true)?
                    }
                }
                Expr::Case(Case {
                    expr: Some(expr),
                    when_then_expr,
                    ..
                }) => {
                    let whens = when_then_expr.iter_mut().map(|(when, _)| when.as_mut());
                    let values = iter::once(expr.as_mut()).chain(whens);
                    compare(values.collect(), schema, true)?
                }
                Expr::ScalarFunction(call) if call.func.name() == "round" => {
                    check_product(call, schema)?;
                    false
                }
                Expr::ScalarFunction(call) if call.func.name() == "regexp_like" => {
                    call.args.get_mut(1).is_some_and(keep_backslashes)
                }
                Expr::ScalarFunction(call) if call.args.iter().any(is_float) => {
                    convert_arguments(call, schema)
                }
                Expr::WindowFunction(window) => range_bounds(window, schema)?,
                _ => false,
            })
        })
    }

    fn name(&self) -> &str {
        "right_values"
    }
}

/// Corrects how values become other ones. It comes after the rule that converts them to the type
/// of each other.
#[derive(Debug)]
pub(super) struct RightConversions;

impl AnalyzerRule for RightConversions {
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        rewrite(plan, |expression, schema| {
            Ok(match expression {
                Expr::BinaryExpr(BinaryExpr {
                    left,
                    op: Operator::Minus,
                    right,
                }) if is_date(&left.get_type(schema)?) && is_date(&right.get_type(schema)?) => {
                    for date in [left, right] {
                        let day = cast(mem::take(date.as_mut()), DataType::Date32);
                        **date = cast(cast(day, DataType::Int32), DataType::Int64);
                    }
                    true
                }
                Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field })
                    if needs_text(expr, field.data_type())
                        && expr.get_type(schema)?.is_floating() =>
                {
                    **expr = cast(mem::take(expr.as_mut()), DataType::Utf8);
                    true
                }
                _ => false,
            })
        })
    }

    fn name(&self) -> &str {
        "right_conversions"
    }
}

/// Whether to make a decimal of the text of a float, and not of the float times a power of ten,
/// which has wrong digits. That is slower, but few columns become decimals with so many places.
fn needs_text(value: &Expr, decimal: &DataType) -> bool {
    decimal_digits(decimal).is_some_and(|(_, after)| is_float(value) || after >= 7)
}

/// Adds the conversions of the numbers in `coalesce(price, 99999.99)`. DataFusion would do them at
/// once, and [`RightConversions`] could not correct them.
fn convert_arguments(call: &mut ScalarFunction, schema: &DFSchema) -> bool {
    let fields = call.args.iter().map(|value| Ok(value.to_field(schema)?.1));
    let fields = fields.collect::<DfResult<Vec<_>>>();
    let Ok(fields) = fields.and_then(|fields| fields_with_udf(&fields, call.func.as_ref())) else {
        // DataFusion tells what is wrong.
        return false;
    };
    let mut changed = false;
    for (value, field) in call.args.iter_mut().zip(fields) {
        if is_float(value) && field.data_type().is_decimal() {
            *value = cast(mem::take(value), field.data_type().clone());
            changed = true;
        }
    }
    changed
}

/// Whether it is a number in the query with a point, an exponent or 20 digits.
fn is_float(value: &Expr) -> bool {
    matches!(value, Expr::Literal(ScalarValue::Float64(_), _))
}

/// Changes the expressions of a query with a function that tells whether it has changed one. The
/// columns keep their names.
fn rewrite(
    plan: LogicalPlan,
    change: impl Fn(&mut Expr, &DFSchema) -> DfResult<bool>,
) -> DfResult<LogicalPlan> {
    let plan = plan.transform_up_with_subqueries(|part| {
        let mut is_needed = false;
        part.apply_expressions(|expression| {
            is_needed |= !matches!(expression, Expr::Column(_));
            Ok(TreeNodeRecursion::Continue)
        })?;
        if !is_needed {
            return Ok(Transformed::no(part));
        }
        let schema = merge_schema(&part.inputs());
        let names = NamePreserver::new(&part);
        let change = |expression: Expr| {
            let name = names.save(&expression);
            let expression = expression.transform_up(|mut part| {
                let changed = change(&mut part, &schema)?;
                Ok(Transformed::new_transformed(part, changed))
            })?;
            Ok(match expression.transformed {
                true => expression.update_data(|expression| name.restore(expression)),
                false => expression,
            })
        };
        part.map_expressions(|expression| match expression {
            // A name around `ROLLUP (…)` would make a function of it.
            Expr::GroupingSet(_) => expression.map_children(&change),
            _ => change(expression),
        })
    })?;
    Ok(plan.data)
}

/// A float literal turns the whole product into a double before `round` sees it.
/// The user must choose decimal or floating point arithmetic explicitly.
fn check_product(call: &ScalarFunction, schema: &DFSchema) -> DfResult<()> {
    let Some(Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Multiply,
        right,
    })) = call.args.first()
    else {
        return Ok(());
    };
    for (number, other) in [(left, right), (right, left)] {
        if is_float(number) && other.get_type(schema)?.is_decimal() {
            return plan_err!(
                "ROUND of a decimal times a floating point literal can lose digits. \
                 Cast the literal to DECIMAL or the other factor to DOUBLE"
            );
        }
    }
    Ok(())
}

/// SQL tuples are calls to `struct`. The type of each field is chosen separately.
/// Comparing the structs directly lets DataFusion round literals before comparing them.
fn compare_fields(values: Vec<&mut Expr>, schema: &DFSchema) -> DfResult<bool> {
    let mut fields = Vec::new();
    for value in values {
        let Expr::ScalarFunction(call) = value else {
            return Ok(false);
        };
        if call.func.name() != "struct" {
            return Ok(false);
        }
        fields.push(&mut call.args);
    }
    let Some(width) = fields.first().map(|args| args.len()) else {
        return Ok(false);
    };
    if fields.iter().any(|args| args.len() != width) {
        return Ok(false);
    }
    let mut changed = false;
    for i in 0..width {
        let column: Vec<_> = fields.iter_mut().map(|args| &mut args[i]).collect();
        if column
            .iter()
            .any(|value| value.get_type(schema).is_ok_and(|kind| kind.is_decimal()))
        {
            changed |= compare(column, schema, true)?;
        }
    }
    Ok(changed)
}

/// Changes values that are compared with each other so that the answer is right.
fn compare(mut values: Vec<&mut Expr>, schema: &DFSchema, is_equality: bool) -> DfResult<bool> {
    let types = values.iter().map(|value| value.get_type(schema));
    let Ok(types) = types.collect::<DfResult<Vec<_>>>() else {
        // DataFusion tells what is wrong.
        return Ok(false);
    };
    let any = |is_it: fn(&DataType) -> bool| types.iter().any(is_it);
    let is_length = |kind: &DataType| is_interval(kind) || is_duration(kind) || kind.is_null();
    if any(is_interval) && types.iter().all(is_length) {
        for (value, kind) in values.iter_mut().zip(&types) {
            if is_interval(kind) {
                **value = length(mem::take(*value), kind);
            }
        }
        return Ok(true);
    }
    // DataFusion compares texts with such a number as floats.
    let digits = types.iter().filter_map(|kind| match kind {
        kind if is_text(kind) => Some((38, 0)),
        kind => decimal_digits(kind),
    });
    let Some((before, after)) = digits.reduce(|a, b| (a.0.max(b.0), a.1.max(b.1))) else {
        return Ok(false);
    };
    let has_decimals = any(DataType::is_decimal);
    let mut numbers = Vec::new();
    for (value, kind) in values.iter_mut().zip(&types) {
        if !kind.is_floating() {
            continue;
        }
        let number = match value {
            Expr::Literal(ScalarValue::Float64(Some(number)), _) => Some(*number),
            _ if has_decimals => float(constant(value)).map(|number| round(number, after)),
            _ => None,
        };
        if let Some(number) = number {
            if let Some(advice) = advice_for(number, before, after, is_equality) {
                return plan_err!(
                    "a number near {number} has too many digits for a 64-bit float; {advice}"
                );
            }
            **value = lit(number);
        }
        let number = number.and_then(|number| decimal(number, before, after));
        numbers.push(number.map(|number| (value, number)));
    }
    if numbers.is_empty() || !has_decimals {
        return Ok(false);
    }
    // Decimals are compared with numbers of the query as decimals, and with other floats as floats.
    // PostgreSQL and DuckDB do the same.
    if let Some(numbers) = numbers.into_iter().collect::<Option<Vec<_>>>() {
        for (value, number) in numbers {
            **value = Expr::Literal(number, None);
        }
        return Ok(true);
    }
    let float = types.iter().filter(|kind| kind.is_floating()).max();
    let float = float.unwrap_or(&DataType::Float64);
    let has_column = |value: &Expr| value.any_column_refs() || value.contains_outer();
    let mut decimals = values.iter().zip(&types).filter(|it| it.1.is_decimal());
    let has_decimal_column = decimals.any(|it| has_column(it.0));
    for (value, kind) in values.into_iter().zip(&types) {
        if kind.is_decimal() {
            *value = cast(mem::take(value), float.clone());
        } else if *kind == DataType::Float64
            && !matches!(value, Expr::Literal(..))
            // Statistics tell which rows a scan has to read for a column, but not for a function.
            && (has_decimal_column || !matches!(value, Expr::Column(_)))
        {
            *value = rounded(mem::take(value), after);
        }
    }
    Ok(true)
}

/// The value of a calculation without columns.
fn constant(value: &Expr) -> Option<ScalarValue> {
    if value.any_column_refs() {
        return None;
    }
    let schema = Arc::new(DFSchema::empty());
    let context = SimplifyContext::builder().with_schema(Arc::clone(&schema));
    let simplifier = ExprSimplifier::new(context.build());
    let value = simplifier.coerce(value.clone(), &schema);
    // If this fails, DataFusion tells later what is wrong.
    match value.and_then(|value| simplifier.simplify(value)).ok()? {
        Expr::Literal(value, _) => Some(value),
        _ => None,
    }
}

fn float(value: Option<ScalarValue>) -> Option<f64> {
    match value? {
        ScalarValue::Float64(number) => number,
        // The float 1.1 is 1.10000002384185791015625 with 64 bits.
        ScalarValue::Float32(number) => number?.to_string().parse().ok(),
        _ => None,
    }
}

fn is_interval(kind: &DataType) -> bool {
    matches!(kind, DataType::Interval(_))
}

fn is_duration(kind: &DataType) -> bool {
    matches!(kind, DataType::Duration(_))
}

/// The number of digits before and after the point.
fn decimal_digits(kind: &DataType) -> Option<(i32, i32)> {
    let (digits, after) = match *kind {
        DataType::Decimal32(digits, after)
        | DataType::Decimal64(digits, after)
        | DataType::Decimal128(digits, after)
        | DataType::Decimal256(digits, after) => (i32::from(digits), i32::from(after)),
        _ => return None,
    };
    Some((digits - after, after))
}

/// What to write instead of a number that probably had more digits in the query than a float has, if
/// these can matter next to values with this number of digits before and after the point.
fn advice_for(number: f64, before: i32, after: i32, is_equality: bool) -> Option<&'static str> {
    let size = number.abs();
    let text = format!("{size:e}");
    let digits = text.bytes().take_while(|byte| *byte != b'e');
    let digits = digits.filter(u8::is_ascii_digit).count();
    if digits <= 15 && size < 1e15 {
        return None;
    }
    let limit = 10_f64.powi(before);
    if size >= limit {
        // The float of the greatest value, such as 9999999999999999.99, is too large for the type.
        return (size == limit).then_some("write a greater one, or this one in quotes");
    }
    // Somebody chose a limit such as 1e20 for its size.
    let is_exact = !is_equality && digits <= 13;
    let distance = size.next_up() - size;
    let is_lost = !is_exact && distance * 10_f64.powi(after) > 1.0;
    is_lost.then_some("write it in quotes")
}

/// The number that became this float. With 15 digits or fewer, there is only one. None if no type
/// has room for its digits and for those of the decimals next to it. Decimals with more than 20
/// digits before the point can still be an error next to a number with more decimal places.
fn decimal(number: f64, before: i32, after: i32) -> Option<ScalarValue> {
    let text = number.to_string();
    let places = text.split_once('.').map_or(0, |(_, digits)| digits.len());
    let value: i128 = text.replace('.', "").parse().ok()?;
    let digits = value.unsigned_abs().checked_ilog10().unwrap_or(0) + 1;
    let digits = u8::try_from(digits).ok()?.max(u8::try_from(places).ok()?);
    let places = i8::try_from(places).ok()?;
    let has_room = i32::from(places) <= after || before.min(20) + i32::from(places) <= 38;
    (digits <= 38 && has_room && number.abs() < 10_f64.powi(before))
        .then_some(ScalarValue::Decimal128(Some(value), digits, places))
}

fn is_text(kind: &DataType) -> bool {
    match kind {
        DataType::Dictionary(_, kind) => is_text(kind),
        kind => kind.is_string(),
    }
}

/// A pattern with a group is not replaced by a `LIKE`. The group is empty, and it comes first
/// because `(?x)` can make a comment of the end.
fn keep_backslashes(pattern: &mut Expr) -> bool {
    let Some(ScalarValue::Utf8(Some(text))) = constant(pattern) else {
        return false;
    };
    let can_be_backslash = [r"\\", r"\x", r"\u", r"\U"];
    let has_backslash = can_be_backslash.iter().any(|code| text.contains(code));
    if has_backslash {
        *pattern = lit(format!("(){text}"));
    }
    has_backslash
}

/// Bounds are cast to the type of the sort key. A scale of one would turn
/// `RANGE 0.15 PRECEDING` into `RANGE 0.2 PRECEDING` and include an extra row.
fn range_bounds(window: &mut WindowFunction, schema: &DFSchema) -> DfResult<bool> {
    let params = &mut window.params;
    let frame = &mut params.window_frame;
    let Some(order) = params.order_by.first() else {
        return Ok(false);
    };
    if frame.units != WindowFrameUnits::Range {
        return Ok(false);
    }
    let order_type = order.expr.get_type(schema)?;
    let mut scale = None;
    let mut changed = false;
    for bound in [&mut frame.start_bound, &mut frame.end_bound] {
        let (WindowFrameBound::Preceding(value) | WindowFrameBound::Following(value)) = bound
        else {
            continue;
        };
        // An `INTERVAL` has its unit in the text.
        let ScalarValue::Utf8(Some(number)) = value else {
            continue;
        };
        if number.parse::<f64>().is_err() {
            continue;
        }
        if matches!(order_type, DataType::Timestamp(..)) {
            return plan_err!(
                "RANGE {number} over times has no unit; write INTERVAL '{number} days' or another \
                 unit"
            );
        }
        if order_type.is_decimal() {
            let digits = bound_scale(number)?;
            scale = Some(scale.map_or(digits, |current: i32| current.max(digits)));
        }
        if is_date(&order_type) {
            number.push_str(" days");
            changed = true;
        }
    }
    if let (Some((whole, places)), Some(scale)) = (decimal_digits(&order_type), scale)
        && scale > places
    {
        let digits = whole.saturating_add(scale);
        let kind = match digits {
            1..=38 => DataType::Decimal128(digits as u8, scale as i8),
            39..=76 => DataType::Decimal256(digits as u8, scale as i8),
            _ => return plan_err!("RANGE offset needs more than 76 decimal digits"),
        };
        let key = &mut params.order_by[0].expr;
        *key = cast(mem::take(key), kind);
        changed = true;
    }
    Ok(changed)
}

fn bound_scale(number: &str) -> DfResult<i32> {
    let (mantissa, exponent) = number.split_once(['e', 'E']).unwrap_or((number, "0"));
    let Ok(exponent) = exponent.parse::<i32>() else {
        return plan_err!("RANGE offset {number} has too large an exponent");
    };
    let fraction = mantissa.split_once('.').map_or("", |(_, digits)| digits);
    let places = i32::try_from(fraction.trim_end_matches('0').len()).unwrap_or(i32::MAX);
    Ok(places.saturating_sub(exponent).max(0))
}

fn is_date(kind: &DataType) -> bool {
    matches!(kind, DataType::Date32 | DataType::Date64)
}
