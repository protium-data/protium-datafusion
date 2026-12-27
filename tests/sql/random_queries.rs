//! Random tables and queries: a file has the rows that were written, and gives the same answers
//! as a table in memory.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arbtest::arbitrary::{Error, Result, Unstructured};
use arbtest::arbtest;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{DataType as ArrowType, Int64Type, TimeUnit};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::datasource::MemTable;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::functions_aggregate::expr_fn::{count, max, min};
use datafusion::logical_expr::{Expr, Operator, binary_expr, cast, lit, try_cast};
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext, ident};
use datafusion::scalar::ScalarValue;
use protium::arrow::{from_arrow_array, schema_from_arrow, to_arrow_array};
use protium::{
    CoderRegistry, ColumnData, ColumnSpec, DataType, LogicalColumn, LogicalType, ProtiumWriter,
};
use protium_datafusion::ProtiumTableProvider;

use super::table::{self, below, column, one_kind_of_null_in_arrow, schema};

/// Write random columns, and the numbers of the rows as the column `row`. Returns the values of
/// every column.
fn write(u: &mut Unstructured, path: &Path) -> Result<Vec<Vec<String>>> {
    let mut schema = schema(u);
    let numbers = LogicalType::Primitive {
        data_type: DataType::I64,
    };
    let encodings = protium::schema::encodings::default_encodings(&numbers);
    schema
        .columns
        .push(ColumnSpec::new("row", numbers, encodings));
    let page_rows = [1, 7, 40, 16_384][below(u, 4)];
    let writer = |with_filter: &[&str]| {
        let file = File::create(path).unwrap();
        ProtiumWriter::new(file, schema.clone(), &CoderRegistry::default())
            .unwrap()
            .with_page_rows(page_rows)
            .with_bloom_filters(with_filter)
    };
    // Not every column can have a filter.
    let with_filter = [&[][..], &["c0"]][below(u, 2)];
    let mut writer = writer(with_filter).or_else(|_| writer(&[])).unwrap();
    let most_rows = [3, 50, 150, 400][below(u, 4)];
    let mut rows = 0;
    let mut written = vec![vec![]; schema.columns.len()];
    for _ in 0..1 + below(u, 5) {
        let start = rows;
        rows += 1 + below(u, most_rows);
        for (spec, written) in schema.columns.iter().zip(&mut written) {
            let column = match spec.name.as_str() {
                "row" => {
                    LogicalColumn::Primitive(ColumnData::I64((start as i64..rows as i64).collect()))
                }
                _ => column(u, &spec.logical_type, rows - start)?,
            };
            // Arrow has no values that are so large, and no unions that can be null.
            to_arrow_array(column.clone(), &spec.logical_type)
                .map_err(|_| Error::IncorrectFormat)?;
            written.extend(one_kind_of_null_in_arrow(table::rows(&column)));
            // Some encodings refuse some values.
            writer
                .write_column(&spec.name, column)
                .map_err(|_| Error::IncorrectFormat)?;
        }
        writer.finish_stripe().unwrap();
    }
    writer.finish().unwrap();
    Ok(written)
}

/// Whether every row has the values that were written. The last column has its number.
fn check_rows(batches: &[RecordBatch], written: &[Vec<String>]) {
    let schema = schema_from_arrow(&batches[0].schema()).unwrap();
    for batch in batches {
        let columns = batch.columns().iter().zip(&schema.columns);
        let columns = columns.map(|(array, spec)| {
            let column = from_arrow_array(array, &spec.logical_type)
                .unwrap_or_else(|e| panic!("{e}, {:?}, {spec:?}", array.data_type()));
            one_kind_of_null_in_arrow(table::rows(&column))
        });
        let columns: Vec<_> = columns.collect();
        let numbers = columns.last().unwrap();
        for ((column, written), spec) in columns.iter().zip(written).zip(&schema.columns) {
            for (value, number) in column.iter().zip(numbers) {
                let row: usize = number.parse().unwrap();
                assert_eq!(value, &written[row], "row {row} of {spec:?}");
            }
        }
    }
}

/// Whether DataFusion can compare values of this type.
fn is_ordered(t: &ArrowType) -> bool {
    match t {
        ArrowType::Dictionary(_, values) => {
            is_ordered(values) && !matches!(**values, ArrowType::Dictionary(..))
        }
        t => !t.is_nested(),
    }
}

/// A condition on a column, with values that it has.
fn condition(u: &mut Unstructured, batches: &[RecordBatch]) -> Expr {
    let at = below(u, batches[0].num_columns());
    let field = batches[0].schema().field(at).clone();
    let column = ident(field.name());
    if !is_ordered(field.data_type()) || below(u, 10) == 0 {
        return [column.clone().is_null(), column.is_not_null()][below(u, 2)].clone();
    }
    let value = |u: &mut Unstructured| {
        let batch = &batches[below(u, batches.len())];
        let row = below(u, batch.num_rows());
        match ScalarValue::try_from_array(batch.column(at), row).unwrap() {
            ScalarValue::Dictionary(_, value) => *value,
            value => value,
        }
    };
    if let ScalarValue::Utf8(Some(text)) = value(u)
        && below(u, 4) == 0
    {
        let start: String = text.chars().take(below(u, 5)).collect();
        let end = ["%", "", "_", "%a", "\\%"][below(u, 5)];
        return column.like(lit(start + end));
    }
    // DataFusion can also skip data for conditions on converted values.
    let types = [
        ArrowType::Int8,
        ArrowType::Int32,
        ArrowType::Int64,
        ArrowType::UInt64,
        ArrowType::Float32,
        ArrowType::Float64,
        ArrowType::Utf8,
        ArrowType::Date32,
        ArrowType::Timestamp(TimeUnit::Millisecond, None),
        ArrowType::Decimal128(20, 3),
    ];
    let convert_to = types.get(below(u, 4 * types.len()));
    let convert = [cast, try_cast][below(u, 2)];
    let converted = |e: Expr| match convert_to {
        Some(t) => convert(e, t.clone()),
        None => e,
    };
    let column = converted(column);
    let value = |u: &mut Unstructured| converted(lit(value(u)));
    let distinct = [Operator::IsDistinctFrom, Operator::IsNotDistinctFrom];
    match below(u, 13) {
        0 => column.not_eq(value(u)),
        1 => column.lt(value(u)),
        2 => column.lt_eq(value(u)),
        3 => column.gt(value(u)),
        4 => column.gt_eq(value(u)),
        5 => column.between(value(u), value(u)),
        6 => column.in_list(vec![value(u), value(u), value(u)], true),
        7 => column.in_list(vec![value(u), value(u), value(u)], false),
        8 => binary_expr(column, distinct[below(u, 2)], value(u)),
        9 => column.is_null(),
        _ => column.eq(value(u)),
    }
}

fn filter(u: &mut Unstructured, batches: &[RecordBatch]) -> Expr {
    let first = condition(u, batches);
    match below(u, 5) {
        0 => first.and(condition(u, batches)),
        1 => first.or(condition(u, batches)),
        2 => Expr::Not(Box::new(first)),
        _ => first,
    }
}

/// The numbers of the rows of a table, in ascending order.
async fn rows(table: DataFrame) -> DfResult<Vec<i64>> {
    let batches = table.select(vec![ident("row")])?.collect().await?;
    let numbers = batches.iter().map(|batch| batch.column(0));
    let numbers = numbers.flat_map(|column| column.as_primitive::<Int64Type>().values());
    let mut numbers: Vec<i64> = numbers.copied().collect();
    numbers.sort_unstable();
    Ok(numbers)
}

/// How many values a column has, and the smallest and the largest one.
async fn aggregates(table: &DataFrame, name: &str, is_ordered: bool) -> DfResult<Vec<String>> {
    let mut wanted = vec![count(ident(name))];
    if is_ordered {
        wanted.extend([min(ident(name)), max(ident(name))]);
    }
    let batches = table.clone().aggregate(vec![], wanted)?.collect().await?;
    let row = batches.iter().find(|batch| batch.num_rows() == 1).unwrap();
    let texts = row.columns().iter().map(|c| array_value_to_string(c, 0));
    Ok(texts.collect::<std::result::Result<_, _>>()?)
}

async fn compare(u: &mut Unstructured<'_>, path: &Path) -> Result<()> {
    let written = write(u, path)?;
    let context = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(3));
    let provider = ProtiumTableProvider::try_new(path).unwrap();
    let file = context.read_table(Arc::new(provider)).unwrap();
    let batches = match file.clone().collect().await {
        Ok(batches) => batches,
        // Only dictionaries of unions can, which the scan decodes.
        Err(e) if e.to_string().contains("unions cannot be null") => {
            return Err(Error::IncorrectFormat);
        }
        Err(e) => panic!("{e}"),
    };
    check_rows(&batches, &written);
    let total = written[0].len();
    let numbers = rows(file.clone()).await.unwrap();
    assert_eq!(numbers, (0..total as i64).collect::<Vec<_>>());
    let schema = batches[0].schema();
    let memory = MemTable::try_new(Arc::clone(&schema), vec![batches.clone()]).unwrap();
    let memory = context.read_table(Arc::new(memory)).unwrap();

    for _ in 0..5 {
        let filter = filter(u, &batches);
        // DataFusion cannot compare the values of every type.
        let Ok(expected) = rows(memory.clone().filter(filter.clone()).unwrap()).await else {
            continue;
        };
        let found = file.clone().filter(filter.clone()).unwrap();
        // In memory, the first of two conditions can hide that the other one has no result.
        let has_two = matches!(&filter, Expr::BinaryExpr(e) if e.op.is_logic_operator());
        let is_hidden = |e: &DataFusionError| match e.find_root() {
            DataFusionError::NotImplemented(_) => true,
            DataFusionError::ArrowError(e, _) => has_two && matches!(**e, ArrowError::CastError(_)),
            _ => false,
        };
        let numbers = match rows(found.clone()).await {
            Err(e) if is_hidden(&e) => continue,
            numbers => numbers.unwrap_or_else(|e| panic!("{e}\n{filter}")),
        };
        assert_eq!(numbers, expected, "{filter}");

        let limit = below(u, 20);
        let some = rows(found.limit(0, Some(limit)).unwrap()).await.unwrap();
        assert_eq!(
            some.len(),
            limit.min(expected.len()),
            "{filter}, {limit} rows"
        );
        assert!(
            some.iter().all(|row| expected.contains(row)),
            "{filter}, {limit} rows"
        );
    }
    let limit = below(u, 2 * total);
    let some = rows(file.clone().limit(0, Some(limit)).unwrap())
        .await
        .unwrap();
    assert_eq!(some.len(), limit.min(total), "{limit} rows");

    for field in schema.fields() {
        let is_ordered = is_ordered(field.data_type());
        if let Ok(expected) = aggregates(&memory, field.name(), is_ordered).await {
            let found = aggregates(&file, field.name(), is_ordered).await;
            assert_eq!(found.unwrap(), expected, "{field:?}");
        }
    }
    Ok(())
}

#[test]
fn a_file_and_a_table_in_memory_have_the_same_answers() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("table.protium");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let test = arbtest(|u| runtime.block_on(compare(u, &path)));
    if std::env::var_os("ARBTEST_BUDGET_MS").is_none() {
        test.budget_ms(3_000);
    }
}
