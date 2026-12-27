//! Random types and columns, and what is in every row of a column.

use arbitrary::{Result, Unstructured};
use protium::schema::encodings::default_encodings;
use protium::{
    CoderRegistry, CoderSpec, ColumnData, ColumnSpec, DataType, DateUnit, FieldSpec, I256,
    LogicalColumn, LogicalType, MinMaxValue, ProtiumWriter, Schema, TimeUnit, f16, format_uuid,
};

type LC = LogicalColumn;
type LT = LogicalType;

const NUMBERS: [DataType; 11] = [
    DataType::I8,
    DataType::I16,
    DataType::I32,
    DataType::I64,
    DataType::U8,
    DataType::U16,
    DataType::U32,
    DataType::U64,
    DataType::F16,
    DataType::F32,
    DataType::F64,
];

/// A number below `end`.
pub fn below(u: &mut Unstructured, end: usize) -> usize {
    u.int_in_range(0..=end.max(1) - 1).unwrap_or(0)
}

/// All coders, with every parameter that they have.
fn coder(u: &mut Unstructured) -> CoderSpec {
    match below(u, 22) {
        0 => CoderSpec::new("delta"),
        1 => CoderSpec::new("delta_of_delta"),
        2 => CoderSpec::new("leb128"),
        3 => CoderSpec::new("rle"),
        4 => CoderSpec::new("deltamin"),
        5 => CoderSpec::new("bitpack_fixed").with_param("width", below(u, 65)),
        6 => CoderSpec::new("bitpack_auto"),
        7 => CoderSpec::new("zstd").with_param("level", 1 + below(u, 5)),
        8 => CoderSpec::new("lz4"),
        9 => CoderSpec::new("snappy"),
        10 => CoderSpec::new("pcodec").with_param("level", below(u, 9)),
        11 => CoderSpec::new("decimal_float"),
        12 => CoderSpec::new("gorilla"),
        13 => CoderSpec::new("elias_fano"),
        14 => CoderSpec::new("uuid"),
        15 => CoderSpec::new("datetime_text"),
        16 => CoderSpec::new("pcodec"),
        17 | 18 => CoderSpec::new("leb128"),
        _ => CoderSpec::new("zstd"),
    }
}

/// Up to four coders. Most lists do not fit together, which `Pipeline::new` says.
pub fn coders(u: &mut Unstructured) -> Vec<CoderSpec> {
    (0..1 + below(u, 4)).map(|_| coder(u)).collect()
}

pub fn number_type(u: &mut Unstructured) -> DataType {
    NUMBERS[below(u, NUMBERS.len())]
}

fn time_unit(u: &mut Unstructured) -> TimeUnit {
    use TimeUnit::{Micros, Millis, Nanos, Seconds};
    [Seconds, Millis, Micros, Nanos][below(u, 4)]
}

/// A type without others inside, which can be the key of a map.
fn flat_type(u: &mut Unstructured) -> LT {
    match below(u, 14) {
        0..=3 => LT::Primitive {
            data_type: number_type(u),
        },
        4 | 5 => LT::Utf8,
        6 => LT::Binary,
        7 => LT::Bool,
        8 => {
            let precision = 1 + below(u, 38) as u8;
            let scale = below(u, usize::from(precision) + 1) as u8;
            LT::Decimal128 { precision, scale }
        }
        9 => {
            let precision = 1 + below(u, 76) as u8;
            let scale = below(u, usize::from(precision) + 1) as u8;
            LT::Decimal256 { precision, scale }
        }
        10 => LT::Date {
            unit: [DateUnit::Days, DateUnit::Millis][below(u, 2)],
        },
        11 => LT::Datetime {
            unit: time_unit(u),
            timezone: [None, Some("UTC".to_owned())][below(u, 2)].clone(),
        },
        12 => match below(u, 2) {
            0 => LT::Time { unit: time_unit(u) },
            _ => LT::Duration { unit: time_unit(u) },
        },
        _ => LT::Uuid,
    }
}

/// Encodings for a type: the default ones, or for some leaves others that fit the type. They
/// may still refuse the values.
fn encodings(u: &mut Unstructured, lt: &LT) -> Vec<Vec<CoderSpec>> {
    let mut encodings = default_encodings(lt);
    if below(u, 3) == 0 {
        let fit = |encodings: &[Vec<CoderSpec>]| {
            let schema = Schema::new(vec![ColumnSpec::new("c", lt.clone(), encodings.to_vec())]);
            ProtiumWriter::new(Vec::new(), schema, &CoderRegistry::default()).is_ok()
        };
        for leaf in 0..encodings.len() {
            let default = std::mem::replace(&mut encodings[leaf], coders(u));
            if !fit(&encodings) {
                encodings[leaf] = default;
            }
        }
    }
    encodings
}

fn fields(u: &mut Unstructured, depth: usize) -> Vec<FieldSpec> {
    let field = |i| {
        let lt = logical_type(u, depth + 1);
        let encodings = encodings(u, &lt);
        FieldSpec::new(format!("f{i}"), lt, encodings)
    };
    (0..1 + i32::from(depth < 2)).map(field).collect()
}

pub fn logical_type(u: &mut Unstructured, depth: usize) -> LT {
    let inner = |u: &mut Unstructured| Box::new(logical_type(u, depth + 1));
    if depth > 3 || u.is_empty() {
        return flat_type(u);
    }
    match below(u, 12) {
        0 => LT::Struct {
            fields: fields(u, depth),
        },
        1 => LT::List { inner: inner(u) },
        2 => LT::Map {
            key: Box::new(flat_type(u)),
            value: inner(u),
        },
        3..=5 => LT::Nullable { inner: inner(u) },
        6 => LT::Dictionary { inner: inner(u) },
        7 => {
            let variants = 1 + below(u, 3);
            let variant = |i| (format!("v{i}"), logical_type(u, depth + 1));
            LT::Union {
                variants: (0..variants).map(variant).collect(),
            }
        }
        _ => flat_type(u),
    }
}

/// Numbers as tables have them: equal ones, sorted ones, few different ones, or any bits.
fn numbers(u: &mut Unstructured, rows: usize) -> Result<Vec<u64>> {
    let (kind, start, step) = (below(u, 8), u.arbitrary::<u64>()?, u.arbitrary::<i8>()?);
    let start = if below(u, 2) == 0 {
        start
    } else {
        start % 1000
    };
    let step = step as u64;
    let at = |row: usize| (row as u64).wrapping_mul(step);
    (0..rows)
        .map(|row| {
            Ok(match kind {
                0 => start,
                1 => start.wrapping_add(at(row)),
                2 => start.wrapping_add(at(row / 9)),
                3 => start.wrapping_add(at(usize::from(u.arbitrary::<u8>()? % 7))),
                4 => start.wrapping_add(u.arbitrary::<u8>()?.into()),
                5 => start ^ 1u64.checked_shl(u.arbitrary::<u8>()?.into()).unwrap_or(0),
                6 => u64::from(u.arbitrary::<u8>()?).wrapping_mul(0x0101_0101_0101_0101),
                _ => u.arbitrary()?,
            })
        })
        .collect()
}

pub fn column_data(u: &mut Unstructured, t: DataType, rows: usize) -> Result<ColumnData> {
    // Floats are any bits, or numbers with few digits and some that are special.
    const SPECIAL: [f64; 6] = [0.0, -0.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1.0];
    let digits = 10f64.powi(below(u, 5) as i32);
    let bits = below(u, 2) == 0;
    let n = numbers(u, rows)?;
    macro_rules! integers {
        ($variant:ident, $type:ty) => {
            ColumnData::$variant(n.iter().map(|&n| n as $type).collect())
        };
    }
    let decimal = |n: u64| match n % 8 {
        0 => SPECIAL[(n / 8) as usize % SPECIAL.len()],
        _ => n as i64 as f64 / digits,
    };
    Ok(match t {
        DataType::I8 => integers!(I8, i8),
        DataType::I16 => integers!(I16, i16),
        DataType::I32 => integers!(I32, i32),
        DataType::I64 => integers!(I64, i64),
        DataType::U8 => integers!(U8, u8),
        DataType::U16 => integers!(U16, u16),
        DataType::U32 => integers!(U32, u32),
        DataType::U64 => integers!(U64, u64),
        DataType::F16 if bits => {
            ColumnData::F16(n.iter().map(|&n| f16::from_bits(n as u16)).collect())
        }
        DataType::F16 => ColumnData::F16(n.iter().map(|&n| f16::from_f64(decimal(n))).collect()),
        DataType::F32 if bits => {
            ColumnData::F32(n.iter().map(|&n| f32::from_bits(n as u32)).collect())
        }
        DataType::F32 => ColumnData::F32(n.iter().map(|&n| decimal(n) as f32).collect()),
        DataType::F64 if bits => ColumnData::F64(n.iter().map(|&n| f64::from_bits(n)).collect()),
        DataType::F64 => ColumnData::F64(n.iter().map(|&n| decimal(n)).collect()),
        DataType::Bytes => ColumnData::Bytes(n.iter().map(|&n| n as u8).collect()),
    })
}

fn texts(u: &mut Unstructured, rows: usize) -> Result<Vec<String>> {
    let kind = below(u, 7);
    let time = |n: u64, between: char| {
        let (days, seconds) = (n / 86_400 % 28 + 1, n % 86_400);
        let (hours, minutes) = (seconds / 3600, seconds / 60 % 60);
        format!(
            "2026-03-{days:02}{between}{hours:02}:{minutes:02}:{:02}",
            seconds % 60
        )
    };
    let n = numbers(u, rows)?;
    n.into_iter()
        .map(|n| {
            Ok(match kind {
                0 => n.to_string(),
                1 => format!("{:.2}", n as i64 as f64 / 100.0),
                2 => time(n, ' '),
                3 => time(n, 'T') + "Z",
                4 => u.arbitrary::<&str>()?.to_owned(),
                // Statistics have only the first bytes of long texts.
                5 => "é".repeat(n as usize % 150) + &n.to_string(),
                _ => char::from_u32(n as u32 % 0x11_0000).map_or(String::new(), String::from),
            })
        })
        .collect()
}

/// Divide `rows` rows into lists with `values` values in total.
fn offsets(u: &mut Unstructured, rows: usize) -> Vec<u32> {
    let mut offsets = vec![0];
    let mut end = 0;
    for _ in 0..rows {
        end += [0, 1, 1, 2, 5][below(u, 5)];
        offsets.push(end);
    }
    offsets
}

/// A column with `rows` valid values of type `lt`.
pub fn column(u: &mut Unstructured, lt: &LT, rows: usize) -> Result<LC> {
    let longs = |u: &mut Unstructured| -> Result<Vec<i64>> {
        Ok(numbers(u, rows)?.into_iter().map(|n| n as i64).collect())
    };
    Ok(match lt {
        LT::Primitive { data_type } => LC::Primitive(column_data(u, *data_type, rows)?),
        LT::Utf8 => LC::utf8(texts(u, rows)?).unwrap(),
        LT::Binary => {
            let length = [9, 300][below(u, 2)];
            let blob = |n: u64| n.to_le_bytes().repeat(40)[..n as usize % length].to_vec();
            LC::binary(numbers(u, rows)?.into_iter().map(blob)).unwrap()
        }
        LT::Bool => LC::Bool(numbers(u, rows)?.into_iter().map(|n| n & 1 == 1).collect()),
        LT::Decimal128 { precision, .. } => {
            let end = 10i128.pow(u32::from(*precision));
            let wide = |n: u64| i128::from(n as i64).wrapping_mul(0x1234_5678_9abc_def1_2345);
            let values = numbers(u, rows)?
                .into_iter()
                .map(|n| wide(n) % end)
                .collect();
            LC::Decimal128 { values }
        }
        LT::Decimal256 { precision, .. } => {
            // Texts are the simplest way to numbers with so many digits.
            let value = |n: u64| {
                let digits = n.to_string().repeat(4);
                let digits = &digits[..digits.len().min(usize::from(*precision))];
                let sign = if n & 1 == 0 { "" } else { "-" };
                format!("{sign}{digits}").parse::<I256>().unwrap()
            };
            let values = numbers(u, rows)?.into_iter().map(value).collect();
            LC::Decimal256 { values }
        }
        LT::Date {
            unit: DateUnit::Days,
        } => {
            let values = numbers(u, rows)?.into_iter().map(|n| n as i32).collect();
            LC::Date32 { values }
        }
        LT::Date { .. } => LC::Date64 { values: longs(u)? },
        LT::Datetime { .. } => LC::Datetime { values: longs(u)? },
        LT::Time { .. } => LC::Time { values: longs(u)? },
        LT::Duration { .. } => LC::Duration { values: longs(u)? },
        LT::Uuid => {
            let (high, low) = (numbers(u, rows)?, numbers(u, rows)?);
            let both = high.into_iter().zip(low);
            LC::Uuid(
                both.map(|(high, low)| u128::from(high) << 64 | u128::from(low))
                    .collect(),
            )
        }
        LT::Struct { fields } => LC::Struct {
            fields: fields
                .iter()
                .map(|f| Ok((f.name.clone(), column(u, &f.logical_type, rows)?)))
                .collect::<Result<_>>()?,
        },
        LT::List { inner } => {
            let offsets = offsets(u, rows);
            let values = column(u, inner, offsets[rows] as usize)?;
            LC::List {
                offsets,
                values: Box::new(values),
            }
        }
        LT::Map { key, value } => {
            let offsets = offsets(u, rows);
            let entries = offsets[rows] as usize;
            LC::Map {
                offsets,
                keys: Box::new(column(u, key, entries)?),
                values: Box::new(column(u, value, entries)?),
            }
        }
        LT::Nullable { inner } => {
            let every = 1 + below(u, 4);
            let present: Vec<bool> = match below(u, 3) {
                0 => vec![below(u, 2) == 0; rows],
                1 => (0..rows).map(|row| row % every == 0).collect(),
                _ => (0..rows).map(|_| below(u, 4) > 0).collect(),
            };
            let values = present.iter().filter(|&&present| present).count();
            LC::Nullable {
                present,
                value: Box::new(column(u, inner, values)?),
            }
        }
        LT::Union { variants } => {
            let tags: Vec<u8> = (0..rows).map(|_| below(u, variants.len()) as u8).collect();
            let of = |tag| tags.iter().filter(|&&t| usize::from(t) == tag).count();
            let variants = variants.iter().enumerate();
            let variants =
                variants.map(|(i, (name, lt))| Ok((name.clone(), column(u, lt, of(i))?)));
            LC::Union {
                variants: variants.collect::<Result<_>>()?,
                tags,
            }
        }
        LT::Dictionary { inner } => {
            let entries = if rows == 0 {
                below(u, 2)
            } else {
                1 + below(u, 20)
            };
            let dictionary = Box::new(column(u, inner, entries)?);
            let indices = (0..rows).map(|_| below(u, entries) as u32).collect();
            LC::Dictionary {
                dictionary,
                indices,
            }
        }
        other => unreachable!("{other:?}"),
    })
}

/// Change a column so that its parts do not fit together, or do not fit the type any more.
/// `false` if it has nothing that can be changed.
pub fn damage(u: &mut Unstructured, column: &mut LC) -> bool {
    if below(u, 8) == 0 && !matches!(column, LC::Bool(_)) {
        *column = LC::Bool(vec![false; column.row_count()]);
        return true;
    }
    let inside = below(u, 2) == 0;
    match column {
        LC::Nullable { present, value } => {
            if inside && damage(u, value) {
                return true;
            }
            let row = below(u, present.len());
            present
                .get_mut(row)
                .map(|present| *present = !*present)
                .is_some()
        }
        LC::List { offsets, values } => {
            if inside && damage(u, values) {
                return true;
            }
            damage_offsets(u, offsets);
            true
        }
        LC::Map {
            offsets,
            keys,
            values,
        } => {
            if inside && (damage(u, values) || damage(u, keys)) {
                return true;
            }
            damage_offsets(u, offsets);
            true
        }
        LC::Struct { fields } => {
            let field = below(u, fields.len());
            if inside && damage(u, &mut fields[field].1) {
                return true;
            }
            match below(u, 2) {
                0 => fields[field].0.push('x'),
                _ => drop(fields.remove(field)),
            }
            true
        }
        LC::Union { tags, variants } => {
            let variant = below(u, variants.len());
            if inside && damage(u, &mut variants[variant].1) {
                return true;
            }
            let row = below(u, tags.len());
            let tag = [variants.len() as u8, 255][below(u, 2)];
            tags.get_mut(row).map(|old| *old = tag).is_some()
        }
        LC::Dictionary {
            dictionary,
            indices,
        } => {
            if inside && damage(u, dictionary) {
                return true;
            }
            let row = below(u, indices.len());
            let index = [dictionary.row_count() as u32, u32::MAX][below(u, 2)];
            indices.get_mut(row).map(|old| *old = index).is_some()
        }
        _ => false,
    }
}

fn damage_offsets(u: &mut Unstructured, offsets: &mut [u32]) {
    let last = offsets.len() - 1;
    match below(u, 3) {
        0 => offsets[last] += 1,
        1 => offsets[0] = offsets[last] + 1,
        _ => offsets[last / 2] = u32::MAX,
    }
}

/// A schema with some columns.
pub fn schema(u: &mut Unstructured) -> Schema {
    let count = if u.len() > 100 { 3 } else { 1 };
    let column = |i| {
        let lt = logical_type(u, 0);
        let encodings = encodings(u, &lt);
        ColumnSpec::new(format!("c{i}"), lt, encodings)
    };
    let schema = Schema::new((0..count).map(column).collect());
    if below(u, 2) == 0 {
        let group = vec!["c0".to_owned(), "c1".to_owned()];
        let grouped = schema.clone().with_column_groups(vec![group]);
        // Not every column can be in a group.
        if grouped.validate().is_ok() {
            return grouped;
        }
    }
    schema
}

/// The rows, with a null inside of a value like a null instead of it. Arrow and other formats
/// have only one kind, also if the value is of a union, such as `some v0=null`.
pub fn one_kind_of_null(rows: Vec<String>) -> Vec<String> {
    join_nulls(rows, false)
}

/// Like [`one_kind_of_null`], and also `v0=null` where the union itself is never null. Types
/// that come from Arrow do not say that.
pub fn one_kind_of_null_in_arrow(rows: Vec<String>) -> Vec<String> {
    join_nulls(rows, true)
}

fn join_nulls(mut rows: Vec<String>, in_all_unions: bool) -> Vec<String> {
    for row in &mut rows {
        let mut start = 0;
        while let Some(null) = row[start..].find("null").map(|at| start + at) {
            let of_variant = |c: char| c == 'v' || c.is_ascii_digit() || c == '=';
            let value = row[..null].trim_end_matches(of_variant);
            start = match value.strip_suffix("some ") {
                Some(before) => before.len(),
                None if in_all_unions => value.len(),
                None => null,
            };
            let joined = start < null;
            row.replace_range(start..null, "");
            if !joined {
                start += "null".len();
            }
        }
        *row = row.replace("some ", "");
    }
    rows
}

/// What is in every row, as text. Equal rows give equal texts, however they are stored, and
/// floats are told apart by their bits.
pub fn rows(column: &LC) -> Vec<String> {
    texts_of(column, false)
}

/// The rows, with the entries of every map in order. Avro maps have none.
pub fn rows_with_sorted_maps(column: &LC) -> Vec<String> {
    texts_of(column, true)
}

fn texts_of(column: &LC, sort_maps: bool) -> Vec<String> {
    fn texts<T>(values: &[T], text: impl Fn(&T) -> String) -> Vec<String> {
        values.iter().map(text).collect()
    }
    let rows = |column: &LC| texts_of(column, sort_maps);
    let lists = |offsets: &[u32], mut values: Vec<String>, sort: bool| -> Vec<String> {
        let mut list = |ends: &[u32]| {
            let values = &mut values[ends[0] as usize..ends[1] as usize];
            if sort {
                values.sort();
            }
            format!("[{}]", values.join(","))
        };
        offsets.windows(2).map(&mut list).collect()
    };
    match column {
        LC::Primitive(data) => match data {
            ColumnData::I8(v) => texts(v, i8::to_string),
            ColumnData::I16(v) => texts(v, i16::to_string),
            ColumnData::I32(v) => texts(v, i32::to_string),
            ColumnData::I64(v) => texts(v, i64::to_string),
            ColumnData::U8(v) => texts(v, u8::to_string),
            ColumnData::U16(v) => texts(v, u16::to_string),
            ColumnData::U32(v) => texts(v, u32::to_string),
            ColumnData::U64(v) => texts(v, u64::to_string),
            ColumnData::F16(v) => texts(v, |x| format!("f{:x}", x.to_bits())),
            ColumnData::F32(v) => texts(v, |x| format!("f{:x}", x.to_bits())),
            ColumnData::F64(v) => texts(v, |x| format!("f{:x}", x.to_bits())),
            ColumnData::Bytes(v) => texts(v, u8::to_string),
        },
        LC::Utf8(v) => v.iter().map(|text| format!("{text:?}")).collect(),
        LC::Binary(v) => v.iter().map(|bytes| format!("{bytes:x?}")).collect(),
        LC::Bool(v) => texts(v, bool::to_string),
        LC::Decimal128 { values } => texts(values, i128::to_string),
        LC::Decimal256 { values } => texts(values, |v| format!("{v:?}")),
        LC::Date32 { values } => texts(values, i32::to_string),
        LC::Date64 { values }
        | LC::Datetime { values }
        | LC::Time { values }
        | LC::Duration { values } => texts(values, i64::to_string),
        LC::Uuid(v) => v.iter().map(|&uuid| format_uuid(uuid)).collect(),
        LC::Struct { fields } => {
            let fields: Vec<_> = fields.iter().map(|(_, column)| rows(column)).collect();
            let count = fields.first().map_or(0, Vec::len);
            assert!(fields.iter().all(|field| field.len() == count));
            let row = |row: usize| fields.iter().map(|f| f[row].as_str()).collect::<Vec<_>>();
            (0..count)
                .map(|i| format!("{{{}}}", row(i).join(",")))
                .collect()
        }
        LC::List { offsets, values } => lists(offsets, rows(values), false),
        LC::Map {
            offsets,
            keys,
            values,
        } => {
            let entries = rows(keys).into_iter().zip(rows(values));
            let entries = entries.map(|(k, v)| format!("{k}:{v}")).collect();
            lists(offsets, entries, sort_maps)
        }
        LC::Nullable { present, value } => {
            let mut values = rows(value).into_iter();
            let mut row = |present: &bool| match present {
                true => format!("some {}", values.next().unwrap()),
                false => "null".to_owned(),
            };
            let all = present.iter().map(&mut row).collect();
            assert!(
                values.next().is_none(),
                "more values than rows that have one"
            );
            all
        }
        LC::Union { tags, variants } => {
            let mut variants: Vec<_> = variants
                .iter()
                .map(|(name, column)| (name, rows(column).into_iter()))
                .collect();
            tags.iter()
                .map(|&tag| {
                    let (name, values) = &mut variants[usize::from(tag)];
                    format!("{name}={}", values.next().unwrap())
                })
                .collect()
        }
        LC::Dictionary {
            dictionary,
            indices,
        } => {
            let entries = rows(dictionary);
            indices
                .iter()
                .map(|&i| entries[i as usize].clone())
                .collect()
        }
    }
}

/// The values that are in a column without others inside, as statistics have them. Rows
/// without a value, NaN and infinite numbers are left out.
pub fn values(column: &LC, lt: &LT) -> Option<Vec<MinMaxValue>> {
    use MinMaxValue as V;
    macro_rules! all {
        ($values:expr, $to:expr) => {
            Some($values.iter().map($to).collect())
        };
    }
    match (column, lt) {
        (LC::Primitive(data), _) => match data {
            ColumnData::I8(v) => all!(v, |&x| V::I8(x)),
            ColumnData::I16(v) => all!(v, |&x| V::I16(x)),
            ColumnData::I32(v) => all!(v, |&x| V::I32(x)),
            ColumnData::I64(v) => all!(v, |&x| V::I64(x)),
            ColumnData::U8(v) => all!(v, |&x| V::U8(x)),
            ColumnData::U16(v) => all!(v, |&x| V::U16(x)),
            ColumnData::U32(v) => all!(v, |&x| V::U32(x)),
            ColumnData::U64(v) => all!(v, |&x| V::U64(x)),
            ColumnData::F16(v) => {
                let finite = v.iter().map(|x| x.to_f32()).filter(|x| x.is_finite());
                Some(finite.map(V::F16).collect())
            }
            ColumnData::F32(v) => Some(
                v.iter()
                    .copied()
                    .filter(|x| x.is_finite())
                    .map(V::F32)
                    .collect(),
            ),
            ColumnData::F64(v) => Some(
                v.iter()
                    .copied()
                    .filter(|x| x.is_finite())
                    .map(V::F64)
                    .collect(),
            ),
            ColumnData::Bytes(_) => None,
        },
        (LC::Utf8(v), _) => Some(v.iter().map(|text| V::Utf8(text.to_owned())).collect()),
        (LC::Binary(v), _) => Some(v.iter().map(|bytes| V::Binary(bytes.to_vec())).collect()),
        (LC::Uuid(v), _) => all!(v, |&uuid| V::Uuid(uuid)),
        (LC::Date32 { values }, LT::Date { unit }) => all!(values, |&value| V::Date {
            value: value.into(),
            unit: *unit
        }),
        (LC::Date64 { values }, LT::Date { unit }) => {
            all!(values, |&value| V::Date { value, unit: *unit })
        }
        (LC::Time { values }, LT::Time { unit }) => {
            all!(values, |&value| V::Time { value, unit: *unit })
        }
        (LC::Duration { values }, LT::Duration { unit }) => {
            all!(values, |&value| V::Duration { value, unit: *unit })
        }
        (LC::Datetime { values }, LT::Datetime { unit, timezone }) => {
            all!(values, |&value| V::Datetime {
                value,
                unit: *unit,
                timezone: timezone.clone()
            })
        }
        (LC::Nullable { value, .. }, LT::Nullable { inner }) => values(value, inner),
        (
            LC::Dictionary {
                dictionary,
                indices,
            },
            LT::Dictionary { inner },
        ) => {
            // Only the entries that a row has.
            let entries = values(dictionary, inner)?;
            let all = entries.len() == dictionary.row_count();
            all.then(|| {
                indices
                    .iter()
                    .map(|&i| entries[i as usize].clone())
                    .collect()
            })
        }
        _ => None,
    }
}
