use crate::functions::util::{get_array_from_arg, validate_arg_count};
use crate::types::decimal_arb::{DecimalArbType, DecimalArbValue};
use crate::utils::timestamp_format::{format_date_from_days, format_timestamp_value};
use crate::{streamling_err, streamling_user_bail};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Date32Type, Date64Type, Field, Int64Type};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::ops::Range;
use std::sync::Arc;

/// Renders a list column as Postgres array literals (`{"a","b,c",NULL}`) for
/// the Postgres sink's `native_arrays` option, which binds them as text with
/// a `::<type>[]` cast. Not a SQL function.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct PgArrayLiteralFunc {
    signature: Signature,
}

impl Default for PgArrayLiteralFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl PgArrayLiteralFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for PgArrayLiteralFunc {
    fn name(&self) -> &str {
        "pg_array_literal"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<arrow_schema::FieldRef> {
        if args.arg_fields.len() != 1 {
            streamling_user_bail!("{} expects exactly 1 argument", self.name());
        }
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        validate_arg_count(&args, 1, Some(1), self.name())?;
        let array = get_array_from_arg(&args.args[0])?;
        let literals = pg_array_literals(array.as_ref())?;
        Ok(ColumnarValue::Array(Arc::new(literals)))
    }
}

/// One Postgres array literal per row of a one-dimensional list column.
/// Every scalar element is double-quoted, so commas, braces, whitespace, an
/// empty string and the text `NULL` survive as data. Matches Mirror's
/// `PostgresRowConverter`: a null row is `{}`, string elements lose NUL
/// characters, and decimal elements lose fractional trailing zeros.
pub fn pg_array_literals(list: &dyn Array) -> Result<StringArray> {
    let (values, element, rows) = list_rows(list)
        .ok_or_else(|| streamling_err!("expected a list column, got {:?}", list.data_type()))?;
    let elements: Vec<Option<String>> = scalar_texts(values.as_ref(), element)?
        .into_iter()
        .map(|text| text.map(|text| quote(&text)))
        .collect();
    Ok(rows
        .into_iter()
        .enumerate()
        .map(|(row, range)| {
            let items: Vec<&str> = if list.is_valid(row) {
                elements[range]
                    .iter()
                    .map(|element| element.as_deref().unwrap_or("NULL"))
                    .collect()
            } else {
                Vec::new()
            };
            Some(format!("{{{}}}", items.join(",")))
        })
        .collect())
}

/// The child values, the element field and each row's range of child indices.
fn list_rows(array: &dyn Array) -> Option<(&ArrayRef, &Field, Vec<Range<usize>>)> {
    match array.data_type() {
        DataType::List(element) => {
            let list = array.as_list::<i32>();
            let rows = list
                .value_offsets()
                .windows(2)
                .map(|w| w[0] as usize..w[1] as usize)
                .collect();
            Some((list.values(), element.as_ref(), rows))
        }
        DataType::LargeList(element) => {
            let list = array.as_list::<i64>();
            let rows = list
                .value_offsets()
                .windows(2)
                .map(|w| w[0] as usize..w[1] as usize)
                .collect();
            Some((list.values(), element.as_ref(), rows))
        }
        DataType::FixedSizeList(element, _) => {
            let list = array.as_fixed_size_list();
            let len = list.value_length() as usize;
            let rows = (0..list.len())
                .map(|row| {
                    let start = list.value_offset(row) as usize;
                    start..start + len
                })
                .collect();
            Some((list.values(), element.as_ref(), rows))
        }
        _ => None,
    }
}

/// The Postgres input text of each scalar in `array`.
fn scalar_texts(array: &dyn Array, field: &Field) -> Result<Vec<Option<String>>> {
    if let Some((_, scale)) = DecimalArbType::precision_scale_from_field(field) {
        let binary = array.as_binary_opt::<i64>().ok_or_else(|| {
            streamling_err!(
                "decimal_arb element is not LargeBinary: {:?}",
                array.data_type()
            )
        })?;
        return binary
            .iter()
            .map(|bytes| {
                bytes
                    .map(|bytes| {
                        let value = DecimalArbValue::from_canonical_bytes_at_scale(bytes, scale)?;
                        Ok(value.to_compact_string())
                    })
                    .transpose()
            })
            .collect();
    }
    if let DataType::Timestamp(unit, _) = array.data_type() {
        // Arrow's formatter renders a zoned value as local time plus offset,
        // which a `::timestamp[]` cast drops: write UTC like the scalar path.
        let values = cast(array, &DataType::Int64)?;
        let values = values.as_primitive::<Int64Type>();
        return (0..values.len())
            .map(|i| {
                values
                    .is_valid(i)
                    .then(|| format_timestamp_value(values.value(i), *unit))
                    .transpose()
            })
            .collect();
    }
    // Arrow writes year 0 for 1 BC, which Postgres rejects.
    let days: Option<Vec<Option<i64>>> = match array.data_type() {
        DataType::Date32 => Some(
            array
                .as_primitive::<Date32Type>()
                .iter()
                .map(|days| days.map(i64::from))
                .collect(),
        ),
        DataType::Date64 => Some(
            array
                .as_primitive::<Date64Type>()
                .iter()
                .map(|ms| ms.map(|ms| ms.div_euclid(86_400_000)))
                .collect(),
        ),
        _ => None,
    };
    if let Some(days) = days {
        return days
            .into_iter()
            .map(|days| days.map(format_date_from_days).transpose())
            .collect();
    }
    // Arrow renders binary as bare hex; Postgres bytea input wants the `\x` prefix.
    let prefix = match array.data_type() {
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "\\x",
        _ => "",
    };
    let formatter = ArrayFormatter::try_new(array, &FormatOptions::default())?;
    let text = |i: usize| {
        let text = formatter.value(i).to_string();
        match array.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => text.replace('\0', ""),
            DataType::Decimal128(..) | DataType::Decimal256(..) if text.contains('.') => {
                text.trim_end_matches('0').trim_end_matches('.').to_string()
            }
            _ => format!("{prefix}{text}"),
        }
    };
    Ok((0..array.len())
        .map(|i| array.is_valid(i).then(|| text(i)))
        .collect())
}

/// A double-quoted array element: only `"` and `\` need a backslash.
fn quote(text: &str) -> String {
    let mut quoted = String::with_capacity(text.len() + 2);
    quoted.push('"');
    for c in text.chars() {
        if c == '"' || c == '\\' {
            quoted.push('\\');
        }
        quoted.push(c);
    }
    quoted.push('"');
    quoted
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        BinaryArray, BooleanArray, Decimal128Array, FixedSizeListArray, Float64Array, Int64Array,
        LargeBinaryArray, LargeListArray, ListArray,
    };
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{Int64Type, TimeUnit};

    fn literals(list: &dyn Array) -> Vec<Option<String>> {
        pg_array_literals(list)
            .unwrap()
            .iter()
            .map(|s| s.map(str::to_string))
            .collect()
    }

    fn text_list(rows: Vec<Option<Vec<Option<&str>>>>) -> ListArray {
        let mut builder = datafusion::arrow::array::ListBuilder::new(
            datafusion::arrow::array::StringBuilder::new(),
        );
        for row in rows {
            match row {
                Some(items) => {
                    for item in items {
                        builder.values().append_option(item);
                    }
                    builder.append(true);
                }
                None => builder.append(false),
            }
        }
        builder.finish()
    }

    #[test]
    fn null_row_is_an_empty_array_like_mirror() {
        let list = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(1), Some(-2), None]),
            None,
            Some(vec![]),
        ]);
        assert_eq!(
            literals(&list),
            vec![
                Some(r#"{"1","-2",NULL}"#.to_string()),
                Some("{}".to_string()),
                Some("{}".to_string()),
            ]
        );
    }

    #[test]
    fn text_elements_that_need_quoting_round_trip_as_data() {
        let list = text_list(vec![Some(vec![
            Some("a,b"),
            Some("{x}"),
            Some(r#"say "hi""#),
            Some(r"back\slash"),
            Some("NULL"),
            Some(""),
            Some("  padded  "),
            None,
        ])]);
        assert_eq!(
            literals(&list),
            vec![Some(
                r#"{"a,b","{x}","say \"hi\"","back\\slash","NULL","","  padded  ",NULL}"#
                    .to_string()
            )]
        );
    }

    #[test]
    fn sliced_list_renders_only_its_rows() {
        let list = text_list(vec![
            Some(vec![Some("skip")]),
            Some(vec![Some("a"), Some("b")]),
            None,
        ]);
        assert_eq!(
            literals(&list.slice(1, 2)),
            vec![Some(r#"{"a","b"}"#.to_string()), Some("{}".to_string())]
        );
    }

    #[test]
    fn large_and_fixed_size_lists() {
        let values: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(true),
        ]));
        let item = Arc::new(Field::new("item", DataType::Boolean, true));
        let large = LargeListArray::new(
            item.clone(),
            OffsetBuffer::from_lengths([3, 1]),
            values.clone(),
            None,
        );
        assert_eq!(
            literals(&large),
            vec![
                Some(r#"{"true","false",NULL}"#.to_string()),
                Some(r#"{"true"}"#.to_string()),
            ]
        );
        let fixed = FixedSizeListArray::new(item, 2, values, None);
        assert_eq!(
            literals(&fixed.slice(1, 1)),
            vec![Some(r#"{NULL,"true"}"#.to_string())]
        );
    }

    fn single_row_list(values: ArrayRef, element: Field) -> ListArray {
        let len = values.len();
        ListArray::new(
            Arc::new(element),
            OffsetBuffer::from_lengths([len]),
            values,
            None,
        )
    }

    #[test]
    fn scalar_elements_use_postgres_input_text() {
        let bytea = single_row_list(
            Arc::new(BinaryArray::from(vec![&[0x01u8, 0xab][..]])),
            Field::new("item", DataType::Binary, true),
        );
        assert_eq!(literals(&bytea), vec![Some(r#"{"\\x01ab"}"#.to_string())]);

        let decimal = single_row_list(
            Arc::new(
                Decimal128Array::from(vec![12345i128, -5])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
            Field::new("item", DataType::Decimal128(10, 2), true),
        );
        assert_eq!(
            literals(&decimal),
            vec![Some(r#"{"123.45","-0.05"}"#.to_string())]
        );

        let strip = single_row_list(
            Arc::new(
                Decimal128Array::from(vec![12340i128, 10000, 0, -50])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
            Field::new("item", DataType::Decimal128(10, 2), true),
        );
        assert_eq!(
            literals(&strip),
            vec![Some(r#"{"123.4","100","0","-0.5"}"#.to_string())]
        );

        let float = single_row_list(
            Arc::new(Float64Array::from(vec![1.5, f64::NAN])),
            Field::new("item", DataType::Float64, true),
        );
        assert_eq!(literals(&float), vec![Some(r#"{"1.5","NaN"}"#.to_string())]);

        let int = single_row_list(
            Arc::new(Int64Array::from(vec![i64::MIN])),
            Field::new("item", DataType::Int64, true),
        );
        assert_eq!(
            literals(&int),
            vec![Some(r#"{"-9223372036854775808"}"#.to_string())]
        );
    }

    #[test]
    fn decimal_arb_elements_drop_fractional_trailing_zeros() {
        let field = DecimalArbType::field("item", 100, 18, true).unwrap();
        let value: DecimalArbValue = "1.5".parse().unwrap();
        let bytes = value.to_canonical_bytes_at_scale(18);
        let list = single_row_list(
            Arc::new(LargeBinaryArray::from(vec![Some(bytes.as_slice()), None])),
            field,
        );
        assert_eq!(literals(&list), vec![Some(r#"{"1.5",NULL}"#.to_string())]);
    }

    /// `::timestamp[]` drops an offset, so an element must be UTC wall-clock
    /// text like the scalar path's, whatever the zone and unit.
    #[test]
    fn timestamp_elements_are_utc_wall_clock_text() {
        use datafusion::arrow::array::{
            TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
            TimestampSecondArray,
        };
        let seconds = 1_700_000_000i64;
        for zone in [Some("+05:00"), Some("-08:00"), Some("UTC"), None] {
            let arrays: [(ArrayRef, &str); 4] = [
                (
                    Arc::new(TimestampSecondArray::from(vec![seconds, -2]).with_timezone_opt(zone)),
                    r#"{"2023-11-14 22:13:20","1969-12-31 23:59:58"}"#,
                ),
                (
                    Arc::new(
                        TimestampMillisecondArray::from(vec![seconds * 1_000 + 123, -1_500])
                            .with_timezone_opt(zone),
                    ),
                    r#"{"2023-11-14 22:13:20.123000","1969-12-31 23:59:58.500000"}"#,
                ),
                (
                    Arc::new(
                        TimestampMicrosecondArray::from(vec![seconds * 1_000_000 + 123_456, -1])
                            .with_timezone_opt(zone),
                    ),
                    r#"{"2023-11-14 22:13:20.123456","1969-12-31 23:59:59.999999"}"#,
                ),
                (
                    Arc::new(
                        TimestampNanosecondArray::from(vec![
                            seconds * 1_000_000_000 + 123_456_789,
                            -1_000,
                        ])
                        .with_timezone_opt(zone),
                    ),
                    r#"{"2023-11-14 22:13:20.123456","1969-12-31 23:59:59.999999"}"#,
                ),
            ];
            for (values, expected) in arrays {
                let element = Field::new("item", values.data_type().clone(), true);
                assert_eq!(
                    literals(&single_row_list(values, element)),
                    vec![Some(expected.to_string())],
                    "{zone:?}"
                );
            }
        }
    }

    /// Postgres rejects `0000-12-31`: a date or timestamp before year 1 is
    /// written ` BC`, as a scalar is.
    #[test]
    fn bc_date_and_timestamp_elements_use_the_scalar_text() {
        use datafusion::arrow::array::{Date32Array, Date64Array, TimestampSecondArray};
        // 0001-01-01 is day -719162, so the day before is 1 BC.
        let bc_day = -719_163i32;
        let date32 = single_row_list(
            Arc::new(Date32Array::from(vec![Some(bc_day), Some(0), None])),
            Field::new("item", DataType::Date32, true),
        );
        assert_eq!(
            literals(&date32),
            vec![Some(r#"{"0001-12-31 BC","1970-01-01",NULL}"#.to_string())]
        );
        let date64 = single_row_list(
            Arc::new(Date64Array::from(vec![i64::from(bc_day) * 86_400_000, -1])),
            Field::new("item", DataType::Date64, true),
        );
        assert_eq!(
            literals(&date64),
            vec![Some(r#"{"0001-12-31 BC","1969-12-31"}"#.to_string())]
        );
        let timestamp = single_row_list(
            Arc::new(TimestampSecondArray::from(vec![
                i64::from(bc_day) * 86_400 + 3_661,
            ])),
            Field::new("item", DataType::Timestamp(TimeUnit::Second, None), true),
        );
        assert_eq!(
            literals(&timestamp),
            vec![Some(r#"{"0001-12-31 01:01:01 BC"}"#.to_string())]
        );
    }

    /// A value Postgres cannot store fails the batch instead of being sent
    /// for Postgres to reject on every retry.
    #[test]
    fn out_of_range_timestamp_and_date_elements_are_errors() {
        use datafusion::arrow::array::{Date32Array, TimestampSecondArray};
        let timestamp = single_row_list(
            Arc::new(TimestampSecondArray::from(vec![i64::MAX])),
            Field::new("item", DataType::Timestamp(TimeUnit::Second, None), true),
        );
        assert!(pg_array_literals(&timestamp).is_err());
        let date = single_row_list(
            Arc::new(Date32Array::from(vec![i32::MIN])),
            Field::new("item", DataType::Date32, true),
        );
        assert!(pg_array_literals(&date).is_err());
    }

    #[test]
    fn string_elements_drop_nul_characters() {
        let list = text_list(vec![Some(vec![Some("a\0b\0"), Some("\0")])]);
        assert_eq!(literals(&list), vec![Some(r#"{"ab",""}"#.to_string())]);
    }

    #[test]
    fn non_list_input_is_an_error() {
        assert!(pg_array_literals(&Int64Array::from(vec![1])).is_err());
    }
}
