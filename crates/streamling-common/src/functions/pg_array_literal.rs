use crate::functions::util::{get_array_from_arg, validate_arg_count};
use crate::streamling_err;
use crate::types::decimal_arb::{DecimalArbType, DecimalArbValue};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field};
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
    compact_decimals: bool,
}

impl PgArrayLiteralFunc {
    /// `compact_decimals` renders `decimal_arb` elements without fractional
    /// trailing zeros, as the sink option does for scalar columns.
    pub fn new(compact_decimals: bool) -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
            compact_decimals,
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
        let nullable = args.arg_fields.first().is_none_or(|f| f.is_nullable());
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        validate_arg_count(&args, 1, Some(1), self.name())?;
        let array = get_array_from_arg(&args.args[0])?;
        let literals = pg_array_literals(array.as_ref(), self.compact_decimals)?;
        Ok(ColumnarValue::Array(Arc::new(literals)))
    }
}

/// One Postgres array literal per row of a list (or list of lists) column; a
/// null row stays null. Every scalar element is double-quoted, so commas,
/// braces, whitespace, an empty string and the text `NULL` survive as data.
pub fn pg_array_literals(list: &dyn Array, compact_decimals: bool) -> Result<StringArray> {
    let rows = render_list(list, compact_decimals)?
        .ok_or_else(|| streamling_err!("expected a list column, got {:?}", list.data_type()))?;
    Ok(StringArray::from(rows))
}

/// Each row of `array` as `{...}`, or `None` when `array` is not a list.
fn render_list(array: &dyn Array, compact_decimals: bool) -> Result<Option<Vec<Option<String>>>> {
    let Some((values, element, rows)) = list_rows(array) else {
        return Ok(None);
    };
    let elements = match render_list(values.as_ref(), compact_decimals)? {
        Some(nested) => nested,
        None => scalar_texts(values.as_ref(), element, compact_decimals)?
            .into_iter()
            .map(|text| text.map(|text| quote(&text)))
            .collect(),
    };
    Ok(Some(
        rows.into_iter()
            .enumerate()
            .map(|(row, range)| {
                array.is_valid(row).then(|| {
                    let items: Vec<&str> = elements[range]
                        .iter()
                        .map(|element| element.as_deref().unwrap_or("NULL"))
                        .collect();
                    format!("{{{}}}", items.join(","))
                })
            })
            .collect(),
    ))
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
fn scalar_texts(
    array: &dyn Array,
    field: &Field,
    compact_decimals: bool,
) -> Result<Vec<Option<String>>> {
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
                        Ok(if compact_decimals {
                            value.to_compact_string()
                        } else {
                            value.to_canonical_string()
                        })
                    })
                    .transpose()
            })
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
    Ok((0..array.len())
        .map(|i| {
            array
                .is_valid(i)
                .then(|| format!("{prefix}{}", formatter.value(i)))
        })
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
    use datafusion::arrow::datatypes::Int64Type;

    fn literals(list: &dyn Array, compact_decimals: bool) -> Vec<Option<String>> {
        pg_array_literals(list, compact_decimals)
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
    fn null_empty_and_null_element_rows() {
        let list = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(1), Some(-2), None]),
            None,
            Some(vec![]),
        ]);
        assert_eq!(
            literals(&list, false),
            vec![
                Some(r#"{"1","-2",NULL}"#.to_string()),
                None,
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
            literals(&list, false),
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
            literals(&list.slice(1, 2), false),
            vec![Some(r#"{"a","b"}"#.to_string()), None]
        );
    }

    #[test]
    fn nested_lists_render_as_multidimensional_arrays() {
        let inner = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(1), Some(2)]),
            Some(vec![Some(3), None]),
        ]);
        let outer = ListArray::new(
            Arc::new(Field::new("item", inner.data_type().clone(), true)),
            OffsetBuffer::from_lengths([2]),
            Arc::new(inner),
            None,
        );
        assert_eq!(
            literals(&outer, false),
            vec![Some(r#"{{"1","2"},{"3",NULL}}"#.to_string())]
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
            literals(&large, false),
            vec![
                Some(r#"{"true","false",NULL}"#.to_string()),
                Some(r#"{"true"}"#.to_string()),
            ]
        );
        let fixed = FixedSizeListArray::new(item, 2, values, None);
        assert_eq!(
            literals(&fixed.slice(1, 1), false),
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
        assert_eq!(
            literals(&bytea, false),
            vec![Some(r#"{"\\x01ab"}"#.to_string())]
        );

        let decimal = single_row_list(
            Arc::new(
                Decimal128Array::from(vec![12345i128, -5])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
            Field::new("item", DataType::Decimal128(10, 2), true),
        );
        assert_eq!(
            literals(&decimal, false),
            vec![Some(r#"{"123.45","-0.05"}"#.to_string())]
        );

        let float = single_row_list(
            Arc::new(Float64Array::from(vec![1.5, f64::NAN])),
            Field::new("item", DataType::Float64, true),
        );
        assert_eq!(
            literals(&float, false),
            vec![Some(r#"{"1.5","NaN"}"#.to_string())]
        );

        let int = single_row_list(
            Arc::new(Int64Array::from(vec![i64::MIN])),
            Field::new("item", DataType::Int64, true),
        );
        assert_eq!(
            literals(&int, false),
            vec![Some(r#"{"-9223372036854775808"}"#.to_string())]
        );
    }

    #[test]
    fn decimal_arb_elements_follow_compact_decimals() {
        let field = DecimalArbType::field("item", 100, 18, true).unwrap();
        let value: DecimalArbValue = "1.5".parse().unwrap();
        let bytes = value.to_canonical_bytes_at_scale(18);
        let list = single_row_list(
            Arc::new(LargeBinaryArray::from(vec![Some(bytes.as_slice()), None])),
            field,
        );
        assert_eq!(
            literals(&list, false),
            vec![Some(r#"{"1.500000000000000000",NULL}"#.to_string())]
        );
        assert_eq!(
            literals(&list, true),
            vec![Some(r#"{"1.5",NULL}"#.to_string())]
        );
    }

    #[test]
    fn non_list_input_is_an_error() {
        assert!(pg_array_literals(&Int64Array::from(vec![1]), false).is_err());
    }
}
