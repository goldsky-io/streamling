use crate::formats::FromArrowConverter;
use crate::formats::json::FromArrowToJsonConverter;
use crate::functions::util::{get_array_from_arg, validate_arg_count};
use datafusion::arrow::array::{AsArray, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

use crate::{streamling_err, streamling_user_bail, streamling_user_err};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct JsonStringFunc {
    signature: Signature,
}

impl Default for JsonStringFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl JsonStringFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
        }
    }

    /// `return_field_from_args` shared with [`JsonStringCompactDecimalsFunc`].
    fn utf8_field(name: &str, args: ReturnFieldArgs) -> Result<arrow_schema::FieldRef> {
        if args.arg_fields.len() != 1 {
            streamling_user_bail!("{} expects exactly 1 argument", name);
        }
        Ok(Arc::new(Field::new(name, DataType::Utf8, true)))
    }

    /// `invoke_with_args` shared with [`JsonStringCompactDecimalsFunc`].
    fn render_json(
        name: &str,
        args: ScalarFunctionArgs,
        compact_decimals: bool,
    ) -> Result<ColumnarValue> {
        validate_arg_count(&args, 1, None, name)?;
        let array = get_array_from_arg(&args.args[0])?;

        // If Utf8/LargeUtf8/Utf8View, produce JSON-quoted strings directly.
        if matches!(
            array.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            let mut builder = StringBuilder::new();
            let len = array.len();
            for i in 0..len {
                if array.is_null(i) {
                    builder.append_null();
                } else {
                    let s: &str = match array.data_type() {
                        DataType::Utf8 => array.as_string::<i32>().value(i),
                        DataType::LargeUtf8 => array.as_string::<i64>().value(i),
                        DataType::Utf8View => array.as_string_view().value(i),
                        _ => unreachable!("type checked above"),
                    };
                    let quoted = serde_json::to_string(s)
                        .map_err(|e| streamling_err!("Failed to JSON-quote string: {}", e))?;
                    builder.append_value(quoted);
                }
            }
            return Ok(ColumnarValue::Array(Arc::new(builder.finish())));
        }

        // Batch convert entire column at once for efficiency
        let mut builder = StringBuilder::new();
        // Keep the argument's field metadata: a decimal_arb is only
        // recognisable by its extension keys, and without them the writer
        // rendered the canonical bytes as hex.
        let metadata = args
            .arg_fields
            .first()
            .map(|f| f.metadata().clone())
            .unwrap_or_default();
        let column = args
            .arg_fields
            .first()
            .map_or("argument", |f| f.name().as_str());
        let field = Field::new("v", array.data_type().clone(), true).with_metadata(metadata);
        let schema = Arc::new(Schema::new(vec![field]));
        let converter = FromArrowToJsonConverter::new().with_compact_decimals(compact_decimals);

        let batch = RecordBatch::try_new(schema.clone(), vec![array.clone()])?;
        let rows = converter.convert_from_batch(&batch)?; // one JSON object per row

        for (i, row_bytes) in rows.iter().enumerate() {
            if i < array.len() && array.is_null(i) {
                builder.append_null();
                continue;
            }
            let json_obj = String::from_utf8(row_bytes.clone())
                .map_err(|e| streamling_user_err!("Invalid UTF8 in JSON: {}", e))?;
            reject_repeated_keys(&json_obj, column)?;
            let v: serde_json::Value = serde_json::from_str(&json_obj)
                .map_err(|e| streamling_user_err!("Failed to parse JSON: {}", e))?;
            let Some(value) = v.get("v") else {
                return Err(streamling_err!("Missing field 'v' in JSON object").into());
            };
            builder.append_value(value.to_string());
        }

        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Fails on a JSON object in `row` (one `{"v": ..}` row of the converter)
/// that repeats a key: an Arrow map may, but a JSON object read back (and a
/// Postgres JSONB value) keeps only the last value, so writing it would drop
/// the others without an error. The error names `column` and the key's path.
fn reject_repeated_keys(row: &str, column: &str) -> Result<()> {
    use serde::de::{DeserializeSeed, Error, MapAccess, SeqAccess, Visitor};

    struct Check(String);
    impl<'de> DeserializeSeed<'de> for Check {
        type Value = ();
        fn deserialize<D: serde::Deserializer<'de>>(
            self,
            d: D,
        ) -> std::result::Result<(), D::Error> {
            d.deserialize_any(self)
        }
    }
    impl<'de> Visitor<'de> for Check {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a JSON value")
        }
        fn visit_bool<E>(self, _: bool) -> std::result::Result<(), E> {
            Ok(())
        }
        fn visit_i64<E>(self, _: i64) -> std::result::Result<(), E> {
            Ok(())
        }
        fn visit_u64<E>(self, _: u64) -> std::result::Result<(), E> {
            Ok(())
        }
        fn visit_f64<E>(self, _: f64) -> std::result::Result<(), E> {
            Ok(())
        }
        fn visit_str<E>(self, _: &str) -> std::result::Result<(), E> {
            Ok(())
        }
        fn visit_unit<E>(self) -> std::result::Result<(), E> {
            Ok(())
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<(), A::Error> {
            let mut i = 0;
            while seq
                .next_element_seed(Check(format!("{}[{i}]", self.0)))?
                .is_some()
            {
                i += 1;
            }
            Ok(())
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
            let mut seen = std::collections::HashSet::new();
            while let Some(key) = map.next_key::<String>()? {
                let path = format!("{}.{key}", self.0);
                if !seen.contains(&key) {
                    seen.insert(key);
                } else {
                    // Object path and key, split by a unit separator.
                    return Err(A::Error::custom(format!("{}\u{1f}{key}", self.0)));
                }
                map.next_value_seed(Check(path))?;
            }
            Ok(())
        }
    }

    let mut de = serde_json::Deserializer::from_str(row);
    Check(String::new()).deserialize(&mut de).map_err(|e| {
        let message = e.to_string();
        let Some((path, key)) = message.split_once('\u{1f}') else {
            return streamling_err!("unreadable JSON row from the converter: {message}").into();
        };
        let key = key.split(" at line").next().unwrap_or(key);
        // The converter wraps the value as `{"v": ..}`: drop that step.
        let path = path.strip_prefix(".v").unwrap_or(path);
        streamling_user_err!(
            "`{column}{path}` repeats key \"{key}\" in one row; a JSON object holds one \
             value per key, so the earlier values would be lost"
        )
        .into()
    })
}

impl ScalarUDFImpl for JsonStringFunc {
    fn name(&self) -> &str {
        "json_string"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Err(streamling_err!("return_field_from_args should be called instead").into())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<arrow_schema::FieldRef> {
        JsonStringFunc::utf8_field(self.name(), args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        JsonStringFunc::render_json(self.name(), args, false)
    }
}

/// [`JsonStringFunc`] rendering nested `decimal_arb` leaves without
/// fractional trailing zeros: the sink-internal projection for
/// `compact_decimals`. Not a SQL function.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct JsonStringCompactDecimalsFunc {
    signature: Signature,
}

impl Default for JsonStringCompactDecimalsFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl JsonStringCompactDecimalsFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for JsonStringCompactDecimalsFunc {
    fn name(&self) -> &str {
        "json_string_compact_decimals"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Err(streamling_err!("return_field_from_args should be called instead").into())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<arrow_schema::FieldRef> {
        JsonStringFunc::utf8_field(self.name(), args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        JsonStringFunc::render_json(self.name(), args, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, ArrayRef, Int32Array, StringArray, StructArray};
    use datafusion::arrow::datatypes::Fields;
    use datafusion::common::ScalarValue;

    fn make_args_from_array(array: ArrayRef, field_name: &str) -> ScalarFunctionArgs {
        let arg_field = Arc::new(Field::new(field_name, array.data_type().clone(), true));
        let return_field = Arc::new(Field::new("gs_json_string", DataType::Utf8, true));
        ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(array)],
            arg_fields: vec![arg_field],
            number_rows: 1,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        }
    }

    #[test]
    fn test_gs_json_string_int_scalar() {
        let func = JsonStringFunc::new();
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(ScalarValue::Int64(Some(42)))],
            arg_fields: vec![Arc::new(Field::new("v", DataType::Int64, true))],
            number_rows: 1,
            return_field: Arc::new(Field::new("r", DataType::Utf8, true)),
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        let out = func.invoke_with_args(args).unwrap();
        let arr = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!("expected array"),
        };
        let s = arr.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(s.len(), 1);
        assert_eq!(s.value(0), "42");
    }

    #[test]
    fn test_gs_json_string_utf8_array() {
        let func = JsonStringFunc::new();
        let arr: ArrayRef = Arc::new(StringArray::from(vec![Some("x"), None, Some("y")]));
        let args = make_args_from_array(arr, "v");
        let out = func.invoke_with_args(args).unwrap();
        let s = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!("expected array"),
        };
        let s = s.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(s.len(), 3);
        // Strings appear quoted in JSON
        assert_eq!(s.value(0), "\"x\"");
        assert!(s.is_null(1));
        assert_eq!(s.value(2), "\"y\"");
    }

    #[test]
    fn test_gs_json_string_utf8_view_array() {
        use datafusion::arrow::array::StringViewArray;

        let func = JsonStringFunc::new();
        let long_calldata = "0x1234567890abcdef\"quoted\"\\slash";
        let arr: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some("short"),
            None,
            Some(long_calldata),
        ]));
        let args = make_args_from_array(arr, "v");
        let out = func.invoke_with_args(args).unwrap();
        let s = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!("expected array"),
        };
        let s = s.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(s.len(), 3);
        assert_eq!(s.value(0), "\"short\"");
        assert!(s.is_null(1));
        assert_eq!(s.value(2), serde_json::to_string(long_calldata).unwrap());
    }

    #[test]
    fn test_gs_json_string_struct() {
        let func = JsonStringFunc::new();
        // Build a struct with fields a:int and b:utf8 for two rows
        let a: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        let b: ArrayRef = Arc::new(StringArray::from(vec![Some("foo"), Some("bar")]));
        let fields = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        let struct_arr = Arc::new(StructArray::try_new(fields.clone(), vec![a, b], None).unwrap());
        let args = make_args_from_array(struct_arr as ArrayRef, "v");
        let out = func.invoke_with_args(args).unwrap();
        let s = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!("expected array"),
        };
        let s = s.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(s.len(), 2);
        // Order of fields is deterministic as constructed
        assert_eq!(s.value(0), "{\"a\":1,\"b\":\"foo\"}");
        assert_eq!(s.value(1), "{\"a\":2,\"b\":\"bar\"}");
    }

    #[test]
    fn compact_variant_drops_fractional_trailing_zeros_in_nested_decimal_arb() {
        use crate::types::decimal_arb::{DecimalArbArrayBuilder, DecimalArbType};
        let amount = DecimalArbType::field("amount", 100, 18, true).unwrap();
        let mut builder = DecimalArbArrayBuilder::with_capacity(2, "amount", 100, 18).unwrap();
        builder.append_str("5").unwrap();
        builder.append_str("-1.5").unwrap();
        let amounts: ArrayRef = Arc::new(builder.finish().into_inner().0);
        let structs: ArrayRef =
            Arc::new(StructArray::try_new(vec![amount].into(), vec![amounts], None).unwrap());
        let render = |func: &dyn ScalarUDFImpl| {
            let out = func
                .invoke_with_args(make_args_from_array(structs.clone(), "v"))
                .unwrap();
            let ColumnarValue::Array(out) = out else {
                panic!("expected array")
            };
            let out = out.as_any().downcast_ref::<StringArray>().unwrap().clone();
            (0..out.len())
                .map(|i| out.value(i).to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            render(&JsonStringCompactDecimalsFunc::new()),
            [r#"{"amount":"5"}"#, r#"{"amount":"-1.5"}"#]
        );
        assert_eq!(
            render(&JsonStringFunc::new())[0],
            r#"{"amount":"5.000000000000000000"}"#
        );
    }
}
