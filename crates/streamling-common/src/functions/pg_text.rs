use crate::functions::util::{get_array_from_arg, validate_arg_count};
use crate::streamling_user_bail;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, GenericStringArray, OffsetSizeTrait, StringViewArray,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

/// A text column as Postgres can store it: without NUL characters, which
/// Postgres text cannot hold. Mirror's `PostgresRowConverter` drops them too.
/// For the Postgres sink; not a SQL function.
///
/// A column with no NUL comes back as the same array, and the output field is
/// the input field: a sink whose data has none keeps the plan output it had.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct PgTextFunc {
    signature: Signature,
}

impl Default for PgTextFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl PgTextFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for PgTextFunc {
    fn name(&self) -> &str {
        "pg_text"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [text] => Ok(text.clone()),
            _ => streamling_user_bail!("{} expects exactly 1 argument", self.name()),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<arrow_schema::FieldRef> {
        match args.arg_fields {
            [text] => Ok(Arc::clone(text)),
            _ => streamling_user_bail!("{} expects exactly 1 argument", self.name()),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        validate_arg_count(&args, 1, Some(1), self.name())?;
        let array = get_array_from_arg(&args.args[0])?;
        Ok(ColumnarValue::Array(without_nul(array)?))
    }
}

/// `array` without NUL characters in its values: the same array when it has
/// none.
pub fn without_nul(array: ArrayRef) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Utf8 => Ok(offset_text_without_nul::<i32>(array)),
        DataType::LargeUtf8 => Ok(offset_text_without_nul::<i64>(array)),
        DataType::Utf8View => {
            let text = array.as_string_view();
            if !text.iter().flatten().any(|value| value.contains('\0')) {
                return Ok(array);
            }
            let stripped: StringViewArray = text
                .iter()
                .map(|value| value.map(|value| value.replace('\0', "")))
                .collect();
            Ok(Arc::new(stripped))
        }
        other => streamling_user_bail!("pg_text expects a text column, got {other}"),
    }
}

fn offset_text_without_nul<O: OffsetSizeTrait>(array: ArrayRef) -> ArrayRef {
    let text = array.as_string::<O>();
    // One scan of the value buffer. It can hold bytes outside a sliced
    // array's rows: a zero byte there only costs the rebuild.
    if !text.value_data().contains(&0) {
        return array;
    }
    let stripped: GenericStringArray<O> = text
        .iter()
        .map(|value| value.map(|value| value.replace('\0', "")))
        .collect();
    Arc::new(stripped)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{LargeStringArray, StringArray};

    #[test]
    fn text_without_nul_is_the_same_array() {
        let arrays: [ArrayRef; 3] = [
            Arc::new(StringArray::from(vec![Some("a"), None, Some("")])),
            Arc::new(LargeStringArray::from(vec![Some("a"), None])),
            Arc::new(StringViewArray::from(vec![
                Some("a"),
                None,
                Some("longer than twelve bytes"),
            ])),
        ];
        for array in arrays {
            let out = without_nul(Arc::clone(&array)).unwrap();
            assert!(Arc::ptr_eq(&array, &out), "{}", array.data_type());
        }
    }

    #[test]
    fn nul_characters_are_removed_and_the_type_is_kept() {
        let values = vec![Some("a\0b\0"), None, Some("\0"), Some("plain")];
        let expected = vec![Some("ab"), None, Some(""), Some("plain")];
        let out = without_nul(Arc::new(StringArray::from(values.clone()))).unwrap();
        assert_eq!(out.as_string::<i32>(), &StringArray::from(expected.clone()));
        let out = without_nul(Arc::new(LargeStringArray::from(values.clone()))).unwrap();
        assert_eq!(
            out.as_string::<i64>(),
            &LargeStringArray::from(expected.clone())
        );
        let out = without_nul(Arc::new(StringViewArray::from(values))).unwrap();
        assert_eq!(out.as_string_view(), &StringViewArray::from(expected));
    }

    #[test]
    fn the_output_field_is_the_input_field() {
        use arrow_schema::Field;
        let field = Arc::new(Field::new("note", DataType::Utf8View, false).with_metadata(
            std::collections::HashMap::from([("k".to_string(), "v".to_string())]),
        ));
        let out = PgTextFunc::new()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &[Arc::clone(&field)],
                scalar_arguments: &[None],
            })
            .unwrap();
        assert_eq!(out, field);
    }
}
