//! Permissive front for DataFusion builtins whose argument coercion refuses
//! `decimal_arb` mixed with other types.
//!
//! `SELECT greatest(amount, 0)` failed before any decimal_arb rule could run:
//! `Projection::try_new` type-checks every function call while the SQL is
//! still being planned, and `greatest`'s own coercion has no common type for
//! `LargeBinary` and `Int64`. The `DecimalArbExprRewrite` that knows how to
//! coerce the literal only runs afterwards, in the analyzer. The same
//! sequencing broke `coalesce(amount, 0)`, `abs(amount)`, `array_has(vals, 0)`
//! and friends in the SELECT list, while the identical predicate in `WHERE`
//! planned fine (filters are typed leniently).
//!
//! A shim is registered under the builtin's name. When the builtin accepts
//! the argument types it is used untouched. When it refuses and one of the
//! arguments is, or may turn out to be, a decimal_arb, the shim reports the
//! types as they are so planning proceeds, and the rewrite replaces or
//! re-coerces the call. The analyzer then puts the arguments to the builtin
//! again ([`DecimalArbBuiltinShim::check`]). Should a mixed call still reach
//! execution, the shim fails loudly rather than letting the builtin read bytes.

use super::decimal_arb_ops::{container_fields, text_of_decimal_arb};
use crate::formats::decimal_arb_text::type_contains_decimal_arb;
use crate::streamling_user_err;
use crate::types::decimal_arb::DecimalArbType;
use arrow_schema::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

/// Does `field` carry the metadata of a decimal_arb?
fn with_decimal_arb_metadata(field: &FieldRef) -> bool {
    DecimalArbType::is_decimal_arb_field(field) || text_of_decimal_arb(field)
}

/// The first of the `types` with a decimal_arb in it, if they all are containers. `nvl` returns
/// it, where DataFusion's makes text of the containers.
pub(super) fn chosen_container(types: &[DataType]) -> Option<&DataType> {
    let mut containers = types.iter().filter(|dt| !dt.is_null());
    if containers.clone().any(|dt| container_fields(dt).is_empty()) {
        return None;
    }
    containers.find(|dt| type_contains_decimal_arb(dt))
}

/// DataFusion's error for arguments next to a container of decimal_arb, with what to do.
pub(super) fn no_common_type(function: &str, refused: DataFusionError) -> DataFusionError {
    refused.context(format!(
        "decimal_arb: the arguments of `{function}` have no common type; cast what they hold to \
         one DECIMAL(p, s)"
    ))
}

/// Is `dt` decimal_arb storage, or a list of it?
fn involves_large_binary(dt: &DataType) -> bool {
    match dt {
        DataType::LargeBinary => true,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            involves_large_binary(f.data_type())
        }
        _ => false,
    }
}

#[derive(Debug)]
pub struct DecimalArbBuiltinShim {
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

impl PartialEq for DecimalArbBuiltinShim {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}
impl Eq for DecimalArbBuiltinShim {}
impl std::hash::Hash for DecimalArbBuiltinShim {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.inner.hash(state);
    }
}

impl DecimalArbBuiltinShim {
    pub fn new(inner: Arc<ScalarUDF>) -> Self {
        Self {
            inner,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    /// Shim `inner` as a registrable UDF.
    pub fn wrap(inner: Arc<ScalarUDF>) -> ScalarUDF {
        ScalarUDF::from(Self::new(inner))
    }

    /// The builtin's own verdict on these argument types.
    fn inner_coerce(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let fields: Vec<FieldRef> = arg_types
            .iter()
            .map(|dt| Arc::new(Field::new("arg", dt.clone(), true)))
            .collect();
        let coerced = datafusion::logical_expr::type_coercion::functions::fields_with_udf(
            &fields,
            self.inner.as_ref(),
        )?;
        Ok(coerced.iter().map(|f| f.data_type().clone()).collect())
    }

    /// The builtin's error if `func` is a shim and the builtin refuses `args`. A call with a
    /// decimal_arb that the rewrite left alone fails once it is evaluated: behind a `COALESCE` or
    /// a `CASE` it may never be.
    pub(super) fn check(func: &ScalarUDF, args: &[FieldRef]) -> Result<()> {
        if let Some(shim) = func.inner().downcast_ref::<Self>()
            && !args.iter().any(with_decimal_arb_metadata)
        {
            let types: Vec<_> = args.iter().map(|arg| arg.data_type().clone()).collect();
            shim.inner_coerce(&types).map_err(|refused| {
                if types.iter().any(type_contains_decimal_arb) {
                    no_common_type(shim.name(), refused)
                } else {
                    refused
                }
            })?;
        }
        Ok(())
    }
}

impl ScalarUDFImpl for DecimalArbBuiltinShim {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if self.name() == "nvl" && chosen_container(arg_types).is_some() {
            return Ok(arg_types.to_vec());
        }
        match self.inner_coerce(arg_types) {
            Ok(types) => Ok(types),
            // decimal_arb may be among the arguments: leave the types alone and
            // let the analyzer rewrite coerce them. `return_field_from_args`
            // knows more than the types, and refuses what cannot be one.
            Err(_) => Ok(arg_types.to_vec()),
        }
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match self.inner.return_type(arg_types) {
            Ok(dt) => Ok(dt),
            Err(_) if arg_types.iter().any(involves_large_binary) => {
                // Provisional: a decimal_arb (or a list of them) comes out of
                // every shimmed builtin when one goes in. The rewrite replaces
                // the node before this type is relied on.
                Ok(arg_types
                    .iter()
                    .find(|t| involves_large_binary(t))
                    .cloned()
                    .unwrap_or(DataType::LargeBinary))
            }
            Err(e) => Err(e),
        }
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let arg_types: Vec<DataType> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let decimal = args
            .arg_fields
            .iter()
            .find(|f| with_decimal_arb_metadata(f));
        if self.name() == "nvl"
            && let Some(container) = chosen_container(&arg_types)
        {
            return Ok(Arc::new(Field::new("nvl", container.clone(), true)));
        }
        let refused = match self.inner_coerce(&arg_types) {
            Ok(_) => {
                let field = self.inner.return_field_from_args(args)?;
                // It coerces a decimal_arb to text. The rewrite does not, so
                // the text says what it stands for.
                return Ok(match decimal {
                    Some(decimal) if self.name() == "nvl" => {
                        let field = field.as_ref().clone();
                        Arc::new(field.with_metadata(decimal.metadata().clone()))
                    }
                    _ => field,
                });
            }
            Err(refused) => refused,
        };
        // Provisional field: a decimal_arb comes out when one goes in, at the
        // first decimal_arb argument's `(precision, scale)` (a list keeps its
        // element field). It exists so the SQL planner can type the enclosing
        // expression — `abs(amount) > 2` routes to `decimal_arb_gt` only if
        // the operand is visibly decimal_arb — and is replaced when the
        // analyzer rewrite substitutes the exact node.
        if let Some(field) = decimal {
            let element = Field::new("item", DataType::LargeBinary, true)
                .with_metadata(field.metadata().clone());
            // `make_array` builds a list of its arguments, and what reads or
            // changes a list has a type of its own; everything else shimmed
            // returns a value of the argument's kind.
            let list = arg_types
                .iter()
                .find(|dt| dt.is_list() && involves_large_binary(dt));
            let data_type = match (self.name(), list) {
                ("make_array" | "array_repeat", _) => DataType::List(Arc::new(element)),
                (
                    "array_has" | "array_has_all" | "array_has_any" | "array_position"
                    | "array_positions",
                    Some(_),
                ) => self.return_type(&arg_types)?,
                (name, Some(list)) if name.starts_with("array_") => list.clone(),
                // The list decides whether the rewrite takes the call.
                (name, None) if name.starts_with("array_") => {
                    return Err(no_common_type(name, refused));
                }
                _ => DataType::LargeBinary,
            };
            return Ok(Arc::new(
                Field::new(self.name(), data_type, true).with_metadata(field.metadata().clone()),
            ));
        }
        if !arg_types.iter().any(involves_large_binary) {
            return Err(refused);
        }
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&arg_types)?,
            true,
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arg_types: Vec<DataType> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        if self.inner_coerce(&arg_types).is_err() {
            return Err(DataFusionError::from(streamling_user_err!(
                "{}: argument types {:?} were admitted for a decimal_arb rewrite that did not \
                 happen; refusing to evaluate the builtin on raw decimal_arb bytes",
                self.name(),
                arg_types,
            )));
        }
        self.inner.invoke_with_args(args)
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        // The builtin's simplifier may assume its own coercion ran; only
        // consult it once the argument types are ones it accepts.
        let types = args
            .iter()
            .map(|a| info.get_data_type(a))
            .collect::<Result<Vec<_>>>();
        match types {
            Ok(types) if self.inner_coerce(&types).is_ok() => {
                self.inner.inner().simplify(args, info)
            }
            _ => Ok(ExprSimplifyResult::Original(args)),
        }
    }
    fn short_circuits(&self) -> bool {
        self.inner.inner().short_circuits()
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::logical_expr::ReturnFieldArgs;

    #[test]
    fn a_bare_large_binary_is_refused_after_the_rewrite_not_on_the_first_batch() {
        let coalesce = DecimalArbBuiltinShim::wrap(datafusion::functions::core::coalesce());
        let bytea: FieldRef = Arc::new(Field::new("b", DataType::LargeBinary, true));
        let int: FieldRef = Arc::new(Field::new("i", DataType::Int64, true));
        let field_of = |fields: &[FieldRef]| {
            coalesce.return_field_from_args(ReturnFieldArgs {
                arg_fields: fields,
                scalar_arguments: &[None, None],
            })
        };
        // The bytes may turn out to be a decimal_arb once the analyzer has
        // settled the inputs. If not, the builtin's error is the answer.
        let fields = [bytea, int.clone()];
        assert_eq!(
            field_of(&fields).unwrap().data_type(),
            &DataType::LargeBinary
        );
        let err = DecimalArbBuiltinShim::check(&coalesce, &fields).unwrap_err();
        assert!(err.to_string().contains("coalesce"), "{err}");
        // A decimal_arb argument keeps the provisional field for the rewrite.
        let decimal: FieldRef = Arc::new(DecimalArbType::field("d", 20, 2, true).unwrap());
        let out = field_of(&[decimal, int]).unwrap();
        assert!(DecimalArbType::is_decimal_arb_field(&out));
    }
}
