//! `get_field`, which `struct['field']` and `struct.field` also are, but NULL for a NULL struct
//! or map.
//!
//! DataFusion returns the child array as it is. Where the struct is NULL that may hold a value:
//! the one of a `CASE` branch that was not taken, or what the source left there.

use arrow::array::Array;
use arrow::compute::{is_null, nullif};
use arrow_schema::{DataType, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result};
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, ExpressionPlacement, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
struct StructFieldFunc {
    inner: GetFieldFunc,
}

impl ScalarUDFImpl for StructFieldFunc {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        self.inner.schema_name(args)
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some((base, path)) = args.args.split_first() else {
            return self.inner.invoke_with_args(args);
        };
        let mut value = base.clone();
        for name in path {
            let parent = value.to_array(1)?;
            value = self.inner.invoke_with_args(ScalarFunctionArgs {
                args: vec![value, name.clone()],
                ..args.clone()
            })?;
            if let ColumnarValue::Array(field) = &value
                && parent.is_nullable()
            {
                value = ColumnarValue::Array(nullif(field, &is_null(&parent)?)?);
            }
        }
        Ok(value)
    }
    fn placement(&self, args: &[ExpressionPlacement]) -> ExpressionPlacement {
        self.inner.placement(args)
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

/// Replaces DataFusion's `get_field`, whichever syntax a query used.
#[derive(Debug)]
pub struct StructFieldRewrite {
    get_field: Arc<ScalarUDF>,
}

impl Default for StructFieldRewrite {
    fn default() -> Self {
        Self {
            get_field: Arc::new(ScalarUDF::from(StructFieldFunc {
                inner: GetFieldFunc::new(),
            })),
        }
    }
}

impl FunctionRewrite for StructFieldRewrite {
    fn name(&self) -> &str {
        "struct_field"
    }

    fn rewrite(
        &self,
        expr: Expr,
        _schema: &DFSchema,
        _config: &ConfigOptions,
    ) -> Result<Transformed<Expr>> {
        Ok(match expr {
            Expr::ScalarFunction(ScalarFunction { func, args })
                if func.inner().is::<GetFieldFunc>() =>
            {
                Transformed::yes(self.get_field.call(args))
            }
            expr => Transformed::no(expr),
        })
    }
}
