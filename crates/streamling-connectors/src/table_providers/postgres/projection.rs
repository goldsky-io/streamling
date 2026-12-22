use arrow_schema::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::{Result, ToDFSchema};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use std::sync::Arc;
use streamling_core::data::COLUMN_NAME_OP;
use streamling_core::functions::decimal_arb_ops::{
    DecimalArbToCompactStringFunc, DecimalArbToStringFunc, LegacyWideIntToDecimalArbFunc,
};
use streamling_core::functions::json_string::{JsonStringCompactDecimalsFunc, JsonStringFunc};
use streamling_core::functions::pg_array_literal::PgArrayLiteralFunc;
use streamling_core::types::decimal_arb::DecimalArbType;
use streamling_core::types::decimal_arb_legacy::legacy_wide_int_kind;
use streamling_core::utils::pg::{PgTypeOptions, native_array_type_info};
// The retired U256/I256 imports are gone; only
// decimal_arb and nested types need projection to Utf8 for PG insert.

/// Build projection expressions to convert decimal_arb and nested types to
/// Utf8 for PostgreSQL insertion. (The U256/I256 paths are retired.)
/// `compact_decimals` renders decimal_arb without fractional trailing zeros;
/// `native_arrays` renders a list of scalars as a Postgres array literal.
pub fn build_projection_for_postgres(
    state: &dyn Session,
    input: Arc<dyn ExecutionPlan>,
    input_schema: &SchemaRef,
    type_options: PgTypeOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    let compact_decimals = type_options.compact_decimals;
    let df_schema = input_schema.clone().to_dfschema()?;
    let mut projection_exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> =
        Vec::new();
    let mut needs_projection = false;

    for f in input_schema.fields() {
        let is_decimal_arb = DecimalArbType::is_decimal_arb_field(f);
        // Retired plugin wide-int columns are upgraded to decimal_arb first,
        // then projected to text like any decimal_arb; left alone they bound
        // their raw big-endian bytes into a BYTEA column.
        let is_legacy_wide_int = legacy_wide_int_kind(f).is_some();
        let is_native_array = type_options.native_arrays && native_array_type_info(f).is_some();
        let is_nested_json = matches!(
            f.data_type(),
            datafusion::arrow::datatypes::DataType::Struct(_)
                | datafusion::arrow::datatypes::DataType::List(_)
                | datafusion::arrow::datatypes::DataType::LargeList(_)
                | datafusion::arrow::datatypes::DataType::FixedSizeList(_, _)
                | datafusion::arrow::datatypes::DataType::Map(_, _)
        );

        let is_text = matches!(
            f.data_type(),
            datafusion::arrow::datatypes::DataType::Utf8
                | datafusion::arrow::datatypes::DataType::LargeUtf8
                | datafusion::arrow::datatypes::DataType::Utf8View
        );

        let logical_expr: datafusion::logical_expr::Expr = if is_decimal_arb || is_legacy_wide_int {
            needs_projection = true;
            let column = datafusion::logical_expr::Expr::Column(
                datafusion::common::Column::from_name(f.name()),
            );
            let decimal = if is_legacy_wide_int {
                datafusion::logical_expr::Expr::ScalarFunction(
                    datafusion::logical_expr::expr::ScalarFunction {
                        func: Arc::new(datafusion::logical_expr::ScalarUDF::from(
                            LegacyWideIntToDecimalArbFunc::new(),
                        )),
                        args: vec![column],
                    },
                )
            } else {
                column
            };
            datafusion::logical_expr::Expr::ScalarFunction(
                datafusion::logical_expr::expr::ScalarFunction {
                    func: Arc::new(if compact_decimals {
                        datafusion::logical_expr::ScalarUDF::from(
                            DecimalArbToCompactStringFunc::new(),
                        )
                    } else {
                        datafusion::logical_expr::ScalarUDF::from(DecimalArbToStringFunc::new())
                    }),
                    args: vec![decimal],
                },
            )
            .alias(f.name())
        } else if is_native_array {
            needs_projection = true;
            datafusion::logical_expr::Expr::ScalarFunction(
                datafusion::logical_expr::expr::ScalarFunction {
                    func: Arc::new(datafusion::logical_expr::ScalarUDF::from(
                        PgArrayLiteralFunc::new(),
                    )),
                    args: vec![datafusion::logical_expr::Expr::Column(
                        datafusion::common::Column::from_name(f.name()),
                    )],
                },
            )
            .alias(f.name())
        } else if is_nested_json {
            needs_projection = true;
            datafusion::logical_expr::Expr::ScalarFunction(
                datafusion::logical_expr::expr::ScalarFunction {
                    func: Arc::new(if compact_decimals {
                        datafusion::logical_expr::ScalarUDF::from(
                            JsonStringCompactDecimalsFunc::new(),
                        )
                    } else {
                        datafusion::logical_expr::ScalarUDF::from(JsonStringFunc::new())
                    }),
                    args: vec![datafusion::logical_expr::Expr::Column(
                        datafusion::common::Column::from_name(f.name()),
                    )],
                },
            )
            .alias(f.name())
        } else if is_text && f.name() != COLUMN_NAME_OP {
            // Postgres text cannot hold NUL and rejects the statement (22021),
            // so the sink would retry the batch forever; Mirror drops NUL too.
            // Here, not at bind: deduplication runs on this output, and two
            // keys that differ only by NUL are one key in the table.
            needs_projection = true;
            datafusion::functions::string::replace()
                .call(vec![
                    datafusion::logical_expr::Expr::Column(datafusion::common::Column::from_name(
                        f.name(),
                    )),
                    datafusion::logical_expr::lit("\0"),
                    datafusion::logical_expr::lit(""),
                ])
                .alias(f.name())
        } else {
            datafusion::logical_expr::Expr::Column(datafusion::common::Column::from_name(f.name()))
        };

        let phys = state.create_physical_expr(logical_expr, &df_schema)?;
        projection_exprs.push((phys, f.name().to_string()));
    }

    if needs_projection {
        Ok(Arc::new(ProjectionExec::try_new(projection_exprs, input)?))
    } else {
        Ok(input)
    }
}
