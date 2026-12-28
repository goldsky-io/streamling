//! The schema a pipeline node declares is the one its plan produces.

use arrow::datatypes::{DataType, Field, FieldRef, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{Column, Result, internal_err};
use datafusion::execution::SessionState;
use datafusion::logical_expr::{
    ColumnarValue, Expr, Join, LogicalPlan, LogicalPlanBuilder, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility, lit,
};
use std::sync::Arc;
use streamling_common::types::decimal_arb::DecimalArbType;

use crate::operators::wrapping::optimize_node_input;
use crate::subqueries::{
    endless_scan, is_stream, refuse_leftover_subqueries, refuse_waiting_for_a_stream,
};

/// Makes `plan` declare every column with the type and decimal_arb metadata that
/// executing it produces.
///
/// A node captures the schema of the plan it wraps, and its readers are planned
/// against that. The plan of a query is declared before its functions are
/// rewritten and its types coerced: `CASE WHEN c THEN 0 ELSE v END` over a
/// decimal_arb `v` is an `Int64`.
/// The analyzed plan is not enough: an optimizer rule settles the scale of a
/// decimal_arb UNION, and only the physical plan has the fields of an UNNEST.
pub(crate) async fn declare_produced_schema(
    state: &SessionState,
    plan: LogicalPlan,
) -> Result<LogicalPlan> {
    let produced = produced_schema(state, &plan).await?;
    let declared = plan.schema();
    if declared.fields().len() != produced.fields().len() {
        return internal_err!(
            "the query declares the columns {:?}, but its plan has {:?}",
            declared.fields(),
            produced.fields()
        );
    }
    let mut as_declared = true;
    let columns: Vec<Expr> = declared
        .iter()
        .zip(produced.fields())
        .map(|((qualifier, declared), produced)| {
            let column = Expr::Column(Column::new(qualifier.cloned(), declared.name()));
            if same_type(declared, produced) {
                return column;
            }
            as_declared = false;
            ScalarUDF::from(ProducedAs::new(produced))
                .call(vec![column])
                .alias_qualified(qualifier.cloned(), declared.name())
        })
        .collect();
    if as_declared {
        return Ok(plan);
    }
    LogicalPlanBuilder::from(plan).project(columns)?.build()
}

/// The schema of the physical plan of `plan`. What it reads, sources and
/// pipeline nodes, is replaced by its schema: planning a scan can start it.
async fn produced_schema(state: &SessionState, plan: &LogicalPlan) -> Result<SchemaRef> {
    let plan = optimize_node_input(state, plan)?;
    refuse_leftover_subqueries(&plan)?;
    let plan = plan
        .transform_down_with_subqueries(|plan| {
            Ok(match plan {
                plan if is_stream(&plan) => {
                    Transformed::new(endless_scan(plan.schema())?, true, TreeNodeRecursion::Jump)
                }
                // DataFusion says of every cross join that it waits for both sides, which
                // is so for the left one only. Of a join with a filter it says which.
                LogicalPlan::Join(join) if join.on.is_empty() && join.filter.is_none() => {
                    let filter = Some(lit(true));
                    Transformed::yes(LogicalPlan::Join(Join { filter, ..join }))
                }
                plan => Transformed::no(plan),
            })
        })?
        .data;
    let physical = state
        .query_planner()
        .create_physical_plan(&plan, state)
        .await?;
    refuse_waiting_for_a_stream(&physical)?;
    Ok(physical.schema())
}

fn same_type(a: &Field, b: &Field) -> bool {
    let metadata = |field: &Field| {
        [
            DecimalArbType::EXTENSION_NAME_KEY,
            DecimalArbType::EXTENSION_METADATA_KEY,
            DecimalArbType::NATIVE_INT_KIND_KEY,
        ]
        .map(|key| field.metadata().get(key).cloned())
    };
    a.data_type() == b.data_type() && metadata(a) == metadata(b)
}

/// Declares its argument with the field it is produced with, and returns it as is.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ProducedAs {
    field: FieldRef,
    signature: Signature,
}

impl ProducedAs {
    fn new(field: &FieldRef) -> Self {
        Self {
            field: field.clone(),
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ProducedAs {
    fn name(&self) -> &str {
        "produced_as"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.field.data_type().clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let field = self.field.as_ref().clone();
        Ok(Arc::new(
            field.with_nullable(args.arg_fields[0].is_nullable()),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let value = args.args[0].clone();
        if value.data_type() != *self.field.data_type() {
            return internal_err!(
                "column '{}' is declared as {}, but its query produced {}",
                self.field.name(),
                self.field.data_type(),
                value.data_type()
            );
        }
        Ok(value)
    }
}
