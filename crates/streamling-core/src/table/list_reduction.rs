//! A list value is an explicit group boundary. Store its reduced values in the
//! parent table row, so a later replacement or delete uses the usual table key.
use crate::{error::Result, streamling_user_bail, topology::ListReduction};
use arrow::array::{Array, AsArray, ListArray, StructArray};
use arrow::buffer::OffsetBuffer;
use arrow::compute::{concat_batches, filter, is_not_null};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, LogicalPlan, Projection, Volatility, create_udf};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use streamling_common::grouped::GroupedQuery;

/// Bind the reduction to the projected column once during planning.
pub async fn project(plan: LogicalPlan, reduction: &ListReduction) -> Result<LogicalPlan> {
    let LogicalPlan::Projection(project) = plan else {
        streamling_user_bail!("reduce_list requires a table SELECT projection")
    };
    let index = project.schema.inner().index_of(&reduction.column)?;
    let data_type = project.schema.field(index).data_type();
    let DataType::List(item) = data_type else {
        streamling_user_bail!("reduce_list requires a list of structs")
    };
    let DataType::Struct(fields) = item.data_type() else {
        streamling_user_bail!("reduce_list requires struct items")
    };
    let query =
        GroupedQuery::for_items(Arc::new(Schema::new(fields.clone())), &reduction.sql).await?;
    let child = Arc::new(Field::new(
        "item",
        DataType::Struct(query.output_schema().fields.clone()),
        false,
    ));
    let output_type = DataType::List(child.clone());
    let reduce = create_udf(
        &format!("reduce_list_{:x}", Sha256::digest(reduction.sql.as_bytes())),
        vec![data_type.clone()],
        output_type,
        Volatility::Immutable,
        Arc::new(move |args| {
            let values = args[0].clone().into_array(match &args[0] {
                ColumnarValue::Array(a) => a.len(),
                ColumnarValue::Scalar(_) => 1,
            })?;
            let lists = values.as_list::<i32>();
            let mut output = Vec::with_capacity(lists.len());
            let mut lengths = Vec::with_capacity(lists.len());
            for values in lists.iter() {
                let Some(values) = values else {
                    lengths.push(0);
                    continue;
                };
                let rows = if values.null_count() == 0 {
                    values
                } else {
                    filter(values.as_ref(), &is_not_null(values.as_ref())?)?
                };
                let batch = RecordBatch::from(rows.as_struct());
                let grouped = query.complete(&batch).map_err(DataFusionError::from)?;
                lengths.push(grouped.num_rows());
                output.push(grouped);
            }
            let values = concat_batches(query.output_schema(), &output)?;
            let array = ListArray::try_new(
                child.clone(),
                OffsetBuffer::from_lengths(lengths),
                Arc::new(StructArray::from(values)),
                lists.nulls().cloned(),
            )?;
            match &args[0] {
                ColumnarValue::Scalar(_) => Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &array, 0,
                )?)),
                ColumnarValue::Array(_) => Ok(ColumnarValue::Array(Arc::new(array))),
            }
        }),
    );
    let mut expr = project.expr;
    expr[index] = reduce
        .call(vec![expr[index].clone().unalias()])
        .alias(&reduction.column);
    Ok(LogicalPlan::Projection(Projection::try_new(
        expr,
        project.input,
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Float64Type, Int64Type};
    use datafusion::prelude::SessionContext;

    #[tokio::test]
    async fn preserves_parent_rows_and_reduces_only_their_non_null_items() {
        let fields = vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("v", DataType::Float64, true),
        ];
        let schema = Arc::new(Schema::new(vec![Field::new(
            "observations",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(fields.into()),
                true,
            ))),
            true,
        )]));
        let json = br#"{"observations":null}
{"observations":[]}
{"observations":[null,{"k":"a","v":2},{"k":"a","v":4},{"k":"a","v":null},{"k":null,"v":99}]}
{"observations":[{"k":"a","v":8}]}
"#;
        let batch = arrow::json::ReaderBuilder::new(schema)
            .build(std::io::Cursor::new(json))
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let ctx = SessionContext::new();
        ctx.register_batch("blocks", batch).unwrap();
        let plan = ctx
            .state()
            .create_logical_plan("SELECT observations AS scores FROM blocks")
            .await
            .unwrap();
        let reduction = ListReduction {
            column: "scores".into(),
            sql: "SELECT k, avg(v) AS mean, count(*) AS n FROM items GROUP BY k".into(),
        };
        let plan = project(plan, &reduction).await.unwrap();
        let batches = ctx
            .execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let scores = batches[0].column(0).as_list::<i32>();
        assert!(scores.is_null(0));
        assert!(scores.is_valid(1) && scores.value_length(1) == 0);
        for (index, mean, n) in [(2, 3.0, 3), (3, 8.0, 1)] {
            let value = scores.value(index);
            let groups = value.as_struct();
            assert_eq!(groups.len(), 1);
            assert_eq!(groups.column(0).as_string::<i32>().value(0), "a");
            assert_eq!(
                groups.column(1).as_primitive::<Float64Type>().value(0),
                mean
            );
            assert_eq!(groups.column(2).as_primitive::<Int64Type>().value(0), n);
        }
    }
}
