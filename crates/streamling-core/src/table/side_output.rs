//! Applies a table's SQL output to the table from inside its upstream's
//! `SideOutputExec`, before the upstream yields the batch to any consumer.
//! The apply's marks are stamped on the batch, so every node downstream of
//! the upstream reads the table as of the batch it is processing. A node on a
//! sibling branch, even one reading the same source, reads the latest rows.
//! The table's own node emits the applied rows too: see [`TableRows`].

use crate::checkpoints::checkpoint_management::{CheckpointMessage, extract_checkpoint_messages};
use crate::error::ResultExt;
use crate::operators::table_output::TableRows;
use crate::session::{SessionManager, simplify_context};
use crate::side_output::{SideOutputPlacement, SourceSideOutput};
use crate::streamling_err;
use crate::table::TableStore;
use crate::table::barrier::TableBarrier;
use crate::table::checkpoints::TableCheckpoints;
use crate::table::read::{bind_table_marks, mark_stamps};
use arrow::array::{AsArray, RecordBatch, RecordBatchOptions};
use arrow::compute::filter_record_batch;
use arrow::datatypes::{Fields, SchemaRef};
use async_trait::async_trait;
use datafusion::common::{DFSchema, Result};
use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_expr::PhysicalExpr;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

/// Applies each batch of the table's upstream to the table.
pub struct TableSideOutput {
    store: Arc<TableStore>,
    barrier: Option<TableBarrier>,
    projection: Vec<Expr>,
    filter: Option<Expr>,
    /// The table SQL's output schema, which the table was built from.
    output_schema: SchemaRef,
    /// Qualifies the columns in `projection` and `filter`.
    upstream: String,
    session_state: SessionState,
    compiled_query: Mutex<Option<Arc<CompiledQuery>>>,
    rows: Arc<TableRows>,
}

/// `projection` and `filter` compiled against one set of upstream fields.
struct CompiledQuery {
    fields: Fields,
    projection: Vec<Arc<dyn PhysicalExpr>>,
    filter: Option<Arc<dyn PhysicalExpr>>,
}

impl TableSideOutput {
    /// `sql_plan` is the table's SQL over `upstream`: a projection with an
    /// optional filter.
    pub fn try_new(
        store: Arc<TableStore>,
        sql_plan: &LogicalPlan,
        upstream: String,
        session_state: SessionState,
    ) -> Result<Self> {
        let (projection, filter) = SessionManager::extract_expressions_from_sql_query(sql_plan)?;
        Ok(Self {
            rows: Arc::new(TableRows::new(store.name())),
            store,
            barrier: None,
            projection,
            filter,
            output_schema: Arc::clone(sql_plan.schema().inner()),
            upstream,
            session_state,
            compiled_query: Mutex::new(None),
        })
    }

    /// Prepares the table for `checkpoints` at each marker, before the marker
    /// reaches any consumer, whose sink acknowledges it.
    pub fn with_checkpoints(mut self, checkpoints: Arc<TableCheckpoints>) -> Self {
        self.barrier = Some(TableBarrier::new(Arc::clone(&self.store), checkpoints));
        self
    }

    /// Every applied batch's rows, which the table's node has to take.
    pub fn rows(&self) -> Arc<TableRows> {
        Arc::clone(&self.rows)
    }

    async fn align(&self, partition: usize, width: usize, epoch: Option<u64>) -> Result<()> {
        if let Some(barrier) = &self.barrier {
            barrier
                .arrive(partition, width, epoch)
                .await
                .streamling_context(format!("table '{}' checkpoint", self.store.name()))?;
        }
        Ok(())
    }

    /// The table SQL's output for `batch`.
    fn evaluate(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let compiled_query = self.compiled_query(&batch.schema())?;
        let input = match &compiled_query.filter {
            Some(filter) => {
                let mask = filter.evaluate(batch)?.into_array(batch.num_rows())?;
                let mask = mask.as_boolean_opt().ok_or_else(|| {
                    DataFusionError::from(streamling_err!(
                        "table '{}': the filter must return booleans, got {}",
                        self.store.name(),
                        mask.data_type()
                    ))
                })?;
                filter_record_batch(batch, mask)?
            }
            None => batch.clone(),
        };
        let columns = compiled_query
            .projection
            .iter()
            .map(|expr| expr.evaluate(&input)?.into_array(input.num_rows()))
            .collect::<Result<Vec<_>>>()?;
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.output_schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(input.num_rows())),
        )?)
    }

    /// Compiled per set of fields because physical columns are positional,
    /// and an upstream may hand over its consumer's projection: a Kafka
    /// source without a filter does when the table is its only consumer.
    fn compiled_query(&self, schema: &SchemaRef) -> Result<Arc<CompiledQuery>> {
        let mut cache = self.compiled_query.lock();
        if let Some(compiled_query) = cache
            .as_ref()
            .filter(|compiled_query| compiled_query.fields == *schema.fields())
        {
            return Ok(Arc::clone(compiled_query));
        }
        let compiled_query = Arc::new(self.compile(schema)?);
        *cache = Some(Arc::clone(&compiled_query));
        Ok(compiled_query)
    }

    fn compile(&self, schema: &SchemaRef) -> Result<CompiledQuery> {
        let df_schema =
            DFSchema::try_from_qualified_schema(self.upstream.as_str(), schema.as_ref())?;
        // A SQL transform goes through the optimizer, whose simplifier can
        // change what a cast matches. The same SQL must give the same rows here.
        let simplifier = ExprSimplifier::new(simplify_context(
            &self.session_state,
            Arc::new(df_schema.clone()),
        ));
        let compile = |expr: &Expr| {
            let expr = simplifier.simplify(simplifier.coerce(expr.clone(), &df_schema)?)?;
            bind_table_marks(self.session_state.create_physical_expr(expr, &df_schema)?)
        };
        Ok(CompiledQuery {
            fields: schema.fields().clone(),
            projection: self.projection.iter().map(compile).collect::<Result<_>>()?,
            filter: self.filter.as_ref().map(compile).transpose()?,
        })
    }
}

#[async_trait]
impl SourceSideOutput for TableSideOutput {
    async fn process(&self, batch: &RecordBatch) -> Result<HashMap<String, String>> {
        let epochs: Vec<_> = extract_checkpoint_messages(batch.schema_ref().metadata())
            .into_iter()
            .filter_map(|message| match message {
                CheckpointMessage::Marker { epoch, .. } => Some(epoch),
                _ => None,
            })
            .collect();
        let rows = self.evaluate(batch)?;
        let marks = self.store.apply(&rows, &epochs).await?;
        let mut stamps = mark_stamps(marks);
        stamps.extend([self.rows.put(rows)]);
        Ok(stamps)
    }

    async fn checkpoint_partition(&self, partition: usize, width: usize, epoch: u64) -> Result<()> {
        self.align(partition, width, Some(epoch)).await
    }

    async fn finish_partition(&self, partition: usize, width: usize) -> Result<()> {
        self.align(partition, width, None).await
    }

    /// Readers of the source only see the rows its filter keeps.
    fn placement(&self) -> SideOutputPlacement {
        SideOutputPlacement::AfterSourceFilter
    }
}

impl fmt::Debug for TableSideOutput {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("TableSideOutput")
            .field("table", &self.store.name())
            .field("upstream", &self.upstream)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::COLUMN_NAME_OP;
    use crate::dynamic_table::DynamicTableRegistry;
    use crate::table::testing::store;
    use crate::table::{Table, VersionRetention};
    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::empty::EmptyTable;

    /// `extra` sits between `id` and `name`, so a projected batch moves `name`.
    fn src_fields() -> Vec<Field> {
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("extra", DataType::Utf8, true),
            Field::new("name", DataType::Utf8, true),
            Field::new(COLUMN_NAME_OP, DataType::Utf8, false),
        ]
    }

    /// The side output of table `t` (key `id`) defined by `sql` over `src`.
    async fn side_output(sql: &str) -> TableSideOutput {
        let session_manager = SessionManager::new(100, 10, DynamicTableRegistry::new(), 1).unwrap();
        session_manager
            .register_table(
                "src",
                Arc::new(EmptyTable::new(Arc::new(Schema::new(src_fields())))),
            )
            .unwrap();
        let (plan, upstream) = session_manager
            .create_supported_logical_plan(sql.to_string())
            .await
            .unwrap();
        let table = store(
            "t",
            plan.schema().inner(),
            &["id"],
            None,
            VersionRetention::Latest,
        )
        .unwrap();
        table.start().await.unwrap();
        TableSideOutput::try_new(
            Arc::new(table),
            &plan,
            upstream,
            session_manager.session_state(),
        )
        .unwrap()
    }

    fn src_batch(rows: &[(i64, &str)]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(src_fields())),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from(vec![None::<&str>; rows.len()])),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(StringArray::from(vec!["i"; rows.len()])),
            ],
        )
        .unwrap()
    }

    fn names(table: &Table, ids: &[i64]) -> Vec<Option<String>> {
        let keys: ArrayRef = Arc::new(Int64Array::from(ids.to_vec()));
        table
            .lookup(&[keys], "name", None)
            .unwrap()
            .as_string::<i32>()
            .iter()
            .map(|name| name.map(str::to_string))
            .collect()
    }

    #[tokio::test]
    async fn applies_the_whole_batch_before_returning() {
        let output = side_output("SELECT id, name FROM src").await;
        output
            .process(&src_batch(&[(1, "a"), (2, "b"), (1, "a2")]))
            .await
            .unwrap();
        assert_eq!(
            names(&output.store.table(), &[1, 2]),
            [Some("a2".to_string()), Some("b".to_string())]
        );
    }

    #[tokio::test]
    async fn applies_only_the_rows_the_filter_keeps() {
        let output = side_output("SELECT id, name FROM src WHERE id > 1").await;
        output
            .process(&src_batch(&[(1, "a"), (2, "b")]))
            .await
            .unwrap();
        assert_eq!(
            names(&output.store.table(), &[1, 2]),
            [None, Some("b".to_string())]
        );
    }

    /// An upstream may hand over its consumer's projection, in another order.
    #[tokio::test]
    async fn compiles_against_the_fields_of_each_batch() {
        let output = side_output("SELECT id, name FROM src").await;
        let projected = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, true),
                Field::new("id", DataType::Int64, false),
                Field::new(COLUMN_NAME_OP, DataType::Utf8, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["p"])),
                Arc::new(Int64Array::from(vec![5])),
                Arc::new(StringArray::from(vec!["i"])),
            ],
        )
        .unwrap();
        output.process(&projected).await.unwrap();
        output.process(&src_batch(&[(6, "q")])).await.unwrap();
        assert_eq!(
            names(&output.store.table(), &[5, 6]),
            [Some("p".to_string()), Some("q".to_string())]
        );
    }

    /// An idle source's checkpoint markers ride empty batches.
    #[tokio::test]
    async fn applies_an_empty_batch() {
        let output = side_output("SELECT id, name FROM src").await;
        output.process(&src_batch(&[])).await.unwrap();
        assert_eq!(names(&output.store.table(), &[1]), [None]);
    }

    /// `arrow_cast` fails if invoked: the simplifier rewrites it to a cast.
    #[tokio::test]
    async fn applies_functions_the_simplifier_rewrites() {
        let output = side_output(
            "SELECT id, arrow_cast(name, 'Utf8') AS name FROM src WHERE arrow_cast(id, 'Int32') > 1",
        )
        .await;
        output
            .process(&src_batch(&[(1, "a"), (2, "b")]))
            .await
            .unwrap();
        assert_eq!(
            names(&output.store.table(), &[1, 2]),
            [None, Some("b".to_string())]
        );
    }
}
