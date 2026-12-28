//! Applies a table's SQL output to the table from inside its upstream's
//! `SideOutputExec`, before the upstream yields the batch to any consumer.
//! The apply's marks are stamped on the batch, so every node downstream of
//! the upstream reads the table as of the batch it is processing. A node on a
//! sibling branch, even one reading the same source, reads the latest rows.
//! The table's own node emits the applied rows too: see [`TableRows`].

use crate::batch_query::BatchQuery;
use crate::checkpoints::checkpoint_management::{CheckpointMessage, extract_checkpoint_messages};
use crate::error::ResultExt;
use crate::operators::table_output::TableRows;
use crate::side_output::{SideOutputPlacement, SourceSideOutput};
use crate::table::TableStore;
use crate::table::barrier::TableBarrier;
use crate::table::checkpoints::TableCheckpoints;
use crate::table::read::mark_stamps;
use arrow::array::{RecordBatch, RecordBatchOptions};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::common::Result;
use datafusion::execution::SessionState;
use datafusion::logical_expr::LogicalPlan;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

/// Applies each batch of the table's upstream to the table.
pub struct TableSideOutput {
    store: Arc<TableStore>,
    barrier: Option<TableBarrier>,
    query: BatchQuery,
    /// The table SQL's output schema, which the table was built from.
    output_schema: SchemaRef,
    rows: Arc<TableRows>,
}

impl TableSideOutput {
    /// `sql_plan` is the table's SQL: projections and filters over its upstream.
    pub fn try_new(
        store: Arc<TableStore>,
        sql_plan: &LogicalPlan,
        session_state: &SessionState,
    ) -> Result<Self> {
        Ok(Self {
            rows: Arc::new(TableRows::new(store.name())),
            store,
            barrier: None,
            query: BatchQuery::optimized(session_state, sql_plan)?,
            output_schema: Arc::clone(sql_plan.schema().inner()),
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
        let output = self.query.evaluate(batch)?;
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.output_schema),
            output.columns().to_vec(),
            &RecordBatchOptions::new().with_row_count(Some(output.num_rows())),
        )?)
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
            .field("query", &self.query)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::COLUMN_NAME_OP;
    use crate::dynamic_table::DynamicTableRegistry;
    use crate::session::SessionManager;
    use crate::table::testing::store;
    use crate::table::{Table, VersionRetention};
    use arrow::array::{ArrayRef, AsArray, Int64Array, StringArray};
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
        let (plan, _) = session_manager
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
        TableSideOutput::try_new(Arc::new(table), &plan, &session_manager.session_state()).unwrap()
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
