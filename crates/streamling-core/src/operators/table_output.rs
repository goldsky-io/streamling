//! The node of a table: emits the rows its side output applied to the store,
//! instead of evaluating the table's SQL a second time. A volatile function or
//! a lookup could give the second evaluation other rows than the stored ones.

use crate::operators::filter::StreamingFilterExec;
use crate::operators::projection::StreamingProjectionExec;
use crate::operators::scan_sharing::plans_subquery;
use crate::streamling_err;
use crate::utils::arrow::build_schema_from_columns;
use arrow::array::{RecordBatch, RecordBatchOptions};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::common::{DFSchemaRef, internal_err};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::{
    Expr, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use futures::StreamExt;
use parking_lot::Mutex;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// Prefix of the batch metadata key holding a [`TableRows`] entry's id; the
/// table's name follows.
const ROWS_METADATA_PREFIX: &str = "streamling.table_rows.";
/// Stands for the id of an entry without rows, which is not kept.
const NO_ROWS: &str = "none";

/// The rows a table's side output applied, until the table's node takes them.
/// The upstream batch they were computed from carries their id.
#[derive(Debug)]
pub struct TableRows {
    table: String,
    metadata_key: String,
    waiting: Mutex<Waiting>,
}

#[derive(Debug, Default)]
struct Waiting {
    next_id: u64,
    rows: HashMap<u64, RecordBatch>,
}

impl TableRows {
    pub fn new(table: &str) -> Self {
        Self {
            table: table.to_owned(),
            metadata_key: format!("{ROWS_METADATA_PREFIX}{table}"),
            waiting: Mutex::default(),
        }
    }

    /// Keeps `rows` for the node, and returns the metadata entry that leads the
    /// batch they were computed from to them.
    pub fn put(&self, rows: RecordBatch) -> (String, String) {
        if rows.num_rows() == 0 {
            // Nobody takes the rows of a query that never has any: the
            // optimizer plans its node without the upstream.
            return (self.metadata_key.clone(), NO_ROWS.to_owned());
        }
        let mut waiting = self.waiting.lock();
        let id = waiting.next_id;
        waiting.next_id += 1;
        waiting.rows.insert(id, rows);
        (self.metadata_key.clone(), id.to_string())
    }

    /// The rows computed from `batch`, with the rest of its metadata.
    fn take(&self, batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
        let mut metadata = batch.schema_ref().metadata().clone();
        let id = metadata.remove(&self.metadata_key);
        // Markers released by an alignment travel alone, without an id.
        if id.as_deref() == Some(NO_ROWS) || (id.is_none() && batch.num_rows() == 0) {
            return Ok(RecordBatch::new_empty(Arc::new(
                schema.as_ref().clone().with_metadata(metadata),
            )));
        }
        let rows = id
            .and_then(|id| id.parse().ok())
            .and_then(|id| self.waiting.lock().rows.remove(&id))
            .ok_or_else(|| {
                streamling_err!(
                    "table '{}': its node got a batch that was not applied to it",
                    self.table
                )
            })?;
        Ok(RecordBatch::try_new_with_options(
            build_schema_from_columns(schema, rows.columns(), metadata),
            rows.columns().to_vec(),
            &RecordBatchOptions::new().with_row_count(Some(rows.num_rows())),
        )?)
    }
}

/// The table's SQL, `input`, evaluated by the side output that fills `rows`.
pub struct TableOutputNode {
    input: LogicalPlan,
    rows: Arc<TableRows>,
}

impl TableOutputNode {
    pub fn new(input: LogicalPlan, rows: Arc<TableRows>) -> Self {
        Self { input, rows }
    }
}

// A table has one node, so its name stands for `rows`.
impl PartialEq for TableOutputNode {
    fn eq(&self, other: &Self) -> bool {
        self.input == other.input && self.rows.table == other.rows.table
    }
}

impl Eq for TableOutputNode {}

impl PartialOrd for TableOutputNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (&self.input, &self.rows.table).partial_cmp(&(&other.input, &other.rows.table))
    }
}

impl Hash for TableOutputNode {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.input.hash(state);
        self.rows.table.hash(state);
    }
}

impl fmt::Debug for TableOutputNode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl UserDefinedLogicalNodeCore for TableOutputNode {
    fn name(&self) -> &str {
        "TableOutput"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TableOutput: {}", self.rows.table)
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if inputs.len() != 1 {
            return internal_err!("TableOutput expects one input, got {}", inputs.len());
        }
        Ok(Self::new(inputs.swap_remove(0), Arc::clone(&self.rows)))
    }

    fn supports_limit_pushdown(&self) -> bool {
        false
    }
}

pub struct TableOutputExtensionPlanner {}

#[async_trait]
impl ExtensionPlanner for TableOutputExtensionPlanner {
    /// Plans the SQL for the partitioning and schema of its rows, and then drops
    /// its operators, which the side output has applied.
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        _physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = node.as_any().downcast_ref::<TableOutputNode>() else {
            return Ok(None);
        };
        let sql = planner
            .create_physical_plan(&node.input, session_state)
            .await?;
        // No side output has applied its SQL.
        if plans_subquery(session_state.config()) {
            return Ok(Some(sql));
        }
        let mut input = Arc::clone(&sql);
        while let Some(below) = below_sql_operator(&input) {
            input = below;
        }
        Ok(Some(Arc::new(TableOutputExec {
            input,
            schema: sql.schema(),
            properties: Arc::clone(sql.properties()),
            rows: Arc::clone(&node.rows),
        })))
    }
}

/// The input of `plan` if it is a projection or filter of the table's SQL, not
/// one its source applies.
fn below_sql_operator(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if let Some(projection) = plan.downcast_ref::<StreamingProjectionExec>() {
        return (!projection.is_source_owned()).then(|| Arc::clone(projection.input()));
    }
    let filter = plan.downcast_ref::<StreamingFilterExec>()?;
    (!filter.is_source_owned()).then(|| Arc::clone(filter.input()))
}

/// Swaps each batch of the table's upstream for the rows applied from it.
#[derive(Debug)]
struct TableOutputExec {
    input: Arc<dyn ExecutionPlan>,
    /// The schema and properties of the SQL's own plan.
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    rows: Arc<TableRows>,
}

impl DisplayAs for TableOutputExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TableOutputExec: {}", self.rows.table)
    }
}

impl ExecutionPlan for TableOutputExec {
    fn name(&self) -> &str {
        "TableOutputExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("TableOutputExec expects one child, got {}", children.len());
        }
        Ok(Arc::new(Self {
            input: children.swap_remove(0),
            schema: Arc::clone(&self.schema),
            properties: Arc::clone(&self.properties),
            rows: Arc::clone(&self.rows),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let (rows, schema) = (Arc::clone(&self.rows), Arc::clone(&self.schema));
        let output = input.map(move |batch| rows.take(&batch?, &schema));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            output,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int64Array};

    fn ids(ids: &[i64]) -> RecordBatch {
        let ids: ArrayRef = Arc::new(Int64Array::from(ids.to_vec()));
        RecordBatch::try_from_iter([("id", ids)]).unwrap()
    }

    #[test]
    fn only_rows_wait_for_the_node() {
        let rows = TableRows::new("t");
        for (applied, waiting) in [(ids(&[]), 0), (ids(&[1]), 1)] {
            let stamp = rows.put(applied.clone());
            assert_eq!(rows.waiting.lock().rows.len(), waiting);

            let upstream = ids(&[1, 2]);
            let stamped = upstream.schema().as_ref().clone();
            let stamped = Arc::new(stamped.with_metadata(HashMap::from([stamp])));
            let upstream = upstream.with_schema(stamped).unwrap();
            assert_eq!(rows.take(&upstream, &applied.schema()).unwrap(), applied);
        }
    }
}
