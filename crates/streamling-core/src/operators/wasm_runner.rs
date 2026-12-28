//! An operator that can execute provided WASM code. Currently, it relies on the runtime's
//! `eval` method.
//!
//! Each physical input partition is processed by one isolated WASM instance.
//! Plan-level repartitioning controls concurrency; this operator preserves the
//! input width and processes each partition in order.
//!
//! Extism calls are blocking, so each invocation runs on Tokio's blocking pool
//! while the async partition stream provides backpressure.

mod transpiler;

use crate::formats::FromArrowConverter;
use crate::formats::ipc::FromArrowToIpcConverter;
use crate::formats::json::JsonToArrowConverter;
use crate::operators::wasm_runner::transpiler::TsToJSTranspiler;
use crate::telemetry::task_wait::TaskWaitMeter;
use crate::types::decimal_arb::DecimalArbType;
use crate::types::decimal_arb_legacy::legacy_wide_int_kind;
use crate::utils::batch::enrich_batch_with_metadata;
use arrow_schema::SchemaRef;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use async_trait::async_trait;
use datafusion::arrow::array::{ArrayData, AsArray, RecordBatchOptions};
use datafusion::arrow::compute::interleave;
use datafusion::arrow::datatypes::{ArrowNativeType, ArrowPrimitiveType, Float16Type, UInt32Type};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DFSchema, DFSchemaRef, Statistics};
use datafusion::error::DataFusionError;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::{
    Expr, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore,
};
use datafusion::physical_expr::{Distribution, EquivalenceProperties, Partitioning};
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    execute_input_stream,
};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use extism::{Manifest, Plugin, Wasm};
use std::cmp::{Eq, Ord, PartialEq, PartialOrd};
use std::collections::BTreeMap;
use std::fmt;
use std::fmt::Debug;
use std::sync::Arc;
use tracing::{self, debug, error};

const WASM_FUNCTION_INVOKE: &str = "invoke";

/// The JS/TS WASM runtime, embedded so the binary is self-contained. Used when
/// `runtime_wasm_file_path` is not set; an explicit path overrides it.
const EMBEDDED_RUNTIME_WASM: &[u8] = include_bytes!("../../wasm/runtime.wasm");

pub struct WasmRunnerNode {
    pub input: LogicalPlan,
    language: String,
    script: String,
    runtime_wasm_file_path: Option<String>,
    internal_buffer_size: u32,
    schema_map: Option<BTreeMap<String, String>>,
    schema: Option<Arc<DFSchema>>,
}

impl WasmRunnerNode {
    pub fn new(
        input: LogicalPlan,
        language: String,
        script: String,
        runtime_wasm_file_path: Option<String>,
        internal_buffer_size: u32,
        schema_map: Option<BTreeMap<String, String>>,
    ) -> Self {
        Self::with_options(
            input,
            language,
            script,
            runtime_wasm_file_path,
            internal_buffer_size,
            schema_map,
        )
        .expect("WasmRunnerNode::new called with an invalid schema map")
    }

    /// Create a new WasmRunnerNode with a validated output schema.
    ///
    /// # Arguments
    /// * `input` - The input logical plan
    /// * `language` - The script language ("javascript", "js", "typescript", "ts")
    /// * `script` - The script code
    /// * `runtime_wasm_file_path` - Path to the WASM runtime file
    /// * `internal_buffer_size` - Size of the internal buffer for batch processing
    /// * `schema_map` - Optional output schema mapping
    pub fn with_options(
        input: LogicalPlan,
        language: String,
        script: String,
        runtime_wasm_file_path: Option<String>,
        internal_buffer_size: u32,
        schema_map: Option<BTreeMap<String, String>>,
    ) -> Result<Self> {
        // Build DF schema directly here. If a target schema is provided, use it;
        // otherwise default to the input plan's schema.
        let schema = if let Some(ref schema_map) = schema_map {
            let arrow_schema = Self::create_arrow_schema_from_map(schema_map)?;
            let df_schema = DFSchema::try_from(arrow_schema.as_ref().clone()).map_err(|e| {
                DataFusionError::from(crate::streamling_user_err!(
                    "invalid script transform schema: {}",
                    e
                ))
            })?;
            Some(Arc::new(df_schema))
        } else {
            Some(Arc::new(input.schema().as_ref().clone()))
        };

        Ok(Self {
            input,
            language,
            script,
            runtime_wasm_file_path,
            internal_buffer_size,
            schema_map,
            schema,
        })
    }

    pub fn get_output_schema(&self) -> Result<SchemaRef> {
        if let Some(schema_map) = &self.schema_map {
            Self::create_arrow_schema_from_map(schema_map)
        } else {
            // Convert input schema to Arrow schema
            let df_schema = self.input.schema();
            let arrow_schema = df_schema.as_arrow().clone();
            Ok(Arc::new(arrow_schema))
        }
    }

    pub fn create_arrow_schema_from_map(
        schema_map: &BTreeMap<String, String>,
    ) -> Result<SchemaRef> {
        let schema = crate::schema::arrow_schema_from_type_map(schema_map)?;

        // Always ensure _gs_op is present as a string type (non-nullable)
        if schema_map.contains_key(crate::data::COLUMN_NAME_OP) {
            return Ok(schema);
        }

        let mut fields = schema.fields().to_vec();
        fields.push(Arc::new(Field::new(
            crate::data::COLUMN_NAME_OP,
            DataType::Utf8,
            false, // non-nullable
        )));
        Ok(Arc::new(Schema::new(fields)))
    }
}

impl Debug for WasmRunnerNode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl UserDefinedLogicalNodeCore for WasmRunnerNode {
    fn name(&self) -> &str {
        "WasmRunner"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.schema.as_ref().unwrap()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "WasmRunner")
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        assert_eq!(inputs.len(), 1, "input size inconsistent");

        Ok(Self {
            input: inputs.swap_remove(0),
            language: self.language.clone(),
            script: self.script.clone(),
            runtime_wasm_file_path: self.runtime_wasm_file_path.clone(),
            internal_buffer_size: self.internal_buffer_size,
            schema_map: self.schema_map.clone(),
            schema: self.schema.clone(),
        })
    }

    fn supports_limit_pushdown(&self) -> bool {
        false
    }
}

pub struct WasmRunnerExtensionPlanner {}

#[async_trait]
impl ExtensionPlanner for WasmRunnerExtensionPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        _physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(
            if let Some(wasm_runner_node) = node.as_any().downcast_ref::<WasmRunnerNode>() {
                let input_physical = planner
                    .create_physical_plan(&wasm_runner_node.input, session_state)
                    .await?;

                let output_schema = wasm_runner_node.get_output_schema()?;

                let wasm_exec = Arc::new(WasmRunnerExec::new(
                    input_physical,
                    wasm_runner_node.language.clone(),
                    wasm_runner_node.script.clone(),
                    wasm_runner_node.runtime_wasm_file_path.clone(),
                    wasm_runner_node.internal_buffer_size,
                    output_schema,
                ));
                Some(wasm_exec)
            } else {
                None
            },
        )
    }
}

struct WasmRunnerExec {
    input: Arc<dyn ExecutionPlan>,
    language: String,
    script: String,
    runtime_wasm_file_path: Option<String>,
    internal_buffer_size: u32,
    cache: Arc<PlanProperties>,
    schema: SchemaRef,
    /// Pre-transpiled code (cached for efficiency)
    transpiled_code: String,
}

impl WasmRunnerExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        language: String,
        script: String,
        runtime_wasm_file_path: Option<String>,
        internal_buffer_size: u32,
        schema: SchemaRef,
    ) -> Self {
        let transpiler = TsToJSTranspiler::new();
        let cache = Self::compute_properties(&input, schema.clone());

        // Pre-transpile the code at construction time for efficiency
        let transpiled_code = match language.as_str() {
            "javascript" | "js" => script.clone(),
            "typescript" | "ts" => transpiler.transpile(script.as_str()).unwrap_or_else(|e| {
                error!(
                    "Transpilation error during WasmRunnerExec construction: {}",
                    e
                );
                script.clone() // Fallback to original, will fail at runtime
            }),
            _ => script.clone(),
        };

        Self {
            input,
            language,
            script,
            runtime_wasm_file_path,
            internal_buffer_size,
            cache: Arc::new(cache),
            schema,
            transpiled_code,
        }
    }

    fn compute_properties(input: &Arc<dyn ExecutionPlan>, schema: SchemaRef) -> PlanProperties {
        PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
            input.pipeline_behavior(),
            input.boundedness(),
        )
    }
}

impl Debug for WasmRunnerExec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "WasmRunnerExec")
    }
}

impl DisplayAs for WasmRunnerExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "WasmRunnerExec (lang: {}), partitions={}",
                    self.language,
                    self.properties().output_partitioning().partition_count()
                )
            }
        }
    }
}

impl ExecutionPlan for WasmRunnerExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::UnspecifiedDistribution]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(WasmRunnerExec::new(
            children[0].clone(),
            self.language.clone(),
            self.script.clone(),
            self.runtime_wasm_file_path.clone(),
            self.internal_buffer_size,
            self.schema.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let task_wait = TaskWaitMeter::claim(&context);
        let mut data = execute_input_stream(
            Arc::clone(&self.input),
            Arc::clone(&self.input.schema()),
            partition,
            Arc::clone(&context),
        )?;

        let output_schema = self.schema.clone();
        let runtime_wasm_file_path = self.runtime_wasm_file_path.clone();
        let transpiled_code = self.transpiled_code.clone();

        let mut builder = RecordBatchReceiverStreamBuilder::new(
            self.schema(),
            self.internal_buffer_size as usize,
        );
        let tx = builder.tx();

        builder.spawn(async move {
            let plugin = tokio::task::spawn_blocking(move || {
                Self::create_wasm_plugin(runtime_wasm_file_path, transpiled_code)
            })
            .await
            .map_err(|error| {
                DataFusionError::from(crate::streamling_err!(
                    "WASM instance task failed: {}",
                    error
                ))
            })??;
            let plugin = Arc::new(std::sync::Mutex::new(plugin));

            while let Some(batch) = task_wait.next(&mut data).await {
                let batch = batch?;
                let plugin = Arc::clone(&plugin);
                let batch_output_schema = Arc::clone(&output_schema);
                let result = tokio::task::spawn_blocking(move || {
                    let mut plugin = plugin.lock().map_err(|error| {
                        DataFusionError::from(crate::streamling_err!(
                            "failed to lock WASM instance: {}",
                            error
                        ))
                    })?;
                    Self::process_batch(&batch, &mut plugin, &batch_output_schema)
                })
                .await
                .map_err(|error| {
                    DataFusionError::from(crate::streamling_err!(
                        "WASM invocation task failed: {}",
                        error
                    ))
                })?;

                match result {
                    Ok(batch) => {
                        if task_wait.send(tx.send(Ok(batch))).await.is_err() {
                            break;
                        }
                    }
                    Err(error) => {
                        let _ = task_wait.send(tx.send(Err(error))).await;
                        break;
                    }
                }
            }

            Ok(())
        });

        Ok(builder.build())
    }

    fn partition_statistics(&self, _partition: Option<usize>) -> Result<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema())))
    }
}

/// With the name of a kept column: the column of the script output that has the input rows to copy from.
const KEPT_PREFIX: &str = "_gs_kept_";

/// The schema metadata that names the kept columns of a batch to the runtime.
const KEPT_COLUMNS: &str = "_gs_kept";

/// The columns a script can return as they came, but whose values in this batch JSON or a JavaScript
/// number does not hold exactly. The runtime tells which values the script left unchanged, and those
/// are copied from the input.
fn kept_columns(input: &RecordBatch, output: &Schema) -> Vec<String> {
    let input_schema = input.schema();
    output
        .fields()
        .iter()
        .filter(|field| {
            input_schema
                .column_with_name(field.name())
                .is_some_and(|(index, input_field)| {
                    input_field.data_type() == field.data_type()
                        && (!is_exact_in_json(input_field) && !is_exact_in_json(field)
                            || has_float_unlike_json(&input.column(index).to_data()))
                })
        })
        .map(|field| field.name().clone())
        .collect()
}

/// Whether a float in `data` is NaN, infinite or a negative zero. They are rare, and to keep a column
/// has a cost for each of its rows.
fn has_float_unlike_json(data: &ArrayData) -> bool {
    fn any<T: ArrowNativeType + Into<f64>>(data: &ArrayData) -> bool {
        data.buffer::<T>(0)[..data.len()].iter().any(|value| {
            let value: f64 = (*value).into();
            !value.is_finite() || (value == 0.0 && value.is_sign_negative())
        })
    }
    match data.data_type() {
        DataType::Float16 => any::<<Float16Type as ArrowPrimitiveType>::Native>(data),
        DataType::Float32 => any::<f32>(data),
        DataType::Float64 => any::<f64>(data),
        _ => data.child_data().iter().any(has_float_unlike_json),
    }
}

fn is_exact_in_json(field: &Field) -> bool {
    match field.data_type() {
        // These are text in a script.
        _ if DecimalArbType::is_decimal_arb_metadata(field.metadata())
            || legacy_wide_int_kind(field).is_some() =>
        {
            true
        }
        DataType::Null
        | DataType::Boolean
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(TimeUnit::Millisecond, _) => true,
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            is_exact_in_json(item)
        }
        DataType::Struct(fields) => fields.iter().all(|field| is_exact_in_json(field)),
        DataType::Dictionary(_, value) => {
            is_exact_in_json(&Field::new("value", value.as_ref().clone(), true))
        }
        number => number.is_integer() || number.is_floating(),
    }
}

/// The schema of the script output: a value to copy from the input is null, and its input row is in a
/// column of its own.
fn schema_with_kept(output_schema: &SchemaRef, kept: &[String]) -> SchemaRef {
    if kept.is_empty() {
        return Arc::clone(output_schema);
    }
    let mut fields: Vec<Field> = Vec::with_capacity(output_schema.fields().len() + kept.len());
    for field in output_schema.fields() {
        let field = field.as_ref().clone();
        let nullable = field.is_nullable() || kept.contains(field.name());
        fields.push(field.with_nullable(nullable));
    }
    for name in kept {
        fields.push(Field::new(
            format!("{KEPT_PREFIX}{name}"),
            DataType::UInt32,
            true,
        ));
    }
    Arc::new(Schema::new(fields))
}

/// Puts the values that the script left unchanged back into `output`, from the rows of `input`.
fn copy_kept(
    output: RecordBatch,
    input: &RecordBatch,
    output_schema: &SchemaRef,
) -> Result<RecordBatch> {
    if output.schema_ref() == output_schema {
        return Ok(output);
    }
    let mut columns = Vec::with_capacity(output_schema.fields().len());
    for (field, column) in output_schema.fields().iter().zip(output.columns()) {
        let (Some(rows), Some(values)) = (
            output.column_by_name(&format!("{KEPT_PREFIX}{}", field.name())),
            input.column_by_name(field.name()),
        ) else {
            columns.push(Arc::clone(column));
            continue;
        };
        let indices: Vec<_> = rows
            .as_primitive::<UInt32Type>()
            .iter()
            .enumerate()
            .map(
                |(row, input_row)| match input_row.map(|input_row| input_row as usize) {
                    Some(input_row) if input_row < values.len() => (1, input_row),
                    _ => (0, row),
                },
            )
            .collect();
        columns.push(interleave(&[column.as_ref(), values.as_ref()], &indices)?);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(output.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(output_schema), columns, &options).map_err(
        |error| {
            DataFusionError::from(crate::streamling_user_err!(
                "script transform output does not match the output schema: {}",
                error
            ))
        },
    )
}

impl WasmRunnerExec {
    fn create_wasm_plugin(
        runtime_wasm_file_path: Option<String>,
        transpiled_code: String,
    ) -> Result<Plugin> {
        let wasm = match runtime_wasm_file_path {
            Some(path) => Wasm::file(path),
            None => Wasm::data(EMBEDDED_RUNTIME_WASM),
        };
        // Per-call deadline for WASM plugin invocations, enforced by extism /
        // wasmtime epoch interruption. Without it a plugin stuck in a loop
        // blocks a worker thread with NO possible cancellation — `abort()`
        // cannot interrupt synchronous WASM compute, so only the
        // end-of-budget watchdog `process::exit` could end it. A healthy
        // per-batch transform completes in milliseconds; 60s is orders of
        // magnitude above any legitimate call.
        const WASM_CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
        let manifest = Manifest::new([wasm])
            .with_config_key("code", transpiled_code)
            .with_timeout(WASM_CALL_TIMEOUT);
        Plugin::new(&manifest, [], true).map_err(|error| {
            DataFusionError::from(crate::streamling_err!(
                "failed to create WASM instance: {}",
                error
            ))
        })
    }

    fn process_batch(
        batch: &RecordBatch,
        plugin: &mut Plugin,
        output_schema: &SchemaRef,
    ) -> Result<RecordBatch> {
        let input_metadata = batch.schema().metadata().clone();

        debug!(
            "wasm runner received batch with {} rows and {} columns",
            batch.num_rows(),
            batch.num_columns(),
        );

        if batch.num_rows() == 0 {
            let empty_batch = RecordBatch::new_empty(output_schema.clone());
            return enrich_batch_with_metadata(empty_batch, input_metadata).map_err(Into::into);
        }

        let kept = kept_columns(batch, output_schema);
        let mut script_input = batch.clone();
        script_input.schema_metadata_mut().insert(
            KEPT_COLUMNS.to_string(),
            serde_json::json!(kept).to_string(),
        );
        let ipc_bytes = FromArrowToIpcConverter::new()
            .convert_from_batch(&script_input)?
            .into_iter()
            .next();

        let Some(ipc_bytes) = ipc_bytes else {
            let empty_batch = RecordBatch::new_empty(output_schema.clone());
            return enrich_batch_with_metadata(empty_batch, input_metadata).map_err(Into::into);
        };

        let output_bytes = plugin
            .call::<Vec<u8>, Vec<u8>>(WASM_FUNCTION_INVOKE, ipc_bytes)
            .map_err(|error| {
                error!("Script encountered errors: \n{}", error);
                DataFusionError::from(crate::streamling_user_err!(
                    "WASM script execution failed: {}",
                    error
                ))
            })?;

        // The runtime writes one JSON object per output row, newline-delimited
        // (see `runtime.js`). `coerce_primitive` lets a JS value of a
        // different-but-compatible kind (a string in a number column, a
        // number in a string column) cast into the declared type instead of
        // erroring, since JS scripts commonly return numbers and strings
        // interchangeably.
        let output_batch = JsonToArrowConverter::try_new(
            schema_with_kept(output_schema, &kept),
            true,
            None,
            true,
        )?
        .decode_ndjson(&output_bytes)?;
        let output_batch = copy_kept(output_batch, batch, output_schema)?;
        enrich_batch_with_metadata(output_batch, input_metadata).map_err(Into::into)
    }
}

impl PartialEq for WasmRunnerNode {
    fn eq(&self, other: &Self) -> bool {
        self.language == other.language
            && self.script == other.script
            && self.runtime_wasm_file_path == other.runtime_wasm_file_path
            && self.internal_buffer_size == other.internal_buffer_size
            && self.schema_map == other.schema_map
    }
}

impl Eq for WasmRunnerNode {}

impl PartialOrd for WasmRunnerNode {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for WasmRunnerNode {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.language
            .cmp(&other.language)
            .then(self.script.cmp(&other.script))
            .then(
                self.runtime_wasm_file_path
                    .cmp(&other.runtime_wasm_file_path),
            )
            .then(self.internal_buffer_size.cmp(&other.internal_buffer_size))
            .then(self.schema_map.cmp(&other.schema_map))
    }
}

impl std::hash::Hash for WasmRunnerNode {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.language.hash(state);
        self.script.hash(state);
        self.runtime_wasm_file_path.hash(state);
        self.internal_buffer_size.hash(state);
        self.schema_map.hash(state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formats::ToArrowConverter;
    use crate::formats::json::{FromArrowToJsonConverter, JsonToArrowConverter};
    use crate::operators::planner::StreamlingQueryPlanner;

    use datafusion::arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
    use datafusion::arrow::compute::concat_batches;
    use datafusion::datasource::MemTable;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::logical_expr::Extension;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    // Implement From for WasmRunnerNode to LogicalPlan
    impl From<WasmRunnerNode> for LogicalPlan {
        fn from(node: WasmRunnerNode) -> Self {
            LogicalPlan::Extension(Extension {
                node: Arc::new(node),
            })
        }
    }

    #[tokio::test]
    async fn test_wasm_with_provided_schema() {
        // Create a test session with StreamlingQueryPlanner
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        let input_data = [
            r#"{"id": 1, "name": "test1", "active": true, "scores": [1, 2, 3]}"#,
            r#"{"id": 2, "name": "test2", "active": false, "scores": [4, 5, 6]}"#,
        ];

        let expected_output = [
            r#"{"_gs_op":"i","id":1,"name":"TEST1","scores_sum":6}"#,
            r#"{"_gs_op":"i","id":2,"name":"TEST2","scores_sum":15}"#,
        ];

        // Create input schema, the output schema should be inferred from the schema
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new("active", arrow_schema::DataType::Boolean, false),
            arrow_schema::Field::new(
                "scores",
                arrow_schema::DataType::List(
                    arrow_schema::Field::new("item", arrow_schema::DataType::Int64, false).into(),
                ),
                false,
            ),
        ]));

        // Convert input JSON to Arrow batch
        let mut input_converter = JsonToArrowConverter::new(input_schema.clone(), true, None);
        for json_str in input_data {
            input_converter.buffer(json_str.to_string());
        }
        let input_batch = input_converter.convert_to_batch().unwrap();

        ctx.register_batch("test_table", input_batch).unwrap();

        let script = r#"
        function invoke(data) {
            return {
                id: data.id,
                name: data.name.toUpperCase(),
                scores_sum: data.scores.reduce((a, b) => a + b, 0),
            };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("name".to_string(), "string".to_string());
        schema_map.insert("scores_sum".to_string(), "int64".to_string());
        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            Some(schema_map),
        );

        let df = match ctx.execute_logical_plan(wasm_node.into()).await {
            Ok(df) => df,
            Err(e) => {
                eprintln!("Error executing logical plan: {:?}", e);
                panic!("Error executing logical plan: {:?}", e);
            }
        };
        let batches = match df.collect().await {
            Ok(batches) => batches,
            Err(e) => {
                eprintln!("Error collecting batches: {:?}", e);
                panic!("Error collecting batches: {:?}", e);
            }
        };

        // Convert all output batches to JSON for verification
        let arrow_to_json_converter = FromArrowToJsonConverter::new();
        let mut output_strings: Vec<String> = Vec::new();
        for batch in &batches {
            if batch.num_rows() > 0 {
                let output_json = arrow_to_json_converter.convert_from_batch(batch).unwrap();
                output_strings.extend(
                    output_json
                        .into_iter()
                        .map(|bytes| String::from_utf8(bytes).unwrap()),
                );
            }
        }

        // Verify the schema (includes _gs_op which is always added)
        let schema = batches[0].schema();
        assert_eq!(
            schema.fields().len(),
            4,
            "Schema should have 4 fields (3 user fields + _gs_op)"
        );
        assert_eq!(
            schema.field_with_name("id").unwrap().data_type(),
            &arrow_schema::DataType::Int64
        );
        assert_eq!(
            schema.field_with_name("name").unwrap().data_type(),
            &arrow_schema::DataType::Utf8
        );
        assert_eq!(
            schema.field_with_name("scores_sum").unwrap().data_type(),
            &arrow_schema::DataType::Int64
        );

        // Verify the data by comparing JSON strings
        assert_eq!(output_strings.len(), expected_output.len());
        for (actual, expected) in output_strings.iter().zip(expected_output.iter()) {
            // Parse both JSON strings to compare them structurally
            let actual_json: serde_json::Value = serde_json::from_str(actual).unwrap();
            let expected_json: serde_json::Value = serde_json::from_str(expected).unwrap();
            assert_eq!(actual_json, expected_json);
        }
    }

    /// The script runs in the operator's spawned task, so its time must be the
    /// node's `busy`: the operator claims the meter its wrapper installs.
    #[tokio::test]
    async fn test_wasm_reports_script_time_through_the_node_meter() {
        use crate::telemetry::recorder::get_metrics_recorder;
        use crate::telemetry::task_wait::TaskWaitMeter;
        use futures::StreamExt;
        use std::time::Duration;

        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let mut input_converter = JsonToArrowConverter::new(input_schema, true, None);
        input_converter.buffer(r#"{"id": 1}"#.to_string());
        ctx.register_batch("meter_table", input_converter.convert_to_batch().unwrap())
            .unwrap();
        let wasm_node = WasmRunnerNode::new(
            ctx.table("meter_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            "function invoke(data) { return { id: data.id }; }".to_string(),
            None,
            1000,
            None,
        );
        let plan = ctx
            .execute_logical_plan(wasm_node.into())
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();

        let (context, meter) =
            TaskWaitMeter::install(&ctx.task_ctx(), get_metrics_recorder(), "wasm_meter", None);
        let batches: Vec<_> = plan.execute(0, context).unwrap().collect().await;
        assert!(batches.iter().all(Result::is_ok));
        assert!(
            meter.is_claimed(),
            "the WASM operator must claim the node meter"
        );
        assert!(
            meter.totals().busy > Duration::ZERO,
            "the script's time must be busy: {:?}",
            meter.totals()
        );
    }

    /// The `process_batch` decode path must report an input-schema type arrow_json can't
    /// decode (here `Interval`, which an upstream source schema can carry) as an error, not
    /// panic the process: the output schema defaults to the input schema when no `schema:`
    /// is declared.
    #[tokio::test]
    async fn test_wasm_undecodable_declared_schema_errors_not_panics() {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new(
                "window",
                arrow_schema::DataType::Interval(arrow_schema::IntervalUnit::YearMonth),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(arrow::array::IntervalYearMonthArray::from(vec![Some(1)])),
            ],
        )
        .unwrap();

        ctx.register_batch("test_table", batch).unwrap();

        let script = r#"
        function invoke(data) {
            return { id: data.id };
        }
        "#;

        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            None,
        );

        let df = ctx.execute_logical_plan(wasm_node.into()).await.unwrap();
        let err = df.collect().await.unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains("unsupported type in output schema")
                && message.contains("offending fields: window"),
            "expected a user error naming the offending field, got: {message}"
        );
    }

    /// A script that never returns a declared column must decode that column as null, not
    /// borrow another column's value: the output is decoded by column name against the
    /// declared schema, so a row that returns `a` and `c` but not `b` leaves `b` null.
    #[tokio::test]
    async fn test_wasm_missing_declared_column_is_null() {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        let input_data = [r#"{"id": 1}"#];

        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));

        let mut input_converter = JsonToArrowConverter::new(input_schema.clone(), true, None);
        for json_str in input_data {
            input_converter.buffer(json_str.to_string());
        }
        let input_batch = input_converter.convert_to_batch().unwrap();

        ctx.register_batch("test_table", input_batch).unwrap();

        // Never returns "b".
        let script = r#"
        function invoke(data) {
            return {
                a: data.id,
                c: "x",
            };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("a".to_string(), "int64".to_string());
        schema_map.insert("b".to_string(), "string".to_string());
        schema_map.insert("c".to_string(), "string".to_string());

        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            Some(schema_map),
        );

        let df = match ctx.execute_logical_plan(wasm_node.into()).await {
            Ok(df) => df,
            Err(e) => {
                eprintln!("Error executing logical plan: {:?}", e);
                panic!("Error executing logical plan: {:?}", e);
            }
        };
        let batches = match df.collect().await {
            Ok(batches) => batches,
            Err(e) => {
                eprintln!("Error collecting batches: {:?}", e);
                panic!("Error collecting batches: {:?}", e);
            }
        };

        assert!(!batches.is_empty(), "Should have at least one batch");

        let b_col = batches[0]
            .column_by_name("b")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(b_col.is_null(0), "b should be null, it was never returned");

        let c_col = batches[0]
            .column_by_name("c")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(c_col.value(0), "x", "c should be \"x\"");
    }

    #[tokio::test]
    async fn test_wasm_filter_rows_with_null() {
        // Create a test session with StreamlingQueryPlanner
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        // Input data with some rows that should be filtered out
        let input_data = [
            r#"{"id": 1, "name": "test1", "active": true}"#,
            r#"{"id": 2, "name": "test2", "active": false}"#,
            r#"{"id": 3, "name": "test3", "active": true}"#,
            r#"{"id": 4, "name": "test4", "active": false}"#,
        ];

        // Expected output should only include rows where active is true
        let expected_output = [
            r#"{"_gs_op":"i","id":1,"name":"TEST1"}"#,
            r#"{"_gs_op":"i","id":3,"name":"TEST3"}"#,
        ];

        // Create input schema
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new("active", arrow_schema::DataType::Boolean, false),
        ]));

        // Convert input JSON to Arrow batch
        let mut input_converter = JsonToArrowConverter::new(input_schema.clone(), true, None);
        for json_str in input_data {
            input_converter.buffer(json_str.to_string());
        }
        let input_batch = input_converter.convert_to_batch().unwrap();

        ctx.register_batch("test_table", input_batch).unwrap();

        // Script that returns null to filter out rows where active is false
        let script = r#"
        function invoke(data) {
            // Filter out rows where active is false by returning null
            if (!data.active) {
                return null;
            }
            return {
                id: data.id,
                name: data.name.toUpperCase(),
            };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("name".to_string(), "string".to_string());
        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            Some(schema_map),
        );

        let df = match ctx.execute_logical_plan(wasm_node.into()).await {
            Ok(df) => df,
            Err(e) => {
                eprintln!("Error executing logical plan: {:?}", e);
                panic!("Error executing logical plan: {:?}", e);
            }
        };
        let batches = match df.collect().await {
            Ok(batches) => batches,
            Err(e) => {
                eprintln!("Error collecting batches: {:?}", e);
                panic!("Error collecting batches: {:?}", e);
            }
        };

        // Verify we got batches (may be empty if all rows filtered)
        assert!(!batches.is_empty(), "Should have at least one batch");

        // Convert output batch back to JSON for verification
        let from_json_converter = FromArrowToJsonConverter::new();
        let mut all_output_strings = Vec::new();
        for batch in &batches {
            if batch.num_rows() > 0 {
                let output_json = from_json_converter.convert_from_batch(batch).unwrap();
                let output_strings: Vec<String> = output_json
                    .into_iter()
                    .map(|bytes| String::from_utf8(bytes).unwrap())
                    .collect();
                all_output_strings.extend(output_strings);
            }
        }

        // Verify the filtered output
        assert_eq!(
            all_output_strings.len(),
            expected_output.len(),
            "Should have filtered out inactive rows"
        );

        // Verify the data by comparing JSON strings
        for (actual, expected) in all_output_strings.iter().zip(expected_output.iter()) {
            // Parse both JSON strings to compare them structurally
            let actual_json: serde_json::Value = serde_json::from_str(actual).unwrap();
            let expected_json: serde_json::Value = serde_json::from_str(expected).unwrap();
            assert_eq!(actual_json, expected_json);
        }
    }

    #[tokio::test]
    async fn test_wasm_nested_row_types() {
        // Create a test session with StreamlingQueryPlanner
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        let input_data = [
            r#"{"id": 1, "name": "test1", "address": {"street": "123 Main", "city": "NYC"}}"#,
            r#"{"id": 2, "name": "test2", "address": {"street": "456 Oak", "city": "LA"}}"#,
        ];

        // Create input schema
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new(
                "address",
                arrow_schema::DataType::Struct(arrow_schema::Fields::from(vec![
                    arrow_schema::Field::new("street", arrow_schema::DataType::Utf8, false),
                    arrow_schema::Field::new("city", arrow_schema::DataType::Utf8, false),
                ])),
                false,
            ),
        ]));

        // Convert input JSON to Arrow batch
        let mut input_converter = JsonToArrowConverter::new(input_schema.clone(), true, None);
        for json_str in input_data {
            input_converter.buffer(json_str.to_string());
        }
        let input_batch = input_converter.convert_to_batch().unwrap();

        ctx.register_batch("test_table", input_batch).unwrap();

        // Script that returns nested structures
        let script = r#"
        function invoke(data) {
            return {
                id: data.id,
                name: data.name.toUpperCase(),
                address: {
                    street: data.address.street,
                    city: data.address.city,
                    full: data.address.street + ", " + data.address.city
                },
                tags: ["tag1", "tag2"]
            };
        }
        "#;

        // Create output schema with nested struct and array
        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("name".to_string(), "string".to_string());
        schema_map.insert("address".to_string(), "struct".to_string());
        schema_map.insert("tags".to_string(), "list".to_string());

        // Note: The schema_map currently only supports flat types, but nested types
        // should work when the schema is inferred from the input or when properly
        // specified. For this test, we'll use the input schema as output schema
        // to demonstrate nested types work.
        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            None, // Use input schema to allow nested types
        );

        let df = match ctx.execute_logical_plan(wasm_node.into()).await {
            Ok(df) => df,
            Err(e) => {
                eprintln!("Error executing logical plan: {:?}", e);
                panic!("Error executing logical plan: {:?}", e);
            }
        };
        let batches = match df.collect().await {
            Ok(batches) => batches,
            Err(e) => {
                eprintln!("Error collecting batches: {:?}", e);
                panic!("Error collecting batches: {:?}", e);
            }
        };

        // Verify we got batches
        assert!(!batches.is_empty(), "Should have at least one batch");

        // Convert output batch back to JSON for verification
        let from_json_converter = FromArrowToJsonConverter::new();
        let mut all_output_strings = Vec::new();
        for batch in &batches {
            if batch.num_rows() > 0 {
                let output_json = from_json_converter.convert_from_batch(batch).unwrap();
                let output_strings: Vec<String> = output_json
                    .into_iter()
                    .map(|bytes| String::from_utf8(bytes).unwrap())
                    .collect();
                all_output_strings.extend(output_strings);
            }
        }

        // Verify we got output
        assert_eq!(all_output_strings.len(), 2, "Should have 2 output rows");

        // Verify nested structure is present in output
        let first_output: serde_json::Value = serde_json::from_str(&all_output_strings[0]).unwrap();
        assert_eq!(first_output["id"], 1);
        assert_eq!(first_output["name"], "TEST1");
        assert!(
            first_output["address"].is_object(),
            "Address should be an object"
        );
    }

    #[tokio::test]
    async fn test_wasm_one_to_many_row_expansion() {
        // Create a test session with StreamlingQueryPlanner
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        // Input data - one row with an array field
        let input_data = [
            r#"{"id": 1, "name": "test1", "items": ["item1", "item2", "item3"]}"#,
            r#"{"id": 2, "name": "test2", "items": ["itemA", "itemB"]}"#,
        ];

        // Create input schema
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new(
                "items",
                arrow_schema::DataType::List(
                    arrow_schema::Field::new("item", arrow_schema::DataType::Utf8, false).into(),
                ),
                false,
            ),
        ]));

        // Convert input JSON to Arrow batch
        let mut input_converter = JsonToArrowConverter::new(input_schema.clone(), true, None);
        for json_str in input_data {
            input_converter.buffer(json_str.to_string());
        }
        let input_batch = input_converter.convert_to_batch().unwrap();

        ctx.register_batch("test_table", input_batch).unwrap();

        // Script that returns an array to expand one row into many rows
        let script = r#"
        function invoke(data) {
            // Return an array to expand one input row into multiple output rows
            return data.items.map(function(item) {
                return {
                    id: data.id,
                    name: data.name,
                    item: item
                };
            });
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("name".to_string(), "string".to_string());
        schema_map.insert("item".to_string(), "string".to_string());
        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            Some(schema_map),
        );

        let df = match ctx.execute_logical_plan(wasm_node.into()).await {
            Ok(df) => df,
            Err(e) => {
                eprintln!("Error executing logical plan: {:?}", e);
                panic!("Error executing logical plan: {:?}", e);
            }
        };
        let batches = match df.collect().await {
            Ok(batches) => batches,
            Err(e) => {
                eprintln!("Error collecting batches: {:?}", e);
                panic!("Error collecting batches: {:?}", e);
            }
        };

        // Verify we got batches
        assert!(!batches.is_empty(), "Should have at least one batch");

        // Convert output batch back to JSON for verification
        let from_json_converter = FromArrowToJsonConverter::new();
        let mut all_output_strings = Vec::new();
        for batch in &batches {
            if batch.num_rows() > 0 {
                let output_json = from_json_converter.convert_from_batch(batch).unwrap();
                let output_strings: Vec<String> = output_json
                    .into_iter()
                    .map(|bytes| String::from_utf8(bytes).unwrap())
                    .collect();
                all_output_strings.extend(output_strings);
            }
        }

        // Verify we got expanded output: 3 rows from first input + 2 rows from second = 5 total
        assert_eq!(
            all_output_strings.len(),
            5,
            "Should have expanded 2 input rows into 5 output rows"
        );

        // Verify the expanded data
        let first_output: serde_json::Value = serde_json::from_str(&all_output_strings[0]).unwrap();
        assert_eq!(first_output["id"], 1);
        assert_eq!(first_output["name"], "test1");
        assert_eq!(first_output["item"], "item1");

        let third_output: serde_json::Value = serde_json::from_str(&all_output_strings[2]).unwrap();
        assert_eq!(third_output["id"], 1);
        assert_eq!(third_output["item"], "item3");

        let fourth_output: serde_json::Value =
            serde_json::from_str(&all_output_strings[3]).unwrap();
        assert_eq!(fourth_output["id"], 2);
        assert_eq!(fourth_output["item"], "itemA");
    }

    #[tokio::test]
    async fn test_wasm_null_fields_decoded_correctly() {
        // Create a test session with StreamlingQueryPlanner
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        // Input data
        let input_data = [r#"{"id": 1, "name": "test1"}"#];

        // Create input schema
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
        ]));

        // Convert input JSON to Arrow batch
        let mut input_converter = JsonToArrowConverter::new(input_schema.clone(), true, None);
        for json_str in input_data {
            input_converter.buffer(json_str.to_string());
        }
        let input_batch = input_converter.convert_to_batch().unwrap();

        ctx.register_batch("test_table", input_batch).unwrap();

        // Script that returns all fields, with some explicitly set to null
        let script = r#"
        function invoke(data) {
            return {
                id: data.id,
                name: data.name,
                optional_string: null,
                optional_int: null,
                optional_bool: null
            };
        }
        "#;

        // Create output schema with nullable fields
        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("name".to_string(), "string".to_string());
        schema_map.insert("optional_string".to_string(), "string".to_string());
        schema_map.insert("optional_int".to_string(), "int64".to_string());
        schema_map.insert("optional_bool".to_string(), "boolean".to_string());

        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            Some(schema_map),
        );

        let df = match ctx.execute_logical_plan(wasm_node.into()).await {
            Ok(df) => df,
            Err(e) => {
                eprintln!("Error executing logical plan: {:?}", e);
                panic!("Error executing logical plan: {:?}", e);
            }
        };
        let batches = match df.collect().await {
            Ok(batches) => batches,
            Err(e) => {
                eprintln!("Error collecting batches: {:?}", e);
                panic!("Error collecting batches: {:?}", e);
            }
        };

        // Verify we got batches
        assert!(!batches.is_empty(), "Should have at least one batch");

        // Verify the schema has all fields (including _gs_op which is always added)
        let schema = batches[0].schema();
        assert_eq!(
            schema.fields().len(),
            6,
            "Schema should have 6 fields (5 user fields + _gs_op)"
        );
        assert!(
            schema.field_with_name("id").is_ok(),
            "Schema should have 'id' field"
        );
        assert!(
            schema.field_with_name("name").is_ok(),
            "Schema should have 'name' field"
        );
        assert!(
            schema.field_with_name("optional_string").is_ok(),
            "Schema should have 'optional_string' field"
        );
        assert!(
            schema.field_with_name("optional_int").is_ok(),
            "Schema should have 'optional_int' field"
        );
        assert!(
            schema.field_with_name("optional_bool").is_ok(),
            "Schema should have 'optional_bool' field"
        );

        // Verify all fields are nullable
        assert!(
            schema
                .field_with_name("optional_string")
                .unwrap()
                .is_nullable(),
            "optional_string should be nullable"
        );
        assert!(
            schema
                .field_with_name("optional_int")
                .unwrap()
                .is_nullable(),
            "optional_int should be nullable"
        );
        assert!(
            schema
                .field_with_name("optional_bool")
                .unwrap()
                .is_nullable(),
            "optional_bool should be nullable"
        );

        // Verify the batch has all 6 columns (5 user fields + _gs_op)
        assert_eq!(
            batches[0].num_columns(),
            6,
            "Batch should have 6 columns (5 user fields + _gs_op)"
        );

        // Verify null values are correctly represented
        let optional_string_col = batches[0]
            .column_by_name("optional_string")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(
            optional_string_col.is_null(0),
            "optional_string should be null"
        );

        let optional_int_col = batches[0]
            .column_by_name("optional_int")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert!(optional_int_col.is_null(0), "optional_int should be null");

        let optional_bool_col = batches[0]
            .column_by_name("optional_bool")
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(optional_bool_col.is_null(0), "optional_bool should be null");

        // Verify non-null fields have values
        let id_col = batches[0]
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(id_col.value(0), 1, "id should be 1");
        assert!(!id_col.is_null(0), "id should not be null");

        let name_col = batches[0]
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(name_col.value(0), "test1", "name should be 'test1'");
        assert!(!name_col.is_null(0), "name should not be null");
    }

    #[tokio::test]
    async fn test_wasm_missing_and_undefined_columns_preserve_types() {
        // Test that when columns are missing (undefined) or null, they still return with correct types
        // Create a test session with StreamlingQueryPlanner
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        // Input data
        let input_data = [
            r#"{"id": 1, "name": "test1"}"#,
            r#"{"id": 2, "name": "test2"}"#,
            r#"{"id": 3, "name": "test3"}"#,
        ];

        // Create input schema
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
        ]));

        // Convert input JSON to Arrow batch
        let mut input_converter = JsonToArrowConverter::new(input_schema.clone(), true, None);
        for json_str in input_data {
            input_converter.buffer(json_str.to_string());
        }
        let input_batch = input_converter.convert_to_batch().unwrap();

        ctx.register_batch("test_table", input_batch).unwrap();

        // Script that returns objects with:
        // - Row 1: all fields present
        // - Row 2: some fields missing (undefined), some null
        // - Row 3: some fields missing (undefined), some present
        let script = r#"
        function invoke(data) {
            if (data.id === 1) {
                // First row: all fields present
                return {
                    id: data.id,
                    name: data.name,
                    score: 100.5,
                    active: true,
                    count: 42
                };
            } else if (data.id === 2) {
                // Second row: some fields missing (undefined), some explicitly null
                return {
                    id: data.id,
                    name: data.name,
                    score: null,
                    // active is missing (undefined)
                    count: null
                };
            } else {
                // Third row: some fields missing (undefined), some present
                return {
                    id: data.id,
                    name: data.name,
                    score: 75.25,
                    // active is missing (undefined)
                    count: 10
                };
            }
        }
        "#;

        // Create output schema with various types
        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("name".to_string(), "string".to_string());
        schema_map.insert("score".to_string(), "float64".to_string());
        schema_map.insert("active".to_string(), "boolean".to_string());
        schema_map.insert("count".to_string(), "int64".to_string());

        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            Some(schema_map),
        );

        let df = match ctx.execute_logical_plan(wasm_node.into()).await {
            Ok(df) => df,
            Err(e) => {
                eprintln!("Error executing logical plan: {:?}", e);
                panic!("Error executing logical plan: {:?}", e);
            }
        };
        let batches = match df.collect().await {
            Ok(batches) => batches,
            Err(e) => {
                eprintln!("Error collecting batches: {:?}", e);
                panic!("Error collecting batches: {:?}", e);
            }
        };

        // Verify we got batches
        assert!(!batches.is_empty(), "Should have at least one batch");

        let combined_batch = &batches[0];
        let schema = combined_batch.schema();

        // Verify the schema has all fields (including _gs_op which is always added)
        assert_eq!(
            schema.fields().len(),
            6,
            "Schema should have 6 fields (5 user fields + _gs_op)"
        );

        // Verify all columns exist and have correct types
        let id_field = schema.field_with_name("id").unwrap();
        assert_eq!(id_field.data_type(), &arrow_schema::DataType::Int64);
        assert!(id_field.is_nullable());

        let name_field = schema.field_with_name("name").unwrap();
        assert_eq!(name_field.data_type(), &arrow_schema::DataType::Utf8);
        assert!(name_field.is_nullable());

        let score_field = schema.field_with_name("score").unwrap();
        assert_eq!(score_field.data_type(), &arrow_schema::DataType::Float64);
        assert!(score_field.is_nullable(), "score should be nullable");

        let active_field = schema.field_with_name("active").unwrap();
        assert_eq!(active_field.data_type(), &arrow_schema::DataType::Boolean);
        assert!(active_field.is_nullable(), "active should be nullable");

        let count_field = schema.field_with_name("count").unwrap();
        assert_eq!(count_field.data_type(), &arrow_schema::DataType::Int64);
        assert!(count_field.is_nullable());

        // Verify the batch has all 6 columns (5 user fields + _gs_op)
        assert_eq!(
            combined_batch.num_columns(),
            6,
            "Batch should have 6 columns (5 user fields + _gs_op)"
        );
        assert_eq!(combined_batch.num_rows(), 3, "Batch should have 3 rows");

        // Verify column types are correct by downcasting
        use datafusion::arrow::array::{BooleanArray, Float64Array, Int64Array, StringArray};

        // Verify id column (Int64Array)
        let id_col = combined_batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column should be Int64Array");
        assert_eq!(id_col.value(0), 1);
        assert_eq!(id_col.value(1), 2);
        assert_eq!(id_col.value(2), 3);

        // Verify name column (StringArray)
        let name_col = combined_batch
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name column should be StringArray");
        assert_eq!(name_col.value(0), "test1");
        assert_eq!(name_col.value(1), "test2");
        assert_eq!(name_col.value(2), "test3");

        // Verify score column (Float64Array) - should be Float64 even when null/missing
        let score_col = combined_batch
            .column_by_name("score")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("score column should be Float64Array even when null/missing");
        assert_eq!(score_col.value(0), 100.5);
        assert!(score_col.is_null(1), "score should be null in row 2");
        assert_eq!(score_col.value(2), 75.25);

        // Verify active column (BooleanArray) - should be Boolean even when missing
        let active_col = combined_batch
            .column_by_name("active")
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("active column should be BooleanArray even when missing");
        assert!(active_col.value(0));
        assert!(
            active_col.is_null(1),
            "active should be null in row 2 (was missing)"
        );
        assert!(
            active_col.is_null(2),
            "active should be null in row 3 (was missing)"
        );

        // Verify count column (Int64Array) - should be Int64 even when null/missing
        let count_col = combined_batch
            .column_by_name("count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be Int64Array even when null/missing");
        assert_eq!(count_col.value(0), 42);
        assert!(count_col.is_null(1), "count should be null in row 2");
        assert_eq!(count_col.value(2), 10);
    }

    #[tokio::test]
    async fn test_wasm_null_fields_with_one_to_many_expansion() {
        // Create a test session with StreamlingQueryPlanner
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        // Input data with items array
        let input_data = [r#"{"id": 1, "name": "test1", "items": ["item1", "item2"]}"#];

        // Create input schema
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new(
                "items",
                arrow_schema::DataType::List(
                    arrow_schema::Field::new("item", arrow_schema::DataType::Utf8, false).into(),
                ),
                false,
            ),
        ]));

        // Convert input JSON to Arrow batch
        let mut input_converter = JsonToArrowConverter::new(input_schema.clone(), true, None);
        for json_str in input_data {
            input_converter.buffer(json_str.to_string());
        }
        let input_batch = input_converter.convert_to_batch().unwrap();

        ctx.register_batch("test_table", input_batch).unwrap();

        // Script that returns an array with some fields set to null
        let script = r#"
        function invoke(data) {
            return data.items.map(function(item, index) {
                return {
                    id: data.id,
                    name: data.name,
                    item: item,
                    optional_string: index === 0 ? "present" : null,
                    optional_int: index === 0 ? 42 : null,
                    optional_bool: index === 0 ? true : null
                };
            });
        }
        "#;

        // Create output schema with nullable fields
        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("name".to_string(), "string".to_string());
        schema_map.insert("item".to_string(), "string".to_string());
        schema_map.insert("optional_string".to_string(), "string".to_string());
        schema_map.insert("optional_int".to_string(), "int64".to_string());
        schema_map.insert("optional_bool".to_string(), "boolean".to_string());

        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            Some(schema_map),
        );

        let df = match ctx.execute_logical_plan(wasm_node.into()).await {
            Ok(df) => df,
            Err(e) => {
                eprintln!("Error executing logical plan: {:?}", e);
                panic!("Error executing logical plan: {:?}", e);
            }
        };
        let batches = match df.collect().await {
            Ok(batches) => batches,
            Err(e) => {
                eprintln!("Error collecting batches: {:?}", e);
                panic!("Error collecting batches: {:?}", e);
            }
        };

        // Verify we got batches
        assert!(!batches.is_empty(), "Should have at least one batch");

        // Verify the schema has all 7 fields (6 user fields + _gs_op)
        let schema = batches[0].schema();
        assert_eq!(
            schema.fields().len(),
            7,
            "Schema should have 7 fields (6 user fields + _gs_op)"
        );

        // Verify the batch has all 7 columns (6 user fields + _gs_op)
        assert_eq!(
            batches[0].num_columns(),
            7,
            "Batch should have 7 columns (6 user fields + _gs_op)"
        );

        // Collect all rows from all batches
        let mut all_output_strings = Vec::new();
        let from_json_converter = FromArrowToJsonConverter::new();
        for batch in &batches {
            if batch.num_rows() > 0 {
                let output_json = from_json_converter.convert_from_batch(batch).unwrap();
                let output_strings: Vec<String> = output_json
                    .into_iter()
                    .map(|bytes| String::from_utf8(bytes).unwrap())
                    .collect();
                all_output_strings.extend(output_strings);
            }
        }

        // Verify we got 2 rows (one-to-many expansion)
        assert_eq!(
            all_output_strings.len(),
            2,
            "Should have expanded 1 input row into 2 output rows"
        );

        // Verify first row has non-null optional fields
        let first_output: serde_json::Value = serde_json::from_str(&all_output_strings[0]).unwrap();
        assert_eq!(first_output["id"], 1);
        assert_eq!(first_output["item"], "item1");
        assert_eq!(first_output["optional_string"], "present");
        assert_eq!(first_output["optional_int"], 42);
        assert_eq!(first_output["optional_bool"], true);

        // Verify second row has null optional fields
        let second_output: serde_json::Value =
            serde_json::from_str(&all_output_strings[1]).unwrap();
        assert_eq!(second_output["id"], 1);
        assert_eq!(second_output["item"], "item2");
        assert!(second_output["optional_string"].is_null());
        assert!(second_output["optional_int"].is_null());
        assert!(second_output["optional_bool"].is_null());

        // Combine all batches for Arrow array verification
        let combined_batch = concat_batches(&batches[0].schema(), &batches).unwrap();

        // Verify null values are correctly represented in Arrow arrays
        let optional_string_col = combined_batch
            .column_by_name("optional_string")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(
            !optional_string_col.is_null(0),
            "First row optional_string should not be null"
        );
        assert_eq!(optional_string_col.value(0), "present");
        assert!(
            optional_string_col.is_null(1),
            "Second row optional_string should be null"
        );

        let optional_int_col = combined_batch
            .column_by_name("optional_int")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert!(
            !optional_int_col.is_null(0),
            "First row optional_int should not be null"
        );
        assert_eq!(optional_int_col.value(0), 42);
        assert!(
            optional_int_col.is_null(1),
            "Second row optional_int should be null"
        );

        let optional_bool_col = combined_batch
            .column_by_name("optional_bool")
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(
            !optional_bool_col.is_null(0),
            "First row optional_bool should not be null"
        );
        assert!(optional_bool_col.value(0));
        assert!(
            optional_bool_col.is_null(1),
            "Second row optional_bool should be null"
        );
    }

    #[tokio::test]
    async fn test_wasm_transform_returning_empty_array() {
        // Test that a TypeScript transform returning an empty array [] doesn't crash the arrow deserializer
        // This is a regression test for the bug where returning [] would cause:
        // "Arrow IPC file contains no batches" error
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        // Input data - multiple rows
        let input_data = [
            r#"{"id": 1, "name": "test1", "items": []}"#,
            r#"{"id": 2, "name": "test2", "items": []}"#,
        ];

        // Create input schema
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new(
                "items",
                arrow_schema::DataType::List(
                    arrow_schema::Field::new("item", arrow_schema::DataType::Utf8, false).into(),
                ),
                false,
            ),
        ]));

        // Convert input JSON to Arrow batch
        let mut input_converter = JsonToArrowConverter::new(input_schema.clone(), true, None);
        for json_str in input_data {
            input_converter.buffer(json_str.to_string());
        }
        let input_batch = input_converter.convert_to_batch().unwrap();

        ctx.register_batch("test_table", input_batch).unwrap();

        // Script that returns an empty array [] for each row
        // This should expand to zero output rows, not crash
        let script = r#"
        function invoke(data) {
            // Return empty array - this should result in zero output rows
            return [];
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("name".to_string(), "string".to_string());
        schema_map.insert("item".to_string(), "string".to_string());

        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            Some(schema_map),
        );

        let df = match ctx.execute_logical_plan(wasm_node.into()).await {
            Ok(df) => df,
            Err(e) => {
                eprintln!("Error executing logical plan: {:?}", e);
                panic!("Error executing logical plan: {:?}", e);
            }
        };
        let batches = match df.collect().await {
            Ok(batches) => batches,
            Err(e) => {
                eprintln!("Error collecting batches: {:?}", e);
                panic!(
                    "Error collecting batches: {:?}. This likely means the empty array return crashed the arrow deserializer.",
                    e
                );
            }
        };

        // Verify we got batches (may be empty)
        // The key is that this doesn't crash
        assert!(!batches.is_empty(), "Should have at least one batch");

        // Count total rows across all batches
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            total_rows, 0,
            "Should have zero output rows when returning empty array"
        );

        // Verify the schema is correct (output schema, not input)
        let schema = batches[0].schema();
        assert!(
            schema.field_with_name("id").is_ok() || schema.fields().len() == 4,
            "Schema should have output fields"
        );
    }

    #[tokio::test]
    async fn test_wasm_transform_returning_null_for_all_rows() {
        // Test that a TypeScript transform returning null for ALL rows doesn't crash the arrow deserializer
        // This is a regression test for the bug where filtering out all rows would cause:
        // "Arrow IPC file contains no batches" error
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        // Input data - multiple rows
        let input_data = [
            r#"{"id": 1, "name": "test1", "active": false}"#,
            r#"{"id": 2, "name": "test2", "active": false}"#,
            r#"{"id": 3, "name": "test3", "active": false}"#,
        ];

        // Create input schema
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new("active", arrow_schema::DataType::Boolean, false),
        ]));

        // Convert input JSON to Arrow batch
        let mut input_converter = JsonToArrowConverter::new(input_schema.clone(), true, None);
        for json_str in input_data {
            input_converter.buffer(json_str.to_string());
        }
        let input_batch = input_converter.convert_to_batch().unwrap();

        ctx.register_batch("test_table", input_batch).unwrap();

        // Script that returns null for every row (filters out all rows)
        // This should result in zero output rows, not crash
        let script = r#"
        function invoke(data) {
            // Return null to filter out ALL rows
            return null;
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("name".to_string(), "string".to_string());

        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            Some(schema_map),
        );

        let df = match ctx.execute_logical_plan(wasm_node.into()).await {
            Ok(df) => df,
            Err(e) => {
                eprintln!("Error executing logical plan: {:?}", e);
                panic!("Error executing logical plan: {:?}", e);
            }
        };
        let batches = match df.collect().await {
            Ok(batches) => batches,
            Err(e) => {
                eprintln!("Error collecting batches: {:?}", e);
                panic!(
                    "Error collecting batches: {:?}. This likely means returning null for all rows crashed the arrow deserializer.",
                    e
                );
            }
        };

        // Verify we got batches (may be empty)
        // The key is that this doesn't crash
        assert!(!batches.is_empty(), "Should have at least one batch");

        // Count total rows across all batches
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            total_rows, 0,
            "Should have zero output rows when returning null for all rows"
        );

        // Verify the schema is correct (output schema, not input)
        let schema = batches[0].schema();
        assert!(
            schema.field_with_name("id").is_ok() || schema.fields().len() == 3,
            "Schema should have output fields"
        );
    }

    #[tokio::test]
    async fn test_wasm_empty_batch_with_schema_change_and_metadata() {
        // Test that empty batches are handled correctly with schema changes and metadata propagation
        // Create a test session with StreamlingQueryPlanner
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        // Create input schema (different from output schema)
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("input_field1", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("input_field2", arrow_schema::DataType::Utf8, false),
        ]));

        // Create an empty batch with input schema and metadata
        use std::collections::HashMap;
        let mut metadata = HashMap::new();
        metadata.insert("custom_metadata".to_string(), "test_value".to_string());
        metadata.insert("another_key".to_string(), "another_value".to_string());
        use crate::checkpoints::checkpoint_management::{
            CheckpointEpoch, CheckpointMessage, enrich_batch_metadata_with_checkpoints,
            extract_checkpoint_messages,
        };
        let checkpoint_epoch = CheckpointEpoch(100);
        enrich_batch_metadata_with_checkpoints(
            &mut metadata,
            &[CheckpointMessage::Marker {
                epoch: checkpoint_epoch.clone(),
                created_at_ms: 0,
            }],
        );

        let empty_batch = RecordBatch::new_empty(input_schema.clone());
        let empty_batch_with_metadata =
            enrich_batch_with_metadata(empty_batch, metadata.clone()).unwrap();

        ctx.register_batch("test_table", empty_batch_with_metadata)
            .unwrap();

        // Script that filters out all rows (returns null to filter out the row)
        let script = r#"
        function invoke(data) {
            // Return null to filter out the row (but input is already empty)
            return null;
        }
        "#;

        // Create output schema (different from input schema)
        let mut schema_map = BTreeMap::new();
        schema_map.insert("output_field1".to_string(), "int64".to_string());
        schema_map.insert("output_field2".to_string(), "string".to_string());
        schema_map.insert("output_field3".to_string(), "boolean".to_string());

        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            Some(schema_map),
        );

        let df = match ctx.execute_logical_plan(wasm_node.into()).await {
            Ok(df) => df,
            Err(e) => {
                eprintln!("Error executing logical plan: {:?}", e);
                panic!("Error executing logical plan: {:?}", e);
            }
        };
        let batches = match df.collect().await {
            Ok(batches) => batches,
            Err(e) => {
                eprintln!("Error collecting batches: {:?}", e);
                panic!("Error collecting batches: {:?}", e);
            }
        };

        // Verify we got at least one batch
        assert!(!batches.is_empty(), "Should have at least one batch");

        // Find the empty batch
        let empty_batch = batches
            .iter()
            .find(|b| b.num_rows() == 0)
            .expect("Should have an empty batch");

        // Verify the empty batch has the OUTPUT schema, not the input schema
        let output_schema = empty_batch.schema();
        assert_eq!(
            output_schema.fields().len(),
            4,
            "Empty batch should have 4 fields (3 user fields + _gs_op)"
        );

        // Verify output schema fields match the expected output schema
        assert!(
            output_schema.field_with_name("output_field1").is_ok(),
            "Empty batch should have output_field1"
        );
        assert!(
            output_schema.field_with_name("output_field2").is_ok(),
            "Empty batch should have output_field2"
        );
        assert!(
            output_schema.field_with_name("output_field3").is_ok(),
            "Empty batch should have output_field3"
        );
        assert!(
            output_schema.field_with_name("_gs_op").is_ok(),
            "Empty batch should have _gs_op"
        );

        // Verify it does NOT have input schema fields
        assert!(
            output_schema.field_with_name("input_field1").is_err(),
            "Empty batch should NOT have input_field1 (wrong schema)"
        );
        assert!(
            output_schema.field_with_name("input_field2").is_err(),
            "Empty batch should NOT have input_field2 (wrong schema)"
        );

        // Verify metadata propagation
        let output_metadata = output_schema.metadata();
        assert_eq!(
            output_metadata.get("custom_metadata"),
            Some(&"test_value".to_string()),
            "Custom metadata should be propagated"
        );
        assert_eq!(
            output_metadata.get("another_key"),
            Some(&"another_value".to_string()),
            "Another metadata key should be propagated"
        );
        let checkpoint_messages = extract_checkpoint_messages(output_metadata);
        assert!(matches!(
            checkpoint_messages.as_slice(),
            [CheckpointMessage::Marker { epoch, .. }] if epoch == &checkpoint_epoch
        ));
        // Verify the batch is actually empty
        assert_eq!(empty_batch.num_rows(), 0, "Batch should be empty");
        assert_eq!(
            empty_batch.num_columns(),
            4,
            "Empty batch should have 4 columns (3 user fields + _gs_op)"
        );
    }

    #[tokio::test]
    async fn test_wasm_processes_every_input_partition() {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        let num_rows = 100;
        let input_data: Vec<String> = (0..num_rows)
            .map(|i| format!(r#"{{"id": {}, "name": "test{}"}}"#, i, i))
            .collect();

        // Create input schema
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
        ]));

        // Convert input JSON to Arrow batch
        let mut input_converter = JsonToArrowConverter::new(input_schema.clone(), true, None);
        for json_str in &input_data {
            input_converter.buffer(json_str.clone());
        }
        let input_batch = input_converter.convert_to_batch().unwrap();

        let table = MemTable::try_new(
            input_schema,
            vec![
                vec![input_batch.slice(0, num_rows / 2)],
                vec![input_batch.slice(num_rows / 2, num_rows / 2)],
            ],
        )
        .unwrap();
        ctx.register_table("test_table", Arc::new(table)).unwrap();

        // Script that returns id doubled to verify data integrity
        let script = r#"
        function invoke(data) {
            return {
                id: data.id,
                doubled: data.id * 2,
                name: data.name
            };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("doubled".to_string(), "int64".to_string());
        schema_map.insert("name".to_string(), "string".to_string());

        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            Some(schema_map),
        );

        let df = match ctx.execute_logical_plan(wasm_node.into()).await {
            Ok(df) => df,
            Err(e) => {
                eprintln!("Error executing logical plan: {:?}", e);
                panic!("Error executing logical plan: {:?}", e);
            }
        };
        let partitioned_batches = match df.collect_partitioned().await {
            Ok(partitioned_batches) => partitioned_batches,
            Err(e) => {
                eprintln!("Error collecting partitioned batches: {:?}", e);
                panic!("Error collecting partitioned batches: {:?}", e);
            }
        };

        assert_eq!(
            partitioned_batches.len(),
            2,
            "WASM must preserve input width"
        );
        assert_eq!(
            partitioned_batches
                .iter()
                .flatten()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            num_rows,
            "every input partition must be processed"
        );

        let rows_per_partition = num_rows / partitioned_batches.len();
        for (partition, batches) in partitioned_batches.iter().enumerate() {
            let schema = batches
                .first()
                .expect("each input partition must produce a batch")
                .schema();
            let batch = concat_batches(&schema, batches).unwrap();
            assert_eq!(batch.num_rows(), rows_per_partition);

            let id_column = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let doubled_column = batch
                .column_by_name("doubled")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();

            for row in 0..rows_per_partition {
                let expected_id = (partition * rows_per_partition + row) as i64;
                assert_eq!(
                    id_column.value(row),
                    expected_id,
                    "partition {partition} must preserve row order"
                );
                assert_eq!(
                    doubled_column.value(row),
                    expected_id * 2,
                    "partition {partition}, row {row} must preserve transformed values"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_wasm_non_ascii_strings() {
        // Non-ASCII text round-trips: an accented Latin-1 character and a
        // 4-byte UTF-8 emoji (a JS surrogate pair).
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        let input_data = [r#"{"id": 1, "name": "test1"}"#];

        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
        ]));

        let mut input_converter = JsonToArrowConverter::new(input_schema.clone(), true, None);
        for json_str in input_data {
            input_converter.buffer(json_str.to_string());
        }
        let input_batch = input_converter.convert_to_batch().unwrap();

        ctx.register_batch("test_table", input_batch).unwrap();

        let script = r#"
        function invoke(data) {
            return {
                id: data.id,
                name: "café " + "🎉",
            };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("name".to_string(), "string".to_string());

        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            1000,
            Some(schema_map),
        );

        let df = ctx.execute_logical_plan(wasm_node.into()).await.unwrap();
        let batches = df.collect().await.unwrap();
        let schema = batches[0].schema();
        let batch = concat_batches(&schema, &batches).unwrap();

        assert_eq!(batch.num_rows(), 1);
        let name_col = batch
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name column should be StringArray");
        assert_eq!(name_col.value(0), "café 🎉");
    }

    #[tokio::test]
    async fn test_wasm_large_string_batch() {
        // 1000 rows, each producing a distinct 10 KB string, decode correctly.
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);

        let num_rows = 1000;
        let ids: Vec<i64> = (0..num_rows).collect();
        let names: Vec<String> = ids.iter().map(|id| format!("name{id}")).collect();

        let input_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
        ]));
        let input_batch = RecordBatch::try_new(
            input_schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap();
        ctx.register_batch("test_table", input_batch).unwrap();

        // Each output row's "blob" field is a distinct 10 KB string, built
        // from the row's own id so a corrupted/misaligned row is detectable.
        let script = r#"
        function invoke(data) {
            return {
                id: data.id,
                blob: (data.id + "_").repeat(1250),
            };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("blob".to_string(), "string".to_string());

        let wasm_node = WasmRunnerNode::new(
            ctx.table("test_table")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap(),
            "javascript".to_string(),
            script.to_string(),
            None,
            (num_rows * 2) as u32,
            Some(schema_map),
        );

        let df = ctx.execute_logical_plan(wasm_node.into()).await.unwrap();
        let batches = df.collect().await.unwrap();
        let schema = batches[0].schema();
        let batch = concat_batches(&schema, &batches).unwrap();

        assert_eq!(batch.num_rows(), num_rows as usize);
        let id_col = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let blob_col = batch
            .column_by_name("blob")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        for i in 0..num_rows as usize {
            let id = id_col.value(i);
            let expected_prefix = format!("{id}_");
            assert!(
                blob_col.value(i).starts_with(&expected_prefix),
                "row {i}'s blob should start with its own id"
            );
            assert_eq!(
                blob_col.value(i).len(),
                expected_prefix.len() * 1250,
                "row {i}'s blob should be the full repeated length"
            );
        }
    }

    /// Runs `process_batch` once for the given script, input batch, and output schema.
    fn run_process_batch(
        input_batch: &RecordBatch,
        script: &str,
        output_schema: &SchemaRef,
    ) -> Result<RecordBatch> {
        let mut plugin = WasmRunnerExec::create_wasm_plugin(None, script.to_string()).unwrap();
        WasmRunnerExec::process_batch(input_batch, &mut plugin, output_schema)
    }

    /// Converts every row of a batch to a `serde_json::Value` for structural
    /// comparison against an expected JSON literal. Not usable with NaN/Infinity
    /// float values (`serde_json` can't represent them); tests with those
    /// compare the Arrow arrays directly instead.
    fn to_json_rows(batch: &RecordBatch) -> Vec<serde_json::Value> {
        FromArrowToJsonConverter::new()
            .convert_from_batch(batch)
            .unwrap()
            .into_iter()
            .map(|bytes| serde_json::from_slice(&bytes).unwrap())
            .collect()
    }

    #[test]
    fn test_wasm_numeric_lists_preserve_arrays() {
        use arrow::array::ListArray;
        use arrow::datatypes::Int32Type;

        // A null child makes flechette use ordinary arrays instead of typed arrays.
        for last in [Some(4), None] {
            let values = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                Some(vec![Some(1), Some(2)]),
                Some(vec![]),
                Some(vec![Some(3), last]),
                None,
            ]));
            let list_field = Field::new("values", values.data_type().clone(), true);
            let input_schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                list_field.clone(),
            ]));
            let input_batch = RecordBatch::try_new(
                input_schema,
                vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4])), values],
            )
            .unwrap();
            let output_schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                list_field.clone(),
                Field::new("nested", DataType::Struct(vec![list_field].into()), true),
            ]));
            let script = r#"
        function invoke(data) {
            return { id: data.id, values: data.values, nested: { values: data.values } };
        }
        "#;

            let output_batch = run_process_batch(&input_batch, script, &output_schema).unwrap();
            let expected: Vec<_> = [
                serde_json::json!([1, 2]),
                serde_json::json!([]),
                serde_json::json!([3, last]),
                serde_json::Value::Null,
            ]
            .into_iter()
            .enumerate()
            .map(|(i, values)| {
                serde_json::json!({
                    "id": i + 1, "values": values, "nested": { "values": values }
                })
            })
            .collect();
            assert_eq!(to_json_rows(&output_batch), expected);
        }
    }

    #[tokio::test]
    async fn test_wasm_coercible_value_kinds() {
        // arrow_json's decoder (with `coerce_primitive` on) coerces a value of
        // a different-but-compatible JS kind into the declared column type: a
        // numeric string parses into a number column, a float into an int
        // column truncates toward zero, and a number into a string column
        // becomes its string form.
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let input_batch =
            RecordBatch::try_new(input_schema, vec![Arc::new(Int64Array::from(vec![1_i64]))])
                .unwrap();

        let script = r#"
        function invoke(data) {
            return {
                id: data.id,
                count_from_string: "10",
                count_from_float: 2.9,
                label_from_number: 42,
            };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("count_from_string".to_string(), "int64".to_string());
        schema_map.insert("count_from_float".to_string(), "int64".to_string());
        schema_map.insert("label_from_number".to_string(), "string".to_string());
        let output_schema = WasmRunnerNode::create_arrow_schema_from_map(&schema_map).unwrap();

        let batch = run_process_batch(&input_batch, script, &output_schema).unwrap();

        let count_from_string = batch
            .column_by_name("count_from_string")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count_from_string.value(0), 10, "\"10\" should parse to 10");

        let count_from_float = batch
            .column_by_name("count_from_float")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count_from_float.value(0), 2, "2.9 should truncate to 2");

        let label_from_number = batch
            .column_by_name("label_from_number")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            label_from_number.value(0),
            "42",
            "42 should become the string \"42\""
        );
    }

    #[tokio::test]
    async fn test_wasm_extra_keys_are_ignored() {
        // A key the script returns that isn't in the declared output schema
        // is ignored rather than causing an error.
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(Int64Array::from(vec![1_i64, 2]))],
        )
        .unwrap();

        let script = r#"
        function invoke(data) {
            return { id: data.id, label: "row" + data.id, extra: "not in schema" };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("label".to_string(), "string".to_string());
        let output_schema = WasmRunnerNode::create_arrow_schema_from_map(&schema_map).unwrap();

        let batch = run_process_batch(&input_batch, script, &output_schema).unwrap();

        assert_eq!(
            batch.num_columns(),
            3,
            "id + label + _gs_op, 'extra' must not appear"
        );
        assert_eq!(
            to_json_rows(&batch),
            vec![
                serde_json::json!({"_gs_op": "i", "id": 1, "label": "row1"}),
                serde_json::json!({"_gs_op": "i", "id": 2, "label": "row2"}),
            ]
        );
    }

    #[tokio::test]
    async fn test_wasm_mixed_kinds_in_one_column_work_per_value() {
        // A column doesn't need one consistent JS kind across rows: each
        // row's value is coerced into the declared type independently.
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(Int64Array::from(vec![1_i64, 2]))],
        )
        .unwrap();

        let script = r#"
        function invoke(data) {
            if (data.id === 1) {
                return { id: data.id, value: 5 };
            }
            return { id: data.id, value: "10" };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("value".to_string(), "int64".to_string());
        let output_schema = WasmRunnerNode::create_arrow_schema_from_map(&schema_map).unwrap();

        let batch = run_process_batch(&input_batch, script, &output_schema).unwrap();

        let value_col = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(value_col.value(0), 5);
        assert_eq!(value_col.value(1), 10);
    }

    #[tokio::test]
    async fn test_wasm_nan_and_infinity_become_null() {
        // JSON.stringify serializes NaN and Infinity as `null`, so a script
        // returning either loses the value and decodes as null.
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(Int64Array::from(vec![1_i64, 2]))],
        )
        .unwrap();

        let script = r#"
        function invoke(data) {
            if (data.id === 1) {
                return { id: data.id, amount: NaN };
            }
            return { id: data.id, amount: Infinity };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("amount".to_string(), "float64".to_string());
        let output_schema = WasmRunnerNode::create_arrow_schema_from_map(&schema_map).unwrap();

        let batch = run_process_batch(&input_batch, script, &output_schema).unwrap();

        let amount = batch
            .column_by_name("amount")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(amount.is_null(0), "NaN should decode as null");
        assert!(amount.is_null(1), "Infinity should decode as null");
    }

    #[tokio::test]
    async fn test_wasm_large_integer_decodes_exact() {
        // A value above `Number.MAX_SAFE_INTEGER` that's still exactly
        // representable as a float64 decodes to the exact integer.
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let input_batch =
            RecordBatch::try_new(input_schema, vec![Arc::new(Int64Array::from(vec![1_i64]))])
                .unwrap();

        // 2**53, exactly representable as a float64, one past MAX_SAFE_INTEGER.
        let script = r#"
        function invoke(data) {
            return { id: data.id, count: Number.MAX_SAFE_INTEGER + 1 };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("count".to_string(), "int64".to_string());
        let output_schema = WasmRunnerNode::create_arrow_schema_from_map(&schema_map).unwrap();

        let batch = run_process_batch(&input_batch, script, &output_schema).unwrap();

        let count_col = batch
            .column_by_name("count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count_col.value(0), 9_007_199_254_740_992);
    }

    #[tokio::test]
    async fn test_wasm_bigint_into_int64_is_exact() {
        // `BigInt.prototype.toJSON` writes a BigInt as its decimal string;
        // arrow_json parses a numeric string into an int64 column exactly,
        // with no float64 round-trip precision loss.
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let input_batch =
            RecordBatch::try_new(input_schema, vec![Arc::new(Int64Array::from(vec![1_i64]))])
                .unwrap();

        let script = r#"
        function invoke(data) {
            return { id: data.id, count: 9007199254740993n };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("count".to_string(), "int64".to_string());
        let output_schema = WasmRunnerNode::create_arrow_schema_from_map(&schema_map).unwrap();

        let batch = run_process_batch(&input_batch, script, &output_schema).unwrap();

        let count_col = batch
            .column_by_name("count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count_col.value(0), 9_007_199_254_740_993);
    }

    #[test]
    fn test_wasm_script_can_change_and_copy_its_input() {
        let nested = |name: &str, fields: Vec<Field>| {
            Field::new(name, DataType::Struct(fields.into()), true)
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("x", DataType::Utf8, true),
            nested(
                "point",
                vec![
                    Field::new("a", DataType::Int64, true),
                    Field::new("b", DataType::Utf8, true),
                ],
            ),
            Field::new_list(
                "items",
                nested("item", vec![Field::new("n", DataType::Int64, true)]),
                true,
            ),
            Field::new_list("tags", Field::new_list_field(DataType::Utf8, true), true),
            Field::new_list("nums", Field::new_list_field(DataType::Int32, true), true),
            Field::new("_gs_op", DataType::Utf8, false),
        ]));
        let row = serde_json::json!({
            "id": 7, "x": null, "point": {"a": 1, "b": "p"}, "items": [{"n": 1}, {"n": 2}],
            "tags": ["t"], "nums": [1, 2], "_gs_op": "u",
        });
        let input = JsonToArrowConverter::try_new(schema.clone(), true, None, true)
            .unwrap()
            .decode_ndjson(row.to_string().as_bytes())
            .unwrap();

        let with = |changes: serde_json::Value| {
            let mut row = row.clone();
            for (key, value) in changes.as_object().unwrap() {
                row[key] = value.clone();
            }
            row
        };
        let x = |value: &str| vec![with(serde_json::json!({ "x": value }))];
        for (body, expected) in [
            ("return input", vec![row.clone()]),
            ("return {...input}", vec![row.clone()]),
            ("return Object.assign({}, input)", vec![row.clone()]),
            (
                "input.point = JSON.parse(JSON.stringify(input.point)); return input",
                vec![row.clone()],
            ),
            ("input.x = 'new'; return input", x("new")),
            (
                "input.x = 'new'; input.x += input.x; return input",
                x("newnew"),
            ),
            ("return {...input, x: 'new'}", x("new")),
            ("input.x = 'new'; return {...input}", x("new")),
            (
                "input.x = Object.keys(input).join(); return input",
                x("id,x,point,items,tags,nums,_gs_op"),
            ),
            (
                "let keys = []; for (const key in input) keys.push(key); return { ...input, x: keys.join() }",
                x("id,x,point,items,tags,nums,_gs_op"),
            ),
            (
                "input.x = `${'id' in input} ${'no' in input}`; return input",
                x("true false"),
            ),
            (
                "const { id, ...rest } = input; return { id, ...rest }",
                vec![row.clone()],
            ),
            (
                "return [input, {...input, x: 'new'}]",
                vec![row.clone(), x("new").remove(0)],
            ),
            (
                "delete input.point; return input",
                vec![with(serde_json::json!({ "point": null }))],
            ),
            (
                "input.point.a = 5; return input",
                vec![with(serde_json::json!({ "point": {"a": 5, "b": "p"} }))],
            ),
            (
                "input.point.a = 5; return { ...input, point: { ...input.point } }",
                vec![with(serde_json::json!({ "point": {"a": 5, "b": "p"} }))],
            ),
            (
                "input.items[1].n += 1; input.tags.push('u'); input.nums[0] = 9; return input",
                vec![with(serde_json::json!({
                    "items": [{"n": 1}, {"n": 3}], "tags": ["t", "u"], "nums": [9, 2],
                }))],
            ),
            // The operation of the input row stays.
            ("input._gs_op = 'd'; return input", vec![row.clone()]),
        ] {
            let script = format!("function process(input) {{ {body}; }}");
            let output = run_process_batch(&input, &script, &schema)
                .unwrap_or_else(|error| panic!("{body}: {error}"));
            assert_eq!(to_json_rows(&output), expected, "{body}");
        }
    }

    /// JSON, or a JavaScript number, does not hold the values of most of these columns exactly.
    #[test]
    fn test_wasm_keeps_the_values_that_a_script_does_not_change() {
        use arrow::array::{ArrayRef, AsArray, ListArray, MapBuilder, StringBuilder, StructArray};
        use arrow::compute::cast;
        use arrow::datatypes::{Date32Type, Float64Type, Int32Type, TimestampSecondType};
        use arrow_schema::TimeUnit;

        let text = |values: [Option<&str>; 3], data_type: DataType| -> ArrayRef {
            cast(&StringArray::from(values.to_vec()), &data_type).unwrap()
        };
        let time = |unit, tz: Option<&str>| {
            text(
                [
                    Some("2024-02-03T04:05:06.123456789"),
                    None,
                    Some("1960-02-03T04:05:06.987654321"),
                ],
                DataType::Timestamp(unit, tz.map(Into::into)),
            )
        };
        let binary = text([Some("ab"), None, Some("\u{e9}")], DataType::Binary);
        let mut map = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        map.keys().append_value("k");
        map.values().append_value("v");
        map.append(true).unwrap();
        map.append(false).unwrap();
        map.append(true).unwrap();
        let inner = StructArray::from(vec![
            (
                Arc::new(Field::new(
                    "at",
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                    true,
                )),
                time(TimeUnit::Microsecond, None),
            ),
            (
                Arc::new(Field::new("bytes", DataType::Binary, true)),
                binary.clone(),
            ),
        ]);
        let nums = ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some([Some(1), Some(2)]),
            None,
            Some([Some(3), Some(4)]),
        ]);
        let small = text(
            [Some("1.25"), None, Some("-1.25")],
            DataType::Decimal128(10, 2),
        );
        let priced = StructArray::from(vec![
            (
                Arc::new(Field::new("nums", nums.data_type().clone(), true)),
                Arc::new(nums) as ArrayRef,
            ),
            (
                Arc::new(Field::new("price", small.data_type().clone(), true)),
                small.clone(),
            ),
        ]);
        // JSON has no NaN and no infinity, and the runtime writes a negative zero as 0.
        let floats = [Some(f64::NAN), None, Some(-0.0)];
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("id", Arc::new(Int64Array::from(vec![1, 2, 3]))),
            (
                "text",
                text([Some("\u{feff}a"), None, Some("b")], DataType::Utf8),
            ),
            ("float", Arc::new(Float64Array::from(floats.to_vec()))),
            (
                "floats",
                Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([
                    Some(vec![Some(f64::INFINITY), Some(0.1)]),
                    None,
                    Some(floats.to_vec()),
                ])),
            ),
            ("second", time(TimeUnit::Second, None)),
            ("milli", time(TimeUnit::Millisecond, None)),
            ("micro", time(TimeUnit::Microsecond, None)),
            ("nano", time(TimeUnit::Nanosecond, None)),
            ("zoned", time(TimeUnit::Microsecond, Some("UTC"))),
            (
                "date",
                text(
                    [Some("2024-02-03"), None, Some("1960-02-03")],
                    DataType::Date32,
                ),
            ),
            ("small", small),
            (
                "large",
                text(
                    [Some("12345678901234567890.12"), None, Some("-0.01")],
                    DataType::Decimal256(50, 2),
                ),
            ),
            (
                "fixed",
                cast(
                    &text([Some("ab"), None, Some("cd")], DataType::Binary),
                    &DataType::FixedSizeBinary(2),
                )
                .unwrap(),
            ),
            ("bytes", binary),
            ("map", Arc::new(map.finish())),
            ("inner", Arc::new(inner)),
            ("priced", Arc::new(priced)),
        ];
        let input = RecordBatch::try_from_iter_with_nullable(
            columns
                .into_iter()
                .map(|(name, column)| (name, column, true)),
        )
        .unwrap();
        let mut fields = input.schema().fields().to_vec();
        fields.push(Arc::new(Field::new("extra", DataType::Float64, true)));
        let schema = Arc::new(Schema::new(fields));
        let run = |body: &str| {
            let script = format!("function process(input) {{ {body}; }}");
            run_process_batch(&input, &script, &schema).unwrap_or_else(|e| panic!("{body}: {e}"))
        };
        let columns_of = |batch: &RecordBatch| batch.columns()[..input.num_columns()].to_vec();

        for body in [
            "return input",
            "return {...input}",
            "input.extra = 1; return input",
            "input.inner = {...input.inner}; return {...input}",
        ] {
            assert_eq!(columns_of(&run(body)), columns_of(&input), "{body}");
        }

        // Each row keeps its own values when the script drops and multiplies rows.
        let output = run("return input.id === 2 ? null : [input, {...input, extra: 1}]");
        let expected = arrow::compute::take_record_batch(
            &input,
            &datafusion::arrow::array::UInt32Array::from(vec![0, 0, 2, 2]),
        )
        .unwrap();
        assert_eq!(columns_of(&output), columns_of(&expected));

        // A value that the script writes replaces the one of the input.
        let output = run("input.second = 1; input.small = 2.5; input.date = null; \
             input.map = { a: 'b' }; if (input.priced.nums) input.priced.nums[0] = 9; input.extra = input.micro; return input");
        let second = output["second"].as_primitive::<TimestampSecondType>();
        assert_eq!(second.values(), &[1, 1, 1]);
        assert_eq!(output["date"].as_primitive::<Date32Type>().null_count(), 3);
        let small = cast(&output["small"], &DataType::Float64).unwrap();
        assert_eq!(
            small.as_primitive::<Float64Type>().values(),
            &[2.5, 2.5, 2.5]
        );
        assert_eq!(
            output["map"].as_map().values().as_string::<i32>().value(2),
            "b"
        );
        let nums = output["priced"]
            .as_struct()
            .column(0)
            .as_list::<i32>()
            .values();
        assert_eq!(nums.as_primitive::<Int32Type>().values(), &[9, 2, 9, 4]);
        // `input` has a timestamp in milliseconds.
        let extra = output["extra"].as_primitive::<Float64Type>();
        assert_eq!(extra.value(0), 1_706_933_106_123.456);
    }

    /// To compare the keys of these arrays takes longer than a script may run.
    #[test]
    fn test_wasm_returns_large_binary_values_fast() {
        use arrow::array::BinaryArray;

        let blob = vec![7; 32 << 20];
        let blobs = Arc::new(BinaryArray::from(vec![blob.as_slice(), &blob[1..]]));
        let input = RecordBatch::try_from_iter([("blob", blobs as _)]).unwrap();
        let script = "function process(input) { return input; }";
        let output = run_process_batch(&input, script, &input.schema()).unwrap();
        assert!(output == input);
    }

    /// A script gets a 64-bit integer as a number when a number holds it exactly, else as a BigInt.
    #[test]
    fn test_wasm_reads_every_64_bit_integer_exactly() {
        use arrow::array::{Int32Array, ListArray, StructArray, UInt64Array};
        use arrow::buffer::OffsetBuffer;

        const SAFE: i64 = 9_007_199_254_740_991;
        let signed = Int64Array::from(vec![
            Some(0),
            Some(-1),
            Some(5),
            Some(SAFE),
            Some(-SAFE),
            Some(SAFE + 1),
            Some(-SAFE - 1),
            Some(SAFE + 2),
            Some(-SAFE - 2),
            Some(i64::MAX),
            Some(i64::MIN),
            None,
        ]);
        let unsigned: UInt64Array = signed.iter().map(|v| v.map(|v| v as u64)).collect();
        let kinds = |fits: fn(i64) -> bool| -> StringArray {
            let kind = |v: Option<i64>| match v {
                Some(v) if fits(v) => "number",
                Some(_) => "bigint",
                None => "object",
            };
            signed.iter().map(|v| Some(kind(v))).collect()
        };
        let fits = |v: i64| (-SAFE..=SAFE).contains(&v);
        let fits_unsigned = |v: i64| (0..=SAFE).contains(&v);

        let item = Arc::new(Field::new_list_field(DataType::Int64, true));
        let list = ListArray::new(
            item,
            OffsetBuffer::from_lengths(vec![1; signed.len()]),
            Arc::new(signed.clone()),
            None,
        );
        let inner = StructArray::from(vec![(
            Arc::new(Field::new("i", DataType::Int64, true)),
            Arc::new(signed.clone()) as _,
        )]);
        let ids: Int32Array = (0..signed.len() as i32).collect();
        let input = RecordBatch::try_from_iter_with_nullable([
            ("id", Arc::new(ids) as _, false),
            ("signed", Arc::new(signed.clone()) as _, true),
            ("unsigned", Arc::new(unsigned.clone()) as _, true),
            ("list", Arc::new(list) as _, true),
            ("inner", Arc::new(inner) as _, true),
            ("signed_kind", Arc::new(kinds(fits)) as _, true),
            ("unsigned_kind", Arc::new(kinds(fits_unsigned)) as _, true),
        ])
        .unwrap();

        let script = r#"
        function invoke({ id, signed, unsigned, list, inner }) {
            return {
                id, signed, unsigned, list, inner: { i: inner.i },
                signed_kind: typeof signed, unsigned_kind: typeof unsigned,
            };
        }
        "#;
        let output = run_process_batch(&input, script, &input.schema()).unwrap();
        assert_eq!(to_json_rows(&output), to_json_rows(&input));
    }

    #[tokio::test]
    async fn test_wasm_lone_surrogate_becomes_replacement_char() {
        // A lone (unpaired) UTF-16 surrogate serializes in JSON.stringify's
        // output as a `\udXXX` escape, which the Rust JSON decoder rejects.
        // `fixLoneSurrogates` in runtime.js replaces it with the U+FFFD
        // replacement character escape before the string reaches the host.
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let input_batch =
            RecordBatch::try_new(input_schema, vec![Arc::new(Int64Array::from(vec![1_i64]))])
                .unwrap();

        let script = r#"
        function invoke(data) {
            return { id: data.id, text: "\uD800" };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("text".to_string(), "string".to_string());
        let output_schema = WasmRunnerNode::create_arrow_schema_from_map(&schema_map).unwrap();

        let batch = run_process_batch(&input_batch, script, &output_schema).unwrap();

        let text_col = batch
            .column_by_name("text")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(text_col.value(0), "\u{FFFD}");
    }

    #[tokio::test]
    async fn test_wasm_literal_backslash_ud800_text_unchanged() {
        // A user string containing the literal text `\ud800` (a backslash
        // followed by the six characters u, d, 8, 0, 0, not an escape
        // sequence) round-trips unchanged: JSON.stringify writes the user's
        // backslash as `\\`, so `fixLoneSurrogates`'s "even number of
        // backslashes" check doesn't mistake it for a lone-surrogate escape.
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let input_batch =
            RecordBatch::try_new(input_schema, vec![Arc::new(Int64Array::from(vec![1_i64]))])
                .unwrap();

        let script = r#"
        function invoke(data) {
            return { id: data.id, text: "literal \\ud800 text" };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("text".to_string(), "string".to_string());
        let output_schema = WasmRunnerNode::create_arrow_schema_from_map(&schema_map).unwrap();

        let batch = run_process_batch(&input_batch, script, &output_schema).unwrap();

        let text_col = batch
            .column_by_name("text")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(text_col.value(0), "literal \\ud800 text");
    }

    /// A batch with both a lone surrogate (row 1) and a literal `\ud800` string (row 2) in the
    /// same call: `fixLoneSurrogates`'s cheap substring precheck runs over the whole joined
    /// output, so this confirms it still finds and fixes the true lone surrogate without
    /// touching the unrelated row's literal text.
    #[tokio::test]
    async fn test_wasm_lone_surrogate_and_literal_backslash_in_same_batch() {
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(Int64Array::from(vec![1_i64, 2]))],
        )
        .unwrap();

        let script = r#"
        function invoke(data) {
            if (data.id === 1) {
                return { id: data.id, text: "\uD800" };
            }
            return { id: data.id, text: "literal \\ud800 text" };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("text".to_string(), "string".to_string());
        let output_schema = WasmRunnerNode::create_arrow_schema_from_map(&schema_map).unwrap();

        let batch = run_process_batch(&input_batch, script, &output_schema).unwrap();

        let text_col = batch
            .column_by_name("text")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(text_col.value(0), "\u{FFFD}");
        assert_eq!(text_col.value(1), "literal \\ud800 text");
    }

    #[tokio::test]
    async fn test_wasm_string_into_boolean_column_errors() {
        // Unlike numbers and strings, a string value into a declared boolean
        // column is not coercible and fails with an error naming the column.
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let input_batch =
            RecordBatch::try_new(input_schema, vec![Arc::new(Int64Array::from(vec![1_i64]))])
                .unwrap();

        let script = r#"
        function invoke(data) {
            return { id: data.id, active: "true" };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("active".to_string(), "boolean".to_string());
        let output_schema = WasmRunnerNode::create_arrow_schema_from_map(&schema_map).unwrap();

        let error = run_process_batch(&input_batch, script, &output_schema)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("active") || error.contains("output schema"),
            "error should mention the offending column or the output schema: {error}"
        );
    }

    #[tokio::test]
    async fn test_wasm_int32_declared_type_works() {
        // Any declared type arrow_json supports decodes correctly.
        let input_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![Arc::new(Int64Array::from(vec![1_i64, 2]))],
        )
        .unwrap();

        let script = r#"
        function invoke(data) {
            return { id: data.id, code: data.id * 10 };
        }
        "#;

        let mut schema_map = BTreeMap::new();
        schema_map.insert("id".to_string(), "int64".to_string());
        schema_map.insert("code".to_string(), "int32".to_string());
        let output_schema = WasmRunnerNode::create_arrow_schema_from_map(&schema_map).unwrap();
        assert_eq!(
            output_schema.field_with_name("code").unwrap().data_type(),
            &arrow_schema::DataType::Int32
        );

        let batch = run_process_batch(&input_batch, script, &output_schema).unwrap();

        let code_col = batch
            .column_by_name("code")
            .unwrap()
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .unwrap();
        assert_eq!(code_col.value(0), 10);
        assert_eq!(code_col.value(1), 20);
    }

    #[tokio::test]
    async fn test_wasm_dictionary_input_column_without_declared_schema() {
        // With no `schema:`, the output schema is the input schema. A dictionary column
        // (e.g. a Hive partition column, `Dictionary(UInt16, Utf8)`) has no arrow_json
        // decoder, so it must decode as its value type and come back as the dictionary.
        let dict_type = arrow_schema::DataType::Dictionary(
            Box::new(arrow_schema::DataType::UInt16),
            Box::new(arrow_schema::DataType::Utf8),
        );
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("dt", dict_type.clone(), true),
        ]));
        let dt: arrow::array::DictionaryArray<arrow::datatypes::UInt16Type> =
            vec![Some("2026-01-01"), None].into_iter().collect();
        let input_batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1_i64, 2])), Arc::new(dt)],
        )
        .unwrap();

        let script = r#"
        function invoke(data) {
            return { id: data.id, dt: data.dt };
        }
        "#;

        let batch = run_process_batch(&input_batch, script, &schema).unwrap();

        let dt_col = batch.column_by_name("dt").unwrap();
        assert_eq!(dt_col.data_type(), &dict_type);
        let dt_values = arrow::compute::cast(dt_col, &arrow_schema::DataType::Utf8).unwrap();
        assert_eq!(
            dt_values.as_any().downcast_ref::<StringArray>().unwrap(),
            &StringArray::from(vec![Some("2026-01-01"), None])
        );
    }
}
