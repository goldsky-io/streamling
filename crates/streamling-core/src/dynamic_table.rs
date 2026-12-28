mod in_memory;
mod key_set;
mod postgres;

use arrow_schema::DataType;
use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StringArray, StringViewArray};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr, LogicalPlan};
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::num::NonZeroU32;
use std::sync::{Arc, RwLock};
use streamling_config::app_config::{DynamicTableBackendConfig, DynamicTableBackendType};

use crate::batch_query::BatchQuery;
use crate::error::Result as StreamlingResult;
use crate::{streamling_err, streamling_user_err};

use crate::dynamic_table::postgres::PostgresDynamicTableBackendFactory;
use crate::operators::wrapping::{inputs_through_nodes, wrapping_node};
use crate::session::SessionManager;
use crate::side_output::SourceSideOutput;
use crate::topology::{DynamicTableTransform, PipelineTopology, Transform};
pub use in_memory::InMemoryDynamicTableBackend;
pub use postgres::PostgresDynamicTableBackend;

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum DynamicTableBackendError {
    Initialization(String),
    Connection(String),
    Query(String),
    StringArrayExpected,
}

impl std::fmt::Display for DynamicTableBackendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Initialization(detail) => write!(f, "Initialization: {detail}"),
            Self::Connection(detail) => write!(f, "Connection: {detail}"),
            Self::Query(detail) => write!(f, "Query: {detail}"),
            Self::StringArrayExpected => write!(f, "StringArrayExpected"),
        }
    }
}

impl std::error::Error for DynamicTableBackendError {}

impl From<DynamicTableBackendError> for crate::error::StreamlingError {
    fn from(err: DynamicTableBackendError) -> Self {
        let retriable = matches!(err, DynamicTableBackendError::Connection(_));
        crate::error::StreamlingError::from_parts(anyhow::Error::new(err), retriable, true)
    }
}

#[async_trait]
pub trait DynamicTableBackend: Debug + Sync + Send {
    async fn append(&self, values: ArrayRef) -> Result<(), DynamicTableBackendError>;
    async fn contains(&self, values: ArrayRef) -> Result<ArrayRef, DynamicTableBackendError>;
}

/// Resolves the cache freshness-check debounce window for a dynamic table.
///
/// Precedence: the topology (per-table) value wins when present; otherwise the
/// global `dynamic_table_backend.postgres.cache_refresh_debounce_ms`; when
/// neither is set, `DEFAULT_CACHE_REFRESH_DEBOUNCE_MS` applies. An explicit 0
/// either way disables the window. The bool reports whether the default was
/// applied (drives debug-vs-warn logging in `create`).
fn resolve_cache_refresh_debounce_ms(
    override_ms: Option<u64>,
    global_ms: Option<u64>,
) -> (u64, bool) {
    match (override_ms, global_ms) {
        (Some(v), _) => (v, false),
        (None, Some(v)) => (v, false),
        (None, None) => (
            streamling_config::app_config::DEFAULT_CACHE_REFRESH_DEBOUNCE_MS,
            true,
        ),
    }
}

pub struct DynamicTableBackendFactory {
    config: DynamicTableBackendConfig,
}

impl DynamicTableBackendFactory {
    pub fn new(config: DynamicTableBackendConfig) -> Self {
        Self { config }
    }
}

impl DynamicTableBackendFactory {
    /// Creates a backend instance for a single dynamic table.
    ///
    /// Parameter precedence: `cache_refresh_debounce_ms_override` wins when
    /// `Some`; `None` falls back to the global
    /// `dynamic_table_backend.postgres.cache_refresh_debounce_ms`; when neither
    /// is set, `DEFAULT_CACHE_REFRESH_DEBOUNCE_MS` (1000ms) applies. An explicit
    /// 0 either way disables the window (re-check freshness on every batch).
    /// Likewise `cache_enabled_override` wins when `Some`; `None` falls back to
    /// the global `cache_enabled`. Note that caching additionally requires a
    /// `time_column`; without one the cache is disabled regardless of either
    /// setting. `max_connections_override` likewise wins over the global
    /// `max_connections` for this table's pool.
    pub async fn create(
        &self,
        backend_type: DynamicTableBackendType,
        backend_entity_name: String,
        schema: Option<String>,
        column: Option<String>,
        time_column: Option<String>,
        cache_refresh_debounce_ms_override: Option<u64>,
        cache_enabled_override: Option<bool>,
        max_connections_override: Option<NonZeroU32>,
    ) -> Result<Arc<dyn DynamicTableBackend>, DynamicTableBackendError> {
        let max_batch_size = self.config.max_batch_size.unwrap_or(1000);
        match backend_type {
            DynamicTableBackendType::InMemory => Ok(Arc::new(InMemoryDynamicTableBackend::new(
                backend_entity_name,
                schema,
                column,
                time_column,
                max_batch_size,
                // InMemory has no freshness-check cache; the debounce window does not apply.
            ))),
            DynamicTableBackendType::Postgres => {
                let mut postgres_config = self.config.postgres.clone().ok_or_else(|| {
                    DynamicTableBackendError::Initialization(
                        "Postgres backend config is required".to_string(),
                    )
                })?;
                if let Some(max_connections) = max_connections_override {
                    postgres_config.max_connections = Some(max_connections.get());
                }

                let (cache_refresh_debounce_ms, debounce_is_default) =
                    resolve_cache_refresh_debounce_ms(
                        cache_refresh_debounce_ms_override,
                        postgres_config.cache_refresh_debounce_ms,
                    );
                // The default window is a sane background choice, not an
                // operator decision, so it logs at debug; an explicitly chosen
                // non-zero window is an operator decision and stays a warn.
                if debounce_is_default {
                    tracing::debug!(
                        table = %backend_entity_name,
                        cache_refresh_debounce_ms,
                        "Using default dynamic table cache freshness-check debounce: rows written by OTHER writers may be missed for up to this long; this pipeline's own writes stay visible"
                    );
                } else if cache_refresh_debounce_ms > 0 {
                    tracing::warn!(
                        table = %backend_entity_name,
                        cache_refresh_debounce_ms,
                        "Cache freshness-check debounce is active: rows written by OTHER writers may be missed for up to this long; this pipeline's own writes stay visible"
                    );
                }

                // TODO: store the factory somewhere to avoid recreating it each time
                // Note: new() doesn't connect - connection happens lazily on first use
                let factory = PostgresDynamicTableBackendFactory::new(postgres_config)?;

                let backend = factory
                    .create_backend(
                        backend_entity_name,
                        schema,
                        column,
                        time_column,
                        max_batch_size,
                        cache_refresh_debounce_ms,
                        cache_enabled_override,
                    )
                    .await?;
                Ok(Arc::new(backend))
            }
        }
    }
}

/// A thread-safe registry for dynamic table backends that can be updated at runtime
#[derive(Debug, Clone)]
pub struct DynamicTableRegistry {
    backends: Arc<RwLock<HashMap<String, Arc<dyn DynamicTableBackend>>>>,
}

impl DynamicTableRegistry {
    /// Create a new empty registry
    pub fn new() -> Self {
        Self {
            backends: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Register a new backend with the given table name
    pub fn register(
        &self,
        name: String,
        backend: Arc<dyn DynamicTableBackend>,
    ) -> StreamlingResult<()> {
        let mut backends = self
            .backends
            .write()
            .map_err(|_| streamling_err!("Failed to acquire write lock on backends registry"))?;

        if backends.contains_key(&name) {
            return Err(streamling_err!("Backend '{}' is already registered", name));
        }

        backends.insert(name, backend);
        Ok(())
    }

    /// Get a backend by name
    pub fn get(&self, name: &str) -> StreamlingResult<Option<Arc<dyn DynamicTableBackend>>> {
        let backends = self
            .backends
            .read()
            .map_err(|_| streamling_err!("Failed to acquire read lock on backends registry"))?;
        Ok(backends.get(name).cloned())
    }
}

impl Default for DynamicTableRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
pub struct DynamicTableSideOutput {
    backend: Arc<dyn DynamicTableBackend>,
    query: BatchQuery,
}

impl DynamicTableSideOutput {
    /// `sql_plan` is the dynamic table's SQL: projections and filters over one
    /// node, with a single string column.
    pub fn try_new(
        backend: Arc<dyn DynamicTableBackend>,
        sql_plan: LogicalPlan,
        session_state: &SessionState,
    ) -> Result<Self> {
        let columns = sql_plan.schema().fields().len();
        if columns != 1 {
            return Err(streamling_user_err!(
                "only one projection expression is supported for dynamic table side output (got {columns})"
            )
            .into());
        }
        Ok(Self {
            backend,
            query: BatchQuery::analyzed(session_state, sql_plan)?,
        })
    }
}

// TODO: override `placement` with `SideOutputPlacement::AfterSourceFilter`, so
// a dynamic table over a filtered source stores only the rows the filter keeps,
// like a table does. Nothing blocks it, but it changes what existing pipelines
// store, so it waits for a breaking release.
#[async_trait]
impl SourceSideOutput for DynamicTableSideOutput {
    /// Appends the string column that the SQL gives for `batch` to the backend.
    async fn process(&self, batch: &RecordBatch) -> Result<HashMap<String, String>> {
        let value = Arc::clone(self.query.evaluate(batch)?.column(0));

        match value.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {}
            other => {
                return Err(streamling_user_err!(
                    "dynamic table side output expects a string column, got {:?}",
                    other
                )
                .into());
            }
        }
        self.backend.append(value).await.map_err(|e| {
            DataFusionError::from(streamling_err!("dynamic table append failed: {e}"))
        })?;
        Ok(HashMap::new())
    }
}

/// Validates that any dynamic table UDFs used in the given SQL transform plan
/// are properly defined in the pipeline topology and reference the same source as the SQL transform.
pub async fn validate_dynamic_table_usage(
    sql_transform_source: String,
    sql_transform_plan: &LogicalPlan,
    pipeline_topology: &PipelineTopology,
    session_manager: &SessionManager,
) -> Result<()> {
    let dynamic_table_names = find_dynamic_table_udfs(sql_transform_plan)?;
    if dynamic_table_names.is_empty() {
        return Ok(());
    }

    // For each dynamic table UDF used, validate its configuration
    for table_name in dynamic_table_names {
        let dynamic_table_transform = pipeline_topology.transforms.get(&table_name);

        if dynamic_table_transform.is_none() {
            return Err(streamling_user_err!(
                "dynamic table '{}' is used in SQL transform but not defined in pipeline topology",
                table_name
            )
            .into());
        }

        // Check if the dynamic table has SQL defined
        if let Some(Transform::dynamic_table(DynamicTableTransform { sql: Some(sql), .. })) =
            dynamic_table_transform
        {
            let (_, dynamic_table_source) = session_manager
                .create_supported_logical_plan(sql.clone())
                .await
                .map_err(|e| {
                    DataFusionError::from(streamling_user_err!(
                        "failed to parse SQL for dynamic table '{}': {}",
                        table_name,
                        e
                    ))
                })?;

            if dynamic_table_source != sql_transform_source {
                return Err(streamling_user_err!(
                    "dynamic table '{}' uses source '{}' but SQL transform uses source '{}'; \
                     dynamic tables can only be used with SQL transforms that reference the same source",
                    table_name, dynamic_table_source, sql_transform_source
                ).into());
            }
        }
        // If no SQL is defined, we don't need to validate the source match
    }

    Ok(())
}

/// Recursively traverses the logical plan to find all dynamic table UDF calls
/// Returns a vector of table names used in dynamic_table_check UDF calls
pub fn find_dynamic_table_udfs(plan: &LogicalPlan) -> Result<Vec<String>> {
    let mut table_names = Vec::new();
    find_dynamic_table_udfs_recursive(plan, &mut table_names, &mut HashSet::new())?;
    Ok(table_names)
}

/// Recursive helper function to traverse the logical plan and collect dynamic table names.
/// Visits each of the `nodes` of the pipeline once.
fn find_dynamic_table_udfs_recursive<'a>(
    plan: &'a LogicalPlan,
    table_names: &mut Vec<String>,
    nodes: &mut HashSet<&'a str>,
) -> Result<()> {
    if wrapping_node(plan).is_some_and(|node| !nodes.insert(&node.reference_name)) {
        return Ok(());
    }

    // Check expressions in the current plan node
    for expr in plan.expressions() {
        find_dynamic_table_udfs_in_expr(&expr, table_names)?;
    }

    // Recursively check child plans
    for child in inputs_through_nodes(plan) {
        find_dynamic_table_udfs_recursive(child, table_names, nodes)?;
    }

    Ok(())
}

/// Recursively searches for dynamic_table_check UDF calls in expressions
fn find_dynamic_table_udfs_in_expr(expr: &Expr, table_names: &mut Vec<String>) -> Result<()> {
    match expr {
        Expr::ScalarFunction(scalar_func) => {
            // Check if this is a dynamic_table_check UDF
            if scalar_func.func.name() == "dynamic_table_check" && !scalar_func.args.is_empty() {
                // Extract the table name from the first argument
                if let Expr::Literal(ScalarValue::Utf8(Some(table_name)), ..) = &scalar_func.args[0]
                {
                    table_names.push(table_name.clone());
                }
            }

            // Recursively check arguments
            for arg in &scalar_func.args {
                find_dynamic_table_udfs_in_expr(arg, table_names)?;
            }
        }
        // Handle other expression types that can contain nested expressions
        Expr::BinaryExpr(binary) => {
            find_dynamic_table_udfs_in_expr(&binary.left, table_names)?;
            find_dynamic_table_udfs_in_expr(&binary.right, table_names)?;
        }
        Expr::Case(case) => {
            if let Some(expr) = &case.expr {
                find_dynamic_table_udfs_in_expr(expr, table_names)?;
            }
            for when_then in &case.when_then_expr {
                find_dynamic_table_udfs_in_expr(&when_then.0, table_names)?;
                find_dynamic_table_udfs_in_expr(&when_then.1, table_names)?;
            }
            if let Some(else_expr) = &case.else_expr {
                find_dynamic_table_udfs_in_expr(else_expr, table_names)?;
            }
        }
        Expr::Cast(cast) => {
            find_dynamic_table_udfs_in_expr(&cast.expr, table_names)?;
        }
        Expr::Not(not_expr) => {
            find_dynamic_table_udfs_in_expr(not_expr, table_names)?;
        }
        Expr::IsNull(is_null_expr) => {
            find_dynamic_table_udfs_in_expr(is_null_expr, table_names)?;
        }
        Expr::IsNotNull(is_not_null_expr) => {
            find_dynamic_table_udfs_in_expr(is_not_null_expr, table_names)?;
        }
        Expr::Negative(neg_expr) => {
            find_dynamic_table_udfs_in_expr(neg_expr, table_names)?;
        }
        Expr::InList(in_list) => {
            find_dynamic_table_udfs_in_expr(&in_list.expr, table_names)?;
            for list_expr in &in_list.list {
                find_dynamic_table_udfs_in_expr(list_expr, table_names)?;
            }
        }
        Expr::Between(between) => {
            find_dynamic_table_udfs_in_expr(&between.expr, table_names)?;
            find_dynamic_table_udfs_in_expr(&between.low, table_names)?;
            find_dynamic_table_udfs_in_expr(&between.high, table_names)?;
        }
        // For other expression types that don't contain nested expressions, do nothing
        _ => {}
    }
    Ok(())
}

/// Extract string values from an ArrayRef, supporting both StringArray and StringViewArray
pub fn extract_string_values(
    values: ArrayRef,
) -> std::result::Result<Vec<String>, DynamicTableBackendError> {
    // Try StringArray first
    if let Some(string_array) = values.as_any().downcast_ref::<StringArray>() {
        let values: Vec<String> = (0..string_array.len())
            .filter_map(|i| {
                if !string_array.is_null(i) {
                    Some(string_array.value(i).to_string())
                } else {
                    None
                }
            })
            .collect();
        return Ok(values);
    }

    // Try StringViewArray
    if let Some(string_view_array) = values.as_any().downcast_ref::<StringViewArray>() {
        let values: Vec<String> = (0..string_view_array.len())
            .filter_map(|i| {
                if !string_view_array.is_null(i) {
                    Some(string_view_array.value(i).to_string())
                } else {
                    None
                }
            })
            .collect();
        return Ok(values);
    }

    Err(DynamicTableBackendError::StringArrayExpected)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debounce_resolution_prefers_topology_then_global_then_default_1000() {
        use streamling_config::app_config::DEFAULT_CACHE_REFRESH_DEBOUNCE_MS;

        // Topology value wins over the global default.
        assert_eq!(
            resolve_cache_refresh_debounce_ms(Some(7), Some(9999)),
            (7, false)
        );

        // No topology value: falls back to the global default.
        assert_eq!(
            resolve_cache_refresh_debounce_ms(None, Some(9999)),
            (9999, false)
        );

        // Neither set: DEFAULT_CACHE_REFRESH_DEBOUNCE_MS (1000ms) applies.
        assert_eq!(
            resolve_cache_refresh_debounce_ms(None, None),
            (DEFAULT_CACHE_REFRESH_DEBOUNCE_MS, true)
        );

        // Explicit zero still wins: 0 disables the debounce window entirely.
        assert_eq!(
            resolve_cache_refresh_debounce_ms(Some(0), Some(9999)),
            (0, false)
        );
    }
    use crate::side_output::SourceSideOutput;
    use datafusion::arrow::array::{AsArray, Decimal128Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::empty::EmptyTable;
    use datafusion::datasource::provider_as_source;
    use datafusion::logical_expr::expr::ScalarFunction;
    use datafusion::logical_expr::{LogicalPlanBuilder, ScalarUDF, col, lit};
    use std::collections::HashMap;

    fn create_test_session_manager() -> SessionManager {
        SessionManager::new(1000, 10, DynamicTableRegistry::new(), 1)
            .expect("test session manager initialisation failed")
    }

    fn create_test_topology() -> PipelineTopology {
        let mut sources = HashMap::new();
        sources.insert(
            "test_source".to_string(),
            crate::topology::Source::kafka(crate::topology::KafkaSource {
                topic: "test_topic".to_string(),
                parallelism: None,
                starting_offsets: None,
                include_metadata: None,
                filter: None,
                primary_key: None,
                telemetry: None,
                batch_size: None,
                batch_flush_interval: None,
                data_format: None,
                schema: None,
                validate_writer_schema_ordering: None,
                schema_id_overrides: None,
                skip_schema_resolution: None,
                skip_schema_resolution_for_reader_schema_ids: None,
            }),
        );

        let mut transforms = HashMap::new();
        transforms.insert(
            "test_dynamic_table".to_string(),
            Transform::dynamic_table(crate::topology::DynamicTableTransform {
                backend_type: streamling_config::DynamicTableBackendType::InMemory,
                backend_entity_name: "test_table".to_string(),
                sql: Some("SELECT * FROM test_source".to_string()),
                schema: None,
                column: None,
                time_column: None,
                cache: None,
                cache_refresh_debounce_ms: None,
                max_connections: None,
                telemetry: None,
            }),
        );

        transforms.insert(
            "test_dynamic_table_no_sql".to_string(),
            Transform::dynamic_table(crate::topology::DynamicTableTransform {
                backend_type: streamling_config::DynamicTableBackendType::InMemory,
                backend_entity_name: "test_table_no_sql".to_string(),
                sql: None,
                schema: None,
                column: None,
                time_column: None,
                cache: None,
                cache_refresh_debounce_ms: None,
                max_connections: None,
                telemetry: None,
            }),
        );

        transforms.insert(
            "different_source_table".to_string(),
            Transform::dynamic_table(crate::topology::DynamicTableTransform {
                backend_type: streamling_config::DynamicTableBackendType::InMemory,
                backend_entity_name: "different_table".to_string(),
                sql: Some("SELECT * FROM different_source".to_string()),
                schema: None,
                column: None,
                time_column: None,
                cache: None,
                cache_refresh_debounce_ms: None,
                max_connections: None,
                telemetry: None,
            }),
        );

        PipelineTopology {
            sources,
            transforms,
            sinks: HashMap::new(),
        }
    }

    fn create_test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]))
    }

    fn create_dt_func() -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(
            crate::functions::dynamic_table::DynamicTableCheckFunc::new(DynamicTableRegistry::new()),
        ))
    }

    fn create_plan_with_dynamic_table_udf(table_name: &str) -> Result<LogicalPlan> {
        let schema = create_test_schema();
        let empty_table = Arc::new(EmptyTable::new(schema));

        // Create a plan with a dynamic_table_check UDF call
        LogicalPlanBuilder::scan("test_table", provider_as_source(empty_table), None)?
            .filter(col("id").eq(Expr::ScalarFunction(ScalarFunction {
                func: create_dt_func(),
                args: vec![lit(table_name), col("name")],
            })))?
            .build()
    }

    fn create_plan_without_dynamic_table_udf() -> Result<LogicalPlan> {
        let schema = create_test_schema();
        let empty_table = Arc::new(EmptyTable::new(schema));

        LogicalPlanBuilder::scan("test_table", provider_as_source(empty_table), None)?
            .filter(col("id").eq(lit(1)))?
            .build()
    }

    #[tokio::test]
    async fn test_validate_dynamic_table_usage_no_udfs() {
        let session_manager = create_test_session_manager();
        let topology = create_test_topology();
        let plan = create_plan_without_dynamic_table_udf().unwrap();

        let result = validate_dynamic_table_usage(
            "test_source".to_string(),
            &plan,
            &topology,
            &session_manager,
        )
        .await;

        assert!(
            result.is_ok(),
            "Should succeed when no dynamic table UDFs are used"
        );
    }

    #[tokio::test]
    async fn test_validate_dynamic_table_usage_valid_table() {
        let session_manager = create_test_session_manager();
        let topology = create_test_topology();

        // Register the test_source table in the session manager
        let schema = create_test_schema();
        let empty_table = Arc::new(EmptyTable::new(schema));
        session_manager
            .register_table("test_source", empty_table)
            .unwrap();

        let plan = create_plan_with_dynamic_table_udf("test_dynamic_table").unwrap();

        let result = validate_dynamic_table_usage(
            "test_source".to_string(),
            &plan,
            &topology,
            &session_manager,
        )
        .await;

        assert!(
            result.is_ok(),
            "Should succeed when dynamic table uses same source"
        );
    }

    #[tokio::test]
    async fn test_validate_dynamic_table_usage_undefined_table() {
        let session_manager = create_test_session_manager();
        let topology = create_test_topology();
        let plan = create_plan_with_dynamic_table_udf("undefined_table").unwrap();

        let result = validate_dynamic_table_usage(
            "test_source".to_string(),
            &plan,
            &topology,
            &session_manager,
        )
        .await;

        assert!(
            result.is_err(),
            "Should fail when dynamic table is not defined in topology"
        );
        let error_msg = result.unwrap_err().to_string();
        assert!(
            error_msg.contains("undefined_table"),
            "Error should mention the undefined table"
        );
        assert!(
            error_msg.contains("not defined in pipeline topology"),
            "Error should mention topology"
        );
    }

    #[tokio::test]
    async fn test_validate_dynamic_table_usage_different_source() {
        let session_manager = create_test_session_manager();
        let topology = create_test_topology();

        // Register both sources
        let schema = create_test_schema();
        let empty_table1 = Arc::new(EmptyTable::new(schema.clone()));
        let empty_table2 = Arc::new(EmptyTable::new(schema));
        session_manager
            .register_table("test_source", empty_table1)
            .unwrap();
        session_manager
            .register_table("different_source", empty_table2)
            .unwrap();

        let plan = create_plan_with_dynamic_table_udf("different_source_table").unwrap();

        let result = validate_dynamic_table_usage(
            "test_source".to_string(),
            &plan,
            &topology,
            &session_manager,
        )
        .await;

        assert!(
            result.is_err(),
            "Should fail when dynamic table uses different source"
        );
        let error_msg = result.unwrap_err().to_string();
        assert!(
            error_msg.contains("different_source"),
            "Error should mention the different source"
        );
        assert!(
            error_msg.contains("test_source"),
            "Error should mention the expected source"
        );
    }

    #[tokio::test]
    async fn test_validate_dynamic_table_usage_no_sql_defined() {
        let session_manager = create_test_session_manager();
        let topology = create_test_topology();
        let plan = create_plan_with_dynamic_table_udf("test_dynamic_table_no_sql").unwrap();

        let result = validate_dynamic_table_usage(
            "test_source".to_string(),
            &plan,
            &topology,
            &session_manager,
        )
        .await;

        assert!(
            result.is_ok(),
            "Should succeed when dynamic table has no SQL defined"
        );
    }

    #[test]
    fn test_find_dynamic_table_udfs_no_udfs() {
        let plan = create_plan_without_dynamic_table_udf().unwrap();
        let result = find_dynamic_table_udfs(&plan).unwrap();
        assert!(result.is_empty(), "Should find no dynamic table UDFs");
    }

    #[test]
    fn test_find_dynamic_table_udfs_with_udfs() {
        let plan = create_plan_with_dynamic_table_udf("test_table").unwrap();
        let result = find_dynamic_table_udfs(&plan).unwrap();
        assert_eq!(result.len(), 1, "Should find one dynamic table UDF");
        assert_eq!(result[0], "test_table", "Should extract correct table name");
    }

    #[test]
    fn test_find_dynamic_table_udfs_in_expr_scalar_function() {
        let mut table_names = Vec::new();

        // Create a scalar function expression with dynamic_table_check
        let expr = Expr::ScalarFunction(ScalarFunction {
            func: create_dt_func(),
            args: vec![lit("test_table"), col("value")],
        });

        let result = find_dynamic_table_udfs_in_expr(&expr, &mut table_names);
        assert!(
            result.is_ok(),
            "Should successfully process scalar function"
        );
        assert_eq!(table_names.len(), 1, "Should find one table name");
        assert_eq!(
            table_names[0], "test_table",
            "Should extract correct table name"
        );
    }

    #[test]
    fn test_find_dynamic_table_udfs_in_expr_binary_expr() {
        let mut table_names = Vec::new();

        // Create a binary expression that contains a dynamic_table_check UDF
        let left_expr = Expr::ScalarFunction(ScalarFunction {
            func: create_dt_func(),
            args: vec![lit("left_table"), col("value")],
        });

        let right_expr = col("id");
        let binary_expr = left_expr.eq(right_expr);

        let result = find_dynamic_table_udfs_in_expr(&binary_expr, &mut table_names);
        assert!(
            result.is_ok(),
            "Should successfully process binary expression"
        );
        assert_eq!(
            table_names.len(),
            1,
            "Should find one table name in binary expression"
        );
        assert_eq!(
            table_names[0], "left_table",
            "Should extract table name from left side"
        );
    }

    #[test]
    fn test_find_dynamic_table_udfs_in_expr_nested_expressions() {
        let mut table_names = Vec::new();

        // Create nested expressions with multiple dynamic_table_check UDFs
        let udf1 = Expr::ScalarFunction(ScalarFunction {
            func: create_dt_func(),
            args: vec![lit("table1"), col("value1")],
        });

        let udf2 = Expr::ScalarFunction(ScalarFunction {
            func: create_dt_func(),
            args: vec![lit("table2"), col("value2")],
        });

        let combined_expr = udf1.and(udf2);

        let result = find_dynamic_table_udfs_in_expr(&combined_expr, &mut table_names);
        assert!(
            result.is_ok(),
            "Should successfully process nested expressions"
        );
        assert_eq!(
            table_names.len(),
            2,
            "Should find two table names in nested expressions"
        );
        assert!(
            table_names.contains(&"table1".to_string()),
            "Should find table1"
        );
        assert!(
            table_names.contains(&"table2".to_string()),
            "Should find table2"
        );
    }

    /// Which `names` a dynamic table defined by `sql` over `src` has once it
    /// processed a batch of them with their `amount`s, in hundredths.
    async fn stored(sql: &str, names: &[&str], amounts: &[i128]) -> Vec<bool> {
        let session_manager = create_test_session_manager();
        let names = StringArray::from(names.to_vec());
        let amounts = Decimal128Array::from(amounts.to_vec())
            .with_precision_and_scale(38, 2)
            .unwrap();
        let batch = RecordBatch::try_from_iter([
            ("name", Arc::new(names.clone()) as ArrayRef),
            ("amount", Arc::new(amounts)),
        ])
        .unwrap();
        session_manager
            .register_table("src", Arc::new(EmptyTable::new(batch.schema())))
            .unwrap();
        let backend = Arc::new(InMemoryDynamicTableBackend::new(
            "test_table".to_string(),
            None,
            None,
            None,
            1000, // max_batch_size
        ));
        let plan = session_manager.create_logical_plan(sql.into()).await;
        let state = session_manager.session_state();
        DynamicTableSideOutput::try_new(backend.clone(), plan.unwrap(), &state)
            .unwrap()
            .process(&batch)
            .await
            .unwrap();
        let contains = backend.contains(Arc::new(names)).await.unwrap();
        let contains = contains.as_boolean().iter();
        contains.map(|contains| contains == Some(true)).collect()
    }

    #[tokio::test]
    async fn a_side_output_stores_the_rows_its_filters_keep() {
        for (sql, expected) in [
            ("SELECT name FROM src", [true, true, true]),
            (
                "SELECT CAST(name AS VARCHAR) FROM src WHERE amount > 1",
                [false, true, true],
            ),
            (
                "SELECT name FROM (SELECT name, amount * 2 AS x FROM src WHERE amount > 1) WHERE x < 5",
                [false, true, false],
            ),
            // Planning rewrites `arrow_cast` to a cast; it fails if invoked.
            (
                "SELECT arrow_cast(name, 'Utf8') FROM src WHERE arrow_cast(amount, 'Int32') > 1",
                [false, true, true],
            ),
        ] {
            let stored = stored(sql, &["a", "b", "c"], &[100, 200, 300]).await;
            assert_eq!(stored, expected, "{sql}");
        }
    }

    /// DataFusion 54's simplifier would unwrap the cast into `amount = 4.00`,
    /// which drops 3.99.
    #[tokio::test]
    async fn a_lossy_cast_comparison_keeps_what_the_cast_matches() {
        let sql = "SELECT name FROM src WHERE CAST(amount AS DECIMAL(10, 0)) = 4";
        let stored = stored(sql, &["3.99", "4.00", "4.60"], &[399, 400, 460]).await;
        assert_eq!(stored, [true, true, false]);
    }
}
