use arrow_schema::SchemaRef;
use datafusion::arrow::datatypes::ArrowNativeType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::datasource::TableProvider;
use datafusion::datasource::{ViewTable, provider_as_source};
use datafusion::logical_expr::{Extension, LogicalPlan, LogicalPlanBuilder, dml::InsertOp};
use datafusion::physical_plan::{ExecutionPlan, displayable, execute_stream};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use streamling_config::{AppConfig, TableBackendType, TableConfig};
use streamling_connectors::table_providers::blackhole::BlackholeTableProvider;
use streamling_connectors::table_providers::clickhouse::ClickHouseTableProvider;
use streamling_connectors::table_providers::file::{FileSourceReadMode, FileSourceTableProvider};
use streamling_connectors::table_providers::http::HttpTableProvider;
use streamling_connectors::table_providers::hybrid::HybridTableProvider;
use streamling_connectors::table_providers::kafka::{KafkaFormat, KafkaSourceTableProvider};
use streamling_connectors::table_providers::memory::MemoryTableProvider;
use streamling_connectors::table_providers::postgres::PostgresSinkTableProvider;
use streamling_connectors::table_providers::postgres::query_builder::{
    apply_conditional_upsert_column, validate_update_where,
};
use streamling_connectors::table_providers::print::PrintTableProvider;
use streamling_core::checkpoints::checkpoint_management::{
    CheckpointControl, CheckpointCoordinator,
};
use streamling_core::data::COLUMN_NAME_OP;
use streamling_core::error::{Result, ResultExt};
use streamling_core::functions::lookup::LOOKUP_NAMES;
use streamling_core::node_context::{NodeContext, TopologyNodeType, init_node_registry};
use streamling_core::operators::broadcast::{MultiSinkEntry, MultiSinkLogicalNode};
use streamling_core::operators::checkpointable::CheckpointableNode;
use streamling_core::operators::external_handlers::{
    ExternalHandlerConfig, ExternalHandlerNode, egress_guard_from_config,
};
use streamling_core::operators::wasm_runner::WasmRunnerNode;
use streamling_core::session::{SessionManager, SubqueryHandling};
use streamling_core::table::aggregate as table_aggregate;
use streamling_core::table::checkpoints::TableCheckpoints;
use streamling_core::table::plugin::create_plugin_tables;
use streamling_core::table::side_output::TableSideOutput;
use streamling_core::table::source::TableSource;
use streamling_core::table::{JournalTrim, OnSchemaChange, TableStore, WindowConfig};
use streamling_core::topology::PipelineTopology;
use streamling_core::utils::pg::PgTypeOptions;
use streamling_core::{streamling_bail, streamling_err, streamling_user_bail, streamling_user_err};
use streamling_plugin::api::table::TableBackendContext;
use streamling_plugin::table_store::{DEFAULT_MAX_DEAD_RATIO, InMemoryBackend};
use tokio::time::timeout;
use tracing::{debug, error, info, warn};
// Re-export for convenience
pub use streamling_config as app_config;
use streamling_connectors::kafka::KafkaSinkTableProvider;
pub use streamling_core::topology;

// Re-export modules that tests need access to
pub use streamling_connectors::table_providers;
use streamling_core::dynamic_table::{DynamicTableBackendFactory, validate_dynamic_table_usage};
use streamling_core::dynamic_table::{DynamicTableRegistry, DynamicTableSideOutput};
pub use streamling_core::operators;
use streamling_core::operators::pg_aggregation::PostgresAggregator;
use streamling_core::operators::rebatch::{RebatchConfig, RebatchNode};
use streamling_core::operators::repartition::{Placement, RepartitionNode};
use streamling_core::operators::table_output::TableOutputNode;
use streamling_core::operators::wrapping::{
    WrappingNode, WrappingSourceTableProvider, wrapping_node,
};

use streamling_core::telemetry::PipelineMetricMetadata;
use streamling_core::telemetry::provider::{
    get_reference_name_from_metric_key, metric_key, metric_key_hybrid_src_bounded,
    metric_key_hybrid_src_unbounded, metric_tags,
};

pub mod error_format;
pub mod plugin_manager;
mod table_definition;
mod topology_sort;
pub mod validate;
use streamling_core::plugin::operator::PluginNode;
use streamling_core::plugin::partitioned::{PartitionedPlugin, PluginInstances, PluginKind};
use streamling_core::plugin::side_output::{
    register_plugin_side_outputs, shutdown_plugin_side_outputs,
};
use streamling_core::plugin::table_provider::{
    PluginSinkProvider, PluginSourceProvider, SourceTables,
};
use streamling_core::plugin::{
    DEFAULT_PLUGIN_METRICS_CHANNEL_CAPACITY, ExecutionFuture, InitializedPlugin,
    create_sink_plugin, create_source_plugin, create_transform_plugin, terminate_all_plugins,
};
use streamling_core::side_output::SupportsSideOutputs;
use streamling_core::sql_parse::{extract_table_references_from_sql, referenced_tables};
use streamling_core::telemetry::recorder::{get_metrics_recorder, initialize_metrics_recorder};
use streamling_core::telemetry::startup::{self, ProcessStartup};
use streamling_state::{
    StateBackendFactories, StateKey, StateOperatorBackend, StateOperatorBackendFactory,
};
use table_definition::{sources_of_aggregates, sources_of_tables, table_definition};

/// The one setting of `table.backends.in_memory`.
fn in_memory_max_dead_ratio(config: &TableConfig) -> Result<f64> {
    let mut ratio = DEFAULT_MAX_DEAD_RATIO;
    for (name, value) in config.backends.get("in_memory").into_iter().flatten() {
        if name != "max_dead_ratio" {
            streamling_user_bail!("table.backends.in_memory has no setting '{name}'");
        }
        ratio = value.parse().map_err(|_| {
            streamling_user_err!(
                "table.backends.in_memory.max_dead_ratio must be a number, got '{value}'"
            )
        })?;
    }
    Ok(ratio)
}

/// The table backend plugin the pipeline's tables use, if any. In-memory tables
/// can stand beside it.
fn plugin_table_backend(topology: &PipelineTopology) -> Result<Option<&str>> {
    let ids: BTreeSet<&str> = topology
        .transforms
        .values()
        .filter_map(|transform| match transform {
            topology::Transform::table(table) => match &table.backend_type {
                TableBackendType::Plugin(id) => Some(id.as_str()),
                TableBackendType::InMemory => None,
            },
            _ => None,
        })
        .collect();
    if ids.len() > 1 {
        streamling_user_bail!(
            "tables use the backends [{}]; besides in_memory, a pipeline can use one",
            Vec::from_iter(ids).join(", ")
        );
    }
    Ok(ids.into_iter().next())
}

/// After a crash, the sources replay the input since the last checkpoint onto
/// the rows of a durable table backend. Refuses what can't be replayed: a
/// transform with state of its own, and a sink that would repeat its output.
fn check_replayable(topology: &PipelineTopology) -> Result<()> {
    for (name, transform) in &topology.transforms {
        match transform {
            topology::Transform::table(table)
                if table.backend_type != TableBackendType::InMemory
                    && table.on_schema_change == OnSchemaChange::Reset =>
            {
                streamling_user_bail!(
                    "table '{}': on_schema_change: reset would lose the rows before the last checkpoint on a durable backend; use a new application ID to replay the input",
                    name
                )
            }
            // Whether a plugin keeps state is known once it runs.
            topology::Transform::table(_)
            | topology::Transform::table_agg(_)
            | topology::Transform::sql(_)
            | topology::Transform::plugin(_) => {}
            _ => streamling_user_bail!(
                "transform '{}' can't be restored with tables on a durable backend; use table, table_agg and sql transforms, or a plugin that keeps no state",
                name
            ),
        }
    }
    for (name, sink) in &topology.sinks {
        match sink {
            topology::Sink::blackhole(_) => {}
            // Keeps every write, which is what the restart tests compare.
            #[cfg(test)]
            topology::Sink::memory(_) => {}
            topology::Sink::postgres(postgres) if postgres.on_conflict == "update" => {}
            _ => streamling_user_bail!(
                "sink '{}' can't be replayed with tables on a durable backend; use a postgres sink with on_conflict: update, or blackhole",
                name
            ),
        }
    }
    Ok(())
}

/// Drive a root physical plan to completion, dropping each emitted batch
/// immediately rather than accumulating the entire stream into a `Vec` like
/// `datafusion::physical_plan::collect`.
async fn drain_physical_plan(
    plan: Arc<dyn ExecutionPlan>,
    task_ctx: Arc<datafusion::execution::TaskContext>,
) -> datafusion::common::Result<()> {
    use futures::StreamExt as _;
    let mut stream = execute_stream(plan, task_ctx)?;
    while let Some(batch) = stream.next().await {
        batch?;
    }
    Ok(())
}

/// Represents the source of a primary key definition
#[derive(Debug, Clone, PartialEq)]
pub enum PrimaryKeySource {
    /// Primary key was explicitly defined in the topology configuration
    TopologyDefined,
    /// Primary key was inferred from schema metadata (e.g., Avro doc, ClickHouse sorting_key)
    SchemaInferred,
    /// Primary key was propagated from an upstream node
    Propagated,
}

/// Metadata about primary keys for a pipeline node
#[derive(Debug, Clone)]
pub struct PrimaryKeyMetadata {
    /// Ordered list of column names that form the primary key
    pub columns: Vec<String>,
    /// Where this primary key definition came from
    pub source: PrimaryKeySource,
    /// The reference name of the node that defined/modified this primary key
    pub reference_name: String,
}

impl PrimaryKeyMetadata {
    pub fn new(columns: Vec<String>, source: PrimaryKeySource, reference_name: String) -> Self {
        Self {
            columns,
            source,
            reference_name,
        }
    }

    pub fn from_str(csv: &str, source: PrimaryKeySource, reference_name: String) -> Self {
        let columns: Vec<String> = csv
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        Self::new(columns, source, reference_name)
    }

    pub fn to_str(&self) -> String {
        self.columns.join(",")
    }

    pub fn validate_against_schema(&self, schema: &SchemaRef) -> Result<()> {
        let schema_fields: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();

        let missing_columns: Vec<&String> = self
            .columns
            .iter()
            .filter(|col| !schema_fields.contains(col))
            .collect();

        if !missing_columns.is_empty() {
            streamling_user_bail!(
                "Primary key validation failed for node '{}': columns {:?} not found in schema. Available columns: {:?}",
                self.reference_name,
                missing_columns,
                schema_fields
            );
        }

        Ok(())
    }
}

/// Registry for tracking primary key metadata across the pipeline
#[derive(Debug, Clone)]
pub struct PrimaryKeyRegistry {
    registry: Arc<RwLock<HashMap<String, PrimaryKeyMetadata>>>,
    enforce_primary_keys: bool,
}

impl PrimaryKeyRegistry {
    pub fn new(enforce_primary_keys: bool) -> Self {
        Self {
            registry: Arc::new(RwLock::new(HashMap::new())),
            enforce_primary_keys,
        }
    }

    /// Register primary key metadata for a node
    pub fn register(&self, reference_name: String, metadata: PrimaryKeyMetadata) {
        let mut registry = self
            .registry
            .write()
            .expect("Failed to acquire write lock on PrimaryKeyRegistry");
        registry.insert(reference_name, metadata);
    }

    /// Get primary key metadata for a node
    pub fn get(&self, reference_name: &str) -> Option<PrimaryKeyMetadata> {
        let registry = self
            .registry
            .read()
            .expect("Failed to acquire read lock on PrimaryKeyRegistry");
        registry.get(reference_name).cloned()
    }

    /// Propagate primary key from one node to another
    /// Returns the propagated metadata
    pub fn propagate(
        &self,
        from_reference_name: &str,
        to_reference_name: String,
    ) -> Result<Option<PrimaryKeyMetadata>> {
        match self.get(from_reference_name) {
            Some(source_metadata) => {
                let propagated_metadata = PrimaryKeyMetadata::new(
                    source_metadata.columns.clone(),
                    PrimaryKeySource::Propagated,
                    to_reference_name.clone(),
                );

                self.register(to_reference_name, propagated_metadata.clone());
                Ok(Some(propagated_metadata))
            }
            None => {
                if self.enforce_primary_keys {
                    streamling_user_bail!(
                        "Cannot propagate primary key to '{}': source node '{}' \
                        has no primary key registered",
                        to_reference_name,
                        from_reference_name
                    );
                } else {
                    warn!(
                        "Cannot propagate primary key to '{}': source node '{}' \
                        has no primary key registered. Continuing without primary key. \
                        Set 'enforce_primary_keys: true' for strict validation.",
                        to_reference_name, from_reference_name
                    );
                    Ok(None)
                }
            }
        }
    }

    pub fn track_primary_key_for_source(
        &self,
        primary_key: &Option<String>,
        reference_name: String,
        schema: &SchemaRef,
        primary_key_source: PrimaryKeySource,
    ) -> Result<Option<PrimaryKeyMetadata>> {
        if let Some(pk_string) = primary_key {
            let pk_metadata =
                PrimaryKeyMetadata::from_str(pk_string, primary_key_source, reference_name.clone());

            pk_metadata.validate_against_schema(schema)?;

            self.register(reference_name.clone(), pk_metadata.clone());
            Ok(Some(pk_metadata))
        } else if self.enforce_primary_keys {
            streamling_user_bail!(
                "Can't determine primary key for source '{}'! \
                You may need to define it explicitly in the topology configuration.",
                reference_name
            );
        } else {
            warn!(
                "Primary key not defined for source '{}'. \
                This may cause issues with stateful operations. \
                Consider defining it explicitly or set 'enforce_primary_keys: true' for strict validation.",
                reference_name
            );
            Ok(None)
        }
    }

    pub fn track_primary_key_for_transform_or_sink(
        &self,
        primary_key: &Option<String>,
        source_name: String,
        reference_name: String,
        schema: &SchemaRef,
    ) -> Result<Option<PrimaryKeyMetadata>> {
        let pk_metadata_opt = if let Some(pk_string) = primary_key {
            Some(PrimaryKeyMetadata::from_str(
                pk_string,
                PrimaryKeySource::TopologyDefined,
                reference_name.clone(),
            ))
        } else {
            self.propagate(source_name.as_str(), reference_name.clone())?
        };

        if let Some(pk_metadata) = &pk_metadata_opt {
            pk_metadata.validate_against_schema(schema)?;
            self.register(reference_name.clone(), pk_metadata.clone());
        }

        Ok(pk_metadata_opt)
    }

    /// Resolve the primary key for a sink that cannot operate without one and require
    /// the resolved key to be non-empty.
    ///
    /// Kafka is the motivating case (STRM-6281): without a usable key a Kafka sink either
    /// silently drops to round-robin partitioning with no log compaction, or — when an
    /// upstream node supplies an empty key string, as the abstract-dataset preprocessor
    /// does (`primary_key: ""`) for datasets that have no primary key in the CMS —
    /// crashloops at runtime with `primary key column '' not found in batch`. Validating
    /// here, *after* the source's Avro-schema discovery and after primary-key propagation,
    /// turns that runtime crashloop into an up-front failure while still accepting a key
    /// supplied by the sink config, an upstream node, or the source's Avro schema.
    ///
    /// The failure is raised as an **internal (platform) error**, not a user error: every
    /// dataset is expected to declare a primary key (in its schema or the CMS), so a
    /// missing one is a platform/dataset invariant violation rather than a customer
    /// misconfiguration. This makes `--validate` report `success: false` and tags the
    /// log as `error.internal = true` so it routes to the platform team.
    pub fn require_primary_key_for_sink(
        &self,
        sink_kind: &str,
        primary_key: &Option<String>,
        source_name: String,
        reference_name: String,
        schema: &SchemaRef,
    ) -> Result<PrimaryKeyMetadata> {
        let pk_metadata_opt = self.track_primary_key_for_transform_or_sink(
            primary_key,
            source_name,
            reference_name.clone(),
            schema,
        )?;

        match pk_metadata_opt {
            Some(pk) if !pk.columns.is_empty() => Ok(pk),
            _ => streamling_bail!(
                "{} sink '{}' requires a primary key, but none could be resolved. \
                 Every dataset is expected to declare a primary key (in the sink config, \
                 an upstream node, the source's Avro schema, or — for abstract datasets — \
                 the CMS), so this indicates a platform/dataset configuration issue rather \
                 than a user error.",
                sink_kind,
                reference_name
            ),
        }
    }
}

impl Default for PrimaryKeyRegistry {
    fn default() -> Self {
        Self::new(false)
    }
}

/// Normalizes a secret name to the key used in `AppConfig::secret`.
///
/// The config crate lowercases env var names when building the config, so
/// `STREAMLING__SECRET__MY_TOKEN` ends up as `secret["my_token"]`. This function applies the
/// same normalization to user-supplied `secret_name` values so the lookup matches.
fn normalize_secret_name(secret_name: &str) -> String {
    secret_name
        .chars()
        .map(|c| {
            if c.is_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect()
}

/// Resolves a secret by name and merges it into the provided headers.
///
/// The header name and value are read from `secret_headers` and `secret_values` respectively,
/// both of which are populated by the config crate from `STREAMLING__HTTP_SECRET_HEADER__<NAME>`
/// and `STREAMLING__HTTP_SECRET_VALUE__<NAME>` environment variables.
///
/// Returns an error if:
/// - the secret header name or value is not found in the respective maps, or
/// - the caller also provided an explicit header with the same name (ambiguous configuration).
fn merge_secret_into_headers(
    node_name: &str,
    secret_name: &str,
    headers: Option<BTreeMap<String, String>>,
    secret_headers: &HashMap<String, String>,
    secret_values: &HashMap<String, String>,
) -> Result<Option<BTreeMap<String, String>>> {
    let key = normalize_secret_name(secret_name);
    let upper = secret_name
        .to_uppercase()
        .replace(|c: char| !c.is_alphanumeric(), "_");

    let header_name = secret_headers.get(&key).cloned().ok_or_else(|| {
        streamling_user_err!(
            "'{}': secret '{}' not found: set the STREAMLING__HTTP_SECRET_HEADER__{} environment variable",
            node_name,
            secret_name,
            upper
        )
    })?;

    let header_value = secret_values.get(&key).cloned().ok_or_else(|| {
        streamling_user_err!(
            "'{}': secret '{}' not found: set the STREAMLING__HTTP_SECRET_VALUE__{} environment variable",
            node_name,
            secret_name,
            upper
        )
    })?;

    let mut merged = headers.unwrap_or_default();
    if merged.keys().any(|k| k.eq_ignore_ascii_case(&header_name)) {
        return Err(streamling_user_err!(
            "'{}': cannot set both 'secret_name' and an explicit '{}' header — remove one",
            node_name,
            header_name
        ));
    }
    merged.insert(header_name, header_value);
    Ok(Some(merged))
}

/// During dry-run validation, secret-backed headers are not resolved because the validation process
/// may not have access to the env vars that are mounted for the runtime pipeline pod.
fn secret_name_to_resolve(secret_name: Option<&str>, dry_run: bool) -> Option<&str> {
    if dry_run { None } else { secret_name }
}

/// Caps the burst of schema-registry fetches and ClickHouse probes a wide
/// topology fires at startup.
const MAX_CONCURRENT_SOURCE_BUILDS: usize = 8;

/// A source provider built ahead of registration by [`build_source_providers`].
///
/// Owned rather than `Arc`ed, because registration still applies the by-value
/// builders (`with_scope`, `with_checkpoint_control`, `with_shutdown`) and
/// wraps the result itself; only the constructor moves off the sequential
/// path. Boxed to keep the variants a uniform size (`large_enum_variant`).
///
/// Plugin sources are not prepared: their construction is a fast FFI call into
/// process-wide registries, so it stays sequential.
enum PreparedSource {
    Kafka(Box<KafkaSourceTableProvider>),
    Clickhouse(Box<ClickHouseTableProvider>),
    Hybrid(Box<HybridTableProvider>),
    File(Arc<FileSourceTableProvider>),
}

impl PreparedSource {
    fn into_kafka(self) -> Option<KafkaSourceTableProvider> {
        match self {
            PreparedSource::Kafka(provider) => Some(*provider),
            _ => None,
        }
    }

    fn into_clickhouse(self) -> Option<ClickHouseTableProvider> {
        match self {
            PreparedSource::Clickhouse(provider) => Some(*provider),
            _ => None,
        }
    }

    fn into_hybrid(self) -> Option<HybridTableProvider> {
        match self {
            PreparedSource::Hybrid(provider) => Some(*provider),
            _ => None,
        }
    }

    fn into_file(self) -> Option<Arc<FileSourceTableProvider>> {
        match self {
            PreparedSource::File(provider) => Some(provider),
            _ => None,
        }
    }

    /// Whether a checkpoint saved a position of this source.
    async fn has_saved_position(&self) -> Result<bool> {
        Ok(match self {
            PreparedSource::Kafka(provider) => provider.has_any_persisted_offset().await,
            PreparedSource::Clickhouse(provider) => provider.has_persisted_source_state(),
            PreparedSource::Hybrid(provider) => provider.has_saved_position().await,
            PreparedSource::File(provider) => provider.has_saved_position().await?,
        })
    }
}

/// Copies the source positions of the tables' last commit to the state backend,
/// where the sources look for them. What it holds itself may be of a different
/// checkpoint.
async fn restore_positions(
    tables: &TableCheckpoints,
    state_backend: Arc<dyn StateOperatorBackend<serde_json::Value>>,
) -> Result<()> {
    let positions = tables.restored().positions.iter();
    let entries = positions
        .map(|position| {
            let value = serde_json::from_slice(&position.position)?;
            Ok((StateKey::from(position.key.as_str()), value))
        })
        .collect::<serde_json::Result<Vec<_>>>()
        .streamling_context("reading the source positions of the tables")?;
    if entries.is_empty() {
        return Ok(());
    }
    state_backend
        .put_many(entries)
        .await
        .streamling_context("copying the source positions of the tables to the state backend")
}

/// Runs a synchronous source constructor on the blocking pool.
///
/// The Kafka, ClickHouse and hybrid constructors block internally (`block_on`
/// around the schema-registry fetch and the ClickHouse probes), which is
/// harmless on a blocking thread and keeps them off the runtime workers.
///
/// No `ComponentScope`: the join handle is awaited here, so nothing outlives
/// the call for the drain ladder to track.
async fn build_source_blocking<F>(ctx: String, build: F) -> Result<PreparedSource>
where
    F: FnOnce() -> Result<PreparedSource> + Send + 'static,
{
    tokio::task::spawn_blocking(build)
        .await
        .map_err(|e| streamling_err!("{}: source construction task failed: {}", ctx, e))?
}

/// Builds the non-plugin source providers of `topology` concurrently.
///
/// Construction is where startup talks to the outside world: a schema-registry
/// fetch per Kafka phase and several ClickHouse probes per bounded phase, each
/// a blocking round trip. Sequentially a six-source pipeline paid for ~30 of
/// them before planning started; here it pays for the slowest source.
///
/// Failures are reported in source-name order, so which error a broken
/// topology surfaces does not depend on scheduling.
#[allow(clippy::too_many_arguments)]
async fn build_source_providers(
    topology: &PipelineTopology,
    node_contexts: &HashMap<String, NodeContext>,
    app_config: &AppConfig,
    application_id: &str,
    state_backend_factory: &Arc<StateBackendFactories>,
    session_manager: &SessionManager,
    shutdown_controller: &streamling_core::shutdown::ShutdownController,
    checkpoint_control: &CheckpointControl,
    table_sources: &HashSet<String>,
) -> Result<HashMap<String, PreparedSource>> {
    use futures::StreamExt as _;

    type BuildFuture = Pin<Box<dyn Future<Output = Result<PreparedSource>>>>;

    // Name order, so the synchronous validation below also fails predictably.
    let mut source_names: Vec<&String> = topology.sources.keys().collect();
    source_names.sort();

    let aggregate_sources = sources_of_aggregates(topology);
    let table_source = |name: &str| {
        let tables = checkpoint_control.tables()?;
        let feeds_table = table_sources.contains(name);
        Some(TableSource::new(Arc::clone(tables), name, feeds_table))
    };

    let mut builds: Vec<(String, BuildFuture)> = Vec::new();
    for reference_name in source_names {
        let source = &topology.sources[reference_name];
        let ctx = node_contexts
            .get(reference_name)
            .expect("node context must exist")
            .format();
        let name = reference_name.clone();
        let build: BuildFuture = match source {
            topology::Source::kafka(kafka) => {
                let record_batch_interval_ms =
                    parse_batch_flush_interval(&kafka.batch_flush_interval, reference_name)?
                        .map(|d| d.as_millis() as u64)
                        .unwrap_or(app_config.record_batch_interval_ms);
                let record_batch_size = kafka.batch_size.unwrap_or(app_config.record_batch_size);
                let data_format: KafkaFormat =
                    kafka.data_format.as_deref().unwrap_or("avro").parse()?;
                let kafka = kafka.clone();
                let metric_id = metric_key(application_id, reference_name.as_str());
                let kafka_config = app_config.kafka_source.clone();
                let state_backend =
                    state_backend_factory.create(app_config.state_backend_namespace());
                let session_manager = session_manager.clone();
                let internal_buffer_size = app_config.internal_buffer_size;
                let tables = table_source(reference_name);
                Box::pin(build_source_blocking(ctx.clone(), move || {
                    KafkaSourceTableProvider::new(
                        name,
                        metric_id,
                        kafka_config,
                        kafka.topic,
                        kafka.starting_offsets,
                        kafka.filter,
                        record_batch_interval_ms,
                        record_batch_size,
                        internal_buffer_size,
                        kafka.include_metadata.unwrap_or(false),
                        state_backend,
                        session_manager,
                        kafka.validate_writer_schema_ordering.unwrap_or(true),
                        kafka.schema_id_overrides.unwrap_or_default(),
                        kafka.skip_schema_resolution.unwrap_or(false),
                        kafka
                            .skip_schema_resolution_for_reader_schema_ids
                            .unwrap_or_default(),
                        data_format,
                        kafka.schema,
                        kafka.parallelism.unwrap_or(1),
                    )
                    // Convert via `StreamlingError::from` (not `streamling_with_context`)
                    // so a user-facing schema error (e.g. unsupported JSON dtype) is
                    // recovered from the `DataFusionError::External` wrapper and stays
                    // user-facing. Otherwise `--validate` would misreport it as internal.
                    .map_err(|e| {
                        streamling_core::error::StreamlingError::from(e)
                            .context(format!("{}: failed to create Kafka source", ctx))
                    })
                    .map(|provider| PreparedSource::Kafka(Box::new(provider.with_tables(tables))))
                }))
            }
            topology::Source::clickhouse(clickhouse) => {
                let start_at: Option<Vec<ScalarValue>> = clickhouse
                    .start_at
                    .clone()
                    .map(|start_at| start_at.split(',').map(ScalarValue::from).collect());
                let columns: Option<Vec<String>> = clickhouse
                    .columns
                    .clone()
                    .map(|columns| columns.split(',').map(|s| s.to_string()).collect());
                let table_name = clickhouse.table_name.clone();
                let filter = clickhouse.filter.clone();
                let metric_id = metric_key(application_id, reference_name.as_str());
                let config = app_config.clickhouse_source.clone();
                let state_backend =
                    state_backend_factory.create(app_config.state_backend_namespace());
                let internal_buffer_size = app_config.internal_buffer_size.as_usize();
                let record_batch_size = app_config.record_batch_size as usize;
                let tables = table_source(reference_name);
                // `start_at` would override the position of the tables.
                let resumes = tables.as_ref().is_some_and(|t| t.restored_keys().is_some());
                let start_at = start_at.filter(|_| !resumes);
                Box::pin(build_source_blocking(ctx, move || {
                    let provider = ClickHouseTableProvider::new_source(
                        name,
                        metric_id,
                        table_name.as_str(),
                        config,
                        start_at,
                        filter,
                        columns,
                        state_backend,
                        internal_buffer_size,
                        record_batch_size,
                    )?
                    .with_tables(tables);
                    Ok(PreparedSource::Clickhouse(Box::new(provider)))
                }))
            }
            topology::Source::hybrid(hybrid) => {
                let hybrid = hybrid.clone();
                let app_config = app_config.clone();
                let state_backend_factory = Arc::clone(state_backend_factory);
                let session_manager = session_manager.clone();
                // Out here because the controller is not shared with the build
                // tasks; a scope is just an `Arc` handle.
                let scope = shutdown_controller.scope(format!("hybrid-source:{reference_name}"));
                let tables = table_source(reference_name);
                Box::pin(build_source_blocking(ctx, move || {
                    let provider = HybridTableProvider::new_from_topology(
                        name,
                        hybrid.bounded_sources,
                        hybrid.unbounded_source,
                        hybrid.offset_table,
                        hybrid.primary_key,
                        &app_config,
                        state_backend_factory.as_ref(),
                        session_manager,
                        // Per-phase event-time config flows directly to the
                        // inner WrappingSourceTableProviders (one per bounded
                        // phase + one for unbounded), each carrying its own
                        // `metric_key_hybrid_src_*` suffix. R9 falls out.
                        hybrid.telemetry.as_ref(),
                        // One scope for the hybrid driver, forwarder,
                        // watcher, and both inner phases' helper tasks.
                        scope,
                        tables,
                    )?;
                    Ok(PreparedSource::Hybrid(Box::new(provider)))
                }))
            }
            topology::Source::file(file) => {
                let file = file.clone();
                let metric_id = metric_key(application_id, reference_name.as_str());
                let session_manager = session_manager.clone();
                let state_backend_factory = Arc::clone(state_backend_factory);
                let namespace = app_config.state_backend_namespace().to_string();
                let num_records_before_stop = app_config.num_records_before_stop;
                let internal_buffer_size = app_config.internal_buffer_size;
                let file_source_config = app_config.file_source.clone();
                let checkpoint_control = checkpoint_control.clone();
                let feeds_table = table_sources.contains(reference_name);
                let tables = table_source(reference_name);
                // Tables and aggregates both add up the rows they get.
                let counts_rows =
                    feeds_table && tables.is_some() || aggregate_sources.contains(reference_name);
                Box::pin(async move {
                    let mode = match &file.mode {
                        // A bounded file source is bounded work, so the drain
                        // policy always drains it: the control handle is wired
                        // unconditionally and closes the source with a terminal
                        // checkpoint.
                        topology::FileSourceMode::Bounded => FileSourceReadMode::Bounded {
                            parallelism: file.parallelism,
                            state_backend: state_backend_factory.create(&namespace),
                            checkpoint_control: Some(checkpoint_control),
                        },
                        topology::FileSourceMode::Continuous { poll_interval } => {
                            // Parsed in the task, not before it: a bad interval
                            // then races its siblings like any other error and
                            // the name-order sort still picks the winner.
                            let poll_interval =
                                humantime::parse_duration(poll_interval).map_err(|e| {
                                    streamling_user_err!(
                                        "{}: invalid poll_interval '{}': {}",
                                        ctx,
                                        poll_interval,
                                        e
                                    )
                                })?;
                            FileSourceReadMode::Continuous {
                                poll_interval,
                                // Unlike bounded, one stream unless asked: a wider
                                // source widens every pipeline that reads it.
                                parallelism: file.parallelism.unwrap_or(1),
                                state_backend: state_backend_factory.create(&namespace),
                            }
                        }
                    };
                    let provider = FileSourceTableProvider::try_new(
                        &name,
                        metric_id,
                        &file.path,
                        file.format,
                        mode,
                        feeds_table,
                        counts_rows,
                        tables,
                        &session_manager,
                        num_records_before_stop,
                        internal_buffer_size,
                        &file_source_config,
                    )
                    .await
                    .map_err(|e| e.context(format!("{}: failed to create file source", ctx)))?;
                    Ok(PreparedSource::File(provider))
                })
            }
            topology::Source::plugin(_) => continue,
        };
        builds.push((reference_name.clone(), build));
    }

    let mut results: Vec<(String, Result<PreparedSource>)> = futures::stream::iter(builds)
        .map(|(name, build)| async move { (name, build.await) })
        .buffer_unordered(MAX_CONCURRENT_SOURCE_BUILDS)
        .collect()
        .await;

    // Report the first failure in name order, not in completion order.
    results.sort_by(|a, b| a.0.cmp(&b.0));
    let mut prepared = HashMap::with_capacity(results.len());
    for (name, result) in results {
        prepared.insert(name, result?);
    }
    Ok(prepared)
}

/// Parse an optional human-readable duration string (e.g. "1s", "500ms") into `Option<Duration>`.
fn parse_batch_flush_interval(
    interval: &Option<String>,
    context: &str,
) -> Result<Option<Duration>> {
    interval
        .as_ref()
        .map(|s| {
            humantime::parse_duration(s).streamling_with_context(|| {
                format!("{}: invalid batch_flush_interval '{}'", context, s)
            })
        })
        .transpose()
}

/// Without a timer a partial batch, and any marker behind it, waits for rows a filtered stream may never deliver.
const DEFAULT_SCRIPT_BATCH_FLUSH_INTERVAL: Duration = Duration::from_secs(1);

fn script_batch_flush_interval(
    batch_size: Option<usize>,
    configured: Option<Duration>,
) -> Option<Duration> {
    configured.or_else(|| {
        matches!(batch_size, Some(n) if n > 0).then_some(DEFAULT_SCRIPT_BATCH_FLUSH_INTERVAL)
    })
}

fn wrap_with_rebatch(
    plan: LogicalPlan,
    batch_size: Option<usize>,
    batch_flush_interval: Option<Duration>,
    name: String,
) -> LogicalPlan {
    if let Some(bs) = batch_size {
        LogicalPlan::Extension(Extension {
            node: Arc::new(RebatchNode::new(plan, bs, batch_flush_interval, name)),
        })
    } else if let Some(interval) = batch_flush_interval {
        LogicalPlan::Extension(Extension {
            node: Arc::new(RebatchNode::new(plan, usize::MAX, Some(interval), name)),
        })
    } else {
        plan
    }
}

/// Walk a sink's resolved schema and reject any decimal_arb column the
/// connector cannot carry. Surfaces every Reject error at once (not just
/// the first), prefixed with the sink's reference name so the user knows
/// which YAML block to fix.
fn validate_sink_decimal_arb(
    schema: &arrow_schema::Schema,
    kind: streamling_common::types::decimal_arb_capability::ConnectorKind,
    directives: Option<&[streamling_config::ColumnDirective]>,
    sink_name: &str,
) -> Result<()> {
    use streamling_common::types::decimal_arb_capability::{
        ColumnDirectiveView, validate_pipeline_decimal_arb,
    };
    let views: Vec<ColumnDirectiveView<'_>> = directives
        .into_iter()
        .flatten()
        .map(|d| ColumnDirectiveView {
            name: d.name.as_str(),
            coerce_to_string: d.coerces_to_string(),
        })
        .collect();
    if let Err(errs) = validate_pipeline_decimal_arb(schema, kind, &views) {
        let joined = errs
            .into_inner()
            .into_iter()
            .map(|e| e.to_string())
            .collect::<Vec<_>>()
            .join("\n  ");
        streamling_user_bail!("sink '{}': {}", sink_name, joined);
    }
    Ok(())
}

pub struct Streamling {
    pub app_config: AppConfig,
    pub pipeline_topology: PipelineTopology,
    side_output_operators: Arc<RwLock<HashMap<String, Arc<dyn SupportsSideOutputs>>>>,
    startup: ProcessStartup,
}

/// Per-sink record in the fan-in mapping. Carries the sink's reference name,
/// its `TableProvider`, and the effective `RebatchConfig` that drives the
/// sink-local `RebatchExec` inserted downstream of the broadcast (or upstream
/// of a single sink). Each entry is independent — there is no cross-sink
/// consistency requirement, because each sink gets its own rebatcher.
struct SinkEntry {
    name: String,
    provider: Arc<dyn TableProvider>,
    rebatch_config: RebatchConfig,
    /// How this sink's rows must be spread across its write streams. Keyed for
    /// order-sensitive sinks (upsert/delete, keep-last dedup), round-robin for
    /// sinks that neither dedupe nor depend on ordering, single for sinks that
    /// cannot write from more than one stream at all.
    placement: Placement,
    /// Number of concurrent write streams requested by the sink's `parallelism`.
    parallelism: Option<usize>,
}

impl SinkEntry {
    fn new(
        name: String,
        provider: Arc<dyn TableProvider>,
        rebatch_config: RebatchConfig,
        placement: Placement,
        parallelism: Option<usize>,
    ) -> Self {
        Self {
            name,
            provider,
            rebatch_config,
            placement,
            parallelism,
        }
    }
}

/// Validates every node's `parallelism` and returns the highest value declared.
///
/// There is deliberately no upper bound: the session's `target_partitions` is
/// raised to whatever the topology asks for, so the same pipeline definition
/// behaves the same on any machine. Node types that are structurally single-stream
/// are rejected outright rather than silently clamped, so the config stays honest
/// about what it will get.
fn validate_parallelism(topology: &PipelineTopology) -> Result<usize> {
    let mut max_declared = 1;

    let mut check = |kind: &str, name: &str, parallelism: Option<usize>| -> Result<()> {
        let Some(parallelism) = parallelism else {
            return Ok(());
        };
        if parallelism == 0 {
            streamling_user_bail!("{kind} '{name}': parallelism must be at least 1");
        }
        max_declared = max_declared.max(parallelism);
        Ok(())
    };

    for (name, source) in &topology.sources {
        check("source", name, source.parallelism())?;
    }
    for (name, transform) in &topology.transforms {
        check("transform", name, transform.parallelism())?;
    }
    for (name, sink) in &topology.sinks {
        check("sink", name, sink.parallelism())?;
    }

    Ok(max_declared)
}

/// Decides the shared partitioning for a fan-out group of sinks.
///
/// Every sink in the group reads the same broadcast, so one exchange has to
/// serve all of them and it can only be keyed one way:
///
/// - all key-sensitive sinks agree on a key → exchange on it, and the group runs
///   as wide as the input (or as wide as the widest declared `parallelism`);
/// - no key-sensitive sinks → any placement works, so the group only gets an
///   exchange if one of them asked to be wider than its input;
/// - the sinks disagree → no single placement is correct for all of them, so the
///   group runs on one stream, which is what it did before it could be parallel.
///
/// A sink that cannot be parallelized at all short-circuits this: `MultiSinkExec`
/// spawns one `write_all` per input partition per sink, so the only way to hold
/// that sink to one write stream is to narrow the whole group.
fn wrap_multi_sink_with_repartition(
    plan: LogicalPlan,
    sinks: &[SinkEntry],
    group_name: &str,
) -> LogicalPlan {
    let single_stream_sinks: Vec<&str> = sinks
        .iter()
        .filter(|entry| matches!(entry.placement, Placement::Single))
        .map(|entry| entry.name.as_str())
        .collect();
    if !single_stream_sinks.is_empty() {
        warn!(
            "sinks [{}] share one input, but [{}] cannot write from more than one stream; \
             running the whole group on a single stream, since they all read one exchange",
            group_name,
            single_stream_sinks.join(", ")
        );
        return wrap_with_repartition(plan, &Placement::Single, None, group_name.to_string());
    }

    let mut key_sets: Vec<&Vec<String>> = sinks
        .iter()
        .filter_map(|entry| match &entry.placement {
            Placement::ByKey(columns) if !columns.is_empty() => Some(columns),
            _ => None,
        })
        .collect();
    key_sets.sort();
    key_sets.dedup();

    let parallelism = sinks.iter().filter_map(|entry| entry.parallelism).max();

    match key_sets.as_slice() {
        // Round-robin serves every sink here, since none of them cares which
        // stream a row lands on.
        [] => wrap_with_repartition(
            plan,
            &Placement::RoundRobin,
            parallelism,
            group_name.to_string(),
        ),
        [keys] => wrap_with_repartition(
            plan,
            &Placement::ByKey((*keys).clone()),
            parallelism,
            group_name.to_string(),
        ),
        _ => {
            warn!(
                "sinks [{}] share one input but declare different primary keys ({}); \
                 running them on a single stream, since one exchange cannot key for all of them",
                group_name,
                key_sets
                    .iter()
                    .map(|keys| keys.join("+"))
                    .collect::<Vec<_>>()
                    .join(" vs ")
            );
            wrap_with_repartition(
                plan,
                &Placement::RoundRobin,
                Some(1),
                group_name.to_string(),
            )
        }
    }
}

/// Inserts a transform's exchange at its *input* — directly above every upstream
/// node it reads, so each branch of a `UNION` is widened too.
///
/// `upstream_keys` maps each pipeline node the SQL may read to that node's key.
/// The transforms `widened`, sorted by what they read, run at the same width: the
/// exchange goes to their inputs instead.
///
/// `key_columns` is the transform's own key, which names its OUTPUT columns. A
/// column the SQL computes is not in the scan, so the placement is chosen per
/// scan by [`transform_input_placement`].
fn wrap_transform_input_with_repartition(
    sql_plan: LogicalPlan,
    upstream_keys: &HashMap<String, Option<Vec<String>>>,
    widened: &[&WrappingNode],
    key_columns: &[String],
    parallelism: usize,
    name: &str,
) -> Result<LogicalPlan> {
    let mut widened_plans: HashMap<&str, LogicalPlan> = HashMap::new();
    let wrap_inputs = |plan: LogicalPlan, widened_plans: &HashMap<&str, LogicalPlan>| {
        let transformed = plan.transform_up(|plan| {
            let read = match (&plan, wrapping_node(&plan)) {
                (LogicalPlan::TableScan(scan), _) => scan.table_name.table().to_string(),
                (_, Some(node)) => {
                    if let Some(plan) = widened_plans.get(node.reference_name.as_str()) {
                        return Ok(Transformed::yes(plan.clone()));
                    }
                    get_reference_name_from_metric_key(&node.reference_name)
                }
                _ => return Ok(Transformed::no(plan)),
            };
            let Some(upstream_key) = upstream_keys.get(&read) else {
                return Ok(Transformed::no(plan));
            };
            let input_field_names: Vec<String> = plan
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            let chosen =
                transform_input_placement(key_columns, upstream_key.as_deref(), &input_field_names);
            if !chosen.generated_columns.is_empty() {
                warn!(
                    "{name}: primary key column(s) {:?} are produced by the SQL and are not in \
                     its input schema; placing its input by {:?}",
                    chosen.generated_columns, chosen.placement
                );
            }
            Ok(Transformed::yes(wrap_with_repartition(
                plan,
                &chosen.placement,
                Some(parallelism),
                name.to_string(),
            )))
        })?;
        if !transformed.transformed {
            streamling_user_bail!(
                "{name}: cannot apply parallelism {parallelism}, the transform's SQL \
                 has no scan of an upstream node"
            );
        }
        Ok(transformed.data)
    };
    for node in widened {
        let input = wrap_inputs(node.input.clone(), &widened_plans)?;
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node.with_input(input)),
        });
        widened_plans.insert(&node.reference_name, plan);
    }
    wrap_inputs(sql_plan, &widened_plans)
}

fn pk_columns(pk_metadata: &Option<PrimaryKeyMetadata>) -> Vec<String> {
    pk_metadata
        .as_ref()
        .map(|pk| pk.columns.clone())
        .unwrap_or_default()
}

/// Wraps `plan` in a sink-edge hash exchange when the sink needs one.
///
/// A sink with a primary key needs all rows of a key on one write stream; a sink
/// asking for N streams needs the exchange to produce them. With neither, the
/// plan is returned untouched and the sink simply inherits its input's width.
/// The planner elides the node when the input already satisfies the placement.
/// How a `script` or `sql` transform's INPUT should be placed across streams.
#[derive(Debug, PartialEq)]
struct TransformInputPlacement {
    placement: Placement,
    /// Declared key columns the transform produces rather than receives, if those
    /// are what forced a different placement. Reported so the caller can warn.
    generated_columns: Vec<String>,
    /// True when placement fell back to the upstream node's own key.
    used_upstream_key: bool,
}

/// Chooses how a transform's INPUT is placed across streams.
///
/// A transform's `primary_key` describes its OUTPUT — columns a script declares
/// in its `schema` block, or columns a SQL query computes — so those columns
/// need not exist upstream. Keying the input exchange by them fails planning
/// ("cannot partition by primary key column '<c>', which is not in the input
/// schema") for any transform whose key includes a generated column.
///
/// Preference order:
///
/// 1. the script's own key, when every column is genuinely available upstream
///    (the common `primary_key: id` pass-through — placement unchanged);
/// 2. otherwise the **upstream node's** key, which by construction describes the
///    schema this exchange is actually placing, so rows of one entity still land
///    on one stream and per-key ordering survives the transform;
/// 3. round-robin only when neither key is usable.
///
/// Falling straight to round-robin would scatter an entity's rows across
/// streams, so step 2 keeps the useful property that step 1 was reaching for.
fn transform_input_placement(
    key_columns: &[String],
    upstream_key_columns: Option<&[String]>,
    input_field_names: &[String],
) -> TransformInputPlacement {
    let resolvable =
        |cols: &[String]| !cols.is_empty() && cols.iter().all(|c| input_field_names.contains(c));

    if resolvable(key_columns) {
        return TransformInputPlacement {
            placement: Placement::ByKey(key_columns.to_vec()),
            generated_columns: Vec::new(),
            used_upstream_key: false,
        };
    }

    let generated_columns: Vec<String> = key_columns
        .iter()
        .filter(|c| !input_field_names.contains(c))
        .cloned()
        .collect();

    match upstream_key_columns {
        Some(upstream) if resolvable(upstream) => TransformInputPlacement {
            placement: Placement::ByKey(upstream.to_vec()),
            generated_columns,
            used_upstream_key: true,
        },
        _ => TransformInputPlacement {
            placement: Placement::RoundRobin,
            generated_columns,
            used_upstream_key: false,
        },
    }
}

fn wrap_with_repartition(
    plan: LogicalPlan,
    placement: &Placement,
    parallelism: Option<usize>,
    name: String,
) -> LogicalPlan {
    // Nothing to place and no width to hit: the sink just inherits its input.
    let needs_node = match placement {
        Placement::ByKey(columns) => !columns.is_empty(),
        // The node *is* the coalesce for a single-stream sink, so it always has
        // to be emitted — inheriting the input's width is exactly what it exists
        // to prevent.
        Placement::Single => true,
        Placement::RoundRobin => false,
    };
    if !needs_node && parallelism.is_none() {
        return plan;
    }
    LogicalPlan::Extension(Extension {
        node: Arc::new(RepartitionNode::new(
            plan,
            placement.clone(),
            parallelism,
            name,
        )),
    })
}

type SourceToSinkMapping = HashMap<String, (LogicalPlan, Vec<SinkEntry>)>;

/// Merge author-declared YAML `telemetry.labels` into the already-seeded per-type
/// `additional_tags` map. Reserved keys (global and per-type) are already rejected at
/// config load by `PipelineTopology::validate_labels`, so the only collisions possible
/// here are between YAML labels and per-type tags not shared with this node kind (e.g.
/// a user declaring `topic` on a ClickHouse source); YAML wins in those cases and that
/// is intentional. Called from `build_pipeline_metric_metadata`.
fn merge_labels(tags: &mut BTreeMap<String, String>, labels: Option<&BTreeMap<String, String>>) {
    if let Some(labels) = labels {
        for (k, v) in labels {
            tags.insert(k.clone(), v.clone());
        }
    }
}

impl Streamling {
    pub fn new(app_config: AppConfig, pipeline_topology: PipelineTopology) -> Self {
        Streamling {
            app_config,
            pipeline_topology,
            side_output_operators: Arc::new(RwLock::new(HashMap::new())),
            startup: ProcessStartup::new(std::time::Instant::now()),
        }
    }

    /// Times `total_to_execute` and the later process phases on `startup`,
    /// which holds the process start and the phases already ended.
    pub fn with_startup(mut self, startup: ProcessStartup) -> Self {
        self.startup = startup;
        self
    }

    /// Register a per-table side-output operator.
    fn register_operator_for_side_outputs<T>(&self, table_name: &str, operator: Arc<T>)
    where
        T: SupportsSideOutputs + 'static,
    {
        let mut caps = self
            .side_output_operators
            .write()
            .expect("side outputs lock");
        caps.insert(
            table_name.to_string(),
            operator as Arc<dyn SupportsSideOutputs>,
        );
    }

    /// Lookup the side-output handle for a table.
    fn get_side_output_operator(&self, table_name: &str) -> Option<Arc<dyn SupportsSideOutputs>> {
        self.side_output_operators
            .read()
            .ok()
            .and_then(|m| m.get(table_name).cloned())
    }

    pub async fn start(&self) -> Result<()> {
        self.start_with(false).await
    }

    pub async fn start_with(&self, dry_run: bool) -> Result<()> {
        info!("Starting Streamling...");
        let mut process_startup = self.startup.clone();

        let app_config = self.app_config.clone();
        debug!("Application config: {:?}", app_config);
        let application_id = app_config.application_id.clone();

        let pipeline_topology = self.pipeline_topology.clone();
        info!(
            "Pipeline topology: {:?}",
            pipeline_topology.redacted_for_logging()
        );

        let readers = Self::readers_by_node(&pipeline_topology);
        for (name, transform) in &pipeline_topology.transforms {
            if matches!(transform, topology::Transform::table_agg(_)) && readers.contains_key(name)
            {
                streamling_user_bail!(
                    "'{}' is a table_agg; read it with {}",
                    name,
                    LOOKUP_NAMES.join(", ")
                );
            }
        }

        // Unless explicitly configured, derive the state backend's pool
        // acquire timeout from the shutdown budget so the two cannot be
        // chosen independently: sqlx's 30s default out-waited every budget
        // under ~42s of grace, so a backend outage during the terminal
        // commit force-exited on the watchdog with nothing naming the cause.
        // Half the budget (capped at the backend's own 5s default, floored
        // at 1s) leaves the caller's error arm room to report inside even
        // the smallest (5s) budget.
        let mut state_backend_config = app_config.state_backend.clone();
        if let Some(pg) = state_backend_config.postgres.as_mut()
            && pg.acquire_timeout_secs.is_none()
        {
            pg.acquire_timeout_secs = Some((Self::shutdown_budget().as_secs() / 2).clamp(1, 5));
        }
        // `Arc` because the concurrent source builders
        // (`build_source_providers`) share it.
        let state_backend_factory = Arc::new(
            StateBackendFactories::new(state_backend_config)
                .map_err(|e| streamling_err!("failed to create state backend factory: {:?}", e))?,
        );

        let dynamic_table_backend_factory =
            DynamicTableBackendFactory::new(app_config.dynamic_table_backend.clone());

        let dynamic_table_registry = DynamicTableRegistry::new();

        let max_declared_parallelism = validate_parallelism(&pipeline_topology)?;

        let session_manager = SessionManager::new(
            app_config.record_batch_size as u64,
            app_config.internal_buffer_size,
            dynamic_table_registry.clone(),
            max_declared_parallelism,
        )?
        .with_max_batch_bytes(app_config.max_batch_bytes as usize);

        let pk_registry = PrimaryKeyRegistry::new(app_config.enforce_primary_keys);

        // Unified registry of initialized plugins keyed by a stable id.
        let mut plugins: BTreeMap<String, InitializedPlugin> = BTreeMap::new();
        // Partition-capable plugins, whose instances are created during
        // physical planning; their execution futures are collected after it.
        let mut partitioned_plugins: Vec<Arc<PartitionedPlugin>> = Vec::new();

        // Process-wide shutdown signal (streamling_core::shutdown). A single
        // SIGTERM/SIGINT handler flips it (installed below); every source
        // observes it and drains front-to-back, and deep call sites (sink
        // retry loops) subscribe to it directly.
        let shutdown_rx = streamling_core::shutdown::subscribe();
        // Structured-shutdown controller (Phase 2): ported components get a
        // ComponentScope and spawn helper tasks through it, so the teardown
        // drain ladder can cancel and await them. Bridged to the global watch
        // in both directions — a SIGTERM flip cancels every scope token.
        let shutdown_controller =
            streamling_core::shutdown::ShutdownController::new(Self::shutdown_budget());
        let mut checkpoint_sink_names: Vec<String> = Vec::new();
        // A job only backfills: its deliveries are not live delivery latency.
        if self.app_config.job_mode {
            streamling_core::telemetry::delivery::disable();
        }

        let mut pipeline_plans: HashMap<String, LogicalPlan> = HashMap::new();
        // (table name, plan) for each table's driver future.
        let mut table_drivers: Vec<(String, LogicalPlan)> = Vec::new();
        let mut table_stores: Vec<Arc<TableStore>> = Vec::new();

        let node_contexts = Self::build_node_contexts(&pipeline_topology);
        let mut metric_metadata_mapping = Self::build_pipeline_metric_metadata(
            &node_contexts,
            &pipeline_topology,
            &application_id,
        );
        let table_backend = plugin_table_backend(&pipeline_topology)?;
        let table_backend_name = format!("table_backend.{}", table_backend.unwrap_or_default());
        let table_backend_metrics = metric_key(&application_id, &table_backend_name);
        if table_backend.is_some() {
            metric_metadata_mapping.insert(
                table_backend_metrics.clone(),
                PipelineMetricMetadata {
                    node_context: NodeContext::new(
                        TopologyNodeType::Transform,
                        "table_backend",
                        &table_backend_name,
                    ),
                    service_instance_id: application_id.clone(),
                    additional_tags: BTreeMap::new(),
                    children_metadata_ids: Vec::new(),
                },
            );
        }
        initialize_metrics_recorder(metric_metadata_mapping);
        process_startup.attach(get_metrics_recorder());

        // Forwards a plugin table backend's metrics until the plugins terminate.
        let table_backend_scope = shutdown_controller.scope_at(
            "plugin-table-backend",
            streamling_core::shutdown::DrainStage::PostPlugin,
        );
        let mut checkpoint_coordinator =
            CheckpointCoordinator::with_timeout(app_config.checkpoint_timeout_sec);
        let mut durable_tables = false;
        if let Some(id) = table_backend {
            let tables = create_plugin_tables(
                id,
                TableBackendContext {
                    application_id: application_id.clone(),
                    definition: table_definition(&pipeline_topology)?,
                },
                app_config
                    .table
                    .backends
                    .get(id)
                    .cloned()
                    .unwrap_or_default(),
                table_backend_metrics,
                DEFAULT_PLUGIN_METRICS_CHANNEL_CAPACITY,
                &table_backend_scope,
            )?;
            durable_tables = tables.durable();
            if durable_tables {
                check_replayable(&pipeline_topology)?;
            }
            // Opening connects, and takes the tables from a running pipeline.
            if !dry_run {
                let timeout = Duration::from_secs(app_config.checkpoint_timeout_sec);
                let tables = TableCheckpoints::open(tables, timeout).await?;
                let namespace = app_config.state_backend_namespace();
                restore_positions(&tables, state_backend_factory.create(namespace)).await?;
                checkpoint_coordinator.set_tables(tables)?;
            }
        }
        // Control handle shared with bounded sources (to begin the terminal
        // checkpoint) and sink futures (to signal completion). Valid before the
        // coordinator is started since it shares the coordinator's state.
        let checkpoint_control = checkpoint_coordinator.control();

        let scan_sharing = session_manager.scan_sharing();
        // Shared-scan broadcast drivers spawn through this scope; they end
        // when their source stream ends, which shutdown forces.
        scan_sharing.set_scope(shutdown_controller.scope("shared-scans"));
        // Table drivers poll each partition in a task of this scope; the
        // tasks end when their streams end, which shutdown forces.
        let table_scope = shutdown_controller.scope("tables");
        // Whether a graceful shutdown drains and terminally checkpoints the
        // in-flight tail, or exits fast and lets it replay. Derived from the
        // topology (or forced via STREAMLING__DRAIN_POLICY); logged inside so
        // every shutdown's behavior is explained up front in the logs.
        let drain_on_shutdown = Self::resolve_drain_policy(
            self.app_config.drain_policy,
            self.app_config.job_mode,
            &pipeline_topology,
        );

        // Sinks and table drivers share the run loop's error, completion and
        // shutdown handling.
        type SinkFuture = Pin<Box<dyn Future<Output = datafusion::error::Result<()>>>>;
        let mut sink_futures: Vec<SinkFuture> = Vec::new();
        let mut sources_to_sinks: SourceToSinkMapping = SourceToSinkMapping::new();
        let mut hybrid_providers: Vec<(
            Arc<HybridTableProvider>,
            Arc<WrappingSourceTableProvider>,
        )> = Vec::new();

        let pipeline_topology_clone = pipeline_topology.clone();

        // Only construction — the part that waits on the network — runs
        // concurrently. Registration below mutates shared state (session
        // catalog, primary-key registry, side outputs) and is cheap, so it
        // stays sequential, in name order.
        let build_sources_at = std::time::Instant::now();
        let table_sources = sources_of_tables(&pipeline_topology);
        let mut prepared_sources = build_source_providers(
            &pipeline_topology_clone,
            &node_contexts,
            &app_config,
            &application_id,
            &state_backend_factory,
            &session_manager,
            &shutdown_controller,
            &checkpoint_control,
            &table_sources,
        )
        .await?;
        process_startup.end_phase(startup::BUILD_SOURCES, build_sources_at);
        if durable_tables
            && let Some(tables) = checkpoint_control.tables()
            && tables.epoch()? == 0
        {
            for (name, source) in &prepared_sources {
                if table_sources.contains(name) && source.has_saved_position().await? {
                    warn!(
                        "The tables are empty, but source '{name}' resumes from a saved position: \
                         the tables miss all rows before it. Use a new application ID to read them"
                    );
                }
            }
        }
        let plan_at = std::time::Instant::now();

        let mut source_names: Vec<&String> = pipeline_topology_clone.sources.keys().collect();
        source_names.sort();
        for reference_name in source_names {
            let source = &pipeline_topology_clone.sources[reference_name];
            match source {
                topology::Source::kafka(kafka) => {
                    let ctx = node_contexts
                        .get(reference_name)
                        .expect("node context must exist");
                    let primary_key_opt = &kafka.primary_key;

                    let kafka_source_provider = prepared_sources
                        .remove(reference_name)
                        .and_then(PreparedSource::into_kafka)
                        .ok_or_else(|| {
                            streamling_err!("{}: Kafka source was not prepared", ctx.format())
                        })?;
                    // Terminal checkpointing on graceful exit: the drained
                    // tail's offsets commit before the stream ends, instead
                    // of replaying on every streaming restart. Only under the
                    // drain policy — the fast policy leaves the control
                    // unwired, so the source skips the terminal epoch and the
                    // finalize wait entirely and the tail replays on restart.
                    let kafka_source_provider = if drain_on_shutdown {
                        kafka_source_provider.with_checkpoint_control(checkpoint_control.clone())
                    } else {
                        kafka_source_provider
                    };
                    let kafka_source_provider = Arc::new(
                        kafka_source_provider
                            // Helper tasks (lag reporter) spawn through the scope
                            // so the teardown drain ladder tracks them.
                            .with_scope(
                                shutdown_controller.scope(format!("kafka-source:{reference_name}")),
                            ),
                    );
                    let extracted_pk = kafka_source_provider.get_extracted_primary_key();

                    let provider_with_telemetry = Arc::new(
                        WrappingSourceTableProvider::new(
                            kafka_source_provider,
                            metric_key(&application_id, reference_name.as_str()),
                            Some(scan_sharing.clone()),
                            kafka.telemetry.as_ref(),
                        )
                        .with_checkpoint_control(checkpoint_control.clone()),
                    );

                    self.register_operator_for_side_outputs(
                        reference_name.as_str(),
                        provider_with_telemetry.clone(),
                    );

                    session_manager
                        .register_table(reference_name.as_str(), provider_with_telemetry.clone())?;

                    let logical_plan = LogicalPlanBuilder::scan(
                        reference_name.clone(),
                        provider_as_source(provider_with_telemetry.clone()),
                        None,
                    )?
                    .build()?;

                    // Try to get extracted primary key from the schema if not defined in topology
                    let effective_primary_key = if primary_key_opt.is_none() {
                        extracted_pk
                    } else {
                        primary_key_opt.clone()
                    };

                    let primary_key_source = if primary_key_opt.is_some() {
                        PrimaryKeySource::TopologyDefined
                    } else {
                        PrimaryKeySource::SchemaInferred
                    };

                    pk_registry.track_primary_key_for_source(
                        &effective_primary_key,
                        reference_name.clone(),
                        logical_plan.schema().inner(),
                        primary_key_source,
                    )?;

                    if let Some(_existing_plan) =
                        pipeline_plans.insert(reference_name.clone(), logical_plan)
                    {
                        streamling_user_bail!("{}: duplicate node name", ctx.format());
                    }
                }
                topology::Source::clickhouse(clickhouse) => {
                    let ctx = node_contexts
                        .get(reference_name)
                        .expect("node context must exist");
                    let primary_key_opt = &clickhouse.primary_key;

                    let clickhouse_source_provider = prepared_sources
                        .remove(reference_name)
                        .and_then(PreparedSource::into_clickhouse)
                        .ok_or_else(|| {
                            streamling_err!("{}: ClickHouse source was not prepared", ctx.format())
                        })?;
                    let clickhouse_source_provider = Arc::new(
                        clickhouse_source_provider
                            // The source exec's checkpointing task spawns through the
                            // scope so the teardown drain ladder tracks it.
                            .with_scope(
                                shutdown_controller
                                    .scope(format!("clickhouse-source:{reference_name}")),
                            )
                            .with_checkpoint_control(checkpoint_control.clone()),
                    );
                    let extracted_pk = clickhouse_source_provider.get_extracted_primary_key();

                    // The ClickHouse exec counts its input rows itself, before its
                    // version dedup.
                    let provider_with_telemetry = Arc::new(
                        WrappingSourceTableProvider::new(
                            clickhouse_source_provider,
                            metric_key(&application_id, reference_name.as_str()),
                            Some(scan_sharing.clone()),
                            clickhouse.telemetry.as_ref(),
                        )
                        .with_input_rows_id(None)
                        .with_checkpoint_control(checkpoint_control.clone()),
                    );

                    self.register_operator_for_side_outputs(
                        reference_name.as_str(),
                        provider_with_telemetry.clone(),
                    );

                    session_manager
                        .register_table(reference_name.as_str(), provider_with_telemetry.clone())?;

                    let logical_plan = LogicalPlanBuilder::scan(
                        reference_name.clone(),
                        provider_as_source(provider_with_telemetry.clone()),
                        None,
                    )?
                    .build()?;

                    // Try to get extracted primary key from the sorting keys if not defined in topology
                    let effective_primary_key = if primary_key_opt.is_none() {
                        extracted_pk
                    } else {
                        primary_key_opt.clone()
                    };

                    let primary_key_source = if primary_key_opt.is_some() {
                        PrimaryKeySource::TopologyDefined
                    } else {
                        PrimaryKeySource::SchemaInferred
                    };

                    pk_registry.track_primary_key_for_source(
                        &effective_primary_key,
                        reference_name.clone(),
                        logical_plan.schema().inner(),
                        primary_key_source,
                    )?;

                    if let Some(_existing_plan) =
                        pipeline_plans.insert(reference_name.clone(), logical_plan)
                    {
                        streamling_user_bail!("{}: duplicate node name", ctx.format());
                    }
                }
                topology::Source::hybrid(hybrid) => {
                    let ctx = node_contexts
                        .get(reference_name)
                        .expect("node context must exist");
                    let primary_key_opt = &hybrid.primary_key;

                    let hybrid_source_provider = prepared_sources
                        .remove(reference_name)
                        .and_then(PreparedSource::into_hybrid)
                        .ok_or_else(|| {
                            streamling_err!("{}: hybrid source was not prepared", ctx.format())
                        })?;
                    let hybrid_source_provider = Arc::new(
                        hybrid_source_provider
                            // In job mode this source emits the terminal checkpoint
                            // when its bounded phases complete; in streaming mode it
                            // does so on shutdown. Give it the control handle (to gate
                            // teardown on that epoch finalizing) and the shutdown
                            // signal (to drain rather than drop on SIGTERM).
                            .with_checkpoint_control(checkpoint_control.clone())
                            .with_shutdown(shutdown_rx.clone()),
                    );

                    let provider_with_telemetry = Arc::new(
                        WrappingSourceTableProvider::new(
                            hybrid_source_provider.clone(),
                            metric_key(&application_id, reference_name.as_str()),
                            Some(scan_sharing.clone()),
                            // Outer wrapping passes None — telemetry is handled
                            // by the per-phase inner providers above; emitting
                            // here would double-count.
                            None,
                        )
                        // The phases count the rows they pull in as this node's input.
                        .with_input_rows_id(None)
                        .with_checkpoint_control(checkpoint_control.clone()),
                    );
                    hybrid_providers
                        .push((hybrid_source_provider, provider_with_telemetry.clone()));

                    self.register_operator_for_side_outputs(
                        reference_name.as_str(),
                        provider_with_telemetry.clone(),
                    );

                    session_manager
                        .register_table(reference_name.as_str(), provider_with_telemetry.clone())?;

                    let logical_plan = LogicalPlanBuilder::scan(
                        reference_name.clone(),
                        provider_as_source(provider_with_telemetry.clone()),
                        None,
                    )?
                    .build()?;

                    pk_registry.track_primary_key_for_source(
                        primary_key_opt,
                        reference_name.clone(),
                        logical_plan.schema().inner(),
                        PrimaryKeySource::TopologyDefined,
                    )?;

                    if let Some(_existing_plan) =
                        pipeline_plans.insert(reference_name.clone(), logical_plan)
                    {
                        streamling_user_bail!("{}: duplicate node name", ctx.format());
                    }
                }
                topology::Source::file(file) => {
                    let ctx = node_contexts
                        .get(reference_name)
                        .expect("node context must exist");

                    let provider = prepared_sources
                        .remove(reference_name)
                        .and_then(PreparedSource::into_file)
                        .ok_or_else(|| {
                            streamling_err!("{}: file source was not prepared", ctx.format())
                        })?;

                    let provider_with_telemetry = Arc::new(
                        WrappingSourceTableProvider::new(
                            provider,
                            metric_key(&application_id, reference_name.as_str()),
                            Some(scan_sharing.clone()),
                            file.telemetry.as_ref(),
                        )
                        .with_checkpoint_control(checkpoint_control.clone()),
                    );

                    self.register_operator_for_side_outputs(
                        reference_name.as_str(),
                        provider_with_telemetry.clone(),
                    );

                    session_manager
                        .register_table(reference_name.as_str(), provider_with_telemetry.clone())?;

                    let logical_plan = LogicalPlanBuilder::scan(
                        reference_name.clone(),
                        provider_as_source(provider_with_telemetry.clone()),
                        None,
                    )?
                    .build()?;

                    pk_registry.track_primary_key_for_source(
                        &file.primary_key,
                        reference_name.clone(),
                        logical_plan.schema().inner(),
                        PrimaryKeySource::TopologyDefined,
                    )?;

                    if let Some(_existing_plan) =
                        pipeline_plans.insert(reference_name.clone(), logical_plan)
                    {
                        streamling_user_bail!("{}: duplicate node name", ctx.format());
                    }
                }
                topology::Source::plugin(plugin) => {
                    let ctx = node_contexts
                        .get(reference_name)
                        .expect("node context must exist");
                    let opts =
                        Self::convert_plugin_options(plugin.options.clone().unwrap_or_default());
                    let primary_key_opt = &plugin.primary_key;
                    let tables = checkpoint_control.tables().map(|tables| SourceTables {
                        // `false`: a plugin may have saved its position itself.
                        source: TableSource::new(tables.clone(), reference_name, false),
                        feeds_table: table_sources.contains(reference_name),
                        control: checkpoint_control.clone(),
                    });
                    // A dry run has no tables open.
                    let committed = match &tables {
                        Some(tables) => Some(tables.source.restored_by_key()?),
                        None => durable_tables.then(Default::default),
                    };

                    let described = PartitionedPlugin::describe(
                        &app_config,
                        reference_name,
                        &plugin.r#type,
                        PluginKind::Source,
                        None,
                        opts.clone(),
                        plugin.parallelism,
                        committed.clone(),
                    )
                    .map_err(|e| {
                        e.context(format!("{}: failed to describe plugin", ctx.format()))
                    })?;
                    let (output_schema, instances) = match described {
                        // Instances are created during physical planning, one
                        // per stream.
                        Some(partitioned) => {
                            partitioned_plugins.push(partitioned.clone());
                            (
                                partitioned
                                    .output_schema()
                                    .expect("a source description has an output schema"),
                                PluginInstances::Partitioned(partitioned),
                            )
                        }
                        None => {
                            // Keying by reference name (no cross-source sharing)
                            if !plugins.contains_key(reference_name) {
                                let created = create_source_plugin(
                                    &app_config,
                                    reference_name.clone(),
                                    plugin.r#type.clone(),
                                    opts,
                                    committed,
                                )
                                .map_err(|e| {
                                    e.context(format!(
                                        "{}: failed to initialize plugin",
                                        ctx.format()
                                    ))
                                })?;
                                plugins.insert(reference_name.clone(), created);
                            }
                            let created = plugins.get(reference_name).expect("plugin must exist");
                            let output_schema = created
                                .output_schema
                                .clone()
                                .expect("Source plugin must have output schema");
                            (
                                output_schema,
                                PluginInstances::Single(created.instance(reference_name.clone())),
                            )
                        }
                    };
                    let plugin_source_provider = PluginSourceProvider::new(
                        output_schema,
                        instances,
                        app_config.internal_buffer_size,
                        metric_key(&application_id, reference_name.as_str()),
                        shutdown_controller.scope_at(
                            format!("plugin-forwarders:{reference_name}"),
                            streamling_core::shutdown::DrainStage::PostPlugin,
                        ),
                    )
                    .with_tables(tables);
                    // Same terminal checkpointing as the Kafka source: under
                    // the drain policy a SIGTERM checkpoints the shutdown point.
                    let plugin_source_provider = Arc::new(if drain_on_shutdown {
                        plugin_source_provider.with_checkpoint_control(checkpoint_control.clone())
                    } else {
                        plugin_source_provider
                    });

                    let provider_with_telemetry = Arc::new(
                        WrappingSourceTableProvider::new(
                            plugin_source_provider,
                            metric_key(&application_id, reference_name.as_str()),
                            Some(scan_sharing.clone()),
                            plugin.telemetry.as_ref(),
                        )
                        .with_checkpoint_control(checkpoint_control.clone()),
                    );

                    self.register_operator_for_side_outputs(
                        reference_name.as_str(),
                        provider_with_telemetry.clone(),
                    );

                    session_manager
                        .register_table(reference_name.as_str(), provider_with_telemetry.clone())?;

                    let logical_plan = LogicalPlanBuilder::scan(
                        reference_name.clone(),
                        provider_as_source(provider_with_telemetry.clone()),
                        None,
                    )?
                    .build()?;

                    pk_registry.track_primary_key_for_source(
                        primary_key_opt,
                        reference_name.clone(),
                        logical_plan.schema().inner(),
                        PrimaryKeySource::TopologyDefined,
                    )?;

                    if let Some(_existing_plan) =
                        pipeline_plans.insert(reference_name.clone(), logical_plan)
                    {
                        streamling_user_bail!("{}: duplicate node name", ctx.format());
                    }
                }
            }
        }

        // Register plugin side outputs on all sources
        {
            let operators = self
                .side_output_operators
                .read()
                .expect("side outputs lock");
            let source_schemas: HashMap<String, SchemaRef> = operators
                .keys()
                .filter_map(|name| {
                    pipeline_plans
                        .get(name)
                        .map(|plan| (name.clone(), plan.schema().inner().clone()))
                })
                .collect();
            register_plugin_side_outputs(
                &app_config.plugin.side_output_ids,
                &operators,
                &source_schemas,
                &app_config.plugin.side_output_options,
                &application_id,
                DEFAULT_PLUGIN_METRICS_CHANNEL_CAPACITY,
                &shutdown_controller.scope_at(
                    "plugin-side-outputs",
                    streamling_core::shutdown::DrainStage::PostPlugin,
                ),
            )?;

            // Forward side outputs to hybrid inner sources so they see pre-filter
            // data during the Kafka phase.
            for (hybrid, outer_wrapping) in &hybrid_providers {
                for side_output in outer_wrapping.get_side_outputs() {
                    hybrid.add_side_output_to_inner_sources(side_output);
                }
            }
        }

        // Process transforms in topological dependency order to avoid race conditions
        let transform_order = topology_sort::sort_transforms(&pipeline_topology.transforms)?;

        debug!("Transform order: {:?}", transform_order);

        for reference_name in transform_order.clone() {
            let transform = pipeline_topology
                .transforms
                .get(&reference_name)
                .unwrap()
                .clone();
            let transform_telemetry = transform.telemetry().cloned();

            match transform {
                topology::Transform::dynamic_table(dt) => {
                    let ctx = node_contexts
                        .get(&reference_name)
                        .expect("node context must exist");
                    let backend_type = dt.backend_type;
                    let backend_entity_name = &dt.backend_entity_name;
                    let sql = &dt.sql;
                    let schema = dt.schema.clone();
                    let column = dt.column.clone();
                    let time_column = dt.time_column.clone();
                    let cache_refresh_debounce_ms = dt.cache_refresh_debounce_ms;
                    let dynamic_table_backend = dynamic_table_backend_factory
                        .create(
                            backend_type,
                            backend_entity_name.clone(),
                            schema,
                            column,
                            time_column,
                            cache_refresh_debounce_ms,
                            dt.cache,
                            dt.max_connections,
                        )
                        .await
                        .map_err(|e| {
                            streamling_err!(
                                "{}: failed to create dynamic table backend: {:?}",
                                ctx.format(),
                                e
                            )
                        })?;

                    dynamic_table_registry
                        .register(reference_name.clone(), dynamic_table_backend.clone())
                        .map_err(|e| {
                            streamling_err!(
                                "{}: failed to register dynamic table backend: {}",
                                ctx.format(),
                                e
                            )
                        })?;

                    if let Some(sql) = sql {
                        let plan = session_manager.create_logical_plan(sql.clone()).await?;

                        let source_name = SessionManager::validate_plan_and_extract_source_name(
                            &plan,
                            SubqueryHandling::Return,
                        )?;

                        let side_output = DynamicTableSideOutput::try_new(
                            dynamic_table_backend,
                            plan,
                            &session_manager.session_state(),
                        )
                        .streamling_with_context(|| {
                            format!("{}: unsupported dynamic table SQL", ctx.format())
                        })?;

                        if let Some(handle) = self.get_side_output_operator(&source_name) {
                            handle.add_side_output(Arc::new(side_output));
                        } else {
                            warn!(
                                "Source table provider for {} does not support side outputs",
                                source_name
                            );
                        }
                    }
                }
                topology::Transform::table(table) => {
                    let ctx = node_contexts
                        .get(&reference_name)
                        .expect("node context must exist");
                    let sql = &table.sql;
                    let (sql_plan, source_name) = session_manager
                        .create_supported_logical_plan(sql.clone())
                        .await
                        .streamling_with_context(|| {
                            format!(
                                "{}: failed to parse SQL\n--- SQL ---\n{}\n-----------",
                                ctx.format(),
                                sql.trim()
                            )
                        })?;

                    let sql_plan = if let Some(reduction) = &table.reduce_list {
                        streamling_core::table::list_reduction::project(sql_plan, reduction).await?
                    } else {
                        sql_plan
                    };

                    let pk_metadata_opt = pk_registry.track_primary_key_for_transform_or_sink(
                        &Some(table.primary_key.clone()),
                        source_name,
                        reference_name.clone(),
                        sql_plan.schema().inner(),
                    )?;
                    let primary_key = pk_columns(&pk_metadata_opt);
                    if primary_key.is_empty() {
                        streamling_user_bail!(
                            "{}: primary_key must name at least one column",
                            ctx.format()
                        );
                    }

                    let metric_metadata_id = metric_key(&application_id, reference_name.as_str());
                    let session_state = session_manager.session_state();
                    let window = table.window.as_deref().map(|predicate| WindowConfig {
                        predicate,
                        session_state: &session_state,
                        gc_interval: app_config.table.window_gc_interval,
                    });

                    // The table is applied by a side output of the node its SQL
                    // reads, so every node downstream of that node reads the
                    // table as of the batch it is processing. A node on a
                    // sibling branch, even one reading the same source, reads
                    // the latest rows.
                    let upstream = SessionManager::validate_plan_and_extract_source_name(
                        &sql_plan,
                        SubqueryHandling::Return,
                    )?;
                    let Some(upstream_operator) = self.get_side_output_operator(&upstream) else {
                        streamling_user_bail!(
                            "{}: '{}' cannot feed a table",
                            ctx.format(),
                            upstream
                        );
                    };
                    // `None` for an in_memory table, and in a dry run, which
                    // only needs the table's schema.
                    let checkpoints = match &table.backend_type {
                        TableBackendType::InMemory => {
                            if table.journal_trim == JournalTrim::Never {
                                warn!(
                                    "{}: journal_trim: never keeps every version of an in_memory table in memory, so its memory grows without bound",
                                    ctx.format()
                                );
                            }
                            None
                        }
                        TableBackendType::Plugin(_) => checkpoint_control.tables(),
                    };
                    let backend = match checkpoints {
                        Some(checkpoints) => checkpoints.table(&reference_name).await?,
                        None => Arc::new(InMemoryBackend::try_new(
                            &reference_name,
                            in_memory_max_dead_ratio(&app_config.table)?,
                        )?),
                    };
                    let store = Arc::new(TableStore::try_new(
                        &reference_name,
                        sql_plan.schema().inner(),
                        &primary_key,
                        metric_metadata_id.clone(),
                        window,
                        table.lookup_versions,
                        table.journal_trim,
                        table.on_schema_change,
                        backend,
                    )?);
                    session_manager.tables().register_store(Arc::clone(&store));
                    table_stores.push(Arc::clone(&store));

                    let mut side_output =
                        TableSideOutput::try_new(store, &sql_plan, &session_state)
                            .streamling_with_context(|| {
                                format!("{}: unsupported table SQL", ctx.format())
                            })?;
                    if let Some(checkpoints) = checkpoints {
                        side_output = side_output.with_checkpoints(Arc::clone(checkpoints));
                    }
                    // The side output evaluates the table's SQL, and the table's
                    // node emits the rows it applied.
                    let output = LogicalPlan::Extension(Extension {
                        node: Arc::new(TableOutputNode::new(sql_plan, side_output.rows())),
                    });
                    upstream_operator.add_side_output(Arc::new(side_output));

                    let logical_plan = LogicalPlan::Extension(Extension {
                        node: Arc::new(CheckpointableNode::new(
                            output,
                            app_config.internal_buffer_size,
                            reference_name.clone(),
                        )),
                    });

                    let wrapping_node = Arc::new(WrappingNode::new_with_non_null_cols(
                        logical_plan,
                        metric_metadata_id,
                        primary_key,
                        transform_telemetry.clone(),
                    ));

                    self.register_operator_for_side_outputs(
                        reference_name.as_str(),
                        wrapping_node.clone(),
                    );

                    let logical_plan_with_telemetry = LogicalPlan::Extension(Extension {
                        node: wrapping_node,
                    });

                    let view = ViewTable::new(logical_plan_with_telemetry.clone(), None);
                    session_manager.register_table(reference_name.as_str(), Arc::new(view))?;

                    // The table acks checkpoints as itself, through its driver.
                    checkpoint_sink_names.push(reference_name.clone());
                    table_drivers
                        .push((reference_name.clone(), logical_plan_with_telemetry.clone()));

                    if let Some(_existing_plan) =
                        pipeline_plans.insert(reference_name.clone(), logical_plan_with_telemetry)
                    {
                        streamling_user_bail!("{}: duplicate node name", ctx.format());
                    }
                }
                topology::Transform::table_agg(aggregate) => {
                    let ctx = node_contexts
                        .get(&reference_name)
                        .expect("node context must exist");
                    let sql = &aggregate.sql;
                    let plan = session_manager
                        .create_logical_plan(sql.clone())
                        .await
                        .streamling_with_context(|| {
                            format!(
                                "{}: failed to parse SQL\n--- SQL ---\n{}\n-----------",
                                ctx.format(),
                                sql.trim()
                            )
                        })?;
                    // Updated inside its table's apply, so it has no plan of its
                    // own, no driver and no checkpoint acks: the table's driver
                    // acks the batches that update it.
                    table_aggregate::register(
                        &reference_name,
                        sql,
                        &plan,
                        session_manager.tables(),
                        &session_manager.session_state(),
                        metric_key(&application_id, &reference_name),
                    )?;
                }
                topology::Transform::sql(sql_transform) => {
                    let ctx = node_contexts
                        .get(&reference_name)
                        .expect("node context must exist");
                    let sql = &sql_transform.sql;
                    let (sql_plan, source_name) = session_manager
                        .create_supported_logical_plan_with_identifier_case(
                            sql.clone(),
                            sql_transform.preserve_identifier_case,
                        )
                        .await
                        .streamling_with_context(|| {
                            format!(
                                "{}: failed to parse SQL\n--- SQL ---\n{}\n-----------",
                                ctx.format(),
                                sql.trim()
                            )
                        })?;

                    validate_dynamic_table_usage(
                        source_name.clone(),
                        &sql_plan,
                        &pipeline_topology,
                        &session_manager,
                    )
                    .await?;

                    let pk_metadata_opt = pk_registry.track_primary_key_for_transform_or_sink(
                        &Some(sql_transform.primary_key),
                        source_name.clone(),
                        reference_name.clone(),
                        sql_plan.schema().inner(),
                    )?;

                    let pk_columns = pk_metadata_opt
                        .map(|pk| pk.columns.clone())
                        .unwrap_or_default();

                    // An explicit `parallelism` widens the transform itself: the
                    // exchange goes under its SQL, so the filter/projection above
                    // run at the requested width. Keyed by the transform's
                    // primary key, so per-key ordering survives the widening, or
                    // by the upstream key when the SQL computes a key column.
                    let sql_plan = match sql_transform.parallelism {
                        Some(parallelism) => {
                            let upstream_keys: HashMap<String, Option<Vec<String>>> =
                                pipeline_topology
                                    .sources
                                    .keys()
                                    .chain(pipeline_topology.transforms.keys())
                                    .map(|node| {
                                        (node.clone(), pk_registry.get(node).map(|m| m.columns))
                                    })
                                    .collect();
                            let widened = Self::read_only_by(
                                &reference_name,
                                &readers,
                                &transform_order,
                                &pipeline_topology,
                            );
                            let widened: Vec<&WrappingNode> = widened
                                .into_iter()
                                .filter_map(|node| wrapping_node(pipeline_plans.get(node)?))
                                .collect();
                            wrap_transform_input_with_repartition(
                                sql_plan,
                                &upstream_keys,
                                &widened,
                                &pk_columns,
                                parallelism,
                                &reference_name,
                            )?
                        }
                        None => sql_plan,
                    };

                    let logical_plan = LogicalPlan::Extension(Extension {
                        node: Arc::new(CheckpointableNode::new(
                            sql_plan,
                            app_config.internal_buffer_size,
                            reference_name.clone(),
                        )),
                    });

                    let wrapping_node = Arc::new(WrappingNode::new_with_non_null_cols(
                        logical_plan,
                        metric_key(&application_id, reference_name.as_str()),
                        pk_columns,
                        transform_telemetry.clone(),
                    ));

                    self.register_operator_for_side_outputs(
                        reference_name.as_str(),
                        wrapping_node.clone(),
                    );

                    let logical_plan_with_telemetry = LogicalPlan::Extension(Extension {
                        node: wrapping_node,
                    });

                    let view = ViewTable::new(logical_plan_with_telemetry.clone(), None);
                    session_manager.register_table(reference_name.as_str(), Arc::new(view))?;

                    if let Some(_existing_plan) =
                        pipeline_plans.insert(reference_name.clone(), logical_plan_with_telemetry)
                    {
                        streamling_user_bail!("{}: duplicate node name", ctx.format());
                    }
                }
                topology::Transform::handler(handler) => {
                    let ctx = node_contexts
                        .get(&reference_name)
                        .expect("node context must exist");
                    let from = &handler.from;
                    let url = &handler.url;
                    let one_row_per_request = handler.one_row_per_request;
                    let payload_version = handler.payload_version;
                    let schema_override = &handler.schema_override;
                    let config = app_config.external_http_handler.clone();
                    let source_plan = pipeline_plans
                        .get(from.as_str())
                        .ok_or_else(|| {
                            streamling_user_err!("{}: source '{}' not found", ctx.format(), from)
                        })?
                        .clone();
                    Self::check_op_column(&reference_name, from, &source_plan)?;

                    let headers = if let Some(secret_name) =
                        secret_name_to_resolve(handler.secret_name.as_deref(), dry_run)
                    {
                        merge_secret_into_headers(
                            &reference_name,
                            secret_name,
                            handler.headers.clone(),
                            &app_config.http_secret_header,
                            &app_config.http_secret_value,
                        )?
                    } else {
                        handler.headers.clone()
                    };

                    let handler_config = ExternalHandlerConfig {
                        url: url.clone(),
                        headers,
                        one_row_per_request,
                        payload_version,
                        trigger_max_count: config.trigger_max_count,
                        operator_timeout_sec: config.operator_timeout_sec,
                        schema_override: schema_override.clone(),
                        buffer_size: config.buffer_size,
                        metric_metadata_id: metric_key(&application_id, reference_name.as_str()),
                        egress_guard: egress_guard_from_config(&config),
                    };

                    // Resolved before the node is built because the exchange
                    // below it hashes on this key. `ExternalHandlerNode` and
                    // `RebatchNode` both report their input's schema, so this is
                    // the same schema the registration used to see.
                    let pk_metadata_opt = pk_registry.track_primary_key_for_transform_or_sink(
                        &Some(handler.primary_key),
                        from.clone(),
                        reference_name.clone(),
                        source_plan.schema().inner(),
                    )?;

                    let pk_columns = pk_metadata_opt
                        .map(|pk| pk.columns.clone())
                        .unwrap_or_default();

                    let batch_size = handler.batch_size.map(|s| s as usize);
                    let batch_flush_interval =
                        parse_batch_flush_interval(&handler.batch_flush_interval, &ctx.format())?;
                    // The exchange goes below the rebatcher, as at the sink edge:
                    // rebatching after the split keeps each request stream's
                    // batches whole. Keyed by the transform's primary key, so a
                    // key is never in flight against the endpoint twice at once.
                    let handler_input = wrap_with_rebatch(
                        wrap_with_repartition(
                            source_plan,
                            &Placement::ByKey(pk_columns.clone()),
                            handler.parallelism,
                            reference_name.clone(),
                        ),
                        batch_size,
                        batch_flush_interval,
                        reference_name.clone(),
                    );

                    let handler_node = ExternalHandlerNode::new(handler_input, handler_config);
                    let rows_schema = handler_node.rows_schema()?;
                    let logical_plan = LogicalPlan::Extension(Extension {
                        node: Arc::new(handler_node),
                    });

                    let wrapping_node = Arc::new(WrappingNode::new_with_non_null_cols(
                        logical_plan,
                        metric_key(&application_id, reference_name.as_str()),
                        pk_columns,
                        transform_telemetry.clone(),
                    ));

                    self.register_operator_for_side_outputs(
                        reference_name.as_str(),
                        wrapping_node.clone(),
                    );

                    // also register this as a view in case another transform (e.g. SQL) refers to it
                    let view = LogicalPlan::Extension(Extension {
                        node: Arc::new(wrapping_node.with_rows_schema(rows_schema)?),
                    });
                    let view = ViewTable::new(view, None);
                    let logical_plan_with_telemetry = LogicalPlan::Extension(Extension {
                        node: wrapping_node,
                    });
                    session_manager.register_table(reference_name.as_str(), Arc::new(view))?;

                    if let Some(_existing_plan) =
                        pipeline_plans.insert(reference_name.clone(), logical_plan_with_telemetry)
                    {
                        streamling_user_bail!("{}: duplicate node name", ctx.format());
                    }
                }
                topology::Transform::script(script_transform) => {
                    let ctx = node_contexts
                        .get(&reference_name)
                        .expect("node context must exist");
                    let from = &script_transform.from;
                    let language = &script_transform.language;
                    let script = &script_transform.script;
                    let schema = &script_transform.schema;
                    let parallelism = script_transform.parallelism;
                    let batch_size = script_transform.batch_size;
                    let batch_flush_interval = script_batch_flush_interval(
                        batch_size,
                        parse_batch_flush_interval(
                            &script_transform.batch_flush_interval,
                            &ctx.format(),
                        )?,
                    );
                    let source_plan = pipeline_plans
                        .get(from.as_str())
                        .ok_or_else(|| {
                            streamling_user_err!("{}: source '{}' not found", ctx.format(), from)
                        })?
                        .clone();

                    let input_primary_key = PrimaryKeyMetadata::from_str(
                        &script_transform.primary_key,
                        PrimaryKeySource::TopologyDefined,
                        reference_name.clone(),
                    );

                    // A script transform's `primary_key` describes its OUTPUT: the
                    // columns the script produces, declared in its own `schema`
                    // block. Those columns need not exist upstream, so they cannot
                    // in general be used to place rows on the transform's INPUT —
                    // doing so fails planning with "cannot partition by primary key
                    // column '<c>', which is not in the input schema" for any script
                    // whose key includes a generated column.
                    //
                    // Key the input exchange only when every key column is genuinely
                    // available upstream (the common `primary_key: id` pass-through
                    // case, whose placement is unchanged). Otherwise fall back to
                    // round-robin: the key's real job is downstream dedup, which the
                    // sink's own `ByKey` exchange enforces, not this one.
                    let input_field_names: Vec<String> = source_plan
                        .schema()
                        .inner()
                        .fields()
                        .iter()
                        .map(|f| f.name().clone())
                        .collect();
                    // Read-only lookup: `propagate` would re-register the key under
                    // this node and clobber the script's own declared key.
                    let upstream_key = pk_registry.get(from.as_str()).map(|m| m.columns);
                    let chosen = transform_input_placement(
                        &input_primary_key.columns,
                        upstream_key.as_deref(),
                        &input_field_names,
                    );
                    if !chosen.generated_columns.is_empty() {
                        if chosen.used_upstream_key {
                            warn!(
                                "{}: primary key column(s) {:?} are produced by the script and \
                                 are not in its input schema; placing its input by the upstream \
                                 node's key instead",
                                ctx.format(),
                                chosen.generated_columns
                            );
                        } else {
                            warn!(
                                "{}: primary key column(s) {:?} are produced by the script and \
                                 are not in its input schema, and the upstream node has no \
                                 usable key, so its input is distributed round-robin",
                                ctx.format(),
                                chosen.generated_columns
                            );
                        }
                    }
                    let input_placement = chosen.placement;

                    let script_input = wrap_with_rebatch(
                        wrap_with_repartition(
                            source_plan,
                            &input_placement,
                            parallelism,
                            reference_name.clone(),
                        ),
                        batch_size,
                        batch_flush_interval,
                        reference_name.clone(),
                    );
                    let wasm_node = WasmRunnerNode::with_options(
                        script_input,
                        language.clone(),
                        script.clone(),
                        app_config.wasm_script.runtime_wasm_file_path.clone(),
                        app_config.internal_buffer_size,
                        schema.clone(),
                    )
                    // Convert via `StreamlingError::from` (not `streamling_with_context`)
                    // so a user-facing schema error (e.g. unsupported dtype) is recovered
                    // from the `DataFusionError::External` wrapper and stays user-facing.
                    // Otherwise `--validate` would misreport it as an internal failure.
                    .map_err(|e| {
                        streamling_core::error::StreamlingError::from(e).context(format!(
                            "{}: failed to build script transform",
                            ctx.format()
                        ))
                    })?;

                    let logical_plan = LogicalPlan::Extension(Extension {
                        node: Arc::new(wasm_node),
                    });

                    let pk_metadata_opt = pk_registry.track_primary_key_for_transform_or_sink(
                        &Some(script_transform.primary_key),
                        from.clone(),
                        reference_name.clone(),
                        logical_plan.schema().inner(),
                    )?;

                    let pk_columns = pk_metadata_opt
                        .map(|pk| pk.columns.clone())
                        .unwrap_or_default();

                    let wrapping_node = Arc::new(WrappingNode::new_with_non_null_cols(
                        logical_plan,
                        metric_key(&application_id, reference_name.as_str()),
                        pk_columns,
                        transform_telemetry.clone(),
                    ));

                    self.register_operator_for_side_outputs(
                        reference_name.as_str(),
                        wrapping_node.clone(),
                    );

                    let logical_plan_with_telemetry = LogicalPlan::Extension(Extension {
                        node: wrapping_node,
                    });

                    // also register this as a view in case another transform (e.g. SQL) refers to it
                    let view = ViewTable::new(logical_plan_with_telemetry.clone(), None);
                    session_manager.register_table(reference_name.as_str(), Arc::new(view))?;

                    if let Some(_existing_plan) =
                        pipeline_plans.insert(reference_name.clone(), logical_plan_with_telemetry)
                    {
                        streamling_user_bail!("{}: duplicate node name", ctx.format());
                    }
                }
                topology::Transform::plugin(plugin_transform) => {
                    let ctx = node_contexts
                        .get(&reference_name)
                        .expect("node context must exist");
                    let r#type = &plugin_transform.r#type;
                    let from = &plugin_transform.from;
                    let options = &plugin_transform.options;
                    let primary_key_opt = &plugin_transform.primary_key;
                    let batch_size = plugin_transform.batch_size.map(|s| s as usize);
                    let batch_flush_interval = parse_batch_flush_interval(
                        &plugin_transform.batch_flush_interval,
                        &ctx.format(),
                    )?;
                    let source_plan = pipeline_plans
                        .get(from.as_str())
                        .ok_or_else(|| {
                            streamling_user_err!("{}: source '{}' not found", ctx.format(), from)
                        })?
                        .clone();
                    let options = Self::convert_plugin_options(options.clone().unwrap_or_default());

                    let described = PartitionedPlugin::describe(
                        &app_config,
                        &reference_name,
                        r#type,
                        PluginKind::Transform,
                        Some(source_plan.schema().inner().clone()),
                        options.clone(),
                        plugin_transform.parallelism,
                        durable_tables.then(Default::default),
                    )
                    .map_err(|e| {
                        e.context(format!("{}: failed to describe plugin", ctx.format()))
                    })?;
                    let (transform_input, output_schema, instances) = match described {
                        Some(partitioned) => {
                            let own_key = primary_key_opt
                                .as_deref()
                                .map(|pk| {
                                    PrimaryKeyMetadata::from_str(
                                        pk,
                                        PrimaryKeySource::TopologyDefined,
                                        reference_name.clone(),
                                    )
                                    .columns
                                })
                                .unwrap_or_default();
                            // Read-only lookup: `propagate` would re-register
                            // the key under this node.
                            let upstream_key = pk_registry.get(from.as_str()).map(|m| m.columns);
                            let placement = partitioned.input_placement(
                                &own_key,
                                upstream_key.as_deref(),
                                source_plan.schema().inner(),
                            )?;
                            // The exchange goes below the rebatcher, as at the
                            // sink edge: rebatching after the split keeps each
                            // instance's batches whole.
                            let transform_input = wrap_with_rebatch(
                                wrap_with_repartition(
                                    source_plan,
                                    &placement,
                                    plugin_transform.parallelism,
                                    reference_name.clone(),
                                ),
                                batch_size,
                                batch_flush_interval,
                                reference_name.clone(),
                            );
                            partitioned_plugins.push(partitioned.clone());
                            (
                                transform_input,
                                partitioned
                                    .output_schema()
                                    .expect("a transform description has an output schema"),
                                PluginInstances::Partitioned(partitioned),
                            )
                        }
                        None => {
                            let transform_input = wrap_with_rebatch(
                                source_plan,
                                batch_size,
                                batch_flush_interval,
                                reference_name.clone(),
                            );
                            let initialized_plugin = create_transform_plugin(
                                &app_config,
                                reference_name.clone(), // name
                                r#type.clone(),         // plugin_type
                                options,
                                transform_input.schema().inner().clone(),
                                durable_tables,
                            )
                            .map_err(|e| {
                                e.context(format!("{}: failed to initialize plugin", ctx.format()))
                            })?;
                            let output_schema = initialized_plugin
                                .output_schema
                                .clone()
                                .expect("Transform plugin must have output schema");
                            let instance = initialized_plugin.instance(reference_name.clone());
                            // Register transform plugin under its reference name
                            plugins.insert(reference_name.clone(), initialized_plugin);
                            (
                                transform_input,
                                output_schema,
                                PluginInstances::Single(instance),
                            )
                        }
                    };
                    let output_schema =
                        Arc::new(DFSchema::try_from(output_schema.as_ref().clone())?);
                    let logical_plan = LogicalPlan::Extension(Extension {
                        node: Arc::new(PluginNode::new(
                            transform_input,
                            output_schema,
                            instances,
                            app_config.internal_buffer_size,
                            metric_key(&application_id, reference_name.as_str()),
                            shutdown_controller.scope_at(
                                format!("plugin-forwarders:{reference_name}"),
                                streamling_core::shutdown::DrainStage::PostPlugin,
                            ),
                        )),
                    });

                    let pk_metadata_opt = pk_registry.track_primary_key_for_transform_or_sink(
                        primary_key_opt,
                        from.clone(),
                        reference_name.clone(),
                        logical_plan.schema().inner(),
                    )?;

                    let pk_columns = pk_metadata_opt
                        .map(|pk| pk.columns.clone())
                        .unwrap_or_default();

                    let wrapping_node = Arc::new(WrappingNode::new_with_non_null_cols(
                        logical_plan,
                        metric_key(&application_id, reference_name.as_str()),
                        pk_columns,
                        transform_telemetry.clone(),
                    ));

                    self.register_operator_for_side_outputs(
                        reference_name.as_str(),
                        wrapping_node.clone(),
                    );

                    let logical_plan_with_telemetry = LogicalPlan::Extension(Extension {
                        node: wrapping_node,
                    });

                    // also register this as a view in case another transform (e.g. SQL) refers to it
                    let view = ViewTable::new(logical_plan_with_telemetry.clone(), None);
                    session_manager.register_table(reference_name.as_str(), Arc::new(view))?;

                    if let Some(_existing_plan) =
                        pipeline_plans.insert(reference_name.clone(), logical_plan_with_telemetry)
                    {
                        streamling_user_bail!("{}: duplicate node name", ctx.format());
                    }
                }
            }
        }

        for (reference_name, sink) in pipeline_topology.sinks {
            let sink_telemetry = sink.telemetry().cloned();
            match sink {
                topology::Sink::webhook(webhook) => {
                    let from = &webhook.from;
                    let url = &webhook.url;
                    let one_row_per_request = webhook.one_row_per_request;
                    let payload_version = webhook.payload_version;
                    let skip_on_error = webhook.skip_on_error;
                    let primary_key_opt = &webhook.primary_key;
                    let (source_plan, source_schema) =
                        Self::find_plan_with_op(&pipeline_plans, from, &reference_name)?;

                    let headers = if let Some(secret_name) =
                        secret_name_to_resolve(webhook.secret_name.as_deref(), dry_run)
                    {
                        merge_secret_into_headers(
                            &reference_name,
                            secret_name,
                            webhook.headers.clone(),
                            &app_config.http_secret_header,
                            &app_config.http_secret_value,
                        )?
                    } else {
                        webhook.headers.clone()
                    };

                    let pk_metadata_opt = pk_registry.track_primary_key_for_transform_or_sink(
                        primary_key_opt,
                        from.clone(),
                        reference_name.clone(),
                        &source_schema,
                    )?;

                    let batch_flush_interval =
                        parse_batch_flush_interval(&webhook.batch_flush_interval, &reference_name)?;
                    let http_sink_provider = Arc::new(HttpTableProvider::new(
                        app_config.external_http_handler.clone(),
                        url.clone(),
                        headers,
                        one_row_per_request,
                        payload_version,
                        skip_on_error,
                        webhook.compact_decimals,
                        source_schema.clone(),
                        app_config.num_records_before_stop,
                        from.clone(),
                        metric_key(&application_id, reference_name.as_str()),
                        sink_telemetry.clone(),
                    ));
                    session_manager
                        .register_table(reference_name.as_str(), http_sink_provider.clone())?;
                    Self::update_source_to_sink_mapping(
                        &mut sources_to_sinks,
                        from.clone(),
                        source_plan,
                        SinkEntry::new(
                            reference_name.clone(),
                            http_sink_provider,
                            RebatchConfig::new(webhook.batch_size, batch_flush_interval),
                            // The payload carries a per-row op, so a receiver
                            // applying upserts and deletes needs every row of a
                            // key on one stream.
                            Placement::ByKey(pk_columns(&pk_metadata_opt)),
                            webhook.parallelism,
                        ),
                    );
                    checkpoint_sink_names.push(reference_name.clone());
                }
                topology::Sink::print(print_sink) => {
                    let from = &print_sink.from;
                    let sample_every = print_sink.sample_every;
                    let num_records_before_stop = print_sink.num_records_before_stop;
                    let primary_key_opt = &print_sink.primary_key;
                    let (source_plan, source_schema) =
                        Self::find_plan_with_op(&pipeline_plans, from, &reference_name)?;

                    pk_registry.track_primary_key_for_transform_or_sink(
                        primary_key_opt,
                        from.clone(),
                        reference_name.clone(),
                        &source_schema,
                    )?;

                    let batch_flush_interval = parse_batch_flush_interval(
                        &print_sink.batch_flush_interval,
                        &reference_name,
                    )?;
                    let print_sink_provider = Arc::new(PrintTableProvider::new(
                        sample_every.unwrap_or(app_config.print_sink.sample_every),
                        num_records_before_stop.or(app_config.num_records_before_stop),
                        source_schema.clone(),
                        metric_key(&application_id, reference_name.as_str()),
                        sink_telemetry.clone(),
                    ));
                    session_manager
                        .register_table(reference_name.as_str(), print_sink_provider.clone())?;
                    Self::update_source_to_sink_mapping(
                        &mut sources_to_sinks,
                        from.clone(),
                        source_plan,
                        SinkEntry::new(
                            reference_name.clone(),
                            print_sink_provider,
                            RebatchConfig::new(print_sink.batch_size, batch_flush_interval),
                            Placement::RoundRobin,
                            print_sink.parallelism,
                        ),
                    );
                    checkpoint_sink_names.push(reference_name.clone());
                }
                topology::Sink::blackhole(blackhole) => {
                    let from = &blackhole.from;
                    let primary_key_opt = &blackhole.primary_key;
                    let (source_plan, source_schema) =
                        Self::find_plan_and_schema(&pipeline_plans, from.as_str())?;

                    pk_registry.track_primary_key_for_transform_or_sink(
                        primary_key_opt,
                        from.clone(),
                        reference_name.clone(),
                        &source_schema,
                    )?;

                    let batch_flush_interval = parse_batch_flush_interval(
                        &blackhole.batch_flush_interval,
                        &reference_name,
                    )?;
                    let blackhole_sink_provider = Arc::new(BlackholeTableProvider::new(
                        source_schema.clone(),
                        app_config.num_records_before_stop,
                        metric_key(&application_id, reference_name.as_str()),
                        sink_telemetry.clone(),
                    ));
                    session_manager
                        .register_table(reference_name.as_str(), blackhole_sink_provider.clone())?;
                    Self::update_source_to_sink_mapping(
                        &mut sources_to_sinks,
                        from.clone(),
                        source_plan,
                        SinkEntry::new(
                            reference_name.clone(),
                            blackhole_sink_provider,
                            RebatchConfig::new(blackhole.batch_size, batch_flush_interval),
                            Placement::RoundRobin,
                            blackhole.parallelism,
                        ),
                    );
                    checkpoint_sink_names.push(reference_name.clone());
                }
                topology::Sink::postgres(postgres) => {
                    let from = &postgres.from;
                    let table = &postgres.table;
                    let schema = &postgres.schema;
                    let batch_flush_interval = &postgres.batch_flush_interval;
                    let batch_size = postgres.batch_size;
                    let primary_key_opt = &postgres.primary_key;
                    let on_conflict = &postgres.on_conflict;
                    let (source_plan, source_schema) =
                        Self::find_plan_with_op(&pipeline_plans, from, &reference_name)?;
                    let (update_where, dedup_version_column) = apply_conditional_upsert_column(
                        postgres.update_where.as_ref(),
                        postgres.conditional_upsert_column.as_deref(),
                        &source_schema,
                        &reference_name,
                    )?;
                    if let Some(column) = &postgres.conditional_upsert_column {
                        info!(
                            "postgres sink '{}': conditional_upsert_column '{}' {}",
                            reference_name,
                            column,
                            if dedup_version_column.is_some() {
                                "applies"
                            } else {
                                "is not in the sink input and has no effect"
                            }
                        );
                    }

                    let pk_metadata_opt = pk_registry.track_primary_key_for_transform_or_sink(
                        primary_key_opt,
                        from.clone(),
                        reference_name.clone(),
                        &source_schema,
                    )?;

                    if durable_tables && pk_columns(&pk_metadata_opt).is_empty() {
                        streamling_user_bail!(
                            "sink '{}' needs a primary_key to be replayed with tables on a durable backend",
                            reference_name
                        );
                    }
                    if let Some(uw) = &update_where {
                        validate_update_where(uw, &source_schema, &reference_name)?;
                    }
                    if postgres.native_arrays {
                        streamling_core::utils::pg::validate_native_arrays(
                            &source_schema,
                            &reference_name,
                        )?;
                    }

                    validate_sink_decimal_arb(
                        &source_schema,
                        streamling_common::types::decimal_arb_capability::ConnectorKind::Postgres,
                        None,
                        &reference_name,
                    )?;

                    // Per-sink connection: two postgres sinks in one pipeline can
                    // target two different databases (STRM-6516). Falls back to the
                    // global postgres_sink block when no per-sink keys are set.
                    let postgres_config = app_config.postgres_sink_for(&reference_name);
                    info!(
                        "postgres sink '{}' resolved connection {:?}",
                        reference_name, postgres_config
                    );

                    let postgres_sink_provider = Arc::new(
                        PostgresSinkTableProvider::new(
                            metric_key(&application_id, reference_name.as_str()),
                            source_schema.clone(),
                            postgres_config.clone(),
                            table.clone(),
                            schema.clone(),
                            app_config.num_records_before_stop,
                            pk_metadata_opt.as_ref().map(|pk| pk.to_str()),
                            on_conflict.clone(),
                            update_where,
                            false, // append_only_mode (normal Postgres sink)
                            false, // checkpoint_truncation (disabled for normal sink)
                            postgres.deduplicate,
                            PgTypeOptions {
                                compact_decimals: postgres.compact_decimals,
                                native_arrays: postgres.native_arrays,
                            },
                            reference_name.clone(),
                            postgres.parallelism,
                            sink_telemetry.clone(),
                        )
                        .with_dedup_version_column(dedup_version_column),
                    );

                    session_manager
                        .register_table(reference_name.as_str(), postgres_sink_provider.clone())?;
                    let raw_batch_flush_interval =
                        parse_batch_flush_interval(batch_flush_interval, &reference_name)?;
                    // Apply Postgres-sink app_config defaults so the rebatcher
                    // always has a concrete batch_size/interval regardless of
                    // whether the topology supplied them.
                    let effective_batch_size =
                        Some(batch_size.unwrap_or(postgres_config.batch_size));
                    let effective_batch_flush_interval = Some(match raw_batch_flush_interval {
                        Some(d) => d,
                        None => humantime::parse_duration(&postgres_config.batch_flush_interval)
                            .streamling_with_context(|| {
                                format!(
                                    "invalid postgres batch_flush_interval '{}' resolved for sink '{}'",
                                    postgres_config.batch_flush_interval, reference_name
                                )
                            })?,
                    });
                    Self::update_source_to_sink_mapping(
                        &mut sources_to_sinks,
                        from.clone(),
                        source_plan,
                        SinkEntry::new(
                            reference_name.clone(),
                            postgres_sink_provider,
                            RebatchConfig::new(
                                effective_batch_size,
                                effective_batch_flush_interval,
                            ),
                            Placement::ByKey(pk_columns(&pk_metadata_opt)),
                            postgres.parallelism,
                        ),
                    );
                    checkpoint_sink_names.push(reference_name.clone());
                }
                // Same as Postgres, but includes creating triggers for aggregations
                topology::Sink::postgres_aggregate(postgres) => {
                    let ctx = node_contexts
                        .get(&reference_name)
                        .expect("node context must exist");
                    let from = &postgres.from;
                    let landing_table = &postgres.landing_table;
                    let schema = &postgres.schema;
                    let batch_flush_interval = &postgres.batch_flush_interval;
                    let batch_size = postgres.batch_size;
                    let primary_key_opt = &postgres.primary_key;
                    let (source_plan, source_schema) =
                        Self::find_plan_with_op(&pipeline_plans, from, &reference_name)?;

                    let pk_metadata_opt = pk_registry.track_primary_key_for_transform_or_sink(
                        primary_key_opt,
                        from.clone(),
                        reference_name.clone(),
                        &source_schema,
                    )?;

                    let primary_key =
                        pk_metadata_opt
                            .as_ref()
                            .map(|pk| pk.to_str())
                            .ok_or_else(|| {
                                streamling_user_err!(
                                    "{}: primary key is required for Postgres aggregation sink",
                                    ctx.format()
                                )
                            })?;

                    let df_source_schema = DFSchema::try_from(source_schema.clone())
                        .streamling_with_context(|| {
                            format!(
                                "{}: failed to convert schema to DFSchema for sink",
                                ctx.format()
                            )
                        })?;

                    let pg_aggregator = PostgresAggregator::try_new(
                        &postgres.group_by,
                        &postgres.aggregate,
                        Arc::new(df_source_schema),
                        landing_table.clone(),
                        primary_key.clone(),
                        postgres.agg_table.clone(),
                        schema.clone(),
                    )
                    .streamling_with_context(|| {
                        format!("{}: failed to create PostgresAggregator", ctx.format())
                    })?;

                    // Per-sink connection, as for the plain postgres sink above.
                    let postgres_config = app_config.postgres_sink_for(&reference_name);
                    info!(
                        "postgres_aggregate sink '{}' resolved connection {:?}",
                        reference_name, postgres_config
                    );

                    if dry_run {
                        // Secrets are not resolved during dry-run (see
                        // secret_name_to_resolve), so there are no DB credentials
                        // to connect with. Still generate the DDL so aggregation
                        // config errors fail validation.
                        pg_aggregator.generate_target_table_sql()?;
                        pg_aggregator.generate_function_sql()?;
                        pg_aggregator.generate_trigger_statement_sql()?;
                    } else {
                        pg_aggregator
                            .create_trigger_and_tables(&postgres_config)
                            .await?;
                    }

                    validate_sink_decimal_arb(
                        &source_schema,
                        streamling_common::types::decimal_arb_capability::ConnectorKind::Postgres,
                        None,
                        &reference_name,
                    )?;

                    let postgres_sink_provider = Arc::new(PostgresSinkTableProvider::new(
                        metric_key(&application_id, reference_name.as_str()),
                        source_schema.clone(),
                        postgres_config.clone(),
                        landing_table.clone(),
                        schema.clone(),
                        app_config.num_records_before_stop,
                        Some(primary_key),
                        "update".to_string(),
                        None, // update_where (not applicable for aggregation sink)
                        true, // append_only_mode (aggregation sink)
                        true, // checkpoint_truncation (enabled for aggregation sink)
                        postgres.deduplicate,
                        PgTypeOptions::default(), // no type options on the aggregation sink
                        reference_name.clone(),
                        postgres.parallelism,
                        sink_telemetry.clone(),
                    ));

                    session_manager
                        .register_table(reference_name.as_str(), postgres_sink_provider.clone())?;
                    let raw_batch_flush_interval =
                        parse_batch_flush_interval(batch_flush_interval, &ctx.format())?;
                    // Apply Postgres-sink app_config defaults so the rebatcher
                    // always has a concrete batch_size/interval regardless of
                    // whether the topology supplied them.
                    let effective_batch_size =
                        Some(batch_size.unwrap_or(postgres_config.batch_size));
                    let effective_batch_flush_interval = Some(match raw_batch_flush_interval {
                        Some(d) => d,
                        None => humantime::parse_duration(&postgres_config.batch_flush_interval)
                            .streamling_with_context(|| {
                                format!(
                                    "invalid postgres batch_flush_interval '{}' resolved for sink '{}'",
                                    postgres_config.batch_flush_interval, reference_name
                                )
                            })?,
                    });
                    Self::update_source_to_sink_mapping(
                        &mut sources_to_sinks,
                        from.clone(),
                        source_plan,
                        SinkEntry::new(
                            reference_name.clone(),
                            postgres_sink_provider,
                            RebatchConfig::new(
                                effective_batch_size,
                                effective_batch_flush_interval,
                            ),
                            Placement::ByKey(pk_columns(&pk_metadata_opt)),
                            postgres.parallelism,
                        ),
                    );
                    checkpoint_sink_names.push(reference_name.clone());
                }
                topology::Sink::memory(memory_sink) => {
                    let from = &memory_sink.from;
                    let exclude_gs_op = memory_sink.exclude_gs_op;
                    let primary_key_opt = &memory_sink.primary_key;
                    let (source_plan, source_schema) =
                        Self::find_plan_and_schema(&pipeline_plans, from.as_str())?;

                    pk_registry.track_primary_key_for_transform_or_sink(
                        primary_key_opt,
                        from.clone(),
                        reference_name.clone(),
                        &source_schema,
                    )?;

                    let batch_flush_interval = parse_batch_flush_interval(
                        &memory_sink.batch_flush_interval,
                        &reference_name,
                    )?;
                    let memory_sink_provider = Arc::new(MemoryTableProvider::new_with_options(
                        source_schema.clone(),
                        app_config.num_records_before_stop,
                        reference_name.clone(), // reference_name for registry lookups
                        exclude_gs_op.unwrap_or(false),
                        metric_key(&application_id, reference_name.as_str()), // metric id
                        sink_telemetry.clone(),
                    ));
                    session_manager
                        .register_table(reference_name.as_str(), memory_sink_provider.clone())?;
                    Self::update_source_to_sink_mapping(
                        &mut sources_to_sinks,
                        from.clone(),
                        source_plan,
                        SinkEntry::new(
                            reference_name.clone(),
                            memory_sink_provider,
                            RebatchConfig::new(memory_sink.batch_size, batch_flush_interval),
                            Placement::RoundRobin,
                            memory_sink.parallelism,
                        ),
                    );
                    checkpoint_sink_names.push(reference_name.clone());
                }
                topology::Sink::kafka(kafka_sink) => {
                    let ctx = node_contexts
                        .get(&reference_name)
                        .expect("node context must exist");
                    let from = &kafka_sink.from;
                    let topic = &kafka_sink.topic;
                    let data_format = &kafka_sink.data_format;
                    let topic_partitions = kafka_sink.topic_partitions;
                    let primary_key_opt = &kafka_sink.primary_key;
                    let batch_size = kafka_sink.batch_size;
                    let batch_flush_interval = parse_batch_flush_interval(
                        &kafka_sink.batch_flush_interval,
                        &ctx.format(),
                    )?;
                    let batch_flush_interval_ms =
                        batch_flush_interval.map(|d| d.as_millis() as u64);
                    let (source_plan, source_schema) =
                        Self::find_plan_with_op(&pipeline_plans, from, &reference_name)?;

                    // STRM-6281: a Kafka sink without a usable primary key crashloops at
                    // runtime (`primary key column '' not found in batch`) or silently
                    // drops to round-robin partitioning with no compaction. Require a
                    // non-empty resolved key here — after Avro-schema discovery and
                    // primary-key propagation — so a key from the sink config, an upstream
                    // node, or the source's Avro schema all satisfy it.
                    let pk_metadata = pk_registry.require_primary_key_for_sink(
                        "kafka",
                        primary_key_opt,
                        from.clone(),
                        reference_name.clone(),
                        &source_schema,
                    )?;

                    let kafka_kind = match data_format.to_lowercase().as_str() {
                        "avro" => streamling_common::types::decimal_arb_capability::ConnectorKind::KafkaAvro { declared_bytes: None },
                        "json" => streamling_common::types::decimal_arb_capability::ConnectorKind::KafkaJson,
                        _ => streamling_common::types::decimal_arb_capability::ConnectorKind::KafkaJson,
                    };
                    validate_sink_decimal_arb(&source_schema, kafka_kind, None, &reference_name)?;
                    if matches!(
                        kafka_kind,
                        streamling_common::types::decimal_arb_capability::ConnectorKind::KafkaAvro { .. }
                    ) {
                        if kafka_sink.compact_decimals {
                            streamling_user_bail!(
                                "sink '{}': compact_decimals applies to data_format json only; an Avro decimal keeps the scale declared in its schema",
                                reference_name
                            );
                        }
                        if let Err(e) = streamling_common::formats::avro::to_avro(
                            topic,
                            source_schema.fields(),
                        ) {
                            streamling_user_bail!("sink '{}': {}", reference_name, e);
                        }
                    }

                    let kafka_sink_provider = Arc::new(KafkaSinkTableProvider::new(
                        metric_key(&application_id, reference_name.as_str()),
                        source_schema,
                        app_config.kafka_sink.clone(),
                        topic.clone(),
                        topic_partitions,
                        data_format.parse()?,
                        app_config.num_records_before_stop,
                        Some(pk_metadata.to_str()),
                        batch_size,
                        batch_flush_interval_ms,
                        kafka_sink.message_max_bytes,
                        kafka_sink.compression,
                        kafka_sink.deduplicate,
                        kafka_sink.compact_decimals,
                        sink_telemetry.clone(),
                    ));
                    session_manager
                        .register_table(reference_name.as_str(), kafka_sink_provider.clone())?;
                    // Kafka opts out of upstream rebatching: batch_size /
                    // batch_flush_interval already feed into the Kafka producer
                    // (batch.num.messages / linger.ms), which handles its own
                    // accumulation. Inserting a RebatchExec ahead of it would
                    // double-buffer the stream.
                    Self::update_source_to_sink_mapping(
                        &mut sources_to_sinks,
                        from.clone(),
                        source_plan,
                        SinkEntry::new(
                            reference_name.clone(),
                            kafka_sink_provider,
                            RebatchConfig::default(),
                            Placement::ByKey(pk_metadata.columns.clone()),
                            kafka_sink.parallelism,
                        ),
                    );
                    checkpoint_sink_names.push(reference_name.clone());
                }
                topology::Sink::clickhouse(clickhouse_sink) => {
                    let ctx = node_contexts
                        .get(&reference_name)
                        .expect("node context must exist");
                    let from = &clickhouse_sink.from;
                    let table = &clickhouse_sink.table;
                    let batch_flush_interval = &clickhouse_sink.batch_flush_interval;
                    let batch_size = clickhouse_sink.batch_size;
                    let (source_plan, source_schema) =
                        Self::find_plan_with_op(&pipeline_plans, from, &reference_name)?;

                    let pk_metadata_opt = pk_registry.track_primary_key_for_transform_or_sink(
                        &Some(clickhouse_sink.primary_key),
                        from.clone(),
                        reference_name.clone(),
                        &source_schema,
                    )?;

                    let raw_batch_flush_interval =
                        parse_batch_flush_interval(batch_flush_interval, &ctx.format())?;
                    // Apply ClickHouse-sink app_config defaults so the rebatcher
                    // always has a concrete batch_size/interval regardless of
                    // whether the topology supplied them.
                    let clickhouse_config = &app_config.clickhouse_sink;
                    let effective_batch_size = batch_size.unwrap_or(clickhouse_config.batch_size);
                    let effective_batch_flush_interval = Some(match raw_batch_flush_interval {
                        Some(d) => d,
                        // Already validated at AppConfig load, so this only
                        // fires if the config was constructed some other way.
                        None => clickhouse_config
                            .parsed_batch_flush_interval()
                            .map_err(|e| streamling_user_err!("{}: {e:#}", ctx.format()))?,
                    });
                    // A `schema_override` of `UInt256` / `Int256` on an
                    // integer-shaped decimal_arb column is the operator pinning
                    // its native type; the validator has to see it as the hint
                    // it is, or it rejects a column the sink would carry.
                    let validated_schema =
                        streamling_connectors::table_providers::clickhouse::ClickHouseClient::apply_native_int_overrides(
                            &source_schema,
                            clickhouse_sink.schema_override.as_ref(),
                        );
                    // `compact_decimals` re-declares wide decimal_arb columns
                    // as Decimal(76, s); validate what the sink will write.
                    let validated_schema = if clickhouse_sink.compact_decimals {
                        streamling_connectors::table_providers::clickhouse::ClickHouseClient::cap_wide_decimal_arb(
                            &validated_schema,
                            app_config.clickhouse_sink.connection.columns.as_deref(),
                        )?
                    } else {
                        validated_schema
                    };
                    validate_sink_decimal_arb(
                        &validated_schema,
                        streamling_common::types::decimal_arb_capability::ConnectorKind::ClickHouse,
                        app_config.clickhouse_sink.connection.columns.as_deref(),
                        &reference_name,
                    )?;
                    let clickhouse_sink_provider = Arc::new(ClickHouseTableProvider::new_sink(
                        metric_key(&application_id, reference_name.as_str()),
                        table.as_str(),
                        clickhouse_config.connection.clone(),
                        app_config.num_records_before_stop,
                        pk_metadata_opt
                            .as_ref()
                            .map(|pk| pk.to_str())
                            .unwrap_or_default(),
                        clickhouse_sink.append_only_mode,
                        clickhouse_sink.deduplicate,
                        clickhouse_sink.version_column_name.clone(),
                        clickhouse_sink.schema_override.clone(),
                        clickhouse_sink.compression,
                        clickhouse_sink.compression_level,
                        clickhouse_sink.compact_decimals,
                        reference_name.clone(),
                        sink_telemetry.clone(),
                    )?);
                    session_manager.register_table(
                        reference_name.as_str(),
                        clickhouse_sink_provider.clone(),
                    )?;
                    Self::update_source_to_sink_mapping(
                        &mut sources_to_sinks,
                        from.clone(),
                        source_plan,
                        SinkEntry::new(
                            reference_name.clone(),
                            clickhouse_sink_provider,
                            RebatchConfig::new(
                                Some(effective_batch_size),
                                effective_batch_flush_interval,
                            ),
                            Placement::ByKey(pk_columns(&pk_metadata_opt)),
                            clickhouse_sink.parallelism,
                        ),
                    );
                    checkpoint_sink_names.push(reference_name.clone());
                }
                topology::Sink::plugin(plugin_sink) => {
                    let ctx = node_contexts
                        .get(&reference_name)
                        .expect("node context must exist");
                    let from = &plugin_sink.from;
                    let r#type = &plugin_sink.r#type;
                    let options = &plugin_sink.options;
                    let primary_key_opt = &plugin_sink.primary_key;
                    let (source_plan, source_schema) =
                        Self::find_plan_and_schema(&pipeline_plans, from.as_str())?;

                    let pk_metadata_opt = pk_registry.track_primary_key_for_transform_or_sink(
                        primary_key_opt,
                        from.clone(),
                        reference_name.clone(),
                        &source_schema,
                    )?;

                    validate_sink_decimal_arb(
                        &source_schema,
                        streamling_common::types::decimal_arb_capability::ConnectorKind::Plugin,
                        None,
                        &reference_name,
                    )?;

                    let mut plugin_opts = options.clone().unwrap_or_default();
                    if let Some(pk) = primary_key_opt {
                        plugin_opts.insert(
                            "primary_key".to_string(),
                            serde_yaml::Value::String(pk.clone()),
                        );
                    }
                    let plugin_opts = Self::convert_plugin_options(plugin_opts);

                    let described = PartitionedPlugin::describe(
                        &app_config,
                        &reference_name,
                        r#type,
                        PluginKind::Sink,
                        Some(source_schema.clone()),
                        plugin_opts.clone(),
                        plugin_sink.parallelism,
                        None,
                    )
                    .map_err(|e| {
                        e.context(format!("{}: failed to describe plugin", ctx.format()))
                    })?;
                    let (instances, placement, parallelism) = match described {
                        // One instance per write stream, created when the sink
                        // is planned against its input's width.
                        Some(partitioned) => {
                            // A sink's key is tracked against its input, so
                            // there is no upstream key to fall back to.
                            let placement = partitioned.input_placement(
                                &pk_columns(&pk_metadata_opt),
                                None,
                                &source_schema,
                            )?;
                            partitioned_plugins.push(partitioned.clone());
                            (
                                PluginInstances::Partitioned(partitioned),
                                placement,
                                plugin_sink.parallelism,
                            )
                        }
                        None => {
                            let initialized_plugin = create_sink_plugin(
                                &app_config,
                                reference_name.clone(), // name
                                r#type.clone(),         // plugin_type
                                plugin_opts,
                                source_schema.clone(),
                            )
                            .map_err(|e| {
                                e.context(format!("{}: failed to initialize plugin", ctx.format()))
                            })?;
                            let instance = initialized_plugin.instance(reference_name.clone());
                            // Register sink plugin under its reference name for lifecycle management
                            plugins.insert(reference_name.clone(), initialized_plugin);
                            // One instance serves every stream, so its input is
                            // narrowed to one stream — and in a fan-out, so is
                            // every sibling's.
                            (PluginInstances::Single(instance), Placement::Single, None)
                        }
                    };
                    let batch_flush_interval = parse_batch_flush_interval(
                        &plugin_sink.batch_flush_interval,
                        &ctx.format(),
                    )?;
                    let plugin_sink_provider = Arc::new(PluginSinkProvider::new(
                        source_schema.clone(),
                        instances,
                        app_config.num_records_before_stop,
                        metric_key(&application_id, reference_name.as_str()),
                        sink_telemetry.clone(),
                        shutdown_controller.scope_at(
                            format!("plugin-forwarders:{reference_name}"),
                            streamling_core::shutdown::DrainStage::PostPlugin,
                        ),
                    ));

                    session_manager
                        .register_table(reference_name.as_str(), plugin_sink_provider.clone())?;
                    Self::update_source_to_sink_mapping(
                        &mut sources_to_sinks,
                        from.clone(),
                        source_plan,
                        SinkEntry::new(
                            reference_name.clone(),
                            plugin_sink_provider,
                            RebatchConfig::new(plugin_sink.batch_size, batch_flush_interval),
                            placement,
                            parallelism,
                        ),
                    );
                    checkpoint_sink_names.push(reference_name.clone());
                }
            }
        }

        init_node_registry(node_contexts);

        // Seed each non-sink node's elapsed_compute series only now: plugin
        // construction above merged plugin-declared identity labels
        // (`merge_metadata_tags`), so the seeded samples land on the final
        // label set instead of an orphan pre-merge series.
        get_metrics_recorder().seed_elapsed_compute_series();

        // Every sink and table: what feeds it, and what it is.
        let mut queries: Vec<(String, LogicalPlan)> = Vec::new();
        let mut sinks_of_queries: Vec<(String, Vec<String>)> = Vec::new();
        // A plain `for` loop, NOT `.for_each`: plan-build failures below must
        // propagate as typed, contextualized errors via `?` — inside a
        // closure they could only unwrap, panicking the run loop on a
        // sink/source schema mismatch instead of failing it.
        for (producer_name, (source_plan, mut sinks)) in sources_to_sinks.into_iter() {
            let future_name = sinks
                .iter()
                .map(|e| e.name.as_str())
                .collect::<Vec<&str>>()
                .join(", ");
            // Captured for the sink-completion signal below: one entry per
            // sink driven by this future (a fan-out future drives several).
            let sink_names: Vec<String> = sinks.iter().map(|e| e.name.clone()).collect();
            let sink_plan = if sinks.len() > 1 {
                // Fan-out: each sink gets its own RebatchExec injected by
                // the MultiSinkExtensionPlanner, so the raw source_plan
                // flows into MultiSinkLogicalNode without any upstream
                // wrapping. Per-sink configs live on MultiSinkEntry.
                //
                // The one thing that *must* be decided upstream is the
                // partitioning: the sinks share one input, so they share one
                // exchange, and it can only be keyed one way.
                let partitioned_plan =
                    wrap_multi_sink_with_repartition(source_plan, &sinks, future_name.as_str());
                let entries: Vec<MultiSinkEntry> = sinks
                    .into_iter()
                    .map(|e| MultiSinkEntry {
                        name: e.name,
                        rebatch_config: e.rebatch_config,
                    })
                    .collect();
                // The map key is the producer's `from` reference name; its
                // metric_key is the BroadcastStream's upstream_metadata_id so
                // per-sink blocked-send is attributed to the producer node.
                let upstream_metadata_id: Option<Arc<str>> = Some(Arc::from(metric_key(
                    &application_id,
                    producer_name.as_str(),
                )));
                LogicalPlan::Extension(Extension {
                    node: Arc::new(MultiSinkLogicalNode::new(
                        partitioned_plan,
                        entries,
                        upstream_metadata_id,
                        shutdown_controller.scope(format!("multi-sink:{future_name}")),
                    )),
                })
            } else {
                // Single sink: wrap once at the logical level with this
                // sink's config, then insert_into.
                let entry = sinks.remove(0);
                // The exchange goes *below* the rebatcher: rebatching after
                // the split keeps each write stream's batches whole, where
                // splitting a rebatched batch would re-fragment it.
                let partitioned_plan = wrap_with_repartition(
                    source_plan,
                    &entry.placement,
                    entry.parallelism,
                    entry.name.clone(),
                );
                let rebatched_plan = wrap_with_rebatch(
                    partitioned_plan,
                    entry.rebatch_config.batch_size.map(|s| s as usize),
                    entry.rebatch_config.batch_flush_interval,
                    entry.name.clone(),
                );
                LogicalPlanBuilder::insert_into(
                    rebatched_plan,
                    entry.name.as_str(),
                    provider_as_source(entry.provider.clone()),
                    InsertOp::Append,
                )
                .and_then(|b| b.build())
                .map_err(|e| {
                    streamling_err!(
                        "failed to build insert plan for sink [{}]: {}",
                        entry.name,
                        e
                    )
                })?
            };

            queries.push((format!("sink [{future_name}]"), sink_plan));
            sinks_of_queries.push((future_name, sink_names));
        }
        for (table_name, table_plan) in &table_drivers {
            queries.push((format!("table [{table_name}]"), table_plan.clone()));
        }

        // Planned here rather than inside the futures: physical
        // planning creates partitioned plugins' instances (one per
        // stream, once the widths are known), and every instance must be
        // in `plugin_set` below so teardown terminates and drains it —
        // dry runs included. Planning also catches type coercion and
        // other SQL errors that only manifest at physical planning time.
        // Besides, the coordinator must know of every source before the first
        // one ends.
        let mut plans = session_manager.plan_pipeline(&queries).await?;
        if dry_run {
            plans.clear();
        } else {
            // Start every table store before data starts flowing.
            for store in &table_stores {
                store.start().await?;
            }
        }
        let mut plans = plans.into_iter();
        for ((future_name, sink_names), (physical_plan, task_ctx)) in
            sinks_of_queries.into_iter().zip(plans.by_ref())
        {
            info!(
                "Pipeline physical plan:\n{}",
                displayable(physical_plan.as_ref()).indent(true)
            );
            let checkpoint_control = checkpoint_control.clone();
            let sink_future = async move {
                let result = drain_physical_plan(physical_plan, task_ctx).await;
                match &result {
                    Ok(_) => {
                        // The sink has SUCCESSFULLY drained its input and
                        // will not ack any further checkpoint epochs. Tell
                        // the coordinator so it drops these sinks from the
                        // expected-ack set and can finalize in-flight
                        // epochs the remaining live sinks already acked,
                        // instead of blocking on a sink that is gone (the
                        // multi-source completion case).
                        for sink_name in &sink_names {
                            checkpoint_control.sink_completed(sink_name);
                        }
                    }
                    Err(err) => {
                        // A FAILED sink must NOT be deregistered: its
                        // missing acks are the coordinator's only signal
                        // that the epochs it touched are not durable.
                        // Removing it would let those epochs (including
                        // the terminal one) finalize as if the data had
                        // been written. The pipeline is failing anyway —
                        // let the epochs stall and the error propagate. The
                        // sources must not wait for them, though.
                        error!(
                            "Sink future [{}] completed with error: {}",
                            future_name, err
                        );
                        for sink_name in &sink_names {
                            checkpoint_control.sink_failed(sink_name);
                        }
                    }
                }
                result.map(|_batches| ())
            };
            sink_futures.push(Box::pin(sink_future));
        }
        for ((table_name, _), (physical_plan, task_ctx)) in table_drivers.into_iter().zip(plans) {
            let metric_metadata_id = metric_key(&application_id, &table_name);
            sink_futures.push(Box::pin(streamling_core::table::driver::run(
                physical_plan,
                task_ctx,
                table_name,
                metric_metadata_id,
                checkpoint_control.clone(),
                Arc::clone(&table_scope),
            )));
        }
        process_startup.end_phase(startup::PLAN, plan_at);

        // Start checkpoint coordinator only if not in dry_run mode
        if !dry_run {
            checkpoint_coordinator.start(
                self.app_config.checkpoint_interval_sec,
                checkpoint_sink_names,
            );
        }

        // One top-level shutdown trigger. On SIGTERM/SIGINT it flips the shared
        // signal (sources drain front-to-back) and arms the watchdog. This
        // replaces the per-component signal handlers (notably the plugin
        // watcher that used to kill plugins first, inverting the drain order).
        // `interrupted_by_signal` records that the drain was signal-initiated:
        // the shared shutdown flag can't tell, since a bounded plugin source
        // also flips it when its range completes naturally.
        let interrupted_by_signal = Arc::new(std::sync::atomic::AtomicBool::new(false));
        if !dry_run {
            let interrupted_by_signal = interrupted_by_signal.clone();
            // The trigger task itself: it initiates the drain, so it cannot be
            // tracked by it. Exits right after flipping the signal.
            #[allow(clippy::disallowed_methods)]
            tokio::spawn(async move {
                Self::wait_for_shutdown_signal().await;
                info!("Shutdown signal received; draining pipeline front-to-back");
                interrupted_by_signal.store(true, std::sync::atomic::Ordering::SeqCst);
                streamling_core::shutdown::request_shutdown();
                Self::arm_shutdown_watchdog(Self::shutdown_budget());
            });

            // Host-runtime liveness canary: this task touches a timestamp
            // twice a second and a plain OS thread watches the touch's age.
            // If every host tokio worker parks (a plugin UDF making a
            // blocking call, or a legacy shared-runtime plugin wedging
            // inside a hook), the age grows and the monitor says so —
            // turning "is the host runtime starved?" into a measurement.
            // Detached on purpose: it must keep observing THROUGH the drain,
            // so it cannot be tracked (and cancelled) by it; it dies with
            // the runtime.
            #[allow(clippy::disallowed_methods)]
            tokio::spawn(async {
                loop {
                    streamling_core::plugin::diagnostics::touch_canary();
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            });
            Self::spawn_canary_monitor();
        }

        // Plugin dispatchers run as detached tasks; their execution futures are
        // join wrappers. We keep them in a set so that AFTER the sinks drain we
        // can send Terminate and AWAIT the dispatchers finishing their flush,
        // rather than dropping them and letting the runtime cancel them
        // mid-flush at process exit (the job-mode tail-loss bug). Each future
        // carries its plugin id so a drain overrun can name the dispatcher(s)
        // still wedged instead of just counting them.
        type NamedPluginFuture = std::pin::Pin<
            Box<dyn std::future::Future<Output = (String, std::result::Result<(), String>)> + Send>,
        >;
        // Every instance exists by now: single-stream plugins were created
        // while the topology was built, partition instances while the sinks
        // were planned. Each is keyed by its own instance key.
        let plugin_futures: Vec<(String, ExecutionFuture)> = plugins
            .into_iter()
            .map(|(plugin_id, p)| (plugin_id, p.execution_future))
            .chain(
                partitioned_plugins
                    .iter()
                    .flat_map(|plugin| plugin.take_execution_futures()),
            )
            .collect();
        let mut pending_plugins: std::collections::BTreeSet<String> = plugin_futures
            .iter()
            .map(|(plugin_id, _)| plugin_id.clone())
            .collect();
        let mut plugin_set: futures::stream::FuturesUnordered<NamedPluginFuture> = plugin_futures
            .into_iter()
            .map(|(plugin_id, fut)| Box::pin(async move { (plugin_id, fut.await) }) as _)
            .collect();

        process_startup.end_total();

        // Drive to completion. The terminal condition is "all sinks drained"
        // (every source ended its stream, via bounded completion or shutdown).
        // A plugin dispatcher exiting on its own is NOT terminal unless it
        // errored — otherwise we would drop in-flight sink work and lose the
        // tail, exactly the previous behaviour.
        // The sinks are driven individually (not try_join_all): a failing sink
        // must not CANCEL its siblings mid-flush — dropping their futures would
        // abort in-flight writes and re-widen the very tail-loss window this
        // change closes. Instead, the first failure triggers the same graceful
        // drain as SIGTERM (sources stop, streams end, the remaining sinks
        // finish flushing — all bounded by the watchdog), and the error is
        // propagated once every sink has wound down. No epoch a failed sink
        // touched is ever acked, so at-least-once is preserved either way.
        let app_result: Result<()> = {
            use futures::StreamExt as _;
            let mut sink_set: futures::stream::FuturesUnordered<_> =
                sink_futures.into_iter().collect();
            let mut first_error: Option<streamling_core::error::StreamlingError> = None;
            let fail_drain = |err: streamling_core::error::StreamlingError,
                              first_error: &mut Option<
                streamling_core::error::StreamlingError,
            >| {
                if first_error.is_none() {
                    if !dry_run {
                        warn!(
                            "Pipeline component failed; draining remaining sinks before exit: {}",
                            err
                        );
                        streamling_core::shutdown::request_shutdown();
                        Self::arm_shutdown_watchdog(Self::shutdown_budget());
                    }
                    *first_error = Some(err);
                }
            };
            while !sink_set.is_empty() {
                tokio::select! {
                    error = checkpoint_control.table_failure(), if first_error.is_none() => {
                        fail_drain(streamling_err!("table checkpoint failed: {error}"), &mut first_error);
                    }
                    Some(sink_res) = sink_set.next() => {
                        if let Err(e) = sink_res {
                            debug!("A sink future completed with error");
                            fail_drain(e.into(), &mut first_error);
                        }
                    }
                    Some((plugin_id, plugin_res)) = plugin_set.next() => {
                        pending_plugins.remove(&plugin_id);
                        match plugin_res {
                            Ok(()) => {
                                debug!(
                                    "Plugin '{}' completed; continuing to drain sinks",
                                    plugin_id
                                );
                            }
                            Err(msg) => {
                                fail_drain(
                                    streamling_err!("Plugin '{}' error: {}", plugin_id, msg),
                                    &mut first_error,
                                );
                            }
                        }
                    }
                }
            }
            match first_error {
                None => Ok(()),
                Some(e) => Err(e),
            }
        };
        // Snapshot once the sinks have drained: a signal landing during
        // teardown, after every source already finished its range, must not
        // turn a completed job into a failure.
        let interrupted_by_signal = interrupted_by_signal.load(std::sync::atomic::Ordering::SeqCst);

        // Teardown. Everything below is bounded by a single deadline shared
        // with the watchdog: arming is idempotent and returns the deadline of
        // the FIRST arming (SIGTERM time, if one arrived), so after a long
        // drain the bounded waits below correctly see less time remaining
        // instead of overrunning into the hard exit. A 2s margin keeps these
        // waits expiring before the watchdog fires. Dry runs never arm the
        // watchdog (there is nothing to drain).
        let deadline = if dry_run {
            std::time::Instant::now() + Self::shutdown_budget()
        } else {
            let watchdog_deadline = Self::arm_shutdown_watchdog(Self::shutdown_budget());
            watchdog_deadline
                .checked_sub(Duration::from_secs(2))
                .unwrap_or(watchdog_deadline)
        };
        let remaining = || deadline.saturating_duration_since(std::time::Instant::now());
        if !dry_run {
            // The sinks drained. Before tearing anything down, wait (bounded)
            // for the terminal checkpoint to finalize so the tail is durably
            // checkpointed and its Finalizer reaches components that commit on
            // it. No-op in the streaming case where no terminal checkpoint was
            // begun, and skipped on error (none will arrive).
            if app_result.is_ok()
                && timeout(remaining(), async {
                    tokio::select! {
                        _ = checkpoint_control.await_terminal_finalized() => {}
                        _ = checkpoint_control.table_failure() => {}
                    }
                })
                .await
                .is_err()
            {
                warn!(
                    "Terminal checkpoint did not finalize within budget; proceeding with shutdown"
                );
            }
            // Ensure sources observe shutdown even on a clean job-mode completion
            // (so any lingering helper tasks — lag reporters — wind down).
            streamling_core::shutdown::request_shutdown();
            // Drain the controller's data-path scopes (cancel + await tracked
            // helper tasks, front-to-back, each bounded by a slice of the
            // remaining budget). Wedged tasks are logged and left to the
            // watchdog — never aborted. PostPlugin scopes (plugin ack/metrics
            // forwarders) are NOT touched here: they serve the plugin
            // dispatchers' flush below and drain right before the coordinator
            // stops.
            shutdown_controller
                .drain(
                    streamling_core::shutdown::controller::DrainStage::DataPath,
                    Some(deadline),
                )
                .await;
        }

        // Issue SourceComplete to plugin sources so the checkpoint channels are
        // fully cleaned up when the plugins terminate.
        {
            use streamling_core::checkpoints::channels::send as checkpoint_send;
            use streamling_core::checkpoints::checkpoint_management::CheckpointMessage;

            for (source_name, source) in &pipeline_topology.sources {
                if let topology::Source::plugin(_) = source {
                    let _ = checkpoint_send(
                        source_name.as_str(),
                        CheckpointMessage::SourceComplete(source_name.clone()),
                    );
                }
            }
        }

        shutdown_plugin_side_outputs();

        // Terminate plugins, then AWAIT their dispatchers finishing their drain
        // (bounded) so the last buffered batches are flushed durably before the
        // runtime is dropped. This is the fix for the plugin/pubsub tail loss.
        // The whole plugin phase (Terminate sends plus the dispatcher drain)
        // is bounded by the global plugin drain budget
        // (STREAMLING__PLUGIN_DRAIN_BUDGET_SECS, default 60s — §5.4 Q2),
        // additionally capped by the watchdog's remaining time so it can
        // never outlive the hard exit. Under the fast-exit drain policy the
        // flush wait is further capped: plugins still get a real chance to
        // flush, but a slow one is left behind (its unacked checkpoints keep
        // the replayed tail covering it) instead of holding the exit.
        const FAST_EXIT_PLUGIN_FLUSH_CAP: Duration = Duration::from_secs(5);
        let configured_plugin_budget = if drain_on_shutdown {
            streamling_core::shutdown::plugin_drain_budget()
        } else {
            streamling_core::shutdown::plugin_drain_budget().min(FAST_EXIT_PLUGIN_FLUSH_CAP)
        };
        let plugin_budget = remaining().min(configured_plugin_budget);
        let terminate = terminate_all_plugins(plugin_budget);
        // A plugin error surfacing HERE can, by construction, surface nowhere
        // else: a failed dispatcher holds its error until Terminate arrives
        // (the drain-discard contract), and Terminate is only sent during
        // this teardown — after the run loop computed `app_result`. The
        // failure is real (the plugin dropped data on the way out; its epochs
        // were never acked, so the tail replays on restart), so it must reach
        // the exit code exactly like an engine sink failing during a drain
        // does — otherwise the two chaos twins disagree: a wedged engine sink
        // exits 1 while the identical wedged PLUGIN sink exits 0.
        let mut teardown_plugin_error: Option<streamling_core::error::StreamlingError> = None;
        if plugin_set.is_empty() {
            terminate.await;
        } else {
            use futures::StreamExt as _;
            let pending = &mut pending_plugins;
            let first_error = &mut teardown_plugin_error;
            let drain = async {
                while let Some((plugin_id, res)) = plugin_set.next().await {
                    pending.remove(&plugin_id);
                    match res {
                        Ok(()) => debug!("Plugin '{}' dispatcher drained", plugin_id),
                        Err(msg) => {
                            warn!(
                                "Plugin '{}' exited with error during drain: {}",
                                plugin_id, msg
                            );
                            if first_error.is_none() {
                                *first_error = Some(streamling_err!(
                                    "Plugin '{}' failed during drain (its unflushed tail replays on restart): {}",
                                    plugin_id,
                                    msg
                                ));
                            }
                        }
                    }
                }
            };
            // Bound first, match second: the drain future borrows
            // `teardown_plugin_error` (via `first_error`), and the Err arm
            // below writes to it — the future must be dropped before the arm
            // runs, which a match on the awaited result guarantees.
            let drain = futures::future::join(terminate, drain);
            let drained = timeout(plugin_budget.min(remaining()), drain).await;
            match drained {
                Ok(_) => info!("All plugin dispatchers drained cleanly"),
                Err(_) => {
                    let culprits =
                        streamling_core::plugin::diagnostics::describe_pending(&pending_plugins);
                    warn!(
                        "Plugin drain exceeded the shutdown budget; dispatcher(s) that may not have flushed: {}",
                        culprits
                    );
                    // Make the giveup visible on the metrics channel too —
                    // exit codes reach a Job controller, but a fleet is
                    // monitored through metrics, and without this series a
                    // shutdown that lost its tail looked purely successful.
                    // main()'s final force_flush exports it before exit.
                    streamling_core::telemetry::recorder::get_control_plane_metrics_recorder(
                        "shutdown",
                    )
                    .record_count(
                        "shutdown_unflushed_plugin_dispatchers",
                        pending_plugins.len() as u64,
                    );
                    // Under the drain policy an unflushed dispatcher is a
                    // broken contract, and exit 0 is the strongest possible
                    // claim that it flushed — a Job controller would record
                    // the unflushed sink as success. Propagate the decision
                    // this warning already states to the exit code. Under
                    // fast-exit, leaving a slow plugin behind is the policy
                    // working as designed (its unacked checkpoints keep the
                    // replayed tail covering it), so the exit stays clean.
                    if drain_on_shutdown && teardown_plugin_error.is_none() {
                        teardown_plugin_error = Some(streamling_err!(
                            "Plugin drain exceeded the shutdown budget; dispatcher(s) that may not have flushed: {} (their unflushed tails replay on restart)",
                            culprits
                        ));
                    }
                }
            }
        }

        // The plugin dispatchers have drained: their channels are closed, so
        // the PostPlugin scopes (ack/metrics forwarders) can now wind down —
        // after the flush they serve, before the coordinator they feed stops.
        shutdown_controller
            .drain(
                streamling_core::shutdown::controller::DrainStage::PostPlugin,
                Some(std::time::Instant::now() + remaining()),
            )
            .await;

        // Stop the checkpoint coordinator only if it was started (not dry_run).
        if !dry_run {
            match timeout(remaining(), checkpoint_coordinator.stop()).await {
                Ok(_) => {}
                Err(_) => {
                    warn!("Checkpoint coordinator stop timed out; continuing anyway");
                }
            }
        }

        app_result?;
        if let Some(tables) = checkpoint_control.tables() {
            let epoch = tables.epoch()?;
            if checkpoint_control.is_terminal_finalized() {
                info!("The tables hold every row, at checkpoint {epoch}");
            } else if tables.is_closed() || interrupted_by_signal {
                info!("The tables stay at checkpoint {epoch}; a restart replays the rows after it");
            } else {
                return Err(streamling_err!(
                    "table checkpoint did not finalize before shutdown"
                ));
            }
        }
        // Only reached when the run itself succeeded: a plugin that failed
        // during the teardown drain still fails the pipeline (see the note at
        // the teardown drain above), without masking an earlier app error.
        if let Some(e) = teardown_plugin_error {
            return Err(e);
        }
        Self::job_completion_result(self.app_config.job_mode, interrupted_by_signal)
    }

    /// The run's outcome once the drain itself succeeded.
    ///
    /// In job mode the exit code is the only completion signal the k8s Job
    /// controller sees: exit 0 marks the Job `Complete` and nothing resumes
    /// it. A drain started by SIGTERM/SIGINT (pod eviction, node drain) ends
    /// the sources at a batch boundary, part-way through the range, so it
    /// must fail the run; the terminal checkpoint already recorded where the
    /// replacement pod resumes. Streaming mode is never "done", so a signal
    /// there is an ordinary clean shutdown.
    fn job_completion_result(job_mode: bool, interrupted_by_signal: bool) -> Result<()> {
        if job_mode && interrupted_by_signal {
            return Err(streamling_err!(
                "Job-mode pipeline was interrupted by a shutdown signal before its bounded \
                 range finished; a rerun with the same application id resumes from the \
                 last checkpoint"
            ));
        }
        Ok(())
    }

    /// The total time budget for graceful shutdown. Delegates to the shared
    /// definition in `streamling_core::shutdown` so every consumer (this run
    /// loop's watchdog, the hybrid source's terminal-finalize wait) reads the
    /// same value and they can never drift.
    fn shutdown_budget() -> Duration {
        streamling_core::shutdown::shutdown_budget()
    }

    /// Resolve the effective drain policy: `true` = drain (terminal
    /// checkpoint on shutdown, full plugin flush budget), `false` = fast exit
    /// (skip the terminal checkpoint, cap the plugin flush).
    ///
    /// Pipelines with bounded work always drain, even when `fast` was
    /// requested: a bounded scan or completed job never restarts, so its tail
    /// has no replay to recover it — dropping it is data loss, not a
    /// duplicate window. `auto` (the default) drains exactly those pipelines
    /// and fast-exits plain streaming, whose tail replays on restart.
    ///
    /// A plugin source's boundedness is opaque to the host — its options are
    /// an arbitrary map the dylib interprets (e.g. `start_block`/`end_block`
    /// make solana_source bounded), and plugins have been able to end their
    /// own stream since bounded sources were supported. `auto` therefore
    /// fails safe and drains any topology with a plugin source: a duplicate
    /// window is recoverable, a dropped bounded tail is not. Explicit `fast`
    /// is still honored for plugin sources (with a warning), since the
    /// operator may know the source is purely streaming.
    ///
    /// Logs the resolution and its reason so every shutdown's behavior is
    /// explained up front.
    fn resolve_drain_policy(
        requested: streamling_config::app_config::DrainPolicy,
        job_mode: bool,
        pipeline_topology: &topology::PipelineTopology,
    ) -> bool {
        use streamling_config::app_config::DrainPolicy;

        let bounded_work = job_mode
            || pipeline_topology.sources.values().any(|source| {
                matches!(
                    source,
                    topology::Source::hybrid(_) | topology::Source::clickhouse(_)
                ) || matches!(
                    source,
                    topology::Source::file(f) if f.mode == topology::FileSourceMode::Bounded
                )
            });
        // Possibly-bounded: the host cannot prove the tail replays.
        let opaque_plugin_source = pipeline_topology
            .sources
            .values()
            .any(|source| matches!(source, topology::Source::plugin(_)));

        match (requested, bounded_work) {
            (DrainPolicy::Drain, _) => {
                info!("Drain policy: drain (explicit) — shutdown terminally checkpoints the tail");
                true
            }
            (DrainPolicy::Fast, true) => {
                warn!(
                    "Drain policy 'fast' requested, but the pipeline has bounded work \
                     (job mode or a hybrid/clickhouse/bounded-file source) whose tail \
                     has no replay to recover it; draining instead"
                );
                true
            }
            (DrainPolicy::Fast, false) => {
                if opaque_plugin_source {
                    warn!(
                        "Drain policy 'fast' requested on a topology with a plugin source, \
                         whose boundedness the host cannot verify; if the plugin source is \
                         bounded (e.g. a block-range scan), its drained tail has NO replay \
                         and 'fast' drops it. Honoring the explicit request"
                    );
                }
                info!(
                    "Drain policy: fast (explicit) — shutdown skips the terminal checkpoint; \
                     the drained tail replays on restart"
                );
                false
            }
            (DrainPolicy::Auto, true) => {
                info!(
                    "Drain policy: drain (auto: pipeline has bounded work) — \
                     shutdown terminally checkpoints the tail"
                );
                true
            }
            (DrainPolicy::Auto, false) if opaque_plugin_source => {
                info!(
                    "Drain policy: drain (auto: plugin source may be bounded work) — the \
                     host cannot prove a plugin source's drained tail replays, so shutdown \
                     terminally checkpoints it. Set STREAMLING__DRAIN_POLICY=fast if every \
                     plugin source is purely streaming"
                );
                true
            }
            (DrainPolicy::Auto, false) => {
                info!(
                    "Drain policy: fast (auto: plain streaming topology) — shutdown skips \
                     the terminal checkpoint; the drained tail replays on restart. \
                     Set STREAMLING__DRAIN_POLICY=drain to terminally checkpoint instead"
                );
                false
            }
        }
    }

    /// Arm a last-resort watchdog: a plain OS thread that hard-exits the process
    /// after `budget`, so a wedged FFI/rdkafka teardown or a plugin that never
    /// finishes its drain can never hold the process past the k8s grace period.
    ///
    /// Idempotent — the first arming wins and later calls are no-ops. Always
    /// returns the deadline of the FIRST arming so callers slice their bounded
    /// waits against the watchdog's real deadline (e.g. teardown after a long
    /// SIGTERM-triggered drain must not assume a fresh budget).
    ///
    /// The forced exit is non-zero: this path only fires when teardown failed
    /// to complete in time, and it must surface to k8s/alerting as an abnormal
    /// exit, not a clean completion.
    fn arm_shutdown_watchdog(budget: Duration) -> std::time::Instant {
        use std::sync::OnceLock;
        static WATCHDOG_DEADLINE: OnceLock<std::time::Instant> = OnceLock::new();
        *WATCHDOG_DEADLINE.get_or_init(|| {
            let deadline = std::time::Instant::now() + budget;
            // Publish it as the process-wide budget clock: every bounded wait
            // in the engine and in plugin dylibs paces itself by the time left
            // before this fires.
            streamling_core::shutdown::set_hard_exit_deadline(deadline);
            let spawn_result = std::thread::Builder::new()
                .name("shutdown-watchdog".to_string())
                .spawn(move || {
                    std::thread::sleep(budget);
                    // A plain OS thread's exit cannot be blocked by a wedged
                    // tokio worker or a hung FFI call, so this always fires.
                    eprintln!(
                        "[streamling] shutdown budget of {:?} exceeded; forcing process exit",
                        budget
                    );
                    // Last-words attribution: which plugin dispatchers were
                    // heard from when, and whether one is sitting inside a
                    // hook. Runtime-free by construction (try_recv +
                    // try_lock + eprintln), so it works even when the async
                    // drain logging died with the runtime.
                    streamling_core::plugin::diagnostics::dump_to_stderr();
                    std::process::exit(1);
                });
            if let Err(e) = spawn_result {
                // Without the watchdog nothing guarantees the process exits
                // before the grace period; make that loudly visible instead of
                // failing silently (behaviour then degrades to pre-watchdog).
                eprintln!(
                    "[streamling] FAILED to spawn shutdown watchdog thread: {}; \
                     a wedged teardown can no longer be force-exited",
                    e
                );
            }
            deadline
        })
    }

    /// Spawn the OS-thread side of the host-runtime canary: checks every 2s
    /// how stale the canary task's last touch is, and reports (rate-limited)
    /// when it exceeds 3s — the signature of a starved host runtime. An OS
    /// thread by construction, for the same reason as the watchdog: it must
    /// keep observing precisely when the tokio workers cannot run.
    ///
    /// Idempotent — later calls are no-ops. The thread never exits; it is a
    /// detached observer that dies with the process.
    fn spawn_canary_monitor() {
        use std::sync::OnceLock;
        static STARTED: OnceLock<()> = OnceLock::new();
        STARTED.get_or_init(|| {
            let spawn_result = std::thread::Builder::new()
                .name("host-runtime-canary".to_string())
                .spawn(|| {
                    const STALE_AFTER: Duration = Duration::from_secs(3);
                    const WARN_EVERY: Duration = Duration::from_secs(30);
                    let mut last_warn: Option<std::time::Instant> = None;
                    loop {
                        std::thread::sleep(Duration::from_secs(2));
                        let Some(age) = streamling_core::plugin::diagnostics::canary_age() else {
                            continue;
                        };
                        if age > STALE_AFTER && last_warn.is_none_or(|t| t.elapsed() >= WARN_EVERY)
                        {
                            // Both channels on purpose: if the runtime is
                            // starved, async-flushed tracing may be starved
                            // with it, but the warn! still lands whenever the
                            // stall is partial or recovers.
                            eprintln!(
                                "[streamling] host runtime canary is {:.1}s stale — tokio workers \
                                 appear starved (a blocking call inside a UDF or a plugin sharing \
                                 the host runtime is the usual cause)",
                                age.as_secs_f64()
                            );
                            warn!(
                                canary_age_secs = age.as_secs_f64(),
                                "host runtime canary is stale; tokio workers appear starved"
                            );
                            last_warn = Some(std::time::Instant::now());
                        }
                    }
                });
            if let Err(e) = spawn_result {
                warn!(
                    "failed to spawn host-runtime canary monitor thread: {}; \
                     runtime-starvation detection is disabled",
                    e
                );
            }
        });
    }

    /// Await SIGTERM / SIGINT / Ctrl-C — the single shutdown trigger for the
    /// whole process, replacing the per-component signal handlers.
    async fn wait_for_shutdown_signal() {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let handlers = (|| {
                Ok::<_, std::io::Error>((
                    signal(SignalKind::terminate())?,
                    signal(SignalKind::interrupt())?,
                ))
            })();
            let (mut sigterm, mut sigint) = match handlers {
                Ok(h) => h,
                Err(e) => {
                    // Installation failed: the caller treats this function
                    // returning as "signal received" and starts a drain, so
                    // returning here would trigger a SPURIOUS shutdown at
                    // startup. Pend forever instead — the process keeps
                    // running and degrades to the OS default SIGTERM
                    // disposition (immediate kill, no graceful drain), which
                    // is the pre-existing behaviour without a handler.
                    error!(
                        "Failed to install SIGTERM/SIGINT handlers ({}); \
                         graceful shutdown on signal is DISABLED for this run",
                        e
                    );
                    futures::future::pending::<()>().await;
                    unreachable!("pending() never resolves");
                }
            };
            tokio::select! {
                _ = sigterm.recv() => info!("Received SIGTERM"),
                _ = sigint.recv() => info!("Received SIGINT"),
                _ = tokio::signal::ctrl_c() => info!("Received Ctrl-C"),
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            info!("Received Ctrl-C");
        }
    }

    fn find_plan_and_schema(
        pipeline_plans: &HashMap<String, LogicalPlan>,
        name: &str,
    ) -> Result<(LogicalPlan, SchemaRef)> {
        let plan = pipeline_plans
            .get(name)
            .ok_or_else(|| {
                streamling_user_err!("failed to construct topology, plan '{}' not found", name)
            })?
            .clone();
        let schema = plan.schema().inner().clone();
        Ok((plan, schema))
    }

    /// [`Self::find_plan_and_schema`] for the sink `reader`, which tells inserts,
    /// updates and deletes apart.
    fn find_plan_with_op(
        pipeline_plans: &HashMap<String, LogicalPlan>,
        name: &str,
        reader: &str,
    ) -> Result<(LogicalPlan, SchemaRef)> {
        let (plan, schema) = Self::find_plan_and_schema(pipeline_plans, name)?;
        Self::check_op_column(reader, name, &plan)?;
        Ok((plan, schema))
    }

    fn check_op_column(reader: &str, name: &str, plan: &LogicalPlan) -> Result<()> {
        let handler = wrapping_node(plan).and_then(|node| match &node.input {
            LogicalPlan::Extension(Extension { node }) => {
                node.as_any().downcast_ref::<ExternalHandlerNode>()
            }
            _ => None,
        });
        let schema = match handler {
            Some(handler) => handler.rows_schema()?,
            None => Arc::clone(plan.schema().inner()),
        };
        if schema.field_with_name(COLUMN_NAME_OP).is_err() {
            streamling_user_bail!(
                "'{reader}' reads '{name}', which has no `{COLUMN_NAME_OP}` column. It tells inserts, updates and deletes apart: keep it in the output of '{name}'"
            );
        }
        Ok(())
    }

    fn update_source_to_sink_mapping(
        sources_to_sinks: &mut SourceToSinkMapping,
        source_name: String,
        source_plan: LogicalPlan,
        sink_entry: SinkEntry,
    ) {
        if let Some((_, sinks)) = sources_to_sinks.get_mut(source_name.as_str()) {
            sinks.push(sink_entry);
        } else {
            sources_to_sinks.insert(source_name, (source_plan, vec![sink_entry]));
        }
    }

    /// The transforms that read each node, other than by a lookup, and `None` for
    /// each sink that does.
    fn readers_by_node(
        pipeline_topology: &PipelineTopology,
    ) -> HashMap<String, Vec<Option<String>>> {
        let nodes = pipeline_topology.transforms.keys();
        let nodes = nodes.chain(pipeline_topology.sources.keys());
        let mut readers: HashMap<String, Vec<Option<String>>> = HashMap::new();
        for (name, transform) in &pipeline_topology.transforms {
            let tables = match transform {
                topology::Transform::sql(topology::SqlTransform {
                    sql,
                    preserve_identifier_case,
                    ..
                }) => referenced_tables(sql, *preserve_identifier_case).unwrap_or_default(),
                topology::Transform::table(topology::TableTransform { sql, .. }) => {
                    referenced_tables(sql, false).unwrap_or_default()
                }
                topology::Transform::handler(handler) => vec![handler.from.clone()],
                topology::Transform::script(script) => vec![script.from.clone()],
                topology::Transform::plugin(plugin) => vec![plugin.from.clone()],
                topology::Transform::dynamic_table(_) | topology::Transform::table_agg(_) => {
                    vec![]
                }
            };
            for node in nodes.clone() {
                if tables.iter().any(|table| table.eq_ignore_ascii_case(node)) {
                    let readers = readers.entry(node.clone()).or_default();
                    readers.push(Some(name.clone()));
                }
            }
        }
        for sink in pipeline_topology.sinks.values() {
            let from = match sink {
                topology::Sink::webhook(webhook) => &webhook.from,
                topology::Sink::print(print) => &print.from,
                topology::Sink::blackhole(blackhole) => &blackhole.from,
                topology::Sink::postgres(postgres) => &postgres.from,
                topology::Sink::postgres_aggregate(postgres) => &postgres.from,
                topology::Sink::memory(memory) => &memory.from,
                topology::Sink::kafka(kafka) => &kafka.from,
                topology::Sink::clickhouse(clickhouse) => &clickhouse.from,
                topology::Sink::plugin(plugin) => &plugin.from,
            };
            readers.entry(from.clone()).or_default().push(None);
        }
        readers
    }

    /// The transforms that nothing but `reader` reads, or another of them, in the
    /// order of `transform_order`. Not a table, which has a driver as well, nor a
    /// node that sets its own width, nor a script or handler: theirs is how many
    /// calls they make at once.
    fn read_only_by<'a>(
        reader: &str,
        readers: &HashMap<String, Vec<Option<String>>>,
        transform_order: &'a [String],
        pipeline_topology: &PipelineTopology,
    ) -> Vec<&'a str> {
        let mut only: Vec<&str> = vec![];
        for node in transform_order.iter().rev() {
            let inherits_width = matches!(
                pipeline_topology.transforms.get(node),
                Some(transform @ (topology::Transform::sql(_) | topology::Transform::plugin(_)))
                    if transform.parallelism().is_none()
            );
            let is_only = |name: &Option<String>| {
                let name = name.as_deref();
                name.is_some_and(|name| name == reader || only.contains(&name))
            };
            if inherits_width && readers.get(node).is_some_and(|all| all.iter().all(is_only)) {
                only.push(node);
            }
        }
        only.reverse();
        only
    }

    fn build_node_contexts(pipeline_topology: &PipelineTopology) -> HashMap<String, NodeContext> {
        let mut contexts = HashMap::new();

        for (reference_name, source) in &pipeline_topology.sources {
            let operator_type = match source {
                topology::Source::kafka(_) => "kafka",
                topology::Source::clickhouse(_) => "clickhouse",
                topology::Source::hybrid(_) => "hybrid",
                topology::Source::file(_) => "file",
                topology::Source::plugin(_) => "plugin",
            };
            contexts.insert(
                reference_name.clone(),
                NodeContext::new(TopologyNodeType::Source, operator_type, reference_name),
            );
        }

        for (reference_name, transform) in &pipeline_topology.transforms {
            let operator_type = match transform {
                topology::Transform::dynamic_table(_) => "dynamic_table",
                topology::Transform::table(_) => "table",
                topology::Transform::table_agg(_) => "table_agg",
                topology::Transform::sql(_) => "sql",
                topology::Transform::handler(_) => "handler",
                topology::Transform::script(_) => "script",
                topology::Transform::plugin(_) => "plugin",
            };
            contexts.insert(
                reference_name.clone(),
                NodeContext::new(TopologyNodeType::Transform, operator_type, reference_name),
            );
        }

        for (reference_name, sink) in &pipeline_topology.sinks {
            let operator_type = match sink {
                topology::Sink::webhook(_) => "webhook",
                topology::Sink::print(_) => "print",
                topology::Sink::blackhole(_) => "blackhole",
                topology::Sink::postgres(_) => "postgres",
                topology::Sink::postgres_aggregate(_) => "postgres_aggregate",
                topology::Sink::memory(_) => "memory",
                topology::Sink::kafka(_) => "kafka",
                topology::Sink::clickhouse(_) => "clickhouse",
                topology::Sink::plugin(_) => "plugin",
            };
            contexts.insert(
                reference_name.clone(),
                NodeContext::new(TopologyNodeType::Sink, operator_type, reference_name),
            );
        }

        contexts
    }

    fn build_pipeline_metric_metadata(
        node_contexts: &HashMap<String, NodeContext>,
        pipeline_topology: &PipelineTopology,
        application_id: &str,
    ) -> HashMap<String, PipelineMetricMetadata> {
        let mut metadata_map: HashMap<String, PipelineMetricMetadata> = HashMap::new();
        let mut dependency_map: HashMap<String, Vec<String>> = HashMap::new();
        // mapping from plain reference name to composite metadata key
        let mut ref_to_key: HashMap<String, String> = HashMap::new();

        for (reference_name, source) in &pipeline_topology.sources {
            let node_context = node_contexts
                .get(reference_name)
                .expect("node context must exist")
                .clone();
            let mut additional_tags = match source {
                topology::Source::kafka(kafka) => metric_tags([("topic", kafka.topic.as_str())]),
                topology::Source::clickhouse(clickhouse) => {
                    metric_tags([("table", clickhouse.table_name.as_str())])
                }
                topology::Source::hybrid(_) => metric_tags([]),
                topology::Source::file(file) => metric_tags([("path", file.path.as_str())]),
                topology::Source::plugin(plugin) => metric_tags([("type", plugin.r#type.as_str())]),
            };
            merge_labels(
                &mut additional_tags,
                source.telemetry().and_then(topology::Telemetry::labels),
            );

            let metadata = PipelineMetricMetadata {
                node_context,
                additional_tags,
                children_metadata_ids: Vec::new(),
                service_instance_id: application_id.to_string(),
            };
            let key = metric_key(application_id, reference_name.as_str());
            ref_to_key.insert(reference_name.clone(), key.clone());
            metadata_map.insert(key, metadata);
            dependency_map.insert(reference_name.clone(), Vec::new());
            if let topology::Source::hybrid(hybrid) = source {
                // Hybrid phase-child metadata entries inherit the parent
                // hybrid source's YAML labels. Operators declare labels on
                // the logical hybrid source, not on the synthetic
                // bounded/unbounded phase metadata — but both phases emit
                // their own `streamling_event_time_*` and row-count series,
                // so the labels must follow for dashboards to find them.
                let parent_labels = hybrid
                    .telemetry
                    .as_ref()
                    .and_then(topology::Telemetry::labels);
                let bounded_sources = &hybrid.bounded_sources;
                let unbounded_source = &hybrid.unbounded_source;
                bounded_sources.iter().enumerate().for_each(|(idx, b_src)| {
                    let id = format!("{}_bounded_{}", reference_name, idx);
                    let mut bounded_tags =
                        BTreeMap::from([(String::from("table"), b_src.table_name.to_string())]);
                    merge_labels(&mut bounded_tags, parent_labels);
                    let bounded_src_metadata = PipelineMetricMetadata {
                        node_context: NodeContext::new(
                            TopologyNodeType::Source,
                            &b_src.source_type,
                            &id,
                        ),
                        service_instance_id: application_id.to_string(),
                        additional_tags: bounded_tags,
                        children_metadata_ids: vec![],
                    };
                    let metric_key =
                        metric_key_hybrid_src_bounded(application_id, reference_name.as_str(), idx);
                    metadata_map.insert(metric_key, bounded_src_metadata);
                });
                let id = format!("{}_unbounded", reference_name);
                let mut unbounded_tags =
                    BTreeMap::from([(String::from("topic"), unbounded_source.topic.to_string())]);
                merge_labels(&mut unbounded_tags, parent_labels);
                let unbounded_src_metadata = PipelineMetricMetadata {
                    node_context: NodeContext::new(
                        TopologyNodeType::Source,
                        &unbounded_source.source_type,
                        &id,
                    ),
                    service_instance_id: application_id.to_string(),
                    additional_tags: unbounded_tags,
                    children_metadata_ids: vec![],
                };
                let metric_key =
                    metric_key_hybrid_src_unbounded(application_id, reference_name.as_str());
                metadata_map.insert(metric_key, unbounded_src_metadata);
            }
        }

        for (reference_name, transform) in &pipeline_topology.transforms {
            let node_context = node_contexts
                .get(reference_name)
                .expect("node context must exist")
                .clone();
            let (mut additional_tags, upstream_table_refs) = match transform {
                topology::Transform::sql(topology::SqlTransform { sql, .. })
                | topology::Transform::table(topology::TableTransform { sql, .. })
                | topology::Transform::table_agg(topology::TableAggTransform { sql, .. }) => {
                    let table_names = match extract_table_references_from_sql(sql) {
                        Ok(names) => names,
                        Err(e) => {
                            warn!(
                                "Cannot extract upstream references from sql query: {}. This may impact telemetry for this transform and children. Error: {}",
                                sql, e
                            );
                            continue;
                        }
                    };
                    (metric_tags([]), table_names)
                }
                topology::Transform::handler(handler) => {
                    (metric_tags([]), vec![handler.from.clone()])
                }
                topology::Transform::script(script) => (
                    metric_tags([("language", script.language.as_str())]),
                    vec![script.from.clone()],
                ),
                topology::Transform::plugin(plugin) => (
                    metric_tags([("type", plugin.r#type.as_str())]),
                    vec![plugin.from.clone()],
                ),
                topology::Transform::dynamic_table(_) => (BTreeMap::new(), vec![]),
            };
            merge_labels(
                &mut additional_tags,
                transform.telemetry().and_then(topology::Telemetry::labels),
            );

            let metadata = PipelineMetricMetadata {
                node_context,
                additional_tags,
                children_metadata_ids: Vec::new(),
                service_instance_id: application_id.to_string(),
            };
            let key = metric_key(application_id, reference_name.as_str());
            ref_to_key.insert(reference_name.clone(), key.clone());
            metadata_map.insert(key, metadata);
            upstream_table_refs.iter().for_each(|table_name| {
                dependency_map
                    .entry(table_name.into())
                    .or_default()
                    .push(reference_name.clone());
            });
        }

        for (reference_name, sink) in &pipeline_topology.sinks {
            let node_context = node_contexts
                .get(reference_name)
                .expect("node context must exist")
                .clone();
            let (mut additional_tags, from) = match sink {
                topology::Sink::webhook(webhook) => (
                    metric_tags([("url", webhook.url.as_str())]),
                    webhook.from.clone(),
                ),
                topology::Sink::print(print) => (metric_tags([]), print.from.clone()),
                topology::Sink::blackhole(blackhole) => (metric_tags([]), blackhole.from.clone()),
                topology::Sink::postgres(postgres) => (
                    metric_tags([("table", postgres.table.as_str())]),
                    postgres.from.clone(),
                ),
                topology::Sink::postgres_aggregate(postgres) => (
                    metric_tags([("table", postgres.landing_table.as_str())]),
                    postgres.from.clone(),
                ),
                topology::Sink::memory(memory) => (metric_tags([]), memory.from.clone()),
                topology::Sink::kafka(kafka) => (
                    metric_tags([("topic", kafka.topic.as_str())]),
                    kafka.from.clone(),
                ),
                topology::Sink::clickhouse(clickhouse) => (
                    metric_tags([("table", clickhouse.table.as_str())]),
                    clickhouse.from.clone(),
                ),
                topology::Sink::plugin(plugin) => (
                    metric_tags([("type", plugin.r#type.as_str())]),
                    plugin.from.clone(),
                ),
            };
            merge_labels(
                &mut additional_tags,
                sink.telemetry().and_then(topology::Telemetry::labels),
            );

            let metadata = PipelineMetricMetadata {
                node_context,
                additional_tags,
                children_metadata_ids: Vec::new(),
                service_instance_id: application_id.to_string(),
            };
            let key = metric_key(application_id, reference_name.as_str());
            ref_to_key.insert(reference_name.clone(), key.clone());
            metadata_map.insert(key, metadata);
            dependency_map
                .entry(from)
                .or_default()
                .push(reference_name.clone());
        }

        for (parent_ref_name, children_names) in dependency_map {
            let mut children_metadata = Vec::new();
            for child_ref_name in children_names {
                if let Some(child_key) = ref_to_key.get(&child_ref_name) {
                    children_metadata.push(child_key.clone());
                }
            }
            if let Some(parent_key) = ref_to_key.get(&parent_ref_name)
                && let Some(parent_metric_metadata) = metadata_map.get_mut(parent_key)
            {
                parent_metric_metadata.children_metadata_ids = children_metadata;
            }
        }

        metadata_map
    }

    /// Helper function to convert HashMap<String, serde_yaml::Value> to HashMap<String, String>
    /// by serializing each value to a YAML string representation
    fn convert_plugin_options(
        options: HashMap<String, serde_yaml::Value>,
    ) -> HashMap<String, String> {
        options
            .into_iter()
            .map(|(k, v)| {
                let value_str = match v {
                    serde_yaml::Value::String(s) => s,
                    serde_yaml::Value::Bool(b) => b.to_string(),
                    serde_yaml::Value::Number(n) => n.to_string(),
                    serde_yaml::Value::Null => "null".to_string(),
                    _ => serde_yaml::to_string(&v)
                        .unwrap_or_else(|_| panic!("Failed to serialize plugin option: {}", k)),
                };
                (k, value_str)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{Placement, Streamling, transform_input_placement};

    fn names(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    /// Regression: a job-mode run drained by SIGTERM (pod eviction) exited 0,
    /// so the k8s Job went `Complete` on a partial range and was never resumed.
    #[test]
    fn job_mode_signal_interrupted_run_fails() {
        assert!(Streamling::job_completion_result(true, true).is_err());
    }

    #[test]
    fn job_mode_natural_completion_and_streaming_signal_succeed() {
        assert!(Streamling::job_completion_result(true, false).is_ok());
        assert!(Streamling::job_completion_result(false, true).is_ok());
    }

    /// Regression: a script whose key includes a column it PRODUCES must not be
    /// used to place its own input. Planning previously failed outright with
    /// "cannot partition by primary key column '<c>', which is not in the input
    /// schema", taking the pipeline down whenever such a script fed a sink.
    ///
    /// The upstream node's key describes the schema actually being placed, so it
    /// is preferred over round-robin: an entity's rows still share one stream.
    #[test]
    fn script_key_naming_a_generated_column_falls_back_to_the_upstream_key() {
        let key = names(&["hash", "chain_id", "community_id", "label", "wallet"]);
        let upstream_key = names(&["id"]);
        let upstream_schema = names(&["id", "hash", "chain_id", "label", "wallet", "value_rows"]);

        let chosen = transform_input_placement(&key, Some(&upstream_key), &upstream_schema);

        assert_eq!(chosen.placement, Placement::ByKey(names(&["id"])));
        assert!(chosen.used_upstream_key);
        assert_eq!(
            chosen.generated_columns,
            names(&["community_id"]),
            "the generated column is reported so the operator can be warned"
        );
    }

    /// With no usable upstream key there is nothing to place by.
    #[test]
    fn script_key_generated_and_no_upstream_key_uses_round_robin() {
        let key = names(&["community_id"]);
        let upstream_schema = names(&["value_rows"]);

        let chosen = transform_input_placement(&key, None, &upstream_schema);

        assert_eq!(chosen.placement, Placement::RoundRobin);
        assert!(!chosen.used_upstream_key);
        assert_eq!(chosen.generated_columns, names(&["community_id"]));
    }

    /// An upstream key that is itself absent from the schema is not usable either.
    #[test]
    fn unusable_upstream_key_falls_through_to_round_robin() {
        let chosen = transform_input_placement(
            &names(&["community_id"]),
            Some(&names(&["not_here"])),
            &names(&["value_rows"]),
        );
        assert_eq!(chosen.placement, Placement::RoundRobin);
        assert!(!chosen.used_upstream_key);
    }

    /// The common pass-through case keeps its keyed placement unchanged, and must
    /// win over the upstream key.
    #[test]
    fn script_key_present_upstream_still_partitions_by_its_own_key() {
        let chosen = transform_input_placement(
            &names(&["id"]),
            Some(&names(&["other"])),
            &names(&["id", "other", "payload"]),
        );
        assert_eq!(chosen.placement, Placement::ByKey(names(&["id"])));
        assert!(!chosen.used_upstream_key);
        assert!(chosen.generated_columns.is_empty());
    }

    /// A script with no declared key falls to the upstream key when one exists.
    #[test]
    fn script_without_a_key_uses_the_upstream_key() {
        let chosen =
            transform_input_placement(&[], Some(&names(&["id"])), &names(&["id", "payload"]));
        assert_eq!(chosen.placement, Placement::ByKey(names(&["id"])));
        assert!(
            chosen.generated_columns.is_empty(),
            "an absent key is not a generated column"
        );
    }
    use super::*;

    /// A SQL transform with `preserve_identifier_case` outputs `camelCase`, so
    /// its `primary_key: camelCase` must resolve; without the option the
    /// column is `camelcase` and the key is rejected.
    #[tokio::test]
    async fn a_mixed_case_primary_key_matches_a_case_preserving_transform() {
        use arrow_schema::{DataType, Field, Schema};
        use streamling_core::dynamic_table::DynamicTableRegistry;
        use streamling_core::session::SessionManager;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let session_manager = SessionManager::new(100, 10, DynamicTableRegistry::new(), 1).unwrap();
        session_manager
            .register_table(
                "src",
                Arc::new(datafusion::datasource::MemTable::try_new(schema, vec![vec![]]).unwrap()),
            )
            .unwrap();

        for (preserve_identifier_case, resolves) in [(true, true), (false, false)] {
            let (plan, source) = session_manager
                .create_supported_logical_plan_with_identifier_case(
                    "SELECT id AS camelCase FROM src".to_string(),
                    preserve_identifier_case,
                )
                .await
                .unwrap();
            let tracked = PrimaryKeyRegistry::new(true).track_primary_key_for_transform_or_sink(
                &Some("camelCase".to_string()),
                source,
                "t".to_string(),
                plan.schema().inner(),
            );
            assert_eq!(tracked.is_ok(), resolves, "{tracked:?}");
        }
    }

    fn sink_entry(name: &str, placement: Placement, parallelism: Option<usize>) -> SinkEntry {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let provider =
            Arc::new(datafusion::datasource::MemTable::try_new(schema, vec![vec![]]).unwrap());
        SinkEntry::new(
            name.to_string(),
            provider,
            RebatchConfig::default(),
            placement,
            parallelism,
        )
    }

    fn by_key(columns: &[&str]) -> Placement {
        Placement::ByKey(columns.iter().map(|c| c.to_string()).collect())
    }

    /// A transform's `parallelism` has to widen the transform's own work, so the
    /// exchange belongs under its SQL. Placed above, the filter would keep
    /// running at the source's width and only downstream nodes would widen —
    /// which is the knob doing nothing for the case it exists for.
    ///
    /// Also pins that `PushDownFilter` does not slide the filter back under the
    /// exchange: `RepartitionNode`'s default `prevent_predicate_push_down_columns`
    /// covers every column.
    #[tokio::test]
    async fn transform_parallelism_widens_the_transform_itself() {
        use arrow_schema::{DataType, Field, Schema};
        use datafusion::physical_plan::displayable;
        use streamling_core::dynamic_table::DynamicTableRegistry;
        use streamling_core::session::SessionManager;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("vid", DataType::Int64, false),
            Field::new("_gs_op", DataType::Utf8, false),
        ]));
        // Three input partitions, like a `parallelism: 3` kafka source.
        let source =
            datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![], vec![], vec![]])
                .unwrap();

        let session_manager = SessionManager::new(100, 10, DynamicTableRegistry::new(), 4).unwrap();
        session_manager
            .session_context()
            .register_table("blocks", Arc::new(source))
            .unwrap();

        let (sql_plan, _) = session_manager
            .create_supported_logical_plan("select * from blocks where vid = 100".to_string())
            .await
            .unwrap();

        let sql_plan = wrap_transform_input_with_repartition(
            sql_plan,
            &HashMap::from([("blocks".to_string(), None)]),
            &[],
            &names(&["id"]),
            4,
            "filter_blocks",
        )
        .unwrap();
        let logical_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(CheckpointableNode::new(
                sql_plan,
                10,
                "filter_blocks".to_string(),
            )),
        });

        let physical_plan = session_manager
            .new_df(logical_plan)
            .create_physical_plan()
            .await
            .unwrap();
        let rendered = displayable(physical_plan.as_ref()).indent(true).to_string();

        // The exchange sits directly above the scan, and everything above it —
        // the filter and the checkpoint wrapper — runs at the widened width.
        for expected in [
            "CheckpointableExec (for FilterExec), partitions=4",
            "FilterExec: vid@1 = 100, partitions=4",
            "StreamingRepartitionExec: partitions=4, keys=[id@0]",
        ] {
            assert!(
                rendered.contains(expected),
                "expected {expected:?} in plan:\n{rendered}"
            );
        }
    }

    /// A transform that only the parallel one reads runs at its width, so the
    /// exchange is below both. One with other readers is not to change.
    #[tokio::test]
    async fn transform_parallelism_widens_what_only_it_reads() {
        use arrow_schema::{DataType, Field, Schema};
        use datafusion::physical_plan::displayable;
        use streamling_core::dynamic_table::DynamicTableRegistry;
        use streamling_core::session::SessionManager;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("vid", DataType::Int64, false),
            Field::new("_gs_op", DataType::Utf8, false),
        ]));
        let source = datafusion::datasource::MemTable::try_new(schema, vec![vec![]]).unwrap();
        let session_manager = SessionManager::new(100, 10, DynamicTableRegistry::new(), 4).unwrap();
        session_manager
            .register_table("blocks", Arc::new(source))
            .unwrap();
        let read = async |sql: &str| {
            let plan = session_manager.create_supported_logical_plan(sql.to_string());
            plan.await.unwrap().0
        };
        let blocks_of_vid = WrappingNode::new(
            read("select * from blocks where vid = 100").await,
            metric_key("app", "blocks_of_vid"),
            None,
        );
        let view = LogicalPlan::Extension(Extension {
            node: Arc::new(blocks_of_vid.clone()),
        });
        session_manager
            .register_table("blocks_of_vid", Arc::new(ViewTable::new(view, None)))
            .unwrap();

        const EXCHANGE: &str = "StreamingRepartitionExec: partitions=4, keys=[id@0]";
        const FILTER: &str = "FilterExec: vid@1 = 100, partitions=";
        let upstream_keys = HashMap::from([
            ("blocks".to_string(), Some(names(&["id"]))),
            ("blocks_of_vid".to_string(), Some(names(&["id"]))),
        ]);
        for (widened, lines) in [
            (vec![&blocks_of_vid], [FILTER, EXCHANGE]),
            (vec![], [EXCHANGE, FILTER]),
        ] {
            let plan = wrap_transform_input_with_repartition(
                read("select id from blocks_of_vid").await,
                &upstream_keys,
                &widened,
                &names(&["id"]),
                4,
                "wide",
            )
            .unwrap();
            let queries = [("wide".to_string(), plan)];
            let plans = session_manager.plan_pipeline(&queries).await.unwrap();
            let plan = &plans[0].0;
            let plan = displayable(plan.as_ref()).indent(true).to_string();
            let [upper, lower] = lines.map(|line| plan.find(line));
            assert!(upper.is_some() && upper < lower, "{widened:?}:\n{plan}");
            assert_eq!(plan.matches(EXCHANGE).count(), 1, "{plan}");
        }
    }

    #[test]
    fn a_transform_is_read_only_by_what_all_its_readers_feed() {
        let only = |sinks: &str| {
            let sql = |from: &str| format!("{{ type: sql, primary_key: id, sql: {from} }}");
            let topology = topology::PipelineTopology::load_from_string(&format!(
                "sources:\n  src: {{ type: kafka, topic: t, primary_key: id }}\ntransforms:\n  stored: {{ type: table, backend_type: in_memory, primary_key: id, sql: SELECT id FROM src }}\n  a: {}\n  b: {}\n  c: {}\n  wide: {}\nsinks:\n  out: {{ type: print, from: wide }}\n{sinks}",
                sql("SELECT id FROM stored"),
                sql("SELECT id FROM a"),
                sql("SELECT id FROM A"),
                sql("SELECT id FROM b UNION ALL SELECT id FROM c"),
            ))
            .unwrap();
            let order = topology_sort::sort_transforms(&topology.transforms).unwrap();
            let readers = Streamling::readers_by_node(&topology);
            let only = Streamling::read_only_by("wide", &readers, &order, &topology);
            let mut only: Vec<String> = only.into_iter().map(str::to_string).collect();
            only.sort();
            only
        };
        assert_eq!(only(""), ["a", "b", "c"]);
        assert_eq!(only("  b_out: { type: print, from: b }\n"), ["c"]);
    }

    /// Whoever reads such a node gets what the node put out, at its own width.
    #[test]
    fn a_node_of_its_own_width_is_not_widened_for_its_reader() {
        for node in [
            "type: sql, parallelism: 2, sql: SELECT id FROM src",
            "type: script, from: src, language: javascript, script: x",
            "type: handler, from: src, url: http://localhost/",
            "type: plugin, plugin: p, parallelism: 2, from: src",
        ] {
            let topology = topology::PipelineTopology::load_from_string(&format!(
                "sources:\n  src: {{ type: kafka, topic: t, primary_key: id }}\ntransforms:\n  up: {{ type: sql, primary_key: id, sql: SELECT id FROM src }}\n  a: {{ primary_key: id, {} }}\n  b: {{ type: sql, primary_key: id, sql: SELECT id FROM a }}\nsinks: {{}}\n",
                node.replace("src", "up"),
            ))
            .unwrap();
            let order = topology_sort::sort_transforms(&topology.transforms).unwrap();
            let readers = Streamling::readers_by_node(&topology);
            let only = Streamling::read_only_by("wide", &readers, &order, &topology);
            assert!(only.is_empty(), "{only:?}");
            let only = Streamling::read_only_by("b", &readers, &order, &topology);
            assert!(only.is_empty(), "{node}: {only:?}");
        }
    }

    /// Regression: a SQL transform's `primary_key` names its OUTPUT columns,
    /// so a column the SQL computes (`'base' AS chain`) is not in the input it
    /// scans. Keying the input exchange by it failed planning with "cannot
    /// partition by primary key column 'chain', which is not in the input
    /// schema". The upstream node's key places the input instead. Every
    /// `UNION` branch gets its own exchange; only the first one used to.
    #[tokio::test]
    async fn transform_parallelism_widens_every_union_branch_by_the_upstream_key() {
        use arrow_schema::{DataType, Field, Schema};
        use datafusion::physical_plan::displayable;
        use streamling_core::dynamic_table::DynamicTableRegistry;
        use streamling_core::session::SessionManager;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("_gs_op", DataType::Utf8, false),
        ]));
        let session_manager = SessionManager::new(100, 10, DynamicTableRegistry::new(), 4).unwrap();
        for table in ["base_balances", "bsc_balances"] {
            let source =
                datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![], vec![]])
                    .unwrap();
            session_manager
                .session_context()
                .register_table(table, Arc::new(source))
                .unwrap();
        }

        let (sql_plan, _) = session_manager
            .create_supported_logical_plan(
                "select 'base' as chain, id from base_balances \
                 union all select 'bsc' as chain, id from bsc_balances"
                    .to_string(),
            )
            .await
            .unwrap();

        let upstream_keys = HashMap::from([
            ("base_balances".to_string(), Some(names(&["id"]))),
            ("bsc_balances".to_string(), Some(names(&["id"]))),
        ]);
        let sql_plan = wrap_transform_input_with_repartition(
            sql_plan,
            &upstream_keys,
            &[],
            &names(&["chain", "id"]),
            4,
            "clean",
        )
        .unwrap();
        let physical_plan = session_manager
            .new_df(sql_plan)
            .create_physical_plan()
            .await
            .unwrap();
        let rendered = displayable(physical_plan.as_ref()).indent(true).to_string();
        let exchanges = rendered
            .matches("StreamingRepartitionExec: partitions=4, keys=[id@0]")
            .count();
        assert_eq!(
            exchanges, 2,
            "expected one keyed exchange per branch:\n{rendered}"
        );
    }

    /// A handler transform's `parallelism` has to reach the HTTP calls
    /// themselves: `ExternalHandlerExec` used to declare a single partition and
    /// require `SinglePartition` input, which collapsed any width above it back
    /// to one request stream.
    ///
    /// The exchange is keyed, so a primary key is never in flight against the
    /// endpoint on two streams at once.
    #[tokio::test]
    async fn handler_parallelism_widens_the_request_streams() {
        use arrow_schema::{DataType, Field, Schema};
        use datafusion::physical_plan::displayable;
        use streamling_core::dynamic_table::DynamicTableRegistry;
        use streamling_core::session::SessionManager;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("_gs_op", DataType::Utf8, false),
        ]));
        let source =
            datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![], vec![], vec![]])
                .unwrap();

        let session_manager = SessionManager::new(100, 10, DynamicTableRegistry::new(), 4).unwrap();
        session_manager
            .session_context()
            .register_table("blocks", Arc::new(source))
            .unwrap();

        let (source_plan, _) = session_manager
            .create_supported_logical_plan("select * from blocks".to_string())
            .await
            .unwrap();

        let handler_input = wrap_with_rebatch(
            wrap_with_repartition(source_plan, &by_key(&["id"]), Some(4), "enrich".to_string()),
            None,
            None,
            "enrich".to_string(),
        );
        let logical_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(ExternalHandlerNode::new(
                handler_input,
                ExternalHandlerConfig {
                    url: "http://localhost/enrich".to_string(),
                    headers: None,
                    one_row_per_request: None,
                    payload_version: None,
                    trigger_max_count: 1,
                    operator_timeout_sec: 1,
                    schema_override: None,
                    buffer_size: 1,
                    metric_metadata_id: "app::enrich".to_string(),
                    egress_guard: None,
                },
            )),
        });

        let physical_plan = session_manager
            .new_df(logical_plan)
            .create_physical_plan()
            .await
            .unwrap();
        let rendered = displayable(physical_plan.as_ref()).indent(true).to_string();

        for expected in [
            "ExternalHandlerExec: url=http://localhost/enrich, partitions=4",
            "StreamingRepartitionExec: partitions=4, keys=[id@0]",
        ] {
            assert!(
                rendered.contains(expected),
                "expected {expected:?} in plan:\n{rendered}"
            );
        }
    }

    #[tokio::test]
    async fn script_parallelism_and_batch_size_shape_the_wasm_streams() {
        use arrow_schema::{DataType, Field, Schema};
        use datafusion::physical_plan::displayable;
        use streamling_core::dynamic_table::DynamicTableRegistry;
        use streamling_core::session::SessionManager;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("_gs_op", DataType::Utf8, false),
        ]));
        let source =
            datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![], vec![], vec![]])
                .unwrap();

        let session_manager = SessionManager::new(100, 10, DynamicTableRegistry::new(), 4).unwrap();
        session_manager
            .session_context()
            .register_table("blocks", Arc::new(source))
            .unwrap();

        let (source_plan, _) = session_manager
            .create_supported_logical_plan("select * from blocks".to_string())
            .await
            .unwrap();

        let script_input = wrap_with_rebatch(
            wrap_with_repartition(
                source_plan.clone(),
                &by_key(&["id"]),
                Some(4),
                "normalize".to_string(),
            ),
            Some(2),
            None,
            "normalize".to_string(),
        );
        let logical_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(
                WasmRunnerNode::with_options(
                    script_input,
                    "javascript".to_string(),
                    "function(input) { return input; }".to_string(),
                    None,
                    10,
                    None,
                )
                .unwrap(),
            ),
        });

        let physical_plan = session_manager
            .new_df(logical_plan)
            .create_physical_plan()
            .await
            .unwrap();
        let rendered = displayable(physical_plan.as_ref()).indent(true).to_string();

        for expected in [
            "WasmRunnerExec (lang: javascript), partitions=4",
            "RebatchExec(batch_size=2, partitions=4)",
            "StreamingRepartitionExec: partitions=4, keys=[id@0]",
        ] {
            assert!(
                rendered.contains(expected),
                "expected {expected:?} in plan:\n{rendered}"
            );
        }

        let inherited_input =
            wrap_with_repartition(source_plan, &by_key(&["id"]), None, "normalize".to_string());
        let inherited_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(
                WasmRunnerNode::with_options(
                    inherited_input,
                    "javascript".to_string(),
                    "function(input) { return input; }".to_string(),
                    None,
                    10,
                    None,
                )
                .unwrap(),
            ),
        });

        let inherited_physical_plan = session_manager
            .new_df(inherited_plan)
            .create_physical_plan()
            .await
            .unwrap();
        let inherited_rendered = displayable(inherited_physical_plan.as_ref())
            .indent(true)
            .to_string();

        for expected in [
            "WasmRunnerExec (lang: javascript), partitions=3",
            "StreamingRepartitionExec: partitions=3, keys=[id@0]",
        ] {
            assert!(
                inherited_rendered.contains(expected),
                "expected {expected:?} in plan:\n{inherited_rendered}"
            );
        }
        assert!(
            !inherited_rendered.contains("RebatchExec"),
            "unexpected RebatchExec in plan:\n{inherited_rendered}"
        );
    }

    async fn rendered_script_plan(
        batch_size: Option<usize>,
        batch_flush_interval: Option<Duration>,
    ) -> String {
        use arrow_schema::{DataType, Field, Schema};
        use datafusion::physical_plan::displayable;
        use streamling_core::dynamic_table::DynamicTableRegistry;
        use streamling_core::session::SessionManager;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("_gs_op", DataType::Utf8, false),
        ]));
        let source =
            datafusion::datasource::MemTable::try_new(schema, vec![vec![], vec![], vec![]])
                .unwrap();

        let session_manager = SessionManager::new(100, 10, DynamicTableRegistry::new(), 4).unwrap();
        session_manager
            .session_context()
            .register_table("blocks", Arc::new(source))
            .unwrap();

        let (source_plan, _) = session_manager
            .create_supported_logical_plan("select * from blocks".to_string())
            .await
            .unwrap();

        let script_input = wrap_with_rebatch(
            wrap_with_repartition(
                source_plan,
                &by_key(&["id"]),
                Some(4),
                "normalize".to_string(),
            ),
            batch_size,
            batch_flush_interval,
            "normalize".to_string(),
        );
        let logical_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(
                WasmRunnerNode::with_options(
                    script_input,
                    "javascript".to_string(),
                    "function(input) { return input; }".to_string(),
                    None,
                    10,
                    None,
                )
                .unwrap(),
            ),
        });

        displayable(
            session_manager
                .new_df(logical_plan)
                .create_physical_plan()
                .await
                .unwrap()
                .as_ref(),
        )
        .indent(true)
        .to_string()
    }

    #[tokio::test]
    async fn script_transform_batch_flush_interval_reaches_rebatch_node() {
        let rendered = rendered_script_plan(Some(2), Some(Duration::from_secs(1))).await;
        assert!(
            rendered.contains("RebatchExec(batch_size=2, interval=1s, partitions=4)"),
            "expected the flush interval in plan:\n{rendered}"
        );
    }

    #[tokio::test]
    async fn script_batch_size_alone_defaults_the_flush_interval() {
        let defaulted =
            rendered_script_plan(Some(100), script_batch_flush_interval(Some(100), None)).await;
        assert!(
            defaulted.contains("RebatchExec(batch_size=100, interval=1s, partitions=4)"),
            "expected the default flush interval in plan:\n{defaulted}"
        );

        let explicit = rendered_script_plan(
            Some(100),
            script_batch_flush_interval(Some(100), Some(Duration::from_millis(500))),
        )
        .await;
        assert!(
            explicit.contains("RebatchExec(batch_size=100, interval=500ms, partitions=4)"),
            "an explicit interval must win:\n{explicit}"
        );

        assert_eq!(script_batch_flush_interval(Some(0), None), None);
        assert_eq!(script_batch_flush_interval(None, None), None);
    }

    fn empty_plan() -> LogicalPlan {
        LogicalPlanBuilder::empty(true).build().unwrap()
    }

    fn repartition_node(plan: &LogicalPlan) -> Option<&RepartitionNode> {
        match plan {
            LogicalPlan::Extension(extension) => {
                extension.node.as_any().downcast_ref::<RepartitionNode>()
            }
            _ => None,
        }
    }

    /// Sinks that agree on a key can all be served by one exchange, so the group
    /// stays as wide as the widest `parallelism` any of them asked for.
    #[test]
    fn multi_sink_group_with_one_key_gets_one_exchange() {
        let sinks = vec![
            sink_entry("a", by_key(&["id"]), Some(4)),
            sink_entry("b", by_key(&["id"]), None),
        ];

        let plan = wrap_multi_sink_with_repartition(empty_plan(), &sinks, "a, b");

        let node = repartition_node(&plan).expect("expected a RepartitionNode");
        assert_eq!(node.placement, Placement::ByKey(vec!["id".to_string()]));
        assert_eq!(node.target_parallelism, Some(4));
    }

    /// Nothing to key by and nothing to widen to: the group inherits its input's
    /// width with no exchange at all.
    #[test]
    fn keyless_multi_sink_group_is_left_alone() {
        let sinks = vec![
            sink_entry("a", Placement::RoundRobin, None),
            sink_entry("b", Placement::RoundRobin, None),
        ];

        let plan = wrap_multi_sink_with_repartition(empty_plan(), &sinks, "a, b");

        assert!(
            repartition_node(&plan).is_none(),
            "a keyless fan-out needs no exchange"
        );
    }

    /// A sink that cannot be parallelized has to get its node even with nothing
    /// to key by and no width to hit — the node *is* what narrows its input.
    #[test]
    fn single_sink_gets_a_coalescing_node() {
        let plan = wrap_with_repartition(
            empty_plan(),
            &Placement::Single,
            None,
            "plugin_sink".to_string(),
        );

        let node = repartition_node(&plan).expect("expected a RepartitionNode");
        assert_eq!(node.placement, Placement::Single);
    }

    /// `MultiSinkExec` fans one `write_all` per input partition per sink, so a
    /// sink that cannot be parallelized narrows the whole group — there is no
    /// way to keep the others wide.
    #[test]
    fn a_single_sink_forces_the_whole_group_to_one_stream() {
        let sinks = vec![
            sink_entry("warehouse", by_key(&["id"]), None),
            sink_entry("plugin", Placement::Single, None),
        ];

        let plan = wrap_multi_sink_with_repartition(empty_plan(), &sinks, "warehouse, plugin");

        let node = repartition_node(&plan).expect("expected a RepartitionNode");
        assert_eq!(node.placement, Placement::Single);
    }

    /// The sinks share one input, so one exchange has to serve all of them. When
    /// they disagree on the key, no placement is correct for every sink and the
    /// group falls back to a single stream.
    #[test]
    fn multi_sink_group_with_conflicting_keys_falls_back_to_one_stream() {
        let sinks = vec![
            sink_entry("a", by_key(&["id"]), None),
            sink_entry("b", by_key(&["account"]), None),
        ];

        let plan = wrap_multi_sink_with_repartition(empty_plan(), &sinks, "a, b");

        let node = repartition_node(&plan).expect("expected a RepartitionNode");
        assert_eq!(node.target_parallelism, Some(1));
        assert_eq!(
            node.placement,
            Placement::RoundRobin,
            "a single stream needs no key to hash by"
        );
    }

    /// A keyless sink alongside keyed ones is not a conflict: it does not care
    /// which stream a row lands on, so the keyed sinks' placement wins.
    #[test]
    fn a_keyless_sink_does_not_conflict_with_a_keyed_one() {
        let sinks = vec![
            sink_entry("printer", Placement::RoundRobin, None),
            sink_entry("warehouse", by_key(&["id"]), None),
        ];

        let plan = wrap_multi_sink_with_repartition(empty_plan(), &sinks, "printer, warehouse");

        let node = repartition_node(&plan).expect("expected a RepartitionNode");
        assert_eq!(node.placement, Placement::ByKey(vec!["id".to_string()]));
    }

    /// A `Forward` plugin transform is planned as round-robin with no
    /// `parallelism`, and relies on this to keep stream `i` on instance `i`.
    #[test]
    fn round_robin_without_a_parallelism_plans_no_exchange() {
        let plan = wrap_with_repartition(
            empty_plan(),
            &Placement::RoundRobin,
            None,
            "forward".to_string(),
        );

        assert!(repartition_node(&plan).is_none());
    }

    /// Print and blackhole neither dedupe nor depend on ordering, so a group of
    /// them widens round-robin — no primary key required.
    #[test]
    fn keyless_multi_sink_group_widens_round_robin() {
        let sinks = vec![
            sink_entry("printer", Placement::RoundRobin, Some(4)),
            sink_entry("void", Placement::RoundRobin, None),
        ];

        let plan = wrap_multi_sink_with_repartition(empty_plan(), &sinks, "printer, void");

        let node = repartition_node(&plan).expect("expected a RepartitionNode");
        assert_eq!(node.placement, Placement::RoundRobin);
        assert_eq!(node.target_parallelism, Some(4));
    }

    // ----- validate_sink_decimal_arb -----

    fn arb_schema(precision: u32, scale: u32) -> arrow_schema::Schema {
        let f = streamling_common::types::decimal_arb::DecimalArbType::field(
            "amount", precision, scale, false,
        )
        .unwrap();
        arrow_schema::Schema::new(vec![f])
    }

    #[test]
    fn validate_sink_decimal_arb_postgres_native() {
        let schema = arb_schema(100, 18);
        validate_sink_decimal_arb(
            &schema,
            streamling_common::types::decimal_arb_capability::ConnectorKind::Postgres,
            None,
            "pg_sink",
        )
        .expect("Postgres at p=100 should be Native");
    }

    #[test]
    fn validate_sink_decimal_arb_clickhouse_rejects_without_directive() {
        let schema = arb_schema(100, 18);
        let err = validate_sink_decimal_arb(
            &schema,
            streamling_common::types::decimal_arb_capability::ConnectorKind::ClickHouse,
            None,
            "ch_sink",
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("ch_sink"), "error names sink: {}", msg);
        assert!(msg.contains("amount"), "error names column: {}", msg);
        assert!(
            msg.contains("coerce_to: string"),
            "error suggests directive: {}",
            msg
        );
    }

    #[test]
    fn validate_sink_decimal_arb_clickhouse_passes_with_directive() {
        let schema = arb_schema(100, 18);
        let directives = vec![streamling_config::ColumnDirective {
            name: "amount".to_string(),
            coerce_to: Some(streamling_config::CoercionTarget::String),
        }];
        validate_sink_decimal_arb(
            &schema,
            streamling_common::types::decimal_arb_capability::ConnectorKind::ClickHouse,
            Some(&directives),
            "ch_sink",
        )
        .expect("ClickHouse with coerce_to: string should be OptInOnly (OK)");
    }

    #[test]
    fn validate_sink_decimal_arb_kafka_json_native() {
        let schema = arb_schema(200, 50);
        validate_sink_decimal_arb(
            &schema,
            streamling_common::types::decimal_arb_capability::ConnectorKind::KafkaJson,
            None,
            "kafka_sink",
        )
        .expect("Kafka JSON should accept any precision");
    }

    #[test]
    fn validate_sink_decimal_arb_plugin_passes_through() {
        // The host hands the batch to the plugin unchanged; a wide-int
        // pipeline into a plugin sink must start, as it did before the type
        // was retired.
        let schema = arb_schema(50, 10);
        validate_sink_decimal_arb(
            &schema,
            streamling_common::types::decimal_arb_capability::ConnectorKind::Plugin,
            None,
            "my_plugin",
        )
        .expect("plugin sinks carry decimal_arb as-is");
    }

    #[test]
    fn validate_sink_decimal_arb_no_decimal_arb_columns_passes() {
        // Schema with only plain types — no decimal_arb fields, validator is a no-op.
        let schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]);
        validate_sink_decimal_arb(
            &schema,
            streamling_common::types::decimal_arb_capability::ConnectorKind::ClickHouse,
            None,
            "any_sink",
        )
        .expect("schema without decimal_arb columns is always OK");
    }

    #[test]
    fn test_normalize_secret_name_hyphens_and_dots() {
        assert_eq!(
            normalize_secret_name("my-webhook.token"),
            "my_webhook_token"
        );
    }

    #[test]
    fn test_normalize_secret_name_uppercase_becomes_lowercase() {
        assert_eq!(normalize_secret_name("MY_TOKEN"), "my_token");
    }

    #[test]
    fn test_normalize_secret_name_mixed() {
        assert_eq!(normalize_secret_name("my-token"), "my_token");
    }

    fn make_secret_maps(
        name: &str,
        header_name: &str,
        header_value: &str,
    ) -> (HashMap<String, String>, HashMap<String, String>) {
        let mut headers = HashMap::new();
        headers.insert(name.to_string(), header_name.to_string());
        let mut values = HashMap::new();
        values.insert(name.to_string(), header_value.to_string());
        (headers, values)
    }

    #[test]
    fn test_merge_secret_into_headers_injects_configured_header() {
        let (secret_headers, secret_values) =
            make_secret_maps("my_token", "Authorization", "Bearer abc123");
        let result = merge_secret_into_headers(
            "my_webhook",
            "my-token",
            None,
            &secret_headers,
            &secret_values,
        )
        .unwrap();
        let headers = result.unwrap();
        assert_eq!(
            headers.get("Authorization").map(String::as_str),
            Some("Bearer abc123")
        );
    }

    #[test]
    fn test_merge_secret_into_headers_injects_arbitrary_header() {
        let (secret_headers, secret_values) =
            make_secret_maps("my_token", "X-Api-Key", "secret-key-123");
        let result = merge_secret_into_headers(
            "my_webhook",
            "my-token",
            None,
            &secret_headers,
            &secret_values,
        )
        .unwrap();
        let headers = result.unwrap();
        assert_eq!(
            headers.get("X-Api-Key").map(String::as_str),
            Some("secret-key-123")
        );
    }

    #[test]
    fn test_merge_secret_into_headers_preserves_other_headers() {
        let (secret_headers, secret_values) =
            make_secret_maps("my_token", "Authorization", "Bearer abc123");
        let mut existing = BTreeMap::new();
        existing.insert("X-Custom".to_string(), "value".to_string());
        let result = merge_secret_into_headers(
            "my_webhook",
            "my-token",
            Some(existing),
            &secret_headers,
            &secret_values,
        )
        .unwrap();
        let headers = result.unwrap();
        assert_eq!(
            headers.get("Authorization").map(String::as_str),
            Some("Bearer abc123")
        );
        assert_eq!(headers.get("X-Custom").map(String::as_str), Some("value"));
    }

    #[test]
    fn test_merge_secret_into_headers_errors_on_header_conflict() {
        let (secret_headers, secret_values) =
            make_secret_maps("my_token", "Authorization", "Bearer abc123");
        let mut conflicting = BTreeMap::new();
        conflicting.insert("Authorization".to_string(), "Bearer explicit".to_string());
        let result = merge_secret_into_headers(
            "my_webhook",
            "my-token",
            Some(conflicting),
            &secret_headers,
            &secret_values,
        );
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("my_webhook") && err.contains("Authorization"));
    }

    #[test]
    fn test_merge_secret_into_headers_errors_on_case_insensitive_conflict() {
        let (secret_headers, secret_values) =
            make_secret_maps("my_token", "Authorization", "Bearer abc123");
        let mut conflicting = BTreeMap::new();
        conflicting.insert("authorization".to_string(), "Bearer explicit".to_string());
        let result = merge_secret_into_headers(
            "my_webhook",
            "my-token",
            Some(conflicting),
            &secret_headers,
            &secret_values,
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_merge_secret_into_headers_missing_secret() {
        let secret_headers = HashMap::new();
        let secret_values = HashMap::new();
        let result = merge_secret_into_headers(
            "my_webhook",
            "missing-secret",
            None,
            &secret_headers,
            &secret_values,
        );
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("missing-secret"));
        assert!(err.contains("STREAMLING__HTTP_SECRET_HEADER__"));
    }

    #[test]
    fn test_merge_secret_into_headers_missing_value() {
        let mut secret_headers = HashMap::new();
        secret_headers.insert("my_token".to_string(), "Authorization".to_string());
        let secret_values = HashMap::new();
        let result = merge_secret_into_headers(
            "my_webhook",
            "my-token",
            None,
            &secret_headers,
            &secret_values,
        );
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("my-token"));
        assert!(err.contains("STREAMLING__HTTP_SECRET_VALUE__"));
    }

    #[test]
    fn test_secret_name_to_resolve_skips_during_dry_run() {
        assert_eq!(secret_name_to_resolve(Some("missing-secret"), true), None);
        assert_eq!(
            secret_name_to_resolve(Some("my-secret"), false),
            Some("my-secret")
        );
    }

    // ------------------------------------------------------------------------
    // build_pipeline_metric_metadata: YAML labels seeded into additional_tags
    // ------------------------------------------------------------------------

    fn build_metadata_from_yaml(yaml: &str) -> HashMap<String, PipelineMetricMetadata> {
        let topology = PipelineTopology::load_from_string(yaml).unwrap();
        let node_contexts = Streamling::build_node_contexts(&topology);
        Streamling::build_pipeline_metric_metadata(&node_contexts, &topology, "test_app")
    }

    #[test]
    fn test_kafka_source_yaml_labels_merged_into_metadata() {
        let yaml = r#"
sources:
  blocks:
    type: kafka
    topic: v2.evm.blocks
    telemetry:
      labels:
        tier: critical
        dataset: v2.evm.blocks
transforms: {}
sinks: {}
"#;
        let map = build_metadata_from_yaml(yaml);
        let meta = map.get(&metric_key("test_app", "blocks")).unwrap();
        assert_eq!(
            meta.additional_tags.get("topic"),
            Some(&"v2.evm.blocks".to_string()),
            "per-type tag `topic` should still be seeded"
        );
        assert_eq!(
            meta.additional_tags.get("tier"),
            Some(&"critical".to_string())
        );
        assert_eq!(
            meta.additional_tags.get("dataset"),
            Some(&"v2.evm.blocks".to_string())
        );
    }

    #[test]
    fn test_yaml_label_preserves_per_type_tag() {
        // Per-type tags (`topic` on Kafka, `table` on ClickHouse, etc.)
        // are reserved at config load — see
        // `source_per_type_reserved_keys` in topology.rs. YAML labels
        // can add new dimensions but cannot override the identity tag
        // the host seeds from node config. Regression for the older v1
        // "YAML wins silently" behavior that could make dashboards go
        // dark without a diagnostic.
        let yaml = r#"
sources:
  blocks:
    type: kafka
    topic: v2.evm.blocks
    telemetry:
      labels:
        dataset: v2.evm.blocks
transforms: {}
sinks: {}
"#;
        let map = build_metadata_from_yaml(yaml);
        let meta = map.get(&metric_key("test_app", "blocks")).unwrap();
        assert_eq!(
            meta.additional_tags.get("topic"),
            Some(&"v2.evm.blocks".to_string()),
            "real topic must remain intact"
        );
        assert_eq!(
            meta.additional_tags.get("dataset"),
            Some(&"v2.evm.blocks".to_string())
        );
    }

    #[test]
    fn test_transform_yaml_labels_merged() {
        let yaml = r#"
sources: {}
transforms:
  enriched:
    type: sql
    primary_key: id
    sql: "SELECT * FROM foo"
    telemetry:
      labels:
        stage: enrichment
sinks: {}
"#;
        let map = build_metadata_from_yaml(yaml);
        let meta = map.get(&metric_key("test_app", "enriched")).unwrap();
        assert_eq!(
            meta.additional_tags.get("stage"),
            Some(&"enrichment".to_string())
        );
    }

    #[test]
    fn test_sink_yaml_labels_merged() {
        let yaml = r#"
sources: {}
transforms: {}
sinks:
  archive:
    type: blackhole
    from: x
    telemetry:
      labels:
        destination: cold-storage
"#;
        let map = build_metadata_from_yaml(yaml);
        let meta = map.get(&metric_key("test_app", "archive")).unwrap();
        assert_eq!(
            meta.additional_tags.get("destination"),
            Some(&"cold-storage".to_string())
        );
    }

    #[test]
    fn test_hybrid_source_labels_propagate_to_phase_children() {
        let yaml = r#"
sources:
  blocks:
    type: hybrid
    bounded_sources:
      - source_type: clickhouse
        table_name: blocks_historic
      - source_type: clickhouse
        table_name: blocks_recent
    unbounded_source:
      source_type: kafka
      topic: blocks_live
    telemetry:
      labels:
        dataset: v2.evm.blocks
        tier: critical
transforms: {}
sinks: {}
"#;
        let map = build_metadata_from_yaml(yaml);

        // Parent source metadata
        let parent = map.get(&metric_key("test_app", "blocks")).unwrap();
        assert_eq!(
            parent.additional_tags.get("dataset"),
            Some(&"v2.evm.blocks".to_string())
        );
        assert_eq!(
            parent.additional_tags.get("tier"),
            Some(&"critical".to_string())
        );

        // Bounded phase 0
        let bounded0 = map
            .get(&metric_key_hybrid_src_bounded("test_app", "blocks", 0))
            .expect("bounded_0 metadata must exist");
        assert_eq!(
            bounded0.additional_tags.get("dataset"),
            Some(&"v2.evm.blocks".to_string())
        );
        assert_eq!(
            bounded0.additional_tags.get("table"),
            Some(&"blocks_historic".to_string()),
            "phase-child keeps its own per-type tag"
        );

        // Bounded phase 1
        let bounded1 = map
            .get(&metric_key_hybrid_src_bounded("test_app", "blocks", 1))
            .expect("bounded_1 metadata must exist");
        assert_eq!(
            bounded1.additional_tags.get("dataset"),
            Some(&"v2.evm.blocks".to_string())
        );
        assert_eq!(
            bounded1.additional_tags.get("table"),
            Some(&"blocks_recent".to_string())
        );

        // Unbounded phase
        let unbounded = map
            .get(&metric_key_hybrid_src_unbounded("test_app", "blocks"))
            .expect("unbounded metadata must exist");
        assert_eq!(
            unbounded.additional_tags.get("dataset"),
            Some(&"v2.evm.blocks".to_string())
        );
        assert_eq!(
            unbounded.additional_tags.get("topic"),
            Some(&"blocks_live".to_string())
        );
    }

    #[test]
    fn test_node_without_telemetry_labels_has_only_per_type_tag() {
        let yaml = r#"
sources:
  blocks:
    type: kafka
    topic: v2.evm.blocks
transforms: {}
sinks: {}
"#;
        let map = build_metadata_from_yaml(yaml);
        let meta = map.get(&metric_key("test_app", "blocks")).unwrap();
        assert_eq!(meta.additional_tags.len(), 1);
        assert_eq!(
            meta.additional_tags.get("topic"),
            Some(&"v2.evm.blocks".to_string())
        );
    }

    #[test]
    fn test_plugin_transform_metric_metadata_keyed_by_composite_key() {
        let yaml = r#"
sources:
  blocks:
    type: kafka
    topic: v2.evm.blocks
transforms:
  token_metadata:
    type: test_transform_plugin
    from: blocks
sinks: {}
"#;
        let map = build_metadata_from_yaml(yaml);
        assert!(
            map.contains_key(&metric_key("test_app", "token_metadata")),
            "plugin transform metadata must be keyed by metric_key(app_id, reference_name)"
        );
        assert!(
            !map.contains_key("token_metadata"),
            "bare reference name is not a registry key; consumers must look up by the composite key"
        );
    }

    // ------------------------------------------------------------------
    // Drain-policy resolution: bounded work always drains; plain streaming
    // fast-exits under `auto` and may be forced either way.
    // ------------------------------------------------------------------

    fn streaming_topology() -> topology::PipelineTopology {
        topology::PipelineTopology::load_from_string(
            r#"
sources:
  blocks:
    type: kafka
    topic: blocks_live
transforms: {}
sinks: {}
"#,
        )
        .unwrap()
    }

    fn hybrid_topology() -> topology::PipelineTopology {
        topology::PipelineTopology::load_from_string(
            r#"
sources:
  blocks:
    type: hybrid
    bounded_sources:
      - source_type: clickhouse
        table_name: blocks_historic
    unbounded_source:
      source_type: kafka
      topic: blocks_live
transforms: {}
sinks: {}
"#,
        )
        .unwrap()
    }

    fn plugin_topology() -> topology::PipelineTopology {
        topology::PipelineTopology::load_from_string(
            r#"
sources:
  blocks:
    type: solana_source
    options:
      start_block: "1000"
      end_block: "2000"
transforms: {}
sinks: {}
"#,
        )
        .unwrap()
    }

    #[test]
    fn drain_policy_auto_fast_exits_plain_streaming() {
        use streamling_config::app_config::DrainPolicy;
        assert!(!Streamling::resolve_drain_policy(
            DrainPolicy::Auto,
            false,
            &streaming_topology()
        ));
    }

    #[test]
    fn drain_policy_auto_drains_bounded_work() {
        use streamling_config::app_config::DrainPolicy;
        // Hybrid source → drain, even without job mode.
        assert!(Streamling::resolve_drain_policy(
            DrainPolicy::Auto,
            false,
            &hybrid_topology()
        ));
        // Job mode → drain, regardless of source kinds.
        assert!(Streamling::resolve_drain_policy(
            DrainPolicy::Auto,
            true,
            &streaming_topology()
        ));
    }

    #[test]
    fn drain_policy_auto_drains_plugin_sources() {
        use streamling_config::app_config::DrainPolicy;
        // A plugin source's boundedness is opaque to the host, so `auto`
        // fails safe and drains even without job mode: a bounded plugin
        // source's drained tail has no replay to recover it.
        assert!(Streamling::resolve_drain_policy(
            DrainPolicy::Auto,
            false,
            &plugin_topology()
        ));
        // Explicit fast is still honored — the operator may know the plugin
        // source is purely streaming.
        assert!(!Streamling::resolve_drain_policy(
            DrainPolicy::Fast,
            false,
            &plugin_topology()
        ));
    }

    #[test]
    fn drain_policy_explicit_forcing() {
        use streamling_config::app_config::DrainPolicy;
        // Explicit drain wins on a streaming topology.
        assert!(Streamling::resolve_drain_policy(
            DrainPolicy::Drain,
            false,
            &streaming_topology()
        ));
        // Explicit fast is honored on a streaming topology…
        assert!(!Streamling::resolve_drain_policy(
            DrainPolicy::Fast,
            false,
            &streaming_topology()
        ));
        // …but clamped to drain when the pipeline has bounded work: a
        // completed job's tail has no replay to recover it.
        assert!(Streamling::resolve_drain_policy(
            DrainPolicy::Fast,
            false,
            &hybrid_topology()
        ));
        assert!(Streamling::resolve_drain_policy(
            DrainPolicy::Fast,
            true,
            &streaming_topology()
        ));
    }

    #[test]
    fn drain_policy_env_name_deserializes() {
        // The env override surface feeds lowercase strings through serde;
        // pin the accepted names so a rename cannot silently break the knob.
        for (name, expected) in [
            ("auto", streamling_config::app_config::DrainPolicy::Auto),
            ("drain", streamling_config::app_config::DrainPolicy::Drain),
            ("fast", streamling_config::app_config::DrainPolicy::Fast),
        ] {
            let parsed: streamling_config::app_config::DrainPolicy =
                serde_yaml::from_str(name).unwrap();
            assert_eq!(parsed, expected);
        }
    }

    // ------------------------------------------------------------------
    // STRM-6281: Kafka sinks require a resolvable, non-empty primary key
    // ------------------------------------------------------------------

    fn pk_test_schema() -> SchemaRef {
        use arrow_schema::{DataType, Field, Schema};
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, true),
        ]))
    }

    /// Reproduces STRM-6281: the abstract-dataset preprocessor emits `primary_key: ""`
    /// for datasets with no primary key in the CMS. That empty string used to reach the
    /// Kafka sink as `Some("")` and crashloop at runtime with
    /// `primary key column '' not found in batch`. It must now fail validation up front.
    #[test]
    fn test_require_primary_key_for_sink_rejects_empty_string() {
        let registry = PrimaryKeyRegistry::new(false);
        let err = registry
            .require_primary_key_for_sink(
                "kafka",
                &Some(String::new()),
                "upstream".to_string(),
                "my_kafka_sink".to_string(),
                &pk_test_schema(),
            )
            .expect_err("empty-string primary key must be rejected for a Kafka sink");
        let msg = err.to_string();
        assert!(
            msg.contains("kafka sink 'my_kafka_sink'") && msg.contains("requires a primary key"),
            "unexpected error message: {msg}"
        );
        // Attributed as a platform error: every dataset is expected to have a primary
        // key, so a missing one is a platform/dataset invariant violation, not a user
        // misconfiguration. `internal == true` is this codebase's "platform error".
        assert!(
            err.is_internal(),
            "missing Kafka sink primary key must be a platform (internal) error"
        );
    }

    /// A whitespace-only / comma-only key string also resolves to zero columns and must be
    /// rejected (it would otherwise reach the sink as a key with no usable columns).
    #[test]
    fn test_require_primary_key_for_sink_rejects_blank_columns() {
        let registry = PrimaryKeyRegistry::new(false);
        let err = registry
            .require_primary_key_for_sink(
                "kafka",
                &Some("  ,  ".to_string()),
                "upstream".to_string(),
                "my_kafka_sink".to_string(),
                &pk_test_schema(),
            )
            .expect_err("blank primary key must be rejected for a Kafka sink");
        assert!(err.to_string().contains("requires a primary key"));
    }

    /// No primary key on the sink and nothing registered upstream to propagate from.
    #[test]
    fn test_require_primary_key_for_sink_rejects_missing_with_no_upstream() {
        let registry = PrimaryKeyRegistry::new(false);
        let err = registry
            .require_primary_key_for_sink(
                "kafka",
                &None,
                "upstream".to_string(),
                "my_kafka_sink".to_string(),
                &pk_test_schema(),
            )
            .expect_err("missing primary key must be rejected for a Kafka sink");
        assert!(err.to_string().contains("requires a primary key"));
    }

    /// An empty key string that propagates down from an upstream node (e.g. a transform
    /// generated for an abstract dataset with no CMS primary key) must also be rejected.
    #[test]
    fn test_require_primary_key_for_sink_rejects_propagated_empty() {
        let registry = PrimaryKeyRegistry::new(false);
        registry.register(
            "abstract_transform".to_string(),
            PrimaryKeyMetadata::new(
                Vec::new(),
                PrimaryKeySource::TopologyDefined,
                "abstract_transform".to_string(),
            ),
        );
        let err = registry
            .require_primary_key_for_sink(
                "kafka",
                &None,
                "abstract_transform".to_string(),
                "my_kafka_sink".to_string(),
                &pk_test_schema(),
            )
            .expect_err("propagated empty primary key must be rejected for a Kafka sink");
        assert!(err.to_string().contains("requires a primary key"));
    }

    /// An explicit primary key on the sink config is accepted.
    #[test]
    fn test_require_primary_key_for_sink_accepts_explicit() {
        let registry = PrimaryKeyRegistry::new(false);
        let pk = registry
            .require_primary_key_for_sink(
                "kafka",
                &Some("id".to_string()),
                "upstream".to_string(),
                "my_kafka_sink".to_string(),
                &pk_test_schema(),
            )
            .expect("explicit primary key should be accepted");
        assert_eq!(pk.columns, vec!["id".to_string()]);
    }

    /// Addresses the runtime-discovery concern: a key the source discovered from its Avro
    /// schema (`SchemaInferred`) and registered must propagate to a Kafka sink that omits
    /// `primary_key`, satisfying the requirement without an explicit config entry.
    #[test]
    fn test_require_primary_key_for_sink_accepts_propagated_from_source() {
        let registry = PrimaryKeyRegistry::new(false);
        registry.register(
            "kafka_source".to_string(),
            PrimaryKeyMetadata::new(
                vec!["id".to_string()],
                PrimaryKeySource::SchemaInferred,
                "kafka_source".to_string(),
            ),
        );
        let pk = registry
            .require_primary_key_for_sink(
                "kafka",
                &None,
                "kafka_source".to_string(),
                "my_kafka_sink".to_string(),
                &pk_test_schema(),
            )
            .expect("propagated primary key should be accepted");
        assert_eq!(pk.columns, vec!["id".to_string()]);
        assert_eq!(pk.source, PrimaryKeySource::Propagated);
    }
}

#[cfg(test)]
mod source_build_tests {
    use super::*;
    use std::io::Write as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use streamling_config::StateBackendConfig;

    static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);

    fn scratch_dir() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "streamling-source-build-{}-{}",
            std::process::id(),
            DIR_SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_csv(dir: &std::path::Path, name: &str) -> String {
        let path = dir.join(name);
        let mut file = std::fs::File::create(&path).unwrap();
        writeln!(file, "id,num").unwrap();
        writeln!(file, "1,10").unwrap();
        path.to_string_lossy().into_owned()
    }

    fn bounded_file_source(path: &str) -> String {
        format!(
            "    type: file\n    path: {path}\n    format: csv\n    mode:\n      type: bounded\n    primary_key: id\n"
        )
    }

    /// A ClickHouse source pointed at a port nothing listens on. Its
    /// constructor is one of the synchronous ones, so it exercises the
    /// blocking-pool path rather than the file source's inline async one, and
    /// a refused connection fails it without waiting out a connect timeout.
    const UNREACHABLE_CLICKHOUSE: &str = "http://127.0.0.1:1";

    fn clickhouse_source(table: &str) -> String {
        format!("    type: clickhouse\n    table_name: {table}\n    primary_key: id\n")
    }

    async fn build(topology_yaml: &str) -> Result<HashMap<String, PreparedSource>> {
        build_with(topology_yaml, |_| {}).await
    }

    async fn build_with(
        topology_yaml: &str,
        configure: impl FnOnce(&mut AppConfig),
    ) -> Result<HashMap<String, PreparedSource>> {
        let topology = PipelineTopology::load_from_string(topology_yaml).unwrap();
        let mut app_config = AppConfig::load().expect("embedded config must load");
        app_config.state_backend = StateBackendConfig::default();
        configure(&mut app_config);
        let node_contexts = Streamling::build_node_contexts(&topology);
        let state_backend_factory =
            Arc::new(StateBackendFactories::new(app_config.state_backend.clone()).unwrap());
        let session_manager = SessionManager::new(100, 10, DynamicTableRegistry::new(), 4).unwrap();
        let shutdown_controller =
            streamling_core::shutdown::ShutdownController::new(std::time::Duration::from_secs(5));
        let checkpoint_control = CheckpointCoordinator::new().control();
        build_source_providers(
            &topology,
            &node_contexts,
            &app_config,
            "test_app",
            &state_backend_factory,
            &session_manager,
            &shutdown_controller,
            &checkpoint_control,
            &sources_of_tables(&topology),
        )
        .await
    }

    /// Every non-plugin source comes back prepared, keyed by reference name.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prepares_every_non_plugin_source() {
        let dir = scratch_dir();
        let a = write_csv(&dir, "a.csv");
        let b = write_csv(&dir, "b.csv");
        let yaml = format!(
            "sources:\n  b_second:\n{}  a_first:\n{}transforms: {{}}\nsinks:\n  out_a:\n    type: print\n    from: a_first\n  out_b:\n    type: print\n    from: b_second\n",
            bounded_file_source(&b),
            bounded_file_source(&a),
        );

        let prepared = build(&yaml).await.expect("both file sources must build");

        assert_eq!(prepared.len(), 2);
        assert!(matches!(
            prepared.get("a_first"),
            Some(PreparedSource::File(_))
        ));
        assert!(matches!(
            prepared.get("b_second"),
            Some(PreparedSource::File(_))
        ));
    }

    /// With several failing sources the reported error is the first one in
    /// name order, not whichever build happened to finish first. `a_bad`
    /// fails only after async I/O (missing file); `b_bad` fails synchronously
    /// on its poll interval, so without the ordering it would win the race.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reports_the_first_failure_in_name_order() {
        let dir = scratch_dir();
        let missing = dir.join("does-not-exist.csv");
        let yaml = format!(
            "sources:\n  b_bad:\n    type: file\n    path: {}\n    format: csv\n    mode:\n      type: continuous\n      poll_interval: not-a-duration\n    primary_key: id\n  a_bad:\n{}transforms: {{}}\nsinks:\n  out_a:\n    type: print\n    from: a_bad\n  out_b:\n    type: print\n    from: b_bad\n",
            missing.display(),
            bounded_file_source(&missing.to_string_lossy()),
        );

        let message = match build(&yaml).await {
            Ok(_) => panic!("both sources must fail to build"),
            Err(err) => err.to_string(),
        };

        assert!(
            message.contains("a_bad"),
            "expected the first source in name order to be reported, got: {message}"
        );
        assert!(
            !message.contains("not-a-duration"),
            "the later source's error must not be the one reported, got: {message}"
        );
    }

    /// A constructor that runs on the blocking pool reports its failure as a
    /// normal build error. The `spawn_blocking` wrapper has its own failure
    /// mode — a panicking or cancelled task resolves as a `JoinError`, not as
    /// the constructor's `Result` — so the path needs its own coverage; the
    /// file-source tests above only reach the inline async one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reports_a_blocking_pool_build_failure() {
        let yaml = format!(
            "sources:\n  ch:\n{}transforms: {{}}\nsinks:\n  out:\n    type: print\n    from: ch\n",
            clickhouse_source("some_table"),
        );

        let message = match build_with(&yaml, |config| {
            config.clickhouse_source.connection.url = UNREACHABLE_CLICKHOUSE.to_string();
        })
        .await
        {
            Ok(_) => panic!("an unreachable ClickHouse must fail the build"),
            Err(err) => err.to_string(),
        };

        assert!(
            message.contains("some_table"),
            "the constructor's own error should survive the blocking task, got: {message}"
        );
        assert!(
            !message.contains("source construction task failed"),
            "a refused connection is a build error, not a join failure, got: {message}"
        );
    }

    /// Name ordering holds across the two build paths, not just within one:
    /// `a_ch` fails on the blocking pool, `b_file` inline. Whichever finishes
    /// first, the reported error is `a_ch`'s.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn orders_failures_across_both_build_paths() {
        let dir = scratch_dir();
        let missing = dir.join("does-not-exist.csv");
        let yaml = format!(
            "sources:\n  b_file:\n{}  a_ch:\n{}transforms: {{}}\nsinks:\n  out_a:\n    type: print\n    from: a_ch\n  out_b:\n    type: print\n    from: b_file\n",
            bounded_file_source(&missing.to_string_lossy()),
            clickhouse_source("some_table"),
        );

        let message = match build_with(&yaml, |config| {
            config.clickhouse_source.connection.url = UNREACHABLE_CLICKHOUSE.to_string();
        })
        .await
        {
            Ok(_) => panic!("both sources must fail to build"),
            Err(err) => err.to_string(),
        };

        assert!(
            message.contains("some_table"),
            "expected the blocking-pool source, first in name order, got: {message}"
        );
    }
}

#[cfg(test)]
mod scan_sharing_tests;

#[cfg(test)]
mod table_restart_tests;

#[cfg(test)]
mod table_sql_tests;

#[cfg(test)]
mod table_tests {
    use super::*;
    use std::io::Write as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use streamling_config::StateBackendConfig;
    use streamling_core::table::plugin::store_plugin_table_backends;
    use streamling_plugin::PluginOptions;
    use streamling_plugin::r#async::PluginAsyncRuntimeObj;
    use streamling_plugin::ffi::PluginMetricsRecorder;
    use streamling_plugin::table_backend::{
        PluginTableBackendContext, PluginTableBackendDescriptor, TableBackendPluginFfiObj,
        TableResult, create_table_backend,
    };
    use streamling_plugin::table_store::testing::{
        FAIL_OPEN, LOCKED_OPENS, MemoryDatabase, MemoryTables, VOLATILE,
    };

    static SEQ: AtomicUsize = AtomicUsize::new(0);

    const TOKENS: &str = "  tokens:\n    type: table\n    backend_type: in_memory\n    primary_key: id\n    sql: SELECT id, num FROM src\n";

    fn csv_source() -> String {
        csv_source_of(&["1,10".to_string()])
    }

    /// `src`, a bounded CSV source with the `rows` of `id,num`.
    pub(super) fn csv_source_of(rows: &[String]) -> String {
        let dir = std::env::temp_dir().join(format!(
            "streamling-table-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("src.csv");
        let mut file = std::fs::File::create(&path).unwrap();
        writeln!(file, "id,num\n{}", rows.join("\n")).unwrap();
        format!(
            "  src:\n    type: file\n    path: {}\n    format: csv\n    mode:\n      type: bounded\n    primary_key: id\n",
            path.display()
        )
    }

    /// Plans `transforms_and_sinks` over a bounded CSV source `src` (`id`,
    /// `num`) without running it.
    async fn dry_run(transforms_and_sinks: &str) -> Result<()> {
        // Scan-sharing handles live in a process-wide registry keyed by metric key.
        let application_id = format!("table_test_{}", SEQ.fetch_add(1, Ordering::SeqCst));
        // A dry run never opens a table backend.
        pipeline(
            &application_id,
            transforms_and_sinks,
            &[(FAIL_OPEN, "panic")],
        )?
        .start_with(true)
        .await
    }

    fn pipeline(
        application_id: &str,
        transforms_and_sinks: &str,
        options: &[(&str, &str)],
    ) -> Result<Streamling> {
        let yaml = format!("sources:\n{}{transforms_and_sinks}", csv_source());
        pipeline_of(application_id, &yaml, options)
    }

    /// A pipeline whose table backend `memory` is a [`MemoryTables`] with
    /// `options`.
    pub(super) fn pipeline_of(
        application_id: &str,
        yaml: &str,
        options: &[(&str, &str)],
    ) -> Result<Streamling> {
        extern "C" fn create(
            context: PluginTableBackendContext,
            options: PluginOptions,
            _: PluginAsyncRuntimeObj,
            metrics: PluginMetricsRecorder,
        ) -> TableResult<TableBackendPluginFfiObj> {
            create_table_backend::<MemoryTables>(context, options, metrics)
        }
        let descriptor = PluginTableBackendDescriptor {
            id: "memory".into(),
            create,
        };
        store_plugin_table_backends(vec![descriptor].into());

        let topology = PipelineTopology::load_from_string(yaml)?;
        let mut app_config = AppConfig::load().expect("embedded config must load");
        app_config.state_backend = StateBackendConfig::default();
        app_config.application_id = application_id.to_string();
        let options = options
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()));
        app_config
            .table
            .backends
            .insert("memory".to_string(), options.collect());
        Ok(Streamling::new(app_config, topology))
    }

    async fn dry_run_error(transforms_and_sinks: &str) -> String {
        match dry_run(transforms_and_sinks).await {
            Ok(()) => panic!("expected the pipeline to be rejected"),
            Err(err) => err.to_string(),
        }
    }

    #[test]
    fn the_sources_of_tables_are_those_whose_rows_reach_one() {
        let source = "{ type: kafka, topic: t, primary_key: id }";
        let topology = PipelineTopology::load_from_string(&format!(
            "sources:\n  src: {source}\n  other: {source}\ntransforms:\n{}{}{VOLUMES}  reader:\n    type: sql\n    primary_key: id\n    sql: SELECT id, lookup_eq('tokens', 'id', id, 'num') AS num FROM other\nsinks:\n  out: {{ type: print, from: reader }}\n",
            "  clean:\n    type: sql\n    primary_key: id\n    sql: SELECT id, num FROM src WHERE num > 0\n",
            TOKENS.replace("FROM src", "FROM clean"),
        ))
        .unwrap();
        assert_eq!(
            sources_of_tables(&topology),
            HashSet::from(["src".to_string()])
        );
    }

    #[test]
    fn the_sources_of_aggregates_are_those_whose_rows_reach_one() {
        let source = "{ type: kafka, topic: t, primary_key: id }";
        let topology = PipelineTopology::load_from_string(&format!(
            "sources:\n  src: {source}\n  other: {source}\ntransforms:\n  clean:\n    type: sql\n    primary_key: id\n    sql: SELECT id, num FROM src WHERE num > 0\nsinks:\n  out: {{ type: print, from: other }}\n  totals: {{ type: postgres_aggregate, from: clean, schema: s, landing_table: l, agg_table: a, primary_key: id, group_by: {{}}, aggregate: {{ n: {{ fn: count }} }} }}\n",
        ))
        .unwrap();
        assert_eq!(
            sources_of_aggregates(&topology),
            HashSet::from(["src".to_string()])
        );
    }

    const VOLUMES: &str = "  volumes:\n    type: table_agg\n    sql: SELECT num, count(*) AS n FROM tokens GROUP BY num\n";

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn plans_a_table_agg_read_by_lookups() {
        for lookup in [
            "lookup_eq('volumes', 'num', num, 'n')",
            "lookup_row('volumes', 'num', num)",
            "lookup_exists('volumes', 'num', num)",
        ] {
            dry_run(&format!(
                "transforms:\n{TOKENS}{VOLUMES}  reader:\n    type: sql\n    primary_key: id\n    sql: SELECT id, {lookup} AS looked_up FROM src\nsinks:\n  out:\n    type: print\n    from: reader\n"
            ))
            .await
            .unwrap_or_else(|err| panic!("a table_agg read by {lookup} must plan: {err}"));
        }
    }

    /// Binding lookups to their batch's position changes no schema: `SELECT
    /// *` over a reader, a transform reading it and a sink all plan.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn plans_readers_of_lookups_bound_to_positions() {
        dry_run(&format!(
            "transforms:\n{TOKENS}{VOLUMES}  reader:\n    type: sql\n    primary_key: id\n    sql: SELECT *, lookup_eq('tokens', 'id', id, 'num') AS token_num FROM src WHERE lookup_eq('volumes', 'num', num, 'n') > 0\n  downstream:\n    type: sql\n    primary_key: id\n    sql: SELECT * FROM reader\nsinks:\n  out:\n    type: print\n    from: reader\n  downstream_out:\n    type: print\n    from: downstream\n"
        ))
        .await
        .expect("readers of position-bound lookups must plan");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rejects_reading_a_table_agg_by_name() {
        for readers in [
            "  reader:\n    type: sql\n    primary_key: num\n    sql: SELECT num, n FROM volumes\nsinks:\n  out:\n    type: print\n    from: reader\n",
            "sinks:\n  out:\n    type: print\n    from: volumes\n",
        ] {
            let err = dry_run_error(&format!("transforms:\n{TOKENS}{VOLUMES}{readers}")).await;
            assert!(
                err.contains(
                    "'volumes' is a table_agg; read it with lookup_eq, lookup_row, lookup_exists"
                ),
                "{readers}: {err}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn plans_a_table_read_by_a_sql_transform_and_a_sink() {
        dry_run(&format!(
            "transforms:\n{TOKENS}  big:\n    type: sql\n    primary_key: id\n    sql: SELECT id FROM tokens WHERE num > 5\nsinks:\n  out:\n    type: print\n    from: tokens\n  big_out:\n    type: print\n    from: big\n"
        ))
        .await
        .expect("a table with direct-scan readers must plan");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn plans_a_lookup_reader_before_its_table_in_name_order() {
        dry_run(
            "transforms:\n  m_prep:\n    type: sql\n    primary_key: id\n    sql: SELECT id, num FROM src\n  z_rates:\n    type: table\n    backend_type: in_memory\n    primary_key: id\n    sql: SELECT id, num FROM m_prep\n  a_reader:\n    type: sql\n    primary_key: id\n    sql: SELECT id, lookup_eq('z_rates', 'id', id, 'num') AS rate FROM src\nsinks:\n  out:\n    type: print\n    from: a_reader\n",
        )
        .await
        .expect("a lookup reader must plan after its table");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn plans_a_table_without_readers() {
        dry_run(&format!("transforms:\n{TOKENS}sinks: {{}}\n"))
            .await
            .expect("a reader-less table must plan");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rejects_stateful_table_sql() {
        for (sql, expected) in [
            (
                "SELECT id, count(*) AS n FROM src GROUP BY id",
                "unsupported plan",
            ),
            (
                "SELECT a.id FROM src a JOIN src b ON a.id = b.id",
                "JOIN queries not supported",
            ),
        ] {
            let err = dry_run_error(&format!(
                "transforms:\n  tokens:\n    type: table\n    backend_type: in_memory\n    primary_key: id\n    sql: {sql}\nsinks: {{}}\n"
            ))
            .await;
            assert!(err.contains(expected), "{sql}: {err}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rejects_table_sql_beyond_projection_and_filter() {
        for sql in [
            "SELECT id, num FROM src UNION ALL SELECT id, num FROM src",
            "SELECT unnest(make_array(id, num)) AS id, _gs_op FROM src",
        ] {
            let err = dry_run_error(&format!(
                "transforms:\n  tokens:\n    type: table\n    backend_type: in_memory\n    primary_key: id\n    sql: {sql}\nsinks: {{}}\n"
            ))
            .await;
            assert!(
                err.contains("only Projection and Filter SQL queries are supported"),
                "{sql}: {err}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rejects_a_primary_key_missing_from_the_table_sql() {
        let err = dry_run_error(
            "transforms:\n  tokens:\n    type: table\n    backend_type: in_memory\n    primary_key: address\n    sql: SELECT id, num FROM src\nsinks: {}\n",
        )
        .await;
        assert!(err.contains("not found in schema"), "{err}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rejects_a_blank_primary_key() {
        let err = dry_run_error(
            "transforms:\n  tokens:\n    type: table\n    backend_type: in_memory\n    primary_key: \"\"\n    sql: SELECT id, num FROM src\nsinks: {}\n",
        )
        .await;
        assert!(
            err.contains("primary_key must name at least one column"),
            "{err}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rejects_a_node_without_gs_op_where_it_is_read() {
        let handler = "  out: { type: handler, from: src, url: 'http://127.0.0.1:1/', primary_key: id, schema_override: { _gs_op: null } }\n";
        for (reader, sink) in [
            ("o", "type: print"),
            ("o", "type: webhook, url: 'http://127.0.0.1:1/'"),
            (
                "o",
                "type: kafka, topic: t, topic_partitions: 1, data_format: json",
            ),
            (
                "o",
                "type: postgres, schema: public, table: t, primary_key: id",
            ),
            ("o", "type: clickhouse, table: t, primary_key: id"),
            ("next", "type: blackhole"),
        ] {
            let next = match reader {
                "next" => {
                    "  next: { type: handler, from: out, url: 'http://127.0.0.1:1/', primary_key: id }\n"
                }
                _ => "",
            };
            let err = dry_run_error(&format!(
                "transforms:\n{handler}{next}sinks:\n  o: {{ from: {}, {sink} }}\n",
                if next.is_empty() { "out" } else { "next" }
            ))
            .await;
            assert!(
                err.contains(&format!(
                    "'{reader}' reads 'out', which has no `_gs_op` column"
                )),
                "{sink}: {err}"
            );
        }
        dry_run(&format!(
            "transforms:\n{handler}sinks:\n  o: {{ type: blackhole, from: out }}\n"
        ))
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sql_reads_any_transform() {
        for node in [
            "type: sql, parallelism: 2, sql: SELECT * FROM src",
            "type: script, from: src, language: javascript, script: 'function(row) { return row; }'",
            "type: script, parallelism: 2, batch_size: 5, from: src, language: javascript, script: 'function(row) { return row; }'",
            "type: handler, from: src, url: 'http://127.0.0.1:1/'",
            "type: handler, parallelism: 2, batch_size: 5, from: src, url: 'http://127.0.0.1:1/'",
        ] {
            for parallelism in ["", "parallelism: 4, "] {
                dry_run(&format!(
                    "transforms:\n  a: {{ primary_key: id, {node} }}\n  out: {{ type: sql, primary_key: id, {parallelism}sql: 'SELECT id, num + 1 AS num FROM a' }}\nsinks:\n  o: {{ type: print, from: out }}\n"
                ))
                .await
                .unwrap_or_else(|err| panic!("{node} {parallelism}: {err}"));
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sql_reads_the_columns_that_a_handler_returns() {
        let read = |sql: &str, overrides: &str| {
            format!(
                "transforms:\n  a: {{ type: handler, from: src, url: 'http://127.0.0.1:1/', primary_key: id, schema_override: {overrides} }}\n  out: {{ type: sql, primary_key: id, sql: '{sql}' }}\nsinks:\n  o: {{ type: print, from: out }}\n"
            )
        };
        let overrides = "{ num: null, name: Utf8 }";
        dry_run(&read("SELECT id, upper(name) AS name FROM a", overrides))
            .await
            .unwrap();
        let err = dry_run_error(&read("SELECT id, num FROM a", overrides)).await;
        assert!(err.contains("No field named num"), "{err}");
        let err = dry_run_error(&read("SELECT id FROM a", "{ name: Text }")).await;
        assert!(err.contains("unknown type 'Text' of 'name'"), "{err}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rejects_a_sql_transform_joining_a_table() {
        let err = dry_run_error(&format!(
            "transforms:\n{TOKENS}  joined:\n    type: sql\n    primary_key: id\n    sql: SELECT s.id FROM src s JOIN tokens t ON s.id = t.id\nsinks:\n  out:\n    type: print\n    from: joined\n"
        ))
        .await;
        assert!(err.contains("JOIN queries not supported"), "{err}");
    }

    fn table(name: &str, backend: &str, fields: &str) -> String {
        format!(
            "  {name}:\n    type: table\n    backend_type: {backend}\n    primary_key: id\n    sql: SELECT id, num FROM src\n{fields}"
        )
    }

    const BLACKHOLE: &str = "sinks:\n  out:\n    type: blackhole\n    from: tokens\n";
    const PRINT: &str = "sinks:\n  out:\n    type: print\n    from: tokens\n";
    const RESET: &str = "    on_schema_change: reset\n";

    /// `dry_run` configures the backend to panic if it is opened.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dry_run_checks_the_table_backend_without_opening_it() {
        let durable = table("tokens", "memory", "");
        let mixed = table("extra", "in_memory", RESET);
        dry_run(&format!(
            "transforms:\n{durable}{mixed}{VOLUMES}{BLACKHOLE}"
        ))
        .await
        .expect("in_memory tables can stand beside one plugin backend");

        let other = table("extra", "other", "");
        let missing = table("tokens", "missing", "");
        for (transforms_and_sinks, expected) in [
            (
                format!("{missing}{BLACKHOLE}"),
                "no table backend 'missing'",
            ),
            (
                format!("{durable}{other}{BLACKHOLE}"),
                "tables use the backends [memory, other]",
            ),
        ] {
            let err = dry_run_error(&format!("transforms:\n{transforms_and_sinks}")).await;
            assert!(err.contains(expected), "{err}");
        }

        for (setting, value, expected) in [
            (
                "max_dead_ratio",
                "low",
                "max_dead_ratio must be a number, got 'low'",
            ),
            (
                "max_dead_ratio",
                "0",
                "max_dead_ratio must be a positive number",
            ),
            ("dead_ratio", "0.1", "in_memory has no setting 'dead_ratio'"),
        ] {
            let transforms = format!(
                "transforms:\n{}{BLACKHOLE}",
                table("tokens", "in_memory", "")
            );
            let mut run = pipeline("invalid", &transforms, &[]).unwrap();
            let settings = [(setting.to_string(), value.to_string())];
            let backends = &mut run.app_config.table.backends;
            backends.insert("in_memory".to_string(), settings.into());
            let err = run.start_with(true).await.unwrap_err().to_string();
            assert!(err.contains(expected), "{err}");
        }

        let invalid = [(LOCKED_OPENS, "many")];
        let invalid = pipeline(
            "invalid",
            &format!("transforms:\n{durable}{BLACKHOLE}"),
            &invalid,
        );
        let err = invalid.unwrap().start_with(true).await.unwrap_err();
        assert!(
            err.to_string().contains("locked_opens must be a number"),
            "{err}"
        );
    }

    /// What can't be replayed is only refused beside a durable backend.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durable_tables_need_a_pipeline_that_can_be_replayed() {
        let durable = table("tokens", "memory", "");
        let seen = "  seen:\n    type: dynamic_table\n    backend_type: InMemory\n    backend_entity_name: seen\n";
        for (transforms, sinks, expected) in [
            (durable.clone(), PRINT, "sink 'out' can't be replayed"),
            (
                format!("{durable}{seen}"),
                BLACKHOLE,
                "transform 'seen' can't be restored",
            ),
            (
                table("tokens", "memory", RESET),
                BLACKHOLE,
                "on_schema_change: reset",
            ),
        ] {
            let transforms_and_sinks = format!("transforms:\n{transforms}{sinks}");
            let err = dry_run_error(&transforms_and_sinks).await;
            assert!(err.contains(expected), "{err}");
            pipeline("volatile", &transforms_and_sinks, &[(VOLATILE, "")])
                .unwrap()
                .start_with(true)
                .await
                .expect("a volatile backend has nothing to replay onto");
            dry_run(
                &transforms_and_sinks.replace("backend_type: memory", "backend_type: in_memory"),
            )
            .await
            .expect("neither has an in_memory table");
        }
    }

    /// The end of a run shuts its process down, so it gets one of its own: runs
    /// `test` in a child process and returns whether this is the child.
    pub(super) fn in_a_child_process(test: &str) -> bool {
        in_child_processes(test, 1).is_some()
    }

    /// Like [`in_a_child_process`] for several `runs`, a few at a time. Returns
    /// which of them this child is.
    pub(super) fn in_child_processes(test: &str, runs: usize) -> Option<usize> {
        const CHILD: &str = "STREAMLING_TABLE_TEST_CHILD";
        if let Ok(run) = std::env::var(CHILD) {
            return Some(run.parse().unwrap());
        }
        let next = AtomicUsize::new(0);
        let run_children = || {
            loop {
                let run = next.fetch_add(1, Ordering::SeqCst);
                if run >= runs {
                    return;
                }
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "--nocapture"])
                    .arg(test)
                    .env(CHILD, run.to_string())
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{}{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        };
        std::thread::scope(|scope| {
            for _ in 0..runs.min(4) {
                scope.spawn(run_children);
            }
        });
        None
    }

    #[test]
    fn a_table_emits_the_rows_it_stored() {
        if !in_a_child_process("table_tests::a_table_emits_the_rows_it_stored") {
            return;
        }
        let rows: Vec<String> = (0..64).map(|id| format!("{id},{id}")).collect();
        let yaml = format!(
            "sources:
{}transforms:
  other:
    type: table
    backend_type: in_memory
    primary_key: id
    sql: SELECT id, random() AS r FROM src
  tokens:
    type: table
    backend_type: memory
    primary_key: id
    sql: SELECT id, random() AS r, lookup_eq('other', 'id', id, 'r') AS other_r FROM src WHERE random() < 0.5
  read:
    type: sql
    primary_key: id
    sql: SELECT id, r = lookup_eq('tokens', 'id', id, 'r') AS same, other_r = lookup_eq('other', 'id', id, 'r') AS other_same FROM tokens
sinks:
  out: {{ type: memory, from: read }}
",
            csv_source_of(&rows)
        );
        let pipeline = pipeline_of("emitted_rows", &yaml, &[]).unwrap();
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(pipeline.start())
            .unwrap();
        let emitted: Vec<String> = table_restart_tests::sink_json("out");
        assert!(!emitted.is_empty());
        for row in &emitted {
            assert!(
                row.contains(r#""same":true,"other_same":true"#),
                "{row} isn't the stored row: {emitted:?}"
            );
        }
        assert_eq!(
            emitted.len(),
            MemoryDatabase::of("emitted_rows").rows("tokens").len()
        );
    }

    #[test]
    fn a_run_commits_the_rows_of_durable_tables() {
        if !in_a_child_process("table_tests::a_run_commits_the_rows_of_durable_tables") {
            return;
        }
        let tables = [
            table("tokens", "memory", ""),
            table("extra", "in_memory", ""),
        ]
        .concat();
        let transforms_and_sinks = format!("transforms:\n{tables}{VOLUMES}{BLACKHOLE}");
        let options = [(LOCKED_OPENS, "1")];
        let run = pipeline("durable_run", &transforms_and_sinks, &options).unwrap();
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(run.start())
            .unwrap();
        let database = MemoryDatabase::of("durable_run");
        assert!(database.epoch() > 0);
        let rows = database.rows("tokens");
        assert_eq!(
            rows.len(),
            3,
            "the row, and its group's state and output: {rows:?}"
        );
        assert!(database.rows("extra").is_empty());
        let commits = database.commits.lock();
        assert!(commits.last().unwrap().2, "{commits:?}");
        drop(commits);

        let changed = transforms_and_sinks.replacen("num FROM src", "num + 1 AS num FROM src", 1);
        let changed = pipeline("durable_run", &changed, &[]).unwrap();
        let err = tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(changed.start())
            .unwrap_err()
            .to_string();
        assert!(err.contains("transforms.tokens.sql was"), "{err}");
    }
}

#[cfg(test)]
mod drain_physical_plan_tests {
    use super::*;

    /// `drain_physical_plan` must drop each yielded `RecordBatch` immediately
    /// rather than buffering the entire stream in a `Vec` like `collect()`, and
    /// must still surface mid-stream errors.
    #[tokio::test]
    async fn drain_physical_plan_drops_batches_without_retaining_them() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::execution::{SendableRecordBatchStream, TaskContext};
        use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use datafusion::physical_plan::{
            DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
        };
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        #[derive(Debug)]
        struct TrackingExec {
            schema: SchemaRef,
            cache: Arc<PlanProperties>,
            live_batches: Arc<AtomicUsize>,
            peak_live: Arc<AtomicUsize>,
            retained_after_yield: Arc<AtomicBool>,
            fail_on_third: bool,
        }

        impl DisplayAs for TrackingExec {
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter,
            ) -> std::fmt::Result {
                write!(f, "TrackingExec")
            }
        }

        impl ExecutionPlan for TrackingExec {
            fn name(&self) -> &'static str {
                "TrackingExec"
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                &self.cache
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![]
            }

            fn with_new_children(
                self: Arc<Self>,
                _children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
                Ok(self)
            }

            fn execute(
                &self,
                _partition: usize,
                _context: Arc<TaskContext>,
            ) -> datafusion::common::Result<SendableRecordBatchStream> {
                let schema = Arc::clone(&self.schema);
                let live = Arc::clone(&self.live_batches);
                let peak = Arc::clone(&self.peak_live);
                let retained_after_yield = Arc::clone(&self.retained_after_yield);
                let fail_on_third = self.fail_on_third;

                struct State {
                    i: i64,
                    prev: Option<std::sync::Weak<Int64Array>>,
                    done: bool,
                }

                let stream = futures::stream::unfold(
                    State {
                        i: 0,
                        prev: None,
                        done: false,
                    },
                    move |mut state| {
                        let schema = Arc::clone(&schema);
                        let live = Arc::clone(&live);
                        let peak = Arc::clone(&peak);
                        let retained_after_yield = Arc::clone(&retained_after_yield);
                        async move {
                            if state.done {
                                return None;
                            }
                            if let Some(prev) = state.prev.take() {
                                if prev.strong_count() > 0 {
                                    retained_after_yield.store(true, Ordering::SeqCst);
                                } else {
                                    live.fetch_sub(1, Ordering::SeqCst);
                                }
                            }
                            if state.i >= 10 {
                                return None;
                            }
                            if fail_on_third && state.i == 2 {
                                state.done = true;
                                return Some((
                                    Err(datafusion::common::DataFusionError::Execution(
                                        "boom on batch 2".to_string(),
                                    )),
                                    state,
                                ));
                            }
                            let arr = Arc::new(Int64Array::from(vec![state.i; 64]));
                            state.prev = Some(Arc::downgrade(&arr));
                            let cur = live.fetch_add(1, Ordering::SeqCst) + 1;
                            peak.fetch_max(cur, Ordering::SeqCst);
                            let batch =
                                RecordBatch::try_new(schema, vec![arr as ArrayRef]).unwrap();
                            state.i += 1;
                            Some((Ok(batch), state))
                        }
                    },
                );

                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    Arc::clone(&self.schema),
                    stream,
                )))
            }
        }

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));

        let peak_live = Arc::new(AtomicUsize::new(0));
        let retained_after_yield = Arc::new(AtomicBool::new(false));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(TrackingExec {
            schema: Arc::clone(&schema),
            cache: Arc::clone(&cache),
            live_batches: Arc::new(AtomicUsize::new(0)),
            peak_live: Arc::clone(&peak_live),
            retained_after_yield: Arc::clone(&retained_after_yield),
            fail_on_third: false,
        });
        let ctx = datafusion::prelude::SessionContext::new();
        drain_physical_plan(plan, ctx.task_ctx()).await.unwrap();
        assert!(
            !retained_after_yield.load(Ordering::SeqCst),
            "previous batch must be dropped before the next batch is pulled"
        );
        assert_eq!(
            peak_live.load(Ordering::SeqCst),
            1,
            "at most 1 batch should be live at a time while draining"
        );

        let failing_plan: Arc<dyn ExecutionPlan> = Arc::new(TrackingExec {
            schema,
            cache,
            live_batches: Arc::new(AtomicUsize::new(0)),
            peak_live: Arc::new(AtomicUsize::new(0)),
            retained_after_yield: Arc::new(AtomicBool::new(false)),
            fail_on_third: true,
        });
        let err = drain_physical_plan(failing_plan, ctx.task_ctx())
            .await
            .expect_err("mid-stream error must propagate");
        assert!(err.to_string().contains("boom on batch 2"), "{err}");
    }
}
