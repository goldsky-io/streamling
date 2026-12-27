use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::table_providers::clickhouse::{ClickHouseClient, ClickHouseTableProvider, run_blocking};
use crate::table_providers::kafka::KafkaSourceTableProvider;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions, new_null_array};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use streamling_config::AppConfig;
use streamling_core::checkpoints::channels::{subscribe_with_id, unsubscribe};
use streamling_core::checkpoints::checkpoint_management::{
    CHECKPOINT_COORDINATOR_CHANNEL, CheckpointControl, CheckpointEpoch, CheckpointMessage,
    enrich_batch_metadata_with_checkpoints, extract_checkpoint_messages, last_marker_epoch, now_ms,
};
use streamling_core::checkpoints::positions::SourcePositions;
use streamling_core::data::COLUMN_NAME_OP;
use streamling_core::error::{ResultExt, StreamlingError};
use streamling_core::operators::wrapping::WrappingSourceTableProvider;
use streamling_core::session::SessionManager;
use streamling_core::side_output::{SourceSideOutput, SupportsSideOutputs};
use streamling_core::table::source::{Position, TableSource, entry};
use streamling_core::telemetry::provider::{
    metric_key, metric_key_hybrid_src_bounded, metric_key_hybrid_src_unbounded,
};
use streamling_core::telemetry::task_wait::{ReservedMeter, TaskWaitMeter};
use streamling_core::topology::{
    HybridBoundedSource, HybridOffsetTable, HybridUnboundedSource, Telemetry,
};
use streamling_core::utils::parse_primary_key_columns;
use streamling_core::{streamling_err, streamling_user_bail};
use streamling_state::{StateKey, StateOperatorBackend, StateOperatorBackendFactory};
use tokio::sync::RwLock;
use tracing::{debug, error, info, warn};

#[async_trait]
pub trait OffsetProvider: Send + Sync + Debug {
    async fn get_offsets(&self) -> DataFusionResult<HashMap<i32, u32>>;
}

/// Probe whether a bounded phase source has its own persisted cursor state.
/// Unwraps the standard `WrappingSourceTableProvider` if present, then
/// dispatches to each supported concrete source type. Unknown types
/// (including most test mocks) report no state.
///
/// Assumes single-level wrapping: today every hybrid bounded source is
/// either bare or wrapped exactly once in `WrappingSourceTableProvider`.
/// If a future wrapper layer (e.g. filter or projection passthrough) is
/// inserted between Wrapping and the concrete source, this probe will
/// silently return false and recovery will regress to first-run. If that
/// happens, extend this function or expose a recursive unwrap helper on
/// `WrappingSourceTableProvider`.
fn bounded_has_persisted_state(source: &Arc<dyn TableProvider>) -> bool {
    let inner_arc = source
        .downcast_ref::<WrappingSourceTableProvider>()
        .map(|w| w.get_inner());
    let inner: &dyn TableProvider = match &inner_arc {
        Some(arc) => arc.as_ref(),
        None => source.as_ref(),
    };

    if let Some(ch) = inner.downcast_ref::<ClickHouseTableProvider>() {
        return ch.has_persisted_source_state();
    }

    #[cfg(test)]
    if let Some(mock) = inner.downcast_ref::<tests::MockStatefulBoundedProvider>() {
        return mock.has_persisted_state();
    }

    false
}

fn state_key(reference_name: &str) -> StateKey {
    StateKey(format!("hybrid_source_{reference_name}_v1"))
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct HybridSourceState {
    pub current_phase: usize,
    pub completed_phases: Vec<bool>,
    pub unbounded_offsets: Option<HashMap<i32, u32>>,
}

/// Hybrid source state machine configuration.
///
/// The hybrid source progresses through the following states:
///
/// ```text
///  +-------------+
///  |   INITIAL   |
///  +------+------+
///         |
///         | (start)
///         v
///  +-------------+       (stream_ends)        +-------------+
///  | BOUNDED[0]  | --------------------------> | BOUNDED[1]  |
///  +-------------+                              +------+------+
///                                                      |
///                                                      | (stream_ends)
///                                                      v
///                                               +-------------+
///                                               |     ...     |
///                                               +------+------+
///                                                      |
///                                                      | (stream_ends)
///                                                      v
///                                               +-------------+       (stream_ends)        +-------------+
///                                               | BOUNDED[N]  | --------------------------> | UNBOUNDED   |
///                                               +-------------+                              +------+------+
///                                                                                                    |
///                                                                                                    | (stream_ends)
///                                                                                                    v
///                                                                                             +-------------+
///                                                                                             |  FINISHED   |
///                                                                                             +-------------+
/// ```
///
/// State Transitions:
/// - INITIAL -> BOUNDED[0]: Automatic on creation
/// - BOUNDED[i] -> BOUNDED[i+1]: When bounded source stream ends
/// - BOUNDED[N] -> UNBOUNDED: When last bounded source stream ends (seeds the offsets snapshotted via offset_provider before BOUNDED[N] started)
/// - UNBOUNDED -> FINISHED: When unbounded stream ends (typically runs indefinitely)
#[derive(Clone, Debug)]
pub struct HybridSourceConfig {
    pub bounded_sources: Vec<Arc<dyn TableProvider>>,
    pub unbounded_source: Arc<dyn TableProvider>,
    pub offset_provider: Option<Arc<dyn OffsetProvider>>,
    /// When true, terminate after all bounded phases complete instead of transitioning to unbounded.
    pub job_mode: bool,
}

#[derive(Clone)]
pub struct HybridTableProvider {
    pub config: HybridSourceConfig,
    schema: SchemaRef,
    state_backend: Arc<dyn StateOperatorBackend<HybridSourceState>>,
    pub state: Arc<RwLock<HybridSourceState>>,
    /// The phase the persisted state names. It trails `state.current_phase`
    /// until a Finalizer covers the finished phase's tail. The lock also
    /// serializes state writes.
    committed_phase: Arc<tokio::sync::Mutex<usize>>,
    reference_name: String,
    session_manager: SessionManager,
    /// Control handle for the checkpoint coordinator. When set, this source
    /// begins a terminal checkpoint and emits its marker/finalizer inline after
    /// the last batch when it completes (job mode) or when shutdown is
    /// requested (streaming mode). `None` outside a running pipeline (tests).
    checkpoint_control: Option<CheckpointControl>,
    /// Process-wide shutdown signal. When it flips true the source drains its
    /// current phase, emits the terminal checkpoint, and ends its stream
    /// instead of advancing to the next phase. `None` in tests.
    shutdown_rx: Option<tokio::sync::watch::Receiver<bool>>,
    /// The run loop's shutdown scope: the hybrid driver, marker forwarder,
    /// and shutdown watcher spawn through it so the teardown drain ladder
    /// tracks them. `None` in tests (direct construction).
    scope: Arc<streamling_core::shutdown::ComponentScope>,
    tables: Option<HybridTables>,
}

/// The two handles on the tables' checkpoints: one for the position of the whole
/// source, and one through which the running phase reports its own.
#[derive(Clone)]
struct HybridTables {
    source: TableSource,
    phases: TableSource,
}

impl Debug for HybridTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridTableProvider")
            .field("reference_name", &self.reference_name)
            .field("config", &self.config)
            .field("schema", &self.schema)
            .finish()
    }
}

impl HybridTableProvider {
    /// Shutdown the Kafka consumer if the unbounded source is Kafka
    pub fn shutdown(&self) {
        if let Some(kafka_provider) = self
            .config
            .unbounded_source
            .downcast_ref::<KafkaSourceTableProvider>()
        {
            info!("Shutting down kafka table provider");
            kafka_provider.shutdown();
            info!("Successfully shutdown kafka table provider");
        }
    }

    /// Propagate a side output to all inner phase sources so it sees pre-filter data.
    pub fn add_side_output_to_inner_sources(&self, side_output: Arc<dyn SourceSideOutput>) {
        for source in &self.config.bounded_sources {
            if let Some(wrapping) = source.downcast_ref::<WrappingSourceTableProvider>() {
                wrapping.add_side_output(side_output.clone());
            }
        }
        if let Some(wrapping) = self
            .config
            .unbounded_source
            .downcast_ref::<WrappingSourceTableProvider>()
        {
            wrapping.add_side_output(side_output);
        }
    }
}

impl HybridTableProvider {
    pub fn new(
        reference_name: String,
        config: HybridSourceConfig,
        schema: SchemaRef,
        state_backend: Arc<dyn StateOperatorBackend<HybridSourceState>>,
        session_manager: SessionManager,
    ) -> DataFusionResult<Self> {
        Self::validate_schemas(&config.bounded_sources, &config.unbounded_source)?;

        let initial_state = HybridSourceState {
            completed_phases: vec![false; config.bounded_sources.len()],
            ..Default::default()
        };

        let provider = Self {
            config,
            schema,
            state_backend,
            state: Arc::new(RwLock::new(initial_state)),
            committed_phase: Arc::default(),
            reference_name,
            session_manager,
            checkpoint_control: None,
            shutdown_rx: None,
            scope: streamling_core::shutdown::ComponentScope::detached("hybrid-source"),
            tables: None,
        };

        Ok(provider)
    }

    /// Attach the checkpoint control handle so this source begins the terminal
    /// checkpoint when it completes / shuts down. Builder-style so the provider
    /// can be configured before being wrapped in an `Arc`.
    pub fn with_checkpoint_control(mut self, control: CheckpointControl) -> Self {
        self.checkpoint_control = Some(control);
        self
    }

    /// Attach the process-wide shutdown signal so this source drains and emits
    /// the terminal checkpoint on SIGTERM instead of advancing phases.
    pub fn with_shutdown(mut self, shutdown_rx: tokio::sync::watch::Receiver<bool>) -> Self {
        self.shutdown_rx = Some(shutdown_rx);
        self
    }

    /// Attach the run loop's shutdown scope so the hybrid's helper tasks are
    /// tracked by the teardown drain ladder. Builder-style, applied before the
    /// provider is wrapped in an `Arc`.
    pub fn with_scope(mut self, scope: Arc<streamling_core::shutdown::ComponentScope>) -> Self {
        self.scope = scope;
        self
    }

    pub fn new_from_topology(
        reference_name: String,
        bounded_sources: Vec<HybridBoundedSource>,
        unbounded_source: HybridUnboundedSource,
        offset_table: Option<HybridOffsetTable>,
        // Column names the pipeline keys records on (parsed on ',' like the
        // ClickHouse source). An absent nullable bounded column that is a key
        // column must fail the build rather than backfill NULL keys.
        primary_key: Option<String>,
        app_config: &AppConfig,
        state_backend_factory: &impl StateOperatorBackendFactory,
        session_manager: SessionManager,
        // The same `Telemetry` is forwarded to both inner phases (bounded
        // ClickHouse + unbounded Kafka). The user is responsible for
        // choosing a column name that exists in both schemas; if it doesn't
        // exist on one side, that phase's `EventTimeReader` warns once and
        // the other phase keeps emitting normally. Each inner
        // phase emits under its own `metric_key_hybrid_src_*` suffix,
        // so bounded vs unbounded series are tag-distinguishable downstream.
        telemetry: Option<&Telemetry>,
        // One scope covers the hybrid's own helper tasks and both inner
        // phases' background tasks (Kafka lag reporter, ClickHouse
        // checkpointing) — all drain together at teardown.
        scope: Arc<streamling_core::shutdown::ComponentScope>,
        // The commits of a table backend hold this source's position.
        tables: Option<TableSource>,
    ) -> DataFusionResult<Self> {
        use crate::table_providers::clickhouse::ClickHouseTableProvider;
        use crate::table_providers::kafka::{KafkaFormat, KafkaSourceTableProvider};
        use datafusion::common::ScalarValue;

        let mut bounded_table_providers = Vec::new();
        let tables = tables.map(|source| HybridTables {
            phases: source.of_phases(),
            source,
        });
        let phases = tables.as_ref().map(|tables| tables.phases.clone());
        let resumes_from_tables = tables
            .as_ref()
            .is_some_and(|tables| tables.source.restored_keys().is_some());
        let resumed_phase = match &tables {
            Some(tables) => tables
                .source
                .restored::<HybridSourceState>(&state_key(&reference_name).0)?
                .map(|state| state.current_phase),
            None => None,
        };

        let application_id = app_config.application_id.clone();
        // Both phases count the rows they pull in as the hybrid node's input.
        let input_rows_id = Some(metric_key(&application_id, &reference_name));

        let unbounded_source_topic = unbounded_source.topic.clone();
        let unbounded_table_provider: Arc<dyn TableProvider> =
            match unbounded_source.source_type.as_str() {
                "kafka" => {
                    let kafka_table_provider = Arc::new(
                        KafkaSourceTableProvider::new(
                            reference_name.clone(),
                            metric_key(&application_id, &reference_name),
                            app_config.kafka_source.clone(),
                            unbounded_source.topic,
                            unbounded_source.start_at,
                            unbounded_source.filter,
                            app_config.record_batch_interval_ms,
                            app_config.record_batch_size,
                            app_config.internal_buffer_size,
                            false,
                            state_backend_factory.create(application_id.as_str()),
                            session_manager.clone(),
                            unbounded_source
                                .validate_writer_schema_ordering
                                .unwrap_or(true),
                            unbounded_source.schema_id_overrides.unwrap_or_default(),
                            unbounded_source.skip_schema_resolution.unwrap_or(false),
                            unbounded_source
                                .skip_schema_resolution_for_reader_schema_ids
                                .unwrap_or_default(),
                            // Hybrid sources are Avro-only; JSON is supported on the
                            // standalone Kafka source.
                            KafkaFormat::Avro,
                            None,
                            // The hybrid source orchestrates a bounded->unbounded
                            // transition through one cursor, so its Kafka phase is
                            // always a single consumer instance.
                            1,
                        )
                        .streamling_with_context(|| {
                            format!(
                                "hybrid source '{}': failed to create Kafka source",
                                reference_name
                            )
                        })?
                        .with_scope(scope.clone())
                        .with_tables(phases.clone()),
                    );
                    Arc::new(
                        WrappingSourceTableProvider::new(
                            kafka_table_provider,
                            metric_key_hybrid_src_unbounded(&application_id, &reference_name),
                            None,
                            telemetry,
                        )
                        .with_input_rows_id(input_rows_id.clone()),
                    )
                }
                _ => {
                    return Err(streamling_core::streamling_user_err!(
                        "unbounded source type '{}' is not supported for hybrid sources",
                        unbounded_source.source_type
                    )
                    .into());
                }
            };

        let schema_adapter = ClickHouseSchemaAdapter {
            client: ClickHouseClient::new(app_config.clickhouse_source.connection.clone()),
        };
        let primary_key_columns: Vec<String> = primary_key
            .as_deref()
            .map(parse_primary_key_columns)
            .unwrap_or_default()
            .into_iter()
            .map(str::to_string)
            .collect();
        for (idx, bounded_source) in bounded_sources.into_iter().enumerate() {
            match bounded_source.source_type.as_str() {
                "clickhouse" => {
                    let start_at = bounded_source
                        .start_at
                        .map(|start_at| start_at.split(',').map(ScalarValue::from).collect());
                    // Every phase stores its split under one key, so the stored
                    // one is only for the phase that the commit names.
                    let start_at = match resumed_phase {
                        Some(phase) if phase == idx => None,
                        _ if resumes_from_tables => Some(start_at.unwrap_or_default()),
                        _ => start_at,
                    };
                    // Unbounded source schema will be the source of truth for the hybrid source schema
                    // TODO: allow projection. Needs kafka changes
                    let unbounded_schema = unbounded_table_provider.schema();
                    let unbounded_columns: Vec<String> = unbounded_schema
                        .fields()
                        .iter()
                        .filter(|f| f.name() != COLUMN_NAME_OP)
                        .map(|f| format!("{}: {:?}", f.name(), f.data_type()))
                        .collect();
                    debug!(
                        "Hybrid source [{}] unbounded source columns ({}): {:?}",
                        reference_name,
                        unbounded_columns.len(),
                        unbounded_columns
                    );
                    let columns = Some(schema_adapter.get_columns(
                        bounded_source.table_name.as_str(),
                        &unbounded_schema,
                        &primary_key_columns,
                    )?);
                    let clickhouse_provider = Arc::new(
                        ClickHouseTableProvider::new_source(
                            reference_name.clone(),
                            metric_key(&application_id, &reference_name),
                            bounded_source.table_name.as_str(),
                            app_config.clickhouse_source.clone(),
                            start_at,
                            bounded_source.filter,
                            columns,
                            state_backend_factory.create(application_id.as_str()),
                            app_config.internal_buffer_size as usize,
                            app_config.record_batch_size as usize,
                        )?
                        .with_scope(scope.clone())
                        .with_tables(phases.clone()),
                    );
                    debug!(
                        "Clickhouse schema for bounded source: {:?}",
                        clickhouse_provider.schema()
                    );

                    let provider_with_telemetry = Arc::new(
                        WrappingSourceTableProvider::new(
                            clickhouse_provider,
                            metric_key_hybrid_src_bounded(
                                &application_id,
                                reference_name.as_str(),
                                idx,
                            ),
                            None, // We shouldn't need it here since the whole thing is nested under one wrapping provider.
                            telemetry,
                        )
                        // The ClickHouse exec counts its input rows on the hybrid node itself.
                        .with_input_rows_id(None),
                    );
                    bounded_table_providers.push(provider_with_telemetry as Arc<dyn TableProvider>);
                }
                _ => {
                    return Err(streamling_core::streamling_user_err!(
                        "bounded source type '{}' is not supported for hybrid sources",
                        bounded_source.source_type
                    )
                    .into());
                }
            }
        }

        let offset_provider = {
            let client = ClickHouseClient::new(app_config.clickhouse_source.connection.clone());
            Some(Arc::new(ClickHouseOffsetProvider::new(
                client,
                offset_table.unwrap_or(HybridOffsetTable::new(unbounded_source_topic)),
            )) as Arc<dyn OffsetProvider>)
        };

        let schema = Self::validate_schemas(&bounded_table_providers, &unbounded_table_provider)?;

        let config = HybridSourceConfig {
            bounded_sources: bounded_table_providers,
            unbounded_source: unbounded_table_provider,
            offset_provider,
            job_mode: app_config.job_mode,
        };

        let state_backend =
            state_backend_factory.create::<HybridSourceState>(application_id.as_str());
        let mut provider = Self::new(
            reference_name,
            config,
            schema,
            state_backend,
            session_manager,
        )?
        .with_scope(scope);
        provider.tables = tables;
        debug!("Created HybridTableProvider: {:?}", provider);

        Ok(provider)
    }

    fn validate_schemas(
        bounded_providers: &[Arc<dyn TableProvider>],
        unbounded_provider: &Arc<dyn TableProvider>,
    ) -> DataFusionResult<SchemaRef> {
        if bounded_providers.is_empty() {
            return Ok(unbounded_provider.schema());
        }

        let bounded_schema = bounded_providers[0].schema();
        let unbounded_schema = unbounded_provider.schema();

        for (i, provider) in bounded_providers.iter().enumerate() {
            if provider.schema() != bounded_schema {
                streamling_user_bail!("bounded source {} has incompatible schema", i);
            }
        }

        let get_fields = |schema: &SchemaRef| {
            schema
                .fields()
                .iter()
                .filter(|field| field.name() != COLUMN_NAME_OP)
                .cloned()
                .collect::<Vec<_>>()
        };

        let bounded_fields = get_fields(&bounded_schema);
        let unbounded_fields = get_fields(&unbounded_schema);

        let bounded_column_names: Vec<String> =
            bounded_fields.iter().map(|f| f.name().clone()).collect();
        let unbounded_column_names: Vec<String> =
            unbounded_fields.iter().map(|f| f.name().clone()).collect();
        debug!(
            "Hybrid source schema validation - bounded source columns ({}): {:?}",
            bounded_column_names.len(),
            bounded_column_names
        );
        debug!(
            "Hybrid source schema validation - unbounded source columns ({}): {:?}",
            unbounded_column_names.len(),
            unbounded_column_names
        );

        for unbounded_field in &unbounded_fields {
            match bounded_fields
                .iter()
                .find(|f| f.name() == unbounded_field.name())
            {
                Some(bounded_field) => {
                    let compatible = Self::is_compatible_data_type(
                        bounded_field.data_type(),
                        unbounded_field.data_type(),
                    ) || Self::clickhouse_reads_as_decimal_arb(
                        bounded_field.data_type(),
                        unbounded_field,
                    );
                    if !compatible {
                        streamling_user_bail!(
                            "column '{}' type mismatch: bounded source has {:?}, unbounded source has {:?}",
                            unbounded_field.name(),
                            bounded_field.data_type(),
                            unbounded_field.data_type()
                        );
                    }
                }
                // HybridSourceExec fills it with nulls during bounded phases.
                None if unbounded_field.is_nullable() => {}
                None => {
                    streamling_user_bail!(
                        "unbounded source column '{}' not found in bounded source",
                        unbounded_field.name()
                    );
                }
            }
        }

        Ok(unbounded_schema)
    }

    /// A bounded ClickHouse column whose unbounded (target) field is
    /// `decimal_arb` is fetched in one of three encodings, each reinterpreted
    /// into decimal_arb by `normalize_batch_from_clickhouse`:
    /// - native `UInt256`/`Int256` → Arrow `FixedSizeBinary(32)` (only when the
    ///   target carries a `native_int_kind` hint),
    /// - native `Decimal(p, s)` → Arrow `Decimal128`/`Decimal256` (the band
    ///   within the Decimal cap, which the sink itself writes that way), or
    /// - canonical decimal text → `Utf8`/`LargeUtf8` (the wide / `coerce_to:
    ///   string` path that has no native ClickHouse numeric type).
    ///
    /// Each is compatible with the `decimal_arb` `LargeBinary` target.
    fn clickhouse_reads_as_decimal_arb(
        bounded_type: &arrow_schema::DataType,
        unbounded_field: &Field,
    ) -> bool {
        use arrow_schema::DataType;
        use streamling_core::types::decimal_arb::DecimalArbType;
        if !DecimalArbType::is_decimal_arb_field(unbounded_field) {
            return false;
        }
        match bounded_type {
            DataType::FixedSizeBinary(32) => {
                DecimalArbType::native_int_kind_from_field(unbounded_field).is_some()
            }
            DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => true,
            DataType::Utf8 | DataType::LargeUtf8 => true,
            _ => false,
        }
    }

    /// A bounded field can back the unbounded one: the same type up to list
    /// child names, or a ClickHouse encoding of a `decimal_arb` leaf. A
    /// non-nullable bounded field fits a nullable unbounded one, not the reverse.
    fn is_compatible_field(bounded: &Field, unbounded: &Field) -> bool {
        (!bounded.is_nullable() || unbounded.is_nullable())
            && (Self::is_compatible_data_type(bounded.data_type(), unbounded.data_type())
                || Self::clickhouse_reads_as_decimal_arb(bounded.data_type(), unbounded))
    }

    fn is_compatible_data_type(
        bounded_type: &arrow_schema::DataType,
        unbounded_type: &arrow_schema::DataType,
    ) -> bool {
        use arrow_schema::DataType;

        if bounded_type == unbounded_type {
            return true;
        }

        match (bounded_type, unbounded_type) {
            (DataType::Utf8 | DataType::LargeUtf8, DataType::Utf8View)
            | (DataType::Binary | DataType::LargeBinary, DataType::BinaryView) => true,
            // Nested field names can differ (for example "item" vs "element"):
            // Arrow/DataFusion producers label list children differently even
            // when the list semantics are identical.
            (DataType::List(bounded_field), DataType::List(unbounded_field))
            | (DataType::LargeList(bounded_field), DataType::LargeList(unbounded_field)) => {
                Self::is_compatible_field(bounded_field, unbounded_field)
            }
            (
                DataType::FixedSizeList(bounded_field, bounded_size),
                DataType::FixedSizeList(unbounded_field, unbounded_size),
            ) => {
                bounded_size == unbounded_size
                    && Self::is_compatible_field(bounded_field, unbounded_field)
            }
            // Fields match by name: Kafka and ClickHouse can order struct
            // fields differently, and the bounded read reorders them.
            (DataType::Struct(bounded_fields), DataType::Struct(unbounded_fields)) => {
                bounded_fields.len() == unbounded_fields.len()
                    && unbounded_fields.iter().all(|unbounded_field| {
                        bounded_fields
                            .find(unbounded_field.name())
                            .is_some_and(|(_, b)| Self::is_compatible_field(b, unbounded_field))
                    })
            }
            _ => false,
        }
    }

    /// Whether a checkpoint saved a position of any phase.
    pub async fn has_saved_position(&self) -> bool {
        if self
            .config
            .bounded_sources
            .iter()
            .any(bounded_has_persisted_state)
        {
            return true;
        }
        let unbounded = self
            .config
            .unbounded_source
            .downcast_ref::<WrappingSourceTableProvider>()
            .map(|wrapped| wrapped.get_inner());
        match unbounded
            .as_ref()
            .and_then(|inner| inner.downcast_ref::<KafkaSourceTableProvider>())
        {
            Some(kafka) => kafka.has_any_persisted_offset().await,
            None => false,
        }
    }

    pub async fn load_state(&self) -> DataFusionResult<()> {
        match self
            .state_backend
            .get(state_key(&self.reference_name))
            .await
        {
            Ok(Some(saved_state)) => {
                *self.committed_phase.lock().await = saved_state.current_phase;
                let mut state = self.state.write().await;
                *state = saved_state;
                info!("Loaded hybrid source state: {:?}", *state);
                Ok(())
            }
            Ok(None) => {
                info!(
                    "Hybrid source '{}': no persisted hybrid state found. \
                     Probing per-phase state for fallback recovery.",
                    self.reference_name
                );
                if self.config.bounded_sources.is_empty() {
                    return Ok(());
                }
                self.try_recover_from_persisted_state().await
            }
            Err(e) => Err(streamling_err!("state backend error: {:?}", e).into()),
        }
    }

    /// Best-effort recovery when the hybrid state key is absent.
    ///
    /// Order, matching docs/rfcs/hybrid-source-state.allium:
    ///   1. If unbounded offsets are persisted AND cover every configured
    ///      partition, recover directly to the unbounded phase.
    ///   2. Else, scan bounded_sources from highest index to lowest and
    ///      recover from the first phase whose source has its own persisted
    ///      state.
    ///   3. Else, leave state at default (first run / phase 0) and WARN so
    ///      operators can distinguish first run from FM1/FM6 in logs.
    async fn try_recover_from_persisted_state(&self) -> DataFusionResult<()> {
        if self.try_recover_to_unbounded().await? {
            return Ok(());
        }
        self.try_recover_to_highest_bounded_state().await
    }

    /// Ok(true) iff recovery to the unbounded phase succeeded. Ok(false)
    /// means this path did not apply (incomplete offsets, no offset
    /// provider, etc.) and the caller should try the next fallback.
    async fn try_recover_to_unbounded(&self) -> DataFusionResult<bool> {
        let kafka_inner = self
            .config
            .unbounded_source
            .downcast_ref::<WrappingSourceTableProvider>()
            .map(|w| w.get_inner());

        let kafka_provider = kafka_inner
            .as_ref()
            .and_then(|inner| inner.downcast_ref::<KafkaSourceTableProvider>());

        // Cheap state-backend probe before touching the (potentially remote)
        // offset provider. Recovery to unbounded REQUIRES the kafka source to
        // already hold persisted offsets for every partition the offset
        // provider knows about — if no partition has any persisted offset at
        // all, `has_all_persisted_offsets` is guaranteed false and the
        // expensive `offset_provider.get_offsets()` call would only be used
        // to confirm a foregone "fall through". Skipping it here means cold
        // starts incur one ClickHouse offset query (the one in
        // `snapshot_unbounded_offsets`), not two.
        let kafka_has_any_state = match kafka_provider {
            Some(kp) => kp.has_any_persisted_offset().await,
            None => false,
        };
        if !kafka_has_any_state {
            return Ok(false);
        }

        if let Some(offset_provider) = &self.config.offset_provider {
            match offset_provider.get_offsets().await {
                Ok(offsets) if !offsets.is_empty() => {
                    if let Some(kafka_provider) = kafka_provider {
                        let partitions: Vec<i32> = offsets.keys().copied().collect();
                        if kafka_provider.has_all_persisted_offsets(&partitions).await {
                            warn!(
                                "Hybrid source '{}': all {} Kafka partition offsets exist. \
                                 Recovering directly to unbounded phase \
                                 (skipping bounded replay).",
                                self.reference_name,
                                partitions.len()
                            );
                            let mut state = self.state.write().await;
                            for i in 0..self.config.bounded_sources.len() {
                                state.completed_phases[i] = true;
                            }
                            state.current_phase = self.config.bounded_sources.len();
                            state.unbounded_offsets = Some(offsets);
                            drop(state);
                            self.save_state().await?;
                            return Ok(true);
                        }
                        warn!(
                            "Hybrid source '{}': only some Kafka partition offsets exist. \
                             Falling through to bounded-phase recovery.",
                            self.reference_name
                        );
                    }
                }
                Ok(_) => {}
                Err(e) => {
                    warn!(
                        "Hybrid source '{}': failed to query offset provider \
                         during recovery check: {:?}. Falling through to bounded-phase recovery.",
                        self.reference_name, e
                    );
                }
            }
        } else {
            // Kafka has persisted state but no offset provider is configured
            // to verify completeness. We can't safely fast-path to unbounded
            // here, so fall through to bounded-phase recovery and emit a
            // warning so operators can spot the configuration gap.
            warn!(
                "Hybrid source '{}': Kafka partition offsets exist but no offset \
                 provider is configured to verify completeness. Falling through to \
                 bounded-phase recovery.",
                self.reference_name
            );
        }
        Ok(false)
    }

    /// Scan bounded_sources from highest index to lowest. The first phase
    /// whose source reports its own persisted state is the recovery target.
    /// If none reports state, leave hybrid state at default (current_phase
    /// = 0) and WARN. Either way, hybrid state is persisted so that the
    /// next restart hits the happy path.
    ///
    /// Caveat: today's keying lets multiple ClickHouse bounded phases
    /// under the same hybrid reference_name overwrite each other's state
    /// (docs/rfcs/hybrid-source-state.allium BoundedResumeContract /
    /// StateKeyUniqueness; migration tracked as an open question there).
    /// In such topologies "has persisted state" reflects only the last
    /// writer; this probe still returns the highest index that downcasts
    /// to a known source type AND reports state, which is the best signal
    /// available until per-phase keying lands.
    async fn try_recover_to_highest_bounded_state(&self) -> DataFusionResult<()> {
        for (idx, bounded_source) in self.config.bounded_sources.iter().enumerate().rev() {
            if !bounded_has_persisted_state(bounded_source) {
                continue;
            }

            warn!(
                "Hybrid source '{}': bounded phase {} has its own persisted cursor. \
                 Recovering to bounded phase {} (treating earlier phases as completed).",
                self.reference_name, idx, idx
            );

            let mut state = self.state.write().await;
            for i in 0..idx {
                state.completed_phases[i] = true;
            }
            state.current_phase = idx;
            drop(state);

            return self.save_state().await;
        }

        warn!(
            "Hybrid source '{}': no bounded phase has persisted state. \
             Starting from bounded phase 0 (true first run).",
            self.reference_name
        );
        self.save_state().await
    }

    /// Persist the live state as is. Only for load-time recovery, before any
    /// data is in flight.
    async fn save_state(&self) -> DataFusionResult<()> {
        let mut committed = self.committed_phase.lock().await;
        let state = self.state.read().await.clone();
        *committed = state.current_phase;
        self.put_state(state).await
    }

    /// Persist the phase advance through `phase` once a Finalizer covers the
    /// finished phase's tail. Cumulative: a lower phase is a no-op.
    pub async fn commit_phase(&self, phase: usize) -> DataFusionResult<()> {
        let mut committed = self.committed_phase.lock().await;
        if phase <= *committed {
            return Ok(());
        }
        *committed = phase;
        self.persist_committed(phase).await
    }

    async fn persist_committed(&self, phase: usize) -> DataFusionResult<()> {
        self.put_state(self.state_in(phase).await).await
    }

    /// The state to save while `phase` runs.
    async fn state_in(&self, phase: usize) -> HybridSourceState {
        HybridSourceState {
            current_phase: phase,
            completed_phases: (0..self.config.bounded_sources.len())
                .map(|i| i < phase)
                .collect(),
            unbounded_offsets: self.state.read().await.unbounded_offsets.clone(),
        }
    }

    async fn put_state(&self, state: HybridSourceState) -> DataFusionResult<()> {
        info!("Saving hybrid source state: {:?}", state);

        let key = state_key(&self.reference_name);
        let backoffs = [
            std::time::Duration::from_millis(100),
            std::time::Duration::from_millis(500),
        ];
        let max_attempts = backoffs.len() + 1;

        for attempt in 1..=max_attempts {
            match self.state_backend.put(key.clone(), state.clone()).await {
                Ok(()) => return Ok(()),
                Err(e) if attempt < max_attempts => {
                    warn!(
                        "Hybrid source '{}' save_state attempt {}/{} failed: {:?}",
                        self.reference_name, attempt, max_attempts, e
                    );
                    tokio::time::sleep(backoffs[attempt - 1]).await;
                }
                Err(e) => {
                    error!(
                        "Hybrid source '{}' save_state failed after {} attempts: {:?}",
                        self.reference_name, max_attempts, e
                    );
                    return Err(streamling_err!("state backend error: {:?}", e).into());
                }
            }
        }
        unreachable!()
    }

    pub async fn get_current_source(&self) -> DataFusionResult<Arc<dyn TableProvider>> {
        let state = self.state.read().await;

        if state.current_phase < self.config.bounded_sources.len() {
            Ok(self.config.bounded_sources[state.current_phase].clone())
        } else {
            Ok(self.config.unbounded_source.clone())
        }
    }

    //used in testing only
    pub async fn get_current_inner_source(&self) -> DataFusionResult<Arc<dyn TableProvider>> {
        let current_src = self.get_current_source().await?;
        let wrapping_table_provider = current_src
            .downcast_ref::<WrappingSourceTableProvider>()
            .ok_or_else(|| {
                streamling_err!(
                    "expected both clickhouse table provider and kafka table provider to be wrapped"
                )
            })?;
        Ok(wrapping_table_provider.get_inner())
    }

    //used in testing only
    pub async fn get_bounded_inner_source(
        &self,
        idx: usize,
    ) -> DataFusionResult<Arc<dyn TableProvider>> {
        let bounded_src = self.config.bounded_sources[idx].clone();
        let wrapping_table_provider = bounded_src
            .downcast_ref::<WrappingSourceTableProvider>()
            .ok_or_else(|| {
                streamling_err!(
                    "expected both clickhouse table provider and kafka table provider to be wrapped"
                )
            })?;
        Ok(wrapping_table_provider.get_inner())
    }

    //used in testing only
    pub async fn get_unbounded_inner_source(&self) -> DataFusionResult<Arc<dyn TableProvider>> {
        let bounded_src = self.config.unbounded_source.clone();
        let wrapping_table_provider = bounded_src
            .downcast_ref::<WrappingSourceTableProvider>()
            .ok_or_else(|| {
                streamling_err!(
                    "expected both clickhouse table provider and kafka table provider to be wrapped"
                )
            })?;
        Ok(wrapping_table_provider.get_inner())
    }

    /// Record the offset provider's position before the final bounded phase
    /// starts scanning, for `advance_to_next_phase` to seed the unbounded
    /// source from.
    ///
    /// The bounded scan fixes its upper bound when it starts, while the
    /// archive keeps ingesting from the unbounded topic. A position read at
    /// the handoff is ahead of that bound, and the rows in between would be
    /// read by neither phase. A position read before the scan starts is at or
    /// behind the bound; the unbounded phase re-reads the overlap.
    ///
    /// A persisted snapshot is kept across restarts: the resumed scan's bound
    /// can only be higher than the one the snapshot was taken for.
    ///
    /// Job mode never runs the unbounded phase, so it takes no snapshot.
    pub async fn snapshot_unbounded_offsets(&self) -> DataFusionResult<()> {
        let Some(offset_provider) = &self.config.offset_provider else {
            return Ok(());
        };
        if self.config.job_mode {
            return Ok(());
        }

        let mut state = self.state.write().await;
        if state.current_phase + 1 != self.config.bounded_sources.len()
            || state.unbounded_offsets.is_some()
        {
            return Ok(());
        }

        let offsets = offset_provider.get_offsets().await?;
        info!(
            "Hybrid source '{}': unbounded offset snapshot before bounded phase {}: {:?}",
            self.reference_name, state.current_phase, offsets
        );
        state.unbounded_offsets = Some(offsets);
        drop(state);
        // The snapshot predates the final scan, so it is safe to persist with
        // any committed phase; the in-memory phase may not be acked yet.
        let committed = self.committed_phase.lock().await;
        self.persist_committed(*committed).await
    }

    /// Advance in memory only; `commit_phase` makes the advance durable.
    pub async fn advance_to_next_phase(&self) -> DataFusionResult<()> {
        let mut state = self.state.write().await;
        let from_phase = state.current_phase;

        if state.current_phase < self.config.bounded_sources.len() {
            let current_phase = state.current_phase;
            state.completed_phases[current_phase] = true;
        }

        state.current_phase += 1;
        info!(
            "Advancing hybrid source '{}' from phase {} to {}",
            self.reference_name, from_phase, state.current_phase
        );

        if state.current_phase == self.config.bounded_sources.len()
            && !self.config.job_mode
            && self.config.offset_provider.is_some()
        {
            let offsets = state.unbounded_offsets.clone().ok_or_else(|| {
                streamling_err!(
                    "hybrid source '{}': no unbounded offset snapshot at the handoff",
                    self.reference_name
                )
            })?;

            // Seed the Kafka source's state backend so the consumer starts
            // from the snapshot position.
            if let Some(wrapping_provider) = self
                .config
                .unbounded_source
                .downcast_ref::<WrappingSourceTableProvider>()
                && let Some(kafka_provider) = wrapping_provider
                    .get_inner()
                    .downcast_ref::<KafkaSourceTableProvider>()
            {
                kafka_provider.seed_offsets(&offsets).await?;
                info!("Seeded Kafka offsets: {:?}", offsets);
            }
        }
        Ok(())
    }

    pub async fn get_current_execution_stream(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
        projection: &Option<Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let current_source = self.get_current_source().await?;
        let session_state = self.session_manager.session_state();
        let source_projection =
            project_onto_source(projection.as_ref(), &self.schema, &current_source.schema());
        let plan = current_source
            .scan(&session_state, source_projection.as_ref(), filters, limit)
            .await?;
        plan.execute(partition, context)
    }
}

#[async_trait]
impl TableProvider for HybridTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.load_state().await?;

        let current_source = self.get_current_source().await?;
        let source_projection =
            project_onto_source(projection, &self.schema, &current_source.schema());
        let inner_plan = current_source
            .scan(state, source_projection.as_ref(), filters, limit)
            .await?;

        Ok(Arc::new(HybridSourceExec::new(
            inner_plan,
            self.clone(),
            projection.cloned(),
            filters.to_vec(),
            limit,
        )?))
    }
}

#[derive(Debug)]
pub struct HybridSourceExec {
    inner: Arc<dyn ExecutionPlan>,
    provider: HybridTableProvider,
    cached_properties: Arc<PlanProperties>,
    /// The schema this exec actually emits: the provider schema with the
    /// pushed-down projection applied. Reporting the full provider schema
    /// while a projection is in force makes DataFusion pair projection
    /// expressions against full-schema fields by index and fail planning
    /// ("Input field name X does not match with the projection expression Y").
    schema: SchemaRef,
    projection: Option<Vec<usize>>,
    filters: Vec<Expr>,
    limit: Option<usize>,
}

impl HybridSourceExec {
    pub fn new(
        inner: Arc<dyn ExecutionPlan>,
        provider: HybridTableProvider,
        projection: Option<Vec<usize>>,
        filters: Vec<Expr>,
        limit: Option<usize>,
    ) -> DataFusionResult<Self> {
        let schema: SchemaRef = match projection.as_ref() {
            Some(indices) => Arc::new(provider.schema.project(indices)?),
            None => provider.schema.clone(),
        };

        let cached_properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            inner.properties().partitioning.clone(),
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Unbounded {
                requires_infinite_memory: false,
            },
        );

        Ok(Self {
            inner,
            provider,
            cached_properties: Arc::new(cached_properties),
            schema,
            projection,
            filters,
            limit,
        })
    }
}

/// Re-express a projection over the hybrid schema as indices into `source`'s
/// schema, matched by name. Hybrid columns the source does not declare are
/// dropped; `align_batch_to_schema` fills them with nulls.
fn project_onto_source(
    projection: Option<&Vec<usize>>,
    hybrid: &SchemaRef,
    source: &SchemaRef,
) -> Option<Vec<usize>> {
    let projection = projection?;
    let same_shape = hybrid.fields().len() == source.fields().len()
        && hybrid
            .fields()
            .iter()
            .zip(source.fields())
            .all(|(a, b)| a.name() == b.name());
    if same_shape {
        return Some(projection.clone());
    }
    let mapped: Vec<usize> = projection
        .iter()
        .filter_map(|&i| source.index_of(hybrid.field(i).name()).ok())
        .collect();
    // A projection that selects only columns the source lacks would map to a
    // zero-column projection, which inner sources may reject; scanning
    // unprojected lets `align_batch_to_schema` do the reshape and null-fill.
    if mapped.is_empty() {
        return None;
    }
    Some(mapped)
}

/// Align a batch to `target` by selecting the target's columns by NAME.
///
/// Inner phase plans do not reliably honor the projection pushed into the
/// hybrid scan (the bounded ClickHouse provider ignores it entirely and emits
/// every column, in ClickHouse DESCRIBE order rather than the hybrid/Kafka
/// schema order), so the hybrid exec — which declares `target` as its output
/// schema — must reshape each batch itself. Name-based selection is
/// deliberately insensitive to both column order and extra columns.
///
/// A nullable target column that `source` (the phase's declared schema) does
/// not have at all — e.g. a Kafka field the ClickHouse dataset dropped — is
/// filled with nulls. Any other missing column is an error.
fn align_batch_to_schema(
    batch: &RecordBatch,
    target: &SchemaRef,
    source: &SchemaRef,
) -> DataFusionResult<RecordBatch> {
    let batch_schema = batch.schema();
    // Fast path: already the exact target shape (names, in order).
    if batch_schema.fields().len() == target.fields().len()
        && batch_schema
            .fields()
            .iter()
            .zip(target.fields())
            .all(|(a, b)| a.name() == b.name())
    {
        return Ok(batch.clone());
    }

    let indices = target
        .fields()
        .iter()
        .map(|field| match batch_schema.index_of(field.name()) {
            Ok(idx) => Ok(Some(idx)),
            Err(_) if field.is_nullable() && source.index_of(field.name()).is_err() => Ok(None),
            Err(_) => Err(DataFusionError::from(streamling_err!(
                "hybrid source: column '{}' required by the query is missing from an \
                 inner phase batch (batch columns: {:?})",
                field.name(),
                batch_schema
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect::<Vec<_>>()
            ))),
        })
        .collect::<DataFusionResult<Vec<Option<usize>>>>()?;

    if indices.iter().all(Option::is_some) {
        let indices: Vec<usize> = indices.into_iter().flatten().collect();
        return batch.project(&indices).map_err(Into::into);
    }

    let mut fields = Vec::with_capacity(indices.len());
    let mut columns = Vec::with_capacity(indices.len());
    for (target_field, idx) in target.fields().iter().zip(indices) {
        match idx {
            Some(idx) => {
                fields.push(batch_schema.fields()[idx].clone());
                columns.push(batch.column(idx).clone());
            }
            None => {
                fields.push(target_field.clone());
                columns.push(new_null_array(target_field.data_type(), batch.num_rows()));
            }
        }
    }
    // Keep the batch metadata: checkpoint markers ride on it.
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        batch_schema.metadata().clone(),
    ));
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(Into::into)
}

impl DisplayAs for HybridSourceExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "HybridSourceExec[{}]: partitions={}",
            self.inner.name(),
            self.properties().output_partitioning().partition_count()
        )
    }
}

#[async_trait]
impl ExecutionPlan for HybridSourceExec {
    fn name(&self) -> &str {
        "HybridSourceExec"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cached_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.inner]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(streamling_err!("HybridSourceExec must have exactly one child").into());
        }
        Ok(Arc::new(Self::new(
            children[0].clone(),
            self.provider.clone(),
            self.projection.clone(),
            self.filters.clone(),
            self.limit,
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;

        let schema = self.schema();
        let builder = RecordBatchReceiverStreamBuilder::new(schema.clone(), 16);
        let tx = builder.tx();
        // Each phase source claims the node's meter when it executes; reserve
        // it now so the wrapper never times the phases' channel as `starved`.
        // This driver's own work (normalize) and edge sends are the node's too.
        let reserved_meter = TaskWaitMeter::reserve(&context);
        let provider = self.provider.clone();
        let context_clone = context.clone();
        let projection = self.projection.clone();
        let filters = self.filters.clone();
        let limit = self.limit;

        // Hybrid-level checkpoint subscription.
        //
        // Each inner source independently subscribes to
        // CHECKPOINT_COORDINATOR_CHANNEL for its own bookkeeping (clickhouse
        // saves split state on Finalizer, kafka snapshots offsets on Marker,
        // etc.) and attaches Markers/Finalizers to outgoing batches so sinks
        // can ack. Both subscriptions are scoped to the inner source's
        // `execute()` — so during the bounded→unbounded transition there is a
        // window where:
        //
        //   - the bounded source has unsubscribed (its pagination loop ended
        //     and its `checkpointing_task` was joined), and
        //   - the unbounded source has not yet subscribed (its `execute()`
        //     has not been called by the hybrid loop yet).
        //
        // Any Marker the coordinator broadcasts during that window is
        // delivered to zero source subscribers (the broadcast iterator just
        // skips when no senders exist for the channel id) and is therefore
        // never attached to a batch. The sink never sees that epoch, never
        // sends an Ack, and the coordinator stalls forever — exactly the
        // production stall observed when a bounded ClickHouse phase finishes
        // in a handful of ms.
        //
        // Adding a hybrid-level subscription that lives across all transitions
        // closes the gap: we accumulate any Markers/Finalizers that arrive
        // while no inner source is hooked up, then flush them either as a
        // synthetic empty batch (when an inner stream ends mid-transition) or
        // merged onto the next real batch the inner source produces. The
        // inner sources keep their own subscriptions — this is a strict
        // additive safety net, not a replacement.
        let (hybrid_marker_rx, hybrid_marker_sub_id) =
            subscribe_with_id(CHECKPOINT_COORDINATOR_CHANNEL);
        let pending_markers: Arc<Mutex<Vec<CheckpointMessage>>> = Arc::new(Mutex::new(Vec::new()));
        let (forwarder_shutdown_tx, mut forwarder_shutdown_rx) = tokio::sync::watch::channel(());

        // Forwarder: drains the hybrid subscription into `pending_markers`.
        // crossbeam recv is sync, so use spawn_blocking with a short timeout
        // to stay responsive to shutdown (same pattern as
        // `ClickHouseSourceExec::execute`'s `checkpointing_task`).
        let pending_for_drain = pending_markers.clone();
        let commits: Arc<Mutex<PhaseCommits>> = Arc::default();
        let commits_for_drain = commits.clone();
        let mut positions = PhasePositions {
            phases: provider.tables.as_ref().map(|tables| tables.phases.clone()),
            ..Default::default()
        };
        let positions_for_drain = positions.recorded.clone();
        if let Some(tables) = &provider.tables {
            let recorded = positions.recorded.clone();
            tables
                .source
                .track(partition, move |epoch| Ok(recorded.at(epoch)))?;
        }
        let provider_for_drain = provider.clone();
        let scope = provider.scope.clone();
        let forwarder_handle = scope.spawn(async move {
            loop {
                let rx = hybrid_marker_rx.clone();
                let recv = tokio::task::spawn_blocking(move || {
                    rx.recv_timeout(Duration::from_millis(250))
                });
                tokio::select! {
                    biased;
                    _ = forwarder_shutdown_rx.changed() => break,
                    res = recv => match res {
                        Ok(Ok(msg)) => {
                            if let CheckpointMessage::Finalizer(epoch) = &msg {
                                positions_for_drain.finalized(epoch.0);
                                let phase = commits_for_drain.lock().expect("phase commits mutex poisoned").finalized(epoch.0);
                                if let Some(phase) = phase
                                    && let Err(e) = provider_for_drain.commit_phase(phase).await
                                {
                                    // The next Finalizer cannot retry this phase, so
                                    // a restart replays its tail (duplicates only).
                                    error!(
                                        "Hybrid source '{}': persisting phase {} failed: {:?}",
                                        provider_for_drain.reference_name, phase, e
                                    );
                                }
                            }
                            if matches!(
                                msg,
                                CheckpointMessage::Marker { .. }
                                    | CheckpointMessage::Finalizer(_)
                            ) {
                                pending_for_drain.lock().unwrap().push(msg);
                            }
                            // Acks and SourceComplete are not relevant to
                            // the safety-net: sinks consume Acks from the
                            // channel directly, and SourceComplete is a
                            // source-side signal.
                        }
                        Ok(Err(crossbeam::channel::RecvTimeoutError::Timeout)) => {
                            // Expected: 250ms tick to stay responsive to shutdown.
                        }
                        Ok(Err(crossbeam::channel::RecvTimeoutError::Disconnected)) => {
                            // Unreachable in practice (CHECKPOINT_CHANNELS is a
                            // process-lifetime Lazy), but if it ever happens the
                            // safety-net cannot do anything more — exit cleanly
                            // instead of hot-spinning.
                            warn!(
                                "Hybrid checkpoint forwarder: channel disconnected; \
                                 exiting forwarder task"
                            );
                            break;
                        }
                        Err(join_err) => {
                            // spawn_blocking panicked. Same disposition as
                            // ClickHouseSourceExec's checkpointing_task: log and
                            // exit rather than busy-loop on the panic mode.
                            error!(
                                "Hybrid checkpoint forwarder: recv spawn_blocking \
                                 panicked: {:?}",
                                join_err
                            );
                            break;
                        }
                    }
                }
            }
        });

        let schema_for_synth = schema.clone();
        let schema_for_main = schema.clone();
        let pending_for_main = pending_markers.clone();

        let reference_name_for_spawn = self.provider.reference_name.clone();
        let checkpoint_control = provider.checkpoint_control.clone();
        let shutdown_rx = provider.shutdown_rx.clone();

        // Shutdown watcher: when the process-wide shutdown signal fires, stop
        // the inner unbounded source (Kafka) so its stream ends and the main
        // loop below falls through to the terminal-checkpoint path. Without
        // this the loop would block indefinitely in `stream.next()` on a live
        // topic and never observe the signal. Bounded-phase (ClickHouse)
        // streams need no stop hook: the scan checks the signal between pages
        // and ends its own stream.
        let shutdown_watcher_handle = shutdown_rx.clone().map(|mut sd| {
            let provider_for_shutdown = provider.clone();
            let ref_name = reference_name_for_spawn.clone();
            scope.spawn(async move {
                while !*sd.borrow() {
                    if sd.changed().await.is_err() {
                        return;
                    }
                }
                info!(
                    "Hybrid source '{}': shutdown requested; stopping inner unbounded source",
                    ref_name
                );
                provider_for_shutdown.shutdown();
            })
        });

        scope.spawn(async move {
            // Every exit path from the loop falls through to the
            // post-loop teardown below — `break 'outer` is used uniformly
            // (instead of `return`) so the forwarder is signalled to
            // stop, joined, and the subscription is unsubscribed even
            // when downstream drops the receiver mid-stream.
            'outer: loop {
                // Capture the phase before streaming so we know what we were
                // executing regardless of any concurrent state changes.
                let executing_phase = provider.state.read().await.current_phase;
                let is_executing_unbounded =
                    executing_phase >= provider.config.bounded_sources.len();

                let current_source_result = provider.get_current_source().await;
                let current_source_schema = match current_source_result {
                    Ok(source) => source.schema(),
                    Err(e) => {
                        let _ = reserved_meter.send(tx.send(Err(e))).await;
                        break 'outer;
                    }
                };

                if let Err(e) = provider.snapshot_unbounded_offsets().await {
                    let _ = reserved_meter.send(tx.send(Err(e))).await;
                    break 'outer;
                }
                positions.state = Some((
                    state_key(&provider.reference_name).0,
                    provider.state_in(executing_phase).await,
                ));

                let stream_result = provider
                    .get_current_execution_stream(
                        partition,
                        context_clone.clone(),
                        &projection,
                        &filters,
                        limit,
                    )
                    .await;

                let mut stream = match stream_result {
                    Ok(s) => s,
                    Err(e) => {
                        let _ = reserved_meter.send(tx.send(Err(e))).await;
                        break 'outer;
                    }
                };

                // Forward batches until the inner stream ends. On shutdown the
                // inner source ends it itself: the ClickHouse scan stops at the
                // next page boundary, and the Kafka unbounded phase is stopped
                // by the watcher above and drains its in-flight batch. This
                // loop must keep consuming until then rather than break on the
                // signal: the bounded source's cursor already covers every
                // batch it has produced, so a batch dropped here is never
                // delivered, yet the terminal checkpoint persists a cursor past
                // it and the restart skips those rows.
                while let Some(batch_result) = stream.next().await {
                    match batch_result {
                        Ok(batch) => {
                            let schema_clone = schema_for_main.clone();
                            let source_schema_clone = current_source_schema.clone();
                            let normalized = match reserved_meter.work(run_blocking(move || {
                                // Inner phases do not reliably honor the pushed-down
                                // projection (the bounded ClickHouse scan ignores it
                                // and emits every column, in ClickHouse order), so
                                // align each batch to the declared (projected)
                                // schema by name before anything downstream sees it.
                                let batch = align_batch_to_schema(
                                    &batch,
                                    &schema_clone,
                                    &source_schema_clone,
                                )?;
                                // Bounded sources (ClickHouse) emit decimal_arb values as
                                // native ints, Decimal or text, and may order struct fields
                                // differently. Convert those leaves, at any depth, and
                                // reorder struct fields to the target schema.
                                // No-op for sources that already match (e.g. Kafka/Avro).
                                ClickHouseClient::normalize_batch_from_clickhouse(
                                    &batch,
                                    &schema_clone,
                                )
                            }))
                            .await
                            {
                                Ok(b) => b,
                                Err(e) => {
                                    let _ = reserved_meter.send(tx.send(Err(e))).await;
                                    break 'outer;
                                }
                            };
                            let merged = if provider.tables.is_some() {
                                hold_markers_for_the_phase(&normalized, &pending_for_main);
                                normalized
                            } else {
                                merge_pending_markers(normalized, &pending_for_main)
                            };
                            let messages = extract_checkpoint_messages(merged.schema().metadata());
                            positions.record(&messages);
                            commits
                                .lock()
                                .expect("phase commits mutex poisoned")
                                .sent(last_marker_epoch(&messages));
                            if reserved_meter.send(tx.send(Ok(merged))).await.is_err() {
                                break 'outer;
                            }
                        }
                        Err(e) => {
                            let _ = reserved_meter.send(tx.send(Err(e))).await;
                            break 'outer;
                        }
                    }
                }

                // Inner stream ended. Flush any markers we accumulated but
                // never got to attach (because the inner source had already
                // stopped producing batches by the time they arrived). This
                // must happen BEFORE `advance_to_next_phase` — once we drop
                // into the next iteration of the loop and the next inner
                // source's `execute()` runs, any marker that arrived in this
                // window is invisible to the data stream forever.
                let flushed = flush_pending_to_synth_batch(
                    &pending_for_main,
                    &schema_for_synth,
                    &tx,
                    &reserved_meter,
                    &reference_name_for_spawn,
                    &positions,
                )
                .await;
                commits.lock().expect("phase commits mutex poisoned").sent(flushed);

                let shutdown_requested =
                    shutdown_rx.as_ref().map(|rx| *rx.borrow()).unwrap_or(false);

                // Stream ended — use our local knowledge of what phase we were
                // executing to decide whether to advance or exit.
                if is_executing_unbounded {
                    // The unbounded (Kafka) stream ended — in practice only on
                    // shutdown (the watcher above called `provider.shutdown()`)
                    // or if the topic itself ended. Emit the terminal checkpoint
                    // so the tail is covered and the sinks flush + ack a final
                    // epoch before we stop, then exit.
                    if shutdown_requested {
                        info!(
                            "Hybrid source '{}': unbounded stream ended after shutdown request, finalizing",
                            reference_name_for_spawn
                        );
                    } else {
                        warn!("Unbounded source stream ended, exiting hybrid source");
                    }
                    if let Some(control) = &checkpoint_control {
                        emit_terminal_checkpoint(
                            control,
                            &pending_for_main,
                            &schema_for_synth,
                            &tx,
                            &reserved_meter,
                            &provider,
                            &positions,
                        )
                        .await;
                    }
                    break 'outer;
                }

                // Bounded stream ended. If shutdown was requested, do not advance
                // into another phase: emit the terminal checkpoint for what we
                // produced and stop.
                if shutdown_requested {
                    info!(
                        "Hybrid source '{}': shutdown requested during bounded phase; \
                         emitting terminal checkpoint and stopping",
                        reference_name_for_spawn
                    );
                    provider.shutdown();
                    if let Some(control) = &checkpoint_control {
                        emit_terminal_checkpoint(
                            control,
                            &pending_for_main,
                            &schema_for_synth,
                            &tx,
                            &reserved_meter,
                            &provider,
                            &positions,
                        )
                        .await;
                    }
                    break 'outer;
                }

                match provider.advance_to_next_phase().await {
                    Ok(()) => {
                        let state = provider.state.read().await;
                        let now_unbounded =
                            state.current_phase >= provider.config.bounded_sources.len();
                        commits.lock().expect("phase commits mutex poisoned").phase_ended(state.current_phase);
                        drop(state);

                        if now_unbounded && provider.config.job_mode {
                            info!(
                                "Job mode: all {} bounded phase(s) complete, terminating hybrid source",
                                provider.config.bounded_sources.len()
                            );
                            // Emit the terminal checkpoint while the sinks are
                            // still consuming this stream, so the last bounded
                            // rows are covered by a finalized checkpoint and the
                            // sinks flush + ack before teardown.
                            if let Some(control) = &checkpoint_control {
                                emit_terminal_checkpoint(
                                    control,
                                    &pending_for_main,
                                    &schema_for_synth,
                                    &tx,
                                    &reserved_meter,
                                    &provider,
                                    &positions,
                                )
                                .await;
                            }
                            provider.shutdown();
                            break 'outer;
                        }

                        info!("Advanced to next phase, continuing with new source");
                        continue;
                    }
                    Err(e) => {
                        error!(
                            "Hybrid source '{}': advance_to_next_phase failed; \
                             the next restart resumes the last committed phase: {:?}",
                            provider.reference_name, e
                        );
                        let _ = reserved_meter.send(tx.send(Err(e))).await;
                        break 'outer;
                    }
                }
            }

            // Final flush: if the loop exited with markers still buffered
            // (e.g. downstream dropped mid-batch, unbounded stream ended,
            // job_mode termination), they would otherwise be lost when the
            // subscription is torn down. Best-effort: if `tx` is already
            // closed the send is silently dropped, which matches the
            // pipeline-shutting-down semantics of those exit paths.
            flush_pending_to_synth_batch(
                &pending_for_main,
                &schema_for_synth,
                &tx,
                &reserved_meter,
                &reference_name_for_spawn,
                &positions,
            )
            .await;

            // Tear down the hybrid subscription. If the loop panicked above
            // we won't reach this block — but in that case the spawned task's
            // unwind drops `forwarder_shutdown_tx`, which still wakes the
            // forwarder via its `changed().await` and lets it exit. The
            // subscription entry in CHECKPOINT_CHANNELS will leak until
            // process exit, which is the same panic-leak class as every
            // other source (clickhouse, kafka, plugin) — not a regression
            // introduced by this PR.
            let _ = forwarder_shutdown_tx.send(());
            let _ = forwarder_handle.await;
            unsubscribe(CHECKPOINT_COORDINATOR_CHANNEL, hybrid_marker_sub_id);
            // The shutdown watcher may never fire (clean job-mode completion);
            // abort it so it doesn't pin the provider Arc until process exit.
            if let Some(handle) = shutdown_watcher_handle {
                handle.abort();
                // Await the aborted task so the provider Arc it captured is
                // deterministically dropped before this task ends.
                let _ = handle.await;
            }
        });

        Ok(builder.build())
    }
}

/// Holds each finished phase until a Finalizer covers its tail. A Marker sent
/// before the tail can be acked before the tail is, so only a Finalizer for an
/// epoch above every Marker sent by then qualifies.
#[derive(Default)]
struct PhaseCommits {
    last_sent_marker: Option<u64>,
    /// (phase reached, highest Marker epoch sent when the previous one ended)
    pending: Vec<(usize, Option<u64>)>,
}

impl PhaseCommits {
    fn sent(&mut self, marker: Option<CheckpointEpoch>) {
        if let Some(CheckpointEpoch(epoch)) = marker {
            self.last_sent_marker = self.last_sent_marker.max(Some(epoch));
        }
    }

    fn phase_ended(&mut self, reached: usize) {
        self.pending.push((reached, self.last_sent_marker));
    }

    /// The highest phase whose advance epoch `finalized` covers, if any.
    fn finalized(&mut self, finalized: u64) -> Option<usize> {
        let covered = |floor: &Option<u64>| floor.is_none_or(|f| finalized > f);
        let phase = self
            .pending
            .iter()
            .filter(|(_, floor)| covered(floor))
            .map(|(phase, _)| *phase)
            .max();
        self.pending.retain(|(_, floor)| !covered(floor));
        phase
    }
}

/// Records where the source stood at each marker, for the tables' commits: the
/// phase, and the position of the phase. Without tables it does nothing.
#[derive(Default)]
struct PhasePositions {
    phases: Option<TableSource>,
    /// The state to save while the current phase runs.
    state: Option<(String, HybridSourceState)>,
    recorded: SourcePositions<Position>,
}

impl PhasePositions {
    /// Call it before `messages` are sent. A marker at which the phase recorded
    /// no position gets none here, and its epoch doesn't commit.
    fn record(&self, messages: &[CheckpointMessage]) {
        let Some(phases) = &self.phases else { return };
        for message in messages {
            let CheckpointMessage::Marker { epoch, .. } = message else {
                continue;
            };
            let position = phases.phase_at(epoch.0).and_then(|position| {
                let (Some(mut position), Some((key, state))) = (position, &self.state) else {
                    return Ok(None);
                };
                position.push(entry(key, state)?);
                Ok(Some(position))
            });
            match position {
                Ok(Some(position)) => self
                    .recorded
                    .record(std::slice::from_ref(message), &position),
                Ok(None) => {}
                Err(e) => error!("Hybrid source: no position at checkpoint {}: {e}", epoch.0),
            }
        }
    }
}

/// Leaves the markers of `pending` to the running phase, which sends each one
/// at the cut its position covers. Forgets those it sent on `batch`; the rest,
/// which it never got, are sent once it ends.
fn hold_markers_for_the_phase(batch: &RecordBatch, pending: &Arc<Mutex<Vec<CheckpointMessage>>>) {
    let sent = extract_checkpoint_messages(batch.schema_ref().metadata());
    let sent = last_marker_epoch(&sent);
    pending
        .lock()
        .expect("pending markers mutex poisoned")
        .retain(|message| {
            matches!(message, CheckpointMessage::Marker { epoch, .. } if Some(epoch) > sent.as_ref())
        });
}

/// Merge any markers buffered by the hybrid-level subscription into the
/// outgoing batch's metadata, deduping by epoch so we never attach the same
/// Marker/Finalizer twice when the inner source already wrote one to the
/// same batch.
///
/// Note: the dedup HashSets are scoped to a single call — they do not
/// survive across batches. If the inner source attaches a message M to a
/// later batch B+1 while the hybrid forwarder already attached M to B,
/// downstream operators see M twice across the two batches. This is
/// operationally safe under the contracts each consumer obeys:
///
/// - **Marker → sink Ack**: the coordinator's Ack handler is idempotent
///   per `(epoch, sink)` — see `checkpoint_management.rs`:
///   `EpochState::InProgress` (HashSet insert is a no-op for duplicates)
///   and `EpochState::Finalized` (duplicate Ack just debug-logs). Duplicate
///   Acks are wasted work, never wrong results.
/// - **Finalizer → postgres sink truncation**: idempotent — the truncation
///   is `DELETE … WHERE _gs_checkpoint_epoch <= $1`, so a second call
///   deletes zero rows.
/// - **Finalizer → plugin operator**: forwarded to user code as
///   `PluginMsg::CheckpointFinalizer { epoch }`. Plugins are expected to
///   treat duplicate finalizers as no-ops; this is part of the plugin
///   contract, not a streamling-side guarantee. If we ever ship a plugin
///   that performs non-idempotent work on finalize, this dedup window
///   needs to be widened (e.g. an across-batch attached-epochs set held by
///   the hybrid spawn).
///
/// The inner source's marker delivery remains the primary path; this
/// helper is a strict additive safety net. Lock is held only long
/// enough to drain.
fn merge_pending_markers(
    batch: RecordBatch,
    pending: &Arc<Mutex<Vec<CheckpointMessage>>>,
) -> RecordBatch {
    let drained: Vec<CheckpointMessage> = {
        let mut g = pending.lock().unwrap();
        if g.is_empty() {
            return batch;
        }
        std::mem::take(&mut *g)
    };

    let existing = extract_checkpoint_messages(batch.schema().metadata());
    let mut seen_marker = HashSet::new();
    let mut seen_finalizer = HashSet::new();
    let mut combined = Vec::with_capacity(existing.len() + drained.len());
    for msg in existing.into_iter().chain(drained.iter().cloned()) {
        let keep = match &msg {
            CheckpointMessage::Marker { epoch, .. } => seen_marker.insert(epoch.0),
            CheckpointMessage::Finalizer(epoch) => seen_finalizer.insert(epoch.0),
            _ => true,
        };
        if keep {
            combined.push(msg);
        }
    }

    let mut md = batch.schema().metadata().clone();
    enrich_batch_metadata_with_checkpoints(&mut md, &combined);
    let new_schema = Arc::new(Schema::new_with_metadata(
        batch.schema().fields().clone(),
        md,
    ));
    match RecordBatch::try_new(new_schema, batch.columns().to_vec()) {
        Ok(merged) => merged,
        Err(e) => {
            // Re-queue the drained markers so the next merge or the final
            // synthetic flush gets another shot at attaching them. Without
            // this, a transient try_new failure would silently lose every
            // hybrid-buffered Marker for this batch. Note: a retry on the
            // very next batch will likely fail for the same reason (same
            // schema shape); the recovery point is typically the final
            // synthetic flush in `flush_pending_to_synth_batch`, which uses
            // `RecordBatch::new_empty` and cannot fail.
            warn!(
                "Hybrid source: failed to rebuild batch with merged markers \
                 ({} marker(s) requeued for next successful attach or final flush): {}",
                drained.len(),
                e
            );
            pending.lock().unwrap().extend(drained);
            batch
        }
    }
}

// The finalize-timeout bound lives in `streamling_core::shutdown`
// (`terminal_checkpoint_finalize_timeout`) so every terminal-checkpoint
// emitter (this source and the Kafka streaming shutdown path) shares it.
use streamling_core::shutdown::terminal_checkpoint_finalize_timeout;

/// Emit the terminal checkpoint round-trip inline on the data stream, so both
/// the marker and the finalizer keep a consistent cut and reach inline
/// consumers (sinks) the same way every other checkpoint does:
///
/// 1. `Marker` on a synthetic batch after all real data, so the sinks flush and
///    ack a final epoch covering everything they received.
/// 2. Wait (bounded) for the coordinator to finalize that epoch — meaning every
///    live sink acked it.
/// 3. `Finalizer` on a second synthetic batch, so inline consumers run their
///    finalize work (offset/state commit, staging truncation) before the stream
///    ends.
///
/// `begin_terminal_checkpoint` is idempotent across the sources of a
/// multi-source pipeline: the first caller mints the epoch, the rest reuse it,
/// and it finalizes once every sink has acked it (or been dropped from the
/// expected set via `sink_completed`).
///
/// Send failures on `tx` are logged, not surfaced: every call site is a
/// completion path that ends the stream immediately after this returns, and
/// the only way the receiver is gone is that downstream already tore down —
/// there is no caller decision an error could change.
async fn emit_terminal_checkpoint(
    control: &CheckpointControl,
    pending: &Arc<Mutex<Vec<CheckpointMessage>>>,
    schema_for_synth: &SchemaRef,
    tx: &tokio::sync::mpsc::Sender<DataFusionResult<RecordBatch>>,
    meter: &ReservedMeter,
    provider: &HybridTableProvider,
    positions: &PhasePositions,
) {
    let reference_name = provider.reference_name.as_str();
    let terminal = control.begin_terminal_checkpoint();

    pending
        .lock()
        .expect("pending markers mutex poisoned")
        .push(CheckpointMessage::Marker {
            epoch: terminal.clone(),
            created_at_ms: now_ms(),
        });
    flush_pending_to_synth_batch(
        pending,
        schema_for_synth,
        tx,
        meter,
        reference_name,
        positions,
    )
    .await;

    // The send above is buffered and the sinks pull concurrently, so awaiting
    // here does not block their consumption of the marker batch. The wait is
    // in no state: the driver times only inside `ReservedMeter::work`/`send`.
    if !control.await_terminal_finalized_on_completion().await {
        let finalize_timeout = terminal_checkpoint_finalize_timeout();
        // At least one live sink never confirmed its writes. Do NOT emit the
        // Finalizer: it tells inline consumers to commit/truncate past the
        // terminal epoch, and doing that for an epoch that never finalized
        // would advance durable state past unconfirmed data — the restart
        // would then skip replaying exactly the tail this mechanism exists to
        // protect. Skipping only costs the end-of-job finalize work (e.g.
        // staging cleanup); at-least-once replay covers the data itself.
        warn!(
            "Hybrid source '{}': terminal checkpoint did not finalize within {:?} of shutdown \
             (sinks that never acked: {:?}); SKIPPING the terminal Finalizer so no consumer \
             commits past unconfirmed data (it will be replayed on restart)",
            reference_name,
            finalize_timeout,
            control.pending_terminal_ack_sinks()
        );
        // Counter alongside the warn: a skipped terminal Finalizer means the
        // tail silently replays on the next restart — operators need a metric
        // to alert on, not just a log line. Grouped under the coordinator's
        // component id with the other checkpoint_* counters.
        streamling_core::telemetry::recorder::get_control_plane_metrics_recorder(
            "checkpoint_coordinator",
        )
        .record_count("checkpoint_terminal_finalizer_skipped", 1);
        return;
    }

    pending
        .lock()
        .expect("pending markers mutex poisoned")
        .push(CheckpointMessage::Finalizer(terminal));
    flush_pending_to_synth_batch(
        pending,
        schema_for_synth,
        tx,
        meter,
        reference_name,
        positions,
    )
    .await;

    // The terminal Marker rode after every batch, so its finalization covers
    // any phase advance still awaiting a Finalizer.
    let phase = provider.state.read().await.current_phase;
    if let Err(e) = provider.commit_phase(phase).await {
        error!(
            "Hybrid source '{}': persisting phase {} after the terminal checkpoint failed: {:?}",
            reference_name, phase, e
        );
    }
}

/// Flush any markers currently buffered in `pending` to the downstream
/// stream as a synthetic empty `RecordBatch` whose schema carries the
/// markers in its metadata. Used both on inner-stream-end (so a marker
/// that arrived after the inner source stopped producing batches still
/// reaches the sink before the next phase starts) and on final teardown
/// (so a marker buffered during exit paths isn't lost when we
/// unsubscribe).
///
/// `RecordBatch::new_empty` cannot fail and constructs one zero-length
/// array per field, satisfying the column-count invariant that
/// `try_new(schema, vec![])` violates. Send failures are best-effort:
/// downstream may already be gone on teardown paths, in which case the
/// pipeline is shutting down anyway.
async fn flush_pending_to_synth_batch(
    pending: &Arc<Mutex<Vec<CheckpointMessage>>>,
    schema_for_synth: &SchemaRef,
    tx: &tokio::sync::mpsc::Sender<DataFusionResult<RecordBatch>>,
    meter: &ReservedMeter,
    reference_name: &str,
    positions: &PhasePositions,
) -> Option<CheckpointEpoch> {
    let drained: Vec<CheckpointMessage> = {
        let mut g = pending.lock().expect("pending markers mutex poisoned");
        std::mem::take(&mut *g)
    };
    if drained.is_empty() {
        return None;
    }
    // Dedup by epoch within the flush: the terminal path can buffer the same
    // Finalizer twice (once forwarded from the checkpoint channel by the
    // forwarder task, once pushed inline by `emit_terminal_checkpoint`).
    // Consumers are idempotent for duplicate Finalizers, but there is no
    // reason to make them exercise that property. Note the dedup is
    // PER-CALL only — a marker flushed here and again by a later call is
    // not caught, so consumer idempotency stays the contract; this filter
    // is a courtesy, not a delivery guarantee.
    let mut seen_marker = HashSet::new();
    let mut seen_finalizer = HashSet::new();
    let to_flush: Vec<CheckpointMessage> = drained
        .into_iter()
        .filter(|msg| match msg {
            CheckpointMessage::Marker { epoch, .. } => seen_marker.insert(epoch.0),
            CheckpointMessage::Finalizer(epoch) => seen_finalizer.insert(epoch.0),
            _ => true,
        })
        .collect();
    debug!(
        "Hybrid source '{}': flushing {} unattached marker(s) on a synthetic empty batch",
        reference_name,
        to_flush.len()
    );
    positions.record(&to_flush);
    let mut md = HashMap::new();
    enrich_batch_metadata_with_checkpoints(&mut md, &to_flush);
    let synth_schema = Arc::new(Schema::new_with_metadata(
        schema_for_synth.fields().clone(),
        md,
    ));
    let synth = RecordBatch::new_empty(synth_schema);
    if meter.send(tx.send(Ok(synth))).await.is_err() {
        // Downstream already gone. On teardown paths this is expected; on the
        // terminal-checkpoint path it means the Marker/Finalizer batch was
        // dropped and the epoch will not finalize (at-least-once replay covers
        // the data). Either way, make it visible instead of silent.
        warn!(
            "Hybrid source '{}': downstream closed; dropped a synthetic batch \
             carrying {} checkpoint message(s)",
            reference_name,
            to_flush.len()
        );
    }
    last_marker_epoch(&to_flush)
}

struct ClickHouseSchemaAdapter {
    client: ClickHouseClient,
}
impl ClickHouseSchemaAdapter {
    /// Returns the ClickHouse SELECT expressions for the target (Kafka) schema.
    /// Columns whose type differs are cast to the target type. Extra ClickHouse
    /// columns are not selected. A nullable target column absent from the table
    /// (e.g. a field the stored dataset dropped) is skipped here and filled with
    /// nulls by `HybridSourceExec`; a missing non-nullable column, an absent
    /// primary-key column, or a table sharing no columns with the source schema
    /// is an error.
    fn get_columns(
        &self,
        table_name: &str,
        target_schema: &SchemaRef,
        primary_key_columns: &[String],
    ) -> Result<Vec<String>, DataFusionError> {
        let table_schema = self
            .client
            .fetch_schema(table_name, None, None)
            .map_err(|e| {
                streamling_err!(
                    "failed to fetch schema from ClickHouse for table '{}': {}",
                    table_name,
                    e
                )
            })?;
        // `SELECT *` omits MATERIALIZED and ALIAS columns, so a name missing
        // from `table_schema` is not proof of absence: cross-check against
        // `system.columns` before treating a column as null-fillable.
        let table_column_names = futures::executor::block_on(
            self.client.fetch_table_column_names(table_name),
        )
        .map_err(|e| {
            streamling_err!(
                "failed to list columns of ClickHouse table '{}': {}",
                table_name,
                e
            )
        })?;

        let all_clickhouse_columns: Vec<String> = table_schema
            .fields()
            .iter()
            .filter(|f| f.name() != COLUMN_NAME_OP)
            .map(|f| format!("{}: {:?}", f.name(), f.data_type()))
            .collect();
        debug!(
            "Hybrid source bounded source (ClickHouse table '{}') all columns ({}): {:?}",
            table_name,
            all_clickhouse_columns.len(),
            all_clickhouse_columns
        );

        let columns = Self::select_columns(
            table_name,
            &table_schema,
            target_schema,
            primary_key_columns,
            &table_column_names,
        )?;
        debug!(
            "Hybrid source bounded source (ClickHouse table '{}') selected columns matching unbounded schema ({}): {:?}",
            table_name,
            columns.len(),
            columns
        );
        Ok(columns)
    }

    /// Directive-aware top-level type-mapping entry point for the
    /// Hybrid connector (ClickHouse-backed).
    ///
    /// Mirrors [`ClickHouseClient::clickhouse_column_type`] but tags the
    /// capability lookup with [`ConnectorKind::Hybrid`] so error messages
    /// surface the right connector to the user.
    ///
    /// Returns:
    /// - `Ok("Decimal(p, s)")` for `decimal_arb` columns where the
    ///   declared precision (≤76) fits ClickHouse's native decimal range.
    /// - `Ok("String")` for wider `decimal_arb` columns when the user has
    ///   set `coerce_to: string` on this column (an explicit opt-in).
    /// - `Err(...)` for wider `decimal_arb` columns without the opt-in
    ///   (the pipeline is rejected at config load with an actionable
    ///   error naming the column, the destination, the declared
    ///   `(precision, scale)`, and the remediation hint).
    /// - For all other types, delegates to
    ///   [`ClickHouseClient::arrow_field_to_clickhouse`].
    ///
    /// Short-circuits before the `LargeBinary` fallback inside
    /// `arrow_field_to_clickhouse` so wide-precision decimal_arb columns
    /// never silently route to `String`.
    ///
    /// Currently only consumed by unit tests; the pipeline-startup
    /// validator wiring is a deferred follow-up tracked alongside
    /// `clickhouse_column_type`.
    #[allow(dead_code)]
    pub fn hybrid_column_type(
        field: &arrow::datatypes::Field,
        directive: Option<&streamling_config::ColumnDirective>,
    ) -> std::result::Result<String, StreamlingError> {
        use streamling_core::types::decimal_arb_capability::{
            CapabilityResult, ConnectorKind, capability_for_decimal_arb, config_load_error,
        };

        if let Some((precision, scale)) =
            streamling_core::types::decimal_arb::DecimalArbType::precision_scale_from_field(field)
        {
            use streamling_core::types::decimal_arb::NativeIntKind;
            let coerce_to_string = directive.map(|d| d.coerces_to_string()).unwrap_or(false);
            let native_int_kind =
                streamling_core::types::decimal_arb::DecimalArbType::native_int_kind_from_field(
                    field,
                );
            let ch_type = match capability_for_decimal_arb(
                ConnectorKind::Hybrid,
                precision,
                scale,
                coerce_to_string,
                native_int_kind,
            ) {
                CapabilityResult::Native => match native_int_kind {
                    Some(NativeIntKind::U256) if scale == 0 => "UInt256".to_string(),
                    Some(NativeIntKind::I256) if scale == 0 => "Int256".to_string(),
                    _ => format!("Decimal({}, {})", precision, scale),
                },
                CapabilityResult::OptInOnly(_) => "String".to_string(),
                CapabilityResult::Reject(reason) => {
                    return Err(config_load_error(
                        field.name(),
                        ConnectorKind::Hybrid,
                        precision,
                        scale,
                        &reason,
                    ));
                }
            };
            // Same Nullable(...) rule as every other column type.
            return Ok(ClickHouseClient::nullable_wrapped(field, ch_type));
        }

        // Non-decimal_arb fields: delegate to the existing ClickHouse
        // mapping which covers every Arrow type the Hybrid sink supports.
        Ok(ClickHouseClient::arrow_field_to_clickhouse(field))
    }

    /// ClickHouse type to CAST a bounded-source column to so it lines up with
    /// the target (unbounded) field. A `decimal_arb` target carrying a
    /// `native_int_kind` hint reads through `String`: the hint says how a sink
    /// *writes* the column, not what the history table holds — a Kafka
    /// `decimal(100, 0)` stream is hinted `u256` while its ClickHouse history
    /// may be `Int256`, `Decimal(100, 0)` or `String`, and the `FORMAT Arrow`
    /// probe cannot tell those apart — and `CAST(x AS UInt256)` on an `Int256`
    /// column wraps every negative value to 2^256 − |x| inside ClickHouse,
    /// before a byte reaches us. Decimal text is exact for every numeric
    /// column type, and `normalize_batch_from_clickhouse` parses it back at
    /// the target's scale. Every other field keeps the
    /// `arrow_field_to_clickhouse` mapping: a decimal_arb within the Decimal
    /// cap reads as `Decimal(p, s)`, a wider one without a hint as `String`.
    fn clickhouse_read_type(target_field: &Field) -> String {
        use streamling_core::types::decimal_arb::DecimalArbType;
        if DecimalArbType::native_int_kind_from_field(target_field).is_some() {
            return "String".to_string();
        }
        ClickHouseClient::arrow_field_to_clickhouse(target_field)
    }

    fn select_columns(
        table_name: &str,
        table_schema: &SchemaRef,
        target_schema: &SchemaRef,
        primary_key_columns: &[String],
        table_column_names: &[String],
    ) -> Result<Vec<String>, DataFusionError> {
        let table_fields: HashMap<&str, &Arc<Field>> = table_schema
            .fields()
            .iter()
            .map(|f| (f.name().as_str(), f))
            .collect();

        let mut columns = Vec::with_capacity(target_schema.fields().len());
        let mut absent = Vec::new();
        for target_field in target_schema.fields() {
            // Skip _gs_op as it's a virtual column that ClickHouse query builder adds automatically
            if target_field.name() == COLUMN_NAME_OP {
                continue;
            }
            match table_fields.get(target_field.name().as_str()) {
                Some(table_field) => {
                    if table_field.data_type() == target_field.data_type() {
                        columns.push(format!("`{}`", target_field.name()));
                    } else {
                        columns.push(Self::convert_field_type(table_field, target_field));
                    }
                }
                None if table_column_names.iter().any(|n| n == target_field.name()) => {
                    // Present in the table but invisible to the `SELECT *`
                    // probe: a MATERIALIZED or ALIAS column. The bounded scan
                    // reads through a `SELECT *` CTE, so it cannot select one
                    // either — null-filling real data would be silent loss.
                    streamling_user_bail!(
                        "column '{}' of ClickHouse table '{}' is a MATERIALIZED or ALIAS column, \
                         which the bounded scan cannot read; it must be a stored column to be \
                         backfilled",
                        target_field.name(),
                        table_name
                    );
                }
                None if target_field.is_nullable() => {
                    if primary_key_columns.iter().any(|k| k == target_field.name()) {
                        streamling_user_bail!(
                            "column '{}' not found in ClickHouse table '{}' but it is part of the \
                             source primary_key ({}); backfill rows would carry NULL keys",
                            target_field.name(),
                            table_name,
                            primary_key_columns.join(", ")
                        );
                    }
                    absent.push(target_field.name().as_str());
                }
                None => {
                    streamling_user_bail!(
                        "column '{}' not found in ClickHouse table '{}' (it is non-nullable in the \
                         source schema, so it cannot be backfilled with nulls)",
                        target_field.name(),
                        table_name
                    );
                }
            }
        }
        if !absent.is_empty() {
            warn!(
                "Hybrid source: ClickHouse table '{}' lacks nullable source column(s) {:?}; \
                 they will be null for rows read from the bounded phase",
                table_name, absent
            );
        }
        if columns.is_empty() {
            streamling_user_bail!(
                "ClickHouse table '{}' shares no columns with the source schema; \
                 there is nothing to backfill",
                table_name
            );
        }
        Ok(columns)
    }

    fn convert_field_type(table_field: &Field, target_field: &Field) -> String {
        let mut clickhouse_type = Self::clickhouse_read_type(target_field);
        let can_be_nullable = !clickhouse_type.starts_with("Array(")
            && !clickhouse_type.starts_with("Tuple(")
            && !clickhouse_type.starts_with("Map(");
        if table_field.is_nullable() && can_be_nullable && !clickhouse_type.starts_with("Nullable(")
        {
            clickhouse_type = format!("Nullable({})", clickhouse_type);
        }
        let column = match (table_field.data_type(), target_field.data_type()) {
            (DataType::Decimal256(_, _), DataType::Decimal128(_, scale)) => {
                format!("toDecimal128(`{}`, {})", table_field.name(), scale,)
            }
            (DataType::Decimal128(_, _), DataType::Decimal256(_, scale)) => {
                format!("toDecimal256(`{}`, {})", table_field.name(), scale,)
            }
            (_, DataType::Decimal256(_, _)) => format!("toDecimal256(`{}`, 0)", table_field.name()),
            (_, DataType::Decimal128(_, _)) => format!("toDecimal128(`{}`, 0)", table_field.name()),
            (_, _) => format!("`{}`", table_field.name()),
        };
        format!(
            "CAST({} AS {}) AS `{}`",
            column,
            clickhouse_type,
            target_field.name()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Schema};
    use std::sync::LazyLock;
    use streamling_config::StateBackendConfig;
    use streamling_core::dynamic_table::DynamicTableRegistry;
    use streamling_core::session::SessionManager;

    fn create_test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]))
    }

    /// The terminal path can buffer the same Finalizer twice: once forwarded
    /// from the checkpoint channel by the forwarder task, once pushed inline by
    /// `emit_terminal_checkpoint` after the finalize wait. The synthetic flush
    /// must collapse duplicates so inline consumers never see the same epoch's
    /// Marker/Finalizer twice on one batch — making the "duplicate Finalizers
    /// are idempotent" contract a defence-in-depth property instead of a
    /// load-bearing one.
    #[tokio::test]
    async fn test_flush_pending_dedups_duplicate_markers_and_finalizers() {
        use streamling_core::checkpoints::checkpoint_management::now_ms;

        let pending: Arc<Mutex<Vec<CheckpointMessage>>> = Arc::new(Mutex::new(vec![
            CheckpointMessage::Marker {
                epoch: streamling_core::checkpoints::checkpoint_management::CheckpointEpoch(7),
                created_at_ms: now_ms(),
            },
            CheckpointMessage::Marker {
                epoch: streamling_core::checkpoints::checkpoint_management::CheckpointEpoch(7),
                created_at_ms: now_ms(),
            },
            CheckpointMessage::Finalizer(
                streamling_core::checkpoints::checkpoint_management::CheckpointEpoch(7),
            ),
            CheckpointMessage::Finalizer(
                streamling_core::checkpoints::checkpoint_management::CheckpointEpoch(7),
            ),
        ]));
        let schema = create_test_schema();
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);

        flush_pending_to_synth_batch(
            &pending,
            &schema,
            &tx,
            &ReservedMeter::default(),
            "dedup_test",
            &PhasePositions::default(),
        )
        .await;

        let batch = rx
            .recv()
            .await
            .expect("a synthetic batch should be flushed")
            .expect("synthetic batch should not be an error");
        let messages = extract_checkpoint_messages(batch.schema().metadata());
        let markers = messages
            .iter()
            .filter(|m| matches!(m, CheckpointMessage::Marker { .. }))
            .count();
        let finalizers = messages
            .iter()
            .filter(|m| matches!(m, CheckpointMessage::Finalizer(_)))
            .count();
        assert_eq!(markers, 1, "duplicate Markers for one epoch must collapse");
        assert_eq!(
            finalizers, 1,
            "duplicate Finalizers for one epoch must collapse"
        );
        assert!(pending.lock().unwrap().is_empty(), "pending fully drained");
    }

    /// A synthetic checkpoint batch is a send along the edge: time waiting on a
    /// full channel is the node's `blocked`, like any other output send.
    #[tokio::test]
    async fn test_flush_pending_send_wait_is_blocked() {
        use datafusion::prelude::SessionContext;
        use streamling_core::checkpoints::checkpoint_management::CheckpointEpoch;
        use streamling_core::telemetry::node_time::NodeTime;
        use streamling_core::telemetry::recorder::get_metrics_recorder;

        let recorder = get_metrics_recorder();
        let blocked = NodeTime::wall(Arc::clone(&recorder), "hybrid::test", "blocked", "down");
        let (child, _meter) = TaskWaitMeter::install(
            &SessionContext::new().task_ctx(),
            recorder,
            "hybrid::test",
            Some(Arc::clone(&blocked)),
        );
        let meter = TaskWaitMeter::reserve(&child);

        let pending = Arc::new(Mutex::new(vec![CheckpointMessage::Finalizer(
            CheckpointEpoch(1),
        )]));
        let schema = create_test_schema();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        tx.send(Ok(RecordBatch::new_empty(Arc::clone(&schema))))
            .await
            .expect("receiver alive");

        let drain = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            rx.recv().await
        };
        let positions = PhasePositions::default();
        let (_, _) = tokio::join!(
            flush_pending_to_synth_batch(
                &pending,
                &schema,
                &tx,
                &meter,
                "blocked_test",
                &positions
            ),
            drain
        );

        assert!(
            blocked.total() >= Duration::from_millis(50),
            "{:?}",
            blocked.total()
        );
    }

    async fn create_state_backend(name: &str) -> Arc<dyn StateOperatorBackend<HybridSourceState>> {
        let state_config = StateBackendConfig {
            backend_type: streamling_config::StateBackendType::InMemory,
            postgres: None,
            sqlite: None,
        };
        let factory = streamling_state::StateBackendFactories::new(state_config)
            .expect("Failed to create state backend factory");
        factory.create::<HybridSourceState>(name)
    }

    #[derive(Debug)]
    struct MockTableProvider {
        schema: SchemaRef,
        name: String,
    }

    impl MockTableProvider {
        fn new(name: String) -> Self {
            Self {
                schema: create_test_schema(),
                name,
            }
        }
    }

    #[async_trait]
    impl TableProvider for MockTableProvider {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            _state: &dyn datafusion::catalog::Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Err(DataFusionError::NotImplemented(format!(
                "Mock table provider {} scan not implemented",
                self.name
            )))
        }
    }

    /// A bounded-phase mock that reports `has_persisted_state` to the
    /// hybrid restore probe. Used to exercise `RestoreFromHighestBoundedState`.
    #[derive(Debug)]
    pub(super) struct MockStatefulBoundedProvider {
        schema: SchemaRef,
        name: String,
        has_state: bool,
    }

    impl MockStatefulBoundedProvider {
        fn new(name: String, has_state: bool) -> Self {
            Self {
                schema: create_test_schema(),
                name,
                has_state,
            }
        }

        pub(super) fn has_persisted_state(&self) -> bool {
            self.has_state
        }
    }

    #[async_trait]
    impl TableProvider for MockStatefulBoundedProvider {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            _state: &dyn datafusion::catalog::Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Err(DataFusionError::NotImplemented(format!(
                "MockStatefulBoundedProvider {} scan not implemented",
                self.name
            )))
        }
    }

    #[derive(Debug)]
    struct MockOffsetProvider {
        offsets: HashMap<i32, u32>,
    }

    impl MockOffsetProvider {
        fn new(offsets: HashMap<i32, u32>) -> Self {
            Self { offsets }
        }
    }

    #[async_trait]
    impl OffsetProvider for MockOffsetProvider {
        async fn get_offsets(&self) -> DataFusionResult<HashMap<i32, u32>> {
            Ok(self.offsets.clone())
        }
    }

    static SESSION_MANAGER: LazyLock<SessionManager, fn() -> SessionManager> =
        LazyLock::new(|| {
            SessionManager::new(100, 10, DynamicTableRegistry::new(), 1)
                .expect("session manager initialisation failed")
        });

    #[test]
    fn clickhouse_reads_as_decimal_arb_accepts_the_native_decimal_band() {
        use streamling_core::types::decimal_arb::DecimalArbType;
        // The sink writes a decimal_arb within the Decimal cap as a native
        // Decimal(p, s); reading that history back must be admitted.
        let narrow = DecimalArbType::field("amount", 20, 2, true).unwrap();
        assert!(HybridTableProvider::clickhouse_reads_as_decimal_arb(
            &DataType::Decimal128(20, 2),
            &narrow
        ));
        assert!(HybridTableProvider::clickhouse_reads_as_decimal_arb(
            &DataType::Decimal256(76, 18),
            &narrow
        ));
        assert!(!HybridTableProvider::clickhouse_reads_as_decimal_arb(
            &DataType::Int64,
            &narrow
        ));
    }

    #[test]
    fn nested_decimal_arb_under_list_of_struct_is_compatible() {
        use streamling_core::types::decimal_arb::DecimalArbType;
        // ClickHouse `Array(Tuple(purpose Nullable(String), value String))`
        // backing a Kafka `List<Struct<purpose, value decimal_arb>>` column.
        let bounded = DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(
                vec![
                    Field::new("purpose", DataType::Utf8, true),
                    Field::new("value", DataType::Utf8, false),
                ]
                .into(),
            ),
            false,
        )));
        let unbounded = DataType::List(Arc::new(Field::new(
            "element",
            DataType::Struct(
                vec![
                    Field::new("purpose", DataType::Utf8, true),
                    DecimalArbType::field("value", 100, 0, true).unwrap(),
                ]
                .into(),
            ),
            true,
        )));
        assert!(HybridTableProvider::is_compatible_data_type(
            &bounded, &unbounded
        ));
    }

    #[test]
    fn struct_with_reordered_fields_is_compatible() {
        // Kafka and ClickHouse can declare struct fields in different orders;
        // the bounded read reorders them to the unbounded schema.
        let strukt = |names: [&str; 2]| {
            DataType::Struct(
                names
                    .iter()
                    .map(|n| Field::new(*n, DataType::Utf8, true))
                    .collect(),
            )
        };
        assert!(HybridTableProvider::is_compatible_data_type(
            &strukt(["b", "a"]),
            &strukt(["a", "b"])
        ));
        assert!(!HybridTableProvider::is_compatible_data_type(
            &strukt(["a", "c"]),
            &strukt(["a", "b"])
        ));
    }

    #[test]
    fn nullable_bounded_list_item_cannot_back_a_non_nullable_one() {
        let list =
            |nullable| DataType::List(Arc::new(Field::new("item", DataType::Utf8, nullable)));
        assert!(HybridTableProvider::is_compatible_data_type(
            &list(false),
            &list(true)
        ));
        assert!(!HybridTableProvider::is_compatible_data_type(
            &list(true),
            &list(false)
        ));
    }

    #[test]
    fn string_and_binary_bounded_types_back_view_unbounded_types() {
        assert!(HybridTableProvider::is_compatible_data_type(
            &DataType::Utf8,
            &DataType::Utf8View
        ));
        assert!(HybridTableProvider::is_compatible_data_type(
            &DataType::LargeUtf8,
            &DataType::Utf8View
        ));
        assert!(HybridTableProvider::is_compatible_data_type(
            &DataType::Binary,
            &DataType::BinaryView
        ));
        assert!(HybridTableProvider::is_compatible_data_type(
            &DataType::LargeBinary,
            &DataType::BinaryView
        ));
        // Nested view target under a list is also compatible.
        let bounded_list = DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)));
        let unbounded_list =
            DataType::List(Arc::new(Field::new("element", DataType::Utf8View, true)));
        assert!(HybridTableProvider::is_compatible_data_type(
            &bounded_list,
            &unbounded_list
        ));
        // Reverse direction is not implicitly widened.
        assert!(!HybridTableProvider::is_compatible_data_type(
            &DataType::Utf8View,
            &DataType::Utf8
        ));
    }

    #[test]
    fn hybrid_bounded_batch_normalizes_string_and_binary_to_view() {
        use arrow::array::{
            Array, AsArray, BinaryArray, FixedSizeListArray, Int64Array, LargeStringArray,
            ListBuilder, StringArray, StringBuilder,
        };

        let mut list_builder = ListBuilder::new(StringBuilder::new());
        list_builder
            .values()
            .append_value("long_nested_topic_value");
        list_builder.append(true);
        list_builder.append_null();

        let fsl = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Utf8, true)),
            2,
            Arc::new(StringArray::from(vec![
                Some("fixed_slot_0_long"),
                Some("fixed_slot_1_long"),
                None,
                None,
            ])),
            None,
        )
        .unwrap();

        let source_schema = Arc::new(Schema::new(vec![
            Field::new("raw", DataType::Binary, true),
            Field::new("input", DataType::LargeUtf8, true),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new(
                "pair",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Utf8, true)), 2),
                true,
            ),
            Field::new("extra", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            source_schema,
            vec![
                Arc::new(BinaryArray::from_opt_vec(vec![
                    Some(b"0123456789abcdef".as_slice()),
                    None,
                ])),
                Arc::new(LargeStringArray::from(vec![
                    Some("0x1234567890abcdef1234567890abcdef"),
                    None,
                ])),
                Arc::new(list_builder.finish()),
                Arc::new(fsl),
                Arc::new(Int64Array::from(vec![1, 2])),
            ],
        )
        .unwrap();

        let target_schema = Arc::new(Schema::new(vec![
            Field::new("input", DataType::Utf8View, true),
            Field::new("raw", DataType::BinaryView, true),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("element", DataType::Utf8View, true))),
                true,
            ),
            Field::new(
                "pair",
                DataType::FixedSizeList(
                    Arc::new(Field::new("element", DataType::Utf8View, true)),
                    2,
                ),
                true,
            ),
        ]));

        // Exercises the exact two-step path HybridSourceExec runs on every batch.
        let aligned = align_batch_to_schema(&batch, &target_schema, &batch.schema()).unwrap();
        let normalized =
            ClickHouseClient::normalize_batch_from_clickhouse(&aligned, &target_schema).unwrap();

        assert_eq!(normalized.schema(), target_schema);
        assert_eq!(
            normalized.column(0).as_string_view().value(0),
            "0x1234567890abcdef1234567890abcdef"
        );
        assert!(normalized.column(0).is_null(1));
        assert_eq!(
            normalized.column(1).as_binary_view().value(0),
            b"0123456789abcdef"
        );
        assert!(normalized.column(1).is_null(1));

        let aligned_list = normalized.column(2).as_list::<i32>();
        assert_eq!(
            aligned_list.values().as_string_view().value(0),
            "long_nested_topic_value"
        );
        assert!(aligned_list.is_null(1));

        let aligned_pair = normalized.column(3).as_fixed_size_list();
        assert_eq!(
            aligned_pair.values().as_string_view().value(0),
            "fixed_slot_0_long"
        );
        assert_eq!(
            aligned_pair.values().as_string_view().value(1),
            "fixed_slot_1_long"
        );
    }

    #[test]
    fn clickhouse_read_type_reads_a_hinted_wide_int_as_text() {
        use streamling_core::types::decimal_arb::{DecimalArbType, NativeIntKind};
        // The hint says how a sink writes the column; the history table of a
        // u256-hinted `decimal(100, 0)` stream may well be Int256, and
        // `CAST(x AS UInt256)` wraps its negatives inside ClickHouse.
        let hinted = DecimalArbType::with_native_int_kind(
            DecimalArbType::field("amount", 100, 0, true).unwrap(),
            NativeIntKind::U256,
        )
        .unwrap();
        assert_eq!(
            ClickHouseSchemaAdapter::clickhouse_read_type(&hinted),
            "String"
        );
        let narrow = DecimalArbType::field("amount", 76, 18, true).unwrap();
        assert_eq!(
            ClickHouseSchemaAdapter::clickhouse_read_type(&narrow),
            "Decimal(76, 18)"
        );
        let wide = DecimalArbType::field("amount", 100, 18, true).unwrap();
        assert_eq!(
            ClickHouseSchemaAdapter::clickhouse_read_type(&wide),
            "String"
        );
    }

    #[test]
    fn convert_field_type_casts_numeric_to_target_type() {
        let source = Field::new("src_block", DataType::UInt64, false);
        let target = Field::new("block", DataType::Int64, false);
        let expr = ClickHouseSchemaAdapter::convert_field_type(&source, &target);
        assert_eq!(expr, "CAST(`src_block` AS Int64) AS `block`");
    }

    #[test]
    fn convert_field_type_casts_nullable_numeric() {
        let source = Field::new("src_block", DataType::UInt64, false);
        let target = Field::new("block", DataType::Int64, true);
        let expr = ClickHouseSchemaAdapter::convert_field_type(&source, &target);
        assert_eq!(expr, "CAST(`src_block` AS Nullable(Int64)) AS `block`");
    }

    #[test]
    fn convert_field_type_keeps_nullable_when_source_is_nullable() {
        let source = Field::new("max_fee_per_gas", DataType::UInt64, true);
        let target = Field::new("max_fee_per_gas", DataType::Int64, false);
        let expr = ClickHouseSchemaAdapter::convert_field_type(&source, &target);
        assert_eq!(
            expr,
            "CAST(`max_fee_per_gas` AS Nullable(Int64)) AS `max_fee_per_gas`"
        );
    }

    #[test]
    fn convert_field_type_handles_decimal128() {
        let source = Field::new("src_amount", DataType::UInt64, false);
        let target = Field::new("amount", DataType::Decimal128(10, 2), false);
        let expr = ClickHouseSchemaAdapter::convert_field_type(&source, &target);
        assert_eq!(
            expr,
            "CAST(toDecimal128(`src_amount`, 0) AS Decimal(10, 2)) AS `amount`"
        );
    }

    #[test]
    fn convert_field_type_handles_nullable_decimal128() {
        let source = Field::new("src_amount", DataType::UInt64, false);
        let target = Field::new("amount", DataType::Decimal128(10, 2), true);
        let expr = ClickHouseSchemaAdapter::convert_field_type(&source, &target);
        assert_eq!(
            expr,
            "CAST(toDecimal128(`src_amount`, 0) AS Nullable(Decimal(10, 2))) AS `amount`"
        );
    }

    #[test]
    fn convert_field_type_handles_decimal256() {
        let source = Field::new("src_amount", DataType::UInt64, false);
        let target = Field::new("amount_big", DataType::Decimal256(30, 4), false);
        let expr = ClickHouseSchemaAdapter::convert_field_type(&source, &target);
        assert_eq!(
            expr,
            "CAST(toDecimal256(`src_amount`, 0) AS Decimal(30, 4)) AS `amount_big`"
        );
    }

    #[test]
    fn convert_field_type_handles_nullable_decimal256() {
        let source = Field::new("src_amount", DataType::UInt64, false);
        let target = Field::new("amount_big", DataType::Decimal256(30, 4), true);
        let expr = ClickHouseSchemaAdapter::convert_field_type(&source, &target);
        assert_eq!(
            expr,
            "CAST(toDecimal256(`src_amount`, 0) AS Nullable(Decimal(30, 4))) AS `amount_big`"
        );
    }

    #[test]
    fn convert_field_type_handles_decimal256_with_max_precision() {
        let source = Field::new("src_amount", DataType::UInt64, false);
        let target = Field::new("amount_big", DataType::Decimal256(100, 0), false);
        let expr = ClickHouseSchemaAdapter::convert_field_type(&source, &target);
        assert_eq!(
            expr,
            "CAST(toDecimal256(`src_amount`, 0) AS String) AS `amount_big`"
        );
    }

    // ------- hard-rejection: hybrid_column_type -------

    #[test]
    fn hybrid_column_type_native_for_decimal_arb_within_cap() {
        let field =
            streamling_core::types::decimal_arb::DecimalArbType::field("amount", 50, 5, false)
                .unwrap();
        let out = ClickHouseSchemaAdapter::hybrid_column_type(&field, None).unwrap();
        assert_eq!(out, "Decimal(50, 5)");
    }

    #[test]
    fn hybrid_column_type_keeps_nullability_for_decimal_arb() {
        let field =
            streamling_core::types::decimal_arb::DecimalArbType::field("amount", 50, 5, true)
                .unwrap();
        assert_eq!(
            ClickHouseSchemaAdapter::hybrid_column_type(&field, None).unwrap(),
            "Nullable(Decimal(50, 5))"
        );
    }

    #[test]
    fn hybrid_column_type_rejects_wide_decimal_arb_without_opt_in() {
        let field =
            streamling_core::types::decimal_arb::DecimalArbType::field("amount", 100, 18, false)
                .unwrap();
        let err = ClickHouseSchemaAdapter::hybrid_column_type(&field, None).unwrap_err();
        let msg = format!("{}", err);
        assert!(msg.contains("amount"), "error must name the column: {msg}");
        // ConnectorKind::Hybrid Display is "hybrid"; the Hybrid sink is
        // ClickHouse-backed so either identifier is acceptable, but at
        // minimum the connector name must surface to the user.
        assert!(
            msg.contains("hybrid") || msg.contains("clickhouse"),
            "error must identify the connector: {msg}"
        );
        assert!(
            msg.contains("76"),
            "error must mention the 76-digit cap: {msg}"
        );
        assert!(
            msg.contains("coerce_to: string"),
            "error must point at the remediation: {msg}"
        );
    }

    #[test]
    fn hybrid_column_type_routes_to_string_with_opt_in() {
        let field =
            streamling_core::types::decimal_arb::DecimalArbType::field("amount", 100, 18, false)
                .unwrap();
        let directive = streamling_config::ColumnDirective {
            name: "amount".to_string(),
            coerce_to: Some(streamling_config::CoercionTarget::String),
        };
        let out = ClickHouseSchemaAdapter::hybrid_column_type(&field, Some(&directive)).unwrap();
        assert_eq!(out, "String");
    }

    #[test]
    fn hybrid_column_type_passes_non_decimal_arb_through() {
        // Hybrid (ClickHouse-backed) maps Boolean to UInt8 via the
        // existing `arrow_field_to_clickhouse` helper. The directive-aware
        // wrapper must delegate to it for non-decimal_arb fields.
        let field = Field::new("flag", DataType::Boolean, false);
        let out = ClickHouseSchemaAdapter::hybrid_column_type(&field, None).unwrap();
        let baseline = ClickHouseClient::arrow_field_to_clickhouse(&field);
        assert_eq!(out, baseline);

        // Existing Decimal128 path: the wrapper delegates correctly.
        let field = Field::new("price", DataType::Decimal128(20, 5), false);
        let out = ClickHouseSchemaAdapter::hybrid_column_type(&field, None).unwrap();
        assert_eq!(out, "Decimal(20, 5)");
    }

    #[test]
    fn select_columns_skips_absent_nullable_and_extra_columns() {
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("block_number", DataType::UInt64, false),
            Field::new("insert_time", DataType::Int64, false),
        ]));
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("block_number", DataType::Int64, false),
            Field::new(COLUMN_NAME_OP, DataType::Utf8, false),
            Field::new(
                "after_evm_transfers",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
        ]));

        let columns = ClickHouseSchemaAdapter::select_columns(
            "raw_traces",
            &table_schema,
            &target_schema,
            &[],
            &[],
        )
        .expect("nullable column absent from ClickHouse must not fail");

        assert_eq!(
            columns,
            vec![
                "`id`".to_string(),
                "CAST(`block_number` AS Int64) AS `block_number`".to_string(),
            ]
        );
    }

    #[test]
    fn project_onto_source_maps_by_name_and_drops_absent_columns() {
        let hybrid = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("after_evm_transfers", DataType::Utf8, true),
        ]));
        // Same shape but different order than the hybrid schema.
        let source = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("id", DataType::Int32, false),
        ]));

        // No projection: scan unprojected.
        assert_eq!(project_onto_source(None, &hybrid, &source), None);

        // Same shape (Kafka phase): projection passes through unchanged.
        let same_shape = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("after_evm_transfers", DataType::Utf8, true),
        ]));
        assert_eq!(
            project_onto_source(Some(&vec![2, 0]), &hybrid, &same_shape),
            Some(vec![2, 0])
        );

        // Reordered source: indices re-expressed by name.
        assert_eq!(
            project_onto_source(Some(&vec![2, 0]), &hybrid, &source),
            Some(vec![1])
        );

        // Absent hybrid column is dropped from the projection.
        assert_eq!(
            project_onto_source(Some(&vec![1, 2]), &hybrid, &source),
            Some(vec![0])
        );

        // A projection selecting only absent columns maps to nothing: the
        // inner scan runs unprojected and align_batch_to_schema fills nulls.
        assert_eq!(project_onto_source(Some(&vec![2]), &hybrid, &source), None);
    }

    #[test]
    fn select_columns_rejects_absent_non_nullable_column() {
        let table_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("block_number", DataType::Int64, false),
        ]));

        let err = ClickHouseSchemaAdapter::select_columns(
            "raw_traces",
            &table_schema,
            &target_schema,
            &[],
            &[],
        )
        .expect_err("a non-nullable column cannot be backfilled with nulls");
        assert!(
            err.to_string()
                .contains("column 'block_number' not found in ClickHouse table 'raw_traces'"),
            "got: {err}"
        );
    }

    #[test]
    fn select_columns_rejects_absent_primary_key_column() {
        // The column is nullable, so without the key guard it would be
        // null-filled — unacceptable for a key column feeding sink upserts.
        let table_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("user_id", DataType::Utf8, true),
        ]));

        let err = ClickHouseSchemaAdapter::select_columns(
            "raw_traces",
            &table_schema,
            &target_schema,
            &["user_id".to_string()],
            &[],
        )
        .expect_err("an absent primary-key column cannot be backfilled with nulls");
        assert!(
            err.to_string()
                .contains("column 'user_id' not found in ClickHouse table 'raw_traces'"),
            "got: {err}"
        );
        assert!(err.to_string().contains("primary_key"), "got: {err}");
    }

    #[test]
    fn select_columns_rejects_materialized_column() {
        // Present in system.columns but invisible to the SELECT * probe: a
        // MATERIALIZED/ALIAS column. Null-filling it would be silent data
        // loss, and the bounded scan's SELECT * CTE cannot select it either,
        // so the build must fail loudly.
        let table_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("region", DataType::Utf8, true),
        ]));

        let err = ClickHouseSchemaAdapter::select_columns(
            "raw_traces",
            &table_schema,
            &target_schema,
            &[],
            &["id".to_string(), "region".to_string()],
        )
        .expect_err("a MATERIALIZED/ALIAS column cannot be read by the bounded scan");
        assert!(
            err.to_string()
                .contains("column 'region' of ClickHouse table 'raw_traces' is a MATERIALIZED"),
            "got: {err}"
        );
    }

    #[test]
    fn select_columns_rejects_schema_sharing_no_columns() {
        // Every target column is nullable and absent: without this guard the
        // select list is empty and the bounded scan fails opaquely (or reads
        // an all-NULL backfill) instead of naming the real problem.
        let table_schema = Arc::new(Schema::new(vec![Field::new(
            "legacy",
            DataType::Utf8,
            false,
        )]));
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new(COLUMN_NAME_OP, DataType::Utf8, false),
            Field::new("b", DataType::Int64, true),
        ]));

        let err = ClickHouseSchemaAdapter::select_columns(
            "raw_traces",
            &table_schema,
            &target_schema,
            &[],
            &[],
        )
        .expect_err("a table sharing no columns with the source schema cannot backfill");
        assert!(
            err.to_string()
                .contains("shares no columns with the source schema"),
            "got: {err}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_source_state_management() {
        let bounded_sources = vec![
            Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>,
            Arc::new(MockTableProvider::new("bounded2".to_string())) as Arc<dyn TableProvider>,
        ];
        let unbounded_source =
            Arc::new(MockTableProvider::new("unbounded".to_string())) as Arc<dyn TableProvider>;

        let mut test_offsets = HashMap::new();
        test_offsets.insert(0, 1000);
        test_offsets.insert(1, 2000);
        let offset_provider = Some(
            Arc::new(MockOffsetProvider::new(test_offsets.clone())) as Arc<dyn OffsetProvider>
        );

        let config = HybridSourceConfig {
            bounded_sources,
            unbounded_source,
            offset_provider,
            job_mode: false,
        };

        let state_backend = create_state_backend("test_hybrid_source_state_management").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        let current_source = hybrid_provider.get_current_source().await.unwrap();
        assert_eq!(
            current_source
                .downcast_ref::<MockTableProvider>()
                .unwrap()
                .name,
            "bounded1"
        );

        hybrid_provider.snapshot_unbounded_offsets().await.unwrap();
        assert!(
            hybrid_provider
                .state
                .read()
                .await
                .unbounded_offsets
                .is_none(),
            "only the final bounded phase takes the snapshot"
        );
        hybrid_provider.advance_to_next_phase().await.unwrap();

        let current_source = hybrid_provider.get_current_source().await.unwrap();
        assert_eq!(
            current_source
                .downcast_ref::<MockTableProvider>()
                .unwrap()
                .name,
            "bounded2"
        );

        hybrid_provider.snapshot_unbounded_offsets().await.unwrap();
        hybrid_provider.advance_to_next_phase().await.unwrap();

        let current_source = hybrid_provider.get_current_source().await.unwrap();
        assert_eq!(
            current_source
                .downcast_ref::<MockTableProvider>()
                .unwrap()
                .name,
            "unbounded"
        );

        let state = hybrid_provider.state.read().await;
        assert!(state.unbounded_offsets.is_some());
        let offsets = state.unbounded_offsets.as_ref().unwrap();
        assert_eq!(offsets.get(&0), Some(&1000));
        assert_eq!(offsets.get(&1), Some(&2000));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_source_in_memory_state() {
        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: None,
            job_mode: false,
        };

        let state_backend = create_state_backend("test_hybrid_source_in_memory_state").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        let initial_state = hybrid_provider.state.read().await;
        assert_eq!(initial_state.current_phase, 0);
        assert_eq!(initial_state.completed_phases, vec![false]);
        drop(initial_state);

        hybrid_provider.advance_to_next_phase().await.unwrap();

        let updated_state = hybrid_provider.state.read().await;
        assert_eq!(updated_state.current_phase, 1);
        assert_eq!(updated_state.completed_phases, vec![true]);
        let current_source = hybrid_provider.get_current_source().await.unwrap();
        assert_eq!(
            current_source
                .downcast_ref::<MockTableProvider>()
                .unwrap()
                .name,
            "unbounded"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_source_without_offset_provider() {
        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: None,
            job_mode: false,
        };

        let state_backend =
            create_state_backend("test_hybrid_source_without_offset_provider").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        hybrid_provider.advance_to_next_phase().await.unwrap();
        let current_source = hybrid_provider.get_current_source().await.unwrap();
        assert_eq!(
            current_source
                .downcast_ref::<MockTableProvider>()
                .unwrap()
                .name,
            "unbounded"
        );

        let state = hybrid_provider.state.read().await;
        assert!(state.unbounded_offsets.is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_source_empty_bounded_sources() {
        let unbounded_source =
            Arc::new(MockTableProvider::new("unbounded".to_string())) as Arc<dyn TableProvider>;

        let config = HybridSourceConfig {
            bounded_sources: vec![],
            unbounded_source,
            offset_provider: None,
            job_mode: false,
        };

        let state_backend = create_state_backend("test_hybrid_source_empty_bounded_sources").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        let current_source = hybrid_provider.get_current_source().await.unwrap();
        assert_eq!(
            current_source
                .downcast_ref::<MockTableProvider>()
                .unwrap()
                .name,
            "unbounded"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_source_configuration_and_integration() {
        let bounded_sources = vec![
            Arc::new(MockTableProvider::new("clickhouse_mock".to_string()))
                as Arc<dyn TableProvider>,
        ];
        let unbounded_source =
            Arc::new(MockTableProvider::new("kafka_mock".to_string())) as Arc<dyn TableProvider>;

        let config = HybridSourceConfig {
            bounded_sources,
            unbounded_source,
            offset_provider: None,
            job_mode: false,
        };

        let state_backend = create_state_backend("test_integration").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        let current_source = hybrid_provider.get_current_source().await.unwrap();
        assert_eq!(
            current_source
                .downcast_ref::<MockTableProvider>()
                .unwrap()
                .name,
            "clickhouse_mock"
        );

        hybrid_provider.advance_to_next_phase().await.unwrap();

        let final_source = hybrid_provider.get_current_source().await.unwrap();
        assert_eq!(
            final_source
                .downcast_ref::<MockTableProvider>()
                .unwrap()
                .name,
            "kafka_mock"
        );

        let state = hybrid_provider.state.read().await;
        assert_eq!(state.current_phase, 1, "Should be in unbounded phase");
        assert_eq!(
            state.completed_phases,
            vec![true],
            "Bounded phase should be marked complete"
        );
    }

    // Helper structs for schema validation tests
    #[derive(Debug)]
    struct BoundedSourceWithSchema {
        inner: Arc<MockTableProvider>,
        schema: SchemaRef,
    }

    #[async_trait]
    impl TableProvider for BoundedSourceWithSchema {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            state: &dyn datafusion::catalog::Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            self.inner.scan(state, projection, filters, limit).await
        }
    }

    #[derive(Debug)]
    struct UnboundedSourceWithSchema {
        inner: Arc<MockTableProvider>,
        schema: SchemaRef,
    }

    #[async_trait]
    impl TableProvider for UnboundedSourceWithSchema {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            state: &dyn datafusion::catalog::Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            self.inner.scan(state, projection, filters, limit).await
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_table_provider_schema_validation_success() {
        let bounded_schema = Arc::new(Schema::new(vec![
            Field::new("block", DataType::Int64, false),
            Field::new("id", DataType::Utf8, false),
            Field::new("data", DataType::Utf8, false),
            Field::new("timestamp", DataType::Int64, false),
            Field::new("extra_field", DataType::Utf8, true),
        ]));

        let unbounded_schema = Arc::new(Schema::new(vec![
            Field::new("block", DataType::Int64, false),
            Field::new("id", DataType::Utf8, false),
            Field::new("data", DataType::Utf8, false),
            Field::new("timestamp", DataType::Int64, false),
        ]));

        let bounded_source = Arc::new(MockTableProvider::new("bounded".to_string()));
        let unbounded_source = Arc::new(MockTableProvider::new("unbounded".to_string()));

        let bounded_source_with_schema = BoundedSourceWithSchema {
            inner: bounded_source,
            schema: bounded_schema.clone(),
        };
        let unbounded_source_with_schema = UnboundedSourceWithSchema {
            inner: unbounded_source,
            schema: unbounded_schema.clone(),
        };

        let config = HybridSourceConfig {
            bounded_sources: vec![Arc::new(bounded_source_with_schema)],
            unbounded_source: Arc::new(unbounded_source_with_schema),
            offset_provider: None,
            job_mode: false,
        };

        let state_backend = create_state_backend("test_schema_validation_success").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_schema_validation_success".to_string(),
            config,
            unbounded_schema.clone(),
            state_backend,
            SESSION_MANAGER.clone(),
        );

        assert!(
            hybrid_provider.is_ok(),
            "Should successfully create hybrid provider with compatible schemas"
        );

        let provider = hybrid_provider.unwrap();
        let schema = provider.schema();
        assert!(
            schema.field_with_name("block").is_ok(),
            "Should have block field"
        );
        assert!(schema.field_with_name("id").is_ok(), "Should have id field");
        assert!(
            schema.field_with_name("data").is_ok(),
            "Should have data field"
        );
        assert!(
            schema.field_with_name("timestamp").is_ok(),
            "Should have timestamp field"
        );
        assert!(
            schema.field_with_name("extra_field").is_err(),
            "Should not have extra_field as we use unbounded schema"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_table_provider_schema_validation_failure() {
        let bounded_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("data", DataType::Utf8, false),
        ]));

        let unbounded_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("data", DataType::Utf8, false),
            Field::new("timestamp", DataType::Int64, false),
            Field::new("block", DataType::Int64, false),
        ]));

        let bounded_source = Arc::new(MockTableProvider::new("bounded".to_string()));
        let unbounded_source = Arc::new(MockTableProvider::new("unbounded".to_string()));

        let bounded_source_with_schema = BoundedSourceWithSchema {
            inner: bounded_source,
            schema: bounded_schema.clone(),
        };
        let unbounded_source_with_schema = UnboundedSourceWithSchema {
            inner: unbounded_source,
            schema: unbounded_schema.clone(),
        };

        let config = HybridSourceConfig {
            bounded_sources: vec![Arc::new(bounded_source_with_schema)],
            unbounded_source: Arc::new(unbounded_source_with_schema),
            offset_provider: None,
            job_mode: false,
        };

        let state_backend = create_state_backend("test_schema_validation_failure").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_schema_validation_failure".to_string(),
            config,
            bounded_schema,
            state_backend,
            SESSION_MANAGER.clone(),
        );

        assert!(
            hybrid_provider.is_err(),
            "Should fail to create hybrid provider with incompatible schemas"
        );

        let error = hybrid_provider.unwrap_err();
        let error_message = format!("{}", error);
        assert!(
            error_message.contains("not found in bounded source"),
            "Error should mention missing columns, got: {}",
            error_message
        );
        assert!(
            error_message.contains("timestamp") || error_message.contains("block"),
            "Error should mention the missing timestamp or block columns, got: {}",
            error_message
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_table_provider_schema_validation_list_item_name_compatibility() {
        let bounded_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new(
                "blob_versioned_hashes",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, false))),
                false,
            ),
        ]));

        let unbounded_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new(
                "blob_versioned_hashes",
                DataType::List(Arc::new(Field::new("element", DataType::Utf8, false))),
                false,
            ),
        ]));

        let bounded_source = Arc::new(MockTableProvider::new("bounded".to_string()));
        let unbounded_source = Arc::new(MockTableProvider::new("unbounded".to_string()));

        let bounded_source_with_schema = BoundedSourceWithSchema {
            inner: bounded_source,
            schema: bounded_schema.clone(),
        };
        let unbounded_source_with_schema = UnboundedSourceWithSchema {
            inner: unbounded_source,
            schema: unbounded_schema.clone(),
        };

        let config = HybridSourceConfig {
            bounded_sources: vec![Arc::new(bounded_source_with_schema)],
            unbounded_source: Arc::new(unbounded_source_with_schema),
            offset_provider: None,
            job_mode: false,
        };

        let state_backend =
            create_state_backend("test_schema_validation_list_item_name_compatibility").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_schema_validation_list_item_name_compatibility".to_string(),
            config,
            unbounded_schema,
            state_backend,
            SESSION_MANAGER.clone(),
        );

        assert!(
            hybrid_provider.is_ok(),
            "List element field name differences (item vs element) should be compatible"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_source_job_mode_config() {
        let bounded_sources = vec![
            Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>,
            Arc::new(MockTableProvider::new("bounded2".to_string())) as Arc<dyn TableProvider>,
        ];
        let unbounded_source =
            Arc::new(MockTableProvider::new("unbounded".to_string())) as Arc<dyn TableProvider>;

        let config = HybridSourceConfig {
            bounded_sources,
            unbounded_source,
            offset_provider: None,
            job_mode: true,
        };

        let state_backend = create_state_backend("test_hybrid_source_job_mode_config").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        // Advance through both bounded phases
        hybrid_provider.advance_to_next_phase().await.unwrap();
        let state = hybrid_provider.state.read().await;
        assert_eq!(state.current_phase, 1, "Should be in second bounded phase");
        assert!(
            !state.completed_phases.iter().all(|&c| c),
            "Not all phases complete yet"
        );
        drop(state);

        hybrid_provider.advance_to_next_phase().await.unwrap();
        let state = hybrid_provider.state.read().await;
        assert_eq!(
            state.current_phase,
            hybrid_provider.config.bounded_sources.len(),
            "Should be past all bounded phases"
        );
        assert!(hybrid_provider.config.job_mode, "job_mode should be true");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_source_non_job_mode_unchanged() {
        let bounded_sources = vec![
            Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
        ];
        let unbounded_source =
            Arc::new(MockTableProvider::new("unbounded".to_string())) as Arc<dyn TableProvider>;

        let config = HybridSourceConfig {
            bounded_sources,
            unbounded_source,
            offset_provider: None,
            job_mode: false,
        };

        let state_backend = create_state_backend("test_hybrid_source_non_job_mode_unchanged").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        // Advance past bounded phase
        hybrid_provider.advance_to_next_phase().await.unwrap();

        // With job_mode=false, the unbounded source should be reachable
        let current_source = hybrid_provider.get_current_source().await.unwrap();
        assert_eq!(
            current_source
                .downcast_ref::<MockTableProvider>()
                .unwrap()
                .name,
            "unbounded",
            "With job_mode=false, unbounded source should be reachable"
        );

        let state = hybrid_provider.state.read().await;
        assert_eq!(
            state.current_phase,
            hybrid_provider.config.bounded_sources.len(),
            "Should be in unbounded phase"
        );
        assert!(!hybrid_provider.config.job_mode, "job_mode should be false");
    }

    // -- helpers for execute-path tests --

    /// A TableProvider whose scan() returns a real ExecutionPlan that produces
    /// a finite (empty) stream, allowing HybridSourceExec::execute() to be tested.
    #[derive(Debug)]
    struct FiniteMockTableProvider {
        schema: SchemaRef,
        executions: Arc<std::sync::atomic::AtomicU32>,
    }

    impl FiniteMockTableProvider {
        fn new() -> Self {
            Self {
                schema: create_test_schema(),
                executions: Arc::default(),
            }
        }
    }

    #[async_trait]
    impl TableProvider for FiniteMockTableProvider {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }
        fn table_type(&self) -> TableType {
            TableType::Base
        }
        async fn scan(
            &self,
            _state: &dyn datafusion::catalog::Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(FiniteMockExec {
                schema: self.schema.clone(),
                executions: self.executions.clone(),
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(self.schema.clone()),
                    datafusion::physical_plan::Partitioning::UnknownPartitioning(1),
                    datafusion::physical_plan::execution_plan::EmissionType::Final,
                    datafusion::physical_plan::execution_plan::Boundedness::Bounded,
                )),
            }))
        }
    }

    /// Minimal ExecutionPlan that yields an empty, immediately-terminating stream.
    #[derive(Debug)]
    struct FiniteMockExec {
        schema: SchemaRef,
        executions: Arc<std::sync::atomic::AtomicU32>,
        properties: Arc<PlanProperties>,
    }

    impl DisplayAs for FiniteMockExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "FiniteMockExec")
        }
    }

    impl ExecutionPlan for FiniteMockExec {
        fn name(&self) -> &str {
            "FiniteMockExec"
        }
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }
        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }
        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> DataFusionResult<SendableRecordBatchStream> {
            self.executions
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let schema = self.schema.clone();
            Ok(Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    schema,
                    futures::stream::empty(),
                ),
            ))
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_source_execute_terminates_in_job_mode() {
        let bounded_sources: Vec<Arc<dyn TableProvider>> = vec![
            Arc::new(FiniteMockTableProvider::new()),
            Arc::new(FiniteMockTableProvider::new()),
        ];
        let unbounded_source: Arc<dyn TableProvider> = Arc::new(FiniteMockTableProvider::new());

        let config = HybridSourceConfig {
            bounded_sources,
            unbounded_source,
            offset_provider: None,
            job_mode: true,
        };

        let state_backend =
            create_state_backend("test_hybrid_source_execute_terminates_in_job_mode").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_execute_job_mode".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        let session_state = SESSION_MANAGER.session_state();
        let plan = hybrid_provider
            .scan(&session_state, None, &[], None)
            .await
            .expect("scan should succeed");

        let context = Arc::new(TaskContext::default());
        let stream = plan.execute(0, context).expect("execute should succeed");

        // Collect the stream — it MUST terminate (not hang) because job_mode=true
        // causes break after bounded phases complete.
        let batches: Vec<_> = stream.collect().await;
        // Stream should have ended without error
        for batch in &batches {
            assert!(batch.is_ok(), "stream batch should not be an error");
        }

        // Verify state: both bounded phases should be complete
        let state = hybrid_provider.state.read().await;
        assert_eq!(
            state.current_phase,
            hybrid_provider.config.bounded_sources.len(),
            "Should have advanced past all bounded phases"
        );
        assert!(
            state.completed_phases.iter().all(|&c| c),
            "All bounded phases should be marked complete"
        );
    }

    /// The wrapper decides once, at `execute`, whether it or the operator
    /// measures `starved`. Phases claim the meter later, inside the spawned
    /// task, so the hybrid source must reserve it up front.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_source_reserves_the_node_meter_at_execute() {
        use streamling_core::telemetry::recorder::get_metrics_recorder;

        let config = HybridSourceConfig {
            bounded_sources: vec![Arc::new(FiniteMockTableProvider::new())],
            unbounded_source: Arc::new(FiniteMockTableProvider::new()),
            offset_provider: None,
            job_mode: true,
        };
        let state_backend =
            create_state_backend("test_hybrid_source_reserves_the_node_meter_at_execute").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_reserves_meter".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();
        let plan = hybrid_provider
            .scan(&SESSION_MANAGER.session_state(), None, &[], None)
            .await
            .expect("scan should succeed");

        let (context, meter) = TaskWaitMeter::install(
            &TaskContext::default(),
            get_metrics_recorder(),
            "test_reserves_meter",
            None,
        );
        let stream = plan.execute(0, context).expect("execute should succeed");
        assert!(meter.is_claimed(), "reserved before any phase runs");
        let _: Vec<_> = stream.collect().await;
    }

    /// A phase source that claims its node meter and works for 40ms.
    #[derive(Debug)]
    struct ClaimingMockProvider;

    #[async_trait]
    impl TableProvider for ClaimingMockProvider {
        fn schema(&self) -> SchemaRef {
            create_test_schema()
        }
        fn table_type(&self) -> TableType {
            TableType::Base
        }
        async fn scan(
            &self,
            _state: &dyn datafusion::catalog::Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            let schema = create_test_schema();
            Ok(Arc::new(ClaimingMockExec {
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(schema.clone()),
                    datafusion::physical_plan::Partitioning::UnknownPartitioning(1),
                    datafusion::physical_plan::execution_plan::EmissionType::Final,
                    datafusion::physical_plan::execution_plan::Boundedness::Bounded,
                )),
                schema,
            }))
        }
    }

    #[derive(Debug)]
    struct ClaimingMockExec {
        schema: SchemaRef,
        properties: Arc<PlanProperties>,
    }

    impl DisplayAs for ClaimingMockExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "ClaimingMockExec")
        }
    }

    impl ExecutionPlan for ClaimingMockExec {
        fn name(&self) -> &str {
            "ClaimingMockExec"
        }
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }
        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }
        fn execute(
            &self,
            _partition: usize,
            context: Arc<TaskContext>,
        ) -> DataFusionResult<SendableRecordBatchStream> {
            let task_wait = TaskWaitMeter::claim(&context);
            let work = futures::stream::once(async move {
                tokio::time::sleep(Duration::from_millis(40)).await;
                drop(task_wait);
            })
            .filter_map(|()| futures::future::ready(None));
            Ok(Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    self.schema.clone(),
                    work,
                ),
            ))
        }
    }

    /// Phases run behind their own `WrappingExec`, which must not shadow the
    /// meter the hybrid reserved: the phase work is the hybrid node's `busy`.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_phase_work_reaches_the_hybrid_node_meter() {
        use streamling_core::operators::wrapping::WrappingSourceTableProvider;
        use streamling_core::telemetry::recorder::get_metrics_recorder;

        let phase = |name: &str| -> Arc<dyn TableProvider> {
            Arc::new(WrappingSourceTableProvider::new(
                Arc::new(ClaimingMockProvider),
                name.to_string(),
                None,
                None,
            ))
        };
        let config = HybridSourceConfig {
            bounded_sources: vec![phase("phase_meter_bounded_0")],
            unbounded_source: phase("phase_meter_unbounded"),
            offset_provider: None,
            job_mode: true,
        };
        let state_backend =
            create_state_backend("test_hybrid_phase_work_reaches_the_hybrid_node_meter").await;
        let hybrid_provider = HybridTableProvider::new(
            "phase_meter".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();
        let plan = hybrid_provider
            .scan(&SESSION_MANAGER.session_state(), None, &[], None)
            .await
            .expect("scan should succeed");

        let (context, meter) = TaskWaitMeter::install(
            &TaskContext::default(),
            get_metrics_recorder(),
            "phase_meter",
            None,
        );
        let stream = plan.execute(0, context).expect("execute should succeed");
        let _: Vec<_> = stream.collect().await;
        let busy = meter.totals().busy;
        assert!(
            busy >= Duration::from_millis(40),
            "the bounded phase's 40ms of work must be the hybrid node's busy, got {busy:?}"
        );
    }

    /// A bounded phase that behaves like the real ClickHouse provider: its
    /// scan IGNORES the pushed-down projection and emits one full-width batch
    /// whose column order differs from the hybrid (unbounded/Kafka) schema.
    #[derive(Debug)]
    struct ReorderedBatchMockProvider {
        schema: SchemaRef,
    }

    impl ReorderedBatchMockProvider {
        /// Schema is create_test_schema() reversed: [name, id] vs [id, name].
        fn new() -> Self {
            Self {
                schema: Arc::new(Schema::new(vec![
                    Field::new("name", DataType::Utf8, false),
                    Field::new("id", DataType::Int32, false),
                ])),
            }
        }
    }

    #[async_trait]
    impl TableProvider for ReorderedBatchMockProvider {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }
        fn table_type(&self) -> TableType {
            TableType::Base
        }
        async fn scan(
            &self,
            _state: &dyn datafusion::catalog::Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(ReorderedBatchMockExec {
                schema: self.schema.clone(),
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(self.schema.clone()),
                    datafusion::physical_plan::Partitioning::UnknownPartitioning(1),
                    datafusion::physical_plan::execution_plan::EmissionType::Final,
                    datafusion::physical_plan::execution_plan::Boundedness::Bounded,
                )),
            }))
        }
    }

    /// Emits exactly one [name, id] batch, then ends.
    #[derive(Debug)]
    struct ReorderedBatchMockExec {
        schema: SchemaRef,
        properties: Arc<PlanProperties>,
    }

    impl DisplayAs for ReorderedBatchMockExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "ReorderedBatchMockExec")
        }
    }

    impl ExecutionPlan for ReorderedBatchMockExec {
        fn name(&self) -> &str {
            "ReorderedBatchMockExec"
        }
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }
        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }
        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> DataFusionResult<SendableRecordBatchStream> {
            use datafusion::arrow::array::{Int32Array, StringArray};
            let batch = RecordBatch::try_new(
                self.schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec!["a", "b"])),
                    Arc::new(Int32Array::from(vec![1, 2])),
                ],
            )
            .expect("mock batch must build");
            Ok(Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    self.schema.clone(),
                    futures::stream::once(async move { Ok(batch) }),
                ),
            ))
        }
    }

    /// Reproduces the production planner assertion ("Input field name
    /// reward_type does not match with the projection expression
    /// block_timestamp"): a scan given a projection must report the PROJECTED
    /// schema. Reporting the provider's full schema makes DataFusion pair
    /// projection expressions against full-schema fields by index.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_scan_with_projection_reports_projected_schema() {
        let config = HybridSourceConfig {
            bounded_sources: vec![Arc::new(FiniteMockTableProvider::new())],
            unbounded_source: Arc::new(FiniteMockTableProvider::new()),
            offset_provider: None,
            job_mode: true,
        };
        let state_backend = create_state_backend("test_scan_projection_schema").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_scan_projection_schema".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        let session_state = SESSION_MANAGER.session_state();
        let projection = vec![1usize]; // just "name"
        let plan = hybrid_provider
            .scan(&session_state, Some(&projection), &[], None)
            .await
            .expect("scan should succeed");

        let expected = Arc::new(create_test_schema().project(&projection).unwrap());
        assert_eq!(
            plan.schema(),
            expected,
            "plan must report the projected schema, not the full provider schema"
        );
    }

    /// The bounded ClickHouse provider ignores the pushed-down projection and
    /// emits full-width batches in ITS OWN column order. The hybrid exec must
    /// still deliver batches shaped exactly like its declared (projected)
    /// schema, aligning columns by name.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_execute_with_projection_aligns_reordered_phase_batches() {
        let config = HybridSourceConfig {
            bounded_sources: vec![Arc::new(ReorderedBatchMockProvider::new())],
            unbounded_source: Arc::new(FiniteMockTableProvider::new()),
            offset_provider: None,
            job_mode: true,
        };
        let state_backend = create_state_backend("test_execute_projection_align").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_execute_projection_align".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        let session_state = SESSION_MANAGER.session_state();
        let projection = vec![1usize]; // just "name"
        let plan = hybrid_provider
            .scan(&session_state, Some(&projection), &[], None)
            .await
            .expect("scan should succeed");

        let context = Arc::new(TaskContext::default());
        let stream = plan.execute(0, context).expect("execute should succeed");
        let batches: Vec<_> = stream.collect().await;

        let expected_schema = Arc::new(create_test_schema().project(&projection).unwrap());
        let mut saw_data = false;
        for batch in batches {
            let batch = batch.expect("stream batch should not be an error");
            if batch.num_rows() == 0 {
                continue; // synthetic marker-flush batches are empty
            }
            saw_data = true;
            assert_eq!(
                batch.schema(),
                expected_schema,
                "batches must match the declared projected schema"
            );
            let names = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .expect("projected column must be the utf8 'name' column");
            assert_eq!(names.value(0), "a");
            assert_eq!(names.value(1), "b");
        }
        assert!(saw_data, "the bounded phase's batch must be forwarded");
    }

    /// A bounded phase shaped like the ClickHouse scan under shutdown: it
    /// emits one batch, and only once shutdown is requested does it finish its
    /// in-flight page (ids 2 and 3) and end its stream.
    #[derive(Debug)]
    struct ShutdownGatedMockProvider {
        schema: SchemaRef,
        shutdown: tokio::sync::watch::Receiver<bool>,
    }

    #[async_trait]
    impl TableProvider for ShutdownGatedMockProvider {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }
        fn table_type(&self) -> TableType {
            TableType::Base
        }
        async fn scan(
            &self,
            _state: &dyn datafusion::catalog::Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(ShutdownGatedMockExec {
                schema: self.schema.clone(),
                shutdown: self.shutdown.clone(),
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(self.schema.clone()),
                    datafusion::physical_plan::Partitioning::UnknownPartitioning(1),
                    datafusion::physical_plan::execution_plan::EmissionType::Final,
                    datafusion::physical_plan::execution_plan::Boundedness::Bounded,
                )),
            }))
        }
    }

    #[derive(Debug)]
    struct ShutdownGatedMockExec {
        schema: SchemaRef,
        shutdown: tokio::sync::watch::Receiver<bool>,
        properties: Arc<PlanProperties>,
    }

    impl DisplayAs for ShutdownGatedMockExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "ShutdownGatedMockExec")
        }
    }

    impl ExecutionPlan for ShutdownGatedMockExec {
        fn name(&self) -> &str {
            "ShutdownGatedMockExec"
        }
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }
        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }
        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> DataFusionResult<SendableRecordBatchStream> {
            use datafusion::arrow::array::{Int32Array, StringArray};
            let schema = self.schema.clone();
            let batch = move |id: i32| {
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int32Array::from(vec![id])),
                        Arc::new(StringArray::from(vec![format!("row_{id}")])),
                    ],
                )
                .map_err(DataFusionError::from)
            };
            let mut shutdown = self.shutdown.clone();
            let first = futures::stream::iter(vec![batch(1)]);
            let rest = futures::stream::once(async move {
                let _ = shutdown.wait_for(|requested| *requested).await;
                futures::stream::iter(vec![batch(2), batch(3)])
            })
            .flatten();
            Ok(Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    self.schema.clone(),
                    first.chain(rest),
                ),
            ))
        }
    }

    /// Regression: on shutdown during a bounded phase the hybrid stopped
    /// reading its inner stream at once, dropping batches the bounded source
    /// had already produced. The ClickHouse source's cursor had advanced past
    /// them, so the terminal checkpoint persisted a position beyond what any
    /// sink received and the restarted job skipped those rows. Every batch
    /// the bounded source emits must be forwarded, and the phase must stay
    /// incomplete so a restart resumes it.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_shutdown_during_bounded_phase_forwards_in_flight_batches() {
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let config = HybridSourceConfig {
            bounded_sources: vec![Arc::new(ShutdownGatedMockProvider {
                schema: create_test_schema(),
                shutdown: shutdown_rx.clone(),
            })],
            unbounded_source: Arc::new(FiniteMockTableProvider::new()),
            offset_provider: None,
            job_mode: true,
        };
        let state_backend = create_state_backend("test_shutdown_bounded_forwards").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_shutdown_bounded_forwards".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap()
        .with_shutdown(shutdown_rx);

        let session_state = SESSION_MANAGER.session_state();
        let plan = hybrid_provider
            .scan(&session_state, None, &[], None)
            .await
            .expect("scan should succeed");
        let mut stream = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute should succeed");

        let mut ids = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.expect("stream batch should not be an error");
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                .expect("id column must be Int32");
            ids.extend(col.iter().flatten());
            if ids == [1] {
                shutdown_tx.send(true).expect("shutdown receiver alive");
            }
        }

        assert_eq!(
            ids,
            vec![1, 2, 3],
            "batches produced after shutdown were dropped"
        );
        let state = hybrid_provider.state.read().await;
        assert_eq!(
            state.current_phase, 0,
            "shutdown must not advance the phase"
        );
        assert_eq!(
            state.completed_phases,
            vec![false],
            "an interrupted bounded phase must not be marked complete"
        );
    }

    /// The Kafka schema may carry a nullable field the ClickHouse dataset
    /// dropped (Arbitrum's `after_evm_transfers`). Building the hybrid source
    /// must succeed and bounded-phase batches must carry that column as nulls,
    /// both with and without a projection that selects it.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_execute_fills_kafka_only_nullable_column_with_nulls() {
        use datafusion::arrow::array::{Array, StringArray};

        let transfers_type = DataType::List(Arc::new(Field::new("element", DataType::Utf8, true)));
        let hybrid_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("after_evm_transfers", transfers_type.clone(), true),
        ]));

        // "missing_only" selects just the Kafka-only column: the mapped
        // source projection is empty, so the inner scan runs unprojected and
        // the null-fill path supplies the column alone.
        for (label, projection) in [
            ("full", None),
            ("projected", Some(vec![2usize, 1])),
            ("missing_only", Some(vec![2usize])),
        ] {
            let config = HybridSourceConfig {
                bounded_sources: vec![Arc::new(ReorderedBatchMockProvider::new())],
                unbounded_source: Arc::new(FiniteMockTableProvider {
                    schema: hybrid_schema.clone(),
                    executions: Arc::default(),
                }),
                offset_provider: None,
                job_mode: true,
            };
            let name = format!("test_fill_missing_nullable_{label}");
            let hybrid_provider = HybridTableProvider::new(
                name.clone(),
                config,
                hybrid_schema.clone(),
                create_state_backend(&name).await,
                SESSION_MANAGER.clone(),
            )
            .expect("a nullable Kafka-only column must not fail schema validation");

            let session_state = SESSION_MANAGER.session_state();
            let plan = hybrid_provider
                .scan(&session_state, projection.as_ref(), &[], None)
                .await
                .expect("scan should succeed");
            let expected_schema = match &projection {
                Some(p) => Arc::new(hybrid_schema.project(p).unwrap()),
                None => hybrid_schema.clone(),
            };

            let batches: Vec<_> = plan
                .execute(0, Arc::new(TaskContext::default()))
                .expect("execute should succeed")
                .collect()
                .await;
            let mut saw_data = false;
            for batch in batches {
                let batch = batch.expect("stream batch should not be an error");
                if batch.num_rows() == 0 {
                    continue;
                }
                saw_data = true;
                let batch_schema = batch.schema();
                let names: Vec<&str> = batch_schema
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect();
                let expected_names: Vec<&str> = expected_schema
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect();
                assert_eq!(names, expected_names, "[{label}] column order");

                let transfers = batch.column_by_name("after_evm_transfers").unwrap();
                assert_eq!(transfers.data_type(), &transfers_type, "[{label}]");
                assert_eq!(transfers.null_count(), 2, "[{label}] filled with nulls");
                if let Some(names_col) = batch.column_by_name("name") {
                    let names = names_col.as_any().downcast_ref::<StringArray>().unwrap();
                    assert_eq!((names.value(0), names.value(1)), ("a", "b"), "[{label}]");
                }
            }
            assert!(
                saw_data,
                "[{label}] the bounded phase's batch must be forwarded"
            );
        }
    }

    /// The bounded phase's last batches are still queued downstream when its
    /// stream ends. Persisting the advance then lets a restart skip that
    /// unacked tail, so it is persisted only on a Finalizer for a Marker that
    /// rode a batch after the tail.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_phase_advance_persists_only_after_post_tail_finalizer() {
        use datafusion::arrow::array::{Int32Array, StringArray};
        use streamling_core::checkpoints::channels::send;
        use streamling_core::checkpoints::checkpoint_management::CheckpointEpoch;

        // Far above the epochs other tests broadcast on the shared channel.
        let pre_tail = CheckpointEpoch(7_000_001);
        let mut md = HashMap::new();
        enrich_batch_metadata_with_checkpoints(
            &mut md,
            &[CheckpointMessage::Marker {
                epoch: pre_tail.clone(),
                created_at_ms: now_ms(),
            }],
        );
        let bounded_schema = Arc::new(create_test_schema().as_ref().clone().with_metadata(md));
        let tail = RecordBatch::try_new(
            bounded_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["tail"])),
            ],
        )
        .unwrap();
        let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let state_backend = create_state_backend("test_advance_after_finalizer").await;
        let state_backend = Arc::new(FailableStateBackend::new(state_backend));
        let provider = HybridTableProvider::new(
            "test_advance_after_finalizer".to_string(),
            HybridSourceConfig {
                bounded_sources: vec![Arc::new(
                    datafusion::datasource::MemTable::try_new(bounded_schema, vec![vec![tail]])
                        .unwrap(),
                )],
                unbounded_source: Arc::new(ShutdownGatedMockProvider {
                    schema: create_test_schema(),
                    shutdown: shutdown_rx,
                }),
                offset_provider: None,
                job_mode: false,
            },
            create_test_schema(),
            state_backend.clone(),
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        let plan = provider
            .scan(&SESSION_MANAGER.session_state(), None, &[], None)
            .await
            .unwrap();
        let mut stream = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
        // The bounded tail, then the unbounded phase's first batch.
        for _ in 0..2 {
            stream.next().await.expect("a batch").unwrap();
        }
        assert_eq!(provider.state.read().await.current_phase, 1);

        let persisted_phase = || async {
            state_backend
                .get(StateKey(
                    "hybrid_source_test_advance_after_finalizer_v1".to_string(),
                ))
                .await
                .unwrap()
                .map(|s| s.current_phase)
        };
        assert_eq!(
            persisted_phase().await,
            Some(0),
            "the advance must not be durable while the tail is unacked"
        );

        send(
            CHECKPOINT_COORDINATOR_CHANNEL,
            CheckpointMessage::Finalizer(pre_tail),
        )
        .unwrap();
        tokio::time::sleep(Duration::from_millis(750)).await;
        assert_eq!(
            persisted_phase().await,
            Some(0),
            "a Finalizer for a Marker ahead of the tail does not cover the tail"
        );

        send(
            CHECKPOINT_COORDINATOR_CHANNEL,
            CheckpointMessage::Finalizer(CheckpointEpoch(7_000_002)),
        )
        .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while persisted_phase().await != Some(1) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "a post-tail Finalizer must persist the advance"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let puts = state_backend.puts();
        for epoch in 7_000_003..7_000_006 {
            let finalizer = CheckpointMessage::Finalizer(CheckpointEpoch(epoch));
            send(CHECKPOINT_COORDINATOR_CHANNEL, finalizer).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(750)).await;
        assert_eq!(state_backend.puts(), puts, "an advance is persisted once");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_hybrid_source_execute_continues_to_unbounded_without_job_mode() {
        let bounded_sources: Vec<Arc<dyn TableProvider>> =
            vec![Arc::new(FiniteMockTableProvider::new())];
        let unbounded_source: Arc<dyn TableProvider> = Arc::new(FiniteMockTableProvider::new());

        let config = HybridSourceConfig {
            bounded_sources,
            unbounded_source,
            offset_provider: None,
            job_mode: false,
        };

        let state_backend =
            create_state_backend("test_hybrid_source_execute_continues_without_job_mode").await;
        let hybrid_provider = HybridTableProvider::new(
            "test_execute_no_job_mode".to_string(),
            config,
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        let session_state = SESSION_MANAGER.session_state();
        let plan = hybrid_provider
            .scan(&session_state, None, &[], None)
            .await
            .expect("scan should succeed");

        let context = Arc::new(TaskContext::default());
        let stream = plan.execute(0, context).expect("execute should succeed");

        let batches: Vec<_> = stream.collect().await;
        for batch in &batches {
            assert!(batch.is_ok(), "stream batch should not be an error");
        }

        // With job_mode=false, it should have advanced through bounded AND unbounded
        let state = hybrid_provider.state.read().await;
        assert!(
            state.current_phase >= hybrid_provider.config.bounded_sources.len(),
            "Should have reached unbounded phase"
        );
    }

    /// An archive whose Kafka position moves forward each time the bounded
    /// scan starts, as a live archive does while a scan runs.
    #[derive(Debug)]
    struct ArchiveIngestingDuringScan {
        scans_started: Arc<std::sync::atomic::AtomicU32>,
    }

    #[async_trait]
    impl OffsetProvider for ArchiveIngestingDuringScan {
        async fn get_offsets(&self) -> DataFusionResult<HashMap<i32, u32>> {
            let position = self.scans_started.load(std::sync::atomic::Ordering::SeqCst);
            Ok(HashMap::from([(0, position)]))
        }
    }

    /// BDA-3880: the unbounded phase must start from the archive position
    /// read before the bounded scan started. Rows archived during the scan
    /// sit above the scan's upper bound; a position read at the handoff
    /// skips them.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_unbounded_offsets_are_snapshotted_before_final_bounded_scan() {
        let bounded = FiniteMockTableProvider::new();
        let offset_provider = ArchiveIngestingDuringScan {
            scans_started: bounded.executions.clone(),
        };

        let config = HybridSourceConfig {
            bounded_sources: vec![Arc::new(bounded)],
            unbounded_source: Arc::new(FiniteMockTableProvider::new()),
            offset_provider: Some(Arc::new(offset_provider)),
            job_mode: false,
        };

        let hybrid_provider = HybridTableProvider::new(
            "test_snapshot_before_scan".to_string(),
            config,
            create_test_schema(),
            create_state_backend("test_snapshot_before_scan").await,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        let session_state = SESSION_MANAGER.session_state();
        let plan = hybrid_provider
            .scan(&session_state, None, &[], None)
            .await
            .expect("scan should succeed");
        let batches: Vec<_> = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute should succeed")
            .collect()
            .await;
        for batch in &batches {
            assert!(batch.is_ok(), "stream batch should not be an error");
        }

        let state = hybrid_provider.state.read().await;
        assert_eq!(state.current_phase, 1, "should have reached unbounded");
        assert_eq!(
            state.unbounded_offsets,
            Some(HashMap::from([(0, 0)])),
            "unbounded phase must start from the pre-scan archive position"
        );
    }

    fn single_bounded_hybrid(
        offset_provider: Arc<dyn OffsetProvider>,
        state_backend: Arc<dyn StateOperatorBackend<HybridSourceState>>,
    ) -> HybridTableProvider {
        HybridTableProvider::new(
            "test_hybrid".to_string(),
            HybridSourceConfig {
                bounded_sources: vec![Arc::new(MockTableProvider::new("bounded1".to_string()))],
                unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string())),
                offset_provider: Some(offset_provider),
                job_mode: false,
            },
            create_test_schema(),
            state_backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap()
    }

    /// A restart mid-scan must keep the snapshot taken before the scan first
    /// started: the archive position read at restart is ahead of rows the
    /// scan has already passed.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_persisted_snapshot_is_kept_across_restart() {
        let state_backend = create_state_backend("test_persisted_snapshot_is_kept").await;

        let first_run = single_bounded_hybrid(
            Arc::new(MockOffsetProvider::new(HashMap::from([(0, 10)]))),
            state_backend.clone(),
        );
        first_run.load_state().await.unwrap();
        first_run.snapshot_unbounded_offsets().await.unwrap();

        let restarted = single_bounded_hybrid(
            Arc::new(MockOffsetProvider::new(HashMap::from([(0, 99)]))),
            state_backend,
        );
        restarted.load_state().await.unwrap();
        restarted.snapshot_unbounded_offsets().await.unwrap();

        assert_eq!(
            restarted.state.read().await.unbounded_offsets,
            Some(HashMap::from([(0, 10)]))
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_snapshot_propagates_offset_provider_failure() {
        let hybrid_provider = single_bounded_hybrid(
            Arc::new(FailingOffsetProvider),
            create_state_backend("test_snapshot_propagates_failure").await,
        );

        let err = hybrid_provider
            .snapshot_unbounded_offsets()
            .await
            .expect_err("a failed snapshot must not let the bounded scan start");
        assert!(
            err.to_string().contains("injected offset provider failure"),
            "got: {err}"
        );
        assert!(
            hybrid_provider
                .state
                .read()
                .await
                .unbounded_offsets
                .is_none()
        );
    }

    /// Without a snapshot the handoff has no safe Kafka position; it must
    /// fail instead of reading the provider's current position.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_handoff_without_snapshot_is_an_error() {
        let hybrid_provider = single_bounded_hybrid(
            Arc::new(MockOffsetProvider::new(HashMap::from([(0, 10)]))),
            create_state_backend("test_handoff_without_snapshot").await,
        );

        let err = hybrid_provider
            .advance_to_next_phase()
            .await
            .expect_err("handoff must require the snapshot");
        assert!(
            err.to_string()
                .contains("no unbounded offset snapshot at the handoff"),
            "got: {err}"
        );
    }

    use streamling_state::testing::{FailCondition, FailableStateBackend};

    // ========================================================================
    // FM6: save_state fails — in-memory phase advanced, durable state absent
    // ========================================================================

    #[tokio::test(flavor = "multi_thread")]
    async fn test_fm6_save_state_failure_leaves_inconsistent_state() {
        let state_config = StateBackendConfig {
            backend_type: streamling_config::StateBackendType::InMemory,
            postgres: None,
            sqlite: None,
        };
        let factory = streamling_state::StateBackendFactories::new(state_config)
            .expect("Failed to create state backend factory");
        let inner: Arc<dyn StateOperatorBackend<HybridSourceState>> =
            factory.create::<HybridSourceState>("fm6_test");
        let failable = Arc::new(
            FailableStateBackend::new(inner.clone())
                .with_put_condition(FailCondition::OnKeyPrefix("hybrid_source_".to_string())),
        );

        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: Some(Arc::new(MockOffsetProvider::new(HashMap::from([
                (0, 1000),
                (1, 2000),
            ])))),
            job_mode: false,
        };

        let hybrid_provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            failable as Arc<dyn StateOperatorBackend<HybridSourceState>>,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        // The snapshot's own save hits the same injected fault, so set it
        // in memory: the handoff needs it.
        hybrid_provider.state.write().await.unbounded_offsets =
            Some(HashMap::from([(0, 1000), (1, 2000)]));

        hybrid_provider.advance_to_next_phase().await.unwrap();
        let err = hybrid_provider
            .commit_phase(1)
            .await
            .expect_err("save_state should fail due to injected fault");
        assert!(
            err.to_string().contains("state backend error"),
            "expected the save_state failure, got: {err}"
        );

        // FM6: in-memory phase advanced despite save failure
        let state = hybrid_provider.state.read().await;
        assert_eq!(
            state.current_phase, 1,
            "in-memory phase should have advanced"
        );
        drop(state);

        // Durable state is absent
        let persisted = inner
            .get(StateKey("hybrid_source_test_hybrid_v1".to_string()))
            .await
            .unwrap();
        assert!(
            persisted.is_none(),
            "hybrid state should NOT be persisted after save failure"
        );

        // FM6 consequence: load_state on a new provider silently falls back to phase 0
        let hybrid_provider2 = HybridTableProvider::new(
            "test_hybrid".to_string(),
            HybridSourceConfig {
                bounded_sources: vec![Arc::new(MockTableProvider::new("bounded1".to_string()))
                    as Arc<dyn TableProvider>],
                unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                    as Arc<dyn TableProvider>,
                offset_provider: None,
                job_mode: false,
            },
            create_test_schema(),
            inner.clone(),
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        hybrid_provider2.load_state().await.unwrap();
        let state2 = hybrid_provider2.state.read().await;
        assert_eq!(
            state2.current_phase, 0,
            "new provider should fall back to phase 0 (FM6 silent fallback)"
        );
    }

    // ========================================================================
    // FM1: hybrid state cleared, source silently regresses to phase 0
    // ========================================================================

    #[tokio::test(flavor = "multi_thread")]
    async fn test_fm1_cleared_hybrid_state_causes_silent_phase_regression() {
        let state_backend = create_state_backend("fm1_test").await;

        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: None,
            job_mode: false,
        };

        let hybrid_provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            state_backend.clone(),
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        // Advance through bounded to unbounded
        hybrid_provider.advance_to_next_phase().await.unwrap();
        hybrid_provider.commit_phase(1).await.unwrap();
        let state = hybrid_provider.state.read().await;
        assert_eq!(state.current_phase, 1, "should be in unbounded phase");
        drop(state);

        // Verify state was persisted
        let persisted = state_backend
            .get(StateKey("hybrid_source_test_hybrid_v1".to_string()))
            .await
            .unwrap();
        assert!(persisted.is_some(), "hybrid state should be persisted");

        // Simulate FM1: clear hybrid phase state
        state_backend
            .remove(StateKey("hybrid_source_test_hybrid_v1".to_string()))
            .await
            .unwrap();

        // Create new provider (simulating restart) with same backend
        let config2 = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: None,
            job_mode: false,
        };

        let hybrid_provider2 = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config2,
            create_test_schema(),
            state_backend.clone(),
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        // load_state should succeed with silent fallback
        hybrid_provider2.load_state().await.unwrap();
        let state2 = hybrid_provider2.state.read().await;
        assert_eq!(
            state2.current_phase, 0,
            "FM1: should silently fall back to phase 0 despite having previously been in unbounded"
        );
        drop(state2);

        // The source can re-advance through bounded phases from scratch
        hybrid_provider2.advance_to_next_phase().await.unwrap();
        let state3 = hybrid_provider2.state.read().await;
        assert_eq!(state3.current_phase, 1, "should re-advance to unbounded");
    }

    // ========================================================================
    // Retry: transient failure on first attempt, retry succeeds
    // ========================================================================

    #[tokio::test(flavor = "multi_thread")]
    async fn test_save_state_retry_recovers_from_transient_failure() {
        let state_config = StateBackendConfig {
            backend_type: streamling_config::StateBackendType::InMemory,
            postgres: None,
            sqlite: None,
        };
        let factory = streamling_state::StateBackendFactories::new(state_config)
            .expect("Failed to create state backend factory");
        let inner: Arc<dyn StateOperatorBackend<HybridSourceState>> =
            factory.create::<HybridSourceState>("retry_test");

        // Fail on the 1st put call (first save_state attempt), succeed on retries
        let failable = Arc::new(FailableStateBackend::new(inner.clone()).with_put_condition(
            FailCondition::FailOnNthCall(std::sync::atomic::AtomicUsize::new(0), 1),
        ));

        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: None,
            job_mode: false,
        };

        let hybrid_provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            failable as Arc<dyn StateOperatorBackend<HybridSourceState>>,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        // The commit should succeed because retry recovers
        hybrid_provider.advance_to_next_phase().await.unwrap();
        let result = hybrid_provider.commit_phase(1).await;
        assert!(
            result.is_ok(),
            "should succeed after retry: {:?}",
            result.err()
        );

        // State should be persisted
        let persisted = inner
            .get(StateKey("hybrid_source_test_hybrid_v1".to_string()))
            .await
            .unwrap();
        assert!(
            persisted.is_some(),
            "hybrid state should be persisted after retry succeeds"
        );
        assert_eq!(persisted.unwrap().current_phase, 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_save_state_all_retries_exhausted() {
        let state_config = StateBackendConfig {
            backend_type: streamling_config::StateBackendType::InMemory,
            postgres: None,
            sqlite: None,
        };
        let factory = streamling_state::StateBackendFactories::new(state_config)
            .expect("Failed to create state backend factory");
        let inner: Arc<dyn StateOperatorBackend<HybridSourceState>> =
            factory.create::<HybridSourceState>("retry_exhaust_test");

        // Always fail — all 3 attempts will fail
        let failable = Arc::new(
            FailableStateBackend::new(inner.clone()).with_put_condition(FailCondition::Always),
        );

        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: None,
            job_mode: false,
        };

        let hybrid_provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            failable as Arc<dyn StateOperatorBackend<HybridSourceState>>,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        hybrid_provider.advance_to_next_phase().await.unwrap();
        let result = hybrid_provider.commit_phase(1).await;
        assert!(
            result.is_err(),
            "should fail after all retry attempts exhausted"
        );

        // State should NOT be persisted
        let persisted = inner
            .get(StateKey("hybrid_source_test_hybrid_v1".to_string()))
            .await
            .unwrap();
        assert!(
            persisted.is_none(),
            "hybrid state should not be persisted when all retries fail"
        );
    }

    // ========================================================================
    // Recovery from Kafka offsets: fallback paths
    // ========================================================================

    #[derive(Debug)]
    struct FailingOffsetProvider;

    #[async_trait]
    impl OffsetProvider for FailingOffsetProvider {
        async fn get_offsets(&self) -> DataFusionResult<HashMap<i32, u32>> {
            Err(datafusion::error::DataFusionError::Execution(
                "injected offset provider failure".to_string(),
            ))
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_recovery_falls_back_when_offset_provider_fails() {
        let state_config = StateBackendConfig {
            backend_type: streamling_config::StateBackendType::InMemory,
            postgres: None,
            sqlite: None,
        };
        let factory = streamling_state::StateBackendFactories::new(state_config)
            .expect("Failed to create state backend factory");
        let backend: Arc<dyn StateOperatorBackend<HybridSourceState>> =
            factory.create::<HybridSourceState>("recovery_fail_test");

        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: Some(Arc::new(FailingOffsetProvider)),
            job_mode: false,
        };

        let provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        provider.load_state().await.unwrap();
        let state = provider.state.read().await;
        assert_eq!(
            state.current_phase, 0,
            "should fall back to phase 0 when offset provider fails"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_recovery_falls_back_when_offset_provider_returns_empty() {
        let state_config = StateBackendConfig {
            backend_type: streamling_config::StateBackendType::InMemory,
            postgres: None,
            sqlite: None,
        };
        let factory = streamling_state::StateBackendFactories::new(state_config)
            .expect("Failed to create state backend factory");
        let backend: Arc<dyn StateOperatorBackend<HybridSourceState>> =
            factory.create::<HybridSourceState>("recovery_empty_test");

        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: Some(Arc::new(MockOffsetProvider::new(HashMap::new()))),
            job_mode: false,
        };

        let provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        provider.load_state().await.unwrap();
        let state = provider.state.read().await;
        assert_eq!(
            state.current_phase, 0,
            "should fall back to phase 0 when offset provider returns empty map"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn job_mode_advancing_past_bounded_skips_offset_provider() {
        // Regression: in job_mode, advancing to the unbounded transition must
        // NOT call offset_provider.get_offsets(). That ClickHouse max-offset
        // query + Kafka seed is for an unbounded phase job_mode never runs, and
        // blocking on it stalls advance_to_next_phase — which the hybrid execute
        // loop must return from before it can break and end the source stream
        // (the production job-mode termination hang).
        let state_config = StateBackendConfig {
            backend_type: streamling_config::StateBackendType::InMemory,
            postgres: None,
            sqlite: None,
        };
        let factory = streamling_state::StateBackendFactories::new(state_config)
            .expect("Failed to create state backend factory");
        let backend: Arc<dyn StateOperatorBackend<HybridSourceState>> =
            factory.create::<HybridSourceState>("job_mode_skip_offsets_test");

        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            // Returns Err if ever called. job_mode must skip it, so advance
            // succeeds; without the skip, advance would propagate the error.
            offset_provider: Some(Arc::new(FailingOffsetProvider)),
            job_mode: true,
        };

        let provider = HybridTableProvider::new(
            "test_job_mode_skip_offsets".to_string(),
            config,
            create_test_schema(),
            backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        provider.load_state().await.unwrap();
        provider
            .snapshot_unbounded_offsets()
            .await
            .expect("job_mode must not call the offset provider for a snapshot");
        // Advance past the single bounded phase (0 -> 1 == bounded_sources.len()),
        // the unbounded transition. In job_mode it must skip the offset provider.
        let result = provider.advance_to_next_phase().await;
        assert!(
            result.is_ok(),
            "job_mode advance should skip the offset provider, got: {:?}",
            result
        );
        let state = provider.state.read().await;
        assert_eq!(
            state.current_phase, 1,
            "phase bookkeeping still advances; only the offset work is skipped"
        );
        assert!(
            state.unbounded_offsets.is_none(),
            "offsets must not be fetched in job_mode"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_recovery_falls_back_when_no_offset_provider() {
        let state_config = StateBackendConfig {
            backend_type: streamling_config::StateBackendType::InMemory,
            postgres: None,
            sqlite: None,
        };
        let factory = streamling_state::StateBackendFactories::new(state_config)
            .expect("Failed to create state backend factory");
        let backend: Arc<dyn StateOperatorBackend<HybridSourceState>> =
            factory.create::<HybridSourceState>("recovery_no_provider_test");

        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: None,
            job_mode: false,
        };

        let provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        provider.load_state().await.unwrap();
        let state = provider.state.read().await;
        assert_eq!(
            state.current_phase, 0,
            "should fall back to phase 0 when no offset provider"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_recovery_falls_back_when_downcast_fails_with_offsets() {
        let state_config = StateBackendConfig {
            backend_type: streamling_config::StateBackendType::InMemory,
            postgres: None,
            sqlite: None,
        };
        let factory = streamling_state::StateBackendFactories::new(state_config)
            .expect("Failed to create state backend factory");
        let backend: Arc<dyn StateOperatorBackend<HybridSourceState>> =
            factory.create::<HybridSourceState>("recovery_downcast_test");

        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockTableProvider::new("bounded1".to_string())) as Arc<dyn TableProvider>
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: Some(Arc::new(MockOffsetProvider::new(HashMap::from([
                (0, 1000),
                (1, 2000),
                (2, 3000),
            ])))),
            job_mode: false,
        };

        let provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            backend,
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        // Offset provider returns partitions, but MockTableProvider can't downcast to
        // KafkaSourceTableProvider, so recovery falls back gracefully to phase 0
        provider.load_state().await.unwrap();
        let state = provider.state.read().await;
        assert_eq!(
            state.current_phase, 0,
            "should fall back to phase 0 when downcast to KafkaSourceTableProvider fails"
        );
        assert!(
            state.unbounded_offsets.is_none(),
            "unbounded_offsets should remain None when recovery doesn't trigger"
        );
    }

    // ========================================================================
    // Bounded-phase recovery (RestoreFromHighestBoundedState from spec)
    // ========================================================================

    #[tokio::test(flavor = "multi_thread")]
    async fn test_recovery_picks_up_single_bounded_phase_with_cursor() {
        let state_backend = create_state_backend("recover_single_bounded").await;

        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockStatefulBoundedProvider::new("b0".to_string(), true))
                    as Arc<dyn TableProvider>,
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: None,
            job_mode: false,
        };

        let provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            state_backend.clone(),
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        provider.load_state().await.unwrap();

        let state = provider.state.read().await;
        assert_eq!(
            state.current_phase, 0,
            "single-bounded recovery should land at phase 0"
        );
        assert_eq!(
            state.completed_phases,
            vec![false],
            "phase 0 itself is the recovery target and is NOT yet completed"
        );
        drop(state);

        // Recovery must persist hybrid state so the next restart hits the
        // happy path instead of probing again.
        let persisted = state_backend
            .get(StateKey("hybrid_source_test_hybrid_v1".to_string()))
            .await
            .unwrap();
        assert!(
            persisted.is_some(),
            "bounded recovery must persist hybrid state"
        );
        assert_eq!(persisted.unwrap().current_phase, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_recovery_picks_highest_indexed_bounded_with_state() {
        // Topology: bounded[0] has no state, bounded[1] has state,
        // bounded[2] has no state. Highest-indexed-with-state is index 1.
        let state_backend = create_state_backend("recover_highest_bounded").await;

        let config = HybridSourceConfig {
            bounded_sources: vec![
                Arc::new(MockStatefulBoundedProvider::new("b0".to_string(), false))
                    as Arc<dyn TableProvider>,
                Arc::new(MockStatefulBoundedProvider::new("b1".to_string(), true))
                    as Arc<dyn TableProvider>,
                Arc::new(MockStatefulBoundedProvider::new("b2".to_string(), false))
                    as Arc<dyn TableProvider>,
            ],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: None,
            job_mode: false,
        };

        let provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            state_backend.clone(),
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        provider.load_state().await.unwrap();

        let state = provider.state.read().await;
        assert_eq!(
            state.current_phase, 1,
            "recovery should land at the highest bounded index with state (1)"
        );
        assert_eq!(
            state.completed_phases,
            vec![true, false, false],
            "phases below the recovery target are marked completed; the target itself is not"
        );
        drop(state);

        let persisted = state_backend
            .get(StateKey("hybrid_source_test_hybrid_v1".to_string()))
            .await
            .unwrap()
            .expect("bounded recovery must persist hybrid state");
        assert_eq!(persisted.current_phase, 1);
        assert_eq!(persisted.completed_phases, vec![true, false, false]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_first_run_persists_default_state_after_warn() {
        // Hybrid state missing, no bounded phase reports persisted state,
        // no offset provider, no Kafka recovery. Should land at phase 0
        // and persist default state so the next restart hits the happy path.
        let state_backend = create_state_backend("first_run").await;

        let config = HybridSourceConfig {
            bounded_sources: vec![Arc::new(MockStatefulBoundedProvider::new(
                "b0".to_string(),
                false,
            )) as Arc<dyn TableProvider>],
            unbounded_source: Arc::new(MockTableProvider::new("unbounded".to_string()))
                as Arc<dyn TableProvider>,
            offset_provider: None,
            job_mode: false,
        };

        let provider = HybridTableProvider::new(
            "test_hybrid".to_string(),
            config,
            create_test_schema(),
            state_backend.clone(),
            SESSION_MANAGER.clone(),
        )
        .unwrap();

        provider.load_state().await.unwrap();

        let state = provider.state.read().await;
        assert_eq!(state.current_phase, 0);
        assert_eq!(state.completed_phases, vec![false]);
        assert!(state.unbounded_offsets.is_none());
        drop(state);

        let persisted = state_backend
            .get(StateKey("hybrid_source_test_hybrid_v1".to_string()))
            .await
            .unwrap()
            .expect("first-run recovery must persist default state");
        assert_eq!(persisted.current_phase, 0);
    }
}

#[derive(Debug)]
pub struct ClickHouseOffsetProvider {
    client: ClickHouseClient,
    topic_name: String,
    offset_table: String,
    topic_column: String,
    partition_column: String,
    offset_column: String,
}

impl ClickHouseOffsetProvider {
    pub fn new(client: ClickHouseClient, hybrid_offset_table: HybridOffsetTable) -> Self {
        Self {
            client,
            topic_name: hybrid_offset_table.topic_name.replace(".", "_"),
            offset_table: hybrid_offset_table
                .table_name
                .unwrap_or("kafka_offsets".to_string()),
            topic_column: hybrid_offset_table
                .topic_column
                .unwrap_or("topic".to_string()),
            partition_column: hybrid_offset_table
                .partition_column
                .unwrap_or("partition".to_string()),
            offset_column: hybrid_offset_table
                .offset_column
                .unwrap_or("offset".to_string()),
        }
    }
}

#[async_trait]
impl OffsetProvider for ClickHouseOffsetProvider {
    async fn get_offsets(&self) -> DataFusionResult<HashMap<i32, u32>> {
        let query = format!(
            "SELECT {}, max({}) FROM {} WHERE {} = '{}' GROUP BY 1 FORMAT Arrow",
            self.partition_column,
            self.offset_column,
            self.offset_table,
            self.topic_column,
            self.topic_name
        );

        match self.client.send_query(reqwest::Method::GET, &query).await {
            Ok(response) => {
                let response_bytes = response
                    .bytes()
                    .await
                    .streamling_context("failed to read ClickHouse offset response")?;

                let cursor = std::io::Cursor::new(response_bytes.to_vec());
                let reader = datafusion::arrow::ipc::reader::FileReader::try_new(cursor, None)
                    .streamling_context(
                        "failed to read Arrow IPC from ClickHouse offset response",
                    )?;

                let mut offsets = HashMap::new();

                for batch_result in reader {
                    let batch = batch_result.streamling_context(
                        "failed to read batch from ClickHouse offset response",
                    )?;
                    let partition_array = batch.column(0);
                    let offset_array = batch.column(1);

                    for i in 0..batch.num_rows() {
                        if let (Some(partition), Some(offset)) = (
                            partition_array
                                .as_any()
                                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                                .map(|a| a.value(i)),
                            offset_array
                                .as_any()
                                .downcast_ref::<datafusion::arrow::array::UInt32Array>()
                                .map(|a| a.value(i)),
                        ) {
                            offsets.insert(partition, offset);
                        }
                    }
                }

                info!("Fetched {} Kafka offsets from ClickHouse", offsets.len());
                Ok(offsets)
            }
            Err(e) => {
                warn!("Failed to fetch offsets from ClickHouse: {}", e);
                Err(streamling_err!("failed to fetch offsets from ClickHouse: {}", e).into())
            }
        }
    }
}
