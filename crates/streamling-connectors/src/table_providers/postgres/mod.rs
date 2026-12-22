mod batch_processor;
mod columns;
mod execution;
mod projection;
pub mod query_builder;
mod schema_extraction;
mod type_mapping;
mod value_binding;

// Re-export main types
use query_builder::CastMap;
pub use query_builder::PostgresQueryBuilder;

// Main implementations
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use batch_processor::{BatchProcessorContext, process_batch};
use columns::ColumnInfo;
use datafusion::catalog::Session;
use datafusion::common::{Result, not_impl_err};
use datafusion::datasource::sink::DataSink;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use futures::StreamExt;
use projection::build_projection_for_postgres;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use streamling_config::PostgresSinkConfig;
use streamling_core::data::COLUMN_NAME_OP;
use streamling_core::error::ResultExt;
use streamling_core::node_context::get_node_context;
use streamling_core::operators::parallel_sink::ParallelSinkExec;
use streamling_core::operators::wrapping::WrappingDataSink;
use streamling_core::retry::retry_forever_with_backoff_until_cancelled_returning;
use streamling_core::streamling_err;
use streamling_core::telemetry::provider::get_reference_name_from_metric_key;
use streamling_core::telemetry::recorder::get_metrics_recorder;
use streamling_core::topology::Telemetry;
use streamling_core::utils::parse_primary_key_columns;
use streamling_core::utils::pg::{
    PgTypeOptions, PostgresConnection, create_schema_and_table_if_needed, table_column_types,
};
use tracing::{debug, info};

/// TableProvider for PostgreSQL sink
#[derive(Debug)]
pub struct PostgresSinkTableProvider {
    metric_metadata_id: String,
    schema: SchemaRef,
    config: PostgresSinkConfig,
    table: String,
    schema_name: String,
    num_records_before_stop: Option<u64>,
    reference_name: String,
    primary_key: Option<String>,
    on_conflict: String,
    update_where: Option<BTreeMap<String, String>>,
    append_only_mode: bool,
    checkpoint_truncation: bool,
    deduplicate: bool,
    /// Deduplication keeps the highest value of this column per key.
    dedup_version_column: Option<String>,
    type_options: PgTypeOptions,
    parallelism: usize,
    telemetry: Option<Telemetry>,
}

/// The destination table's key columns: in append-only mode
/// `(primary_key…, _gs_op)`.
fn key_columns(primary_key: Option<&str>, append_only_mode: bool) -> Vec<String> {
    let mut columns: Vec<String> = primary_key
        .map(|pk| {
            parse_primary_key_columns(pk)
                .iter()
                .map(|s| s.to_string())
                .collect()
        })
        .unwrap_or_default();
    if append_only_mode {
        columns.push(COLUMN_NAME_OP.to_string());
    }
    columns
}

/// Whether an ack means every row of `schema` the sink received was applied.
/// Outside append-only mode a delete needs a key (without one it is dropped);
/// every insert or update must be applied by the upsert.
fn acks_mean_accepted(
    schema: &SchemaRef,
    primary_key: Option<&str>,
    on_conflict: &str,
    update_where: Option<&BTreeMap<String, String>>,
    append_only_mode: bool,
    checkpoint_truncation: bool,
) -> bool {
    let keys = key_columns(primary_key, append_only_mode);
    (append_only_mode || !keys.is_empty())
        && PostgresQueryBuilder::upsert_applies_every_row(
            &PostgresQueryBuilder::upsert_columns(
                &ColumnInfo::from_schema(schema, append_only_mode).names,
                checkpoint_truncation,
            ),
            &keys,
            on_conflict,
            update_where,
        )
}

/// The key each batch is collapsed on before it reaches the sink, or `None`
/// when deduplication is off.
///
/// This must match the destination's own key. In append-only mode the landing
/// table's primary key — and this sink's `ON CONFLICT` target — is
/// `(primary_key…, _gs_op)`, so an insert and a delete of the same row are two
/// distinct rows there. Collapsing on the narrower `primary_key` alone would
/// drop one of them, and the aggregation trigger accumulates deltas
/// (`total = total + EXCLUDED`), so a dropped row corrupts the aggregate.
fn dedup_key(
    primary_key: Option<&str>,
    append_only_mode: bool,
    deduplicate: bool,
) -> Option<String> {
    let primary_key = primary_key.filter(|_| deduplicate)?;
    Some(if append_only_mode {
        format!("{primary_key},{COLUMN_NAME_OP}")
    } else {
        primary_key.to_string()
    })
}

impl PostgresSinkTableProvider {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        metric_metadata_id: String,
        schema: SchemaRef,
        config: PostgresSinkConfig,
        table: String,
        schema_name: String,
        num_records_before_stop: Option<u64>,
        primary_key: Option<String>,
        on_conflict: String,
        update_where: Option<BTreeMap<String, String>>,
        append_only_mode: bool,
        checkpoint_truncation: bool,
        deduplicate: Option<bool>,
        type_options: PgTypeOptions,
        reference_name: String,
        parallelism: Option<usize>,
        telemetry: Option<Telemetry>,
    ) -> Self {
        // `parallelism` counts concurrent partition write streams (produced by
        // the sink-edge hash exchange), not slices of one batch, so each stream
        // writes the batch it receives whole. Batch size is decided upstream by
        // the per-partition rebatcher.
        let parallelism = parallelism.unwrap_or(1).max(1);

        Self {
            metric_metadata_id,
            schema,
            config,
            table,
            schema_name,
            num_records_before_stop,
            reference_name,
            primary_key,
            on_conflict,
            update_where,
            append_only_mode,
            checkpoint_truncation,
            deduplicate: deduplicate.unwrap_or(true),
            dedup_version_column: None,
            type_options,
            parallelism,
            telemetry,
        }
    }

    pub fn with_dedup_version_column(mut self, column: Option<String>) -> Self {
        self.dedup_version_column = column;
        self
    }
}

#[async_trait]
impl TableProvider for PostgresSinkTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!("Reading is not implemented for PostgresSinkTableProvider")
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        _insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_schema = input.schema();
        let adjusted_input =
            build_projection_for_postgres(state, input.clone(), &input_schema, self.type_options)?;

        let tracks_delivery = acks_mean_accepted(
            &adjusted_input.schema(),
            self.primary_key.as_deref(),
            &self.on_conflict,
            self.update_where.as_ref(),
            self.append_only_mode,
            self.checkpoint_truncation,
        );
        let postgres_sink = Arc::new(
            PostgresSinkExec::new(
                self.config.clone(),
                adjusted_input.schema(), // Transformed schema
                input_schema.clone(),    // Original schema for type detection
                self.schema_name.clone(),
                self.table.clone(),
                self.num_records_before_stop,
                self.primary_key.clone(),
                self.metric_metadata_id.clone(),
                self.on_conflict.clone(),
                self.update_where.clone(),
                self.append_only_mode,
                self.checkpoint_truncation,
                self.type_options,
                self.reference_name.clone(),
                self.parallelism,
            )
            .with_version_column(self.dedup_version_column.clone()),
        );

        let wrapper_sink = Arc::new(
            WrappingDataSink::new(
                postgres_sink,
                self.metric_metadata_id.clone(),
                dedup_key(
                    self.primary_key.as_deref(),
                    self.append_only_mode,
                    self.deduplicate,
                ),
                self.telemetry.as_ref(),
            )
            .with_delivery_tracking(tracks_delivery)
            .with_version_column(self.dedup_version_column.clone()),
        );

        Ok(Arc::new(ParallelSinkExec::new(
            adjusted_input,
            wrapper_sink,
            get_reference_name_from_metric_key(&self.metric_metadata_id),
        )))
    }
}

/// DataSink implementation for PostgreSQL
#[derive(Debug)]
pub struct PostgresSinkExec {
    config: PostgresSinkConfig,
    schema: SchemaRef, // Transformed schema (with Utf8 for U256/I256/nested types)
    original_schema: SchemaRef, // Original schema (for determining SQL casts)
    schema_name: String,
    table: String,
    num_records_before_stop: Option<u64>,
    reference_name: String,
    primary_key: Option<String>,
    metric_metadata_id: String,
    on_conflict: String,
    update_where: Option<BTreeMap<String, String>>,
    version_column: Option<String>,
    append_only_mode: bool,
    checkpoint_truncation: bool,
    type_options: PgTypeOptions,
    parallelism: usize,
    /// Global `num_records_before_stop` progress, shared across
    /// `ParallelSinkExec`'s concurrent per-partition `write_all` calls. Built
    /// per call it would be per-stream, so a sink with `parallelism: N` would
    /// need N times the rows before signalling completion — and a pipeline with
    /// a record limit would never stop.
    records_processed: Arc<Mutex<u64>>,
    /// Pool + DDL + the casts to the destination table's column types, shared
    /// across `ParallelSinkExec`'s concurrent per-partition `write_all` calls.
    connection: tokio::sync::OnceCell<(PostgresConnection, CastMap)>,
}

impl PostgresSinkExec {
    pub fn new(
        config: PostgresSinkConfig,
        schema: SchemaRef,          // Transformed schema
        original_schema: SchemaRef, // Original schema for type detection
        schema_name: String,
        table: String,
        num_records_before_stop: Option<u64>,
        primary_key: Option<String>,
        metric_metadata_id: String,
        on_conflict: String,
        update_where: Option<BTreeMap<String, String>>,
        append_only_mode: bool,
        checkpoint_truncation: bool,
        type_options: PgTypeOptions,
        reference_name: String,
        parallelism: usize,
    ) -> Self {
        Self {
            config,
            schema,
            original_schema,
            schema_name,
            table,
            num_records_before_stop,
            reference_name,
            primary_key,
            metric_metadata_id,
            on_conflict,
            update_where,
            version_column: None,
            append_only_mode,
            checkpoint_truncation,
            type_options,
            parallelism,
            records_processed: Arc::new(Mutex::new(0u64)),
            connection: tokio::sync::OnceCell::new(),
        }
    }

    /// The sink's `conditional_upsert_column`, which guards deletes.
    pub fn with_version_column(mut self, version_column: Option<String>) -> Self {
        self.version_column = version_column;
        self
    }
}

#[async_trait]
impl DataSink for PostgresSinkExec {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn metrics(&self) -> Option<MetricsSet> {
        None
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        _context: &Arc<TaskContext>,
    ) -> Result<u64> {
        let node_label = get_node_context(&self.reference_name)
            .map(|ctx| ctx.format())
            .unwrap_or_else(|| format!("postgres sink '{}'", self.reference_name));

        debug!(
            "[{}] starting write_all for table '{}.{}' (parallelism={})",
            node_label, self.schema_name, self.table, self.parallelism
        );

        // One shared pool and one DDL pass regardless of how many partition
        // streams `ParallelSinkExec` writes concurrently: Postgres `IF NOT EXISTS`
        // DDL is racy across sessions (the loser fails with a duplicate-key
        // error), and a pool per stream would multiply connections by the
        // partition count.
        // Get column names and indices (conditionally filter out _gs_op based on append_only_mode)
        let column_info = ColumnInfo::from_schema(&self.schema, self.append_only_mode);

        let (connection, cast_map) = self
            .connection
            .get_or_try_init(|| async {
                // Create connection pool with enough connections for parallel tasks
                let connection =
                    PostgresConnection::new_with_parallelism(&self.config, self.parallelism)
                        .await
                        .streamling_with_context(|| {
                            format!("{}: failed to create connection", node_label)
                        })?;

                // Create schema and table if needed (use original schema for correct column types)
                create_schema_and_table_if_needed(
                    connection.pool(),
                    &self.schema_name,
                    &self.table,
                    &self.original_schema,
                    self.primary_key.as_ref(),
                    self.append_only_mode,
                    self.checkpoint_truncation,
                    self.type_options,
                )
                .await
                .streamling_with_context(|| {
                    format!(
                        "{}: failed to create schema/table '{}.{}'",
                        node_label, self.schema_name, self.table
                    )
                })?;

                // A table that lacks a written column is retried like the
                // failed INSERT it would give: the sink starts to write as
                // soon as the column is added, with no restart.
                let columns = PostgresQueryBuilder::upsert_columns(
                    &column_info.names,
                    self.checkpoint_truncation,
                );
                let table = format!(r#""{}"."{}""#, self.schema_name, self.table);
                let operation_name =
                    format!("PostgreSQL column types of {} ({})", table, node_label);
                let mut shutdown = streamling_core::shutdown::subscribe();
                let cast_map = retry_forever_with_backoff_until_cancelled_returning(
                    || async {
                        let table_types = table_column_types(
                            connection.pool(),
                            &self.schema_name,
                            &self.table,
                            &columns,
                        )
                        .await?;
                        PostgresQueryBuilder::build_table_cast_map(
                            &self.original_schema,
                            &columns,
                            self.type_options,
                            &table_types,
                            &self.reference_name,
                            &table,
                        )
                    },
                    &operation_name,
                    &mut shutdown,
                )
                .await
                .ok_or_else(|| {
                    streamling_err!(
                        "{} aborted: shutdown requested before the table was read",
                        operation_name
                    )
                })?;

                Ok::<_, datafusion::common::DataFusionError>((connection, cast_map))
            })
            .await?;

        let primary_key_columns = key_columns(self.primary_key.as_deref(), self.append_only_mode);

        // Get primary key indices in the schema (before filtering)
        let primary_key_indices: Vec<usize> = primary_key_columns
            .iter()
            .filter_map(|pk_col| self.schema.index_of(pk_col).ok())
            .collect();

        // Create batch processor context
        let processor_context = BatchProcessorContext {
            pool: connection.pool().clone(),
            schema_name: self.schema_name.clone(),
            table: self.table.clone(),
            primary_key_columns: primary_key_columns.clone(),
            primary_key_indices,
            column_names: column_info.names.clone(),
            column_indices: column_info.indices.clone(),
            node_label: node_label.clone(),
            records_processed: Arc::clone(&self.records_processed),
            num_records_before_stop: self.num_records_before_stop,
            metrics_recorder: get_metrics_recorder().clone(),
            metric_metadata_id: self.metric_metadata_id.clone(),
            cast_map: cast_map.clone(),
            on_conflict: self.on_conflict.clone(),
            update_where: self.update_where.clone(),
            version_column: self.version_column.as_ref().and_then(|name| {
                self.schema
                    .index_of(name)
                    .ok()
                    .map(|index| (name.clone(), index))
            }),
            append_only_mode: self.append_only_mode,
            checkpoint_truncation: self.checkpoint_truncation,
            compact_decimals: self.type_options.compact_decimals,
            current_checkpoint_epoch: Arc::new(Mutex::new(0)),
            client_statement_timeout: self.config.client_statement_timeout(),
        };

        // Process each batch directly — accumulation is handled by RebatchExec
        let mut data = data;
        let mut row_count: usize = 0;
        while let Some(batch_result) = data.next().await {
            let batch = batch_result?;
            let num_rows = batch.num_rows();
            let should_continue = process_batch(&processor_context, batch).await?;
            row_count += num_rows;
            if !should_continue {
                break;
            }
        }

        info!(
            "[{}] write_all completed with {} rows (table '{}.{}')",
            node_label, row_count, self.schema_name, self.table
        );

        Ok(row_count as u64)
    }
}

impl DisplayAs for PostgresSinkExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "PostgresSink")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedup_key_matches_the_destination_key() {
        // Plain sink: the table's PK is the configured key, so is the dedup key.
        assert_eq!(dedup_key(Some("id"), false, true), Some("id".to_string()));
        assert_eq!(
            dedup_key(Some("account,day"), false, true),
            Some("account,day".to_string())
        );

        // Append-only (aggregation landing table): the table's PK is
        // (primary_key…, _gs_op), so an insert and a delete of the same row
        // must both survive into the trigger's delta.
        assert_eq!(
            dedup_key(Some("id"), true, true),
            Some("id,_gs_op".to_string())
        );
        assert_eq!(
            dedup_key(Some("account,day"), true, true),
            Some("account,day,_gs_op".to_string())
        );
    }

    /// Whether the sink `insert_into` builds for this configuration records
    /// delivery latency at its acks.
    async fn tracks_delivery(
        columns: &[&str],
        primary_key: Option<&str>,
        on_conflict: &str,
        update_where: Option<BTreeMap<String, String>>,
        append_only_mode: bool,
        checkpoint_truncation: bool,
    ) -> bool {
        use arrow_schema::{DataType, Field, Schema};
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::prelude::SessionContext;

        let schema: SchemaRef = Arc::new(Schema::new(
            columns
                .iter()
                .map(|c| Field::new(*c, DataType::Utf8, true))
                .collect::<Vec<_>>(),
        ));
        let config: PostgresSinkConfig = serde_json::from_value(serde_json::json!({
            "host": "localhost", "port": "5432", "user": "u", "pass": "p", "db": "d",
            "sslmode": "disable", "batch_flush_interval": "100", "batch_size": 100
        }))
        .unwrap();
        let provider = PostgresSinkTableProvider::new(
            "app::pg_sink".to_string(),
            schema.clone(),
            config,
            "t".to_string(),
            "public".to_string(),
            None,
            primary_key.map(str::to_string),
            on_conflict.to_string(),
            update_where,
            append_only_mode,
            checkpoint_truncation,
            None,
            PgTypeOptions::default(),
            "pg_sink".to_string(),
            None,
            None,
        );
        let ctx = SessionContext::new();
        let plan = provider
            .insert_into(
                &ctx.state(),
                Arc::new(EmptyExec::new(schema)),
                InsertOp::Append,
            )
            .await
            .unwrap();
        plan.downcast_ref::<ParallelSinkExec>()
            .unwrap()
            .sink_for(0)
            .downcast_ref::<WrappingDataSink>()
            .unwrap()
            .tracks_delivery()
    }

    /// Delivery is recorded only when every received row is applied by the
    /// write its ack covers.
    #[tokio::test]
    async fn delivery_is_tracked_only_when_no_write_mode_can_skip_a_row() {
        let cols = ["id", "value", "_gs_op"];
        let gated = BTreeMap::from([("value".to_string(), ">".to_string())]);

        let key_only = ["id", "_gs_op"];

        // Upsert that applies every row.
        assert!(tracks_delivery(&cols, Some("id"), "update", None, false, false).await);
        // The aggregation landing table, also when its source has only keys:
        // the checkpoint epoch column is updated on conflict.
        assert!(tracks_delivery(&cols, Some("id"), "update", None, true, true).await);
        assert!(tracks_delivery(&key_only, Some("id"), "update", None, true, true).await);

        // ON CONFLICT DO NOTHING drops a conflicting row.
        assert!(!tracks_delivery(&cols, Some("id"), "nothing", None, false, false).await);
        // `update` over key-only columns degrades to DO NOTHING.
        assert!(!tracks_delivery(&key_only, Some("id"), "update", None, false, false).await);
        // `update_where` can leave a conflicting row unchanged.
        assert!(!tracks_delivery(&cols, Some("id"), "update", Some(gated), false, false).await);
        // Without a key, deletes are dropped.
        assert!(!tracks_delivery(&cols, None, "update", None, false, false).await);

        // `conditional_upsert_column` skips an older version of a stored row.
        let versioned: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new("vid", arrow_schema::DataType::Int64, false),
        ]));
        let (version_gate, _) = query_builder::apply_conditional_upsert_column(
            None,
            Some("vid"),
            &versioned,
            "pg_sink",
        )
        .unwrap();
        assert!(
            !tracks_delivery(
                &["id", "vid", "_gs_op"],
                Some("id"),
                "update",
                version_gate,
                false,
                false
            )
            .await
        );
    }

    #[test]
    fn dedup_key_is_none_when_disabled_or_keyless() {
        assert_eq!(dedup_key(Some("id"), false, false), None);
        assert_eq!(dedup_key(Some("id"), true, false), None);
        assert_eq!(dedup_key(None, false, true), None);
        assert_eq!(dedup_key(None, true, true), None);
    }
}
