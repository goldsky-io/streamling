use crate::checkpoints::checkpoint_management::{
    CheckpointControl, CheckpointEpoch, CheckpointMessage, extract_checkpoint_messages,
    last_marker_epoch, now_ms,
};
use crate::checkpoints::sources::SourceScan;
use crate::operators::external_handlers::HandlerRowsExec;
use crate::operators::filter::StreamingFilterExec;
use crate::operators::inspect::LiveDataInspect;
use crate::operators::projection::StreamingProjectionExec;
use crate::operators::scan_sharing::{
    BroadcastingExec, SharedSourceRegistry, plans_subquery, unshare_subqueries,
};
use crate::session::{get_streamling_config, get_streamling_config_from_session};
use crate::side_output::{
    SideOutputPlacement, SourceSideOutput, SupportsSideOutputs, with_metadata,
};
use crate::telemetry::EventTimeReader;
use crate::telemetry::delivery::{self, DeliveryStamp, SinkDeliveries};
use crate::telemetry::node_time::{BankedCount, NodeTime, OwnWork};
use crate::telemetry::provider::get_reference_name_from_metric_key;
use crate::telemetry::recorder::{MetricsRecorder, get_metrics_recorder};
use crate::telemetry::side_output_time::SideOutputTime;
use crate::telemetry::startup;
use crate::telemetry::task_wait::TaskWaitMeter;
use crate::telemetry::types::RowCountMeasurementType;
use crate::telemetry::wake_timed::WakeTimed;
use crate::topology::Telemetry;
use crate::types::decimal_arb::DecimalArbType;
use crate::utils::dedup::{deduplicate_record_batch, deduplicate_record_batch_by_version};
use arrow_schema::{Field as ArrowField, FieldRef, Schema as ArrowSchema, SchemaRef};
use async_trait::async_trait;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::{DFSchema, DFSchemaRef, DataFusionError, Result};
use datafusion::common::{internal_err, not_impl_err};
use datafusion::datasource::sink::DataSink;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{
    Expr, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore,
};
use datafusion::physical_expr::{Distribution, OrderingRequirements};
use datafusion::physical_plan::execution_plan::{CardinalityEffect, InvariantLevel};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, Statistics, execute_input_stream,
};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use delegate::delegate;
use futures::StreamExt;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fmt::Debug;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tracing::{debug, trace, warn};

/// Per-source event-time instrumentation state, propagated through every
/// `WrappingExec` reconstruction (`with_new_children`,
/// `wrap_with_side_outputs`) so optimizer rewrites cannot
/// silently drop the freshness signal.
///
/// Cloning is shallow: the watermark `Arc<Mutex<_>>` is shared across all
/// clones — per-source state lives once, regardless of how many
/// physical-plan reconstructions DataFusion performs.
#[derive(Clone, Debug)]
pub struct EventTimeInstrumentation {
    reader: EventTimeReader,
    /// Running max event_time observed from this source, in unix
    /// milliseconds. `None` until the first non-null value arrives, which
    /// is the trigger for the first watermark gauge emission.
    watermark_state: Arc<Mutex<Option<u64>>>,
    /// Log-once gate for read errors (missing column, wrong type, missing
    /// unit). Shared across all clones so DataFusion optimizer rewrites of
    /// a single source don't each emit their own warning. A follow-up to
    /// move this to startup validation would let this path go cold entirely.
    read_error_logged: Arc<AtomicBool>,
    /// Log-once gate for the rare case where the `event_time_lag` histogram
    /// isn't registered for this metadata_id. Independent from
    /// `read_error_logged` so both distinct misconfigs remain observable.
    histogram_unresolved_logged: Arc<AtomicBool>,
}

impl EventTimeInstrumentation {
    pub fn new(reader: EventTimeReader) -> Self {
        Self {
            reader,
            watermark_state: Arc::new(Mutex::new(None)),
            read_error_logged: Arc::new(AtomicBool::new(false)),
            histogram_unresolved_logged: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Build instrumentation from the per-node `Telemetry` config, returning
    /// `None` when the node has no telemetry (or its `event_time`) configured.
    pub fn from_telemetry(telemetry: Option<&Telemetry>) -> Option<Self> {
        let event_time = telemetry?.event_time()?;
        Some(Self::new(EventTimeReader::from_config(event_time)))
    }
}

/// Per-batch emission of the event-time watermark gauge and lag histogram.
///
/// Caller guarantees `batch.num_rows() > 0` so we never burn lookups on
/// empty batches. On reader error (missing column, wrong type, missing
/// unit), emits a single `warn!` per source instance and skips the batch
/// — subsequent batches hitting the same misconfiguration stay silent so
/// warning-log-count health checks aren't swamped by per-batch noise.
/// Startup-time validation remains a future improvement that would let
/// this runtime warn path go cold entirely.
fn emit_event_time_metrics(
    instrumentation: &EventTimeInstrumentation,
    batch: &RecordBatch,
    metric_metadata_id: &str,
    metrics_recorder: &MetricsRecorder,
) {
    // Histogram: per-row lag emission via a pre-bound handle. Resolving once
    // per batch keeps the per-row cost down to OTEL's internal aggregation
    // rather than a streamling-core mutex acquisition per row.
    //
    // `resolve_histogram` returns None when the histogram isn't registered
    // (Unit 2 should have prevented this) or when the metadata_id is unknown
    // to the registry. In that case we skip lag emission but still update the
    // watermark — they use independent code paths and there's no reason to
    // lose the gauge when the histogram is unavailable.
    let bound = metrics_recorder.resolve_histogram("event_time_lag", metric_metadata_id);
    if bound.is_none()
        && !instrumentation
            .histogram_unresolved_logged
            .swap(true, Ordering::Relaxed)
    {
        warn!(
            "event_time_lag histogram could not be resolved for source '{}' \
             (metadata_id may be unregistered); skipping lag emission \
             (logging once per source).",
            metric_metadata_id
        );
    }

    // Single-pass iteration: compute watermark + emit histogram observations
    // inline via the reader callback. Avoids the per-batch
    // `Vec<Option<u64>>` allocation that a source+transform+sink topology
    // would pay three times per batch.
    let now = now_ms();
    let mut batch_max: Option<u64> = None;
    let read_result = instrumentation.reader.for_each_value(batch, |value| {
        if let Some(v) = value {
            if let Some(bound) = bound.as_ref() {
                // saturating_sub handles clock skew where event_time is slightly
                // ahead of wall clock (e.g. broker time vs. consumer time): the
                // histogram observes 0ms lag rather than underflowing.
                bound.record(now.saturating_sub(v));
            }
            batch_max = Some(batch_max.map_or(v, |m| m.max(v)));
        }
    });
    if let Err(e) = read_result {
        // The reader fails fast on column/type errors before any row is
        // yielded, so `batch_max` is guaranteed None here — nothing to
        // unwind. Warn-once and skip.
        if !instrumentation
            .read_error_logged
            .swap(true, Ordering::Relaxed)
        {
            warn!(
                "event-time instrumentation skipped for source '{}': {} \
                 (logging once per source; subsequent batches with the same error are silent)",
                metric_metadata_id, e
            );
        }
        return;
    }

    // Watermark gauge: re-emitted on every batch that contributed at least
    // one non-null value, even when the running max didn't advance. The
    // alternative — emit only on advancement — leaves Prometheus series
    // stale during late-arriving-data periods, triggering false-positive
    // "stuck source" alerts on the canonical PromQL expression.
    if let Some(max) = batch_max {
        let mut state = instrumentation
            .watermark_state
            .lock()
            .expect("event-time watermark mutex poisoned");
        let new_watermark = state.map_or(max, |existing| existing.max(max));
        *state = Some(new_watermark);
        drop(state);
        metrics_recorder.record_gauge_w_tags(
            "event_time_watermark",
            new_watermark,
            Vec::new(),
            metric_metadata_id,
        );
    }
}

/// WrappingSourceTableProvider wraps any source TableProvider and automatically adds additional
/// capabilities like telemetry and dynamic tables to its ExecutionPlan without requiring changes
/// to the underlying implementation
#[derive(Debug, Clone)]
pub struct WrappingSourceTableProvider {
    inner: Arc<dyn TableProvider>,
    reference_name: String,
    side_outputs: Arc<RwLock<Vec<Arc<dyn SourceSideOutput>>>>,
    scan_sharing_registry: Option<SharedSourceRegistry>,
    /// Per-source event-time freshness instrumentation, shared across every
    /// `WrappingExec` constructed for this source so the running watermark
    /// state is not duplicated.
    event_time_instrumentation: Option<EventTimeInstrumentation>,
    /// The node the rows entering this source count as input for: the source itself, a
    /// hybrid source for its phases, or `None` for a hybrid source, whose phases count them.
    input_rows_id: Option<String>,
    /// Counts this source among those that read. `None` for a hybrid phase.
    checkpoint_control: Option<CheckpointControl>,
}

impl WrappingSourceTableProvider {
    pub fn new(
        inner: Arc<dyn TableProvider>,
        reference_name: String,
        scan_sharing_registry: Option<SharedSourceRegistry>,
        telemetry: Option<&Telemetry>,
    ) -> Self {
        Self {
            inner,
            side_outputs: Arc::new(RwLock::new(Vec::new())),
            scan_sharing_registry,
            event_time_instrumentation: EventTimeInstrumentation::from_telemetry(telemetry),
            input_rows_id: Some(reference_name.clone()),
            reference_name,
            checkpoint_control: None,
        }
    }

    /// Let the coordinator know when this source ends, see [`SourceScan`].
    pub fn with_checkpoint_control(mut self, control: CheckpointControl) -> Self {
        self.checkpoint_control = Some(control);
        self
    }

    /// Count the rows entering this source as input of `id` instead of this source: a
    /// hybrid phase counts for its hybrid source. `None`: the source counts no input rows.
    pub fn with_input_rows_id(mut self, id: Option<String>) -> Self {
        self.input_rows_id = id;
        self
    }

    pub fn get_inner(&self) -> Arc<dyn TableProvider> {
        self.inner.clone()
    }

    pub fn get_side_outputs(&self) -> Vec<Arc<dyn SourceSideOutput>> {
        self.side_outputs
            .read()
            .map(|g| g.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// When the inner plan is a `StreamingFilterExec`, place a `SourceInput` wrapper around the
    /// unfiltered source, then re-apply the filter on top. Side outputs placed before the
    /// filter (like `BlockReporter`) run right above that wrapper, so they observe
    /// **all** rows before filtering, giving accurate lag calculations even when a
    /// source-level filter is configured. Same rationale applies to event-time
    /// instrumentation: the wrapper sits below the source filter so freshness
    /// metrics see the pre-filter row stream. Side outputs placed after the filter run
    /// right above it, below any projection, so they see the rows every consumer sees.
    /// The `SourceOutput` wrapper is on top of them all.
    ///
    /// `suppress_backpressure` marks the `WrappingExec` as a
    /// [`BackpressureRole::FanOutProducer`] — set it for a scan-shared source,
    /// which is stashed in `SharedSourceHandle` before the optimizer runs (so
    /// the attribution rule can't reach it) and whose per-edge backpressure is
    /// emitted by the `BroadcastStream` instead.
    fn wrap_with_side_outputs(
        inner_exec: Arc<dyn ExecutionPlan>,
        reference_name: &str,
        side_outputs: Vec<Arc<dyn SourceSideOutput>>,
        event_time_instrumentation: Option<EventTimeInstrumentation>,
        input_rows_id: Option<String>,
        suppress_backpressure: bool,
        checkpoint_control: Option<&CheckpointControl>,
    ) -> Arc<dyn ExecutionPlan> {
        // A bounded scan (hybrid backfill phase, table scan) is not live delivery.
        let delivery_stamp = event_time_instrumentation
            .as_ref()
            .filter(|_| delivery::enabled() && inner_exec.properties().boundedness.is_unbounded())
            .map(|instrumentation| {
                DeliveryStamp::new(reference_name, instrumentation.reader.clone())
            });
        let source = Self::wrap_input_and_side_outputs(
            inner_exec,
            reference_name,
            side_outputs,
            event_time_instrumentation,
            input_rows_id,
            suppress_backpressure,
        );
        let scan = checkpoint_control.map(|control| {
            control.source_scan(source.properties().output_partitioning().partition_count())
        });
        // The rows the source node outputs, after its filter: what downstream nodes receive.
        let mut output = WrappingExec::new(source, reference_name.to_string(), Vec::new(), None)
            .with_role(WrappingRole::SourceOutput)
            .with_delivery_stamp(delivery_stamp);
        output.source_scan = scan;
        Arc::new(output)
    }

    fn attached_side_outputs(&self) -> Vec<Arc<dyn SourceSideOutput>> {
        self.side_outputs
            .read()
            .map(|side_outputs| side_outputs.clone())
            .unwrap_or_default()
    }

    /// Whether the scan has to yield every row with every column: its readers
    /// alone don't decide what a side output needs.
    fn scans_whole_rows(&self) -> bool {
        self.attached_side_outputs()
            .iter()
            .any(|side_output| side_output.needs_whole_rows())
    }

    /// What to scan for the `requested` columns, `None` for all of them. All when
    /// a side output needs them, else those and the event-time column, which the
    /// source's freshness and delivery stamps read.
    fn scanned_columns(&self, requested: &[usize]) -> Option<Vec<usize>> {
        if self.scans_whole_rows() {
            return None;
        }
        let event_time = self.event_time_instrumentation.as_ref().and_then(|event| {
            self.inner
                .schema()
                .index_of(event.reader.column_name())
                .ok()
        });
        Some(
            event_time
                .and_then(|event_time| projection_with(requested, event_time))
                .unwrap_or_else(|| requested.to_vec()),
        )
    }

    /// `inner_exec` with its `SourceInput` wrapper and side outputs. That wrapper
    /// measures the source's `node_wait` states, so it carries the fan-out stamp.
    fn wrap_input_and_side_outputs(
        inner_exec: Arc<dyn ExecutionPlan>,
        reference_name: &str,
        side_outputs: Vec<Arc<dyn SourceSideOutput>>,
        event_time_instrumentation: Option<EventTimeInstrumentation>,
        input_rows_id: Option<String>,
        suppress_backpressure: bool,
    ) -> Arc<dyn ExecutionPlan> {
        let (after_filter, before_filter): (Vec<_>, Vec<_>) =
            side_outputs.into_iter().partition(|side_output| {
                side_output.placement() == SideOutputPlacement::AfterSourceFilter
            });
        let source_input = |inner: Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
            let exec = WrappingExec::new(
                inner,
                reference_name.to_string(),
                Vec::new(),
                event_time_instrumentation.clone(),
            )
            .with_role(WrappingRole::SourceInput {
                input_rows_id: input_rows_id.clone(),
            });
            Arc::new(if suppress_backpressure {
                exec.suppress_backpressure()
            } else {
                exec
            })
        };

        // A pushed-down scan projection may sit above the source filter (the
        // filter plans against the full payload schema and the projection is
        // re-applied above it — see the Kafka source). See through the
        // projection so the wrapper still lands below the filter, then
        // rebuild the filter and projection on top (R7: side outputs and
        // event-time freshness must observe the pre-filter row stream).
        if let Some(projection_exec) = inner_exec.downcast_ref::<StreamingProjectionExec>()
            && let Some(filter_exec) = projection_exec
                .input()
                .downcast_ref::<StreamingFilterExec>()
        {
            let wrapped_source = with_side_outputs(
                source_input(filter_exec.input().clone()),
                reference_name,
                before_filter.clone(),
            );
            // Mark the re-applied filter/projection as source-owned: they sit
            // ABOVE this source's `WrappingExec`, i.e. inside the downstream
            // consumer's plan subtree, and must act as a topology boundary so
            // their compute is not attributed to the consuming transform.
            let rebuilt = Arc::new(filter_exec.clone().with_source_owned())
                .with_new_children(vec![wrapped_source])
                .and_then(|new_filter| {
                    Arc::new(projection_exec.clone().with_source_owned()).with_new_children(vec![
                        with_side_outputs(new_filter, reference_name, after_filter.clone()),
                    ])
                });
            match rebuilt {
                Ok(plan) => return plan,
                Err(e) => {
                    warn!(
                        "Failed to rebuild projection+filter around WrappingExec for '{}': {}. \
                         Falling back to wrapping the projected plan.",
                        reference_name, e
                    );
                    // fall through to the default wrap below
                }
            }
        }

        if let Some(filter_exec) = inner_exec.downcast_ref::<StreamingFilterExec>() {
            let wrapped_source = with_side_outputs(
                source_input(filter_exec.input().clone()),
                reference_name,
                before_filter.clone(),
            );
            // Source-owned for the same reason as the projection+filter
            // branch above: this filter is re-applied above the source's
            // `WrappingExec` and must bound downstream metric aggregation.
            match Arc::new(filter_exec.clone().with_source_owned())
                .with_new_children(vec![wrapped_source])
            {
                Ok(plan) => return with_side_outputs(plan, reference_name, after_filter),
                Err(e) => {
                    warn!(
                        "Failed to rebuild filter around WrappingExec for '{}': {}. \
                         Falling back to wrapping the filtered plan.",
                        reference_name, e
                    );
                }
            }
        }

        // No filter, or one that couldn't be rebuilt: every side output sees
        // the rows `inner_exec` yields.
        let side_outputs = before_filter.into_iter().chain(after_filter).collect();
        with_side_outputs(source_input(inner_exec), reference_name, side_outputs)
    }
}

/// `requested` with column `index` inserted in schema order, or `None` when it
/// already holds it. Schema order matters: a connector appends synthesized
/// columns (Kafka's `_gs_op`) after its payload columns.
fn projection_with(requested: &[usize], index: usize) -> Option<Vec<usize>> {
    if requested.contains(&index) {
        return None;
    }
    let mut extended = requested.to_vec();
    let at = extended
        .iter()
        .position(|&i| i > index)
        .unwrap_or(extended.len());
    extended.insert(at, index);
    Some(extended)
}

impl SupportsSideOutputs for WrappingSourceTableProvider {
    fn add_side_output(&self, side_output: Arc<dyn SourceSideOutput>) {
        if let Ok(mut w) = self.side_outputs.write() {
            w.push(side_output);
        } else {
            warn!("Failed to acquire write lock for side outputs");
        }
    }

    fn reference_name(&self) -> &str {
        &self.reference_name
    }
}

#[async_trait]
impl TableProvider for WrappingSourceTableProvider {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    /// A shared scan is built once from the first consumer's arguments and
    /// broadcast to every consumer, so a pushed filter would drop rows the other
    /// consumers need, as it would for a side output. Only an unshared source
    /// without one may push filters.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        let sharing = self.scan_sharing_registry.as_ref();
        if sharing.is_some_and(|registry| registry.is_shared(&self.reference_name))
            || self.scans_whole_rows()
        {
            return Ok(vec![
                datafusion::logical_expr::TableProviderFilterPushDown::Unsupported;
                filters.len()
            ]);
        }
        self.inner.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Of the state, not the own one: a subquery is planned with another.
        let sharing = self
            .scan_sharing_registry
            .as_ref()
            .and_then(|_| state.config().get_extension::<SharedSourceRegistry>());
        let side_outputs = if plans_subquery(state.config()) {
            vec![]
        } else {
            self.attached_side_outputs()
        };
        if let Some(registry) = sharing.filter(|registry| registry.is_shared(&self.reference_name))
        {
            let handle = match registry.handle(&self.reference_name) {
                Some(handle) => handle,
                // The shared source broadcasts full rows so each consumer can apply its own
                // projection independently (see `project_broadcast`); pass `None` here so the
                // first consumer's projection isn't baked into the shared scan. The same
                // goes for its filters and limit, which would cut rows the other consumers need.
                None => {
                    let inner_exec = self.inner.scan(state, None, &[], None).await?;
                    // Suppress the source's own `blocked` emission: the BroadcastStream
                    // emits one per-edge series per consumer instead.
                    let wrapped_exec = Self::wrap_with_side_outputs(
                        inner_exec,
                        &self.reference_name,
                        side_outputs,
                        self.event_time_instrumentation.clone(),
                        self.input_rows_id.clone(),
                        true,
                        self.checkpoint_control.as_ref(),
                    );
                    registry.share(
                        &self.reference_name,
                        self.inner.schema(),
                        wrapped_exec,
                        get_streamling_config_from_session(state)?.internal_buffer_size,
                    )?
                }
            };
            Ok(Arc::new(BroadcastingExec::new(
                handle,
                projection.cloned(),
            )?))
        } else {
            let scanned = projection.and_then(|requested| self.scanned_columns(requested));
            // Of a scan of whole rows, `supports_filters_pushdown` took no filter.
            let limit = limit.filter(|_| !self.scans_whole_rows());
            let inner_exec = self
                .inner
                .scan(state, scanned.as_ref(), filters, limit)
                .await?;

            // No scan sharing: single linear downstream — the optimizer rule
            // stamps Edge(downstream_id), so don't suppress here.
            let wrapped = Self::wrap_with_side_outputs(
                inner_exec,
                &self.reference_name,
                side_outputs,
                self.event_time_instrumentation.clone(),
                self.input_rows_id.clone(),
                false,
                self.checkpoint_control.as_ref(),
            );
            let schema = self.inner.schema();
            let requested = projection.filter(|requested| match &scanned {
                Some(scanned) => scanned != *requested,
                None => !requested.iter().copied().eq(0..schema.fields().len()),
            });
            match requested {
                Some(requested) => {
                    let scanned = wrapped.schema();
                    let indices = requested
                        .iter()
                        .map(|&i| scanned.index_of(schema.field(i).name()))
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    let projection = StreamingProjectionExec::of_columns(wrapped, &indices)?;
                    Ok(Arc::new(projection.with_source_owned()))
                }
                None => Ok(wrapped),
            }
        }
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        _input: Arc<dyn ExecutionPlan>,
        _insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        /*
        Sinks do not complete the `write_all` method (streaming-use-case)
        so it's difficult to get the actual number of records processed by using the composition pattern
         */
        not_impl_err!("WrappingSourceTableProvider not supported for sinks")
    }
}

/// What a `WrappingExec` measures for its topology node.
#[derive(Debug, Clone, PartialEq)]
pub enum WrappingRole {
    /// A transform: its output rows, plus compute, checkpoint and live-inspect telemetry.
    Node,
    /// Directly above a source's connector, below its filter: the rows pulled in count as
    /// input of `input_rows_id` (none when the phases of a hybrid source count them), and
    /// side outputs and event-time freshness observe every row.
    SourceInput { input_rows_id: Option<String> },
    /// The top of a source's plan, above its filter: the rows the source outputs.
    SourceOutput,
}

/// How this node's `node_wait{state="blocked"}` (yield->resume suspension, or
/// a claiming task operator's output send wait) is attributed. Stamped by the `DownstreamAttributionRule` pass (and, for
/// scan-sharing producers, at construction). Only `blocked` consults this;
/// `starved` is node-local and always emits.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum BackpressureRole {
    /// Single named downstream consumer -> `downstream_id=<plain name>`. Stored
    /// as the *plain* name (metric_key prefix stripped) so it joins the
    /// downstream's `id` tag.
    Edge(String),
    /// Downstream unresolved (rare) -> `downstream_id=""`. Still one series, with
    /// a label key set identical to the attributed case.
    #[default]
    Unattributed,
    /// Feeds a `BroadcastStream` fan-out (multi-sink or scan sharing). Don't emit
    /// `blocked` here — the broadcast emits one per-edge series per consumer;
    /// emitting the aggregate too would double count.
    ///
    /// Invariant: the two blocked-emission layers must never coexist for the
    /// same node. Only stamp this (via [`WrappingExec::suppress_backpressure`])
    /// on a node that actually feeds a `BroadcastStream`; using it on a non-
    /// fan-out node would silently swallow that node's `blocked` series with no
    /// per-edge emitter to replace it.
    FanOutProducer,
}

/// Wrapper around `ExecutionPlan` that injects additional functionality like telemetry related
/// attributes. Side outputs run in a `SideOutputExec` above it.
#[derive(Debug, Clone)]
pub struct WrappingExec {
    inner: Arc<dyn ExecutionPlan>,
    reference_name: String,
    forced_non_null_columns: Vec<String>,
    adjusted_schema: SchemaRef,
    /// Per-source event-time instrumentation. `None` when the source has no
    /// `telemetry.event_time` configured. Cloned (shallowly) into every
    /// reconstruction so per-source watermark state survives DataFusion
    /// optimizer rewrites.
    event_time_instrumentation: Option<EventTimeInstrumentation>,
    /// A live source's `SourceOutput` wrapper stamps its batches with their
    /// delivery token.
    delivery_stamp: Option<DeliveryStamp>,
    /// A source's `SourceOutput` wrapper marks when each partition ends.
    source_scan: Option<Arc<SourceScan>>,
    role: WrappingRole,
    /// Downstream-attribution role for `node_wait{state="blocked"}`. Defaults to
    /// `Unattributed`; the optimizer rule stamps `Edge`/`FanOutProducer`.
    backpressure_role: BackpressureRole,
}

impl crate::operators::TopologyBoundary for WrappingExec {
    fn bounds_metric_aggregation(&self) -> bool {
        true
    }
}

impl WrappingExec {
    pub fn new(
        inner: Arc<dyn ExecutionPlan>,
        reference_name: String,
        forced_non_null_columns: Vec<String>,
        event_time_instrumentation: Option<EventTimeInstrumentation>,
    ) -> WrappingExec {
        trace!(
            "Running WrappingExec::new for inner_node_name: {:?}, reference_name: {}",
            inner.name(),
            reference_name
        );
        // Pre-compute adjusted schema with forced non-null columns
        let base_schema = inner.schema();
        let forced: HashSet<&str> = forced_non_null_columns.iter().map(|s| s.as_str()).collect();
        let adjusted_fields = base_schema
            .fields()
            .iter()
            .map(|f| {
                if forced.contains(f.name().as_str()) && f.is_nullable() {
                    Arc::new(
                        ArrowField::new(f.name(), f.data_type().clone(), false)
                            .with_metadata(f.metadata().clone()),
                    )
                } else {
                    f.clone()
                }
            })
            .collect::<Vec<_>>();
        let adjusted_schema: SchemaRef = Arc::new(ArrowSchema::new_with_metadata(
            adjusted_fields,
            base_schema.metadata().clone(),
        ));
        Self {
            inner,
            reference_name,
            forced_non_null_columns,
            adjusted_schema,
            event_time_instrumentation,
            delivery_stamp: None,
            source_scan: None,
            role: WrappingRole::Node,
            backpressure_role: BackpressureRole::Unattributed,
        }
    }

    pub fn with_role(mut self, role: WrappingRole) -> Self {
        self.role = role;
        self
    }

    pub fn role(&self) -> &WrappingRole {
        &self.role
    }

    pub fn with_delivery_stamp(mut self, delivery_stamp: Option<DeliveryStamp>) -> Self {
        self.delivery_stamp = delivery_stamp;
        self
    }

    /// The node's `reference_name` (metric_key form `"{app}::{name}"`). The
    /// `DownstreamAttributionRule` uses it to name the downstream for children;
    /// strip with `get_reference_name_from_metric_key` before using as a tag.
    pub fn reference_name(&self) -> &str {
        &self.reference_name
    }

    /// This node's backpressure attribution role.
    pub fn backpressure_role(&self) -> &BackpressureRole {
        &self.backpressure_role
    }

    /// Stamp a single named downstream consumer. `downstream_id` must be the
    /// *plain* node name (not metric_key form) so it joins the downstream's `id`.
    pub fn with_downstream_id(mut self, downstream_id: String) -> Self {
        self.backpressure_role = BackpressureRole::Edge(downstream_id);
        self
    }

    /// Stamp this node as a fan-out producer, suppressing its own `blocked`
    /// emission (the `BroadcastStream` emits per-edge instead). Only call this on
    /// a node that genuinely feeds a `BroadcastStream`; see the invariant on
    /// [`BackpressureRole::FanOutProducer`].
    pub fn suppress_backpressure(mut self) -> Self {
        self.backpressure_role = BackpressureRole::FanOutProducer;
        self
    }

    /// The immediate wrapped plan. `children()` is *see-through* (it delegates to
    /// `inner`, exposing `inner`'s children rather than `inner` itself), so the
    /// `DownstreamAttributionRule` must use this accessor to recurse into `inner`
    /// directly — otherwise an adjacent `WrappingExec` (e.g. an elided-identity
    /// transform sitting directly on its source) would be skipped and never
    /// stamped.
    pub fn inner(&self) -> &Arc<dyn ExecutionPlan> {
        &self.inner
    }

    /// Clone this node with a different `backpressure_role` **and** a new `inner`.
    /// Attribution preserves schema/partitioning, so the cached `adjusted_schema`
    /// carries over unchanged. Used by the attribution rule to rebuild after
    /// recursing into `inner` (see `inner`).
    pub fn clone_with_role_and_inner(
        &self,
        role: BackpressureRole,
        inner: Arc<dyn ExecutionPlan>,
    ) -> Self {
        let mut cloned = self.clone();
        cloned.backpressure_role = role;
        cloned.inner = inner;
        cloned
    }
}

/// Used to intercept `execute()` calls and run additional logic like telemetry processing
impl ExecutionPlan for WrappingExec {
    delegate! {
        to self.inner {
            fn name(&self) -> &str;
            fn properties(&self) -> &Arc<PlanProperties>;
            fn check_invariants(&self, check: InvariantLevel) -> Result<()>;
            fn required_input_distribution(&self) -> Vec<Distribution>;
            fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>>;
            fn maintains_input_order(&self) -> Vec<bool>;
            fn benefits_from_input_partitioning(&self) -> Vec<bool>;
            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>>;
            fn metrics(&self) -> Option<MetricsSet>;
            fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>>;
            fn cardinality_effect(&self) -> CardinalityEffect;
        }
    }

    // `try_swapping_with_projection`, `with_fetch`, `repartitioned`, and
    // `supports_limit_pushdown` are deliberately NOT delegated to `self.inner`
    // (they fall back to the trait's no-op defaults). Each of those hooks
    // returns a rewritten subtree that does NOT contain this wrapper, so
    // DataFusion 54's hook-driven physical optimizer rules (e.g.
    // ProjectionPushdown) would replace the wrapper with the returned plan —
    // silently deleting the telemetry/billing instrumentation (output_rows),
    // side-output processing, and live inspection this node provides. Same
    // hazard class as the RebatchExec elision (see tests/rebatch_elision.rs).

    fn schema(&self) -> SchemaRef {
        self.adjusted_schema.clone()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let new_inner = self.inner.clone().with_new_children(children)?;
        // Clone the event-time instrumentation so the new exec shares the
        // SAME watermark state Arc — without this, DataFusion optimizer
        // rewrites would silently start a fresh watermark for every
        // reconstruction.
        let mut rebuilt = WrappingExec::new(
            new_inner,
            self.reference_name.clone(),
            self.forced_non_null_columns.clone(),
            self.event_time_instrumentation.clone(),
        )
        .with_role(self.role.clone());
        // Preserve the downstream-attribution role across reconstructions so an
        // optimizer rewrite after the attribution pass cannot drop the stamp.
        rebuilt.backpressure_role = self.backpressure_role.clone();
        rebuilt.delivery_stamp = self.delivery_stamp.clone();
        rebuilt.source_scan = self.source_scan.clone();
        Ok(Arc::new(rebuilt))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let metric_metadata_id = self.reference_name.clone();
        let metrics_recorder = get_metrics_recorder().clone();
        let live_data_inspect = LiveDataInspect::get_instance();

        trace!(
            "Running WrappingExec.execute with inner_plan_node_name: {}, partition: {}, metric_metadata_id: {} ",
            self.inner.name(),
            partition,
            metric_metadata_id
        );

        // An inner operator that runs its loop in a spawned task claims this
        // meter, so its own work is not mistaken for `starved` (see
        // `TaskWaitMeter`). An inner phase of a node that reserved its meter
        // (hybrid source) shares that meter and reports no `node_wait` of its
        // own: its output feeds the enclosing node, not a topology edge.
        // One `blocked` emitter per edge: a fan-out producer's
        // `BroadcastStream` emits per consumer instead.
        let role = self.role.clone();
        // A source's `SourceOutput` wrapper above its filter only counts rows: the
        // `SourceInput` wrapper below it measures the node's time.
        let measures_node_time = role != WrappingRole::SourceOutput;
        let edge_blocked = |downstream_id: &str| {
            NodeTime::wall(
                Arc::clone(&metrics_recorder),
                &metric_metadata_id,
                "blocked",
                downstream_id,
            )
        };
        // The node's `SideOutputExec`s run above this wrapper and count their
        // work in its states.
        let side_output_time = measures_node_time
            .then(|| SideOutputTime::take(&context))
            .flatten();
        // A hybrid source's inner phases share its reserved meter; only the
        // hybrid node's own wrapper times its first batch.
        let mut first_batch_from = (matches!(role, WrappingRole::SourceInput { .. })
            && TaskWaitMeter::reserved(&context).is_none())
        .then(Instant::now);
        let (inner_context, task_wait, blocked_time) = match TaskWaitMeter::reserved(&context) {
            Some(meter) => (context, meter, None),
            None => {
                let blocked_time = match &self.backpressure_role {
                    _ if !measures_node_time => None,
                    BackpressureRole::Edge(downstream_id) => Some(edge_blocked(downstream_id)),
                    BackpressureRole::Unattributed => Some(edge_blocked("")),
                    BackpressureRole::FanOutProducer => None,
                };
                let (inner_context, meter) = TaskWaitMeter::install(
                    &context,
                    Arc::clone(&metrics_recorder),
                    &metric_metadata_id,
                    blocked_time.clone(),
                );
                (inner_context, meter, blocked_time)
            }
        };
        let (inner_context, live_partition) = match &self.source_scan {
            Some(scan) => {
                let (context, live) = scan.start(&inner_context);
                (context, Some(live))
            }
            None => (inner_context, None),
        };
        let data = execute_input_stream(
            Arc::clone(&self.inner),
            Arc::clone(&self.schema()),
            partition,
            inner_context,
        )?;

        // Read the input's metrics AFTER `execute_input_stream` has run: a
        // DataFusion operator only registers its `BaselineMetrics`
        // (`elapsed_compute`, ...) when its `execute` is called. Snapshotting
        // before that returned an empty set whose live Arc-backed counters were
        // never captured, so a SQL transform's compute never reached
        // `elapsed_compute` or `busy`. The `MetricsSet` holds Arc-shared counters, so
        // this single read stays live as batches flow.
        let metrics = self.metrics();

        // Static per node: resolve once per stream, not per batch. A SQL
        // transform's own work is its DataFusion subtree compute. A
        // passthrough transform with no subtree metrics has none to measure.
        let is_sql_node = metrics_recorder.resolve_is_sql_node(&metric_metadata_id);
        let event_time_instrumentation = self.event_time_instrumentation.clone();
        let delivery_stamp = self.delivery_stamp.clone();

        // `node_wait` series of this stream. A task-decoupled inner operator
        // claimed the meter in its `execute`, so the meter reports `starved`
        // and `busy`. Otherwise `starved` is this wrapper's input poll; for a
        // SQL transform it waits on the subtree's compute in the forwarder
        // task, so that compute is `busy`, not `starved`.
        let task_claimed = task_wait.is_claimed();
        let own_work = metrics
            .as_ref()
            .filter(|_| is_sql_node)
            .map(|metrics| OwnWork::new(metrics.clone(), partition));
        let has_own_work = own_work.is_some();
        let starved_time = (measures_node_time && !task_claimed).then(|| match &own_work {
            Some(work) => NodeTime::wall_excluding(
                Arc::clone(&metrics_recorder),
                &metric_metadata_id,
                "starved",
                work.clone(),
            ),
            None => NodeTime::wall(
                Arc::clone(&metrics_recorder),
                &metric_metadata_id,
                "starved",
                "",
            ),
        });
        if has_own_work && let Some(starved) = &starved_time {
            task_wait.time_subtree_polls(Arc::clone(starved));
        }
        let busy_time = own_work
            .filter(|_| measures_node_time && !task_claimed)
            .map(|work| {
                NodeTime::work(
                    Arc::clone(&metrics_recorder),
                    &metric_metadata_id,
                    "busy",
                    work,
                )
            });
        // The wrapper's own work on a batch, between its input wait and its
        // yield. A task operator's meter holds that work in no state instead.
        let wrapper_busy = (measures_node_time && !task_claimed).then(|| {
            NodeTime::wall(
                Arc::clone(&metrics_recorder),
                &metric_metadata_id,
                "busy",
                "",
            )
        });
        // A task operator times `blocked` as its output send wait; otherwise
        // it is this wrapper's yield->resume.
        let (blocked_time, task_blocked) = if task_claimed {
            (None, blocked_time)
        } else {
            (blocked_time, None)
        };

        if let Some(side_output_time) = side_output_time {
            side_output_time.set_node(
                wrapper_busy.clone(),
                task_blocked.clone().or_else(|| blocked_time.clone()),
            );
        }

        let mut input = WakeTimed::new(data, starved_time.clone(), blocked_time.clone());
        let empty_batches = BankedCount::new(
            Arc::clone(&metrics_recorder),
            "node_empty_batches",
            &metric_metadata_id,
        );

        let schema = self.schema();
        let stream_schema = Arc::clone(&schema);

        let measured_stream = async_stream::stream! {
            // Lives as long as the stream: it accrues without spans.
            let _busy_time = busy_time;
            let _live_partition = live_partition;
            loop {
                // Resume point: the downstream asked for the next batch. Kept even
                // when that poll turns out to be EOF: the downstream spent the gap
                // on our last batch, unlike `starved`'s EOF wait (teardown).
                if let Some(blocked_time) = &blocked_time {
                    blocked_time.close();
                }

                // A downstream that polls again only after our input is
                // ready holds us back from that wake: `blocked`.
                let poll_start = Instant::now();
                let batch_result = input.next().await;

                // `elapsed_compute` is this wrapper's poll time per delivered
                // batch, as on `main`, unless the node is a SQL transform with
                // subtree metrics: its observation is that compute alone.
                // TODO(node-wait stage 3, STRM-6760): delete once dashboards
                // read `node_wait{state="busy"}` and a batch counter.
                if measures_node_time && !has_own_work && matches!(batch_result, Some(Ok(_))) {
                    metrics_recorder.record_elapsed_compute(poll_start.elapsed(), &metric_metadata_id);
                }

                let batch_result = match batch_result {
                    Some(r) => r,
                    None => break,
                };

                match batch_result {
                    Ok(batch) => {
                        let batch = with_nulls_of(batch, &stream_schema);
                        if batch.num_rows() > 0 && let Some(started) = first_batch_from.take() {
                            metrics_recorder.record_node_startup_phase(
                                startup::FIRST_BATCH,
                                started.elapsed(),
                                &metric_metadata_id,
                            );
                        }
                        if let Some(wrapper_busy) = &wrapper_busy {
                            wrapper_busy.open();
                        }
                        // Our own work on the batch holds the task's send
                        // back, not the downstream: in no state.
                        if let Some(task_blocked) = &task_blocked {
                            task_blocked.pause();
                        }
                        // Process telemetry
                        match &role {
                            WrappingRole::Node | WrappingRole::SourceOutput => {
                                metrics_recorder.record_execution_plan_metrics(
                                    metric_metadata_id.as_str(),
                                    &batch,
                                    RowCountMeasurementType::OutputRowCount,
                                    metrics.as_ref(),
                                );
                            }
                            WrappingRole::SourceInput { input_rows_id } => {
                                if let Some(input_rows_id) = input_rows_id {
                                    metrics_recorder.record_execution_plan_metrics(
                                        input_rows_id.as_str(),
                                        &batch,
                                        RowCountMeasurementType::SourceInputRowCount,
                                        None,
                                    );
                                }
                            }
                        }
                        if role == WrappingRole::SourceOutput {
                            let batch = match &delivery_stamp {
                                Some(stamp) => stamp.stamp(batch),
                                None => batch,
                            };
                            yield Ok(batch);
                            continue;
                        }

                        // Record checkpoint marker arrival time for transforms
                        let checkpoint_messages = extract_checkpoint_messages(batch.schema().metadata());
                        // A zero-row batch that carries checkpoint messages is
                        // control traffic; only an empty *data* batch counts.
                        empty_batches.add(u64::from(batch.num_rows() == 0 && checkpoint_messages.is_empty()));
                        for message in &checkpoint_messages {
                            if let CheckpointMessage::Marker { created_at_ms, .. } = message {
                                let arrival_latency_ms = now_ms().saturating_sub(*created_at_ms);
                                metrics_recorder.record_time(
                                    "checkpoint_marker_arrival",
                                    Duration::from_millis(arrival_latency_ms),
                                    metric_metadata_id.as_str(),
                                );
                            }
                        }

                        // Event-time freshness instrumentation. Only sources
                        // configured with `telemetry.event_time` participate;
                        // everywhere else the Option is None and this block
                        // collapses to a no-op.
                        if let Some(instrumentation) = event_time_instrumentation.as_ref()
                            && batch.num_rows() > 0
                        {
                            emit_event_time_metrics(
                                instrumentation,
                                &batch,
                                &metric_metadata_id,
                                metrics_recorder.as_ref(),
                            );
                        }

                        live_data_inspect.process(metric_metadata_id.as_str(), &batch).await;

                        if let Some(task_blocked) = &task_blocked {
                            task_blocked.resume();
                        }
                        if let Some(wrapper_busy) = &wrapper_busy {
                            wrapper_busy.close();
                        }
                        // Until the downstream asks again, this node is blocked.
                        if let Some(blocked_time) = &blocked_time {
                            blocked_time.open();
                        }
                        yield Ok(batch);
                    }
                    Err(e) => {
                        debug!("WrappingExec [{}]: Error from input stream, stream will terminate: {}", metric_metadata_id, e);
                        // A terminal error yield is not blocked time.
                        yield Err(e);
                        return;
                    }
                }
            }
        };

        let wrapped: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, measured_stream));

        Ok(wrapped)
    }
}

impl DisplayAs for WrappingExec {
    delegate! {
        to self.inner {
            fn fmt_as(&self, format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result;
        }
    }
}

//for debugging
impl Drop for WrappingExec {
    fn drop(&mut self) {
        let inner_plan_node_name = self.inner.name();
        trace!(
            "Running drop for WrappingExec with inner_plan_node_name: {}",
            inner_plan_node_name
        );
    }
}

/// `input` itself when there are no side outputs, so plans without any are unchanged.
fn with_side_outputs(
    input: Arc<dyn ExecutionPlan>,
    reference_name: &str,
    side_outputs: Vec<Arc<dyn SourceSideOutput>>,
) -> Arc<dyn ExecutionPlan> {
    if side_outputs.is_empty() {
        input
    } else {
        Arc::new(SideOutputExec::new(
            input,
            reference_name.to_string(),
            side_outputs,
        ))
    }
}

/// Runs side outputs on each batch of `input` before yielding it, so every
/// consumer receives a batch only after the side outputs processed it, with
/// the metadata entries they returned, such as the marks of the tables they
/// applied.
#[derive(Debug)]
pub struct SideOutputExec {
    input: Arc<dyn ExecutionPlan>,
    /// The node whose output the side outputs observe.
    reference_name: String,
    side_outputs: Vec<Arc<dyn SourceSideOutput>>,
}

impl SideOutputExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        reference_name: String,
        side_outputs: Vec<Arc<dyn SourceSideOutput>>,
    ) -> Self {
        Self {
            input,
            reference_name,
            side_outputs,
        }
    }

    pub fn reference_name(&self) -> &str {
        &self.reference_name
    }
}

// Like `WrappingExec`, the optimizer hooks that return a rewritten subtree
// (`try_swapping_with_projection`, `with_fetch`, `repartitioned`) keep their
// no-op defaults, so no rewrite can drop the side outputs.
impl ExecutionPlan for SideOutputExec {
    fn name(&self) -> &str {
        "SideOutputExec"
    }

    /// The input's, which differs from `properties().schema()` under a
    /// `WrappingExec` with forced non-null columns.
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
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

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        self.input.partition_statistics(partition)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!(
                "SideOutputExec expects exactly one child, got {}",
                children.len()
            );
        }
        Ok(Arc::new(SideOutputExec::new(
            children.swap_remove(0),
            self.reference_name.clone(),
            self.side_outputs.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let (context, side_output_time) = SideOutputTime::install(&context);
        let mut input = self.input.execute(partition, context)?;
        let reference_name = self.reference_name.clone();
        let side_outputs = self.side_outputs.clone();
        let width = self.properties().output_partitioning().partition_count();
        let processed = async_stream::stream! {
            while let Some(batch) = input.next().await {
                let batch = match batch {
                    Ok(batch) => batch,
                    Err(e) => {
                        yield Err(e);
                        return;
                    }
                };
                let work = side_output_time.start();
                let mut batch = batch;
                for side_output in &side_outputs {
                    // Stamped at once: a table's SQL can look up a table that an
                    // earlier side output applied.
                    let stamped = match side_output.process(&batch).await {
                        Ok(entries) if entries.is_empty() => continue,
                        Ok(entries) => with_metadata(batch, entries).map_err(DataFusionError::from),
                        Err(e) => Err(e),
                    };
                    batch = match stamped {
                        Ok(batch) => batch,
                        Err(e) => {
                            debug!("SideOutputExec [{}]: Side output error, stream will terminate: {}", reference_name, e);
                            yield Err(DataFusionError::from(crate::streamling_err!(
                                "side output error for '{}': {e}",
                                reference_name
                            )));
                            return;
                        }
                    }
                }
                if let Some(epoch) = last_marker_epoch(&extract_checkpoint_messages(batch.schema_ref().metadata())) {
                    for output in &side_outputs {
                        if let Err(err) = output.checkpoint_partition(partition, width, epoch.0).await {
                            yield Err(err.context(format!("checkpointing side output for '{reference_name}'")));
                            return;
                        }
                    }
                }
                work.finish();
                yield Ok(batch);
            }
            for side_output in &side_outputs {
                if let Err(err) = side_output.finish_partition(partition, width).await {
                    yield Err(err.context(format!("finishing side output for '{reference_name}'")));
                    return;
                }
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            processed,
        )))
    }
}

impl DisplayAs for SideOutputExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SideOutputExec: {}", self.reference_name)
    }
}

/// WrappingDataSink wraps a DataSink and adds functionality like telemetry (similar to `WrappingExec`)
#[derive(Debug)]
pub struct WrappingDataSink {
    inner: Arc<dyn DataSink>,
    reference_name: String,
    primary_key: Option<String>,
    /// When set, deduplication keeps the row with the highest value of this
    /// column per key instead of the last row.
    version_column: Option<String>,
    /// Per-sink event-time freshness instrumentation. `None` when the sink
    /// has no `telemetry.event_time` configured. When `Some`, emits the
    /// watermark gauge and lag histogram observed at sink ingress — the
    /// freshness metric at this point captures end-to-end pipeline lag
    /// (source processing + all transforms + batch-flush behavior ahead of
    /// this point in the plan).
    event_time_instrumentation: Option<EventTimeInstrumentation>,
    /// See [`Self::with_delivery_tracking`].
    tracks_delivery: bool,
}

impl WrappingDataSink {
    pub fn new(
        inner: Arc<dyn DataSink>,
        reference_name: String,
        primary_key: Option<String>,
        telemetry: Option<&Telemetry>,
    ) -> WrappingDataSink {
        Self {
            inner,
            reference_name,
            primary_key,
            version_column: None,
            event_time_instrumentation: EventTimeInstrumentation::from_telemetry(telemetry),
            tracks_delivery: false,
        }
    }

    /// Record block-to-delivery latency at this sink's acks. Pass `true` only
    /// when the sink and its write mode guarantee that an ack means the
    /// destination accepted every row the sink received for that epoch: no
    /// write mode that skips, drops, or no-ops a row while still acking.
    /// Sinks that never opt in record nothing.
    pub fn with_delivery_tracking(mut self, acks_mean_accepted: bool) -> Self {
        self.tracks_delivery = acks_mean_accepted;
        self
    }

    /// Whether this sink records block-to-delivery latency at its acks.
    pub fn tracks_delivery(&self) -> bool {
        self.tracks_delivery
    }

    pub fn with_version_column(mut self, version_column: Option<String>) -> Self {
        self.version_column = version_column;
        self
    }

    /// The sink's `reference_name` (metric_key form `"{app}::{name}"`). The
    /// `DownstreamAttributionRule` recovers it from a root `DataSinkExec` to name
    /// the topmost transform's downstream; strip via
    /// `get_reference_name_from_metric_key` before using as a tag.
    pub fn reference_name(&self) -> &str {
        &self.reference_name
    }
}

#[async_trait]
impl DataSink for WrappingDataSink {
    delegate! {
        to self.inner {
            fn metrics(&self) -> Option<MetricsSet>;
            fn schema(&self) -> &SchemaRef;
        }
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        let metric_metadata_id = self.reference_name.clone();
        let schema = data.schema();
        let metrics = self.metrics();
        let metrics_recorder = get_metrics_recorder().clone();
        let event_time_instrumentation = self.event_time_instrumentation.clone();
        let mut deliveries = self
            .tracks_delivery
            .then(|| SinkDeliveries::new(get_reference_name_from_metric_key(&metric_metadata_id)));

        let primary_key = self.primary_key.clone();
        let version_column = self.version_column.clone();

        // `starved`: the sink waiting on upstream, measured like
        // `WrappingExec`'s. `busy`: the sink holding a delivered batch until it
        // asks for the next one (connector write, and backpressure from the
        // destination). Neither feeds `elapsed_compute`: a sink's is
        // connector-recorded service time.
        let starved_time = NodeTime::wall(
            Arc::clone(&metrics_recorder),
            &metric_metadata_id,
            "starved",
            "",
        );
        let busy_time = NodeTime::wall(
            Arc::clone(&metrics_recorder),
            &metric_metadata_id,
            "busy",
            "",
        );

        // A prefetching connector (`ready_chunks`) polls, gets `Pending`, and
        // writes before it polls again: from the input's wake on, that time is
        // its own.
        let mut input = WakeTimed::new(data, Some(starved_time), Some(Arc::clone(&busy_time)));

        let measured_stream = async_stream::stream! {
            loop {
                busy_time.close();
                let batch_result = input.next().await;
                if matches!(batch_result, Some(Ok(_))) {
                    busy_time.open();
                }
                let Some(batch_result) = batch_result else {
                    break;
                };
                match batch_result {
                    Ok(batch) => {
                        let batch = match deliveries.as_mut() {
                            Some(deliveries) => {
                                let markers: Vec<CheckpointEpoch> =
                                    extract_checkpoint_messages(batch.schema().metadata())
                                        .into_iter()
                                        .filter_map(|message| match message {
                                            CheckpointMessage::Marker { epoch, .. } => Some(epoch),
                                            _ => None,
                                        })
                                        .collect();
                                deliveries.observe(batch, &markers)
                            }
                            None => delivery::with_tokens(batch, &delivery::Tokens::new()),
                        };
                        metrics_recorder.record_execution_plan_metrics(
                            metric_metadata_id.as_str(),
                            &batch,
                            RowCountMeasurementType::InputRowCount,
                            metrics.as_ref(),
                        );

                        // End-to-end freshness at sink ingress. Same code
                        // path as the source-side emission — see `WrappingExec`.
                        if let Some(instrumentation) = event_time_instrumentation.as_ref()
                            && batch.num_rows() > 0
                        {
                            emit_event_time_metrics(
                                instrumentation,
                                &batch,
                                &metric_metadata_id,
                                metrics_recorder.as_ref(),
                            );
                        }

                        let deduped_batch = match if let Some(pk) = &primary_key {
                            match &version_column {
                                Some(version) => {
                                    deduplicate_record_batch_by_version(&batch, pk, version, None)
                                }
                                None => deduplicate_record_batch(&batch, pk),
                            }
                            .map_err(|e| {
                                DataFusionError::from(crate::streamling_err!(
                                    "deduplication failed: {}",
                                    e
                                ))
                            })
                        } else {
                            Ok(batch)
                        } {
                            Ok(b) => b,
                            Err(e) => {
                                debug!("WrappingDataSink [{}]: Dedup error, stream will terminate: {}", metric_metadata_id, e);
                                yield Err(e);
                                return;
                            }
                        };

                        yield Ok(deduped_batch);
                    }
                    Err(e) => {
                        debug!("WrappingDataSink [{}]: Error from input stream, sink will terminate: {}", metric_metadata_id, e);
                        yield Err(e);
                        return;
                    }
                }
            }
        };

        let wrapped: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, measured_stream));

        let output_count = self.inner.write_all(wrapped, context).await?;
        Ok(output_count)
    }
}

impl DisplayAs for WrappingDataSink {
    delegate! {
        to self.inner {
            fn fmt_as(&self, format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result;
        }
    }
}

// Unfortunately, many things can't be stored in a UserDefinedLogicalNode directly
lazy_static::lazy_static! {
    // Registry to store side outputs for WrappingNode instances
    static ref SIDE_OUTPUTS_REGISTRY: Mutex<HashMap<String, Vec<Arc<dyn SourceSideOutput>>>> =
        Mutex::new(HashMap::new());
}

/// A node of the pipeline.
///
/// It is a leaf to the optimizer, which would push a reader's predicate without
/// columns into it, while all readers share one plan of it. Its `input` is
/// optimized when the node is planned. [`inputs_through_nodes`] sees it.
#[derive(PartialEq, Eq, Clone)]
pub struct WrappingNode {
    pub input: LogicalPlan,
    /// The schema of the rows, where it isn't the one that `input` declares.
    rows_schema: Option<DFSchemaRef>,
    pub reference_name: String,
    pub forced_non_null_columns: Vec<String>,
    pub telemetry: Option<Telemetry>,
}

// Without the input: the optimizer hashes a plan often, and one where every
// node reads another twice takes exponential time.
impl Hash for WrappingNode {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.reference_name.hash(state);
    }
}

impl PartialOrd for WrappingNode {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        (&self.input, &self.reference_name).partial_cmp(&(&other.input, &other.reference_name))
    }
}

impl SupportsSideOutputs for WrappingNode {
    fn add_side_output(&self, side_output: Arc<dyn SourceSideOutput>) {
        let reference_name = self.reference_name.clone();
        if let Ok(mut registry) = SIDE_OUTPUTS_REGISTRY.lock() {
            registry
                .entry(reference_name)
                .or_insert_with(Vec::new)
                .push(side_output);
        } else {
            warn!("Failed to acquire lock for side outputs registry");
        }
    }

    fn reference_name(&self) -> &str {
        &self.reference_name
    }
}

impl WrappingNode {
    pub fn new(input: LogicalPlan, reference_name: String, telemetry: Option<Telemetry>) -> Self {
        Self::new_with_non_null_cols(input, reference_name, Vec::new(), telemetry)
    }

    pub fn new_with_non_null_cols(
        input: LogicalPlan,
        reference_name: String,
        forced_non_null_columns: Vec<String>,
        telemetry: Option<Telemetry>,
    ) -> Self {
        Self {
            input,
            rows_schema: None,
            reference_name,
            forced_non_null_columns,
            telemetry,
        }
    }

    /// This node, declaring the schema that its rows have.
    pub fn with_rows_schema(&self, schema: SchemaRef) -> Result<Self> {
        Ok(Self {
            rows_schema: Some(Arc::new(DFSchema::try_from(schema)?)),
            ..self.clone()
        })
    }

    /// This node with another `input` of the same schema.
    pub fn with_input(&self, input: LogicalPlan) -> Self {
        Self {
            input,
            ..self.clone()
        }
    }

    fn get_side_outputs(&self) -> Vec<Arc<dyn SourceSideOutput>> {
        if let Ok(registry) = SIDE_OUTPUTS_REGISTRY.lock() {
            registry
                .get(&self.reference_name.clone())
                .cloned()
                .unwrap_or_default()
        } else {
            warn!("Failed to acquire lock for side outputs registry");
            Vec::new()
        }
    }
}

impl Debug for WrappingNode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl UserDefinedLogicalNodeCore for WrappingNode {
    fn name(&self) -> &str {
        "WrappingNode"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.rows_schema.as_ref().unwrap_or(self.input.schema())
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Wrapper id: {}", self.reference_name)
    }

    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !inputs.is_empty() {
            return internal_err!("WrappingNode is a leaf, got {} inputs", inputs.len());
        }
        Ok(self.clone())
    }
}

/// The inputs of `plan`, and of a pipeline node what it wraps.
pub fn inputs_through_nodes(plan: &LogicalPlan) -> Vec<&LogicalPlan> {
    match wrapping_node(plan) {
        Some(node) => vec![&node.input],
        None => plan.inputs(),
    }
}

/// The pipeline node that `plan` is, if it is one.
pub fn wrapping_node(plan: &LogicalPlan) -> Option<&WrappingNode> {
    match plan {
        LogicalPlan::Extension(extension) => extension.node.as_any().downcast_ref(),
        _ => None,
    }
}

/// Marks as nullable the columns of `batch` that are nullable in `schema`. The branches of a UNION
/// each keep their own, while whoever merges the batches of a stream takes one's for all.
fn with_nulls_of(batch: RecordBatch, schema: &ArrowSchema) -> RecordBatch {
    let own = batch.schema();
    let widens = |(i, own): (usize, &FieldRef)| {
        !own.is_nullable() && schema.fields().get(i).is_some_and(|f| f.is_nullable())
    };
    if !own.fields().iter().enumerate().any(widens) {
        return batch;
    }
    let fields: Vec<_> = own
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| match widens((i, field)) {
            true => Arc::new(field.as_ref().clone().with_nullable(true)),
            false => Arc::clone(field),
        })
        .collect();
    let schema = ArrowSchema::new_with_metadata(fields, own.metadata().clone());
    batch
        .with_schema(Arc::new(schema))
        .expect("the schema only allows more nulls")
}

/// Optimizes the plan that a node wraps.
pub(crate) fn optimize_node_input(
    state: &SessionState,
    input: &LogicalPlan,
) -> Result<LogicalPlan> {
    node_input_state(state).optimize(input)
}

/// The state to analyze and optimize the plan in that a node wraps. It isn't
/// the root of a query, whose view types DataFusion casts.
pub(crate) fn node_input_state(state: &SessionState) -> SessionState {
    let mut state = state.clone();
    state
        .config_mut()
        .options_mut()
        .optimizer
        .expand_views_at_output = false;
    state
}

/// The readers of `node` are planned with the schema it declares, so its plan
/// has to produce that. Only nullability may differ.
fn check_schema(node: &WrappingNode, produced: &SchemaRef) -> Result<()> {
    let same = |(declared, produced): (&FieldRef, &FieldRef)| {
        declared.name() == produced.name()
            && declared.data_type().equals_datatype(produced.data_type())
            && DecimalArbType::precision_scale_from_field(declared)
                == DecimalArbType::precision_scale_from_field(produced)
    };
    let declared = node.input.schema().fields();
    let produced = produced.fields();
    if declared.len() != produced.len() || !declared.iter().zip(produced).all(same) {
        return internal_err!(
            "'{}' declares the columns {declared:?}, but its plan has {produced:?}",
            node.reference_name
        );
    }
    Ok(())
}

pub struct WrappingExtensionPlanner {}

#[async_trait]
impl ExtensionPlanner for WrappingExtensionPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        _physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(
            if let Some(wrapping_node) = node.as_any().downcast_ref::<WrappingNode>() {
                if let Some(schema) = &wrapping_node.rows_schema {
                    // All readers share the plan of the node itself.
                    let node = WrappingNode {
                        rows_schema: None,
                        ..wrapping_node.clone()
                    };
                    let node = self.plan_extension(planner, &node, &[], &[], session_state);
                    let rows = |node| HandlerRowsExec::new(node, Arc::clone(schema.inner()));
                    return Ok(node.await?.map(|node| Arc::new(rows(node)) as _));
                }

                let reference_name = wrapping_node.reference_name.clone();

                let sharing = session_state
                    .config()
                    .get_extension::<SharedSourceRegistry>();
                let is_shared = sharing
                    .as_ref()
                    .is_some_and(|registry| registry.is_shared(&reference_name));
                if let Some(registry) = &sharing {
                    if let Some(handle) = registry.handle(&reference_name) {
                        return Ok(Some(Arc::new(BroadcastingExec::new(handle, None)?)));
                    }
                    if let Some(plan) = registry.unshared(&reference_name) {
                        return Ok(Some(plan));
                    }
                }

                let input = optimize_node_input(session_state, &wrapping_node.input)?;
                let input = unshare_subqueries(input)?;
                let input_physical = planner.create_physical_plan(&input, session_state).await?;
                check_schema(wrapping_node, &input_physical.schema())?;

                let side_outputs = if plans_subquery(session_state.config()) {
                    vec![]
                } else {
                    wrapping_node.get_side_outputs()
                };

                // Validate that all forced non-null columns exist in the physical schema
                if !wrapping_node.forced_non_null_columns.is_empty() {
                    let physical_schema = input_physical.schema();
                    let field_names: HashSet<&str> = physical_schema
                        .fields()
                        .iter()
                        .map(|f| f.name().as_str())
                        .collect();
                    for col in &wrapping_node.forced_non_null_columns {
                        if !field_names.contains(col.as_str()) {
                            return Err(crate::streamling_user_err!(
                                "primary key column '{}' not found in output schema for '{}'",
                                col,
                                reference_name
                            )
                            .into());
                        }
                    }
                }

                let wrapping_exec = WrappingExec::new(
                    input_physical,
                    reference_name.clone(),
                    wrapping_node.forced_non_null_columns.clone(),
                    EventTimeInstrumentation::from_telemetry(wrapping_node.telemetry.as_ref()),
                );
                // The BroadcastStream of a shared transform emits one `blocked`
                // series per consumer instead of the transform's own.
                let wrapping_exec = if is_shared {
                    wrapping_exec.suppress_backpressure()
                } else {
                    wrapping_exec
                };
                let exec =
                    with_side_outputs(Arc::new(wrapping_exec), &reference_name, side_outputs);

                Some(match sharing {
                    Some(registry) if is_shared => {
                        let handle = registry.share(
                            &reference_name,
                            exec.schema(),
                            exec,
                            get_streamling_config(session_state)?.internal_buffer_size,
                        )?;
                        Arc::new(BroadcastingExec::new(handle, None)?)
                    }
                    Some(registry) => {
                        registry.keep_unshared(&reference_name, &exec);
                        exec
                    }
                    None => exec,
                })
            } else {
                None
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operators::filter::StreamingFilterExec;
    use arrow::array::{BooleanArray, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use datafusion::logical_expr::{TableProviderFilterPushDown, lit};
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::prelude::SessionContext;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// The projection and the limit of a scan.
    type Pushed = (Option<Vec<usize>>, Option<usize>);

    /// The columns `a`, `b` and `c`. Takes any filter.
    #[derive(Debug)]
    struct Pushdown {
        rows: MemTable,
        scans: Mutex<Vec<Pushed>>,
    }

    impl Pushdown {
        fn new() -> Arc<Self> {
            let column = |name: &str| Field::new(name, DataType::Int64, false);
            let schema = Arc::new(Schema::new(vec![column("a"), column("b"), column("c")]));
            let columns = (0..3).map(|_| Arc::new(Int64Array::from(vec![1, 2])) as _);
            let batch = RecordBatch::try_new(schema.clone(), columns.collect()).unwrap();
            Arc::new(Self {
                rows: MemTable::try_new(schema, vec![vec![batch]]).unwrap(),
                scans: Mutex::default(),
            })
        }
    }

    #[async_trait]
    impl TableProvider for Pushdown {
        fn schema(&self) -> SchemaRef {
            self.rows.schema()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            self.scans
                .lock()
                .unwrap()
                .push((projection.cloned(), limit));
            self.rows.scan(state, projection, filters, limit).await
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> Result<Vec<TableProviderFilterPushDown>> {
            Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
        }
    }

    /// A shared scan is built once from the first consumer's arguments, so only
    /// an unshared source may push filters into its inner provider.
    #[test]
    fn filter_pushdown_is_delegated_only_without_scan_sharing() {
        let filter = lit(true);
        let unshared =
            WrappingSourceTableProvider::new(Pushdown::new(), "src".to_string(), None, None);
        assert_eq!(
            unshared.supports_filters_pushdown(&[&filter]).unwrap(),
            vec![TableProviderFilterPushDown::Inexact]
        );

        let registry = SharedSourceRegistry::default();
        let shared = WrappingSourceTableProvider::new(
            Pushdown::new(),
            "src".to_string(),
            Some(registry.clone()),
            None,
        );
        assert_eq!(
            shared.supports_filters_pushdown(&[&filter]).unwrap(),
            vec![TableProviderFilterPushDown::Inexact],
            "not shared yet"
        );
        registry.mark_shared("src");
        assert_eq!(
            shared.supports_filters_pushdown(&[&filter]).unwrap(),
            vec![TableProviderFilterPushDown::Unsupported]
        );
    }

    #[derive(Debug)]
    struct ColumnsSeen {
        whole_rows: bool,
        columns: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl SourceSideOutput for ColumnsSeen {
        async fn process(&self, batch: &RecordBatch) -> Result<HashMap<String, String>> {
            let fields = batch.schema().fields().clone();
            *self.columns.lock().unwrap() = fields.iter().map(|f| f.name().clone()).collect();
            Ok(HashMap::new())
        }

        fn needs_whole_rows(&self) -> bool {
            self.whole_rows
        }
    }

    /// The readers of a source don't decide which of its rows and columns a side
    /// output gets, and still get what they asked for.
    #[tokio::test]
    async fn a_side_output_gets_whole_rows_whatever_the_reader_selects() {
        let all = ["a", "b", "c"];
        for (requested, columns) in [
            (None, &all[..]),
            (Some(vec![2]), &["c"][..]),
            (Some(vec![0, 1, 2]), &all[..]),
            (Some(vec![]), &[][..]),
        ] {
            for whole_rows in [true, false] {
                let inner = Pushdown::new();
                let source =
                    WrappingSourceTableProvider::new(inner.clone(), "src".to_string(), None, None);
                let side_output = Arc::new(ColumnsSeen {
                    whole_rows,
                    columns: Mutex::default(),
                });
                source.add_side_output(side_output.clone());

                let pushdown = source.supports_filters_pushdown(&[&lit(true)]).unwrap();
                let ctx = SessionContext::new();
                let plan = source
                    .scan(&ctx.state(), requested.as_ref(), &[], Some(1))
                    .await
                    .unwrap();
                let batches = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx())
                    .await
                    .unwrap();

                let names = |schema: SchemaRef| -> Vec<String> {
                    schema.fields().iter().map(|f| f.name().clone()).collect()
                };
                assert_eq!(names(plan.schema()), columns);
                assert_eq!(names(batches[0].schema()), columns);
                let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
                assert_eq!(rows, 2, "a memory table ignores the limit");
                let (scans, seen) = (
                    inner.scans.lock().unwrap().clone(),
                    side_output.columns.lock().unwrap().clone(),
                );
                if whole_rows {
                    assert_eq!(pushdown, [TableProviderFilterPushDown::Unsupported]);
                    assert_eq!(scans, [(None, None)]);
                    assert_eq!(seen, all);
                } else {
                    assert_eq!(pushdown, [TableProviderFilterPushDown::Inexact]);
                    assert_eq!(scans, [(requested.clone(), Some(1))]);
                    assert_eq!(seen, columns);
                }
            }
        }
    }

    #[derive(Debug)]
    struct CountingSideOutput {
        rows_seen: AtomicUsize,
        placement: SideOutputPlacement,
    }

    impl CountingSideOutput {
        fn new(placement: SideOutputPlacement) -> Arc<Self> {
            Arc::new(Self {
                rows_seen: AtomicUsize::new(0),
                placement,
            })
        }

        fn rows_seen(&self) -> usize {
            self.rows_seen.load(Ordering::Relaxed)
        }
    }

    #[async_trait]
    impl SourceSideOutput for CountingSideOutput {
        async fn process(&self, batch: &RecordBatch) -> Result<HashMap<String, String>> {
            self.rows_seen
                .fetch_add(batch.num_rows(), Ordering::Relaxed);
            Ok(HashMap::new())
        }

        fn placement(&self) -> SideOutputPlacement {
            self.placement
        }
    }

    /// One counting side output per placement.
    fn side_outputs_on_both_sides() -> Vec<Arc<dyn SourceSideOutput>> {
        vec![
            CountingSideOutput::new(SideOutputPlacement::BeforeSourceFilter),
            CountingSideOutput::new(SideOutputPlacement::AfterSourceFilter),
        ]
    }

    /// The plan under a source's `SourceOutput` wrapper, asserted to be on top.
    fn below_output_counter(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let output_counter = plan
            .downcast_ref::<WrappingExec>()
            .expect("top-level plan is the source output counter");
        assert_eq!(output_counter.role, WrappingRole::SourceOutput);
        output_counter.inner.clone()
    }

    fn assert_side_output_exec(plan: &Arc<dyn ExecutionPlan>, position: &str) {
        assert!(
            plan.downcast_ref::<SideOutputExec>().is_some(),
            "Expected {position} to be SideOutputExec, got: {}",
            plan.name()
        );
    }

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("block_number", DataType::Int64, false),
            Field::new("block_timestamp", DataType::Int64, false),
            Field::new("active", DataType::Boolean, false),
        ]))
    }

    fn test_batch() -> RecordBatch {
        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
                Arc::new(Int64Array::from(vec![1000, 2000, 3000, 4000, 5000])),
                Arc::new(BooleanArray::from(vec![true, false, true, false, true])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_wrap_with_side_outputs_sees_through_scan_projection() {
        use crate::operators::projection::StreamingProjectionExec;
        use datafusion::physical_plan::projection::ProjectionExec;

        let schema = test_schema();
        let mem_table = MemTable::try_new(schema.clone(), vec![vec![test_batch()]]).unwrap();
        let ctx = SessionContext::new();
        let state = ctx.state();

        let source_exec =
            futures::executor::block_on(mem_table.scan(&state, None, &[], None)).unwrap();

        let predicate: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
            Arc::new(Column::new("active", 2));
        let filter = FilterExec::try_new(predicate, source_exec.clone()).unwrap();
        let streaming_filter =
            Arc::new(StreamingFilterExec::from_original(filter).unwrap()) as Arc<dyn ExecutionPlan>;

        // Scan projection re-applied above the source filter (as the Kafka
        // source does when the engine pushes a projection down).
        let first_col = schema.field(0).name().clone();
        let col_expr: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
            Arc::new(Column::new(&first_col, 0));
        let projection =
            ProjectionExec::try_new(vec![(col_expr, first_col)], streaming_filter).unwrap();
        let streaming_projection =
            Arc::new(StreamingProjectionExec::from_original(projection).unwrap())
                as Arc<dyn ExecutionPlan>;

        let result = WrappingSourceTableProvider::wrap_with_side_outputs(
            streaming_projection,
            "test_source",
            side_outputs_on_both_sides(),
            None,
            Some("test_source".to_string()),
            false,
            None,
        );

        // The source's output counter sits on top, above its filter.
        let result = below_output_counter(&result);

        // Order must be projection -> side outputs after the filter -> filter
        // -> side outputs before the filter -> wrapper -> source, so side
        // outputs placed before the filter / event-time observe every
        // pre-filter row (R7), and the others see every column of the rows
        // the filter keeps. Both rebuilt nodes must keep the source-owned
        // topology-boundary mark.
        let rebuilt_proj = result
            .downcast_ref::<StreamingProjectionExec>()
            .unwrap_or_else(|| {
                panic!(
                    "Expected top-level plan to be StreamingProjectionExec, got: {}",
                    result.name()
                )
            });
        assert!(
            rebuilt_proj.is_source_owned(),
            "rebuilt source projection must stay a topology boundary"
        );
        let proj_children = result.children();
        assert_eq!(proj_children.len(), 1);
        assert_side_output_exec(proj_children[0], "projection's child");
        let after_children = proj_children[0].children();
        let rebuilt_filter = after_children[0]
            .downcast_ref::<StreamingFilterExec>()
            .unwrap_or_else(|| {
                panic!(
                    "Expected side outputs' child to be StreamingFilterExec, got: {}",
                    after_children[0].name()
                )
            });
        assert!(
            rebuilt_filter.is_source_owned(),
            "rebuilt source filter must stay a topology boundary after with_new_children"
        );
        let filter_children = after_children[0].children();
        assert_eq!(filter_children.len(), 1);
        assert_side_output_exec(filter_children[0], "filter's child");
        let before_children = filter_children[0].children();
        assert!(
            before_children[0].downcast_ref::<WrappingExec>().is_some(),
            "Expected side outputs' child to be WrappingExec, got: {}",
            before_children[0].name()
        );
    }

    #[test]
    fn test_wrap_with_side_outputs_reorders_plan() {
        let schema = test_schema();
        let mem_table = MemTable::try_new(schema.clone(), vec![vec![test_batch()]]).unwrap();
        let ctx = SessionContext::new();
        let state = ctx.state();

        let source_exec =
            futures::executor::block_on(mem_table.scan(&state, None, &[], None)).unwrap();

        let predicate: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
            Arc::new(Column::new("active", 2));
        let filter = FilterExec::try_new(predicate, source_exec.clone()).unwrap();
        let streaming_filter =
            Arc::new(StreamingFilterExec::from_original(filter).unwrap()) as Arc<dyn ExecutionPlan>;

        let result = WrappingSourceTableProvider::wrap_with_side_outputs(
            streaming_filter,
            "test_source",
            side_outputs_on_both_sides(),
            None,
            Some("test_source".to_string()),
            false,
            None,
        );

        // The source's output counter sits on top, above its filter.
        let result = below_output_counter(&result);

        // Side outputs placed after the filter are on top
        assert_side_output_exec(&result, "top-level plan");

        // Then the filter
        let after_children = result.children();
        let rebuilt_filter = after_children[0]
            .downcast_ref::<StreamingFilterExec>()
            .unwrap_or_else(|| {
                panic!(
                    "Expected side outputs' child to be StreamingFilterExec, got: {}",
                    after_children[0].name()
                )
            });
        assert!(
            rebuilt_filter.is_source_owned(),
            "wrap reconstruction must keep the source-owned topology boundary"
        );

        // Its child should be the side outputs placed before the filter, over
        // the WrappingExec
        let filter_children = after_children[0].children();
        assert_eq!(filter_children.len(), 1);
        assert_side_output_exec(filter_children[0], "filter's child");
        let before_children = filter_children[0].children();
        assert!(
            before_children[0].downcast_ref::<WrappingExec>().is_some(),
            "Expected side outputs' child to be WrappingExec, got: {}",
            before_children[0].name()
        );
    }

    #[test]
    fn test_wrap_without_filter_wraps_directly() {
        let schema = test_schema();
        let mem_table = MemTable::try_new(schema, vec![vec![test_batch()]]).unwrap();
        let ctx = SessionContext::new();
        let state = ctx.state();

        let source_exec =
            futures::executor::block_on(mem_table.scan(&state, None, &[], None)).unwrap();

        let result = WrappingSourceTableProvider::wrap_with_side_outputs(
            source_exec,
            "test_source",
            side_outputs_on_both_sides(),
            None,
            Some("test_source".to_string()),
            false,
            None,
        );

        // The source's output counter sits on top, above its filter.
        let result = below_output_counter(&result);

        // Without a filter, every side output runs directly above WrappingExec
        let side_output_exec = result.downcast_ref::<SideOutputExec>().unwrap_or_else(|| {
            panic!(
                "Expected top-level plan to be SideOutputExec, got: {}",
                result.name()
            )
        });
        assert_eq!(side_output_exec.side_outputs.len(), 2);
        assert!(
            result.children()[0]
                .downcast_ref::<WrappingExec>()
                .is_some(),
            "Expected side outputs' child to be WrappingExec, got: {}",
            result.children()[0].name()
        );
    }

    #[tokio::test]
    async fn test_side_outputs_see_the_rows_on_their_side_of_the_filter() {
        let schema = test_schema();
        let mem_table = MemTable::try_new(schema.clone(), vec![vec![test_batch()]]).unwrap();
        let ctx = SessionContext::new();
        let state = ctx.state();

        let source_exec = mem_table.scan(&state, None, &[], None).await.unwrap();

        let predicate: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
            Arc::new(Column::new("active", 2));
        let filter = FilterExec::try_new(predicate, source_exec.clone()).unwrap();
        let streaming_filter =
            Arc::new(StreamingFilterExec::from_original(filter).unwrap()) as Arc<dyn ExecutionPlan>;

        let before = CountingSideOutput::new(SideOutputPlacement::BeforeSourceFilter);
        let after = CountingSideOutput::new(SideOutputPlacement::AfterSourceFilter);

        let plan = WrappingSourceTableProvider::wrap_with_side_outputs(
            streaming_filter,
            "test_source",
            vec![before.clone(), after.clone()],
            None,
            Some("test_source".to_string()),
            false,
            None,
        );

        let task_ctx = Arc::new(TaskContext::default());
        let mut stream = plan.execute(0, task_ctx).unwrap();
        let mut filtered_rows = 0;
        while let Some(batch_result) = stream.next().await {
            let batch = batch_result.unwrap();
            filtered_rows += batch.num_rows();
        }

        // The filter keeps rows where active=true (rows 0, 2, 4) → 3 rows downstream
        assert_eq!(filtered_rows, 3, "Downstream should see 3 filtered rows");

        // Side output should have seen all 5 rows (before filter)
        assert_eq!(
            before.rows_seen(),
            5,
            "Side output should see all 5 rows before filtering"
        );
        assert_eq!(
            after.rows_seen(),
            3,
            "Side output placed after the filter should see the 3 rows it keeps"
        );
    }

    /// Returns `key` → the number of batches it processed before.
    #[derive(Debug)]
    struct Stamper {
        key: &'static str,
        processed: AtomicUsize,
    }

    #[async_trait]
    impl SourceSideOutput for Stamper {
        async fn process(&self, _batch: &RecordBatch) -> Result<HashMap<String, String>> {
            let processed = self.processed.fetch_add(1, Ordering::Relaxed);
            Ok(HashMap::from([(
                self.key.to_string(),
                processed.to_string(),
            )]))
        }
    }

    #[tokio::test]
    async fn side_output_exec_adds_each_side_outputs_metadata_to_the_batch() {
        let mem_table =
            MemTable::try_new(test_schema(), vec![vec![test_batch(), test_batch()]]).unwrap();
        let source_exec = mem_table
            .scan(&SessionContext::new().state(), None, &[], None)
            .await
            .unwrap();
        let stampers: Vec<Arc<dyn SourceSideOutput>> = ["a", "b"]
            .into_iter()
            .map(|key| {
                Arc::new(Stamper {
                    key,
                    processed: AtomicUsize::new(0),
                }) as Arc<dyn SourceSideOutput>
            })
            .collect();
        let plan = with_side_outputs(source_exec, "test_source", stampers);

        let mut stream = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
        let mut yielded = Vec::new();
        while let Some(batch) = stream.next().await {
            let metadata = batch.unwrap().schema_ref().metadata().clone();
            yielded.push((metadata["a"].clone(), metadata["b"].clone()));
        }

        assert_eq!(
            yielded,
            [("0", "0"), ("1", "1")].map(|(a, b)| (a.to_string(), b.to_string()))
        );
    }

    // ------------------------------------------------------------------
    // Event-time instrumentation propagation tests (Unit 4)
    // ------------------------------------------------------------------

    use crate::topology::{EventTimeConfig, EventTimeUnit, Telemetry};

    fn telemetry_event_time_seconds(column: &str) -> Telemetry {
        Telemetry {
            event_time: Some(EventTimeConfig {
                column: column.to_string(),
                unit: Some(EventTimeUnit::Seconds),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn from_telemetry_returns_some_when_event_time_set() {
        let tel = telemetry_event_time_seconds("block_timestamp");
        let inst = EventTimeInstrumentation::from_telemetry(Some(&tel))
            .expect("instrumentation should be built when event_time is set");
        assert_eq!(inst.reader.column_name(), "block_timestamp");
        // Watermark starts in its initial unobserved state.
        assert!(inst.watermark_state.lock().unwrap().is_none());
    }

    #[test]
    fn from_telemetry_returns_none_when_absent() {
        assert!(EventTimeInstrumentation::from_telemetry(None).is_none());
    }

    #[test]
    fn from_telemetry_returns_none_when_event_time_absent() {
        // Telemetry present but no event_time nested under it — no
        // instrumentation should be built.
        let tel = Telemetry::default();
        assert!(EventTimeInstrumentation::from_telemetry(Some(&tel)).is_none());
    }

    #[test]
    fn wrapping_node_carries_per_instance_telemetry() {
        // Telemetry lives on `WrappingNode` itself (no global registry).
        // Two nodes sharing a `reference_name` must still carry distinct
        // telemetry configs — the property that a process-global registry
        // keyed by `reference_name` could not provide.
        let ts_a = telemetry_event_time_seconds("block_timestamp");
        let ts_b = telemetry_event_time_seconds("observed_at");

        let schema = test_schema();
        let mem_table = MemTable::try_new(schema.clone(), vec![vec![test_batch()]]).unwrap();
        let ctx = SessionContext::new();
        let scan = futures::executor::block_on(mem_table.scan(&ctx.state(), None, &[], None))
            .expect("scan should succeed");
        let dummy_input = LogicalPlan::EmptyRelation(datafusion::logical_expr::EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                datafusion::common::DFSchema::try_from(scan.schema().as_ref().clone()).unwrap(),
            ),
        });

        let node_a = WrappingNode::new(dummy_input.clone(), "shared_ref".to_string(), Some(ts_a));
        let node_b = WrappingNode::new(dummy_input, "shared_ref".to_string(), Some(ts_b));

        assert_eq!(
            node_a
                .telemetry
                .as_ref()
                .and_then(Telemetry::event_time)
                .map(|e| e.column.as_str()),
            Some("block_timestamp"),
        );
        assert_eq!(
            node_b
                .telemetry
                .as_ref()
                .and_then(Telemetry::event_time)
                .map(|e| e.column.as_str()),
            Some("observed_at"),
        );

        // `with_exprs_and_inputs` is DataFusion's node-rebuild hook. Dropping
        // the telemetry.clone() line there would silently lose the config
        // every time the optimizer reconstructs the node.
        let rebuilt = UserDefinedLogicalNodeCore::with_exprs_and_inputs(&node_a, vec![], vec![])
            .expect("rebuild should succeed");
        assert_eq!(
            rebuilt
                .telemetry
                .as_ref()
                .and_then(Telemetry::event_time)
                .map(|e| e.column.as_str()),
            Some("block_timestamp"),
            "telemetry must round-trip through with_exprs_and_inputs",
        );
    }

    mod delivery_stamps {
        use super::*;
        use crate::dynamic_table::DynamicTableRegistry;
        use crate::session::SessionManager;
        use crate::table::read::latest_mark_stamps;
        use crate::table::side_output::TableSideOutput;
        use crate::table::testing::store;
        use crate::table::{Mark, VersionRetention};
        use crate::telemetry::delivery::{Tokens, tokens};
        use arrow::array::{ArrayRef, AsArray};
        use arrow::datatypes::Int64Type;
        use datafusion::catalog::streaming::StreamingTable;
        use datafusion::datasource::empty::EmptyTable;
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{binary, col, lit};
        use datafusion::physical_plan::filter::FilterExec;
        use datafusion::physical_plan::streaming::PartitionStream;

        #[derive(Debug)]
        struct Live(RecordBatch);
        impl PartitionStream for Live {
            fn schema(&self) -> &SchemaRef {
                self.0.schema_ref()
            }
            fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
                Box::pin(RecordBatchStreamAdapter::new(
                    self.0.schema(),
                    futures::stream::iter([Ok(self.0.clone())]),
                ))
            }
        }

        /// `id` and `block_timestamp` seconds.
        fn blocks(seconds: &[i64]) -> RecordBatch {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("block_timestamp", DataType::Int64, true),
            ]));
            let ids: Vec<i64> = (0..seconds.len() as i64).collect();
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Int64Array::from(seconds.to_vec())),
                ],
            )
            .unwrap()
        }

        fn live_table(batch: RecordBatch) -> Arc<dyn TableProvider> {
            Arc::new(
                StreamingTable::try_new(batch.schema(), vec![Arc::new(Live(batch))])
                    .unwrap()
                    .with_infinite_table(true),
            )
        }

        async fn run(plan: Arc<dyn ExecutionPlan>) -> Vec<RecordBatch> {
            let ctx = SessionContext::new();
            datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .unwrap()
        }

        async fn scan(
            provider: Arc<dyn TableProvider>,
            projection: Option<Vec<usize>>,
        ) -> Arc<dyn ExecutionPlan> {
            let telemetry = telemetry_event_time_seconds("block_timestamp");
            let wrapped = WrappingSourceTableProvider::new(
                provider,
                "app::blocks".into(),
                None,
                Some(&telemetry),
            );
            let ctx = SessionContext::new();
            wrapped
                .scan(&ctx.state(), projection.as_ref(), &[], None)
                .await
                .unwrap()
        }

        fn delivered(batches: &[RecordBatch]) -> Vec<Option<Tokens>> {
            batches
                .iter()
                .map(|b| tokens(b.schema().metadata()))
                .collect()
        }

        #[tokio::test]
        async fn live_scan_stamps_its_newest_event_time() {
            let batches = run(scan(live_table(blocks(&[3, 9, 5])), None).await).await;
            assert_eq!(
                delivered(&batches),
                vec![Some(Tokens::from([("app::blocks".to_string(), 9_000)]))]
            );
        }

        #[tokio::test]
        async fn projected_away_event_time_still_stamps() {
            // `SELECT id FROM blocks`: the scan reads the timestamp for the stamp
            // and still returns only `id`.
            let plan = scan(live_table(blocks(&[3, 9, 5])), Some(vec![0])).await;
            assert_eq!(plan.schema().fields().len(), 1);
            let batches = run(plan).await;
            assert_eq!(batches[0].num_columns(), 1);
            assert_eq!(batches[0].schema().field(0).name(), "id");
            assert_eq!(
                delivered(&batches),
                vec![Some(Tokens::from([("app::blocks".to_string(), 9_000)]))]
            );
        }

        /// A provider that ignores the pushed projection and scans every column.
        #[derive(Debug)]
        struct IgnoresProjection(Arc<dyn TableProvider>);

        #[async_trait]
        impl TableProvider for IgnoresProjection {
            fn schema(&self) -> SchemaRef {
                self.0.schema()
            }
            fn table_type(&self) -> TableType {
                self.0.table_type()
            }
            async fn scan(
                &self,
                state: &dyn Session,
                _projection: Option<&Vec<usize>>,
                filters: &[Expr],
                limit: Option<usize>,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                self.0.scan(state, None, filters, limit).await
            }
        }

        #[tokio::test]
        async fn projection_is_restored_by_name_when_the_provider_ignores_it() {
            // `[block_timestamp, id]`, queried as `SELECT id`.
            let batch = blocks(&[3, 9, 5]);
            let reordered = batch.project(&[1, 0]).unwrap();
            let provider = Arc::new(IgnoresProjection(live_table(reordered)));
            let plan = scan(provider, Some(vec![1])).await;
            let expected = batch.project(&[0]).unwrap();
            assert_eq!(plan.schema().fields(), expected.schema().fields());
            let batches = run(plan).await;
            assert_eq!(batches[0].schema().fields(), expected.schema().fields());
            assert_eq!(batches[0].columns(), expected.columns());
            assert_eq!(
                delivered(&batches),
                vec![Some(Tokens::from([("app::blocks".to_string(), 9_000)]))]
            );
        }

        /// Records the projection the wrapper pushes down.
        #[derive(Debug)]
        struct RecordsProjection(Arc<dyn TableProvider>, Mutex<Option<Vec<usize>>>);

        #[async_trait]
        impl TableProvider for RecordsProjection {
            fn schema(&self) -> SchemaRef {
                self.0.schema()
            }
            fn table_type(&self) -> TableType {
                self.0.table_type()
            }
            async fn scan(
                &self,
                state: &dyn Session,
                projection: Option<&Vec<usize>>,
                filters: &[Expr],
                limit: Option<usize>,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                *self.1.lock().unwrap() = projection.cloned();
                self.0.scan(state, projection, filters, limit).await
            }
        }

        #[tokio::test]
        async fn event_time_keeps_schema_order_ahead_of_synthesized_columns() {
            // `[id, block_timestamp, _gs_op]`, queried as `SELECT id, _gs_op`.
            let base = blocks(&[3, 9, 5]);
            let schema = Arc::new(Schema::new(vec![
                base.schema().field(0).clone(),
                base.schema().field(1).clone(),
                Field::new("_gs_op", DataType::Utf8, false),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    base.column(0).clone(),
                    base.column(1).clone(),
                    Arc::new(datafusion::arrow::array::StringArray::from(vec![
                        "c", "c", "u",
                    ])),
                ],
            )
            .unwrap();
            let provider = Arc::new(RecordsProjection(
                live_table(batch.clone()),
                Mutex::new(None),
            ));
            let plan = scan(provider.clone(), Some(vec![0, 2])).await;
            assert_eq!(*provider.1.lock().unwrap(), Some(vec![0, 1, 2]));

            // Telemetry leaves the output exactly as the requested projection.
            let expected = batch.project(&[0, 2]).unwrap();
            assert_eq!(plan.schema().fields(), expected.schema().fields());
            let batches = run(plan).await;
            assert_eq!(batches[0].schema().fields(), expected.schema().fields());
            assert_eq!(batches[0].columns(), expected.columns());
            assert_eq!(
                delivered(&batches),
                vec![Some(Tokens::from([("app::blocks".to_string(), 9_000)]))]
            );
            assert_eq!(projection_with(&[0, 1], 1), None);
        }

        #[tokio::test]
        async fn bounded_scan_stamps_nothing() {
            let batch = blocks(&[3, 9, 5]);
            let backfill = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
            let batches = run(scan(Arc::new(backfill), None).await).await;
            assert!(delivered(&batches).iter().all(Option::is_none));
        }

        async fn filtered(seconds: &[i64], max_seconds: i64, epoch: u64) -> Vec<RecordBatch> {
            filtered_into(Vec::new(), seconds, max_seconds, epoch).await
        }

        /// A live scan, whose batch carries the marker of `epoch`, under a
        /// source filter `block_timestamp < max_seconds`.
        async fn filtered_into(
            side_outputs: Vec<Arc<dyn SourceSideOutput>>,
            seconds: &[i64],
            max_seconds: i64,
            epoch: u64,
        ) -> Vec<RecordBatch> {
            let batch = blocks(seconds);
            let mut metadata = HashMap::new();
            crate::checkpoints::checkpoint_management::enrich_batch_metadata_with_checkpoints(
                &mut metadata,
                &[CheckpointMessage::Marker {
                    epoch: CheckpointEpoch(epoch),
                    created_at_ms: 0,
                }],
            );
            let schema = Arc::new(batch.schema().as_ref().clone().with_metadata(metadata));
            let batch = batch.with_schema(schema.clone()).unwrap();
            let ctx = SessionContext::new();
            let live = live_table(batch)
                .scan(&ctx.state(), None, &[], None)
                .await
                .unwrap();
            let predicate = binary(
                col("block_timestamp", &schema).unwrap(),
                Operator::Lt,
                lit(max_seconds),
                &schema,
            )
            .unwrap();
            let filter: Arc<dyn ExecutionPlan> = Arc::new(
                StreamingFilterExec::from_original(FilterExec::try_new(predicate, live).unwrap())
                    .unwrap(),
            );
            let instrumentation = EventTimeInstrumentation::from_telemetry(Some(
                &telemetry_event_time_seconds("block_timestamp"),
            ));
            run(WrappingSourceTableProvider::wrap_with_side_outputs(
                filter,
                "app::blocks",
                side_outputs,
                instrumentation,
                None,
                false,
                None,
            ))
            .await
        }

        fn markers(batches: &[RecordBatch]) -> Vec<u64> {
            batches
                .iter()
                .flat_map(|b| extract_checkpoint_messages(b.schema().metadata()))
                .filter_map(|m| match m {
                    CheckpointMessage::Marker { epoch, .. } => Some(epoch.0),
                    _ => None,
                })
                .collect()
        }

        #[tokio::test]
        async fn source_filter_stamps_only_the_rows_it_keeps() {
            // The newest row is filtered out: the token is the newest row kept.
            let batches = filtered(&[5, 50, 9], 10, 7).await;
            assert_eq!(markers(&batches), vec![7]);
            assert_eq!(
                delivered(&batches),
                vec![Some(Tokens::from([("app::blocks".to_string(), 9_000)]))]
            );
        }

        #[tokio::test]
        async fn a_table_stores_the_rows_a_source_filter_keeps_and_marks_their_batch() {
            let session = SessionManager::new(100, 10, DynamicTableRegistry::new(), 1).unwrap();
            let blocks_schema = blocks(&[]).schema();
            session
                .register_table("blocks", Arc::new(EmptyTable::new(blocks_schema)))
                .unwrap();
            let sql = "SELECT id, block_timestamp, 'i' AS _gs_op FROM blocks";
            let (plan, _) = session
                .create_supported_logical_plan(sql.to_string())
                .await
                .unwrap();
            let output_schema = plan.schema().inner();
            let retention = VersionRetention::Latest;
            let store = store("latest", output_schema, &["id"], None, retention).unwrap();
            store.start().await.unwrap();
            let table = store.table();
            let state = session.session_state();
            let side_output = TableSideOutput::try_new(Arc::new(store), &plan, &state).unwrap();

            let batches = filtered_into(vec![Arc::new(side_output)], &[5, 50, 9], 10, 7).await;

            assert_eq!(markers(&batches), vec![7]);
            assert_eq!(
                delivered(&batches),
                vec![Some(Tokens::from([("app::blocks".to_string(), 9_000)]))]
            );
            let marks = latest_mark_stamps([batches[0].schema().metadata()]).unwrap();
            let mark = marks.values().next().expect("the batch is marked");
            let mark = Mark(mark.parse().unwrap());
            let ids: ArrayRef = Arc::new(Int64Array::from(vec![0, 1, 2]));
            let stored = table.lookup(&[ids], "block_timestamp", Some(mark)).unwrap();
            let expected = Int64Array::from(vec![Some(5), None, Some(9)]);
            assert_eq!(stored.as_primitive::<Int64Type>(), &expected);
        }

        #[tokio::test]
        async fn source_filter_dropping_every_row_forwards_the_marker_without_a_token() {
            let batches = filtered(&[5, 50, 9], 1, 8).await;
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].num_rows(), 0);
            assert_eq!(markers(&batches), vec![8]);
            assert_eq!(delivered(&batches), vec![None]);
        }
    }

    #[test]
    fn with_new_children_propagates_event_time_state() {
        // Construct a WrappingExec with instrumentation, call with_new_children,
        // assert the resulting exec carries the same Arc<Mutex> for watermark
        // state (so optimizer reconstructions cannot start a fresh watermark).
        let schema = test_schema();
        let mem_table = MemTable::try_new(schema.clone(), vec![vec![test_batch()]]).unwrap();
        let ctx = SessionContext::new();
        let state = ctx.state();
        let source_exec =
            futures::executor::block_on(mem_table.scan(&state, None, &[], None)).unwrap();

        let inst = EventTimeInstrumentation::from_telemetry(Some(&telemetry_event_time_seconds(
            "block_timestamp",
        )))
        .unwrap();
        let original_watermark_arc = inst.watermark_state.clone();

        let original = Arc::new(WrappingExec::new(
            source_exec.clone(),
            "test_source".to_string(),
            Vec::new(),
            Some(inst),
        ));

        let rebuilt = original.with_new_children(vec![source_exec]).unwrap();
        let rebuilt_wrapping = rebuilt
            .downcast_ref::<WrappingExec>()
            .expect("with_new_children must return a WrappingExec");
        let rebuilt_inst = rebuilt_wrapping
            .event_time_instrumentation
            .as_ref()
            .expect("instrumentation must be propagated");

        assert!(
            Arc::ptr_eq(&rebuilt_inst.watermark_state, &original_watermark_arc),
            "watermark state Arc must be shared across reconstructions"
        );
    }

    #[test]
    fn wrap_with_side_outputs_propagates_event_time_through_filter() {
        // When a StreamingFilterExec is in play, the helper places a
        // WrappingExec under the filter and re-applies the filter on top.
        // Verify the inserted WrappingExec carries the instrumentation.
        let schema = test_schema();
        let mem_table = MemTable::try_new(schema.clone(), vec![vec![test_batch()]]).unwrap();
        let ctx = SessionContext::new();
        let state = ctx.state();
        let source_exec =
            futures::executor::block_on(mem_table.scan(&state, None, &[], None)).unwrap();

        let predicate: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
            Arc::new(Column::new("active", 2));
        let filter = FilterExec::try_new(predicate, source_exec.clone()).unwrap();
        let streaming_filter =
            Arc::new(StreamingFilterExec::from_original(filter).unwrap()) as Arc<dyn ExecutionPlan>;

        let inst = EventTimeInstrumentation::from_telemetry(Some(&telemetry_event_time_seconds(
            "block_timestamp",
        )))
        .unwrap();
        let watermark_arc = inst.watermark_state.clone();

        let result = WrappingSourceTableProvider::wrap_with_side_outputs(
            streaming_filter,
            "test_source",
            Vec::new(),
            Some(inst),
            Some("test_source".to_string()),
            false,
            None,
        );

        // result is StreamingFilterExec → child is WrappingExec with our instrumentation.
        let filter_children = result.children();
        let wrapping = filter_children[0]
            .downcast_ref::<WrappingExec>()
            .expect("expected WrappingExec under filter");
        let inst = wrapping
            .event_time_instrumentation
            .as_ref()
            .expect("instrumentation must be carried through wrap helper");
        assert!(Arc::ptr_eq(&inst.watermark_state, &watermark_arc));
    }

    #[test]
    fn emit_event_time_metrics_no_op_on_empty_batch_path() {
        // emit_event_time_metrics is guarded behind `batch.num_rows() > 0` in
        // execute(); calling it with an empty values path (zero-row source)
        // must not panic. Exercise the no-rows guard by constructing an
        // empty batch and verifying the reader returns an empty vec rather
        // than failing.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "block_timestamp",
            DataType::Int64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(Vec::<i64>::new()))])
                .unwrap();
        let inst = EventTimeInstrumentation::from_telemetry(Some(&telemetry_event_time_seconds(
            "block_timestamp",
        )))
        .unwrap();
        // Reader on its own returns Ok(empty vec); the execute() guard
        // prevents emit_event_time_metrics from even being called for empty
        // batches, but the underlying reader must also be safe.
        assert_eq!(inst.reader.read_batch(&batch).unwrap().len(), 0);
    }

    #[test]
    fn emit_event_time_metrics_misconfigured_column_gates_warning_after_first_batch() {
        // Misconfigured column name → `reader.read_batch` returns
        // `ColumnMissing`, which flips `read_error_logged` to `true` on the
        // first call so subsequent batches stay silent instead of burning a
        // warn-log per batch.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "some_other_column",
            DataType::Int64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1i64]))]).unwrap();
        let inst = EventTimeInstrumentation::from_telemetry(Some(&telemetry_event_time_seconds(
            "missing_column",
        )))
        .unwrap();
        assert!(!inst.read_error_logged.load(Ordering::Relaxed));

        // `get_metrics_recorder()` returns a no-op recorder fallback when
        // the global instance isn't initialized — adequate for exercising
        // the error-path gate. We don't assert on recorded metrics here,
        // only on the log-once boolean.
        let recorder = get_metrics_recorder();
        emit_event_time_metrics(&inst, &batch, "test_source", recorder.as_ref());
        assert!(
            inst.read_error_logged.load(Ordering::Relaxed),
            "first misconfigured batch must flip the log-once gate"
        );

        // A second call must be a no-op on the gate — the boolean stays
        // `true` and the warn-log path is skipped.
        emit_event_time_metrics(&inst, &batch, "test_source", recorder.as_ref());
        assert!(inst.read_error_logged.load(Ordering::Relaxed));
    }

    /// Drives a `WrappingExec` with a slow consumer so the yield->resume span
    /// exceeds a millisecond and the `node_wait{state="blocked"}` path runs;
    /// guards that the instrumented loop still delivers every row without
    /// panicking or hanging. Uses an *unregistered* node id so it doesn't mutate
    /// the global recorder (the emission returns early at the metadata lookup;
    /// counter-registry dispatch is covered by `node_wait_counter_is_registered`).
    #[tokio::test]
    async fn wrapping_exec_streams_all_rows_under_slow_consumer() {
        let schema = test_schema();
        // Three batches in a single partition → multiple yield/resume cycles.
        let mem_table = MemTable::try_new(
            schema.clone(),
            vec![vec![test_batch(), test_batch(), test_batch()]],
        )
        .unwrap();
        let ctx = SessionContext::new();
        let state = ctx.state();
        let source_exec = mem_table.scan(&state, None, &[], None).await.unwrap();

        let wrapping = Arc::new(WrappingExec::new(
            source_exec,
            "bp_unregistered_node".to_string(),
            vec![],
            None,
        ));

        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();

        let mut total_rows = 0usize;
        while let Some(batch) = stream.next().await {
            let batch = batch.expect("batch must be Ok");
            total_rows += batch.num_rows();
            // Slow consumer: force >1ms of backpressure before the next poll.
            tokio::time::sleep(Duration::from_millis(3)).await;
        }

        assert_eq!(
            total_rows,
            test_batch().num_rows() * 3,
            "all rows must flow through the instrumented loop"
        );
    }

    /// The `BackpressureRole` builders set the expected role, and
    /// `with_new_children` carries it across reconstruction (so a post-attribution
    /// optimizer rewrite can't drop the stamp).
    #[test]
    fn backpressure_role_builders_and_with_new_children_preserve_role() {
        use datafusion::physical_plan::empty::EmptyExec;
        let leaf: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(test_schema()));

        let base = WrappingExec::new(leaf, "app::node".to_string(), vec![], None);
        assert_eq!(base.backpressure_role(), &BackpressureRole::Unattributed);

        let edge = base.clone().with_downstream_id("consumer".to_string());
        assert_eq!(
            edge.backpressure_role(),
            &BackpressureRole::Edge("consumer".to_string())
        );

        let suppressed = base.suppress_backpressure();
        assert_eq!(
            suppressed.backpressure_role(),
            &BackpressureRole::FanOutProducer
        );

        // with_new_children must carry the role across reconstruction.
        let edge_arc: Arc<dyn ExecutionPlan> = Arc::new(edge);
        let children: Vec<Arc<dyn ExecutionPlan>> =
            edge_arc.children().into_iter().cloned().collect();
        let rebuilt = edge_arc.with_new_children(children).unwrap();
        let rebuilt_we = rebuilt
            .downcast_ref::<WrappingExec>()
            .expect("rebuilt node must still be a WrappingExec");
        assert_eq!(
            rebuilt_we.backpressure_role(),
            &BackpressureRole::Edge("consumer".to_string())
        );
    }

    /// A test-only source that delays before yielding each input batch, so the
    /// `WrappingExec`'s `data.next().await` genuinely blocks on upstream — the
    /// condition that produces `node_wait{state="starved"}`. Delegates schema
    /// and plan properties to a wrapped `inner` (a `MemTable` scan) so we don't
    /// have to hand-build `PlanProperties`.
    #[derive(Debug)]
    struct SlowInputExec {
        inner: Arc<dyn ExecutionPlan>,
        per_batch_delay: Duration,
    }

    impl DisplayAs for SlowInputExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "SlowInputExec")
        }
    }

    impl ExecutionPlan for SlowInputExec {
        fn name(&self) -> &str {
            "SlowInputExec"
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            self.inner.properties()
        }
        fn schema(&self) -> SchemaRef {
            self.inner.schema()
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.inner]
        }
        fn with_new_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(SlowInputExec {
                inner: children.swap_remove(0),
                per_batch_delay: self.per_batch_delay,
            }))
        }
        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let mut input = self.inner.execute(partition, context)?;
            let delay = self.per_batch_delay;
            let schema = self.schema();
            let stream = async_stream::stream! {
                loop {
                    // The sleep happens inside the poll the WrappingExec awaits,
                    // so it is measured as time waiting on upstream input.
                    tokio::time::sleep(delay).await;
                    match input.next().await {
                        Some(batch) => yield batch,
                        None => break,
                    }
                }
            };
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
        }
    }

    /// A test-only task-decoupled operator: claims the wrapper's
    /// `TaskWaitMeter`, takes one input batch, works for `work`, then fails.
    #[derive(Debug)]
    struct WorkThenFailExec {
        inner: Arc<dyn ExecutionPlan>,
        work: Duration,
    }

    impl DisplayAs for WorkThenFailExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "WorkThenFailExec")
        }
    }

    impl ExecutionPlan for WorkThenFailExec {
        fn name(&self) -> &str {
            "WorkThenFailExec"
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            self.inner.properties()
        }
        fn schema(&self) -> SchemaRef {
            self.inner.schema()
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.inner]
        }
        fn with_new_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(WorkThenFailExec {
                inner: children.swap_remove(0),
                work: self.work,
            }))
        }
        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let task_wait = TaskWaitMeter::claim(&context);
            let mut input = self.inner.execute(partition, context)?;
            let work = self.work;
            let schema = self.schema();
            let stream = async_stream::stream! {
                let _ = task_wait.next(&mut input).await;
                tokio::time::sleep(work).await;
                yield Err(DataFusionError::Execution("work failed".to_string()));
            };
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
        }
    }

    /// Task work that ends in an error is still the node's work: it is
    /// `busy`. A terminal poll delivers no batch, so it adds no
    /// `elapsed_compute` sample.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn task_work_before_a_terminal_error_is_reported_as_busy() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "work_then_fail_busy";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        let mem_table = MemTable::try_new(schema, vec![vec![test_batch()]]).unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let wrapping = Arc::new(WrappingExec::new(
            Arc::new(WorkThenFailExec {
                inner: source_exec,
                work: Duration::from_millis(30),
            }),
            node_id.to_string(),
            vec![],
            None,
        ));

        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        assert!(stream.next().await.expect("one item").is_err());
        assert!(stream.next().await.is_none());

        let busy = test_support::node_wait_ms(node_id, "busy", None);
        let elapsed_compute = test_support::elapsed_compute_ms(node_id);
        assert!(
            busy >= 20,
            "30ms of task work before the error must be busy, got {busy}ms"
        );
        assert_eq!(
            elapsed_compute, 0,
            "a terminal poll belongs to no batch, got {elapsed_compute}ms"
        );
    }

    /// A filtered source's `node_wait` states are measured by its `SourceInput`
    /// wrapper, so only that wrapper emits `blocked`; the `SourceOutput` wrapper
    /// above the filter emits none, or the source's blocked would count twice.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn only_source_input_wrapper_records_blocked() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        for (role, node_id, expect_blocked) in [
            (
                WrappingRole::SourceInput {
                    input_rows_id: None,
                },
                "blocked_source_input",
                true,
            ),
            (WrappingRole::SourceOutput, "blocked_source_output", false),
        ] {
            test_support::init_recorder_with_node(node_id);
            let mem_table = MemTable::try_new(
                test_schema(),
                vec![vec![test_batch(), test_batch(), test_batch()]],
            )
            .unwrap();
            let ctx = SessionContext::new();
            let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
            let wrapping = Arc::new(
                WrappingExec::new(source_exec, node_id.to_string(), vec![], None)
                    .with_role(role.clone()),
            );
            let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
            while let Some(batch) = stream.next().await {
                batch.expect("batch must be Ok");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let blocked = test_support::node_wait_ms(node_id, "blocked", Some(""));
            assert_eq!(
                blocked >= 10,
                expect_blocked,
                "{role:?} recorded blocked={blocked}ms"
            );
        }
    }

    /// A source's `SourceInput` wrapper records `first_batch` once, at its
    /// first batch with rows; later batches and other wrappers record none.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn source_records_first_batch_once() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        for (role, node_id, expected) in [
            (
                WrappingRole::SourceInput {
                    input_rows_id: None,
                },
                "first_batch_source_input",
                1,
            ),
            (WrappingRole::SourceOutput, "first_batch_source_output", 0),
            (WrappingRole::Node, "first_batch_node", 0),
        ] {
            test_support::init_recorder_with_node(node_id);
            let mem_table = MemTable::try_new(
                test_schema(),
                vec![vec![
                    RecordBatch::new_empty(test_schema()),
                    test_batch(),
                    test_batch(),
                    test_batch(),
                ]],
            )
            .unwrap();
            let ctx = SessionContext::new();
            let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
            let wrapping = Arc::new(
                WrappingExec::new(source_exec, node_id.to_string(), vec![], None)
                    .with_role(role.clone()),
            );
            let recorded =
                || test_support::startup_phase_samples(startup::FIRST_BATCH, Some(node_id));
            let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
            let empty = stream.next().await.unwrap().expect("batch must be Ok");
            assert_eq!(empty.num_rows(), 0);
            assert_eq!(
                recorded(),
                0,
                "{role:?}: an empty batch is not the first batch"
            );
            let first = stream.next().await.unwrap().expect("batch must be Ok");
            assert!(first.num_rows() > 0);
            assert_eq!(recorded(), expected, "{role:?}: first batch with rows");
            while let Some(batch) = stream.next().await {
                batch.expect("batch must be Ok");
            }
            assert_eq!(
                recorded(),
                expected,
                "{role:?}: later batches record nothing"
            );
        }
    }

    /// A filtered source has two wrappers: `SourceInput` below the filter and
    /// `SourceOutput` above it, both under the source's id. The `SourceOutput`
    /// wrapper's input wait is the `SourceInput` wrapper's wait plus the filter,
    /// so it must emit neither `starved` nor a folded input wait; otherwise the
    /// source's starved and elapsed_compute count the connector wait twice.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn source_output_wrapper_records_no_input_wait() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "source_output_no_wait";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        let mem_table = MemTable::try_new(
            schema.clone(),
            vec![vec![test_batch(), test_batch(), test_batch()]],
        )
        .unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let slow_input: Arc<dyn ExecutionPlan> = Arc::new(SlowInputExec {
            inner: source_exec,
            per_batch_delay: Duration::from_millis(10),
        });
        let predicate: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
            Arc::new(Column::new("active", 2));
        let filter = Arc::new(
            StreamingFilterExec::from_original(FilterExec::try_new(predicate, slow_input).unwrap())
                .unwrap(),
        ) as Arc<dyn ExecutionPlan>;

        let output_counter = Arc::new(
            WrappingExec::new(filter, node_id.to_string(), vec![], None)
                .with_role(WrappingRole::SourceOutput),
        );
        let mut stream = output_counter.execute(0, ctx.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            batch.expect("batch must be Ok");
        }

        assert_eq!(test_support::node_wait_ms(node_id, "starved", None), 0);
        // ~30ms of input wait would show here if folded; the filter's own
        // compute over three tiny batches stays far below that.
        let elapsed_compute = test_support::elapsed_compute_ms(node_id);
        assert!(
            elapsed_compute < 10,
            "SourceOutput folded its input wait into elapsed_compute: {elapsed_compute}ms"
        );
    }

    /// A filtered claiming source (Kafka) through the real wrapper pair: the
    /// source's task reports `starved`, `busy` and `blocked` once. The
    /// `SourceOutput` wrapper's meter stays unclaimed, so a starved gate that
    /// ignored its role would add its input wait as a second `starved`.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn filtered_claiming_source_measures_node_wait_once() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "filtered_claiming_source";
        test_support::init_recorder_with_node(node_id);

        let batches: Vec<RecordBatch> = std::iter::repeat_with(test_batch).take(4).collect();
        let mem_table = MemTable::try_new(test_schema(), vec![batches]).unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let source: Arc<dyn ExecutionPlan> = Arc::new(BufferedWorkExec {
            inner: Arc::new(SlowInputExec {
                inner: source_exec,
                per_batch_delay: Duration::from_millis(10),
            }),
            work: Duration::from_millis(10),
            capacity: 1,
        });
        let predicate: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
            Arc::new(Column::new("active", 2));
        let filter = Arc::new(
            StreamingFilterExec::from_original(FilterExec::try_new(predicate, source).unwrap())
                .unwrap(),
        );
        let plan = WrappingSourceTableProvider::wrap_with_side_outputs(
            filter,
            node_id,
            vec![],
            None,
            None,
            false,
            None,
        );

        let started = Instant::now();
        let mut stream = plan.execute(0, ctx.task_ctx()).unwrap();
        // The task fills the 1-slot channel before the first poll: blocked.
        tokio::time::sleep(Duration::from_millis(80)).await;
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }
        drop(stream);
        let elapsed = started.elapsed().as_millis() as u64;

        let starved = test_support::node_wait_ms(node_id, "starved", None);
        let busy = test_support::node_wait_ms(node_id, "busy", None);
        let blocked = test_support::node_wait_ms(node_id, "blocked", Some(""));
        assert!(starved >= 30, "4 x 10ms input waits, got {starved}ms");
        assert!(busy >= 30, "4 x 10ms task work, got {busy}ms");
        assert!(blocked >= 10, "send into a full channel, got {blocked}ms");
        // The task's states are disjoint spans of the run; a second emitter
        // under the source id pushes the sum past it.
        assert!(
            starved + busy + blocked <= elapsed,
            "starved {starved} + busy {busy} + blocked {blocked} > elapsed {elapsed}ms"
        );
    }

    /// Claims the meter like a task-decoupled operator (Kafka source,
    /// handler): a spawned task reads the input, works `work` per batch, and
    /// sends into a bounded channel the stream reads.
    #[derive(Debug)]
    struct BufferedWorkExec {
        inner: Arc<dyn ExecutionPlan>,
        work: Duration,
        capacity: usize,
    }

    impl DisplayAs for BufferedWorkExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "BufferedWorkExec")
        }
    }

    impl ExecutionPlan for BufferedWorkExec {
        fn name(&self) -> &str {
            "BufferedWorkExec"
        }
        fn properties(&self) -> &Arc<PlanProperties> {
            self.inner.properties()
        }
        fn schema(&self) -> SchemaRef {
            self.inner.schema()
        }
        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.inner]
        }
        fn with_new_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(BufferedWorkExec {
                inner: children.swap_remove(0),
                work: self.work,
                capacity: self.capacity,
            }))
        }
        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let task_wait = TaskWaitMeter::claim(&context);
            let mut input = self.inner.execute(partition, context)?;
            let work = self.work;
            let (tx, mut rx) = tokio::sync::mpsc::channel(self.capacity);
            // Stands in for the operator's own task; the test owns its lifetime.
            #[allow(clippy::disallowed_methods)]
            tokio::spawn(async move {
                while let Some(item) = task_wait.next(&mut input).await {
                    tokio::time::sleep(work).await;
                    if task_wait.send(tx.send(item)).await.is_err() {
                        break;
                    }
                }
            });
            let stream = async_stream::stream! {
                while let Some(item) = rx.recv().await {
                    yield item;
                }
            };
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema(),
                stream,
            )))
        }
    }

    /// A SQL transform without subtree metrics (`SELECT * FROM src`) has no
    /// compute to report, so its `elapsed_compute` is its poll time, as on
    /// `main`.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn a_sql_transform_without_subtree_metrics_records_poll_time() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "sql_without_subtree_metrics";
        test_support::init_recorder_with_sql_transform(node_id);

        let batches: Vec<RecordBatch> = std::iter::repeat_with(test_batch).take(3).collect();
        let mem_table = MemTable::try_new(test_schema(), vec![batches]).unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let slow_input: Arc<dyn ExecutionPlan> = Arc::new(SlowInputExec {
            inner: source_exec,
            per_batch_delay: Duration::from_millis(20),
        });
        assert!(slow_input.metrics().is_none());
        let wrapping = Arc::new(WrappingExec::new(
            slow_input,
            node_id.to_string(),
            vec![],
            None,
        ));

        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }

        let elapsed_compute = test_support::elapsed_compute_ms(node_id);
        assert_eq!(test_support::elapsed_compute_samples(node_id), 3);
        assert!(
            elapsed_compute >= 50,
            "3 x 20ms polls, got elapsed_compute {elapsed_compute}ms"
        );
    }

    /// A task operator's `blocked` is its wait to send into a full output
    /// channel. A slow downstream that never fills the channel holds nothing
    /// back, so the task's time is all `starved` and `busy`.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn a_task_operator_is_blocked_only_while_its_send_waits() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "task_blocked_is_send_wait";
        test_support::init_recorder_with_node(node_id);

        let batches: Vec<RecordBatch> = std::iter::repeat_with(test_batch).take(5).collect();
        let mem_table = MemTable::try_new(test_schema(), vec![batches]).unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let wrapping = Arc::new(
            WrappingExec::new(
                Arc::new(BufferedWorkExec {
                    inner: source_exec,
                    work: Duration::from_millis(20),
                    capacity: 16,
                }),
                node_id.to_string(),
                vec![],
                None,
            )
            .with_downstream_id("slow_sink".to_string()),
        );

        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            batch.unwrap();
            tokio::time::sleep(Duration::from_millis(30)).await;
        }

        let busy = test_support::node_wait_ms(node_id, "busy", None);
        let blocked = test_support::node_wait_ms(node_id, "blocked", Some("slow_sink"));
        assert!(busy >= 80, "5 x 20ms task work is busy, got {busy}ms");
        assert!(
            blocked < 10,
            "the 16-slot channel never filled, got blocked {blocked}ms"
        );
    }

    #[derive(Debug)]
    struct SlowSideOutput(Duration, SideOutputPlacement);

    impl SlowSideOutput {
        fn before_filter(work: Duration) -> Arc<dyn SourceSideOutput> {
            Arc::new(Self(work, SideOutputPlacement::BeforeSourceFilter))
        }
    }

    #[async_trait]
    impl SourceSideOutput for SlowSideOutput {
        async fn process(&self, _batch: &RecordBatch) -> Result<HashMap<String, String>> {
            tokio::time::sleep(self.0).await;
            Ok(HashMap::new())
        }

        fn placement(&self) -> SideOutputPlacement {
            self.1
        }
    }

    /// The node's own work on a batch (side outputs) keeps it from taking
    /// the next one, so a task operator's send waits. That wait is not the
    /// downstream's doing, so it is not the edge's `blocked`.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn a_task_operators_send_is_not_blocked_by_the_nodes_own_work() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "task_send_waits_on_side_outputs";
        test_support::init_recorder_with_node(node_id);

        let batches: Vec<RecordBatch> = std::iter::repeat_with(test_batch).take(5).collect();
        let mem_table = MemTable::try_new(test_schema(), vec![batches]).unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let wrapping = with_side_outputs(
            Arc::new(
                WrappingExec::new(
                    Arc::new(BufferedWorkExec {
                        inner: source_exec,
                        work: Duration::ZERO,
                        capacity: 1,
                    }),
                    node_id.to_string(),
                    vec![],
                    None,
                )
                .with_downstream_id("fast_sink".to_string()),
            ),
            node_id,
            vec![SlowSideOutput::before_filter(Duration::from_millis(50))],
        );

        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }

        let blocked = test_support::node_wait_ms(node_id, "blocked", Some("fast_sink"));
        assert!(
            blocked < 30,
            "the downstream polled at once; the send waited on side outputs, got blocked {blocked}ms"
        );
    }

    /// Outside a SQL transform, `elapsed_compute` keeps its `main` meaning:
    /// the wrapper's poll time per batch. A task operator that already
    /// buffered its output answers each poll at once, whatever its task's
    /// work, so the series must not carry that work.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn task_operator_elapsed_compute_is_the_wrapper_poll_time() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "buffered_task_poll_time";
        test_support::init_recorder_with_node(node_id);

        let batches: Vec<RecordBatch> = std::iter::repeat_with(test_batch).take(5).collect();
        let mem_table = MemTable::try_new(test_schema(), vec![batches]).unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let wrapping = Arc::new(WrappingExec::new(
            Arc::new(BufferedWorkExec {
                inner: source_exec,
                work: Duration::from_millis(20),
                capacity: 16,
            }),
            node_id.to_string(),
            vec![],
            None,
        ));

        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        // The task works through every batch before the first poll.
        tokio::time::sleep(Duration::from_millis(300)).await;
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }

        let busy = test_support::node_wait_ms(node_id, "busy", None);
        let elapsed_compute = test_support::elapsed_compute_ms(node_id);
        assert!(busy >= 80, "5 x 20ms task work is busy, got {busy}ms");
        assert!(
            elapsed_compute < 10,
            "every poll found a buffered batch, got elapsed_compute {elapsed_compute}ms"
        );
    }

    /// `WrappingExec::execute` must emit `node_wait{state="starved"}` when its
    /// input stream makes it wait on upstream. Drives a slow source (10ms per
    /// batch) under a fast consumer and reads the emitted counter back via the
    /// in-process collectable meter provider.
    // The std `TEST_LOCK` is intentionally held across await points to serialize
    // these tests against every other test that mutates the global recorder
    // singleton. Each `#[tokio::test]` runs on its own single-threaded runtime
    // and no task on that runtime ever contends this lock, so the usual
    // await-holding-lock starvation hazard does not apply.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn wrapping_exec_emits_starved_when_input_is_slow() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "starved_unit_source";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        // Three batches → three delayed input polls that each count as starvation.
        let mem_table = MemTable::try_new(
            schema.clone(),
            vec![vec![test_batch(), test_batch(), test_batch()]],
        )
        .unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();

        let slow_input: Arc<dyn ExecutionPlan> = Arc::new(SlowInputExec {
            inner: source_exec,
            per_batch_delay: Duration::from_millis(10),
        });

        let wrapping = Arc::new(WrappingExec::new(
            slow_input,
            node_id.to_string(),
            vec![],
            None,
        ));

        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        let mut total_rows = 0usize;
        // Fast consumer: no sleep, so backpressure stays ~0 and the wait we
        // observe is upstream starvation, not downstream blocking.
        while let Some(batch) = stream.next().await {
            total_rows += batch.expect("batch must be Ok").num_rows();
        }
        assert_eq!(
            total_rows,
            test_batch().num_rows() * 3,
            "all rows must flow through"
        );

        let starved = test_support::node_wait_ms(node_id, "starved", None);
        // ~30ms expected (3 × 10ms); assert well below that so scheduling
        // jitter on a loaded CI box can't flake it, but high enough to prove
        // real starvation was recorded rather than a stray sub-ms tick.
        assert!(
            starved >= 10,
            "expected starved >= 10ms for a 3×10ms slow source, got {starved}ms"
        );
    }

    /// A node that does not claim the task meter does its own work on each
    /// batch (telemetry, side outputs, live inspect) after its input wait
    /// ends and before it yields: that work is `busy`, so the triad covers
    /// the node's wall time.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn wrapper_work_on_a_batch_is_busy() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "wrapper_work_is_busy";
        test_support::init_recorder_with_node(node_id);
        let mem_table = MemTable::try_new(
            test_schema(),
            vec![vec![test_batch(), test_batch(), test_batch()]],
        )
        .unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let input_delay = Duration::from_millis(10);
        let slow_input: Arc<dyn ExecutionPlan> = Arc::new(SlowInputExec {
            inner: source_exec,
            per_batch_delay: input_delay,
        });
        let side_output_delay = Duration::from_millis(50);
        let wrapping = with_side_outputs(
            Arc::new(
                WrappingExec::new(slow_input, node_id.to_string(), vec![], None)
                    .with_downstream_id("down".to_string()),
            ),
            node_id,
            vec![SlowSideOutput::before_filter(side_output_delay)],
        );
        let start = std::time::Instant::now();
        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }
        drop(stream);
        let wall = start.elapsed().as_millis() as u64;
        let starved = test_support::node_wait_ms(node_id, "starved", None);
        let busy = test_support::node_wait_ms(node_id, "busy", None);
        let blocked = test_support::node_wait_ms(node_id, "blocked", Some("down"));

        let side_output_ms = 3 * side_output_delay.as_millis() as u64;
        assert!(
            busy >= side_output_ms,
            "busy {busy}ms must cover the side output work {side_output_ms}ms"
        );
        // The wait that ends in end-of-stream is teardown, never attributed;
        // the rest of the margin is scheduling outside any span.
        let attributed = starved + busy + blocked;
        let unattributed_limit = input_delay.as_millis() as u64 + 50;
        assert!(
            attributed <= wall && wall - attributed < unattributed_limit,
            "starved {starved} + busy {busy} + blocked {blocked} = {attributed}ms must cover wall {wall}ms"
        );
    }

    /// A table is applied after its source's filter, above the wrapper that
    /// times the source, and a dynamic table before it. Both are the source's
    /// work, not a wait for its downstream.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn side_outputs_on_both_sides_of_a_source_filter_are_busy() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "source_side_outputs_are_busy";
        test_support::init_recorder_with_node(node_id);
        let batches: Vec<RecordBatch> = std::iter::repeat_with(test_batch).take(3).collect();
        let mem_table = MemTable::try_new(test_schema(), vec![batches]).unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let filter = FilterExec::try_new(Arc::new(Column::new("active", 2)), source_exec).unwrap();
        let source = WrappingSourceTableProvider::wrap_with_side_outputs(
            Arc::new(StreamingFilterExec::from_original(filter).unwrap()),
            node_id,
            vec![
                SlowSideOutput::before_filter(Duration::from_millis(20)),
                Arc::new(SlowSideOutput(
                    Duration::from_millis(50),
                    SideOutputPlacement::AfterSourceFilter,
                )),
            ],
            None,
            None,
            false,
            None,
        );

        let mut stream = source.execute(0, ctx.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }
        drop(stream);

        let busy = test_support::node_wait_ms(node_id, "busy", None);
        assert!(busy >= 3 * 70, "side outputs took 210ms, got busy {busy}ms");
        let blocked = test_support::node_wait_ms(node_id, "blocked", Some(""));
        assert!(
            blocked < 30,
            "the downstream polled at once, got blocked {blocked}ms"
        );
    }

    /// `node_empty_batches` counts zero-row data batches, so a node that runs
    /// but moves no rows is visible. A zero-row batch that carries checkpoint
    /// messages is control traffic, not an empty data batch.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn wrapping_exec_counts_empty_data_batches_but_not_marker_batches() {
        use crate::checkpoints::checkpoint_management::{CheckpointEpoch, CheckpointMessage};
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "empty_batches_unit_source";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        let empty = RecordBatch::new_empty(schema.clone());
        let marker_only = crate::operators::marker_only_batch(
            &schema,
            &[CheckpointMessage::Marker {
                epoch: CheckpointEpoch(1),
                created_at_ms: 0,
            }],
        );
        // `MemorySourceConfig`, not `MemTable`: the marker batch's schema
        // carries metadata, which `MemTable` rejects as a mismatch.
        let source_exec = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
            &[vec![empty.clone(), test_batch(), marker_only, empty]],
            schema,
            None,
        )
        .unwrap();
        let ctx = SessionContext::new();
        let wrapping = Arc::new(WrappingExec::new(
            source_exec,
            node_id.to_string(),
            vec![],
            None,
        ));

        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        let mut batches = 0;
        while let Some(batch) = stream.next().await {
            batch.expect("batch must be Ok");
            batches += 1;
        }
        assert_eq!(batches, 4, "every batch must flow through");
        assert_eq!(
            test_support::counter_total("node_empty_batches", node_id),
            2,
            "two empty data batches; the marker-only batch is not counted"
        );
    }

    /// Empty batches are banked on the data path: only the flusher (or
    /// `Drop`) calls the recorder, however far apart they arrive.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn empty_batches_are_banked_until_a_flush() {
        use crate::telemetry::node_time::{flush_live, hold_flusher};
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "empty_batches_banked";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        let mem_table = MemTable::try_new(
            schema.clone(),
            vec![vec![RecordBatch::new_empty(schema); 3]],
        )
        .unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let wrapping = Arc::new(WrappingExec::new(
            Arc::new(SlowInputExec {
                inner: source_exec,
                per_batch_delay: Duration::from_millis(5),
            }),
            node_id.to_string(),
            vec![],
            None,
        ));

        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        let held = hold_flusher();
        for _ in 0..3 {
            stream
                .next()
                .await
                .expect("batch")
                .expect("batch must be Ok");
        }
        assert_eq!(
            test_support::counter_total("node_empty_batches", node_id),
            0,
            "no recorder call before a flush"
        );
        drop(held);
        flush_live();
        assert_eq!(
            test_support::counter_total("node_empty_batches", node_id),
            3
        );
    }

    /// Cancelling the stream mid-run must still report the banked count
    /// instead of dropping it.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn empty_batch_burst_is_fully_counted_when_the_stream_is_cancelled() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "empty_batches_burst_cancel";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        let mut batches = vec![RecordBatch::new_empty(schema.clone()); 200];
        batches.push(test_batch());
        let source_exec = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
            &[batches],
            schema,
            None,
        )
        .unwrap();
        let ctx = SessionContext::new();
        let wrapping = Arc::new(WrappingExec::new(
            source_exec,
            node_id.to_string(),
            vec![],
            None,
        ));

        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        for _ in 0..200 {
            stream
                .next()
                .await
                .expect("batch")
                .expect("batch must be Ok");
        }
        // The data batch is never polled: the stream is cancelled mid-run.
        drop(stream);

        assert_eq!(
            test_support::counter_total("node_empty_batches", node_id),
            200
        );
    }

    /// Drive a `WrappingExec` with the given `backpressure_role` under a slow
    /// consumer (sleeps between polls so each yield→resume gap is real blocked
    /// time) and return the rows streamed. The recorder must already be
    /// initialized with `node_id`.
    async fn run_under_slow_consumer(node_id: &str, role: BackpressureRole) -> usize {
        let schema = test_schema();
        let mem_table = MemTable::try_new(
            schema.clone(),
            vec![vec![test_batch(), test_batch(), test_batch()]],
        )
        .unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();

        let wrapping = Arc::new(
            WrappingExec::new(Arc::clone(&source_exec), node_id.to_string(), vec![], None)
                .clone_with_role_and_inner(role, source_exec),
        );

        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        let mut total_rows = 0usize;
        while let Some(batch) = stream.next().await {
            total_rows += batch.expect("batch must be Ok").num_rows();
            // Slow consumer: force >1ms of yield→resume backpressure per batch.
            tokio::time::sleep(Duration::from_millis(4)).await;
        }
        total_rows
    }

    /// Runtime proof of the fan-out suppression invariant: with an `Edge` role a
    /// `WrappingExec` emits `node_wait{state="blocked", downstream_id=...}`, but
    /// with `FanOutProducer` its blocked emission is skipped entirely (the
    /// `BroadcastStream` owns that edge). Both nodes stream identical data under
    /// the same slow consumer, so the FanOut node's absence of a blocked series
    /// reflects suppression, not missing traffic.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn fanout_producer_suppresses_blocked_while_edge_emits() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let edge_id = "blocked_edge_unit_node";
        let fanout_id = "blocked_fanout_unit_node";
        test_support::init_recorder_with_nodes(&[edge_id, fanout_id]);

        let expected_rows = test_batch().num_rows() * 3;

        let edge_rows =
            run_under_slow_consumer(edge_id, BackpressureRole::Edge("consumer".to_string())).await;
        assert_eq!(edge_rows, expected_rows, "edge node must stream all rows");

        let fanout_rows =
            run_under_slow_consumer(fanout_id, BackpressureRole::FanOutProducer).await;
        assert_eq!(
            fanout_rows, expected_rows,
            "fan-out node must stream all rows too (absence of metric is suppression, not missing data)"
        );

        // Edge role: emits blocked, attributed to its named downstream.
        let edge_blocked = test_support::node_wait_ms(edge_id, "blocked", Some("consumer"));
        assert!(
            edge_blocked >= 4,
            "Edge role must emit blocked for downstream_id=consumer, got {edge_blocked}ms"
        );

        // FanOutProducer role: no blocked series for this node at all (any
        // downstream_id), because emission is suppressed in favor of the
        // BroadcastStream's per-edge series.
        let fanout_blocked = test_support::node_wait_ms(fanout_id, "blocked", None);
        assert_eq!(
            fanout_blocked, 0,
            "FanOutProducer must suppress its own blocked emission, got {fanout_blocked}ms"
        );
    }

    /// Complements `fanout_producer_suppresses_blocked_while_edge_emits`: an
    /// `Edge` role stamps the emitted `blocked` series with exactly the named
    /// `downstream_id`, so a query pinning the wrong consumer sees nothing.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn edge_role_blocked_carries_downstream_id_tag() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "blocked_edge_tag_node";
        test_support::init_recorder_with_node(node_id);

        let rows =
            run_under_slow_consumer(node_id, BackpressureRole::Edge("real_sink".to_string())).await;
        assert_eq!(rows, test_batch().num_rows() * 3);

        assert!(
            test_support::node_wait_ms(node_id, "blocked", Some("real_sink")) >= 4,
            "blocked must be tagged with the real downstream_id"
        );
        assert_eq!(
            test_support::node_wait_ms(node_id, "blocked", Some("wrong_sink")),
            0,
            "no blocked series should exist for a downstream the node doesn't feed"
        );
    }

    /// Records every row the inner sink actually receives.
    #[derive(Debug)]
    struct RecordingSink {
        schema: SchemaRef,
        ids_written: Arc<std::sync::Mutex<Vec<i64>>>,
    }

    impl DisplayAs for RecordingSink {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "RecordingSink")
        }
    }

    #[async_trait]
    impl DataSink for RecordingSink {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn metrics(&self) -> Option<MetricsSet> {
            None
        }

        async fn write_all(
            &self,
            mut data: SendableRecordBatchStream,
            _context: &Arc<TaskContext>,
        ) -> Result<u64> {
            let mut rows = 0u64;
            while let Some(batch) = data.next().await {
                let batch = batch?;
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id column");
                let mut written = self.ids_written.lock().unwrap();
                for i in 0..batch.num_rows() {
                    written.push(ids.value(i));
                }
                rows += batch.num_rows() as u64;
            }
            Ok(rows)
        }
    }

    /// Pushes one batch holding two rows that share primary key `1` through a
    /// `WrappingDataSink` built with `primary_key`, and returns the ids that
    /// reached the inner sink.
    async fn ids_reaching_sink(primary_key: Option<String>) -> Vec<i64> {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("delta", DataType::Int64, false),
        ]));
        // Two deltas for one key: a retraction and the addition replacing it.
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1i64, 1])),
                Arc::new(Int64Array::from(vec![-150i64, 120])),
            ],
        )
        .unwrap();

        let ids_written = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = WrappingDataSink::new(
            Arc::new(RecordingSink {
                schema: schema.clone(),
                ids_written: ids_written.clone(),
            }),
            "test_sink".to_string(),
            primary_key,
            None,
        );

        let stream = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(vec![Ok(batch)]),
        ));
        sink.write_all(stream, &Arc::new(TaskContext::default()))
            .await
            .unwrap();

        let ids = ids_written.lock().unwrap();
        ids.clone()
    }

    /// Writes one batch from `source`, stamped 5s old and carrying the marker of
    /// `epoch`, through `sink`, acks the epoch, and returns the source's
    /// delivery samples at the sink.
    async fn delivery_samples(sink: WrappingDataSink, source: &str, epoch: u64) -> u64 {
        use crate::telemetry::delivery::{DELIVERY_LAG, Tokens, record_ack, with_tokens};
        use crate::telemetry::recorder::test_support;
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut metadata = HashMap::new();
        crate::checkpoints::checkpoint_management::enrich_batch_metadata_with_checkpoints(
            &mut metadata,
            &[CheckpointMessage::Marker {
                epoch: CheckpointEpoch(epoch),
                created_at_ms: 0,
            }],
        );
        let schema = Arc::new(schema.as_ref().clone().with_metadata(metadata));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1i64]))])
                .unwrap();
        let batch = with_tokens(
            batch,
            &Tokens::from([(source.to_string(), now_ms() - 5_000)]),
        );
        let stream = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(vec![Ok(batch)]),
        ));
        let sink_id = get_reference_name_from_metric_key(sink.reference_name());
        sink.write_all(stream, &Arc::new(TaskContext::default()))
            .await
            .unwrap();
        record_ack(&CheckpointEpoch(epoch), &sink_id);
        test_support::histogram_samples(DELIVERY_LAG, source, &sink_id).1
    }

    fn recording_sink(name: &str) -> WrappingDataSink {
        WrappingDataSink::new(
            Arc::new(RecordingSink {
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                ids_written: Arc::new(std::sync::Mutex::new(Vec::new())),
            }),
            format!("app::{name}"),
            None,
            None,
        )
    }

    /// Only a sink that opts in records delivery at its acks.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn sink_acks_record_delivery_only_when_the_ack_means_written() {
        use crate::telemetry::recorder::test_support;
        let _guard = test_support::TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        test_support::init_recorder_with_nodes(&["delivery_written_src", "delivery_skipped_src"]);

        let written = delivery_samples(
            recording_sink("delivery_written_sink").with_delivery_tracking(true),
            "delivery_written_src",
            9_100_001,
        )
        .await;
        let skipped = delivery_samples(
            recording_sink("delivery_skipped_sink"),
            "delivery_skipped_src",
            9_100_002,
        )
        .await;
        assert_eq!((written, skipped), (1, 0));
    }

    /// A sink waiting on its upstream is starved just like any other node:
    /// `WrappingDataSink` must emit `node_wait{state="starved"}` for the wait
    /// in front of each delivered batch.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn wrapping_data_sink_emits_starved_when_input_is_slow() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "starved_unit_sink";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        let slow_input = futures::stream::iter([test_batch(), test_batch(), test_batch()]).then(
            |batch| async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                Ok(batch)
            },
        );
        let sink = WrappingDataSink::new(
            Arc::new(RecordingSink {
                schema: schema.clone(),
                ids_written: Arc::new(std::sync::Mutex::new(Vec::new())),
            }),
            node_id.to_string(),
            None,
            None,
        );
        let rows = sink
            .write_all(
                Box::pin(RecordBatchStreamAdapter::new(schema, slow_input)),
                &Arc::new(TaskContext::default()),
            )
            .await
            .unwrap();
        assert_eq!(rows, test_batch().num_rows() as u64 * 3);

        let starved = test_support::node_wait_ms(node_id, "starved", Some(""));
        assert!(
            starved >= 10,
            "expected sink starved >= 10ms for a 3×10ms slow input, got {starved}ms"
        );
    }

    /// A sink that takes `per_batch` to write each batch.
    #[derive(Debug)]
    struct SlowWriteSink {
        schema: SchemaRef,
        per_batch: Duration,
    }

    impl DisplayAs for SlowWriteSink {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "SlowWriteSink")
        }
    }

    #[async_trait]
    impl DataSink for SlowWriteSink {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn metrics(&self) -> Option<MetricsSet> {
            None
        }

        async fn write_all(
            &self,
            mut data: SendableRecordBatchStream,
            _context: &Arc<TaskContext>,
        ) -> Result<u64> {
            let mut rows = 0u64;
            while let Some(batch) = data.next().await {
                rows += batch?.num_rows() as u64;
                tokio::time::sleep(self.per_batch).await;
            }
            Ok(rows)
        }
    }

    /// A sink's own write time is `busy`, so `busy` must not be derived from
    /// the connector's `elapsed_compute` minus `starved`.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn wrapping_data_sink_reports_write_time_as_busy() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "busy_unit_sink";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        let input = futures::stream::iter([test_batch(), test_batch(), test_batch()]).map(Ok);
        let sink = WrappingDataSink::new(
            Arc::new(SlowWriteSink {
                schema: schema.clone(),
                per_batch: Duration::from_millis(20),
            }),
            node_id.to_string(),
            None,
            None,
        );
        sink.write_all(
            Box::pin(RecordBatchStreamAdapter::new(schema, input)),
            &Arc::new(TaskContext::default()),
        )
        .await
        .unwrap();

        let busy = test_support::node_wait_ms(node_id, "busy", Some(""));
        let starved = test_support::node_wait_ms(node_id, "starved", Some(""));
        assert!(busy >= 60, "3 x 20ms writes must be busy, got {busy}ms");
        assert!(
            starved < 20,
            "an in-memory input is not a wait, got {starved}ms"
        );
    }

    /// Writes slowly like `SlowWriteSink`, but reads its input with
    /// `ready_chunks`, as `HttpSink` does: after each batch it polls once more,
    /// gets `Pending`, and writes without polling again.
    #[derive(Debug)]
    struct PrefetchingSlowSink {
        schema: SchemaRef,
        per_chunk: Duration,
    }

    impl DisplayAs for PrefetchingSlowSink {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "PrefetchingSlowSink")
        }
    }

    #[async_trait]
    impl DataSink for PrefetchingSlowSink {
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
            let mut rows = 0u64;
            let mut chunks = data.ready_chunks(4);
            while let Some(batches) = chunks.next().await {
                for batch in batches {
                    rows += batch?.num_rows() as u64;
                }
                tokio::time::sleep(self.per_chunk).await;
            }
            Ok(rows)
        }
    }

    /// A sink that prefetches with `ready_chunks` leaves its input poll
    /// `Pending` while it writes. That write is still `busy`: the input was
    /// ready long before the sink asked again.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn a_prefetching_sink_write_is_busy_not_starved() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "busy_prefetching_sink";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        // Each batch is ready one scheduler turn after it is asked for. The
        // write after the last batch follows end-of-stream, which ends the
        // measured stream, so only the first three writes are measured.
        let input = futures::stream::iter([test_batch(), test_batch(), test_batch(), test_batch()])
            .then(|batch| async move {
                tokio::task::yield_now().await;
                Ok(batch)
            });
        let sink = WrappingDataSink::new(
            Arc::new(PrefetchingSlowSink {
                schema: schema.clone(),
                per_chunk: Duration::from_millis(30),
            }),
            node_id.to_string(),
            None,
            None,
        );
        sink.write_all(
            Box::pin(RecordBatchStreamAdapter::new(schema, input)),
            &Arc::new(TaskContext::default()),
        )
        .await
        .unwrap();

        let busy = test_support::node_wait_ms(node_id, "busy", Some(""));
        let starved = test_support::node_wait_ms(node_id, "starved", Some(""));
        assert!(busy >= 80, "3 x 30ms writes must be busy, got {busy}ms");
        assert!(
            starved < 20,
            "the input was ready during each write, got starved {starved}ms"
        );
    }

    /// A prefetching sink's hung write must show as `busy` while it hangs,
    /// not as `starved` that turns into `busy` only when the write returns.
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn a_hung_prefetching_sink_write_is_busy_while_it_hangs() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "busy_hung_prefetching_sink";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        // The next batch is ready 5ms after the sink asks, while it writes.
        let input = futures::stream::iter([test_batch(), test_batch()]).then(|batch| async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Ok(batch)
        });
        let sink = WrappingDataSink::new(
            Arc::new(PrefetchingSlowSink {
                schema: schema.clone(),
                per_chunk: Duration::from_millis(3_000),
            }),
            node_id.to_string(),
            None,
            None,
        );
        let context = Arc::new(TaskContext::default());
        let (written, (busy, starved)) = tokio::join!(
            sink.write_all(
                Box::pin(RecordBatchStreamAdapter::new(schema, input)),
                &context
            ),
            async {
                tokio::time::sleep(Duration::from_millis(2_300)).await;
                (
                    test_support::node_wait_ms(node_id, "busy", Some("")),
                    test_support::node_wait_ms(node_id, "starved", Some("")),
                )
            }
        );
        assert!(
            busy >= 1_000,
            "the hung write must show as busy while it lasts, got {busy}ms"
        );
        assert!(
            starved < 200,
            "the input was ready 5ms into the write, got starved {starved}ms"
        );
        written.unwrap();
    }

    /// A wait must show while it lasts. Reporting it only when it ends hides a
    /// stalled pipeline until it recovers, or forever if the pod dies first.
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn starved_stall_is_reported_before_the_batch_arrives() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "starved_stall_in_progress";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        let mem_table = MemTable::try_new(schema, vec![vec![test_batch()]]).unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let stalled_input: Arc<dyn ExecutionPlan> = Arc::new(SlowInputExec {
            inner: source_exec,
            per_batch_delay: Duration::from_millis(3_000),
        });
        let wrapping = Arc::new(WrappingExec::new(
            stalled_input,
            node_id.to_string(),
            vec![],
            None,
        ));
        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        let (arrived, during_stall) = tokio::join!(stream.next(), async {
            tokio::time::sleep(Duration::from_millis(2_300)).await;
            test_support::node_wait_ms(node_id, "starved", None)
        });
        assert!(
            during_stall >= 1_000,
            "the open input wait must be reported while it lasts, got {during_stall}ms"
        );
        assert!(arrived.is_some(), "the stalled batch still arrives");
    }

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn blocked_stall_is_reported_before_the_downstream_resumes() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "blocked_stall_in_progress";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        let mem_table = MemTable::try_new(schema, vec![vec![test_batch(), test_batch()]]).unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let wrapping = Arc::new(
            WrappingExec::new(source_exec, node_id.to_string(), vec![], None)
                .with_downstream_id("stuck_sink".to_string()),
        );
        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        stream.next().await.unwrap().unwrap();

        // The downstream does not ask for the next batch.
        tokio::time::sleep(Duration::from_millis(2_300)).await;
        let during_stall = test_support::node_wait_ms(node_id, "blocked", Some("stuck_sink"));
        assert!(
            during_stall >= 1_000,
            "the open blocked span must be reported while it lasts, got {during_stall}ms"
        );
        while stream.next().await.is_some() {}
    }

    /// A downstream that prefetches with `ready_chunks` leaves this node's
    /// input poll `Pending` while it works. From the input's wake on, the
    /// batch waits for the downstream: that is `blocked`, not `starved`.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see note on wrapping_exec_emits_starved_when_input_is_slow
    async fn a_prefetching_downstream_blocks_instead_of_starving() {
        use crate::telemetry::recorder::test_support;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "blocked_prefetching_downstream";
        test_support::init_recorder_with_node(node_id);

        let schema = test_schema();
        let batches = vec![test_batch(), test_batch(), test_batch(), test_batch()];
        let mem_table = MemTable::try_new(schema, vec![batches]).unwrap();
        let ctx = SessionContext::new();
        let source_exec = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let slow_input: Arc<dyn ExecutionPlan> = Arc::new(SlowInputExec {
            inner: source_exec,
            per_batch_delay: Duration::from_millis(1),
        });
        let wrapping = Arc::new(
            WrappingExec::new(slow_input, node_id.to_string(), vec![], None)
                .with_downstream_id("prefetching_sink".to_string()),
        );

        let mut chunks = wrapping.execute(0, ctx.task_ctx()).unwrap().ready_chunks(4);
        while chunks.next().await.is_some() {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }

        let blocked = test_support::node_wait_ms(node_id, "blocked", Some("prefetching_sink"));
        let starved = test_support::node_wait_ms(node_id, "starved", Some(""));
        assert!(
            blocked >= 80,
            "3 x 30ms downstream work must be blocked, got {blocked}ms"
        );
        assert!(
            starved < 20,
            "the input was ready within 1ms, got starved {starved}ms"
        );
    }

    #[tokio::test]
    async fn a_primary_key_collapses_rows_sharing_it() {
        // Upsert semantics: only the latest state of key 1 is written.
        assert_eq!(ids_reaching_sink(Some("id".to_string())).await, vec![1]);
    }

    #[tokio::test]
    async fn no_primary_key_passes_every_row_through() {
        // What `deduplicate: false` buys the ClickHouse/Postgres/Kafka sinks:
        // both delta rows land instead of one silently disappearing.
        assert_eq!(ids_reaching_sink(None).await, vec![1, 1]);
    }
}
