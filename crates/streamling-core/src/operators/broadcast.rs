//! An operator to write to multiple sinks in a single logical plan.
//! This allows Streamling to implement scan sharing: multiple sinks can reuse the same source.
//! By default, DataFusion creates a separate sub-plan for each sink, which is not efficient.

pub(crate) mod broadcast_stream;

use crate::operators::broadcast::broadcast_stream::BroadcastStream;
use crate::operators::filter::StreamingFilterExec;
use crate::operators::projection::StreamingProjectionExec;
use crate::operators::rebatch::RebatchConfig;
use crate::operators::unnest::StreamingUnnestExec;
use crate::session::{DEFAULT_CATALOG_NAME, SessionManager, get_streamling_config};
use crate::utils::batch_accumulator::AsyncBatchAccumulator;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchemaRef, Statistics, internal_err};
use datafusion::error::DataFusionError;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{
    Expr, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore,
};
use datafusion::physical_expr::{Distribution, EquivalenceProperties, Partitioning};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::unnest::UnnestExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    execute_input_stream,
    execution_plan::{Boundedness, EmissionType},
};

use crate::checkpoints::checkpoint_management::{
    register_sink_streams, send_checkpoint_ack, sink_stream_done,
};
use crate::operators::LastMarker;
use crate::operators::parallel_sink::ParallelSinkExec;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use std::fmt;
use std::fmt::Debug;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tracing::debug;

/// Owns a `MultiSinkExec` execution's spawned sink writer tasks and
/// per-partition `BroadcastStream`s so every exit path — fail-fast error,
/// early stream drop, unpolled stream drop, or mid-setup `execute_input_stream`
/// failure — aborts sibling writers BEFORE poisoning broadcasts.
///
/// The ordering is essential: poisoning broadcasts first would let a racing
/// sibling task observe channel teardown before it is cancelled.
struct MultiSinkHandles {
    sink_tasks: JoinSet<(usize, Result<()>)>,
    broadcast_streams: Vec<Arc<BroadcastStream>>,
    disarmed: bool,
}

impl MultiSinkHandles {
    fn new(input_partitions: usize) -> Self {
        Self {
            sink_tasks: JoinSet::new(),
            broadcast_streams: Vec::with_capacity(input_partitions),
            disarmed: false,
        }
    }

    fn abort_all(&mut self) {
        self.sink_tasks.abort_all();
        for bs in &self.broadcast_streams {
            bs.abort();
        }
        self.disarmed = true;
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for MultiSinkHandles {
    fn drop(&mut self) {
        if !self.disarmed {
            self.abort_all();
        }
    }
}

/// Leaf `ExecutionPlan` that yields a pre-existing `SendableRecordBatchStream`.
///
/// Used to pipe broadcast data through per-sink transformation plans so that
/// sink-specific projections (e.g. `_gs_op` → `is_deleted`) are applied before
/// reaching the `DataSink`.
struct StreamSourcePlan {
    schema: SchemaRef,
    stream: std::sync::Mutex<Option<SendableRecordBatchStream>>,
    cache: Arc<PlanProperties>,
}

impl StreamSourcePlan {
    fn new(schema: SchemaRef, stream: SendableRecordBatchStream) -> Self {
        let cache = PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Unbounded {
                requires_infinite_memory: false,
            },
        );
        Self {
            schema,
            stream: std::sync::Mutex::new(Some(stream)),
            cache: Arc::new(cache),
        }
    }
}

impl Debug for StreamSourcePlan {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "StreamSourcePlan")
    }
}

impl DisplayAs for StreamSourcePlan {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "StreamSourcePlan: partitions={}",
            self.properties().output_partitioning().partition_count()
        )
    }
}

impl ExecutionPlan for StreamSourcePlan {
    fn name(&self) -> &'static str {
        "StreamSourcePlan"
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
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.stream.lock().unwrap().take().ok_or_else(|| {
            datafusion::common::DataFusionError::from(crate::streamling_err!(
                "StreamSourcePlan: stream already consumed (execute called more than once)"
            ))
        })
    }

    fn partition_statistics(&self, _partition: Option<usize>) -> Result<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema)))
    }
}

/// Per-sink entry attached to a `MultiSinkLogicalNode`. Each sink carries its
/// own `RebatchConfig` so that the fan-out planner can inject an independent
/// `RebatchExec` between the broadcast and each sink's `write_all`, avoiding
/// the first-wins asymmetry that would otherwise apply when only the shared
/// upstream plan could be rebatched.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Hash)]
pub struct MultiSinkEntry {
    /// Sink reference name — used both to look up the `TableProvider` from
    /// the session catalog at physical-planning time and as the log identity
    /// for the per-sink `RebatchExec`.
    pub name: String,
    pub rebatch_config: RebatchConfig,
}

#[derive(PartialEq, Eq, PartialOrd, Hash)]
pub struct MultiSinkLogicalNode {
    pub input: LogicalPlan,
    pub sinks: Vec<MultiSinkEntry>,
    /// `metric_metadata_id` (metric_key form) of the producer feeding this
    /// fan-out, threaded into the `BroadcastStream` so per-sink blocked-send time
    /// is attributed to the producer via `node_wait{state="blocked"}`.
    pub upstream_metadata_id: Option<Arc<str>>,
    /// Key into [`MULTI_SINK_SCOPES`]. Logical nodes must be Hash/Eq, so the
    /// non-comparable scope is smuggled by id (same idiom as `PluginNode`'s
    /// channel registry).
    scope_id: String,
}

lazy_static::lazy_static! {
    static ref MULTI_SINK_SCOPES: std::sync::Mutex<
        std::collections::HashMap<String, Arc<crate::shutdown::ComponentScope>>,
    > = std::sync::Mutex::new(std::collections::HashMap::new());
}

impl MultiSinkLogicalNode {
    pub fn new(
        input: LogicalPlan,
        sinks: Vec<MultiSinkEntry>,
        upstream_metadata_id: Option<Arc<str>>,
        scope: Arc<crate::shutdown::ComponentScope>,
    ) -> Self {
        let scope_id = format!("multi_sink_scope_{}", uuid::Uuid::new_v4());
        MULTI_SINK_SCOPES
            .lock()
            .unwrap()
            .insert(scope_id.clone(), scope);
        Self {
            input,
            sinks,
            upstream_metadata_id,
            scope_id,
        }
    }

    pub fn scope(&self) -> Arc<crate::shutdown::ComponentScope> {
        MULTI_SINK_SCOPES
            .lock()
            .unwrap()
            .get(&self.scope_id)
            .expect("multi-sink scope registered at node construction")
            .clone()
    }
}

impl Debug for MultiSinkLogicalNode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl UserDefinedLogicalNodeCore for MultiSinkLogicalNode {
    fn name(&self) -> &str {
        "MultiSink"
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
        write!(
            f,
            "MultiSink: sinks={}",
            self.sinks
                .iter()
                .map(|s| s.name.as_str())
                .collect::<Vec<&str>>()
                .join(", ")
        )
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        assert_eq!(inputs.len(), 1, "input size inconsistent");
        let sinks = self.sinks.clone();

        Ok(Self {
            input: inputs.swap_remove(0),
            sinks,
            upstream_metadata_id: self.upstream_metadata_id.clone(),
            scope_id: self.scope_id.clone(),
        })
    }

    fn supports_limit_pushdown(&self) -> bool {
        false
    }
}

/// Rewrite stock DataFusion operators in a sink's transform chain (the nodes
/// `insert_into` adds between the shared broadcast input and the `DataSink`,
/// e.g. a ClickHouse sink's `ProjectionExec`) into their metadata-preserving
/// `Streaming*` counterparts.
///
/// The main plan tree gets this rewrite from the
/// `Streaming*RewritePhysicalOptimizerRule`s, but the per-sink plans built
/// here are stored in `MultiSinkExec::sinks`, which is not exposed through
/// `children()`, so the physical optimizer never traverses them. Left as-is,
/// a stock `ProjectionExec` rebuilds every batch with its plan-time schema,
/// dropping the checkpoint-marker metadata — the sink then keeps writing but
/// never acks an epoch, and checkpointing stalls forever on "missing sinks".
///
/// Traversal stops at `shared_input`: that subtree belongs to the main plan
/// tree (optimized separately) and is replaced by the broadcast stream at
/// execute time anyway. Not descending into it also keeps the `Arc` of the
/// shared input in place, which `graft_broadcast_into_sink_chain` relies on.
fn rewrite_sink_transform_chain(
    plan: Arc<dyn ExecutionPlan>,
    shared_input: &Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_down(|node| {
        if Arc::ptr_eq(&node, shared_input) {
            return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
        }
        if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
            let streaming = StreamingProjectionExec::from_original(projection.clone())?;
            return Ok(Transformed::yes(Arc::new(streaming)));
        }
        if let Some(filter) = node.downcast_ref::<FilterExec>() {
            let streaming = StreamingFilterExec::from_original(filter.clone())?;
            return Ok(Transformed::yes(Arc::new(streaming)));
        }
        if let Some(unnest) = node.downcast_ref::<UnnestExec>() {
            let streaming = StreamingUnnestExec::from_original(unnest.clone())?;
            return Ok(Transformed::yes(Arc::new(streaming)));
        }
        Ok(Transformed::no(node))
    })
    .data()
}

/// Replaces the shared fan-out input inside a sink's transform chain with
/// `broadcast`. The chain can hold several nodes (the ClickHouse sink stacks
/// a `_gs_op` → `is_deleted` projection under a decimal conversion), and each
/// node's expressions are bound to the schema of the node below it, so the
/// broadcast has to replace the chain's leaf, not the top node's children.
///
/// The fan-out executes the grafted chain at partition 0 only, so a chain that
/// fans the single broadcast stream out to several partitions is rejected
/// rather than silently losing every partition but the first.
fn graft_broadcast_into_sink_chain(
    chain: Arc<dyn ExecutionPlan>,
    shared_input: &Arc<dyn ExecutionPlan>,
    broadcast: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut grafted = 0;
    let chain = chain
        .transform_down(|node| {
            if Arc::ptr_eq(&node, shared_input) {
                grafted += 1;
                return Ok(Transformed::new(
                    Arc::clone(&broadcast),
                    true,
                    TreeNodeRecursion::Jump,
                ));
            }
            Ok(Transformed::no(node))
        })
        .data()?;
    if grafted != 1 {
        return internal_err!(
            "sink transform chain must contain the shared fan-out input exactly once, found {grafted}"
        );
    }
    let partitions = chain.output_partitioning().partition_count();
    if partitions != 1 {
        return internal_err!(
            "sink transform chain must keep the broadcast stream single-partition, found {partitions} partitions"
        );
    }
    Ok(chain)
}

/// Checks at plan time what the fan-out relies on at execute time, so a bad
/// sink plan fails planning with the sink's name instead of failing in every
/// writer task: the plan is a `ParallelSinkExec`, and the broadcast can be
/// grafted into its transform chain.
fn validate_sink_plan(
    sink_name: &str,
    sink_plan: &Arc<dyn ExecutionPlan>,
    shared_input: &Arc<dyn ExecutionPlan>,
) -> Result<()> {
    let Some(sink_exec) = sink_plan.downcast_ref::<ParallelSinkExec>() else {
        return internal_err!(
            "sink '{sink_name}' must plan to a ParallelSinkExec, got {}",
            sink_plan.name()
        );
    };
    if Arc::ptr_eq(sink_exec.input(), shared_input) {
        return Ok(());
    }
    let schema = shared_input.schema();
    let stand_in = Arc::new(StreamSourcePlan::new(
        Arc::clone(&schema),
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::empty(),
        )),
    ));
    graft_broadcast_into_sink_chain(Arc::clone(sink_exec.input()), shared_input, stand_in)
        .map(|_| ())
        .map_err(|e| {
            DataFusionError::Context(format!("sink '{sink_name}' transform chain"), Box::new(e))
        })
}

pub struct MultiSinkExtensionPlanner {}

#[async_trait]
impl ExtensionPlanner for MultiSinkExtensionPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        _physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(
            if let Some(multi_sink_node) = node.as_any().downcast_ref::<MultiSinkLogicalNode>() {
                let input_physical = planner
                    .create_physical_plan(&multi_sink_node.input, session_state)
                    .await?;

                let catalog = session_state
                    .catalog_list()
                    .catalog(DEFAULT_CATALOG_NAME)
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "catalog '{DEFAULT_CATALOG_NAME}' is not registered"
                        ))
                    })?;

                let mut sinks: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
                let mut sink_names: Vec<String> = Vec::new();
                let mut sink_rebatch_configs: Vec<RebatchConfig> = Vec::new();
                for entry in &multi_sink_node.sinks {
                    let (schema_name, table_name) =
                        SessionManager::extract_schema_and_table_names(entry.name.as_str());
                    let schema = catalog.schema(schema_name).ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "sink '{}': schema '{schema_name}' is not registered",
                            entry.name
                        ))
                    })?;
                    let table = schema.table(table_name).await?.ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "sink '{}': table '{table_name}' is not registered",
                            entry.name
                        ))
                    })?;

                    let sink_plan = table
                        .insert_into(session_state, input_physical.clone(), InsertOp::Append)
                        .await?;
                    // Checkpoint markers must survive the sink's transform
                    // chain; the physical optimizer can't reach it here.
                    let sink_plan = rewrite_sink_transform_chain(sink_plan, &input_physical)?;
                    validate_sink_plan(&entry.name, &sink_plan, &input_physical)?;

                    sinks.push(sink_plan);
                    sink_names.push(entry.name.clone());
                    sink_rebatch_configs.push(entry.rebatch_config.clone());
                }

                let internal_buffer_size =
                    get_streamling_config(session_state)?.internal_buffer_size;

                let exec = Arc::new(MultiSinkExec::new(
                    input_physical,
                    sinks,
                    sink_names,
                    sink_rebatch_configs,
                    internal_buffer_size,
                    multi_sink_node.upstream_metadata_id.clone(),
                    multi_sink_node.scope(),
                ));
                Some(exec)
            } else {
                None
            },
        )
    }
}

pub(crate) struct MultiSinkExec {
    input: Arc<dyn ExecutionPlan>,
    sinks: Vec<Arc<dyn ExecutionPlan>>,
    /// `input` as the sinks were planned over. The physical optimizer later
    /// replaces `input` via `with_new_children`, but the sinks' transform
    /// chains keep pointing at this `Arc`: it is what the broadcast replaces.
    planned_input: Arc<dyn ExecutionPlan>,
    sink_names: Vec<String>,
    /// Per-sink rebatching applied at `execute` time between the broadcast
    /// consumer and the sink's write path. Parallel to `sink_names`.
    sink_rebatch_configs: Vec<RebatchConfig>,
    cache: Arc<PlanProperties>,
    internal_buffer_size: usize,
    /// `metric_metadata_id` of the producer feeding this fan-out, passed to the
    /// `BroadcastStream` so blocked-send time is attributed to the producer.
    upstream_metadata_id: Option<Arc<str>>,
    /// DataPath-stage scope: the broadcast driver ends when the source stream
    /// ends, which shutdown forces before the drain runs — the scope adds
    /// drain-ladder tracking on top.
    scope: Arc<crate::shutdown::ComponentScope>,
}

impl MultiSinkExec {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        input: Arc<dyn ExecutionPlan>,
        sinks: Vec<Arc<dyn ExecutionPlan>>,
        sink_names: Vec<String>,
        sink_rebatch_configs: Vec<RebatchConfig>,
        internal_buffer_size: usize,
        upstream_metadata_id: Option<Arc<str>>,
        scope: Arc<crate::shutdown::ComponentScope>,
    ) -> Self {
        let cache = Self::compute_properties(input.schema());
        Self {
            planned_input: Arc::clone(&input),
            input,
            sinks,
            sink_names,
            sink_rebatch_configs,
            cache: Arc::new(cache),
            internal_buffer_size,
            upstream_metadata_id,
            scope,
        }
    }

    /// Render one sink's identity plus its rebatch status for `DisplayAs` /
    /// `Debug`. Sinks without rebatching show just the name; active
    /// rebatchers include size / interval so the plan dump is self-describing.
    fn format_sink(name: &str, config: &RebatchConfig) -> String {
        if config.is_noop() {
            name.to_string()
        } else {
            let size = config
                .batch_size
                .map(|n| n.to_string())
                .unwrap_or_else(|| "∞".to_string());
            let interval = config
                .batch_flush_interval
                .map(|d| format!("{:?}", d))
                .unwrap_or_else(|| "-".to_string());
            format!(
                "{} [rebatch: batch_size={}, flush={}]",
                name, size, interval
            )
        }
    }

    fn format_sinks(&self) -> String {
        self.sink_names
            .iter()
            .zip(self.sink_rebatch_configs.iter())
            .map(|(name, cfg)| Self::format_sink(name, cfg))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn compute_properties(schema: SchemaRef) -> PlanProperties {
        PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Unbounded {
                requires_infinite_memory: false,
            },
        )
    }
}

impl Debug for MultiSinkExec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "MultiSinkExec {{ sinks=[{}] }}", self.format_sinks())
    }
}

impl DisplayAs for MultiSinkExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "MultiSinkExec: partitions={}, sinks=[{}]",
                    self.input.output_partitioning().partition_count(),
                    self.format_sinks()
                )
            }
        }
    }
}

impl ExecutionPlan for MultiSinkExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        // Partition-transparent: every input partition gets its own broadcast
        // and its own write stream per sink. Requiring `SinglePartition` here
        // would make the optimizer coalesce a parallel source back to one stream
        // before it ever reached the fan-out.
        vec![Distribution::UnspecifiedDistribution]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = <[_; 1]>::try_from(children).map_err(|children| {
            DataFusionError::Internal(format!(
                "MultiSinkExec takes exactly 1 child, got {}",
                children.len()
            ))
        })?;
        Ok(Arc::new(MultiSinkExec {
            cache: Arc::new(Self::compute_properties(input.schema())),
            input,
            planned_input: Arc::clone(&self.planned_input),
            sinks: self.sinks.clone(),
            sink_names: self.sink_names.clone(),
            sink_rebatch_configs: self.sink_rebatch_configs.clone(),
            internal_buffer_size: self.internal_buffer_size,
            upstream_metadata_id: self.upstream_metadata_id.clone(),
            scope: self.scope.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // Like `ParallelSinkExec`, this node reports a single output partition
        // and fans over its input partitions internally: it is always the plan
        // root, so its own width buys nothing, while the fan-out below it is
        // where the parallelism has to live.
        if partition != 0 {
            return internal_err!("MultiSinkExec can only be called on partition 0!");
        }
        if self.sinks.is_empty() {
            return internal_err!("MultiSinkExec requires at least one sink");
        }

        let input_partitions = self.input.output_partitioning().partition_count();
        let total_sinks = self.sinks.len();
        // Each sink is written by one stream per input partition. `MultiSinkExec`
        // calls `write_all` directly rather than going through
        // `ParallelSinkExec`, so the ack gate has to be registered here or a
        // sink would ack an epoch on the first partition that flushed it.
        for sink in &self.sinks {
            if let Some(sink_exec) = sink.downcast_ref::<ParallelSinkExec>() {
                sink_exec.check_sink_width(input_partitions)?;
            }
        }
        for sink_name in &self.sink_names {
            register_sink_streams(sink_name, input_partitions);
        }

        // Per-(sink, partition) writer tasks and per-partition broadcasts live
        // inside `MultiSinkHandles` (created before the loop) so that:
        // 1. Fail-fast aborts sibling writers BEFORE poisoning broadcasts on
        //    any mid-stream sink failure, sink panic, or upstream error.
        // 2. Bounded runs and shutdown drains finish joining sibling writers
        //    so rebatched tails flush cleanly before surfacing any error.
        // 3. Dropping the stream early (even before its first poll) or failing
        //    mid-setup aborts spawned tasks and poisons broadcasts on Drop.
        let mut handles = MultiSinkHandles::new(input_partitions);
        let mut task_meta: std::collections::HashMap<tokio::task::Id, (usize, String)> =
            std::collections::HashMap::with_capacity(total_sinks * input_partitions);
        let input_boundedness = self.input.boundedness();

        for input_partition in 0..input_partitions {
            let data = execute_input_stream(
                Arc::clone(&self.input),
                Arc::clone(&self.schema()),
                input_partition,
                Arc::clone(&context),
            )?;

            let broadcast_stream = Arc::new(
                BroadcastStream::new(self.schema(), self.internal_buffer_size)
                    .with_upstream_metadata_id(self.upstream_metadata_id.clone()),
            );

            // Scoped to this partition: its broadcast stops once every sink has
            // finished *this* partition's stream, independent of the others.
            let completed_sinks = Arc::new(Mutex::new(0));

            for (i, sink) in self.sinks.iter().enumerate() {
                let sink = sink.clone();
                let planned_input = Arc::clone(&self.planned_input);
                let sink_name = self.sink_names.get(i).cloned().unwrap_or_default();
                let rebatch_config = self.sink_rebatch_configs[i].clone();
                // Attribute this consumer's blocked-send time to the sink it feeds
                // so a single slow sink can be pinpointed in a multi-sink topology.
                let broadcast_consumer: SendableRecordBatchStream =
                    Box::pin(broadcast_stream.add_consumer(sink_name.clone()));
                let task_context = context.clone();
                let broadcast_schema = self.schema();

                let broadcast_stream = broadcast_stream.clone();
                let completed_sinks = completed_sinks.clone();
                // Stagger flushes across every (sink, partition) stream, not just
                // across sinks, so N×M writers don't all fire at the same instant.
                let stagger_index = input_partition * total_sinks + i;
                let stagger_total = total_sinks * input_partitions;

                // Sanctioned: structured concurrency — every task lives in
                // `handles.sink_tasks`, is polled while the stream is active,
                // and is joined on EOF or aborted on mid-stream error / drop.
                let sink_name_for_meta = sink_name.clone();
                #[allow(clippy::disallowed_methods)]
                let abort_handle = handles.sink_tasks.spawn(async move {
                    let data_sink_exec = sink
                        .downcast_ref::<ParallelSinkExec>()
                        .expect("MultiSinkExec: sink must be a ParallelSinkExec");
                    let data_sink = data_sink_exec.sink_for(input_partition);

                    // Per-sink rebatching: run the broadcast consumer through an
                    // `AsyncBatchAccumulator` before it reaches the sink. Placing
                    // this upstream of the sink's own transformation chain
                    // mirrors the single-sink case where `RebatchExec` sits above
                    // any projection the sink provider attaches.
                    let sink_input_stream: SendableRecordBatchStream = if rebatch_config.is_noop() {
                        broadcast_consumer
                    } else {
                        let accumulator = AsyncBatchAccumulator::new(
                            rebatch_config
                                .batch_size
                                .map(|s| s as usize)
                                .unwrap_or(usize::MAX),
                            rebatch_config.batch_flush_interval,
                        )
                        .with_max_batch_bytes(crate::session::max_batch_bytes(&task_context))
                        .with_name(sink_name.clone())
                        .with_flush_stagger(stagger_index, stagger_total);
                        let rebatched = accumulator.process_stream(broadcast_consumer);
                        Box::pin(RecordBatchStreamAdapter::new(
                            broadcast_schema.clone(),
                            rebatched,
                        ))
                    };

                    let sink_input = data_sink_exec.input();
                    let input_stream = if Arc::ptr_eq(sink_input, &planned_input) {
                        Ok(sink_input_stream)
                    } else {
                        // Pipe broadcast data through the sink's transformation plan
                        // (e.g. a ProjectionExec for column mapping). The stream
                        // source is single-partition — this chain handles one
                        // broadcast partition — so it is executed at partition 0.
                        let stream_source =
                            Arc::new(StreamSourcePlan::new(broadcast_schema, sink_input_stream));
                        graft_broadcast_into_sink_chain(
                            Arc::clone(sink_input),
                            &planned_input,
                            stream_source,
                        )
                        .and_then(|chain| chain.execute(0, Arc::clone(&task_context)))
                    };

                    let last_marker = LastMarker::default();
                    let (stage, write_result) = match input_stream {
                        Ok(input_stream) => (
                            "write_all",
                            data_sink
                                .write_all(last_marker.track(input_stream), &task_context)
                                .await,
                        ),
                        Err(e) => ("transform chain", Err(e)),
                    };

                    // Only a successful write releases this stream's share of the
                    // ack gate. A failed stream stays required: an epoch it
                    // didn't flush may cover rows it lost, so that epoch must
                    // never be acked, even after every other stream flushed it.
                    // Either way the stream counts as done below: the
                    // broadcast's all-streams-completed stop must not stall on a
                    // failed sink.
                    if write_result.is_ok() {
                        for epoch in sink_stream_done(&sink_name, last_marker.epoch()) {
                            send_checkpoint_ack(epoch, &sink_name);
                        }
                    }
                    {
                        let mut count = completed_sinks.lock().await;
                        *count += 1;
                        if *count >= total_sinks {
                            broadcast_stream.stop();
                        }
                    }

                    let outcome = match write_result {
                        Ok(_) => {
                            debug!(
                                "MultiSinkExec [{}]: Sink completed partition {}",
                                sink_name, input_partition
                            );
                            Ok(())
                        }
                        Err(e) => {
                            tracing::warn!(
                                "MultiSinkExec [{}]: Sink {} failed: {}",
                                sink_name,
                                stage,
                                e
                            );
                            // Wrap via `Context` (not `Execution(String)`) so
                            // `StreamlingError` flags (`internal`, `retriable`)
                            // and backtraces survive the fan-out boundary.
                            Err(datafusion::error::DataFusionError::Context(
                                format!("MultiSinkExec [{sink_name}]: Sink {stage} failed"),
                                Box::new(e),
                            ))
                        }
                    };
                    (input_partition, outcome)
                });
                task_meta.insert(abort_handle.id(), (input_partition, sink_name_for_meta));
            }

            // Start broadcasting after all sink consumers are registered.
            // `MultiSinkExec` is a terminal plan root: it does not attach a
            // passthrough consumer or re-emit input `RecordBatch`es.
            broadcast_stream.start(data, &self.scope);
            handles.broadcast_streams.push(broadcast_stream);
        }

        // Race per-partition upstream error signals (zero batches, zero
        // per-batch allocations) against sink writer completion:
        // - If upstream errors, wake immediately even when every sink channel
        //   is full, abort writers BEFORE poisoning broadcasts, and surface
        //   the original upstream error directly.
        // - While upstream is still producing, any sink failure or panic aborts
        //   sibling writers FIRST and poisons every broadcast channel (`abort`)
        //   so no sibling can observe a clean EOF and emit a bogus checkpoint
        //   ack, then surfaces the error immediately instead of stranding an
        //   unbounded pipeline with a dead sink.
        // - Once upstream reaches EOF (all partitions, or the failing partition
        //   on a bounded input) or shutdown is active, join every remaining
        //   writer before yielding any failure so sibling sinks can finish
        //   flushing their rebatched tails without losing data.
        let schema = self.schema();
        let shutdown = crate::shutdown::subscribe();
        let mut upstream_errors: FuturesUnordered<_> = handles
            .broadcast_streams
            .iter()
            .map(|bs| {
                let bs = Arc::clone(bs);
                async move { bs.wait_upstream_error().await }
            })
            .collect();

        let output = async_stream::stream! {
            let mut handles = handles;
            let mut first_error: Option<datafusion::error::DataFusionError> = None;

            while !handles.sink_tasks.is_empty() {
                tokio::select! {
                    biased;
                    res = upstream_errors.next(), if !upstream_errors.is_empty() => {
                        if let Some(Some(err)) = res {
                            tracing::warn!(
                                "MultiSinkExec: upstream stream failed; failing fast: {}",
                                err
                            );
                            handles.abort_all();
                            yield Err(first_error.take().unwrap_or(err));
                            return;
                        }
                    }
                    joined = handles.sink_tasks.join_next() => {
                        if let Some(res) = joined
                            && let Some((failed_partition, e)) = extract_sink_error(res, &task_meta)
                        {
                            // A sink may finish with an upstream error before
                            // the `upstream_errors` arm is polled again on a
                            // multi-threaded runtime. Check the partition's
                            // broadcast directly so upstream errors are never
                            // misattributed to a sink or held in `drain_siblings`.
                            if let Some(upstream_err) = failed_partition
                                .and_then(|p| handles.broadcast_streams.get(p))
                                .and_then(|bs| bs.upstream_error())
                            {
                                tracing::warn!(
                                    "MultiSinkExec: upstream stream failed; failing fast: {}",
                                    upstream_err
                                );
                                handles.abort_all();
                                yield Err(first_error.take().unwrap_or(upstream_err));
                                return;
                            }

                            let all_eof = handles.broadcast_streams.iter().all(|bs| bs.is_eof());
                            let partition_at_eof = failed_partition
                                .and_then(|p| handles.broadcast_streams.get(p))
                                .is_some_and(|bs| bs.is_eof());
                            let shutting_down = *shutdown.borrow();
                            let drain_siblings = shutting_down
                                || all_eof
                                || (partition_at_eof
                                    && matches!(input_boundedness, Boundedness::Bounded));

                            if drain_siblings {
                                tracing::warn!(
                                    "MultiSinkExec: sink writer failed during drain: {}",
                                    e
                                );
                                if first_error.is_none() {
                                    first_error = Some(e);
                                }
                            } else {
                                tracing::warn!(
                                    "MultiSinkExec: sink writer failed while stream active; failing fast: {}",
                                    e
                                );
                                handles.abort_all();
                                yield Err(first_error.take().unwrap_or(e));
                                return;
                            }
                        }
                    }
                }
            }

            handles.disarm();
            if let Some(e) = first_error {
                yield Err(e);
            }
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)))
    }

    fn partition_statistics(&self, _partition: Option<usize>) -> Result<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema())))
    }
}

fn extract_sink_error(
    joined: std::result::Result<(usize, Result<()>), tokio::task::JoinError>,
    task_meta: &std::collections::HashMap<tokio::task::Id, (usize, String)>,
) -> Option<(Option<usize>, datafusion::error::DataFusionError)> {
    match joined {
        Ok((_, Ok(()))) => None,
        Ok((partition, Err(e))) => Some((Some(partition), e)),
        Err(join_err) => {
            let meta = task_meta.get(&join_err.id());
            let partition = meta.map(|(p, _)| *p);
            let msg = match meta {
                Some((p, sink_name)) => format!(
                    "MultiSinkExec [{sink_name}]: sink writer task panicked on partition {p}: {join_err}"
                ),
                None => format!("MultiSinkExec: sink writer task panicked: {join_err}"),
            };
            Some((
                partition,
                datafusion::error::DataFusionError::Execution(msg),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::catalog::TableProvider;
    use datafusion::datasource::MemTable;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::prelude::SessionContext;

    fn scan_plan() -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let mem_table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        let ctx = SessionContext::new();
        let state = ctx.state();
        futures::executor::block_on(mem_table.scan(&state, None, &[], None)).unwrap()
    }

    fn identity_projection(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let col: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(Column::new("id", 0));
        Arc::new(ProjectionExec::try_new(vec![(col, "id".to_string())], input).unwrap())
    }

    /// Collects every row it is handed, across all the concurrent `write_all`
    /// calls `MultiSinkExec` makes (one per input partition).
    #[derive(Debug)]
    struct CollectingSink {
        schema: SchemaRef,
        ids: std::sync::Mutex<Vec<i64>>,
        finished_streams: std::sync::atomic::AtomicUsize,
    }

    impl CollectingSink {
        fn new(schema: SchemaRef) -> Self {
            Self {
                schema,
                ids: std::sync::Mutex::new(Vec::new()),
                finished_streams: std::sync::atomic::AtomicUsize::new(0),
            }
        }

        fn sorted_ids(&self) -> Vec<i64> {
            let mut ids = self.ids.lock().unwrap().clone();
            ids.sort();
            ids
        }
    }

    #[async_trait]
    impl datafusion::datasource::sink::DataSink for CollectingSink {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        async fn write_all(
            &self,
            mut data: SendableRecordBatchStream,
            _context: &Arc<TaskContext>,
        ) -> Result<u64> {
            let mut count = 0;
            while let Some(batch) = futures::StreamExt::next(&mut data).await.transpose()? {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let mut ids = self.ids.lock().unwrap();
                for i in 0..batch.num_rows() {
                    ids.push(column.value(i));
                    count += 1;
                }
            }
            self.finished_streams
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(count)
        }
    }

    impl DisplayAs for CollectingSink {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "CollectingSink")
        }
    }

    fn two_partition_input() -> (Arc<dyn ExecutionPlan>, SchemaRef) {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch_for = |ids: Vec<i64>| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(ids))]).unwrap()
        };
        let input = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
            &[vec![batch_for(vec![1, 2, 3])], vec![batch_for(vec![4, 5])]],
            schema.clone(),
            None,
        )
        .unwrap();
        (input, schema)
    }

    fn multi_sink_over(
        input: Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
        names: &[&str],
    ) -> (MultiSinkExec, Vec<Arc<CollectingSink>>) {
        let collectors: Vec<Arc<CollectingSink>> = names
            .iter()
            .map(|_| Arc::new(CollectingSink::new(schema.clone())))
            .collect();
        let sinks: Vec<Arc<dyn ExecutionPlan>> = collectors
            .iter()
            .zip(names)
            .map(|(collector, name)| {
                Arc::new(ParallelSinkExec::new(
                    Arc::clone(&input),
                    collector.clone(),
                    name.to_string(),
                )) as Arc<dyn ExecutionPlan>
            })
            .collect();
        let exec = MultiSinkExec::new(
            input,
            sinks,
            names.iter().map(|n| n.to_string()).collect(),
            names.iter().map(|_| RebatchConfig::default()).collect(),
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );
        (exec, collectors)
    }

    /// `MultiSinkExec` used to demand `SinglePartition`, so the optimizer
    /// coalesced a parallel source before it ever reached the fan-out. It must
    /// now take the input at its own width.
    #[test]
    fn multi_partition_input_is_not_coalesced_before_the_fan_out() {
        use crate::operators::coalesce::StreamingCoalesceExec;
        use crate::optimizer::EnforceSinglePartitionPhysicalOptimizerRule;
        use datafusion::config::ConfigOptions;
        use datafusion::physical_optimizer::PhysicalOptimizerRule;

        let (input, schema) = two_partition_input();
        let (exec, _) = multi_sink_over(input, schema, &["sink_a", "sink_b"]);

        let optimized = EnforceSinglePartitionPhysicalOptimizerRule::new()
            .optimize(Arc::new(exec), &ConfigOptions::default())
            .unwrap();

        assert!(
            optimized.children()[0]
                .downcast_ref::<StreamingCoalesceExec>()
                .is_none(),
            "the fan-out input must keep its partitions, got {}",
            optimized.children()[0].name()
        );
        assert_eq!(
            optimized.children()[0]
                .output_partitioning()
                .partition_count(),
            2
        );
    }

    /// The property the whole fan-out rests on: every sink sees every row of
    /// every input partition. A partition dropped here is silent data loss.
    #[tokio::test]
    async fn every_sink_receives_every_input_partition() {
        let (input, schema) = two_partition_input();
        let (exec, collectors) =
            multi_sink_over(input, schema, &["fanout_sink_a", "fanout_sink_b"]);

        let ctx = datafusion::prelude::SessionContext::new();
        let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
        while (futures::StreamExt::next(&mut stream).await).is_some() {}

        for (index, collector) in collectors.iter().enumerate() {
            assert_eq!(
                collector
                    .finished_streams
                    .load(std::sync::atomic::Ordering::SeqCst),
                2,
                "sink {index} must have finished both partition streams before output ended"
            );
            assert_eq!(
                collector.sorted_ids(),
                vec![1, 2, 3, 4, 5],
                "sink {index} must receive both input partitions"
            );
        }
    }

    /// A sink bound per partition (a partitioned plugin sink, one instance per
    /// write stream) must get partition `i` on sink `i` in a fan-out too.
    #[tokio::test]
    async fn fan_out_routes_each_partition_to_its_own_sink() {
        use crate::operators::parallel_sink::ParallelSinks;
        use datafusion::datasource::sink::DataSink;

        let (input, schema) = two_partition_input();
        let per_partition: Vec<Arc<CollectingSink>> = (0..2)
            .map(|_| Arc::new(CollectingSink::new(schema.clone())))
            .collect();
        let sink_plan: Arc<dyn ExecutionPlan> = Arc::new(ParallelSinkExec::new(
            Arc::clone(&input),
            ParallelSinks::PerPartition(
                per_partition
                    .iter()
                    .map(|s| Arc::clone(s) as Arc<dyn DataSink>)
                    .collect(),
            ),
            "fanout_per_partition_sink".to_string(),
        ));
        let exec = MultiSinkExec::new(
            input,
            vec![sink_plan],
            vec!["fanout_per_partition_sink".to_string()],
            vec![RebatchConfig::default()],
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );

        let ctx = datafusion::prelude::SessionContext::new();
        let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
        while (futures::StreamExt::next(&mut stream).await).is_some() {}

        assert_eq!(per_partition[0].sorted_ids(), vec![1, 2, 3]);
        assert_eq!(per_partition[1].sorted_ids(), vec![4, 5]);
    }

    /// `MultiSinkExec` calls `write_all` directly instead of going through
    /// `ParallelSinkExec`, so it owns the ack-gate registration: without it a
    /// sink would ack an epoch on the first partition that flushed it, while the
    /// other partition still had pre-marker rows in flight.
    #[tokio::test]
    async fn fan_out_registers_an_ack_gate_per_sink() {
        use crate::checkpoints::checkpoint_management::{CheckpointEpoch, report_marker_at_sink};

        let (input, schema) = two_partition_input();
        let (exec, _) = multi_sink_over(input, schema, &["gated_fanout_sink"]);

        let ctx = datafusion::prelude::SessionContext::new();
        let _stream = exec.execute(0, ctx.task_ctx()).unwrap();

        assert!(
            !report_marker_at_sink("gated_fanout_sink", CheckpointEpoch(1)),
            "the first of two partition streams must not ack"
        );
        assert!(
            report_marker_at_sink("gated_fanout_sink", CheckpointEpoch(1)),
            "the second releases the ack"
        );
    }

    /// A `ProjectionExec` added by a sink's `insert_into` must be rewritten to
    /// the metadata-preserving `StreamingProjectionExec`, while the shared
    /// broadcast input below it stays untouched (same `Arc`).
    #[test]
    fn rewrite_replaces_sink_projection_and_keeps_shared_input() {
        let shared = scan_plan();
        let plan = identity_projection(shared.clone());

        let rewritten = rewrite_sink_transform_chain(plan, &shared).unwrap();

        assert!(
            rewritten
                .downcast_ref::<StreamingProjectionExec>()
                .is_some(),
            "expected StreamingProjectionExec at the root, got {}",
            rewritten.name()
        );
        let children = rewritten.children();
        assert_eq!(children.len(), 1);
        assert!(
            Arc::ptr_eq(children[0], &shared),
            "shared input must be forwarded untouched"
        );
    }

    /// A sink plan that adds no nodes (e.g. a webhook sink) must come back as
    /// the very same plan, preserving the `Arc::ptr_eq` transform detection.
    #[test]
    fn rewrite_is_identity_when_sink_adds_no_nodes() {
        let shared = scan_plan();

        let rewritten = rewrite_sink_transform_chain(shared.clone(), &shared).unwrap();

        assert!(
            Arc::ptr_eq(&rewritten, &shared),
            "plan without sink-side transforms must be returned as-is"
        );
    }

    /// Operators inside the shared input subtree belong to the main plan tree
    /// (the physical optimizer handles them there); the rewrite must not
    /// descend into it.
    #[test]
    fn rewrite_does_not_descend_into_shared_input() {
        let shared = identity_projection(scan_plan());
        let plan = identity_projection(shared.clone());

        let rewritten = rewrite_sink_transform_chain(plan, &shared).unwrap();

        assert!(
            rewritten
                .downcast_ref::<StreamingProjectionExec>()
                .is_some(),
            "sink-side projection must still be rewritten"
        );
        let children = rewritten.children();
        assert!(
            Arc::ptr_eq(children[0], &shared),
            "shared input subtree must not be rebuilt"
        );
        assert!(
            children[0].downcast_ref::<ProjectionExec>().is_some(),
            "nodes inside the shared input must keep their original type"
        );
    }

    #[test]
    fn graft_rejects_chain_without_the_shared_input() {
        let shared = scan_plan();
        let chain = identity_projection(scan_plan());

        let err = graft_broadcast_into_sink_chain(chain, &shared, scan_plan()).unwrap_err();

        assert!(err.to_string().contains("exactly once, found 0"), "{err}");
    }

    /// Only partition 0 of the grafted chain is executed, so a chain that
    /// repartitions the broadcast stream would drop rows.
    #[test]
    fn graft_rejects_chain_that_repartitions_the_broadcast() {
        use datafusion::physical_plan::repartition::RepartitionExec;

        let shared = scan_plan();
        let chain: Arc<dyn ExecutionPlan> = Arc::new(
            RepartitionExec::try_new(shared.clone(), Partitioning::RoundRobinBatch(4)).unwrap(),
        );

        let err = graft_broadcast_into_sink_chain(chain, &shared, scan_plan()).unwrap_err();

        assert!(err.to_string().contains("found 4 partitions"), "{err}");
    }

    /// A chain the broadcast can't be grafted into fails as an error naming
    /// the sink, not as a panic in the writer task.
    #[tokio::test]
    async fn ungraftable_sink_chain_fails_as_a_named_sink_error() {
        let (input, schema) = two_partition_input();
        let collector = Arc::new(CollectingSink::new(schema));
        let exec = MultiSinkExec::new(
            input,
            vec![Arc::new(ParallelSinkExec::new(
                identity_projection(scan_plan()),
                collector,
                "ungraftable_sink".to_string(),
            ))],
            vec!["ungraftable_sink".to_string()],
            vec![RebatchConfig::default()],
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );

        let ctx = datafusion::prelude::SessionContext::new();
        let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
        let mut error = None;
        while let Some(batch) = futures::StreamExt::next(&mut stream).await {
            if let Err(e) = batch {
                error = Some(e.to_string());
            }
        }

        let error = error.expect("the fan-out must surface the graft failure");
        assert!(error.contains("ungraftable_sink"), "{error}");
        assert!(error.contains("exactly once, found 0"), "{error}");
        assert!(error.contains("Sink transform chain failed"), "{error}");
        assert!(!error.contains("panicked"), "{error}");
    }

    #[test]
    fn validate_sink_plan_accepts_graftable_chains() {
        let shared = scan_plan();
        let schema = shared.schema();
        let sink = |input| -> Arc<dyn ExecutionPlan> {
            Arc::new(ParallelSinkExec::new(
                input,
                Arc::new(CollectingSink::new(schema.clone())),
                "valid_sink".to_string(),
            ))
        };
        let chain = rewrite_sink_transform_chain(
            identity_projection(identity_projection(shared.clone())),
            &shared,
        )
        .unwrap();

        validate_sink_plan("valid_sink", &sink(shared.clone()), &shared).unwrap();
        validate_sink_plan("valid_sink", &sink(chain), &shared).unwrap();
    }

    #[test]
    fn validate_sink_plan_names_the_sink_with_an_ungraftable_chain() {
        let shared = scan_plan();
        let sink: Arc<dyn ExecutionPlan> = Arc::new(ParallelSinkExec::new(
            identity_projection(scan_plan()),
            Arc::new(CollectingSink::new(shared.schema())),
            "ungraftable_sink".to_string(),
        ));

        let err = validate_sink_plan("ungraftable_sink", &sink, &shared).unwrap_err();

        assert!(
            err.to_string()
                .contains("sink 'ungraftable_sink' transform chain"),
            "{err}"
        );
    }

    #[test]
    fn validate_sink_plan_rejects_a_plan_that_is_not_a_parallel_sink() {
        let shared = scan_plan();

        let err = validate_sink_plan("bare_sink", &shared, &shared).unwrap_err();

        assert!(
            err.to_string()
                .contains("sink 'bare_sink' must plan to a ParallelSinkExec"),
            "{err}"
        );
    }

    #[test]
    fn with_new_children_rejects_wrong_child_count() {
        let (input, schema) = two_partition_input();
        let (exec, _) = multi_sink_over(input, schema, &["child_count_sink"]);

        let err = Arc::new(exec).with_new_children(vec![]).unwrap_err();

        assert!(err.to_string().contains("exactly 1 child, got 0"), "{err}");
    }

    /// A sink whose `insert_into` stacks two schema-changing nodes (the
    /// ClickHouse sink: `_gs_op` → `is_deleted`, then a decimal conversion)
    /// must get the broadcast stream at the bottom of its chain, not as the
    /// top node's child.
    #[tokio::test]
    async fn fan_out_feeds_broadcast_into_bottom_of_multi_node_sink_chain() {
        use arrow::array::StringArray;
        use datafusion::physical_expr::PhysicalExpr;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("_gs_op", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["c", "u", "d"])),
            ],
        )
        .unwrap();
        let source = || -> Arc<dyn ExecutionPlan> {
            datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
                &[vec![batch.clone()]],
                schema.clone(),
                None,
            )
            .unwrap()
        };
        let input = source();

        let column = |name: &str, index: usize| -> Arc<dyn PhysicalExpr> {
            Arc::new(Column::new(name, index))
        };
        let replaces_op = Arc::new(
            ProjectionExec::try_new(
                vec![
                    (column("id", 0), "id".to_string()),
                    (column("_gs_op", 1), "is_deleted".to_string()),
                ],
                Arc::clone(&input),
            )
            .unwrap(),
        );
        let reads_is_deleted = Arc::new(
            ProjectionExec::try_new(
                vec![
                    (column("id", 0), "id".to_string()),
                    (column("is_deleted", 1), "is_deleted".to_string()),
                ],
                replaces_op,
            )
            .unwrap(),
        );
        let chain = rewrite_sink_transform_chain(reads_is_deleted, &input).unwrap();

        let chained = Arc::new(CollectingSink::new(chain.schema()));
        let plain = Arc::new(CollectingSink::new(schema.clone()));
        let exec = MultiSinkExec::new(
            Arc::clone(&input),
            vec![
                Arc::new(ParallelSinkExec::new(
                    chain,
                    chained.clone(),
                    "chained_sink".to_string(),
                )),
                Arc::new(ParallelSinkExec::new(
                    Arc::clone(&input),
                    plain.clone(),
                    "plain_sink".to_string(),
                )),
            ],
            vec!["chained_sink".to_string(), "plain_sink".to_string()],
            vec![RebatchConfig::default(), RebatchConfig::default()],
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );

        // The physical optimizer rebuilds the fan-out over a new input `Arc`;
        // the sink chains still point at the planned one.
        let exec = Arc::new(exec).with_new_children(vec![source()]).unwrap();

        let ctx = datafusion::prelude::SessionContext::new();
        let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
        while let Some(batch) = futures::StreamExt::next(&mut stream).await {
            batch.unwrap();
        }

        assert_eq!(chained.sorted_ids(), vec![1, 2, 3]);
        assert_eq!(plain.sorted_ids(), vec![1, 2, 3]);
    }

    #[derive(Debug)]
    struct FailingSink {
        schema: SchemaRef,
        /// Optional gate to wait on before returning the error (used to test
        /// post-EOF tail-flush failures vs immediate mid-stream failures).
        fail_after_eof: bool,
        panic_instead: bool,
        message: &'static str,
    }

    #[async_trait]
    impl datafusion::datasource::sink::DataSink for FailingSink {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        async fn write_all(
            &self,
            mut data: SendableRecordBatchStream,
            _context: &Arc<TaskContext>,
        ) -> Result<u64> {
            if self.fail_after_eof {
                while (futures::StreamExt::next(&mut data).await).is_some() {}
            }
            if self.panic_instead {
                panic!("{}", self.message);
            }
            Err(datafusion::error::DataFusionError::Execution(
                self.message.to_string(),
            ))
        }
    }

    impl DisplayAs for FailingSink {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "FailingSink")
        }
    }

    /// Sink that delays briefly after EOF before recording its rows, simulating
    /// a sibling sink flushing its rebatched tail during shutdown drain.
    #[derive(Debug)]
    struct DelayedTailFlushSink {
        schema: SchemaRef,
        delay: std::time::Duration,
        flushed_rows: std::sync::atomic::AtomicU64,
    }

    #[async_trait]
    impl datafusion::datasource::sink::DataSink for DelayedTailFlushSink {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        async fn write_all(
            &self,
            mut data: SendableRecordBatchStream,
            _context: &Arc<TaskContext>,
        ) -> Result<u64> {
            let mut count = 0u64;
            while let Some(batch) = futures::StreamExt::next(&mut data).await.transpose()? {
                count += batch.num_rows() as u64;
            }
            tokio::time::sleep(self.delay).await;
            self.flushed_rows
                .fetch_add(count, std::sync::atomic::Ordering::SeqCst);
            Ok(count)
        }
    }

    impl DisplayAs for DelayedTailFlushSink {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "DelayedTailFlushSink")
        }
    }

    /// Unbounded single-partition input stream that yields one batch and then
    /// stays open indefinitely (like a live streaming source idle at chain tip).
    fn unbounded_one_batch_input(schema: SchemaRef) -> Arc<dyn ExecutionPlan> {
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2]))])
                .unwrap();
        let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            schema.clone(),
            async_stream::stream! {
                yield Ok(batch);
                std::future::pending::<()>().await;
            },
        ));
        Arc::new(StreamSourcePlan::new(schema, stream))
    }

    /// Regression test: on an unbounded streaming pipeline, if one sink fails
    /// mid-stream while a sibling sink keeps running, `MultiSinkExec` must fail
    /// fast instead of staying alive forever with checkpoints timing out.
    #[tokio::test]
    async fn unbounded_stream_fails_fast_when_a_sink_errors() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let input = unbounded_one_batch_input(schema.clone());
        let healthy = Arc::new(CollectingSink::new(schema.clone()));
        let failing = Arc::new(FailingSink {
            schema: schema.clone(),
            fail_after_eof: false,
            panic_instead: false,
            message: "schema registry 50002 timeout",
        });

        let sinks: Vec<Arc<dyn ExecutionPlan>> = vec![
            Arc::new(ParallelSinkExec::new(
                Arc::clone(&input),
                healthy,
                "healthy_sink".to_string(),
            )),
            Arc::new(ParallelSinkExec::new(
                Arc::clone(&input),
                failing,
                "failing_sink".to_string(),
            )),
        ];
        let exec = MultiSinkExec::new(
            input,
            sinks,
            vec!["healthy_sink".to_string(), "failing_sink".to_string()],
            vec![RebatchConfig::default(), RebatchConfig::default()],
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );

        let ctx = SessionContext::new();
        let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while let Some(item) = futures::StreamExt::next(&mut stream).await {
                item?;
            }
            Ok::<(), datafusion::error::DataFusionError>(())
        })
        .await
        .expect("MultiSinkExec must fail fast on an unbounded stream, not hang");

        let err = result.expect_err("expected failing sink error to surface");
        let msg = err.to_string();
        assert!(
            msg.contains("failing_sink") && msg.contains("schema registry 50002 timeout"),
            "expected sink error detail, got: {msg}"
        );
    }

    /// A panicked sink task on an unbounded stream must also fail fast rather
    /// than silently dropping out of the fan-out.
    #[tokio::test]
    async fn unbounded_stream_fails_fast_when_a_sink_panics() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let input = unbounded_one_batch_input(schema.clone());
        let healthy = Arc::new(CollectingSink::new(schema.clone()));
        let panicking = Arc::new(FailingSink {
            schema: schema.clone(),
            fail_after_eof: false,
            panic_instead: true,
            message: "boom in sink writer",
        });

        let sinks: Vec<Arc<dyn ExecutionPlan>> = vec![
            Arc::new(ParallelSinkExec::new(
                Arc::clone(&input),
                healthy,
                "healthy_sink_panic".to_string(),
            )),
            Arc::new(ParallelSinkExec::new(
                Arc::clone(&input),
                panicking,
                "panicking_sink".to_string(),
            )),
        ];
        let exec = MultiSinkExec::new(
            input,
            sinks,
            vec![
                "healthy_sink_panic".to_string(),
                "panicking_sink".to_string(),
            ],
            vec![RebatchConfig::default(), RebatchConfig::default()],
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );

        let ctx = SessionContext::new();
        let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while let Some(item) = futures::StreamExt::next(&mut stream).await {
                item?;
            }
            Ok::<(), datafusion::error::DataFusionError>(())
        })
        .await
        .expect("MultiSinkExec must fail fast when a sink task panics");

        let err = result.expect_err("expected sink panic error to surface");
        assert!(
            err.to_string().contains("panicked"),
            "expected panic error, got: {err}"
        );
    }

    /// When upstream has already ended (bounded run / shutdown drain) and one
    /// sink errors during tail flush, sibling sinks must still finish flushing
    /// their tails before the error is yielded.
    #[tokio::test]
    async fn bounded_drain_joins_sibling_tail_flush_before_yielding_error() {
        let (input, schema) = two_partition_input();
        let slow_healthy = Arc::new(DelayedTailFlushSink {
            schema: schema.clone(),
            delay: std::time::Duration::from_millis(80),
            flushed_rows: std::sync::atomic::AtomicU64::new(0),
        });
        let tail_failing = Arc::new(FailingSink {
            schema: schema.clone(),
            fail_after_eof: true,
            panic_instead: false,
            message: "tail flush failed",
        });

        let sinks: Vec<Arc<dyn ExecutionPlan>> = vec![
            Arc::new(ParallelSinkExec::new(
                Arc::clone(&input),
                slow_healthy.clone(),
                "slow_healthy_tail".to_string(),
            )),
            Arc::new(ParallelSinkExec::new(
                Arc::clone(&input),
                tail_failing,
                "tail_failing_sink".to_string(),
            )),
        ];
        let exec = MultiSinkExec::new(
            input,
            sinks,
            vec![
                "slow_healthy_tail".to_string(),
                "tail_failing_sink".to_string(),
            ],
            vec![RebatchConfig::default(), RebatchConfig::default()],
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );

        let ctx = SessionContext::new();
        let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
        let mut got_err = None;
        while let Some(item) = futures::StreamExt::next(&mut stream).await {
            if let Err(e) = item {
                got_err = Some(e);
                break;
            }
        }

        let err = got_err.expect("expected tail flush error to surface");
        assert!(
            err.to_string().contains("tail flush failed"),
            "unexpected error: {err}"
        );
        assert_eq!(
            slow_healthy
                .flushed_rows
                .load(std::sync::atomic::Ordering::SeqCst),
            5,
            "sibling sink must finish flushing all 5 rows before error is yielded"
        );
    }

    /// Bounded post-EOF sink panic must still allow sibling sinks to finish
    /// flushing their tails AND identify the panicking sink and partition.
    #[tokio::test]
    async fn bounded_drain_panic_joins_sibling_tail_flush_and_names_sink() {
        let (input, schema) = two_partition_input();
        let slow_healthy = Arc::new(DelayedTailFlushSink {
            schema: schema.clone(),
            delay: std::time::Duration::from_millis(80),
            flushed_rows: std::sync::atomic::AtomicU64::new(0),
        });
        let tail_panicking = Arc::new(FailingSink {
            schema: schema.clone(),
            fail_after_eof: true,
            panic_instead: true,
            message: "tail panic boom",
        });

        let sinks: Vec<Arc<dyn ExecutionPlan>> = vec![
            Arc::new(ParallelSinkExec::new(
                Arc::clone(&input),
                slow_healthy.clone(),
                "slow_healthy_tail_panic".to_string(),
            )),
            Arc::new(ParallelSinkExec::new(
                Arc::clone(&input),
                tail_panicking,
                "tail_panicking_sink".to_string(),
            )),
        ];
        let exec = MultiSinkExec::new(
            input,
            sinks,
            vec![
                "slow_healthy_tail_panic".to_string(),
                "tail_panicking_sink".to_string(),
            ],
            vec![RebatchConfig::default(), RebatchConfig::default()],
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );

        let ctx = SessionContext::new();
        let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
        let mut got_err = None;
        while let Some(item) = futures::StreamExt::next(&mut stream).await {
            if let Err(e) = item {
                got_err = Some(e);
                break;
            }
        }

        let err = got_err.expect("expected tail panic error to surface");
        let msg = err.to_string();
        assert!(
            msg.contains("tail_panicking_sink") && msg.contains("panicked"),
            "expected sink name and panic detail, got: {msg}"
        );
        assert_eq!(
            slow_healthy
                .flushed_rows
                .load(std::sync::atomic::Ordering::SeqCst),
            5,
            "sibling sink must finish flushing all 5 rows even when peer panics after EOF"
        );
    }

    /// `StreamlingError` user-error flags must survive `MultiSinkExec` so user
    /// misconfigurations (e.g. missing `schema_registry_url` or HTTP 409) are
    /// not flattened into internal engine errors.
    #[tokio::test]
    async fn multi_sink_preserves_streamling_user_error_classification() {
        #[derive(Debug)]
        struct UserErrorSink {
            schema: SchemaRef,
        }

        #[async_trait]
        impl datafusion::datasource::sink::DataSink for UserErrorSink {
            fn schema(&self) -> &SchemaRef {
                &self.schema
            }

            async fn write_all(
                &self,
                _data: SendableRecordBatchStream,
                _context: &Arc<TaskContext>,
            ) -> Result<u64> {
                Err(crate::streamling_user_err!("bad user schema config").into())
            }
        }

        impl DisplayAs for UserErrorSink {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, "UserErrorSink")
            }
        }

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let input = unbounded_one_batch_input(schema.clone());
        let healthy = Arc::new(CollectingSink::new(schema.clone()));
        let user_err = Arc::new(UserErrorSink {
            schema: schema.clone(),
        });

        let sinks: Vec<Arc<dyn ExecutionPlan>> = vec![
            Arc::new(ParallelSinkExec::new(
                Arc::clone(&input),
                healthy,
                "healthy_user_err".to_string(),
            )),
            Arc::new(ParallelSinkExec::new(
                Arc::clone(&input),
                user_err,
                "user_err_sink".to_string(),
            )),
        ];
        let exec = MultiSinkExec::new(
            input,
            sinks,
            vec!["healthy_user_err".to_string(), "user_err_sink".to_string()],
            vec![RebatchConfig::default(), RebatchConfig::default()],
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );

        let ctx = SessionContext::new();
        let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
        let err = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while let Some(item) = futures::StreamExt::next(&mut stream).await {
                item?;
            }
            Ok::<(), datafusion::error::DataFusionError>(())
        })
        .await
        .expect("should fail fast")
        .expect_err("should surface user error");

        let se: crate::error::StreamlingError = err.into();
        assert!(
            !se.is_internal(),
            "user error flag must survive MultiSinkExec, got: {se:#}"
        );
        assert!(format!("{se:#}").contains("bad user schema config"));
    }

    /// `BroadcastStream::abort` must poison every consumer so it ends in `Err`
    /// rather than clean `None` — preventing aborted sibling sinks from flushing
    /// a truncated stream and acking checkpoints.
    #[tokio::test]
    async fn broadcast_abort_poisons_consumers_so_they_never_see_clean_eof() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let bs = BroadcastStream::new(schema, 4);
        let mut consumer = bs.add_consumer("sibling_sink".to_string());

        bs.abort();

        let item = futures::StreamExt::next(&mut consumer)
            .await
            .expect("aborted consumer must yield an error before terminating");
        assert!(
            item.is_err(),
            "aborted consumer must yield Err, never clean EOF"
        );
    }

    /// Regression: `MultiSinkExec` is a terminal plan root and must NOT pass
    /// input `RecordBatch`es through its output stream. Re-emitting every input
    /// batch caused `datafusion::physical_plan::collect` to accumulate every
    /// batch ever processed in RAM until OOM.
    #[tokio::test]
    async fn multi_sink_does_not_reemit_input_batches() {
        let (input, schema) = two_partition_input();
        let (exec, collectors) =
            multi_sink_over(input, schema, &["no_reemit_sink_a", "no_reemit_sink_b"]);

        let ctx = SessionContext::new();
        let output = datafusion::physical_plan::collect(Arc::new(exec), ctx.task_ctx())
            .await
            .unwrap();

        assert!(
            output.is_empty(),
            "terminal MultiSinkExec must not re-emit input batches (got {} batch(es))",
            output.len()
        );
        for collector in &collectors {
            assert_eq!(collector.sorted_ids(), vec![1, 2, 3, 4, 5]);
        }
    }

    /// `MultiSinkExec::execute` must reject an empty sink list rather than
    /// starting broadcasts with no consumers.
    #[test]
    fn execute_rejects_empty_sinks() {
        let (input, _schema) = two_partition_input();
        let exec = MultiSinkExec::new(
            input,
            vec![],
            vec![],
            vec![],
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );
        let ctx = SessionContext::new();
        let err = exec
            .execute(0, ctx.task_ctx())
            .err()
            .expect("empty sink list must be rejected at execute time");
        assert!(
            err.to_string().contains("at least one sink"),
            "unexpected error: {err}"
        );
    }

    /// Regression: when every sink channel is full and blocked (e.g.,
    /// `ClickHouseSink` retrying until shutdown) and upstream yields an error,
    /// `MultiSinkExec` must fail fast via the broadcast upstream-error signal
    /// instead of deadlocking, and must surface the original upstream error
    /// directly without blaming a sink.
    #[tokio::test]
    async fn upstream_error_fails_fast_even_when_all_sinks_are_blocked() {
        #[derive(Debug)]
        struct BlockedSink {
            schema: SchemaRef,
        }

        #[async_trait]
        impl datafusion::datasource::sink::DataSink for BlockedSink {
            fn schema(&self) -> &SchemaRef {
                &self.schema
            }

            async fn write_all(
                &self,
                _data: SendableRecordBatchStream,
                _context: &Arc<TaskContext>,
            ) -> Result<u64> {
                // Never polls `_data`, leaving the capacity-1 broadcast channel full.
                std::future::pending::<Result<u64>>().await
            }
        }

        impl DisplayAs for BlockedSink {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, "BlockedSink")
            }
        }

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))])
            .unwrap();
        let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            schema.clone(),
            async_stream::stream! {
                yield Ok(batch);
                yield Err(DataFusionError::Execution("upstream source exploded".to_string()));
            },
        ));
        let input: Arc<dyn ExecutionPlan> = Arc::new(StreamSourcePlan::new(schema.clone(), stream));
        let sink: Arc<dyn ExecutionPlan> = Arc::new(ParallelSinkExec::new(
            Arc::clone(&input),
            Arc::new(BlockedSink {
                schema: schema.clone(),
            }),
            "blocked_sink".to_string(),
        ));
        let exec = MultiSinkExec::new(
            input,
            vec![sink],
            vec!["blocked_sink".to_string()],
            vec![RebatchConfig::default()],
            1, // capacity 1 so the first Ok batch fills the channel completely
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );

        let ctx = SessionContext::new();
        let mut out = exec.execute(0, ctx.task_ctx()).unwrap();
        let err = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while let Some(item) = futures::StreamExt::next(&mut out).await {
                item?;
            }
            Ok::<(), DataFusionError>(())
        })
        .await
        .expect("upstream error must not deadlock when all sinks are blocked")
        .expect_err("upstream error must surface");

        let msg = err.to_string();
        assert!(msg.contains("upstream source exploded"), "got: {msg}");
        assert!(
            !msg.contains("Sink write_all failed"),
            "upstream error must not be misattributed to a sink: {msg}"
        );
    }

    /// Regression: when upstream yields `Some(Err(e))` followed by `None` on an
    /// unbounded stream while a sibling sink is still busy, `MultiSinkExec`
    /// must fail fast instead of seeing `eof = true` and waiting for siblings
    /// to drain.
    #[tokio::test]
    async fn upstream_error_does_not_fall_into_drain_siblings() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))])
            .unwrap();
        let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            schema.clone(),
            async_stream::stream! {
                yield Ok(batch);
                yield Err(DataFusionError::Execution("transform failed".to_string()));
            },
        ));
        let input: Arc<dyn ExecutionPlan> = Arc::new(StreamSourcePlan::new(schema.clone(), stream));
        let slow_sink = Arc::new(DelayedTailFlushSink {
            schema: schema.clone(),
            delay: std::time::Duration::from_secs(30),
            flushed_rows: std::sync::atomic::AtomicU64::new(0),
        });
        let fast_sink = Arc::new(CollectingSink::new(schema.clone()));

        let exec = MultiSinkExec::new(
            Arc::clone(&input),
            vec![
                Arc::new(ParallelSinkExec::new(
                    Arc::clone(&input),
                    slow_sink,
                    "slow_sibling".to_string(),
                )),
                Arc::new(ParallelSinkExec::new(
                    Arc::clone(&input),
                    fast_sink,
                    "fast_sibling".to_string(),
                )),
            ],
            vec!["slow_sibling".to_string(), "fast_sibling".to_string()],
            vec![RebatchConfig::default(), RebatchConfig::default()],
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );

        let ctx = SessionContext::new();
        let mut out = exec.execute(0, ctx.task_ctx()).unwrap();
        let err = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while let Some(item) = futures::StreamExt::next(&mut out).await {
                item?;
            }
            Ok::<(), DataFusionError>(())
        })
        .await
        .expect("upstream error must fail fast, not wait 30s for slow sibling drain")
        .expect_err("upstream error must surface");
        assert!(err.to_string().contains("transform failed"), "{err}");
    }

    /// Dropping a `MultiSinkExec` stream before completion — including before
    /// its first poll — must abort spawned sink tasks via `MultiSinkHandles`.
    #[tokio::test]
    async fn dropping_unpolled_multi_sink_stream_aborts_sink_tasks() {
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let started = Arc::new(tokio::sync::Notify::new());

        struct DropGuard(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for DropGuard {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }

        #[derive(Debug)]
        struct GuardedWaitingSink {
            schema: SchemaRef,
            dropped: Arc<std::sync::atomic::AtomicBool>,
            started: Arc<tokio::sync::Notify>,
        }

        #[async_trait]
        impl datafusion::datasource::sink::DataSink for GuardedWaitingSink {
            fn schema(&self) -> &SchemaRef {
                &self.schema
            }

            async fn write_all(
                &self,
                _data: SendableRecordBatchStream,
                _context: &Arc<TaskContext>,
            ) -> Result<u64> {
                let _guard = DropGuard(Arc::clone(&self.dropped));
                self.started.notify_one();
                std::future::pending::<Result<u64>>().await
            }
        }

        impl DisplayAs for GuardedWaitingSink {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, "GuardedWaitingSink")
            }
        }

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let input = unbounded_one_batch_input(schema.clone());
        let exec = MultiSinkExec::new(
            Arc::clone(&input),
            vec![Arc::new(ParallelSinkExec::new(
                Arc::clone(&input),
                Arc::new(GuardedWaitingSink {
                    schema: schema.clone(),
                    dropped: Arc::clone(&dropped),
                    started: Arc::clone(&started),
                }),
                "guarded_sink".to_string(),
            ))],
            vec!["guarded_sink".to_string()],
            vec![RebatchConfig::default()],
            4,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        );

        let ctx = SessionContext::new();
        let stream = exec.execute(0, ctx.task_ctx()).unwrap();
        started.notified().await;
        // Drop without ever polling `stream`.
        drop(stream);

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while !dropped.load(std::sync::atomic::Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("dropping unpolled MultiSinkExec stream must abort spawned sink tasks");
    }
}
