//! Scan sharing allows multiple sub-pipelines to reuse the same source scan.
//! This is useful for many sources. E.g., in case Kafka sources where we want to read from a topic
//! only once even if multiple downstream transforms/sinks consume from it.

use crate::operators::broadcast::broadcast_stream::{BroadcastConsumer, BroadcastStream};
use crate::operators::wrapping::{WrappingExec, WrappingRole};
use crate::optimizer::attribute_scan_shared_producer_base_exec;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DFSchemaRef, internal_err};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore,
};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use datafusion::prelude::SessionConfig;
use futures::StreamExt;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fmt::Debug;
use std::sync::{Arc, Mutex, OnceLock};
use tracing::{debug, info};

/// Which nodes of a pipeline have several readers, and the plans those share.
///
/// Only the physical plans tell how often a node is read: the optimizer drops
/// the branches that yield nothing, and plans a CTE once per use. So the
/// pipeline is planned with every node unshared, and planned again with those
/// shared that [`Self::settle`] found several readers of.
#[derive(Clone, Debug, Default)]
pub struct SharedSourceRegistry {
    planning: Arc<Mutex<Planning>>,
    /// DataPath-stage scope the broadcast driver tasks spawn through. Set by
    /// the run loop right after construction; the detached fallback covers
    /// direct-construction tests (equivalent to the raw spawn it replaced).
    scope: Arc<OnceLock<Arc<crate::shutdown::ComponentScope>>>,
    of_subquery: bool,
}

/// Nodes go by their metric key.
#[derive(Debug, Default)]
struct Planning {
    shared: HashSet<String>,
    handles: HashMap<String, Arc<SharedSourceHandle>>,
    /// The plans of the unshared transforms. A node that wraps another plans it
    /// again, so without these a chain of transforms takes exponential time.
    unshared: HashMap<String, Arc<dyn ExecutionPlan>>,
}

impl SharedSourceRegistry {
    /// Attach the run loop's scope for shared-scan broadcast drivers. First
    /// caller wins; later calls are no-ops (the registry is cloned freely).
    pub fn set_scope(&self, scope: Arc<crate::shutdown::ComponentScope>) {
        let _ = self.scope.set(scope);
    }

    fn scope(&self) -> Arc<crate::shutdown::ComponentScope> {
        self.scope
            .get_or_init(|| crate::shutdown::ComponentScope::detached("shared-scans"))
            .clone()
    }

    fn planning(&self) -> std::sync::MutexGuard<'_, Planning> {
        self.planning.lock().expect("scan sharing lock poisoned")
    }

    pub(crate) fn is_shared(&self, name: &str) -> bool {
        self.planning().shared.contains(name)
    }

    #[cfg(test)]
    pub(crate) fn mark_shared(&self, name: &str) {
        self.planning().shared.insert(name.to_string());
    }

    /// The handle of the shared node `name`, once it is planned.
    pub(crate) fn handle(&self, name: &str) -> Option<Arc<SharedSourceHandle>> {
        self.planning().handles.get(name).cloned()
    }

    /// Shares `base_exec`, the plan of the node `name`, or the one that was
    /// planned meanwhile.
    ///
    /// The optimizer doesn't reach a shared plan, so the edges inside it get
    /// their `downstream_id` here. Those of the node itself come from the
    /// `BroadcastStream`, one per consumer.
    pub(crate) fn share(
        &self,
        name: &str,
        schema: SchemaRef,
        base_exec: Arc<dyn ExecutionPlan>,
        channel_capacity: usize,
    ) -> Result<Arc<SharedSourceHandle>> {
        let handle = Arc::new(SharedSourceHandle::new(
            schema,
            attribute_scan_shared_producer_base_exec(base_exec)?,
            channel_capacity,
            Some(Arc::from(name)),
            self.scope(),
        ));
        let mut planning = self.planning();
        let handle = planning.handles.entry(name.to_string()).or_insert(handle);
        Ok(Arc::clone(handle))
    }

    /// The plan of the unshared transform `name`, once it is planned.
    pub(crate) fn unshared(&self, name: &str) -> Option<Arc<dyn ExecutionPlan>> {
        self.planning().unshared.get(name).cloned()
    }

    pub(crate) fn keep_unshared(&self, name: &str, plan: &Arc<dyn ExecutionPlan>) {
        let plan = Arc::clone(plan);
        self.planning().unshared.insert(name.to_string(), plan);
    }

    /// Counts the readers of every node in `plans`, which are all plans of the
    /// pipeline. If an unshared node has several, returns `false`: it is shared
    /// from now on, and the pipeline is to be planned again. Otherwise the
    /// shared scans wait for as many consumers as they have readers.
    pub fn settle<'a>(&self, plans: impl IntoIterator<Item = &'a Arc<dyn ExecutionPlan>>) -> bool {
        let mut readers = HashMap::new();
        for plan in plans {
            count_readers(plan, &mut readers);
        }
        let mut planning = self.planning();
        // A plan that nothing reads must not outlive the planning: its sources
        // count as still to read.
        let handles = std::mem::take(&mut planning.handles);
        planning.unshared.clear();
        let shared_before = planning.shared.len();
        let several = readers.iter().filter(|(_, readers)| **readers > 1);
        planning
            .shared
            .extend(several.map(|(name, _)| name.clone()));
        if planning.shared.len() > shared_before {
            return false;
        }
        for (name, handle) in handles {
            if let Some(readers) = readers.get(&name) {
                info!("'{name}' has {readers} consumers, which share one scan");
                handle.expect_consumers(*readers);
            }
        }
        true
    }
}

/// Adds the readers of each node in `plan` to `readers`. What a node reads
/// counts once, however many read the node.
fn count_readers(plan: &Arc<dyn ExecutionPlan>, readers: &mut HashMap<String, usize>) {
    // Its subqueries have scans of their own, see [`UnsharedPlan`].
    if let Some(exec) = plan.downcast_ref::<ScalarSubqueryExec>() {
        return count_readers(exec.input(), readers);
    }
    if let Some(shared) = plan.downcast_ref::<BroadcastingExec>() {
        return count_readers(&shared.handle.base_exec, readers);
    }
    let Some(node) = plan.downcast_ref::<WrappingExec>() else {
        for child in plan.children() {
            count_readers(child, readers);
        }
        return;
    };
    // A source has another wrapper on top of this one.
    if !matches!(node.role(), WrappingRole::SourceInput { .. }) {
        let readers = readers
            .entry(node.reference_name().to_string())
            .or_default();
        *readers += 1;
        if *readers > 1 {
            return;
        }
    }
    count_readers(node.inner(), readers);
}

/// A subquery whose plan shares no scan with the rest of the pipeline. The
/// input of a transform is not read before its subqueries have their value, and
/// a shared scan waits until all its readers read.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
struct UnsharedPlan(Arc<LogicalPlan>);

/// `plan` with a scan of its own for each of its subqueries.
pub(crate) fn unshare_subqueries(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_down(|plan| {
        plan.map_expressions(|expr| {
            expr.transform_down(|expr| match expr {
                Expr::ScalarSubquery(subquery) => {
                    let node = Arc::new(UnsharedPlan(Arc::clone(&subquery.subquery)));
                    let plan = LogicalPlan::Extension(Extension { node });
                    let subquery = subquery.with_plan(Arc::new(plan));
                    Ok(Transformed::yes(Expr::ScalarSubquery(subquery)))
                }
                expr => Ok(Transformed::no(expr)),
            })
        })
    })
    .data()
}

impl UserDefinedLogicalNodeCore for UnsharedPlan {
    fn name(&self) -> &str {
        "UnsharedPlan"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.0.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "UnsharedPlan")
    }

    fn with_exprs_and_inputs(&self, _: Vec<Expr>, _: Vec<LogicalPlan>) -> Result<Self> {
        Ok(self.clone())
    }
}

/// Whether `config` plans a subquery. Its scans feed no side outputs: the rest
/// of the pipeline applies the rows it reads, in their order.
pub(crate) fn plans_subquery(config: &SessionConfig) -> bool {
    let registry = config.get_extension::<SharedSourceRegistry>();
    registry.is_some_and(|registry| registry.of_subquery)
}

pub struct UnsharedPlanner {}

#[async_trait]
impl ExtensionPlanner for UnsharedPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        _physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(UnsharedPlan(plan)) = node.as_any().downcast_ref() else {
            return Ok(None);
        };
        let mut state = session_state.clone();
        state
            .config_mut()
            .set_extension(Arc::new(SharedSourceRegistry {
                of_subquery: true,
                ..Default::default()
            }));
        planner.create_physical_plan(plan, &state).await.map(Some)
    }
}

/// Broadcast state for one partition of the shared base plan.
#[derive(Default)]
struct PartitionBroadcast {
    stream: Option<Arc<BroadcastStream>>,
    started: bool,
    registered_consumers: usize,
}

/// Handle for a shared source that manages broadcasting to multiple consumers.
///
/// Partition j of the base plan is broadcast to partition j of every consumer,
/// so a parallel source stays parallel through scan sharing.
pub struct SharedSourceHandle {
    schema: SchemaRef,
    base_exec: Arc<dyn ExecutionPlan>,
    /// One independent broadcast per base-plan partition.
    partitions: Mutex<Vec<PartitionBroadcast>>,
    channel_capacity: usize,
    /// Number of consumer plans, once all are planned. Each executes every
    /// partition, so this is also the count a single partition waits for.
    expected_consumers: OnceLock<usize>,
    /// `metric_metadata_id` (metric_key form) of the shared producer, threaded
    /// into the `BroadcastStream` so per-consumer blocked-send time is attributed
    /// to the producer.
    upstream_metadata_id: Option<Arc<str>>,
    scope: Arc<crate::shutdown::ComponentScope>,
}

impl Debug for SharedSourceHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedSourceHandle")
            .field("schema", &self.schema)
            .field("channel_capacity", &self.channel_capacity)
            .field("expected", &self.expected_consumers.get())
            .field("partitions", &self.partition_count())
            .finish()
    }
}

impl SharedSourceHandle {
    pub fn new(
        schema: SchemaRef,
        base_exec: Arc<dyn ExecutionPlan>,
        channel_capacity: usize,
        upstream_metadata_id: Option<Arc<str>>,
        scope: Arc<crate::shutdown::ComponentScope>,
    ) -> Self {
        let base_partitions = base_exec.output_partitioning().partition_count().max(1);
        Self {
            schema,
            base_exec,
            partitions: Mutex::new(
                (0..base_partitions)
                    .map(|_| PartitionBroadcast::default())
                    .collect(),
            ),
            channel_capacity,
            expected_consumers: OnceLock::new(),
            upstream_metadata_id,
            scope,
        }
    }

    fn expect_consumers(&self, consumers: usize) {
        let _ = self.expected_consumers.set(consumers);
    }

    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    pub fn base_exec(&self) -> Arc<dyn ExecutionPlan> {
        self.base_exec.clone()
    }

    pub fn partition_count(&self) -> usize {
        self.partitions.lock().unwrap().len()
    }

    #[cfg(test)]
    fn partition_started(&self, partition: usize) -> bool {
        self.partitions.lock().unwrap()[partition].started
    }

    /// Register a consumer on `partition` and hand back its receiving end.
    ///
    /// The partition's broadcast starts as soon as every expected consumer has
    /// registered on it — batches sent before a consumer registers would be lost,
    /// so the base plan must not be polled until the last one arrives.
    pub fn add_consumer(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
        downstream_id: String,
    ) -> Result<BroadcastConsumer> {
        let Some(&expected) = self.expected_consumers.get() else {
            return internal_err!("shared source is read before its consumers are counted");
        };
        let mut partitions = self.partitions.lock().unwrap();
        let partition_count = partitions.len();
        let Some(state) = partitions.get_mut(partition) else {
            return internal_err!(
                "shared source has {partition_count} partition(s), got request for partition {partition}"
            );
        };

        let upstream_metadata_id = self.upstream_metadata_id.clone();
        let schema = self.schema.clone();
        let channel_capacity = self.channel_capacity;
        let broadcast = state
            .stream
            .get_or_insert_with(|| {
                Arc::new(
                    BroadcastStream::new(schema, channel_capacity)
                        .with_upstream_metadata_id(upstream_metadata_id),
                )
            })
            .clone();
        let consumer = broadcast.add_consumer(downstream_id);

        state.registered_consumers += 1;
        if !state.started && state.registered_consumers >= expected {
            state.started = true;
            debug!(
                "All {} consumers registered on shared-source partition {}, starting broadcast",
                expected, partition
            );
            let source_stream = self.base_exec.execute(partition, context)?;
            broadcast.start(source_stream, &self.scope);
        } else {
            debug!(
                "Shared-source partition {}: {}/{} consumers registered",
                partition, state.registered_consumers, expected
            );
        }

        Ok(consumer)
    }
}

/// Execution plan that broadcasts data from a source to multiple consumers.
///
/// A shared source broadcasts full rows so that consumers with different column
/// projections can share one scan. Each consumer applies its own `projection`
/// (column indices into the shared source's full schema) to the broadcast batches,
/// keeping the physical schema aligned with the logical plan — which DataFusion 54
/// strictly enforces for extension nodes. Projecting inside this operator (rather
/// than wrapping it in a separate projection node) preserves the broadcast
/// consumer-registration timing and the per-batch schema metadata that carries
/// streamling's checkpoint signals.
#[derive(Debug, Clone)]
pub struct BroadcastingExec {
    handle: Arc<SharedSourceHandle>,
    /// Column indices into the shared source's full schema, or `None` for all columns.
    projection: Option<Arc<[usize]>>,
    /// Output schema after applying `projection` (full schema when `None`).
    schema: SchemaRef,
    cache: Arc<PlanProperties>,
    /// Plain name of the consumer this leaf feeds, stamped by the
    /// `DownstreamAttributionRule` and passed to `add_consumer` so blocked-send
    /// time carries `downstream_id`.
    downstream_id: Option<String>,
}

impl BroadcastingExec {
    pub fn new(handle: Arc<SharedSourceHandle>, projection: Option<Vec<usize>>) -> Result<Self> {
        let projection: Option<Arc<[usize]>> = projection.map(Arc::from);
        let schema: SchemaRef = match &projection {
            Some(indices) => Arc::new(handle.schema().project(indices)?),
            None => handle.schema(),
        };
        let cache = Self::compute_properties(schema.clone(), handle.partition_count());
        Ok(Self {
            handle,
            projection,
            schema,
            cache: Arc::new(cache),
            downstream_id: None,
        })
    }

    /// Stamp the plain name of the consumer this leaf feeds (set by the
    /// attribution rule). Used to attribute the producer's blocked-send time.
    pub fn with_downstream_id(&self, downstream_id: String) -> Self {
        let mut exec = self.clone();
        exec.downstream_id = Some(downstream_id);
        exec
    }

    /// This leaf's stamped downstream consumer name, if any.
    pub fn downstream_id(&self) -> Option<&str> {
        self.downstream_id.as_deref()
    }

    fn compute_properties(schema: SchemaRef, partitions: usize) -> PlanProperties {
        PlanProperties::new(
            EquivalenceProperties::new(schema),
            // Only the base plan's width is inherited, not its `Partitioning`: the
            // base is hidden from the plan tree, so a `Hash` claim here would be
            // unverifiable, and under-claiming only costs an elidable exchange.
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Unbounded {
                requires_infinite_memory: false,
            },
        )
    }
}

impl DisplayAs for BroadcastingExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "BroadcastingExec: partitions={} (base=",
                    self.properties().output_partitioning().partition_count()
                )?;
                self.handle.base_exec.fmt_as(t, f)?;
                write!(f, ")")
            }
        }
    }
}

impl ExecutionPlan for BroadcastingExec {
    fn name(&self) -> &'static str {
        "BroadcastingExec"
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
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let consumer = self.handle.add_consumer(
            partition,
            context,
            self.downstream_id.clone().unwrap_or_default(),
        )?;

        match &self.projection {
            // Apply the consumer's projection to each broadcast batch. `RecordBatch::project`
            // preserves the batch's schema metadata (checkpoint signals), so this is
            // transparent to the streaming/checkpoint protocol.
            Some(indices) => {
                let indices = indices.clone();
                let projected = consumer.map(move |item| {
                    item.and_then(|batch| batch.project(&indices).map_err(Into::into))
                });
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    self.schema.clone(),
                    projected,
                )))
            }
            None => Ok(Box::pin(consumer)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operators::coalesce::test_util::MarkerSourceExec;
    use arrow::array::Int32Array;
    use datafusion::prelude::SessionContext;

    async fn drain(mut stream: SendableRecordBatchStream) -> Vec<i32> {
        let mut ids = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            ids.extend((0..batch.num_rows()).map(|i| column.value(i)));
        }
        ids.sort();
        ids
    }

    fn two_partition_source() -> Arc<MarkerSourceExec> {
        Arc::new(MarkerSourceExec::new(vec![
            vec![MarkerSourceExec::batch(vec![1, 2], &[])],
            vec![MarkerSourceExec::batch(vec![3, 4], &[])],
        ]))
    }

    /// A partition must not open just because *another* partition reached the
    /// expected consumer count — the consumer registering last would miss
    /// everything broadcast meanwhile.
    ///
    /// Asserted on the gate directly rather than on delivered rows: registration
    /// is synchronous, so a test that only drains streams would let the broadcast
    /// task start after every consumer had already registered, and would pass
    /// even with the gate removed.
    #[tokio::test]
    async fn a_partition_opens_only_once_its_own_consumers_registered() {
        let base = two_partition_source();
        let handle = Arc::new(SharedSourceHandle::new(
            base.schema(),
            base,
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        ));
        handle.expect_consumers(2);
        let first = BroadcastingExec::new(handle.clone(), None).unwrap();
        let second = BroadcastingExec::new(handle.clone(), None).unwrap();
        let ctx = SessionContext::new();

        let _first_0 = first.execute(0, ctx.task_ctx()).unwrap();
        let _first_1 = first.execute(1, ctx.task_ctx()).unwrap();
        assert!(
            !handle.partition_started(0),
            "one of two consumers is not enough to open a partition"
        );
        assert!(
            !handle.partition_started(1),
            "partition 1 must not open because partition 0's count rose"
        );

        let _second_0 = second.execute(0, ctx.task_ctx()).unwrap();
        assert!(
            handle.partition_started(0),
            "partition 0 has both its consumers now"
        );
        assert!(
            !handle.partition_started(1),
            "partition 1 still has only one consumer"
        );

        let _second_1 = second.execute(1, ctx.task_ctx()).unwrap();
        assert!(handle.partition_started(1));
    }

    /// Partition j of the base plan must reach partition j of every consumer —
    /// no cross-partition mixing, nothing dropped. A shared source used to be
    /// broadcast as a single stream, so a parallel source lost its parallelism
    /// the moment a second consumer appeared.
    #[tokio::test]
    async fn every_consumer_receives_every_partition() {
        let base = two_partition_source();
        let handle = Arc::new(SharedSourceHandle::new(
            base.schema(),
            base,
            10,
            None,
            crate::shutdown::ComponentScope::detached("test"),
        ));
        handle.expect_consumers(2);
        let first = BroadcastingExec::new(handle.clone(), None).unwrap();
        let second = BroadcastingExec::new(handle, None).unwrap();
        assert_eq!(
            first.properties().output_partitioning().partition_count(),
            2,
            "consumers must see the source at its real width"
        );

        let ctx = SessionContext::new();
        let first_0 = first.execute(0, ctx.task_ctx()).unwrap();
        let first_1 = first.execute(1, ctx.task_ctx()).unwrap();
        let second_0 = second.execute(0, ctx.task_ctx()).unwrap();
        let second_1 = second.execute(1, ctx.task_ctx()).unwrap();

        assert_eq!(drain(first_0).await, vec![1, 2]);
        assert_eq!(drain(second_0).await, vec![1, 2]);
        assert_eq!(
            drain(first_1).await,
            vec![3, 4],
            "partition 1 must carry its own rows"
        );
        assert_eq!(drain(second_1).await, vec![3, 4]);
    }
}
