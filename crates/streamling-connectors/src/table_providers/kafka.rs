mod config_optimizer;
mod handover;
mod metadata;
mod schema_registry;

use streamling_config::{KafkaCompression, KafkaConfig};
use streamling_core::checkpoints::channels::{subscribe_with_id, unsubscribe};
use streamling_core::checkpoints::checkpoint_management::{
    CHECKPOINT_COORDINATOR_CHANNEL, CheckpointControl, CheckpointEpoch, CheckpointMessage,
    extract_checkpoint_messages, now_ms, report_marker_at_sink, send_checkpoint_ack,
};
use streamling_core::checkpoints::positions::{SourcePositions, checkpoint_batch};
use streamling_core::checkpoints::sources::LivePartition;
use streamling_core::data::{COLUMN_NAME_OP, RowKind};
use streamling_core::error::{ResultExt, StreamlingError};
use streamling_core::{
    streamling_err, streamling_retriable_err, streamling_user_bail, streamling_user_err,
};

use crate::table_providers::kafka::config_optimizer::KafkaConfigOptimizer;
use crate::table_providers::kafka::handover::{Handover, InstanceReads};
use crate::table_providers::kafka::metadata::KafkaMetadata;
use crate::table_providers::kafka::schema_registry::{
    SubjectVersionsClient, is_writer_schema_ahead, patch_schema_id_with_overrides,
    retry_registry_call,
};
use apache_avro::Schema as AvroSchema;
use apache_avro::schema::ResolvedSchema;
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::not_impl_err;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::Result;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
    execution_plan::{Boundedness, EmissionType},
    filter::FilterExec,
    project_schema,
};
use streamling_core::formats::avro::arrow_avro::ConfluentAvroDecoder;
use streamling_core::formats::avro::{
    FromArrowToAvroConverter, convert_avro_schema_to_arrow, post_process_avro_schema_for_writing,
    to_avro,
};
use streamling_core::formats::json::{FromArrowToJsonConverter, JsonToArrowConverter};
use streamling_core::formats::{FromArrowConverter, ToArrowConverter};
use streamling_core::operators::filter::StreamingFilterExec;
use streamling_core::operators::projection::StreamingProjectionExec;
use streamling_core::retry::retry_if_retriable;
use streamling_core::schema::arrow_schema_from_type_map;
use streamling_core::session::SessionManager;
use streamling_core::table::source::{TableSource, entry};
use streamling_core::topology::SchemaIdOverride;
use streamling_state::StateKey;
use streamling_state::StateOperatorBackend;
use streamling_state::{StateBackendError, StateBackendErrorKind};

use apache_avro::types::Value::Union;
use datafusion::arrow::error::ArrowError;
use datafusion::datasource::sink::DataSink;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::metrics::MetricsSet;
use futures::StreamExt;
use once_cell::sync::OnceCell;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::bindings;
use rdkafka::consumer::{
    BaseConsumer, CommitMode, Consumer, ConsumerContext, DefaultConsumerContext, StreamConsumer,
};
use rdkafka::message::{BorrowedHeaders, BorrowedMessage, Header, Headers, OwnedHeaders, ToBytes};
use rdkafka::producer::{BaseRecord, Producer, ThreadedProducer};
use rdkafka::types::RDKafkaRespErr;
use rdkafka::util::Timeout;
use rdkafka::{
    ClientConfig, ClientContext, Message, Offset, TopicPartitionList as KafkaTopicPartitionList,
};
use schema_registry_converter::async_impl::avro::AvroEncoder;
use schema_registry_converter::async_impl::schema_registry::{
    SrSettings, get_schema_by_id, get_schema_by_subject, post_schema,
};
use schema_registry_converter::schema_registry_common::{
    SchemaType, SubjectNameStrategy, SuppliedSchema,
};
use serde_derive::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::{self, Debug, Formatter};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration as StdDuration, Instant as StdInstant, SystemTime, UNIX_EPOCH};
use streamling_core::operators::parallel_sink::ParallelSinkExec;
use streamling_core::operators::wrapping::WrappingDataSink;
use streamling_core::telemetry::arrow_bytes::batch_data_bytes;
use streamling_core::telemetry::provider::get_reference_name_from_metric_key;
use streamling_core::telemetry::recorder::{MetricsRecorder, SnapshotGauge, get_metrics_recorder};
use streamling_core::telemetry::startup;
use streamling_core::telemetry::task_wait::{TaskWaitHandle, TaskWaitMeter};
use streamling_core::topology::Telemetry;
use tokio::sync::{Notify, watch};
use tokio::time::{Duration, Instant, sleep, sleep_until};
use tracing::{debug, error, info, trace, warn};
use uuid::Uuid;

static KAFKA_HEADER_OPERATION: &str = "dbz.op";

/// Producer context that captures delivery errors via rdkafka's callback mechanism.
/// Used with `ThreadedProducer` -- the internal poll thread invokes `delivery()`
/// for every produced message, and we record the first error so the pipeline
/// can fail on the next `check_error()` call.
struct KafkaProducerContext {
    first_error: Arc<std::sync::Mutex<Option<String>>>,
}

impl KafkaProducerContext {
    fn new() -> Self {
        Self {
            first_error: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    fn check_error(&self) -> streamling_core::error::Result<()> {
        let mut guard = self.first_error.lock().unwrap();
        if let Some(err) = guard.take() {
            Err(streamling_err!("{}", err))
        } else {
            Ok(())
        }
    }
}

impl ClientContext for KafkaProducerContext {}

impl rdkafka::producer::ProducerContext for KafkaProducerContext {
    type DeliveryOpaque = Arc<BatchDelivery>;

    fn delivery(
        &self,
        result: &rdkafka::producer::DeliveryResult<'_>,
        batch: Self::DeliveryOpaque,
    ) {
        if result.is_ok() {
            batch.delivered.fetch_add(1, Ordering::Relaxed);
        }
        if let Err((e, msg)) = result {
            let topic = msg.topic();
            error!("Kafka delivery failed for topic {}: {}", topic, e);
            let mut guard = self.first_error.lock().unwrap();
            if guard.is_none() {
                *guard = Some(format!("Kafka delivery failed for topic {}: {}", topic, e));
            }
        }
    }
}

type KafkaThreadedProducer = ThreadedProducer<KafkaProducerContext>;

/// One sink batch on its way to the broker. Every message of the batch holds a reference;
/// the last one released (by its delivery callback, or by a send that never queued it)
/// records the rows the broker acknowledged and their share of the batch's bytes.
struct BatchDelivery {
    metrics_recorder: Arc<MetricsRecorder>,
    metric_metadata_id: String,
    batch_rows: u64,
    batch_bytes: Option<std::result::Result<usize, ArrowError>>,
    delivered: AtomicU64,
}

impl BatchDelivery {
    fn new(
        batch: &RecordBatch,
        metrics_recorder: Arc<MetricsRecorder>,
        metric_metadata_id: &str,
    ) -> Arc<Self> {
        Arc::new(Self {
            metrics_recorder,
            metric_metadata_id: metric_metadata_id.to_string(),
            batch_rows: batch.num_rows() as u64,
            batch_bytes: Some(batch_data_bytes(batch)),
            delivered: AtomicU64::new(0),
        })
    }
}

impl Drop for BatchDelivery {
    fn drop(&mut self) {
        if let Some(batch_bytes) = self.batch_bytes.take() {
            self.metrics_recorder.record_sink_delivery(
                *self.delivered.get_mut(),
                self.batch_rows,
                batch_bytes,
                &self.metric_metadata_id,
            );
        }
    }
}

static CONSUMER_ASSIGNMENT_TIMEOUT_SEC: u64 = 60;
/// Far beyond any healthy request. A state backend that is gone for longer should
/// restart the pipeline.
const STATE_BACKEND_TIMEOUT: Duration = Duration::from_secs(60);
/// How many saved offsets are read at once.
const OFFSET_READS: usize = 8;
static DEFAULT_CONSUMER_FETCH_TIMEOUT_SEC: u64 = 60;
static DEFAULT_STALL_WATCHDOG_TIMEOUT_SEC: u64 = 60;
static DEFAULT_LAG_REPORT_INTERVAL_MS: u64 = 30_000;
static WATCHDOG_LOG_INTERVAL: Duration = Duration::from_secs(60);
/// Kept short because the lookup runs inside the synchronous provider
/// constructor, which planning calls from an async context — it blocks a Tokio
/// worker thread for its duration.
static PARTITION_COUNT_FETCH_TIMEOUT_SEC: u64 = 10;
/// How often a source that assigns its own partitions looks for new ones, as
/// librdkafka does for a consumer group.
const NEW_PARTITIONS_INTERVAL: Duration = Duration::from_secs(300);

static DEFAULT_NUM_PARTITIONS: i32 = 4;

/// How long the sink keeps absorbing `QueueFull` backpressure after shutdown
/// has been requested. Long enough for a healthy broker to drain the queue
/// mid-drain, short enough that a wedged broker can't pin the drain past the
/// shutdown watchdog budget.
static QUEUE_FULL_SHUTDOWN_RETRY_WINDOW: StdDuration = StdDuration::from_secs(10);

/// Wrapper around StreamConsumer that safely handles drop.
///
/// Dropping rdkafka consumers synchronously on a tokio worker thread can cause
/// deadlocks because rd_kafka_destroy() waits for internal rdkafka threads to
/// finish, but those threads may also be waiting for cleanup coordination.
///
/// This wrapper moves the drop operation to a blocking thread to prevent deadlock.
struct SafeKafkaConsumer<C: ConsumerContext + 'static = DefaultConsumerContext> {
    consumer: Option<Arc<StreamConsumer<C>>>,
}

impl<C: ConsumerContext + 'static> SafeKafkaConsumer<C> {
    fn new(consumer: StreamConsumer<C>) -> Self {
        tracing::debug!("SafeKafkaConsumer: created");
        Self {
            consumer: Some(Arc::new(consumer)),
        }
    }

    /// Explicitly forget the consumer without dropping.
    /// Use this when you've already called unsubscribe/unassign and want to
    /// avoid the cleanup overhead entirely.
    fn forget(mut self) {
        if let Some(consumer) = self.consumer.take() {
            tracing::trace!("SafeKafkaConsumer: forget() called, skipping drop");
            std::mem::forget(consumer);
        }
    }
}

impl<C: ConsumerContext + 'static> std::ops::Deref for SafeKafkaConsumer<C> {
    type Target = Arc<StreamConsumer<C>>;
    fn deref(&self) -> &Self::Target {
        self.consumer.as_ref().expect("consumer already taken")
    }
}

impl<C: ConsumerContext + 'static> Drop for SafeKafkaConsumer<C> {
    fn drop(&mut self) {
        if let Some(consumer) = self.consumer.take() {
            // Run rd_kafka_destroy on a detached OS thread, NOT spawn_blocking:
            // a blocking task queued while the runtime is shutting down never
            // runs — its closure is dropped inline on the shutdown thread,
            // which puts rd_kafka_destroy right back where it deadlocks. A
            // plain thread always runs, never wedges the runtime, and if the
            // process exits first the in-flight destroy is simply abandoned
            // with it.
            tracing::warn!(
                "SafeKafkaConsumer: drop() triggered (early exit path), \
                 moving rd_kafka_destroy to a detached thread to prevent deadlock"
            );
            std::thread::spawn(move || {
                drop(consumer);
            });
        }
    }
}

/// Live Kafka partition assignment of every consumer instance of one source
/// in this process, kept current by [`AssignmentTrackingContext`]. Per-pod
/// telemetry must cover exactly the partitions this pod owns now: a startup
/// snapshot goes stale on the first rebalance, and with several pods in one
/// group each pod would keep reporting partitions another pod now owns.
#[derive(Clone, Default)]
struct PartitionAssignments(Arc<std::sync::Mutex<BTreeMap<usize, BTreeSet<i32>>>>);

impl PartitionAssignments {
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<usize, BTreeSet<i32>>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn set(&self, instance: usize, partitions: BTreeSet<i32>) {
        self.lock().insert(instance, partitions);
    }

    /// Partitions owned by any instance of the source in this process.
    fn owned(&self) -> BTreeSet<i32> {
        self.lock().values().flatten().copied().collect()
    }

    /// Max known lag over the partitions one instance owns; see [`own_max_lag`].
    fn own_max_lag(&self, instance: usize, lags: &BTreeMap<i32, i64>) -> Option<i64> {
        self.lock()
            .get(&instance)
            .map_or(Some(0), |own| own_max_lag(lags, own))
    }
}

/// Consumer context that keeps the read positions across every rebalance, and
/// records the instance's partition assignment after it and when it first owned
/// a partition.
struct AssignmentTrackingContext {
    instance: usize,
    topic: String,
    assignments: PartitionAssignments,
    first_assigned_at: Arc<OnceLock<StdInstant>>,
    reads: InstanceReads,
    /// The partitions that the group assigned and the consumer doesn't have yet.
    /// It gets them once their offsets are known: librdkafka looks up where a
    /// partition without an offset starts, and the answer undoes a seek that
    /// came before it.
    waiting: Mutex<Option<KafkaTopicPartitionList>>,
    /// Notified when `waiting` is set.
    assigned: Notify,
}

impl AssignmentTrackingContext {
    fn new(
        instance: usize,
        topic: String,
        assignments: PartitionAssignments,
        first_assigned_at: Arc<OnceLock<StdInstant>>,
        reads: InstanceReads,
    ) -> Self {
        Self {
            instance,
            topic,
            assignments,
            first_assigned_at,
            reads,
            waiting: Mutex::default(),
            assigned: Notify::new(),
        }
    }

    fn waiting(&self) -> std::sync::MutexGuard<'_, Option<KafkaTopicPartitionList>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The partitions that the group assigned since the last call, if it did not
    /// take them back. The caller has to [`Self::assign`] them.
    fn take_assigned(&self) -> Option<KafkaTopicPartitionList> {
        self.waiting().take()
    }

    /// The group assigned `partitions` in `generation`.
    fn on_assigned(&self, partitions: &KafkaTopicPartitionList, generation: i32) {
        self.reads.assigned(partitions, generation);
        if partitions.count() > 0 {
            let _ = self.first_assigned_at.set(StdInstant::now());
            *self.waiting() = Some(partitions.clone());
            self.assigned.notify_one();
        }
    }

    /// Has the consumer read `partitions` from their offsets on. An offset of an
    /// instance that gave one up goes first.
    fn assign(
        &self,
        consumer: &impl Consumer<Self>,
        partitions: &KafkaTopicPartitionList,
    ) -> rdkafka::error::KafkaResult<()> {
        let taken = self.reads.take(partitions)?;
        if taken > 0 {
            info!(
                "Reading on in {} of {} partitions of topic '{}' after a rebalance",
                taken,
                partitions.count(),
                self.topic
            );
        }
        consumer.assign(partitions)?;
        self.assignments
            .set(self.instance, list_partitions(partitions));
        Ok(())
    }

    fn revoke(
        &self,
        consumer: &impl Consumer<Self>,
        partitions: &KafkaTopicPartitionList,
        generation: i32,
    ) -> rdkafka::error::KafkaResult<()> {
        self.take_assigned();
        let position = if Self::lost(consumer) {
            None
        } else {
            consumer
                .position()
                .inspect_err(|e| {
                    warn!(
                        "Failed to read the position in topic '{}' at a rebalance: {}",
                        self.topic, e
                    )
                })
                .ok()
        };
        self.reads
            .release(partitions, position.as_ref(), generation);
        consumer.unassign()?;
        self.assignments.set(self.instance, BTreeSet::new());
        Ok(())
    }

    /// [`SourcePositions::before_the_first_row`], for a partition that this
    /// instance gives up later: the rows that it read come after those markers.
    fn before_the_first_row(
        &self,
        positions: &SourcePositions<KafkaTopicPartitionList>,
        receiver: &crossbeam::channel::Receiver<CheckpointMessage>,
        schema: &SchemaRef,
    ) -> Option<RecordBatch> {
        let batch = positions.before_the_first_row(receiver, schema)?;
        self.reads.mark(positions.closed());
        Some(batch)
    }

    /// Whether the group removed the consumer, so that another process may have
    /// read on in its partitions. librdkafka only calls an assignment lost if no
    /// rebalance was pending by then.
    fn lost(consumer: &impl Consumer<Self>) -> bool {
        consumer.assignment_lost() || Self::generation(consumer) < 0
    }

    /// The generation of the consumer group: in a rebalance callback, the one
    /// that has the partitions of the callback. Negative if the consumer is not a
    /// member of the group, or not any more.
    fn generation(consumer: &impl Consumer<Self>) -> i32 {
        // SAFETY: `consumer` keeps its client alive. The metadata is this
        // function's own, and used only before it is destroyed. The member ID is a
        // C string in it.
        unsafe {
            let metadata =
                bindings::rd_kafka_consumer_group_metadata(consumer.client().native_ptr());
            if metadata.is_null() {
                return -1;
            }
            let member = bindings::rd_kafka_consumer_group_metadata_member_id(metadata);
            // Its member ID is empty once the group removed it.
            let generation = if member.is_null() || *member == 0 {
                -1
            } else {
                bindings::rd_kafka_consumer_group_metadata_generation_id(metadata)
            };
            bindings::rd_kafka_consumer_group_metadata_destroy(metadata);
            generation
        }
    }
}

impl ClientContext for AssignmentTrackingContext {}

impl ConsumerContext for AssignmentTrackingContext {
    /// Every consumer uses librdkafka's default, eager protocol: the group takes
    /// back all partitions before it assigns new ones.
    fn rebalance(
        &self,
        consumer: &BaseConsumer<Self>,
        event: RDKafkaRespErr,
        partitions: &mut KafkaTopicPartitionList,
    ) {
        let generation = Self::generation(consumer);
        let done = if event == RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS {
            self.on_assigned(partitions, generation);
            // The group must not wait for the offsets.
            consumer.assign(&KafkaTopicPartitionList::new())
        } else {
            self.revoke(consumer, partitions, generation)
        };
        if let Err(e) = done {
            error!("Failed to rebalance topic '{}': {}", self.topic, e);
        }
    }
}

/// Latest lag per owned partition, published by the source's lag task.
/// `None` until the first lag computation.
type PartitionLags = Option<Arc<BTreeMap<i32, i64>>>;

const KAFKA_CONSUMER_LAG_METRIC: &str = "kafka_consumer_messages_lag";

/// Wrapper that keeps rdkafka *producer* teardown off tokio worker threads.
///
/// Same rationale as [`SafeKafkaConsumer`]: dropping the last handle runs
/// `rd_kafka_destroy()`, which waits on internal librdkafka threads and can
/// deadlock a tokio worker — at runtime teardown that wedges `Runtime::drop`
/// and the process hangs until SIGKILL. Each sink write stream drops its
/// producer on a worker thread, so it needs the same deferral.
struct SafeKafkaProducer {
    producer: Option<KafkaThreadedProducer>,
}

impl SafeKafkaProducer {
    fn new(producer: KafkaThreadedProducer) -> Self {
        Self {
            producer: Some(producer),
        }
    }
}

impl std::ops::Deref for SafeKafkaProducer {
    type Target = KafkaThreadedProducer;
    fn deref(&self) -> &Self::Target {
        self.producer.as_ref().expect("producer already taken")
    }
}

impl Drop for SafeKafkaProducer {
    fn drop(&mut self) {
        if let Some(producer) = self.producer.take() {
            // Detached OS thread, not spawn_blocking — see SafeKafkaConsumer:
            // a blocking task queued during runtime shutdown never runs and
            // its closure is dropped inline on the shutdown thread, restoring
            // the very deadlock this wrapper exists to prevent. A stream that
            // ends cleanly has flushed already. On an error or cancellation,
            // the destroy delivers the last acks, so their BatchDelivery
            // records can land late or be lost at exit. Those rows all follow
            // the last acked checkpoint, so the restart replays and recounts
            // them.
            tracing::info!(
                "SafeKafkaProducer: moving rd_kafka_destroy to a detached thread \
                 to prevent worker-thread deadlock"
            );
            std::thread::spawn(move || {
                drop(producer);
                tracing::info!("SafeKafkaProducer: rd_kafka_destroy completed");
            });
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Hash, Eq, PartialEq)]
pub struct TopicPartitionOffset {
    pub offset: i64,
    pub updated_at: u64,
}

#[derive(Debug, Clone)]
pub struct TopicPartition {
    pub topic: String,
    pub partition: i32,
    pub offset: TopicPartitionOffset,
}

impl TopicPartition {
    fn state_key(&self, reference_name: String) -> String {
        partition_state_key(&reference_name, &self.topic, self.partition)
    }
}

/// Retriable only if the state backend is there but does not answer right now:
/// a failover, a pool timeout, a brief partition. Waiting can't fix a schema,
/// credentials, or a value that does not serialize, and would report them as an
/// outage.
fn state_backend_error(what: &str, e: &StateBackendError) -> StreamlingError {
    let message = format!("{what} the state backend: {e:?}");
    match e.kind() {
        StateBackendErrorKind::Connection | StateBackendErrorKind::Query => {
            StreamlingError::retriable(message)
        }
        StateBackendErrorKind::Initialization | StateBackendErrorKind::Serialization => {
            streamling_err!("{}", message)
        }
    }
}

/// Where each assigned partition starts: its persisted offset, else
/// `start_at`.
///
/// The persisted state is the only source of truth. A broker-committed group
/// offset is ignored: the group name is stable across pipelines of one name,
/// and the state is cleared with the pipeline while the group is not.
fn startup_offsets(
    assignment: &KafkaTopicPartitionList,
    persisted: &KafkaTopicPartitionList,
    start_at: Option<&str>,
) -> rdkafka::error::KafkaResult<KafkaTopicPartitionList> {
    let unseeded = match start_at {
        Some("latest") => Offset::End,
        _ => Offset::Beginning, // "earliest" or default
    };
    let mut list = assignment.clone();
    list.set_all_offsets(unseeded)?;
    for tp in persisted.elements() {
        list.set_partition_offset(tp.topic(), tp.partition(), tp.offset())?;
    }
    Ok(list)
}

/// Where a source with tables starts each partition of its topic.
type TopicStarts = BTreeMap<i32, PartitionStart>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PartitionStart {
    offset: i64,
    /// A checkpoint or a hybrid handoff saved it.
    saved: bool,
}

/// Fails unless a partition with the watermarks `low` and `high` still has every
/// row from `offset` on, which is where `source` reads next.
fn check_retained(
    source: &str,
    topic: &str,
    partition: i32,
    offset: i64,
    (low, high): (i64, i64),
) -> streamling_core::error::Result<()> {
    if offset < low {
        streamling_user_bail!(
            "partition {partition} of topic '{topic}' starts at offset {low}, but source '{source}' has read it only up to offset {offset}. The rows in between were deleted before it read them. Use a new application ID to replay the input, and have the topic keep its rows for longer than the pipeline can be down or behind"
        );
    }
    if offset > high {
        streamling_user_bail!(
            "partition {partition} of topic '{topic}' ends at offset {high}, but source '{source}' has read it up to offset {offset}. The topic lost rows or was created again. Use a new application ID to replay the input"
        );
    }
    Ok(())
}

/// The partitions that consumer `instance` of `parallelism` reads.
fn partition_share(partitions: &[i32], instance: usize, parallelism: usize) -> BTreeSet<i32> {
    let parallelism = parallelism.max(1);
    partitions
        .iter()
        .copied()
        .filter(|partition| usize::try_from(*partition).is_ok_and(|p| p % parallelism == instance))
        .collect()
}

/// `position` with the offset of `start` for each partition that no row was
/// read from yet.
fn position_or_start(
    position: KafkaTopicPartitionList,
    start: &KafkaTopicPartitionList,
) -> rdkafka::error::KafkaResult<KafkaTopicPartitionList> {
    for mut element in position.elements() {
        if element.offset() == Offset::Invalid
            && let Some(start) = start.find_partition(element.topic(), element.partition())
        {
            element.set_offset(start.offset())?;
        }
    }
    Ok(position)
}

fn list_partitions(list: &KafkaTopicPartitionList) -> BTreeSet<i32> {
    list.elements().iter().map(|tp| tp.partition()).collect()
}

fn partition_state_key(reference_name: &str, topic: &str, partition: i32) -> String {
    format!("{}:{}:{}", reference_name, topic, partition)
}

pub struct TopicPartitionList {
    pub topic_partitions: Vec<TopicPartition>,
}

impl From<KafkaTopicPartitionList> for TopicPartitionList {
    fn from(kafka_topic_partition_list: KafkaTopicPartitionList) -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let topic_partitions = kafka_topic_partition_list
            .elements()
            .iter()
            .map(|topic_partition| TopicPartition {
                topic: topic_partition.topic().to_string(),
                partition: topic_partition.partition(),
                offset: TopicPartitionOffset {
                    offset: topic_partition.offset().to_raw().unwrap(),
                    updated_at: now,
                },
            })
            .collect();

        TopicPartitionList { topic_partitions }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum KafkaFormat {
    Avro,
    Json,
}

/// Holds the appropriate converter based on the Kafka format.
/// This enum ensures type-safe access to converters without needing Option::unwrap().
enum KafkaSinkConverter<'a> {
    Avro {
        converter: FromArrowToAvroConverter,
        encoder: AvroEncoder<'a>,
    },
    Json {
        converter: FromArrowToJsonConverter,
    },
}

impl FromStr for KafkaFormat {
    type Err = StreamlingError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "avro" => Ok(KafkaFormat::Avro),
            "json" => Ok(KafkaFormat::Json),
            _ => Err(streamling_user_err!("unsupported Kafka format: {}", s)),
        }
    }
}

/// Format-specific state needed to decode Kafka source payloads, resolved at source
/// construction. Grouping it behind an enum keeps the Avro-only state (schema registry
/// client, resolution settings) off the JSON path, where it is meaningless.
#[derive(Clone)]
pub(crate) enum KafkaSourceDecoding {
    Avro(Box<AvroSourceDecoding>),
    Json,
}

#[derive(Clone)]
pub(crate) struct AvroSourceDecoding {
    avro_schema: AvroSchema,
    reader_schema_id: u32,
    versions_client: Arc<SubjectVersionsClient>,
    validate_writer_schema_ordering: bool,
    schema_id_overrides: HashMap<u32, u32>,
    skip_schema_resolution: bool,
}

/// Per-stream payload decoder, built from [`KafkaSourceDecoding`] when the consumer task
/// starts. Mirrors the sink-side `KafkaSinkConverter`: each variant owns exactly the state
/// its format needs. The Avro state is boxed to keep the variant sizes balanced.
enum KafkaSourceConverter {
    Avro(Box<AvroStreamConverter>),
    Json(Box<JsonToArrowConverter>),
}

/// Confluent-framed Avro decode via arrow-avro. Writer schemas are registered by their
/// registry id on demand (fetched the first time an id is seen); the reader schema is
/// pre-registered under its own id so the common same-id case decodes without a fetch.
///
/// `ConfluentAvroDecoder` handles mid-batch writer-schema changes internally (it finalizes the
/// current generation and concatenates all generations on `flush`), so this converter just
/// decodes each message and flushes once per source batch.
struct AvroStreamConverter {
    decoder: ConfluentAvroDecoder,
    sr_settings: SrSettings,
    versions_client: Arc<SubjectVersionsClient>,
    subject: String,
    reader_schema_id: u32,
    skip_schema_resolution: bool,
    validate_writer_schema_ordering: bool,
    schema_id_overrides: HashMap<u32, u32>,
    topic: String,
    /// Full (unprojected) payload schema the decoder emits into; used for the empty-batch case.
    payload_schema: SchemaRef,
    payload_projection: Option<Vec<usize>>,
}

impl AvroStreamConverter {
    async fn decode_and_buffer(&mut self, message: &BorrowedMessage<'_>) -> Result<()> {
        let payload = message.payload();
        let patched = patch_schema_id_with_overrides(payload, &self.schema_id_overrides);
        let frame = patched.as_deref().or(payload).ok_or_else(|| {
            streamling_err!(
                "Kafka message has empty payload\n  topic: {}\n  partition: {}\n  offset: {}",
                message.topic(),
                message.partition(),
                message.offset()
            )
        })?;
        // Confluent wire format: 0x00 magic + 4-byte big-endian schema id.
        if frame.len() < 5 || frame[0] != 0x00 {
            return Err(datafusion::error::DataFusionError::from(streamling_err!(
                "payload is not Confluent-framed avro (len {}, first byte {:?})\n  topic: {}\n  partition: {}\n  offset: {}",
                frame.len(),
                frame.first(),
                message.topic(),
                message.partition(),
                message.offset()
            )));
        }
        let writer_schema_id = u32::from_be_bytes([frame[1], frame[2], frame[3], frame[4]]);

        // Fetch + register the writer schema on first sight. The decoder handles mid-batch
        // writer-schema changes internally (it finalizes the current generation and
        // concatenates on flush), so heterogeneous-writer batches (schema evolution) are safe.
        if !self.decoder.has_writer_schema(writer_schema_id) {
            let registered = retry_registry_call(
                format!("schema-registry get_schema_by_id(id={writer_schema_id})"),
                || get_schema_by_id(writer_schema_id, &self.sr_settings),
            )
            .await?;
            self.decoder
                .register_writer_schema(writer_schema_id, &registered.schema)
                .streamling_with_context(|| {
                    format!(
                        "failed to register writer schema id {writer_schema_id} (topic: {})",
                        self.topic
                    )
                })?;
        }

        // Preserve the writer-ahead fail-fast: when validation is on and the writer schema is
        // newer than the reader for this subject, crash so the pod restarts and refetches the
        // latest schema.
        if !self.skip_schema_resolution
            && self.validate_writer_schema_ordering
            && writer_schema_id != self.reader_schema_id
            && match is_writer_schema_ahead(
                &self.versions_client,
                &self.subject,
                writer_schema_id,
                self.reader_schema_id,
            )
            .await
            {
                Ok(ahead) => ahead,
                Err(e) => {
                    error!(topic = %self.topic, "writer-schema ordering check failed: {e}");
                    std::process::exit(1);
                }
            }
        {
            error!(
                topic = %self.topic,
                "writer_schema_id={writer_schema_id} is newer than reader_schema_id={}. Restarting to fetch the newest schema",
                self.reader_schema_id
            );
            std::process::exit(1);
        }

        self.decoder.decode(frame).streamling_with_context(|| {
            format!(
                "Avro decoding failed\n  topic: {}\n  partition: {}\n  offset: {}\n  patched: {}",
                message.topic(),
                message.partition(),
                message.offset(),
                patched.is_some()
            )
        })?;
        Ok(())
    }

    /// Flush the decoder into one batch for this interval (it concatenates across any
    /// writer-schema generations internally), then apply the payload column projection.
    fn convert_to_batch(&mut self) -> Result<RecordBatch> {
        let payload_batch_full = self
            .decoder
            .flush()
            .streamling_with_context(|| format!("arrow-avro flush failed (topic: {})", self.topic))?
            .unwrap_or_else(|| RecordBatch::new_empty(self.payload_schema.clone()));
        match &self.payload_projection {
            Some(projection) => payload_batch_full
                .project(projection)
                .map_err(datafusion::error::DataFusionError::from),
            None => Ok(payload_batch_full),
        }
    }
}

impl KafkaSourceConverter {
    /// Decode a single Kafka message payload and buffer it for the next batch.
    async fn decode_and_buffer(&mut self, message: &BorrowedMessage<'_>) -> Result<()> {
        match self {
            KafkaSourceConverter::Avro(avro) => avro.decode_and_buffer(message).await,
            KafkaSourceConverter::Json(converter) => {
                let json = json_payload_to_string(
                    message.payload().unwrap_or_default(),
                    message.topic(),
                    message.partition(),
                    message.offset(),
                )?;
                converter.buffer(json);
                Ok(())
            }
        }
    }

    fn convert_to_batch(&mut self) -> Result<RecordBatch> {
        match self {
            KafkaSourceConverter::Avro(avro) => avro.convert_to_batch(),
            KafkaSourceConverter::Json(converter) => converter.convert_to_batch(),
        }
    }
}

/// Decode a Kafka JSON payload into a UTF-8 string, failing with message coordinates for
/// empty payloads and invalid UTF-8.
///
/// The Kafka source does not support tombstone records (null/empty payloads, e.g. CDC
/// deletes-as-tombstones) in any format — the Avro decoder rejects them too. An empty payload
/// is a hard error that terminates the source; represent deletes with a non-empty payload plus
/// a `dbz.op=d` header instead.
fn json_payload_to_string(
    payload: &[u8],
    topic: &str,
    partition: i32,
    offset: i64,
) -> Result<String> {
    if payload.is_empty() {
        return Err(streamling_user_err!(
            "JSON source received an empty payload; tombstone records are not supported\n  topic: {}\n  partition: {}\n  offset: {}",
            topic,
            partition,
            offset
        )
        .into());
    }

    String::from_utf8(payload.to_vec()).map_err(|e| {
        streamling_user_err!(
            "Kafka JSON payload is not valid UTF-8\n  topic: {}\n  partition: {}\n  offset: {}\n  error: {}",
            topic,
            partition,
            offset,
            e
        )
        .into()
    })
}

/// Do two Avro schemas differ in anything the encoder cares about?
///
/// Compared as serialised JSON, not with `Schema`'s `PartialEq`: that
/// implementation follows Parsing Canonical Form, which strips `logicalType`
/// and would call a plain `bytes` field and a `decimal` field equal — the one
/// difference this check exists to see.
fn avro_schemas_differ(a: &AvroSchema, b: &AvroSchema) -> bool {
    serde_json::to_value(a).ok() != serde_json::to_value(b).ok()
}

/// Why the registry can refuse the schema of a sink, and what to do about it. `registered` is the
/// latest schema of the subject and its id.
fn refused_schema_hint(registered: Option<&(AvroSchema, u32)>) -> String {
    if let Some((schema, id)) = registered
        && let Err(error) = ResolvedSchema::try_from(schema)
    {
        return format!(
            "An earlier version of this sink gave two structs the same name in the subject's \
             latest schema (id {id}), so no record can be written with it. Delete the latest \
             version of the subject and start the pipeline again. The schema's error: {error}"
        );
    }
    "A schema already registered for this subject must be compatible with the one this sink \
     writes under the subject's compatibility level. Wide integers are now written as `bytes` \
     with a `decimal` logicalType. The structs of lists are named by the order of their columns: \
     keep that order, and add new ones after them"
        .to_string()
}

struct KafkaCommon {}

impl KafkaCommon {
    /// Fetches the Avro schema from the schema registry.
    /// Returns a tuple of (AvroSchema, schema_id).
    /// Requires schema_registry_url to be configured.
    fn fetch_avro_schema(
        config: &KafkaConfig,
        topic: &str,
    ) -> streamling_core::error::Result<(AvroSchema, u32)> {
        let schema_registry_settings = config.get_schema_registry_settings().ok_or_else(|| {
            streamling_user_err!("schema_registry_url is required for Avro format")
        })?;

        let avro_schema_wrapper = tokio::task::block_in_place(move || {
            tokio::runtime::Handle::current().block_on(async move {
                get_schema_by_subject(
                    &schema_registry_settings,
                    &SubjectNameStrategy::TopicNameStrategy(topic.to_owned(), false),
                )
                .await
                .streamling_with_context(|| {
                    format!("failed to fetch Avro schema from Schema Registry for topic {topic}")
                })
            })
        })?;

        debug!("Fetched schema: {:?}", avro_schema_wrapper);

        let schema_id = avro_schema_wrapper.id;
        Ok((
            AvroSchema::parse_str(avro_schema_wrapper.schema.as_str()).streamling_with_context(
                || format!("failed to parse Avro schema for topic {topic}"),
            )?,
            schema_id,
        ))
    }

    pub fn build_client(config: &KafkaConfig) -> ClientConfig {
        let mut builder = ClientConfig::new();

        builder
            .set("bootstrap.servers", &config.brokers)
            .set("security.protocol", &config.security_protocol)
            .set("socket.connection.setup.timeout.ms", "5000"); // dev only to fail fast

        if let Some(client_id) = &config.client_id {
            debug!("Using client id: {}", client_id);
            builder.set("client.id", client_id);
        }

        if config.security_protocol.to_lowercase().contains("sasl") {
            builder
                .set(
                    "sasl.mechanism",
                    config
                        .sasl_mechanism
                        .as_ref()
                        .expect("Missing sasl.mechanism"),
                )
                .set(
                    "sasl.username",
                    config
                        .sasl_username
                        .as_ref()
                        .expect("Missing sasl.username"),
                )
                .set(
                    "sasl.password",
                    config
                        .sasl_password
                        .as_ref()
                        .expect("Missing sasl.password"),
                );
        }

        builder
    }
}

#[allow(dead_code)]
struct KafkaSourceExec {
    reference_name: String,
    metric_metadata_id: String,
    full_schema: SchemaRef,
    payload_schema: SchemaRef,
    full_schema_projected: SchemaRef,
    payload_projection: Option<Vec<usize>>,
    decoding: KafkaSourceDecoding,
    should_enrich_op_column: bool,
    kafka_config: KafkaConfig,
    topic: String,
    start_at: Option<String>,
    filter: Option<String>,
    cached_properties: Arc<PlanProperties>,
    record_batch_interval_ms: u64,
    record_batch_size: u32,
    internal_buffer_size: u32,
    include_metadata: bool,
    state_backend: Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
    shutdown_rx: watch::Receiver<bool>,
    /// Present when the run loop wired this source for terminal
    /// checkpointing (Decision 1B): on graceful exit the consume task mints
    /// the terminal epoch and commits the drained tail's offsets once the
    /// sinks ack it. Absent in contexts that manage their own terminal epoch
    /// (the hybrid source's Kafka phase).
    checkpoint_control: Option<CheckpointControl>,
    tables: Option<TableSource>,
    /// Resolved once, by the first instance: another one must not take the
    /// `:start` keys that it saves for those of an earlier run.
    topic_starts: Arc<tokio::sync::OnceCell<TopicStarts>>,
    seeded: Arc<Mutex<BTreeSet<i32>>>,
    /// Present when the run loop owns a ShutdownController: helper tasks
    /// (the lag reporter) are spawned through the scope so the drain ladder
    /// tracks them. Absent = legacy raw-spawn path (hybrid inner providers,
    /// direct construction in tests) until those are ported.
    scope: Arc<streamling_core::shutdown::ComponentScope>,
    /// Number of concurrent consumer instances; one `execute` call per instance.
    parallelism: usize,
    /// Resolved once at construction so every instance joins the *same* consumer
    /// group. Computing it per `create_consumer` call would mint a fresh
    /// `df-consumer-{uuid}` per instance when no group is configured, and each
    /// instance would then read the whole topic instead of a disjoint slice.
    group_id: String,
    lag_group_id: String,
    assignments: PartitionAssignments,
    handover: Handover,
    partition_lags: Arc<watch::Sender<PartitionLags>>,
}

impl Debug for KafkaSourceExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("KafkaSourceExec") // TODO
    }
}

impl KafkaSourceExec {
    fn consumer_fetch_timeout_sec() -> u64 {
        static FETCH_TIMEOUT_SEC: OnceCell<u64> = OnceCell::new();
        *FETCH_TIMEOUT_SEC.get_or_init(|| {
            std::env::var("STREAMLING__KAFKA_SOURCE__CONSUMER_FETCH_TIMEOUT_SEC")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|v| *v > 0)
                .unwrap_or(DEFAULT_CONSUMER_FETCH_TIMEOUT_SEC)
        })
    }

    fn stall_watchdog_timeout_sec() -> u64 {
        static STALL_WATCHDOG_TIMEOUT_SEC: OnceCell<u64> = OnceCell::new();
        *STALL_WATCHDOG_TIMEOUT_SEC.get_or_init(|| {
            std::env::var("STREAMLING__KAFKA_SOURCE__STALL_WATCHDOG_TIMEOUT_SEC")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|v| *v > 0)
                .unwrap_or(DEFAULT_STALL_WATCHDOG_TIMEOUT_SEC)
        })
    }

    fn new(
        reference_name: String,
        projections: Option<&Vec<usize>>,
        full_schema: SchemaRef,
        payload_schema: SchemaRef,
        config: KafkaConfig,
        topic: String,
        start_at: Option<String>,
        filter: Option<String>,
        decoding: KafkaSourceDecoding,
        should_enrich_op_column: bool,
        record_batch_interval_ms: u64,
        record_batch_size: u32,
        internal_buffer_size: u32,
        include_metadata: bool,
        state_backend: Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
        shutdown_rx: watch::Receiver<bool>,
        metric_metadata_id: String,
        checkpoint_control: Option<CheckpointControl>,
        tables: Option<TableSource>,
        seeded: Arc<Mutex<BTreeSet<i32>>>,
        scope: Arc<streamling_core::shutdown::ComponentScope>,
        parallelism: usize,
    ) -> Self {
        let full_schema_projected = project_schema(&full_schema, projections).unwrap();
        let cached_properties =
            Self::compute_properties(full_schema_projected.clone(), parallelism);
        let group_id = Self::resolve_group_id(&config, &reference_name, false);
        let lag_group_id = Self::resolve_group_id(&config, &reference_name, true);

        let payload_projection = projections.cloned().map(|vec| {
            // Filter to only include indices valid for the payload schema.
            // Metadata columns (partition, offset, timestamp) are handled separately
            // after payload conversion, so they should not be included in the payload projection.
            let max_valid_index = payload_schema.fields.len();
            vec.into_iter().filter(|&i| i < max_valid_index).collect()
        });

        Self {
            reference_name,
            metric_metadata_id,
            full_schema,
            payload_schema,
            full_schema_projected,
            payload_projection,
            decoding,
            should_enrich_op_column,
            kafka_config: config,
            topic,
            start_at,
            filter,
            cached_properties: Arc::new(cached_properties),
            record_batch_interval_ms,
            record_batch_size,
            internal_buffer_size,
            include_metadata,
            state_backend,
            shutdown_rx,
            checkpoint_control,
            tables,
            topic_starts: Arc::default(),
            seeded,
            scope,
            parallelism,
            group_id,
            lag_group_id,
            assignments: PartitionAssignments::default(),
            handover: Handover::new(parallelism),
            partition_lags: Arc::new(watch::channel(None).0),
        }
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    ///
    /// Deliberately `UnknownPartitioning`, never `Hash`: Kafka places records by
    /// murmur2 over the message key, which has nothing to do with the hash a
    /// downstream keyed sink needs. Declaring `Hash` here would let the planner
    /// elide the sink-edge exchange that actually does the keying.
    fn compute_properties(schema: SchemaRef, parallelism: usize) -> PlanProperties {
        let eq_properties = EquivalenceProperties::new(schema);
        PlanProperties::new(
            eq_properties,
            Partitioning::UnknownPartitioning(parallelism.max(1)),
            EmissionType::Incremental,
            Boundedness::Unbounded {
                requires_infinite_memory: false,
            },
        )
    }

    /// Commit the consumer position recorded for `epoch` (offset commit +
    /// state-backend save), shared by the in-loop Finalizer dispatch and the
    /// terminal-checkpoint path on shutdown. No recorded position is the
    /// normal case for epochs whose Marker never reached this source; commits
    /// are cumulative, so skipping is always safe (the tail replays on
    /// restart, at-least-once).
    ///
    /// Returns `Ok(true)` when the epoch's offsets are durably covered (the
    /// broker commit landed, or there was nothing new to commit) and
    /// `Ok(false)` when the broker commit itself failed. A failed broker
    /// commit is soft, not `Err`: mid-flight it is routine (a rebalance's
    /// NoOffset — the next epoch commits the reassigned partitions), so it
    /// must not tear down the stream; but the terminal caller MUST NOT log
    /// its "drained tail committed" line on it — the offsets were not
    /// committed and the tail replays.
    async fn commit_offsets_for_finalized_epoch<C: ConsumerContext + 'static>(
        consumer: &StreamConsumer<C>,
        state_backend: &Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
        reference_name: &str,
        positions: &SourcePositions<KafkaTopicPartitionList>,
        committed_offsets: &mut Option<KafkaTopicPartitionList>,
        epoch: &CheckpointEpoch,
        // Hard bound on the state-backend persistence await (see the timeout
        // at the put_many below). The terminal caller sizes this from its
        // finalize slice so a dead backend cannot eat the shutdown budget;
        // the in-loop caller passes a generous liveness bound.
        state_put_timeout: Duration,
    ) -> streamling_core::error::Result<bool> {
        let Some(position) = positions.finalized(epoch.0) else {
            // Expected for epochs whose Marker never reached this source.
            // Commits are cumulative, so a missed epoch never loses data; the
            // uncommitted tail replays on restart (at-least-once).
            debug!(
                "No recorded position for finalized epoch {:?}; skipping commit (cumulative commits make this safe)",
                epoch
            );
            return Ok(true);
        };
        let mut broker_commit_failed = false;

        if committed_offsets.as_ref() == Some(&position) {
            debug!("Current position already committed, so skipping commit");
        } else {
            // Filter out invalid offsets
            // This is needed in order to make commit progress on other partitions that are valid
            // A few known reasons for the offsets to be "invalid":
            // - A newly assigned partition after a rebalance
            // - No new messages in the topic after the seek
            let mut filtered_position = KafkaTopicPartitionList::new();
            for tp in position
                .elements()
                .iter()
                .filter(|tp| tp.offset() != Offset::Invalid)
            {
                filtered_position
                    .add_partition_offset(tp.topic(), tp.partition(), tp.offset())
                    .streamling_with_context(|| {
                        format!(
                            "failed to add partition offset (topic: {}, partition: {}, offset: {:?})",
                            tp.topic(),
                            tp.partition(),
                            tp.offset()
                        )
                    })?;
            }
            let position = &filtered_position;

            if !position.elements().is_empty() {
                debug!("Committing position: {:?}", position);
                // TODO: better rebalancing handling can be implemented
                // Currently, every time a group rebalances it's possible to see the following error:
                //     Consumer commit error: NoOffset (Local: No offset stored)
                // This is OK because the next checkpoint epoch will commit the newly assigned partitions anyway
                //
                // rd_kafka_commit with async=0 blocks the calling thread for a
                // full broker round trip — coordinator rediscovery and retry
                // backoff included: during a drain every async worker is
                // needed, and a slow commit (observed multi-second in the
                // field) must not pin one.
                let commit_started = std::time::Instant::now();
                let commit_result =
                    block_in_place_if_multi_thread(|| consumer.commit(position, CommitMode::Sync));
                let commit_elapsed = commit_started.elapsed();
                if commit_elapsed > Duration::from_secs(1) {
                    warn!(
                        "Kafka source '{}': sync offset commit for epoch {} took {:?} (broker/coordinator round trip; see the commit-latency note above)",
                        reference_name, epoch.0, commit_elapsed
                    );
                }
                match commit_result {
                    Err(e) => {
                        error!("Failed to commit position {:?}: {}", position, e);
                        broker_commit_failed = true;
                    }
                    Ok(()) => {
                        // Saving the position to the state backend as ONE
                        // batched write: this runs on every checkpoint
                        // finalize, and per-partition round trips measured
                        // ~0.18s each against a remote backend — linear in
                        // partition count, ~14.5s for an 80-partition topic,
                        // dominating the terminal commit. Per-partition
                        // entries are emitted at trace! level so a topic with
                        // many partitions doesn't dump N debug lines here.
                        let puts_started = std::time::Instant::now();
                        let topic_partition_list = TopicPartitionList::from(position.clone());
                        let partition_count = topic_partition_list.topic_partitions.len();
                        let entries: Vec<_> = topic_partition_list
                            .topic_partitions
                            .into_iter()
                            .map(|topic_partition| {
                                trace!("Saving position to state backend: {:?}", topic_partition);
                                (
                                    topic_partition.state_key(reference_name.to_string()).into(),
                                    topic_partition.offset,
                                )
                            })
                            .collect();
                        // Retried, and bounded around the retry.
                        //
                        // Bounded because an unreachable backend leaves sqlx
                        // in its own connect-retry loop — observed on shutdown
                        // as the terminal commit silently eating the ENTIRE
                        // budget until the watchdog force-exits, with nothing
                        // in the log naming the cause (only a sqlx pool WARN).
                        // The timeout turns that into the ordinary error path,
                        // which the callers already handle truthfully
                        // (terminal: "failed to commit ... tail replays";
                        // mid-flight: stream teardown naming the backend).
                        //
                        // Retried because the mid-flight caller does NOT
                        // retry: its `?` propagates, the stream tears down and
                        // the pipeline restarts. Without a retry here, any
                        // blip long enough to fail one acquire — a failover, a
                        // connection storm, a brief partition — restarts an
                        // otherwise healthy pipeline. That caller's own bound
                        // says what it means to give up: a backend gone for
                        // 60s. Riding out everything shorter is the intent.
                        //
                        // The two compose without conflicting because the
                        // retry helper attempts BEFORE consulting the signal.
                        // In steady state that means retry-with-backoff until
                        // the caller's bound expires; during a drain the
                        // signal is already set, so it attempts exactly once
                        // and the failure surfaces immediately — no drain
                        // budget is spent retrying a backend that is down.
                        let mut retry_shutdown = streamling_core::shutdown::subscribe();
                        let persisted = tokio::time::timeout(
                            state_put_timeout,
                            streamling_core::retry::retry_if_retriable_until_cancelled(
                                || {
                                    let entries = entries.clone();
                                    let backend = state_backend.clone();
                                    async move {
                                        let what = format!(
                                            "saving {partition_count} partition offset(s) to"
                                        );
                                        let put = backend.put_many(entries).await;
                                        put.map_err(|e| state_backend_error(&what, &e))
                                    }
                                },
                                "state-backend offset persistence",
                                &mut retry_shutdown,
                            ),
                        )
                        .await;
                        match persisted {
                            // Carries the real cause, whether it gave up
                            // because the error was permanent or because a
                            // drain cut the retries short.
                            Ok(res) => res?,
                            Err(_elapsed) => {
                                return Err(streamling_err!(
                                    "state backend did not persist {} partition offset(s) within {:?} — backend unreachable or wedged; offsets stay uncommitted (tail replays on restart)",
                                    partition_count,
                                    state_put_timeout
                                ));
                            }
                        }
                        let puts_elapsed = puts_started.elapsed();
                        if puts_elapsed > Duration::from_secs(1) {
                            warn!(
                                "Kafka source '{}': state-backend offset persistence for epoch {} took {:?} across {} partition(s)",
                                reference_name, epoch.0, puts_elapsed, partition_count
                            );
                        }
                        debug!(
                            "Saved {} partition offset(s) to state backend for epoch {}",
                            partition_count, epoch.0
                        );

                        *committed_offsets = Some(position.clone());
                    }
                }
            } else {
                debug!("No valid offsets to commit");
            }
        }

        Ok(!broker_commit_failed)
    }

    /// Each source gets its own consumer group so sources reading different
    /// topics never fight over assignments; all instances of *one* source share
    /// that group, which is what makes the broker split the topic's partitions
    /// between them. The lag consumer needs a separate group so it doesn't
    /// compete for partitions with the main consumers.
    fn resolve_group_id(
        config: &KafkaConfig,
        reference_name: &str,
        is_lag_consumer: bool,
    ) -> String {
        match &config.consumer_group_id {
            Some(base_id) if is_lag_consumer => format!("{}-{}-lag", base_id, reference_name),
            Some(base_id) => format!("{}-{}", base_id, reference_name),
            None if is_lag_consumer => format!("df-consumer-{}-lag", Uuid::new_v4()),
            None => format!("df-consumer-{}", Uuid::new_v4()),
        }
    }

    fn create_consumer<C: ConsumerContext + 'static>(
        config: &KafkaConfig,
        offset_reset: Option<&str>,
        reference_name: &str,
        group_id: &str,
        is_lag_consumer: bool,
        context: C,
    ) -> StreamConsumer<C> {
        let mut builder = KafkaCommon::build_client(config);

        debug!(
            "[{}] Using consumer group id: {} (lag_consumer: {})",
            reference_name, group_id, is_lag_consumer
        );

        builder
            .set("group.id", group_id)
            .set("enable.auto.commit", "false")
            // .set("debug", "all") // enable for debugging
            .set("auto.offset.reset", offset_reset.unwrap_or("earliest"));

        let kafka_config_optimizer = KafkaConfigOptimizer::new(config);
        kafka_config_optimizer
            .optimized_consumer_config()
            .iter()
            .for_each(|(key, value)| {
                builder.set(key, value);
            });

        builder
            .create_with_context(context)
            .expect("Failed to create client")
    }

    fn extract_op_from_headers(headers: Option<&BorrowedHeaders>) -> Option<&str> {
        headers.and_then(|headers| {
            // no API to get a header by value >_<
            for i in 0..headers.count() {
                let header = headers.get_as::<str>(i).unwrap();
                if header.key == KAFKA_HEADER_OPERATION {
                    return Some(header.value.unwrap());
                } else {
                    continue;
                }
            }
            None
        })
    }

    /// Takes this instance's share of the topic's partitions. Returns the
    /// share with the offsets it starts at, and the saved ones among them.
    ///
    /// Pipelines with a table backend do this instead of joining a consumer
    /// group:
    /// - An instance that waits at a table for the markers of the others
    ///   doesn't poll, so a group can't rebalance and the others never get
    ///   partitions to send theirs.
    /// - A rebalance rereads the rows after the last commit, which the tables
    ///   already hold.
    fn assign_share<C: ConsumerContext + 'static>(
        consumer: &StreamConsumer<C>,
        topic: &str,
        starts: &TopicStarts,
        instance: usize,
        parallelism: usize,
    ) -> streamling_core::error::Result<(KafkaTopicPartitionList, KafkaTopicPartitionList)> {
        let mut assigned = KafkaTopicPartitionList::new();
        let mut saved = KafkaTopicPartitionList::new();
        let partitions: Vec<i32> = starts.keys().copied().collect();
        for partition in partition_share(&partitions, instance, parallelism) {
            let start = starts[&partition];
            let add = |list: &mut KafkaTopicPartitionList| {
                list.add_partition_offset(topic, partition, Offset::Offset(start.offset))
                    .streamling_with_context(|| format!("start offset of '{topic}'"))
            };
            add(&mut assigned)?;
            if start.saved {
                add(&mut saved)?;
            }
        }
        consumer
            .assign(&assigned)
            .streamling_with_context(|| format!("failed to assign partitions of '{topic}'"))?;
        Ok((assigned, saved))
    }

    /// Where each partition of the topic starts: at its saved offset, else at
    /// `start_at`. That is for a topic the source has no offset of. A partition
    /// added to one it reads starts at its first row, or `latest` would skip
    /// rows.
    ///
    /// What `start_at` means is saved too, under a key of its own: a restart
    /// before the first checkpoint would otherwise read `latest` again and skip
    /// the rows this run read.
    ///
    /// `restored` has the keys that the tables' last commit holds of this
    /// source. The state backend may have others, which are older; only what a
    /// hybrid handoff `seeded` in this run counts besides.
    async fn topic_starts<C: ConsumerContext + 'static>(
        consumer: &StreamConsumer<C>,
        state_backend: &Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
        reference_name: &str,
        topic: &str,
        start_at: Option<&str>,
        restored: Option<&HashSet<String>>,
        seeded: &BTreeSet<i32>,
        mut shutdown: watch::Receiver<bool>,
    ) -> streamling_core::error::Result<TopicStarts> {
        let read = async |key: String| -> streamling_core::error::Result<Option<i64>> {
            let state = state_backend
                .get(StateKey::from(key))
                .await
                .streamling_with_context(|| format!("reading the offsets of '{topic}'"))?;
            Ok(state.map(|state| state.offset))
        };
        let deadline = Instant::now() + Duration::from_secs(CONSUMER_ASSIGNMENT_TIMEOUT_SEC);
        let partitions = Self::retry_request(topic, deadline, &mut shutdown, || {
            let partitions = Self::fetch_partitions(consumer, topic).map_err(|e| e.to_string())?;
            if partitions.is_empty() {
                return Err("the topic has no partitions".to_string());
            }
            Ok(partitions)
        })
        .await?;

        let mut starts = TopicStarts::new();
        let mut unknown = Vec::new();
        for partition in partitions {
            let key = partition_state_key(reference_name, topic, partition);
            let start_key = format!("{key}:start");
            let committed = restored.is_none_or(|keys| keys.contains(&key));
            let mut offset = None;
            if committed || seeded.contains(&partition) {
                offset = read(key).await?;
            }
            let saved = offset.is_some();
            if !saved && restored.is_none() {
                offset = read(start_key.clone()).await?;
            }
            match offset {
                Some(offset) => {
                    starts.insert(partition, PartitionStart { offset, saved });
                }
                None => unknown.push((partition, start_key)),
            }
        }

        let latest = starts.is_empty() && start_at == Some("latest");
        let mut first_starts = Vec::new();
        for (partition, start_key) in unknown {
            let (low, high) = Self::retry_request(topic, deadline, &mut shutdown, || {
                Self::fetch_watermarks(consumer, topic, partition)
            })
            .await?;
            let offset = if latest { high } else { low };
            let saved = false;
            starts.insert(partition, PartitionStart { offset, saved });
            let updated_at = now_ms();
            first_starts.push((
                StateKey::from(start_key),
                TopicPartitionOffset { offset, updated_at },
            ));
        }
        if restored.is_none() && !first_starts.is_empty() {
            state_backend
                .put_many(first_starts)
                .await
                .streamling_with_context(|| format!("saving the start of '{topic}'"))?;
        }
        Ok(starts)
    }

    /// For a durable backend, whose tables must miss no row: fails if the topic
    /// deleted rows after the last commit of the tables that `source` had not
    /// read. The offsets that come from elsewhere are moved into the topic,
    /// since the consumer doesn't reset them.
    async fn check_starts<C: ConsumerContext + 'static>(
        consumer: &StreamConsumer<C>,
        source: &str,
        topic: &str,
        starts: &mut TopicStarts,
        restored: Option<&HashSet<String>>,
        seeded: &BTreeSet<i32>,
        mut shutdown: watch::Receiver<bool>,
    ) -> streamling_core::error::Result<()> {
        let deadline = Instant::now() + Duration::from_secs(CONSUMER_ASSIGNMENT_TIMEOUT_SEC);
        let committed = |partition: &i32| {
            let key = partition_state_key(source, topic, *partition);
            !seeded.contains(partition) && restored.is_some_and(|keys| keys.contains(&key))
        };
        let reads_topic = starts.keys().any(committed);
        for (partition, start) in starts.iter_mut() {
            let watermarks = Self::retry_request(topic, deadline, &mut shutdown, || {
                Self::fetch_watermarks(consumer, topic, *partition)
            })
            .await?;
            if committed(partition) {
                check_retained(source, topic, *partition, start.offset, watermarks)?;
            } else if reads_topic && !start.saved {
                // Added since the last commit, so none of its rows were read.
                check_retained(source, topic, *partition, 0, watermarks)?;
            } else {
                let (low, high) = watermarks;
                let offset = start.offset.clamp(low, high);
                if offset != start.offset {
                    warn!(
                        "Partition {partition} of topic '{topic}' has the offsets {low} to {high}; source '{source}' starts at {offset} instead of {}",
                        start.offset
                    );
                    start.offset = offset;
                }
            }
        }
        Ok(())
    }

    /// Why the broker has no row where `consumer` reads next.
    fn out_of_range(
        consumer: &StreamConsumer<AssignmentTrackingContext>,
        source: &str,
        topic: &str,
        share: Option<&KafkaTopicPartitionList>,
    ) -> StreamlingError {
        let position = Self::position(consumer, share).unwrap_or_default();
        for TopicPartition {
            partition, offset, ..
        } in TopicPartitionList::from(position).topic_partitions
        {
            if let Ok(watermarks) = Self::fetch_watermarks(consumer, topic, partition)
                && let Err(error) =
                    check_retained(source, topic, partition, offset.offset, watermarks)
            {
                return error;
            }
        }
        streamling_retriable_err!(
            "source '{source}' can't read on in topic '{topic}': the broker has no row at its offset in a partition"
        )
    }

    fn fetch_watermarks<C: ConsumerContext + 'static>(
        consumer: &StreamConsumer<C>,
        topic: &str,
        partition: i32,
    ) -> std::result::Result<(i64, i64), String> {
        let timeout = Duration::from_secs(PARTITION_COUNT_FETCH_TIMEOUT_SEC);
        block_in_place_if_multi_thread(|| consumer.fetch_watermarks(topic, partition, timeout))
            .map_err(|e| format!("the offsets of partition {partition}: {e}"))
    }

    /// Repeats `request`, which asks the broker about `topic`, until it
    /// succeeds or `deadline` passes.
    async fn retry_request<T>(
        topic: &str,
        deadline: Instant,
        shutdown: &mut watch::Receiver<bool>,
        request: impl Fn() -> std::result::Result<T, String>,
    ) -> streamling_core::error::Result<T> {
        loop {
            let error = match request() {
                Ok(response) => return Ok(response),
                Err(error) => error,
            };
            if Instant::now() >= deadline {
                return Err(streamling_retriable_err!(
                    "reading the partitions of topic '{}' failed for {}s: {}",
                    topic,
                    CONSUMER_ASSIGNMENT_TIMEOUT_SEC,
                    error
                ));
            }
            debug!("Reading the partitions of topic '{}': {}", topic, error);
            tokio::select! {
                _ = sleep(Duration::from_secs(1)) => {}
                _ = shutdown.wait_for(|requested| *requested) => {
                    return Err(streamling_retriable_err!(
                        "Kafka source startup for topic '{}' cancelled by shutdown",
                        topic
                    ));
                }
            }
        }
    }

    fn fetch_partitions<C: ConsumerContext + 'static>(
        consumer: &StreamConsumer<C>,
        topic: &str,
    ) -> rdkafka::error::KafkaResult<Vec<i32>> {
        let metadata = block_in_place_if_multi_thread(|| {
            consumer.fetch_metadata(
                Some(topic),
                Duration::from_secs(PARTITION_COUNT_FETCH_TIMEOUT_SEC),
            )
        })?;
        Ok(metadata
            .topics()
            .iter()
            .filter(|t| t.name() == topic)
            .flat_map(|t| t.partitions())
            .map(|partition| partition.id())
            .collect())
    }

    /// Adds the partitions the topic got since `assigned`, which hold only new
    /// rows, and returns whether it got any.
    fn assign_new_partitions<C: ConsumerContext + 'static>(
        consumer: &StreamConsumer<C>,
        topic: &str,
        instance: usize,
        parallelism: usize,
        assigned: &mut KafkaTopicPartitionList,
    ) -> streamling_core::error::Result<bool> {
        let share = match Self::fetch_partitions(consumer, topic) {
            Ok(partitions) => partition_share(&partitions, instance, parallelism),
            Err(e) => {
                warn!("Failed to look for new partitions of topic '{topic}': {e}");
                return Ok(false);
            }
        };
        let mut new = KafkaTopicPartitionList::new();
        for partition in share {
            if assigned.find_partition(topic, partition).is_none() {
                for list in [&mut new, &mut *assigned] {
                    list.add_partition_offset(topic, partition, Offset::Offset(0))
                        .streamling_with_context(|| format!("topic '{topic}'"))?;
                }
            }
        }
        if new.count() == 0 {
            return Ok(false);
        }
        info!("Reading {} new partitions of topic '{topic}'", new.count());
        consumer
            .incremental_assign(&new)
            .streamling_with_context(|| format!("failed to assign partitions of '{topic}'"))?;
        Ok(true)
    }

    /// The offsets of `consumer` that its next checkpoint saves. With `share`,
    /// every partition has one.
    fn position(
        consumer: &StreamConsumer<AssignmentTrackingContext>,
        share: Option<&KafkaTopicPartitionList>,
    ) -> rdkafka::error::KafkaResult<KafkaTopicPartitionList> {
        let position = consumer.position()?;
        match share {
            Some(share) => position_or_start(position, share),
            None => {
                consumer.context().reads.to_save(&position)?;
                Ok(position)
            }
        }
    }

    /// A shutdown requested while this instance was still starting (e.g. the
    /// record-limit stop path firing off a sibling instance's records) is a
    /// graceful stop, not a pipeline failure: this instance consumed nothing,
    /// so ending its stream empty is exact — there is no tail to lose. Letting
    /// the cancellation error propagate instead fails the sink future and turns
    /// a requested drain into exit 1.
    fn shutdown_requested_during_startup(shutdown_rx: &watch::Receiver<bool>) -> bool {
        *streamling_core::shutdown::subscribe().borrow() || *shutdown_rx.borrow()
    }

    fn stop_before_first_record<C: ConsumerContext + 'static>(
        consumer: SafeKafkaConsumer<C>,
        reference_name: &str,
        checkpoint_subscriber_id: streamling_core::checkpoints::channels::SubscriberId,
    ) {
        info!(
            "Kafka source '{}': shutdown requested during startup; stopping before the first record",
            reference_name
        );
        unsubscribe(CHECKPOINT_COORDINATOR_CHANNEL, checkpoint_subscriber_id);
        consumer.unsubscribe();
        consumer.forget();
    }

    /// Polls the consumer until the group assigned partitions to it, and returns
    /// them with the generation of the group.
    ///
    /// If none come within the fetch timeout, we keep retrying.
    async fn wait_for_first_partitions(
        consumer: &StreamConsumer<AssignmentTrackingContext>,
        topic: &str,
    ) -> streamling_core::error::Result<KafkaTopicPartitionList> {
        let shutdown = streamling_core::shutdown::subscribe();
        let fetch_timeout = Duration::from_secs(Self::consumer_fetch_timeout_sec());
        Self::wait_for_first_partitions_cancellable(consumer, topic, fetch_timeout, shutdown).await
    }

    /// [`Self::wait_for_first_partitions`] with an explicit
    /// fetch timeout and shutdown watch (unit-testable without the process
    /// env or flipping the process-global signal).
    ///
    /// A SIGTERM during startup used to be unobservable here: this wait looped
    /// forever (broker unreachable, stuck rebalance, idle topic) and the
    /// consume loop's shutdown handling hadn't been reached yet.
    async fn wait_for_first_partitions_cancellable(
        consumer: &StreamConsumer<AssignmentTrackingContext>,
        topic: &str,
        fetch_timeout: Duration,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> streamling_core::error::Result<KafkaTopicPartitionList> {
        let mut stream = consumer.stream();
        loop {
            let fetch = tokio::time::timeout(fetch_timeout, stream.next());
            tokio::pin!(fetch);
            loop {
                if let Some(assigned) = consumer.context().take_assigned() {
                    return Ok(assigned);
                }
                if *shutdown.borrow() {
                    return Err(streamling_retriable_err!(
                        "Kafka source startup for topic '{}' cancelled by shutdown",
                        topic
                    ));
                }

                // The join can finish mid-fetch with no record to wake the
                // stream, so re-check the assignment without waiting out the fetch.
                tokio::select! {
                    fetched = &mut fetch => match fetched {
                        // A consumer without partitions reads no row.
                        Ok(Some(Ok(_))) => break,
                        Ok(Some(Err(e))) => {
                            return Err(streamling_err!(
                                "joining the consumer group of topic '{}': {:?}",
                                topic,
                                e
                            ));
                        }
                        Ok(None) => {
                            return Err(streamling_err!(
                                "Kafka stream ended unexpectedly (topic: {})",
                                topic
                            ));
                        }
                        Err(_) => {
                            debug!(
                                "no partitions assigned after {}s (topic: {}); retrying",
                                fetch_timeout.as_secs(), topic
                            );
                            break;
                        }
                    },
                    _ = sleep(Duration::from_millis(100)) => {}
                    res = shutdown.changed() => {
                        if res.is_err() {
                            // Watch sender dropped (cannot happen for the
                            // process-global signal): treat as shutdown rather
                            // than spinning on a closed channel.
                            return Err(streamling_retriable_err!(
                                "Kafka source startup for topic '{}' cancelled by shutdown",
                                topic
                            ));
                        }
                        // Flag flipped: loop back — the borrow check at the top
                        // returns the cancellation error.
                    }
                }
            }
        }
    }

    async fn find_offsets_in_state_backend(
        state_backend: Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
        reference_name: String,
        topic_partition_list: KafkaTopicPartitionList,
    ) -> streamling_core::error::Result<KafkaTopicPartitionList> {
        let mut state_topic_partition_list = KafkaTopicPartitionList::new();
        let partitions = TopicPartitionList::from(topic_partition_list).topic_partitions;
        let mut reads = futures::stream::iter(partitions)
            .map(|partition| {
                let state_key = StateKey::from(partition.state_key(reference_name.clone()));
                let state_backend = &state_backend;
                async move { (partition, state_backend.get(state_key).await) }
            })
            .buffered(OFFSET_READS);

        while let Some((topic_partition, state)) = reads.next().await {
            let state =
                state.map_err(|e| state_backend_error("reading a partition offset from", &e))?;
            if let Some(state) = state {
                state_topic_partition_list
                    .add_partition_offset(
                        &topic_partition.topic,
                        topic_partition.partition,
                        Offset::Offset(state.offset),
                    )
                    .unwrap();
            }
        }

        Ok(state_topic_partition_list)
    }
}

/// How an instance gets its partitions, and where it starts in them. Either way
/// returns `None` if shutdown comes first.
struct Startup<'a> {
    consumer: &'a StreamConsumer<AssignmentTrackingContext>,
    state_backend: &'a Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
    reference_name: &'a str,
    topic: &'a str,
    start_at: Option<&'a str>,
    metric_metadata_id: &'a str,
    subscribed_at: StdInstant,
    shutdown_rx: watch::Receiver<bool>,
    task_wait: &'a TaskWaitHandle,
}

impl Startup<'_> {
    fn record(&self, phase: &str, duration: StdDuration) {
        get_metrics_recorder().record_node_startup_phase(phase, duration, self.metric_metadata_id);
    }

    /// With tables: takes a share of the partitions, see
    /// [`KafkaSourceExec::assign_share`]. Returns what that does.
    async fn on_share(
        &self,
        tables: &TableSource,
        topic_starts: &tokio::sync::OnceCell<TopicStarts>,
        seeded: &BTreeSet<i32>,
        instance: usize,
        parallelism: usize,
    ) -> streamling_core::error::Result<Option<(KafkaTopicPartitionList, KafkaTopicPartitionList)>>
    {
        let restored = tables.restored_keys();
        let resolve = || async {
            let mut starts = KafkaSourceExec::topic_starts(
                self.consumer,
                self.state_backend,
                self.reference_name,
                self.topic,
                self.start_at,
                restored.as_ref(),
                seeded,
                streamling_core::shutdown::subscribe(),
            )
            .await?;
            if tables.checkpoints().durable() {
                KafkaSourceExec::check_starts(
                    self.consumer,
                    self.reference_name,
                    self.topic,
                    &mut starts,
                    restored.as_ref(),
                    seeded,
                    streamling_core::shutdown::subscribe(),
                )
                .await?;
            }
            Ok(starts)
        };
        let starts = self
            .task_wait
            .wait_input(topic_starts.get_or_try_init(resolve))
            .await;
        let starts = match starts {
            Ok(starts) => starts,
            Err(_) if KafkaSourceExec::shutdown_requested_during_startup(&self.shutdown_rx) => {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let (assigned, saved) = KafkaSourceExec::assign_share(
            self.consumer,
            self.topic,
            starts,
            instance,
            parallelism,
        )?;
        info!(
            "Reading {} partitions of topic '{}', {} from saved offsets and the others from start_at {:?}",
            assigned.count(),
            self.topic,
            saved.count(),
            self.start_at
        );
        self.record(startup::KAFKA_ASSIGNMENT, self.subscribed_at.elapsed());
        Ok(Some((assigned, saved)))
    }

    /// Without tables: waits for the group to assign partitions, and has the
    /// consumer read them. Returns the offsets that the state backend had.
    async fn in_group(
        &self,
        first_assigned_at: &OnceLock<StdInstant>,
    ) -> streamling_core::error::Result<Option<KafkaTopicPartitionList>> {
        let topic = self.topic;
        let assigned = KafkaSourceExec::wait_for_first_partitions(self.consumer, topic);
        let assigned = match self.task_wait.wait_input(assigned).await {
            Ok(assigned) => assigned,
            Err(_) if KafkaSourceExec::shutdown_requested_during_startup(&self.shutdown_rx) => {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let state_read_at = StdInstant::now();
        let (assigned_after, assignment_wait) = assignment_phases(
            self.subscribed_at,
            first_assigned_at.get().copied(),
            state_read_at,
        );
        self.record(startup::KAFKA_ASSIGNMENT, assigned_after);
        self.record(startup::KAFKA_ASSIGNMENT_WAIT, assignment_wait);
        let (offsets, saved) = self.saved_or_start_at(assigned.clone()).await?;
        self.record(startup::KAFKA_STATE_READ, state_read_at.elapsed());

        let context = self.consumer.context();
        context
            .assign(self.consumer, &offsets)
            .streamling_with_context(|| {
                format!("failed to assign the partitions of topic '{topic}'")
            })?;
        info!(
            "Reading {} partitions of topic '{}', {} from persisted state and the others from start_at {:?}",
            assigned.count(),
            topic,
            saved.count(),
            self.start_at
        );
        Ok(Some(saved))
    }

    /// Replaces each [`Offset::End`] by the number it stands for, which the first
    /// checkpoint can save. A partition without rows would keep the end, and
    /// skip those that come while the source is down or the group rebalances.
    fn resolve_ends(&self, offsets: &KafkaTopicPartitionList) -> rdkafka::error::KafkaResult<()> {
        for mut element in offsets.elements() {
            if element.offset() != Offset::End {
                continue;
            }
            let partition = element.partition();
            match KafkaSourceExec::fetch_watermarks(self.consumer, self.topic, partition) {
                Ok((_, end)) => element.set_offset(Offset::Offset(end))?,
                Err(e) => {
                    // The consumer looks the ends up itself, for as long as it takes.
                    warn!("Reading topic '{}' from its end on: {}", self.topic, e);
                    break;
                }
            }
        }
        Ok(())
    }

    /// Has the consumer read the partitions that a rebalance assigned.
    async fn after_rebalance(&self) -> streamling_core::error::Result<()> {
        let context = self.consumer.context();
        let Some(offsets) = context.take_assigned() else {
            return Ok(());
        };
        let others = context.reads.not_released(&offsets);
        if others.count() > 0 {
            let read =
                retry_if_retriable(|| self.offsets_of_others(&others), "Kafka offset lookup");
            let others = tokio::time::timeout(STATE_BACKEND_TIMEOUT, read)
                .await
                .map_err(|_| {
                    streamling_err!(
                        "the offsets of topic '{}' could not be read within {:?}",
                        self.topic,
                        STATE_BACKEND_TIMEOUT
                    )
                })??;
            set_offsets(&offsets, &others)?;
        }
        if AssignmentTrackingContext::lost(self.consumer) {
            // The revoke callback comes next.
            return Ok(());
        }
        context
            .assign(self.consumer, &offsets)
            .streamling_with_context(|| {
                format!("failed to assign the partitions of topic '{}'", self.topic)
            })
    }

    /// Where partitions start that another process may have read: at the offset
    /// that the group committed last, because a replica can have a state of its
    /// own. One without starts as at startup.
    async fn offsets_of_others(
        &self,
        partitions: &KafkaTopicPartitionList,
    ) -> streamling_core::error::Result<KafkaTopicPartitionList> {
        let timeout = Duration::from_secs(PARTITION_COUNT_FETCH_TIMEOUT_SEC);
        let offsets = block_in_place_if_multi_thread(|| {
            self.consumer.committed_offsets(partitions.clone(), timeout)
        })
        .map_err(|e| {
            streamling_retriable_err!(
                "reading the committed offsets of topic '{}': {}",
                self.topic,
                e
            )
        })?;
        let mut uncommitted = KafkaTopicPartitionList::new();
        for partition in offsets.elements() {
            if partition.offset() == Offset::Invalid {
                uncommitted.add_partition(partition.topic(), partition.partition());
            }
        }
        let (starts, _) = self.saved_or_start_at(uncommitted).await?;
        set_offsets(&offsets, &starts)?;
        Ok(offsets)
    }

    /// Where `partitions` start, see [`startup_offsets`], and those of them that
    /// have a saved offset. One without that this process read before starts where
    /// it did then: the latest offset has moved on.
    async fn saved_or_start_at(
        &self,
        partitions: KafkaTopicPartitionList,
    ) -> streamling_core::error::Result<(KafkaTopicPartitionList, KafkaTopicPartitionList)> {
        let saved = KafkaSourceExec::find_offsets_in_state_backend(
            self.state_backend.clone(),
            self.reference_name.to_string(),
            partitions.clone(),
        )
        .await?;
        let start = || {
            let first_starts = self.consumer.context().reads.first_starts(&partitions)?;
            let mut offsets = startup_offsets(&partitions, &first_starts, self.start_at)?;
            for tp in saved.elements() {
                offsets.set_partition_offset(tp.topic(), tp.partition(), tp.offset())?;
            }
            self.resolve_ends(&offsets).map(|()| offsets)
        };
        let offsets =
            start().streamling_with_context(|| format!("the start of topic '{}'", self.topic))?;
        Ok((offsets, saved))
    }
}

/// Sets the offsets of the partitions of `list` that are in `from`.
fn set_offsets(
    list: &KafkaTopicPartitionList,
    from: &KafkaTopicPartitionList,
) -> streamling_core::error::Result<()> {
    for mut element in list.elements() {
        if let Some(from) = from.find_partition(element.topic(), element.partition()) {
            element
                .set_offset(from.offset())
                .streamling_context("an offset out of range")?;
        }
    }
    Ok(())
}

/// Runs a blocking librdkafka call under `block_in_place` so a slow broker
/// round trip does not pin an async worker. A current_thread runtime (unit
/// tests) calls it directly, where `block_in_place` would panic.
fn block_in_place_if_multi_thread<T>(f: impl FnOnce() -> T) -> T {
    if tokio::runtime::Handle::current().runtime_flavor()
        == tokio::runtime::RuntimeFlavor::MultiThread
    {
        tokio::task::block_in_place(f)
    } else {
        f()
    }
}

/// `(kafka_assignment, kafka_assignment_wait)`: `subscribe` to the first
/// assignment, then the first assignment to `waited_until`. Contiguous, so an
/// unstamped first assignment leaves the whole span in `kafka_assignment`.
fn assignment_phases(
    subscribed_at: StdInstant,
    first_assigned_at: Option<StdInstant>,
    waited_until: StdInstant,
) -> (StdDuration, StdDuration) {
    let assigned_at = first_assigned_at
        .unwrap_or(waited_until)
        .clamp(subscribed_at, waited_until);
    (assigned_at - subscribed_at, waited_until - assigned_at)
}

/// Max known lag over an instance's own partitions; `Some(0)` when it owns
/// none (nothing to consume), `None` when no owned partition's lag is known.
fn own_max_lag(lags: &BTreeMap<i32, i64>, own: &BTreeSet<i32>) -> Option<i64> {
    if own.is_empty() {
        return Some(0);
    }
    own.iter()
        .filter_map(|partition| lags.get(partition))
        .copied()
        .max()
}

fn is_stalled_with_lag(
    has_received_data: bool,
    elapsed_since_last_input: Duration,
    stall_timeout: Duration,
    max_observed_lag: Option<i64>,
) -> bool {
    has_received_data
        && elapsed_since_last_input > stall_timeout
        && max_observed_lag.is_some_and(|lag| lag != 0)
}

fn is_stalled_lag_unavailable(
    has_received_data: bool,
    elapsed_since_last_input: Duration,
    lag_unavailable_for: Option<Duration>,
    stall_timeout: Duration,
) -> bool {
    has_received_data
        && elapsed_since_last_input > stall_timeout
        && lag_unavailable_for.is_some_and(|elapsed| elapsed > stall_timeout)
}

struct KafkaSourceWatchdogState {
    has_received_data: bool,
    last_input_row_at: Instant,
    max_observed_lag: Option<i64>,
    lag_unavailable_since: Option<Instant>,
    stall_timeout: Duration,
    stall_check_count: u64,
    last_stall_log_at: Option<Instant>,
    lag_rx: watch::Receiver<PartitionLags>,
    assignments: PartitionAssignments,
    instance: usize,
}

impl KafkaSourceWatchdogState {
    fn new(
        stall_timeout: Duration,
        lag_rx: watch::Receiver<PartitionLags>,
        assignments: PartitionAssignments,
        instance: usize,
    ) -> Self {
        Self {
            has_received_data: false,
            last_input_row_at: Instant::now(),
            max_observed_lag: None,
            lag_unavailable_since: None,
            stall_timeout,
            stall_check_count: 0,
            last_stall_log_at: None,
            lag_rx,
            assignments,
            instance,
        }
    }

    fn on_record(&mut self) {
        self.has_received_data = true;
        self.last_input_row_at = Instant::now();
        self.stall_check_count = 0;
        self.last_stall_log_at = None;
    }

    fn refresh_lag(&mut self) {
        if !self.has_received_data {
            return;
        }

        self.max_observed_lag = self
            .lag_rx
            .borrow()
            .as_deref()
            .and_then(|lags| self.assignments.own_max_lag(self.instance, lags));

        if self.max_observed_lag.is_some() {
            self.lag_unavailable_since = None;
        } else {
            self.lag_unavailable_since.get_or_insert_with(Instant::now);
        }
    }

    fn is_stalled(&self, elapsed_since_last_input: Duration) -> bool {
        is_stalled_with_lag(
            self.has_received_data,
            elapsed_since_last_input,
            self.stall_timeout,
            self.max_observed_lag,
        ) || is_stalled_lag_unavailable(
            self.has_received_data,
            elapsed_since_last_input,
            self.lag_unavailable_since.map(|ts| ts.elapsed()),
            self.stall_timeout,
        )
    }

    fn stall_message(&self, topic: &str, elapsed_since_last_input: Duration) -> String {
        if is_stalled_with_lag(
            self.has_received_data,
            elapsed_since_last_input,
            self.stall_timeout,
            self.max_observed_lag,
        ) {
            format!(
                "Kafka source stalled for {:?} (timeout: {:?}) with positive lag {:?} (topic: {})",
                elapsed_since_last_input, self.stall_timeout, self.max_observed_lag, topic
            )
        } else {
            format!(
                "Kafka source stalled for {:?} (timeout: {:?}) and watchdog lag was unavailable for {:?} (topic: {})",
                elapsed_since_last_input,
                self.stall_timeout,
                self.lag_unavailable_since.map(|ts| ts.elapsed()),
                topic
            )
        }
    }

    fn check_and_alert(&mut self, topic: &str) {
        let elapsed = self.last_input_row_at.elapsed();
        if !self.is_stalled(elapsed) {
            return;
        }
        self.stall_check_count += 1;
        let should_log = match self.last_stall_log_at {
            None => true,
            Some(last) => last.elapsed() >= WATCHDOG_LOG_INTERVAL,
        };
        if should_log {
            self.last_stall_log_at = Some(Instant::now());
            warn!(
                "{} (occurrence: {})",
                self.stall_message(topic, elapsed),
                self.stall_check_count
            );
        }
    }
}

/// Reports the lag of the partitions the source's local instances own at each
/// tick, both as the `kafka_consumer_messages_lag` gauge and to the stall
/// watchdogs through `partition_lags`.
async fn calculate_lag_task(
    reference_name: String,
    topic: String,
    assignments: PartitionAssignments,
    consumer: SafeKafkaConsumer,
    state_backend: Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
    lag_gauge: Option<SnapshotGauge>,
    lag_report_interval_ms: Option<u64>,
    partition_lags: Arc<watch::Sender<PartitionLags>>,
    mut shutdown_rx: watch::Receiver<bool>,
    cancel: Option<streamling_core::shutdown::CancellationToken>,
) {
    let mut interval = tokio::time::interval(Duration::from_millis(
        lag_report_interval_ms.unwrap_or(DEFAULT_LAG_REPORT_INTERVAL_MS),
    ));

    // Cancellation: ported call sites hand this task its scope's token (the
    // drain ladder cancels it and awaits the tracker). Unported ones (the
    // hybrid source's inner providers, until their Phase 2 port) pass None
    // and lean on the process-wide watch instead — outside job mode nothing
    // flips the provider-level channel, and a lag task that outlives the
    // pipeline gets cancelled at runtime teardown, where its consumer's
    // rd_kafka_destroy can no longer be deferred to a blocking thread.
    let mut global_shutdown_rx = cancel.is_none().then(streamling_core::shutdown::subscribe);

    loop {
        let already_cancelled = match (&cancel, &global_shutdown_rx) {
            (Some(token), _) => token.is_cancelled(),
            (None, Some(rx)) => *rx.borrow(),
            (None, None) => unreachable!("one cancellation source is always present"),
        };
        if already_cancelled {
            info!("Lag task observed shutdown for {}", reference_name);
            break;
        }
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("Lag task received shutdown signal for {}", reference_name);
                    break;
                }
            },
            _ = async {
                match (&cancel, &mut global_shutdown_rx) {
                    (Some(token), _) => token.cancelled().await,
                    (None, Some(rx)) => { let _ = rx.changed().await; }
                    (None, None) => unreachable!("one cancellation source is always present"),
                }
            } => {
                let cancelled_now = match (&cancel, &global_shutdown_rx) {
                    (Some(token), _) => token.is_cancelled(),
                    (None, Some(rx)) => *rx.borrow(),
                    (None, None) => false,
                };
                if cancelled_now {
                    info!("Lag task observed shutdown for {}", reference_name);
                    break;
                }
            },
            _ = interval.tick() => {
                trace!("Calculating lag for reference_name: {}", reference_name);
                let lags = Arc::new(
                    owned_partition_lags(
                        &reference_name,
                        &topic,
                        &assignments.owned(),
                        &consumer,
                        &state_backend,
                    )
                    .await,
                );
                if let Some(lag_gauge) = &lag_gauge {
                    lag_gauge.replace(lags.iter().map(|(partition, lag)| {
                        (vec![("partition", partition.to_string())], *lag as u64)
                    }));
                }
                partition_lags.send_replace(Some(lags));
            }
        }
    }

    partition_lags.send_replace(None);
    info!("Lag task shutting down for {}", reference_name);
}

/// Lag (high watermark minus the committed offset in the state backend) of
/// each `owned` partition. A partition whose lag cannot be read this tick is
/// left out, so the gauge and the stall watchdog see it as unknown rather
/// than as a stale value.
async fn owned_partition_lags(
    reference_name: &str,
    topic: &str,
    owned: &BTreeSet<i32>,
    consumer: &SafeKafkaConsumer,
    state_backend: &Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
) -> BTreeMap<i32, i64> {
    let mut lags = BTreeMap::new();
    for &partition in owned {
        // Add yield point for better cancellation responsiveness
        tokio::task::yield_now().await;

        trace!(
            "Calculating lag for reference_name: {}, topic: {}, partition: {}",
            reference_name, topic, partition
        );
        // A blocking broker round trip (up to the 5s timeout) per partition.
        let high_watermark = match block_in_place_if_multi_thread(|| {
            consumer.fetch_watermarks(topic, partition, Duration::from_secs(5))
        }) {
            Ok((_, high_watermark)) => high_watermark,
            Err(e) => {
                // Only this partition's lag metric is lost; the pipeline runs on.
                warn!(
                    "Failed to fetch watermarks for topic: {}, partition {}: {:?}; lag metric will not be reported",
                    topic, partition, e
                );
                continue;
            }
        };

        let state_key = StateKey::from(partition_state_key(reference_name, topic, partition));
        let tail_at = match state_backend.get(state_key).await {
            Ok(Some(offset_state)) => offset_state.offset,
            Ok(None) => {
                trace!(
                    "No offset found in state backend for topic: {}, partition {}; fallback to 0",
                    topic, partition
                );
                0
            }
            Err(_) => {
                error!(
                    "Failed to fetch offsets from state backend for topic: {}, partition {}; lag metric will not be reported",
                    topic, partition,
                );
                continue;
            }
        };

        lags.insert(partition, (high_watermark - tail_at).max(0));
    }
    lags
}

impl DisplayAs for KafkaSourceExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        // One consumer instance per partition, so this is the source's
        // `parallelism` and the width the rest of the plan inherits.
        write!(
            f,
            "KafkaSourceExec: partitions={}",
            self.cached_properties
                .output_partitioning()
                .partition_count()
        )
    }
}

impl ExecutionPlan for KafkaSourceExec {
    fn name(&self) -> &'static str {
        "KafkaSourceExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cached_properties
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
        let mut builder = RecordBatchReceiverStreamBuilder::new(
            self.full_schema_projected.clone(),
            self.internal_buffer_size as usize,
        );
        let tx = builder.tx();
        // The consume loop runs in a spawned task: waiting on the broker is
        // `starved`, decoding is `busy`.
        let task_wait = TaskWaitMeter::claim(&context);

        let state_backend = self.state_backend.clone();

        // One consumer instance per output partition, all in the same group: the
        // broker hands each a disjoint slice of the topic's Kafka partitions.
        // Checkpoint state is keyed by (topic, kafka partition) and seeks are
        // scoped to this instance's assignment, so instances never collide.
        // Stamped in the rebalance callback, not when the startup wait notices
        // it: the gap between them is `kafka_assignment_wait`.
        let first_assigned_at = Arc::new(OnceLock::new());
        let tables = self.tables.clone();
        let durable = tables.as_ref().is_some_and(|t| t.checkpoints().durable());
        let consumer = SafeKafkaConsumer::new(Self::create_consumer(
            &self.kafka_config,
            // A reset would skip or repeat rows that the tables count.
            if durable {
                Some("error")
            } else {
                self.start_at.as_deref()
            },
            &self.reference_name,
            &self.group_id,
            false,
            AssignmentTrackingContext::new(
                partition,
                self.topic.clone(),
                self.assignments.clone(),
                first_assigned_at.clone(),
                self.handover.instance(partition),
            ),
        ));
        let subscribed_at = StdInstant::now();
        // With tables, `assign_share` takes the partitions.
        if tables.is_none() {
            consumer
                .subscribe(&[&*self.topic])
                .streamling_with_context(|| {
                    format!("failed to subscribe to topic '{}'", self.topic)
                })?;
        }

        let positions = SourcePositions::<KafkaTopicPartitionList>::default();
        if let Some(tables) = &tables {
            let positions = positions.clone();
            let reference_name = self.reference_name.clone();
            tables.track(partition, move |epoch| {
                let Some(position) = positions.at(epoch) else {
                    return Ok(None);
                };
                let partitions = TopicPartitionList::from(position).topic_partitions;
                let entry =
                    |p: TopicPartition| entry(p.state_key(reference_name.clone()), &p.offset);
                partitions
                    .into_iter()
                    .map(entry)
                    .collect::<Result<_, _>>()
                    .map(Some)
            })?;
        }
        // local cache for the state backend
        let mut committed_offsets: Option<KafkaTopicPartitionList> = None;

        let mut converter = match &self.decoding {
            KafkaSourceDecoding::Avro(avro) => {
                // arrow-avro decode: the reader schema drives arrow-avro's schema resolution and
                // supplies the target Arrow schema (== self.payload_schema). Writer schemas are
                // registered by their Confluent registry id on demand; the reader schema is
                // pre-registered under its own id so the common same-id case decodes without a fetch.
                let sr_settings = self
                    .kafka_config
                    .get_schema_registry_settings()
                    .expect("schema_registry_url is required for Avro format");
                let reader_schema_json = serde_json::to_string(&avro.avro_schema)
                    .expect("reader avro schema serializes to JSON");
                // The consume loop flushes after at most `record_batch_size` messages and always
                // takes at least one, so that is the most rows one arrow-avro generation holds.
                let mut decoder = ConfluentAvroDecoder::new()
                    .with_batch_size(self.record_batch_size.max(1) as usize)
                    .with_reader_schema(&avro.avro_schema)
                    .map_err(|e| streamling_err!("failed to set arrow-avro reader schema: {e}"))?
                    // Honor `skip_schema_resolution`: when set, decode each message against its own
                    // writer schema with no writer→reader resolution (matching the vendored path),
                    // then coerce the batch to the target schema by field name.
                    .with_schema_resolution(!avro.skip_schema_resolution);
                decoder
                    .register_writer_schema(avro.reader_schema_id, &reader_schema_json)
                    .map_err(|e| {
                        streamling_err!("failed to register reader schema in arrow-avro store: {e}")
                    })?;
                KafkaSourceConverter::Avro(Box::new(AvroStreamConverter {
                    decoder,
                    sr_settings,
                    versions_client: avro.versions_client.clone(),
                    // Subject convention: TopicNameStrategy with is_key=false yields "{topic}-value".
                    // See SubjectNameStrategy::get_subject in schema_registry_converter.
                    subject: format!("{}-value", self.topic),
                    reader_schema_id: avro.reader_schema_id,
                    skip_schema_resolution: avro.skip_schema_resolution,
                    validate_writer_schema_ordering: avro.validate_writer_schema_ordering,
                    schema_id_overrides: avro.schema_id_overrides.clone(),
                    topic: self.topic.clone(),
                    payload_schema: self.payload_schema.clone(),
                    payload_projection: self.payload_projection.clone(),
                }))
            }
            KafkaSourceDecoding::Json => {
                // Apply the same column projection Avro does, so the decoded batch lines up
                // with `full_schema_projected`. The schema-driven JSON decoder reads fields
                // by name and ignores any payload keys not in the (projected) schema.
                let projected_payload_schema =
                    project_schema(&self.payload_schema, self.payload_projection.as_ref())?;
                KafkaSourceConverter::Json(Box::new(JsonToArrowConverter::new(
                    projected_payload_schema,
                    true,
                    None,
                )))
            }
        };

        let full_schema = self.full_schema_projected.clone();

        let batch_interval = Duration::from_millis(self.record_batch_interval_ms);
        let batch_size_limit = self.record_batch_size as u64;

        let reference_name = self.reference_name.clone();
        // Each consumer instance is its own subscriber; keep the subscriber id
        // so the consume task can unsubscribe on exit. Dropping the receiver
        // while the sender stays in the global channel map makes every later
        // broadcast return SendError — which used to panic sinks/coordinator
        // mid-drain the moment this source exited on shutdown, and with several
        // instances would also fail the coordinator's broadcast to the
        // instances still running.
        let (receiver, checkpoint_subscriber_id) =
            subscribe_with_id(CHECKPOINT_COORDINATOR_CHANNEL);

        let mut metadata = if self.include_metadata {
            Some(KafkaMetadata::default())
        } else {
            None
        };

        let should_enrich_op_column = self.should_enrich_op_column;
        // Append the enriched op column to the data only when the pushed-down
        // scan projection kept it: a transform that recomputes `_gs_op` (or
        // never reads it) lets the engine prune it from the scan schema, and
        // appending the array anyway makes every batch one column wider than
        // the schema ("number of columns(N+1) must match number of fields(N)").
        let append_op_column = self.should_enrich_op_column
            && self
                .full_schema_projected
                .field_with_name(COLUMN_NAME_OP)
                .is_ok();
        let start_at = self.start_at.clone();
        let mut shutdown_rx = self.shutdown_rx.clone();
        let checkpoint_control = self.checkpoint_control.clone();
        let live = LivePartition::of(&context);
        let scope = self.scope.clone();
        let metric_metadata_id = self.metric_metadata_id.clone();
        let kafka_lag_reporter_interval = self.kafka_config.lag_report_interval_ms;
        let metrics_recorder = get_metrics_recorder().clone();
        // One lag reporter per source in this process: instance 0 runs it for
        // the partitions every local instance currently owns.
        //
        // Wrap the lag consumer so its rd_kafka_destroy is deferred to a
        // blocking thread on drop, instead of running inline on a tokio worker
        // (the documented deadlock the main consumer is already protected from).
        let lag_consumer = (partition == 0).then(|| {
            SafeKafkaConsumer::new(Self::create_consumer(
                &self.kafka_config,
                self.start_at.as_deref(),
                &self.reference_name,
                &self.lag_group_id,
                true,
                DefaultConsumerContext,
            ))
        });
        let topic = self.topic.clone();
        let topic_starts = self.topic_starts.clone();
        let seeded = self.seeded.clone();
        let parallelism = self.parallelism;
        let assignments = self.assignments.clone();
        let partition_lags = self.partition_lags.clone();
        let stall_watchdog_timeout = Duration::from_secs(Self::stall_watchdog_timeout_sec());
        builder.spawn(async move {
            // Only the instance that was handed the lag consumer reports lag
            // (one per source, not one per parallel instance); it spawns
            // through the scope so the drain ladder tracks it. Spawn before
            // this instance's own assignment: it may own no partition (more
            // consumers in the group than partitions) while its siblings do.
            if let Some(lag_consumer) = lag_consumer {
                let lag_gauge = metrics_recorder
                    .resolve_snapshot_gauge(KAFKA_CONSUMER_LAG_METRIC, &metric_metadata_id);
                if lag_gauge.is_none() {
                    warn!(
                        "Kafka source '{}': metric '{}' is denied or metadata_id '{}' is not registered; lag will not be exported",
                        reference_name, KAFKA_CONSUMER_LAG_METRIC, metric_metadata_id
                    );
                }
                let lag_task = calculate_lag_task(
                    reference_name.clone(),
                    topic.clone(),
                    assignments.clone(),
                    lag_consumer,
                    state_backend.clone(),
                    lag_gauge,
                    kafka_lag_reporter_interval,
                    partition_lags.clone(),
                    shutdown_rx.clone(),
                    Some(scope.token().clone()),
                );
                scope.spawn(lag_task);
            }
            let mut watchdog = KafkaSourceWatchdogState::new(
                stall_watchdog_timeout,
                partition_lags.subscribe(),
                assignments.clone(),
                partition,
            );
            let startup = Startup {
                consumer: &consumer,
                state_backend: &state_backend,
                reference_name: &reference_name,
                topic: &topic,
                start_at: start_at.as_deref(),
                metric_metadata_id: &metric_metadata_id,
                subscribed_at,
                shutdown_rx: shutdown_rx.clone(),
                task_wait: &task_wait,
            };
            // The partitions `assign_share` took, with the offsets they start at.
            let mut share: Option<KafkaTopicPartitionList> = None;
            let saved = if let Some(tables) = &tables {
                let seeded = seeded.lock().expect("seeded partitions lock").clone();
                let started = startup
                    .on_share(tables, &topic_starts, &seeded, partition, parallelism)
                    .await?;
                started.map(|(assigned, saved)| {
                    assignments.set(partition, list_partitions(&assigned));
                    share = Some(assigned);
                    saved
                })
            } else {
                startup.in_group(&first_assigned_at).await?
            };
            let Some(saved) = saved else {
                Self::stop_before_first_record(consumer, &reference_name, checkpoint_subscriber_id);
                return Ok(());
            };
            if saved.count() > 0 {
                committed_offsets = Some(saved);
            }

            // now, enter the main loop and start processing messages
            let metrics_recorder = get_metrics_recorder().clone();

            // Collection to store checkpoint messages for batch enrichment
            let mut checkpoint_messages_buffer: Vec<CheckpointMessage> = Vec::new();
            // Messages drained from the receiver inside the inner select (e.g.
            // the SourceComplete probe below) that still need full dispatch.
            // We never drop a CheckpointMessage from the receiver: anything
            // we pull off the channel that isn't acted on immediately lands
            // here and is replayed through the main dispatch after the next
            // batch is built.
            // Process-wide shutdown signal (one top-level SIGTERM/SIGINT
            // handler flips it). This replaces the per-iteration
            // `signal(SignalKind::terminate())` listener this loop used to
            // re-create on every outer iteration — a signal landing in the
            // drop/recreate window was lost entirely, leaving the source
            // running until the watchdog force-exited the process.
            let mut global_shutdown_rx = streamling_core::shutdown::subscribe();
            // When a shutdown signal arrives we break the INNER loop only, so
            // the batch already buffered in the converter is still converted
            // and sent (drain, don't drop), then exit the outer loop.
            let mut drain_and_stop = false;
            // True only for exits where downstream is still consuming
            // (shutdown drain, SourceComplete) — the terminal checkpoint
            // below is skipped when the receiver is already gone, since no
            // sink could ever ack it and the wait would just burn budget.
            let mut graceful_exit = false;
            let mut partitions_checked_at = Instant::now();

            // The tables need the position of a source at every marker.
            if tables.is_none()
                && let Some(batch) =
                    consumer.context().before_the_first_row(&positions, &receiver, &full_schema)
            {
                // The loop notices a receiver that is gone.
                let _ = task_wait.send(tx.send(Ok(batch))).await;
            }

            'outer: loop {
                // A shutdown requested before this iteration started (e.g.
                // before the first poll, or while sending the previous batch)
                // would not wake `changed()` below — the subscription has
                // already observed the value. Check it explicitly. Nothing is
                // buffered at the top of an iteration.
                if drain_and_stop || *global_shutdown_rx.borrow() {
                    info!("Kafka source '{}': shutdown requested; stopping", reference_name);
                    graceful_exit = true;
                    break 'outer;
                }

                tokio::select! {
                    done = startup.after_rebalance() => done?,
                    Ok(_) = global_shutdown_rx.wait_for(|requested| *requested) => {
                        drain_and_stop = true;
                    }
                    Ok(_) = shutdown_rx.wait_for(|requested| *requested) => {
                        drain_and_stop = true;
                    }
                }
                if drain_and_stop {
                    continue 'outer;
                }
                watchdog.refresh_lag();
                watchdog.check_and_alert(&topic);

                if let Some(share) = &mut share
                    && partitions_checked_at.elapsed() >= NEW_PARTITIONS_INTERVAL
                {
                    partitions_checked_at = Instant::now();
                    if Self::assign_new_partitions(&consumer, &topic, partition, parallelism, share)? {
                        assignments.set(partition, list_partitions(share));
                    }
                }

                let outer_loop_start_at = Instant::now();
                let deadline = Instant::now() + batch_interval;

                let mut row_kinds = Vec::new();
                let mut batch_row_count = 0u64;
                let mut batch_payload_bytes = 0u64;

                loop {
                    tokio::select! {
                        // Provider-level shutdown (hybrid job-mode termination)
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() {
                                info!("Kafka consumer received shutdown signal");
                                drain_and_stop = true;
                                break;
                            }
                        },
                        // Process-wide shutdown (SIGTERM/SIGINT via the
                        // top-level handler): finish the in-flight batch and
                        // send it before exiting.
                        _ = global_shutdown_rx.changed() => {
                            if *global_shutdown_rx.borrow() {
                                info!("Kafka source '{}': received shutdown signal, draining in-flight batch", reference_name);
                                drain_and_stop = true;
                                break;
                            }
                        },
                        // Await the next record
                        messge = task_wait.wait_input(consumer.recv()) => {
                            match messge {
                                Ok(message) => {
                                    if should_enrich_op_column {
                                        let op = Self::extract_op_from_headers(message.headers());
                                        let row_kind = op.map(RowKind::from_dbz_op).unwrap_or(RowKind::Insert);
                                        metrics_recorder.record_count_w_tags(
                                            "kafka_consumer.row_kind_count",
                                            1,
                                            vec!(("kind", row_kind.to_str().as_ref())),
                                            metric_metadata_id.as_str()
                                        );
                                        if append_op_column {
                                            row_kinds.push(row_kind.to_str());
                                        }
                                    }

                                    if let Some(meta) = &mut metadata {
                                        meta.extract_metadata(&message);
                                    }

                                    converter.decode_and_buffer(&message).await?;
                                    watchdog.on_record();
                                    batch_row_count += 1;
                                    batch_payload_bytes += message.payload().map_or(0, <[u8]>::len) as u64;
                                    if batch_row_count >= batch_size_limit {
                                        break;
                                    }
                                }
                                Err(err) if durable && err.rdkafka_error_code() == Some(rdkafka::types::RDKafkaErrorCode::AutoOffsetReset) => {
                                    return Err(Self::out_of_range(&consumer, &reference_name, &topic, share.as_ref()).into());
                                }
                                Err(err) => {
                                    error!("Error reading from Kafka {:?}", err);
                                    // TODO: retries?
                                }
                            }
                        },
                        _ = sleep_until(deadline) => {
                            break;
                        },
                        _ = consumer.context().assigned.notified() => {
                            break;
                        },
                    }
                }

                let payload_batch = converter.convert_to_batch()?;
                if batch_payload_bytes > 0 {
                    metrics_recorder.record_count("input_bytes_delta", batch_payload_bytes, metric_metadata_id.as_str());
                }

                let mut record_columns = payload_batch.columns().to_vec();
                if append_op_column {
                    record_columns.push(Arc::new(StringArray::from(row_kinds.clone())));
                    row_kinds.clear();
                }

                if let Some(meta) = &mut metadata {
                    meta.copy_records_into(&mut record_columns);
                    meta.clear();
                }

                let record_batch = RecordBatch::try_new(full_schema.clone(), record_columns)?;

                // XXX: looks like we get lots of empty record batches
                if record_batch.num_rows() != 0 {
                    debug!("Record batch size: {:?}", record_batch.num_rows());
                }

                // Always check for checkpoint messages (non-blocking).
                let mut messages_to_process: Vec<CheckpointMessage> = Vec::new();
                loop {
                    match receiver.try_recv() {
                        Ok(msg) => messages_to_process.push(msg),
                        Err(crossbeam::channel::TryRecvError::Empty) => {
                            // No more messages available, exit the loop
                            debug!("Checkpoint loop: channel empty, exiting");
                            break;
                        }
                        Err(crossbeam::channel::TryRecvError::Disconnected) => {
                            warn!("Checkpoint channel disconnected unexpectedly");
                            break;
                        }
                    }
                }

                for message in messages_to_process {
                    match message {
                        CheckpointMessage::Marker { epoch, created_at_ms } => {
                            debug!("Received epoch marker: {:?}", epoch);
                            let sent = epoch.0;
                            let marker = CheckpointMessage::Marker { epoch, created_at_ms };

                            match Self::position(&consumer, share.as_ref()) {
                                Ok(position) => {
                                    debug!("Current position: {:?}", position);
                                    positions.record(std::slice::from_ref(&marker), &position);
                                }
                                Err(e) => {
                                    error!("Failed to get current position: {}", e);
                                }
                            }
                            consumer.context().reads.mark(sent);
                            checkpoint_messages_buffer.push(marker);
                        }
                        CheckpointMessage::Finalizer(epoch) => {
                            debug!("Received epoch finalizer: {:?}", epoch);
                            checkpoint_messages_buffer.push(CheckpointMessage::Finalizer(epoch.clone()));

                            // A soft broker-commit failure (Ok(false)) is
                            // tolerated mid-flight: the next epoch's
                            // cumulative commit covers it (rebalance NoOffset
                            // is the routine case). Hard errors still tear
                            // down the stream — including the state-backend
                            // put timing out (60s is far beyond any healthy
                            // put; a backend gone THAT long should restart
                            // the pipeline rather than wedge this loop, which
                            // also serves the shutdown drain).
                            let _ = Self::commit_offsets_for_finalized_epoch(
                                &consumer,
                                &state_backend,
                                &reference_name,
                                &positions,
                                &mut committed_offsets,
                                &epoch,
                                STATE_BACKEND_TIMEOUT,
                            ).await?;
                        }
                        // SourceComplete no longer arrives on the coordinator
                        // channel: record-limit sinks now request process-wide
                        // shutdown instead (§5.1 Decision 3A), which the select
                        // above observes — falls through to the buffer with the
                        // other pass-through messages.
                        msg => {
                            checkpoint_messages_buffer.push(msg);
                        }
                    }
                }

                // The markers go between this batch, which the positions
                // recorded for them cover, and the rows read after it.
                let markers = checkpoint_batch(&mut checkpoint_messages_buffer, &full_schema);
                for batch in std::iter::once(record_batch).chain(markers) {
                    if let Err(e) = task_wait.send(tx.send(Ok(batch))).await {
                        // this could simply mean shutdown
                        warn!("Error sending record batch: {:?}", e);
                        break 'outer;
                    }
                }
                metrics_recorder.record_elapsed_compute(outer_loop_start_at.elapsed(), metric_metadata_id.as_str());
            }

            // Terminal checkpoint on graceful exit (§8.1 Decision 1B). The
            // loop above drained and sent the in-flight batch, but its offsets
            // commit only on a checkpoint Finalizer. Without one every streaming
            // restart replayed the drained tail (duplicate publishes on
            // non-idempotent sinks).
            if graceful_exit {
                match Self::position(&consumer, share.as_ref()) {
                    Ok(position) => positions.finish(position),
                    Err(e) => {
                        // Without a position the finalize below degrades to a
                        // no-op commit — same replay window as before 1B,
                        // never worse.
                        error!(
                            "Kafka source '{}': failed to read the final consumer position: {}",
                            reference_name, e
                        );
                    }
                }
            }
            if let Some(control) = checkpoint_control.filter(|_| graceful_exit) {
                let mut last =
                    control.last_checkpoint(&reference_name, live, receiver, Vec::new());
                let finalize_timeout =
                    streamling_core::shutdown::terminal_checkpoint_finalize_timeout();
                // The wait and the commit are timed separately so a slow
                // drained-tail commit is attributable from one log line:
                // "waited" is finalization latency (sink acks + notify wake),
                // "committed in" is the broker commit + state-backend
                // persistence that follows.
                let wait_started = std::time::Instant::now();
                // A wait on the sinks is neither input, work, nor a send.
                while let Some(epoch) = task_wait
                    .untimed(last.finalized(&tx, &full_schema))
                    .await
                {
                    let waited = wait_started.elapsed();
                    let commit_started = std::time::Instant::now();
                    // The commit spends what the finalize wait did not use of
                    // the terminal slice (floored so a fast ack still leaves
                    // a real window). This keeps a dead state backend from
                    // silently eating the remaining shutdown budget until the
                    // watchdog force-exits with nothing naming the cause —
                    // the timeout lands in the Err arm below instead.
                    let commit_timeout = finalize_timeout
                        .saturating_sub(waited)
                        .max(Duration::from_secs(2));
                    let kind = if last.covers_end() { "terminal epoch" } else { "epoch" };
                    match Self::commit_offsets_for_finalized_epoch(
                        &consumer,
                        &state_backend,
                        &reference_name,
                        &positions,
                        &mut committed_offsets,
                        &epoch,
                        commit_timeout,
                    )
                    .await
                    {
                        Ok(true) if last.covers_end() => {
                            info!(
                                "Kafka source '{}': terminal epoch {} finalized; drained tail committed (waited {:?} for finalization, committed in {:?})",
                                reference_name,
                                epoch.0,
                                waited,
                                commit_started.elapsed()
                            );
                        }
                        Ok(true) => {}
                        // The broker commit failed: the offsets were NOT
                        // committed, so the success line above must not
                        // print — its presence is the primary pass criterion
                        // for drain verification, and printing it here would
                        // hide a replaying tail behind a "committed" claim.
                        Ok(false) => {
                            error!(
                                "Kafka source '{}': broker offset commit FAILED for {} {}; offsets stay uncommitted (tail replays on restart)",
                                reference_name, kind, epoch.0
                            );
                        }
                        Err(e) => {
                            error!(
                                "Kafka source '{}': failed to commit offsets for {} {}: {} (tail replays on restart)",
                                reference_name, kind, epoch.0, e
                            );
                        }
                    }
                }
            }

            info!("Shutting down Kafka consumer: unsubscribing and unassigning");
            // Drop this instance's subscription before its receiver, or the
            // coordinator's next broadcast fails for every instance still running.
            unsubscribe(CHECKPOINT_COORDINATOR_CHANNEL, checkpoint_subscriber_id);
            consumer.unsubscribe();
            consumer.unassign().expect("Failed to unassign consumer");
            // Always forget after explicit cleanup to avoid redundant drop overhead.
            // SafeKafkaConsumer's Drop impl handles early returns (errors) safely via spawn_blocking.
            consumer.forget();

            Ok(())
        });

        Ok(builder.build())
    }
    fn metrics(&self) -> Option<MetricsSet> {
        None
    }
}

#[derive(Clone)]
pub struct KafkaSourceTableProvider {
    reference_name: String,
    metric_metadata_id: String,
    config: KafkaConfig,
    topic: String,
    start_at: Option<String>, // TODO: use enum
    filter: Option<String>,
    full_schema: SchemaRef,
    payload_schema: SchemaRef,
    decoding: KafkaSourceDecoding,
    should_enrich_op_column: bool,
    record_batch_interval_ms: u64,
    record_batch_size: u32,
    internal_buffer_size: u32,
    include_metadata: bool,
    state_backend: Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
    session_manager: SessionManager,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
    extracted_primary_key: Option<String>,
    checkpoint_control: Option<CheckpointControl>,
    tables: Option<TableSource>,
    /// The partitions that [`Self::seed_offsets`] saved an offset of.
    seeded: Arc<Mutex<BTreeSet<i32>>>,
    scope: Arc<streamling_core::shutdown::ComponentScope>,
    parallelism: usize,
}

impl Debug for KafkaSourceTableProvider {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSourceTableProvider")
            .field("reference_name", &self.reference_name)
            .field("config", &self.config)
            .field("topic", &self.topic)
            .field("start_at", &self.start_at)
            .field("filter", &self.filter)
            .field("full_schema", &self.full_schema)
            .field("payload_schema", &self.payload_schema)
            .field("should_enrich_op_column", &self.should_enrich_op_column)
            .field("record_batch_interval_ms", &self.record_batch_interval_ms)
            .field("record_batch_size", &self.record_batch_size)
            .field("internal_buffer_size", &self.internal_buffer_size)
            .field("include_metadata", &self.include_metadata)
            .finish()
    }
}

fn build_schema_id_overrides_map(
    topic: &str,
    overrides: Vec<SchemaIdOverride>,
) -> Result<HashMap<u32, u32>> {
    let mut map = HashMap::with_capacity(overrides.len());
    for SchemaIdOverride { from, to } in overrides {
        if map.insert(from, to).is_some() {
            streamling_user_bail!(
                "schema_id_overrides for topic '{}' contains duplicate `from` value: {}",
                topic,
                from
            );
        }
    }
    Ok(map)
}

impl KafkaSourceTableProvider {
    pub fn new(
        reference_name: String,
        metric_metadata_id: String,
        config: KafkaConfig,
        topic: String,
        start_at: Option<String>,
        filter: Option<String>,
        record_batch_interval_ms: u64,
        record_batch_size: u32,
        internal_buffer_size: u32,
        include_metadata: bool,
        state_backend: Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
        session_manager: SessionManager,
        validate_writer_schema_ordering: bool,
        schema_id_overrides: Vec<SchemaIdOverride>,
        skip_schema_resolution_unconditional: bool,
        skip_schema_resolution_for_reader_schema_ids: Vec<u32>,
        format: KafkaFormat,
        json_schema: Option<BTreeMap<String, String>>,
        parallelism: usize,
    ) -> Result<Self> {
        let (payload_schema, decoding, extracted_primary_key) = match format {
            KafkaFormat::Avro => {
                if json_schema.is_some() {
                    return Err(streamling_user_err!(
                        "`schema` is only supported with data_format: json"
                    )
                    .into());
                }

                let (avro_schema, reader_schema_id) =
                    KafkaCommon::fetch_avro_schema(&config, &topic)?;
                let payload_schema = convert_avro_schema_to_arrow(avro_schema.clone());

                let schema_id_overrides =
                    build_schema_id_overrides_map(&topic, schema_id_overrides)?;
                let skip_schema_resolution = skip_schema_resolution_unconditional
                    || skip_schema_resolution_for_reader_schema_ids.contains(&reader_schema_id);

                let extracted_primary_key = Self::extract_primary_key(avro_schema.clone())
                    .map_err(|e| {
                        warn!("Could not extract primary key from Avro schema: {}", e);
                        e
                    })
                    .ok();
                if let Some(ref pk) = extracted_primary_key {
                    debug!("Extracted primary key from Avro schema: {}", pk);
                } else {
                    debug!("No primary key found in Avro schema");
                }

                let versions_client = Arc::new(SubjectVersionsClient::new(
                    config.get_schema_registry_settings().ok_or_else(|| {
                        streamling_user_err!("schema_registry_url is required for Avro format")
                    })?,
                ));

                let decoding = KafkaSourceDecoding::Avro(Box::new(AvroSourceDecoding {
                    avro_schema,
                    reader_schema_id,
                    versions_client,
                    validate_writer_schema_ordering,
                    schema_id_overrides,
                    skip_schema_resolution,
                }));

                (payload_schema, decoding, extracted_primary_key)
            }
            KafkaFormat::Json => {
                let schema_map = json_schema.ok_or_else(|| {
                    streamling_user_err!("`schema` is required when data_format is json")
                })?;
                let payload_schema = arrow_schema_from_type_map(&schema_map)?;
                // JSON payloads carry no embedded primary key; it comes from the source config.
                (payload_schema, KafkaSourceDecoding::Json, None)
            }
        };

        let mut should_enrich_op_column = false;
        let mut enriched_schema_fields = payload_schema.fields.to_vec();
        if !enriched_schema_fields
            .iter()
            .any(|f| f.name() == COLUMN_NAME_OP)
        {
            enriched_schema_fields.push(Arc::new(Field::new(
                COLUMN_NAME_OP,
                DataType::Utf8,
                false,
            )));
            should_enrich_op_column = true;
        }

        // Add metadata columns if requested
        if include_metadata {
            KafkaMetadata::enrich_avro_fields(&mut enriched_schema_fields);
        }

        let full_schema = Arc::new(Schema::new(enriched_schema_fields));

        debug!("Full schema: {:?}", full_schema);

        if let Some(ref filter_expr) = filter {
            session_manager.plan_source_filter(filter_expr, &full_schema)?;
        }

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config_for_metadata = config.clone();
        let topic_for_metadata = topic.clone();

        Ok(KafkaSourceTableProvider {
            reference_name,
            metric_metadata_id,
            config,
            topic,
            start_at,
            filter,
            full_schema,
            payload_schema,
            decoding,
            should_enrich_op_column,
            record_batch_interval_ms,
            record_batch_size,
            internal_buffer_size,
            include_metadata,
            state_backend,
            session_manager,
            shutdown_tx,
            shutdown_rx,
            extracted_primary_key,
            checkpoint_control: None,
            tables: None,
            seeded: Arc::default(),
            scope: streamling_core::shutdown::ComponentScope::detached("kafka-source"),
            parallelism: Self::effective_parallelism(
                &config_for_metadata,
                &topic_for_metadata,
                parallelism,
            ),
        })
    }

    /// Wire this source for terminal checkpointing (Decision 1B): on graceful
    /// exit (shutdown drain or SourceComplete) the consume task mints the
    /// terminal epoch, rides its Marker on the final flush batch, and commits
    /// the drained tail's offsets once the sinks ack — closing the
    /// streaming-restart duplicate window. Not used by the hybrid source,
    /// which manages its own terminal epoch.
    pub fn with_checkpoint_control(mut self, control: CheckpointControl) -> Self {
        self.checkpoint_control = Some(control);
        self
    }

    /// For a pipeline with a table backend: its commits hold this source's
    /// offsets.
    pub fn with_tables(mut self, tables: Option<TableSource>) -> Self {
        self.tables = tables;
        self
    }

    /// Attach the run loop's shutdown scope: helper tasks (the lag reporter)
    /// spawn through it so the drain ladder tracks and cancels them.
    pub fn with_scope(mut self, scope: Arc<streamling_core::shutdown::ComponentScope>) -> Self {
        self.scope = scope;
        self
    }

    /// Clamps `parallelism` to the topic's partition count.
    ///
    /// Instances beyond that count get an empty broker assignment and never
    /// start. Clamp and say so instead.
    fn effective_parallelism(config: &KafkaConfig, topic: &str, requested: usize) -> usize {
        let requested = requested.max(1);
        if requested == 1 {
            return 1;
        }
        let partitions = KafkaCommon::build_client(config)
            .create::<rdkafka::consumer::BaseConsumer>()
            .and_then(|client| {
                client.fetch_metadata(
                    Some(topic),
                    Duration::from_secs(PARTITION_COUNT_FETCH_TIMEOUT_SEC),
                )
            })
            .map(|metadata| {
                metadata
                    .topics()
                    .first()
                    .map_or(0, |t| t.partitions().len())
            });

        match partitions {
            Ok(partitions) if partitions > 0 && partitions < requested => {
                warn!(
                    "source parallelism {} exceeds the {} partition(s) of topic '{}'; \
                     running {} consumer instance(s) instead",
                    requested, partitions, topic, partitions
                );
                partitions
            }
            Err(e) => {
                warn!(
                    "could not read the partition count of topic '{}' ({}); running the \
                     requested {} consumer instance(s) unclamped",
                    topic, e, requested
                );
                requested
            }
            _ => requested,
        }
    }

    /// Get the payload schema (data columns only, without _gs_op or __kafka_* metadata)
    pub fn payload_schema(&self) -> SchemaRef {
        self.payload_schema.clone()
    }

    /// Get the primary key extracted from the Avro schema, if available
    pub fn get_extracted_primary_key(&self) -> Option<String> {
        self.extracted_primary_key.clone()
    }

    /// Trigger a clean shutdown of all Kafka consumer tasks
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    /// Seed the Kafka state backend with offsets from an external source (e.g., ClickHouse).
    /// This is used during hybrid source handoff to ensure the Kafka consumer starts
    /// from the correct position after the bounded source completes.
    pub async fn seed_offsets(&self, offsets: &HashMap<i32, u32>) -> Result<()> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        for (partition, offset) in offsets {
            let state_key = StateKey::from(format!(
                "{}:{}:{}",
                self.reference_name, self.topic, partition
            ));
            let offset_state = TopicPartitionOffset {
                offset: *offset as i64,
                updated_at: now,
            };
            self.state_backend
                .put(state_key, offset_state)
                .await
                .map_err(|e| {
                    streamling_err!("seeding offset for partition {}: {:?}", partition, e)
                })?;
            self.seeded
                .lock()
                .expect("seeded partitions lock")
                .insert(*partition);
            // Per-partition seed line, kept at debug! since this fires once
            // per hybrid bounded→unbounded transition (not per checkpoint).
            debug!(
                "Seeded Kafka offset for topic {} partition {} to offset {}",
                self.topic, partition, offset
            );
        }
        debug!(
            "Seeded {} Kafka partition offset(s) for topic '{}'",
            offsets.len(),
            self.topic
        );

        Ok(())
    }

    /// Check whether any persisted partition offset exists for this source.
    /// Probes partition 0 as a heuristic — any Kafka topic has at least partition 0.
    /// Returns false on missing state or backend errors (best-effort probe).
    pub async fn has_any_persisted_offset(&self) -> bool {
        let state_key = StateKey::from(format!("{}:{}:0", self.reference_name, self.topic));
        matches!(self.state_backend.get(state_key).await, Ok(Some(_)))
    }

    /// Check whether persisted partition offsets exist for ALL specified partitions.
    /// Returns false on any missing offset or backend error (best-effort).
    pub async fn has_all_persisted_offsets(&self, partitions: &[i32]) -> bool {
        for partition in partitions {
            let state_key = StateKey::from(format!(
                "{}:{}:{}",
                self.reference_name, self.topic, partition
            ));
            if !matches!(self.state_backend.get(state_key).await, Ok(Some(_))) {
                return false;
            }
        }
        true
    }

    pub(crate) async fn create_physical_plan(
        &self,
        projections: Option<&Vec<usize>>,
        reference_name: String,
        full_schema: SchemaRef,
        payload_schema: SchemaRef,
        config: KafkaConfig,
        topic: String,
        start_at: Option<String>,
        filter: Option<String>,
        decoding: KafkaSourceDecoding,
        should_enrich_op_column: bool,
        record_batch_interval_ms: u64,
        record_batch_size: u32,
        internal_buffer_size: u32,
        include_metadata: bool,
        state_backend: Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // The topology-level source `filter:` is defined against the source's
        // full payload schema. A scan projection pushed down by the engine may
        // prune columns the filter references, so when a filter is present the
        // source is built UNPROJECTED, the filter planned against the full
        // schema, and the projection re-applied on top of the filter.
        let exec_projections = if filter.is_some() { None } else { projections };
        let kafka_source_exec = Arc::new(KafkaSourceExec::new(
            reference_name.clone(),
            exec_projections,
            full_schema,
            payload_schema,
            config,
            topic,
            start_at,
            filter.clone(),
            decoding,
            should_enrich_op_column,
            record_batch_interval_ms,
            record_batch_size,
            internal_buffer_size,
            include_metadata,
            state_backend,
            self.shutdown_rx.clone(),
            self.metric_metadata_id.clone(),
            self.checkpoint_control.clone(),
            self.tables.clone(),
            self.seeded.clone(),
            self.scope.clone(),
            self.parallelism,
        ));

        if let Some(filter_expr) = &filter {
            let unprojected_schema = kafka_source_exec.schema();
            let filter_predicate = self
                .session_manager
                .plan_source_filter(filter_expr, &unprojected_schema)
                .streamling_with_context(|| {
                    format!("invalid filter for source '{reference_name}'")
                })?;
            // Use StreamingFilterExec to preserve batch metadata (including checkpoint markers)
            let original_filter = FilterExec::try_new(filter_predicate, kafka_source_exec)?;
            let filtered: Arc<dyn ExecutionPlan> =
                Arc::new(StreamingFilterExec::from_original(original_filter)?);
            match projections {
                Some(indices) => {
                    // Re-apply the pushed-down projection above the filter so the
                    // scan still returns the projected schema. StreamingProjectionExec
                    // preserves batch metadata (checkpoint markers), like the filter.
                    Ok(Arc::new(StreamingProjectionExec::of_columns(
                        filtered, indices,
                    )?))
                }
                None => Ok(filtered),
            }
        } else {
            Ok(kafka_source_exec)
        }
    }

    /// Extracts primary key information from the doc string (typically populated by the data producers).
    /// Expecting the following JSON object format:
    /// {
    ///   "primaryKeys": ["column1", "column2"]
    /// }
    fn extract_primary_key(avro_schema: AvroSchema) -> streamling_core::error::Result<String> {
        let record_schema = match avro_schema {
            AvroSchema::Union(union) => {
                // Look for record in union variants
                let mut record_opt = None;
                for variant in union.variants() {
                    if let AvroSchema::Record(record) = variant {
                        record_opt = Some(record);
                        break;
                    }
                }
                record_opt
                    .ok_or_else(|| {
                        streamling_user_err!(
                            "expected Avro record schema in union for extracting primary keys"
                        )
                    })?
                    .clone()
            }
            AvroSchema::Record(record) => record,
            _ => {
                return Err(streamling_user_err!(
                    "expected Avro record schema for extracting primary keys"
                ));
            }
        };

        // Either expecting top-level "doc" or "connect.doc" attribute to be present
        let doc = record_schema
            .doc
            .or_else(|| {
                record_schema
                    .attributes
                    .get("connect.doc")
                    .and_then(|attr| attr.as_str().map(|s| s.to_string()))
            })
            .ok_or_else(|| {
                streamling_user_err!(
                    "doc string not found in Avro schema for extracting primary keys"
                )
            })?;

        let parsed: Value = serde_json::from_str(&doc)
            .streamling_context("failed to parse doc string for primary keys")?;
        if let Some(primary_keys) = parsed.get("primaryKeys")
            && let Some(keys_array) = primary_keys.as_array()
        {
            let keys: Vec<String> = keys_array
                .iter()
                .filter_map(|k| k.as_str().map(|s| s.to_string()))
                .collect();
            return Ok(keys.join(","));
        }

        Err(streamling_user_err!("primary keys not found in doc string"))
    }
}

#[async_trait]
impl TableProvider for KafkaSourceTableProvider {
    fn schema(&self) -> SchemaRef {
        self.full_schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.create_physical_plan(
            projection,
            self.reference_name.clone(),
            self.full_schema.clone(),
            self.payload_schema.clone(),
            self.config.clone(),
            self.topic.clone(),
            self.start_at.clone(),
            self.filter.clone(),
            self.decoding.clone(),
            self.should_enrich_op_column,
            self.record_batch_interval_ms,
            self.record_batch_size,
            self.internal_buffer_size,
            self.include_metadata,
            self.state_backend.clone(),
        )
        .await
    }
}

pub struct KafkaSink {
    _reference_name: String,
    schema: SchemaRef,
    config: KafkaConfig,
    topic: String,
    topic_partitions: i32,
    format: KafkaFormat,
    subject_name_strategy: SubjectNameStrategy,
    num_records_before_stop: Option<u64>, // for integration tests only!
    /// Global `num_records_before_stop` progress across the concurrent
    /// per-partition `write_all` streams (`ParallelSinkExec`).
    rows_received: AtomicU64,
    metric_metadata_id: String,
    primary_key: Option<String>,
    /// Maximum number of messages to batch before sending (maps to Kafka's batch.num.messages)
    batch_size: Option<u32>,
    /// Time interval to wait for batching messages in ms (maps to Kafka's linger.ms)
    batch_flush_interval_ms: Option<u64>,
    /// Maximum Kafka protocol request message size in bytes (maps to message.max.bytes)
    message_max_bytes: Option<u32>,
    /// Producer compression codec (maps to librdkafka's compression.type)
    compression: KafkaCompression,
    /// JSON format only: write `decimal_arb` values in compact form.
    compact_decimals: bool,
}

impl KafkaSink {
    pub fn new(
        reference_name: String,
        schema: SchemaRef,
        config: KafkaConfig,
        topic: String,
        topic_partitions: Option<i32>,
        format: KafkaFormat,
        num_records_before_stop: Option<u64>,
        primary_key: Option<String>,
        batch_size: Option<u32>,
        batch_flush_interval_ms: Option<u64>,
        message_max_bytes: Option<u32>,
        compression: KafkaCompression,
        compact_decimals: bool,
    ) -> Self {
        let subject_name_strategy = SubjectNameStrategy::TopicNameStrategy(topic.to_owned(), false);
        let topic_partitions = topic_partitions.unwrap_or(DEFAULT_NUM_PARTITIONS);

        Self {
            _reference_name: reference_name.clone(),
            schema,
            config,
            topic,
            topic_partitions,
            format,
            subject_name_strategy,
            num_records_before_stop,
            rows_received: AtomicU64::new(0),
            metric_metadata_id: reference_name,
            primary_key,
            batch_size,
            batch_flush_interval_ms,
            message_max_bytes,
            compression,
            compact_decimals,
        }
    }

    /// Flush all buffered messages to Kafka, blocking until complete — or, once
    /// shutdown is requested, until the in-flight attempt fails.
    /// Runs via `block_in_place` to avoid stalling other Tokio tasks.
    ///
    /// Mirrors `retry_forever_with_backoff_until_cancelled`: the first attempt
    /// always runs even when shutdown was already requested — a SIGTERM drain
    /// flushes the tail through here, and abandoning it up front is exactly the
    /// tail loss the drain exists to prevent. What shutdown cuts short is the
    /// infinite RE-try loop, so a sick broker (producers are built with
    /// `message.timeout.ms=600000`) can no longer pin the drain until the
    /// watchdog kills the process. Giving up returns an error so the caller
    /// never acks a checkpoint for messages that were not delivered.
    fn flush_producer(
        producer: &KafkaThreadedProducer,
        topic: &str,
        shutdown: &tokio::sync::watch::Receiver<bool>,
    ) -> streamling_core::error::Result<()> {
        Self::flush_producer_bounded(producer, topic, shutdown, StdDuration::from_secs(10))
    }

    /// [`Self::flush_producer`] with an explicit per-attempt timeout, so unit
    /// tests don't have to wait out the production 10s attempts.
    fn flush_producer_bounded(
        producer: &KafkaThreadedProducer,
        topic: &str,
        shutdown: &tokio::sync::watch::Receiver<bool>,
        attempt_timeout: StdDuration,
    ) -> streamling_core::error::Result<()> {
        let flush_start = StdInstant::now();
        loop {
            match producer.flush(Timeout::After(attempt_timeout)) {
                Ok(()) => {
                    debug!(
                        "Kafka producer flush complete for topic: {} (took {:?})",
                        topic,
                        flush_start.elapsed()
                    );
                    return Ok(());
                }
                Err(e) => {
                    warn!(
                        "Kafka producer flush still in progress for topic: {} ({:?} elapsed, outq_len: {}): {}",
                        topic,
                        flush_start.elapsed(),
                        producer.in_flight_count(),
                        e
                    );
                    if *shutdown.borrow() {
                        return Err(streamling_core::streamling_err!(
                            "Kafka producer flush for topic {} abandoned by shutdown after {:?} ({} message(s) still queued)",
                            topic,
                            flush_start.elapsed(),
                            producer.in_flight_count()
                        )
                        .mark_retriable());
                    }
                }
            }
        }
    }

    /// Send one record, absorbing rdkafka `QueueFull` backpressure by polling
    /// the producer and retrying.
    ///
    /// Once shutdown is requested, the retry window becomes bounded: a healthy
    /// broker drains the queue within the window (the tail keeps flowing
    /// during a SIGTERM drain), while a wedged broker can no longer pin the
    /// drain forever. Outside shutdown the loop retries indefinitely, exactly
    /// as before.
    fn send_record_absorbing_queue_full<K, P>(
        producer: &KafkaThreadedProducer,
        mut record: BaseRecord<'_, K, P, Arc<BatchDelivery>>,
        topic: &str,
        shutdown: &tokio::sync::watch::Receiver<bool>,
        shutdown_retry_window: StdDuration,
    ) -> streamling_core::error::Result<()>
    where
        K: rdkafka::message::ToBytes + ?Sized,
        P: rdkafka::message::ToBytes + ?Sized,
    {
        let send_start = StdInstant::now();
        loop {
            match producer.send(record) {
                Ok(()) => return Ok(()),
                Err((
                    rdkafka::error::KafkaError::MessageProduction(
                        rdkafka::types::RDKafkaErrorCode::QueueFull,
                    ),
                    returned_record,
                )) => {
                    if *shutdown.borrow() && send_start.elapsed() >= shutdown_retry_window {
                        return Err(streamling_core::streamling_err!(
                            "Kafka send for topic {} abandoned by shutdown: queue still full after {:?}",
                            topic,
                            send_start.elapsed()
                        )
                        .mark_retriable());
                    }
                    debug!(
                        "rdkafka queue full for topic: {}, polling and retrying",
                        topic
                    );
                    producer.poll(StdDuration::from_millis(100));
                    record = returned_record;
                }
                Err((e, _)) => {
                    return Err(streamling_core::streamling_err!(
                        "Kafka send failed for topic {}: {}",
                        topic,
                        e
                    ));
                }
            }
        }
    }

    /// Assemble the librdkafka producer configuration.
    fn build_producer_config(
        config: &KafkaConfig,
        batch_size: Option<u32>,
        batch_flush_interval_ms: Option<u64>,
        message_max_bytes: Option<u32>,
        compression: KafkaCompression,
    ) -> ClientConfig {
        let mut builder = KafkaCommon::build_client(config);

        builder
            .set("message.timeout.ms", "600000")
            .set("acks", "all");

        let kafka_config_optimizer = KafkaConfigOptimizer::new(config);
        for (key, value) in kafka_config_optimizer.optimized_producer_config() {
            builder.set(key, value);
        }

        if let Some(batch_num_messages) = batch_size {
            builder.set("batch.num.messages", batch_num_messages.to_string());
        }
        if let Some(linger_ms) = batch_flush_interval_ms {
            builder.set("linger.ms", linger_ms.to_string());
        }
        if let Some(max_bytes) = message_max_bytes {
            builder.set("message.max.bytes", max_bytes.to_string());
        }
        // Applied last so the per-sink setting wins over the optimizer default.
        builder.set("compression.type", compression.as_str());

        builder
    }

    /// Builds the producer for one write stream.
    ///
    /// `ParallelSinkExec` runs one `write_all` per input partition, and each
    /// stream owns its producer: its own broker connections, queue, and flush.
    /// A marker flush therefore waits only on this stream's messages. Write
    /// parallelism comes from the plan (`StreamingRepartitionExec` upstream),
    /// not from routing rows between producers inside the sink.
    fn create_producer(&self) -> streamling_core::error::Result<KafkaThreadedProducer> {
        info!(
            "Creating Kafka producer for topic: {} (message.timeout.ms=600000, acks=all, batch_size={:?}, batch_flush_interval_ms={:?}, message_max_bytes={:?}, compression={})",
            self.topic,
            self.batch_size,
            self.batch_flush_interval_ms,
            self.message_max_bytes,
            self.compression.as_str(),
        );

        Self::build_producer_config(
            &self.config,
            self.batch_size,
            self.batch_flush_interval_ms,
            self.message_max_bytes,
            self.compression,
        )
        .create_with_context(KafkaProducerContext::new())
        .streamling_context("failed to create Kafka producer")
    }

    async fn send_batch_to_kafka_as_avro(
        &self,
        batch: &RecordBatch,
        producer: &KafkaThreadedProducer,
        converter: &FromArrowToAvroConverter,
        encoder: &AvroEncoder<'_>,
        metrics_recorder: Arc<MetricsRecorder>,
        delivery: &Arc<BatchDelivery>,
    ) -> streamling_core::error::Result<()> {
        let num_rows = batch.num_rows();

        debug!(
            "Sending batch with {} rows to Kafka topic: {}",
            num_rows, self.topic,
        );

        let serialized_values = converter.convert_from_batch(batch)?;

        let row_kinds = RowKind::extract_row_kinds_from_batch(batch);

        let keys = if let Some(ref pk) = self.primary_key {
            Some(self.extract_keys_from_batch(batch, pk)?)
        } else {
            None
        };

        let mut encoded_payloads = Vec::new();
        let mut total_bytes: usize = 0;
        for value in serialized_values.into_iter() {
            let value = Union(1, Box::new(value));
            let encode_start_at = Instant::now();
            let encoded_payload = encoder
                .encode_value(value, &self.subject_name_strategy)
                .await
                .streamling_context("failed to encode Avro message")?;
            metrics_recorder.record_time(
                "kafka_producer.msg_encode_latency",
                encode_start_at.elapsed(),
                self.metric_metadata_id.as_str(),
            );
            let bytes = encoded_payload.to_bytes().to_vec();
            total_bytes += bytes.len();
            encoded_payloads.push(bytes);
        }
        let avg_msg_bytes = total_bytes.checked_div(num_rows).unwrap_or(0);
        debug!(
            "Encoded {} rows for topic: {} ({} bytes total, {} bytes/msg avg)",
            num_rows, self.topic, total_bytes, avg_msg_bytes,
        );

        self.send_payloads_to_producer(
            encoded_payloads,
            &row_kinds,
            keys.as_ref(),
            producer,
            delivery,
        )
    }

    /// Extract keys from batch based on primary key column names
    fn extract_keys_from_batch(
        &self,
        batch: &RecordBatch,
        primary_key: &str,
    ) -> streamling_core::error::Result<Vec<String>> {
        use datafusion::common::ScalarValue;

        let key_columns: Vec<&str> = primary_key.split(',').map(|s| s.trim()).collect();
        let num_rows = batch.num_rows();
        let mut keys = Vec::with_capacity(num_rows);

        let mut key_arrays = Vec::new();
        for col_name in &key_columns {
            let column = batch.column_by_name(col_name).ok_or_else(|| {
                streamling_user_err!("primary key column '{}' not found in batch", col_name)
            })?;
            key_arrays.push(column);
        }

        for row_idx in 0..num_rows {
            let mut key_parts = Vec::new();
            for column in &key_arrays {
                let scalar_value = ScalarValue::try_from_array(column, row_idx)?;
                key_parts.push(scalar_value.to_string());
            }
            keys.push(key_parts.join(":"));
        }

        Ok(keys)
    }

    fn send_batch_to_kafka_as_json(
        &self,
        batch: &RecordBatch,
        producer: &KafkaThreadedProducer,
        converter: &FromArrowToJsonConverter,
        delivery: &Arc<BatchDelivery>,
    ) -> streamling_core::error::Result<()> {
        let num_rows = batch.num_rows();

        debug!(
            "Sending batch with {} rows as JSON to Kafka topic: {}",
            num_rows, self.topic,
        );

        let serialized_values = converter.convert_from_batch(batch)?;

        let row_kinds = RowKind::extract_row_kinds_from_batch(batch);

        let keys = if let Some(ref pk) = self.primary_key {
            Some(self.extract_keys_from_batch(batch, pk)?)
        } else {
            None
        };

        self.send_payloads_to_producer(
            serialized_values,
            &row_kinds,
            keys.as_ref(),
            producer,
            delivery,
        )
    }

    /// Send pre-serialized payloads to Kafka producers with key-based partitioning,
    /// operation headers, and backpressure handling.
    /// Uses `block_in_place` since rdkafka's `send` is a blocking call.
    fn send_payloads_to_producer(
        &self,
        payloads: Vec<Vec<u8>>,
        row_kinds: &[RowKind],
        keys: Option<&Vec<String>>,
        producer: &KafkaThreadedProducer,
        delivery: &Arc<BatchDelivery>,
    ) -> streamling_core::error::Result<()> {
        let topic = &self.topic;
        let shutdown = streamling_core::shutdown::subscribe();
        tokio::task::block_in_place(|| {
            for (i, encoded_bytes) in payloads.into_iter().enumerate() {
                let key = keys.map(|k| &k[i]);
                producer.context().check_error()?;

                let op = row_kinds[i].to_dbz_op();
                let headers = OwnedHeaders::new().insert(Header {
                    key: KAFKA_HEADER_OPERATION,
                    value: Some(op.as_str()),
                });

                let mut record = BaseRecord::with_opaque_to(topic, delivery.clone())
                    .payload(&encoded_bytes)
                    .headers(headers);

                if let Some(k) = key {
                    record = record.key(k.as_str());
                }

                Self::send_record_absorbing_queue_full(
                    producer,
                    record,
                    topic,
                    &shutdown,
                    QUEUE_FULL_SHUTDOWN_RETRY_WINDOW,
                )?;
            }
            Ok(())
        })
    }

    fn create_avro_encoder(&self) -> AvroEncoder<'_> {
        AvroEncoder::new(
            self.config
                .get_schema_registry_settings()
                .expect("schema_registry_url is required for Avro format"),
        )
    }

    fn create_avro_converter(&self) -> FromArrowToAvroConverter {
        FromArrowToAvroConverter::new(self.schema.clone(), self.topic.clone())
    }

    fn create_json_converter(&self) -> FromArrowToJsonConverter {
        FromArrowToJsonConverter::new().with_compact_decimals(self.compact_decimals)
    }

    async fn ensure_topic_and_schema_exist(&self) -> streamling_core::error::Result<()> {
        let builder = KafkaCommon::build_client(&self.config);

        let admin_client: AdminClient<_> = builder
            .create()
            .streamling_context("failed to create Kafka admin client")?;

        let topic_exists = tokio::task::block_in_place(|| {
            match admin_client
                .inner()
                .fetch_metadata(Some(&self.topic), Duration::from_secs(10))
            {
                Ok(metadata) => metadata
                    .topics()
                    .first()
                    .map(|t| !t.partitions().is_empty())
                    .unwrap_or(false),
                Err(e) => {
                    warn!(
                        "Failed to fetch metadata for topic {}: {}, will attempt creation",
                        self.topic, e
                    );
                    false
                }
            }
        });

        if topic_exists {
            debug!("Topic {} already exists, skipping creation", self.topic);
        } else {
            let mut new_topic = NewTopic::new(
                self.topic.as_str(),
                self.topic_partitions,
                TopicReplication::Fixed(-1),
            )
            .set("retention.ms", "-1");

            if self.primary_key.is_some() {
                new_topic = new_topic.set("cleanup.policy", "compact");
            }

            let admin_opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(30)));

            match admin_client.create_topics(&[new_topic], &admin_opts).await {
                Ok(results) => {
                    for result in results {
                        match result {
                            Ok(topic_name) => {
                                info!(
                                    "Successfully created topic {} with {} partitions",
                                    topic_name, self.topic_partitions
                                );
                            }
                            Err((topic_name, error)) => {
                                if error.to_string().contains("already exists") {
                                    debug!("Topic {} already exists", topic_name);
                                } else {
                                    return Err(streamling_err!(
                                        "creating topic '{}': {}",
                                        topic_name,
                                        error
                                    ));
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    return Err(streamling_err!("creating topic '{}': {}", self.topic, e));
                }
            }
        }

        // Make sure the schema this sink encodes with is the subject's latest
        // version. The encoder fetches the registered schema itself, so a
        // subject left holding an older shape — a wide-int column registered
        // as plain `bytes` before the decimal_arb migration gave it a
        // `decimal` logicalType — made every record fail validation on the
        // first encode, forever (the subject was never re-registered). When
        // the registered schema differs, register ours as a new version; the
        // registry's compatibility check decides whether that is allowed.
        if self.format == KafkaFormat::Avro {
            let schema_registry_settings =
                self.config.get_schema_registry_settings().ok_or_else(|| {
                    streamling_user_err!("schema_registry_url is required for Avro format")
                })?;
            let avro_schema = to_avro(&self.topic, &self.schema.fields)?;
            let avro_schema =
                post_process_avro_schema_for_writing(avro_schema, self.primary_key.clone());

            let registered = KafkaCommon::fetch_avro_schema(&self.config, &self.topic).ok();
            if let Some((existing, existing_id)) = &registered {
                if !avro_schemas_differ(existing, &avro_schema) {
                    debug!(
                        "Schema already registered for topic {} (id {}); nothing to register",
                        self.topic, existing_id
                    );
                    return Ok(());
                }
                info!(
                    "Registered Avro schema for topic {} (id {}) differs from the schema this \
                     sink writes; registering a new version",
                    self.topic, existing_id
                );
            }

            let subject = self
                .subject_name_strategy
                .get_subject()
                .streamling_with_context(|| {
                    format!("failed to get subject name for topic '{}'", self.topic)
                })?;
            let schema = SuppliedSchema {
                name: None,
                schema_type: SchemaType::Avro,
                schema: serde_json::to_string(&avro_schema).streamling_with_context(|| {
                    format!("failed to serialize Avro schema for topic '{}'", self.topic)
                })?,
                references: vec![],
            };

            let registered_schema =
                post_schema(&schema_registry_settings, subject.clone(), schema).await;

            let registered_schema = registered_schema.streamling_with_context(|| {
                format!(
                    "failed to register schema with Schema Registry (topic: {}, subject: {}). {}",
                    self.topic,
                    subject,
                    refused_schema_hint(registered.as_ref())
                )
            })?;

            debug!("Registered schema with id: {}", registered_schema.id);
        }

        Ok(())
    }
}

#[async_trait]
impl DataSink for KafkaSink {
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
        let mut row_count = 0;

        self.ensure_topic_and_schema_exist().await?;

        // One producer per write stream, inside SafeKafkaProducer so its
        // rdkafka teardown runs on a detached OS thread and can never deadlock
        // the drain.
        let safe_producer = SafeKafkaProducer::new(self.create_producer()?);
        let producer: &KafkaThreadedProducer = &safe_producer;
        let metrics_recorder = get_metrics_recorder().clone();
        let shutdown = streamling_core::shutdown::subscribe();

        let sink_converter = match self.format {
            KafkaFormat::Avro => KafkaSinkConverter::Avro {
                converter: self.create_avro_converter(),
                encoder: self.create_avro_encoder(),
            },
            KafkaFormat::Json => KafkaSinkConverter::Json {
                converter: self.create_json_converter(),
            },
        };

        while let Some(batch) = data.next().await.transpose()? {
            let arrival_time_ms = now_ms();

            if batch.num_rows() != 0 {
                let start_at = Instant::now();
                // Counted by the broker's delivery acks, not here.
                let delivery =
                    BatchDelivery::new(&batch, metrics_recorder.clone(), &self.metric_metadata_id);
                match &sink_converter {
                    KafkaSinkConverter::Avro { converter, encoder } => {
                        self.send_batch_to_kafka_as_avro(
                            &batch,
                            producer,
                            converter,
                            encoder,
                            metrics_recorder.clone(),
                            &delivery,
                        )
                        .await?;
                    }
                    KafkaSinkConverter::Json { converter } => {
                        self.send_batch_to_kafka_as_json(&batch, producer, converter, &delivery)?;
                    }
                }
                metrics_recorder.record_time(
                    "kafka_producer.batch_send_latency",
                    start_at.elapsed(),
                    self.metric_metadata_id.as_str(),
                );
                metrics_recorder
                    .record_elapsed_compute(start_at.elapsed(), self.metric_metadata_id.as_str());
            }

            row_count += batch.num_rows();
            let total_received = self
                .rows_received
                .fetch_add(batch.num_rows() as u64, Ordering::SeqCst)
                + batch.num_rows() as u64;

            let checkpoint_messages = extract_checkpoint_messages(batch.schema().metadata());
            trace!(
                "Extracted checkpoint messages from batch metadata: {:?}",
                checkpoint_messages
            );

            for message in checkpoint_messages {
                if let CheckpointMessage::Marker {
                    epoch,
                    created_at_ms,
                } = message
                {
                    let arrival_latency_ms = arrival_time_ms.saturating_sub(created_at_ms);
                    metrics_recorder.record_time(
                        "checkpoint_marker_arrival",
                        StdDuration::from_millis(arrival_latency_ms),
                        self.metric_metadata_id.as_str(),
                    );

                    let ack_start = StdInstant::now();

                    debug!(
                        "Received marker for epoch {}, flushing Kafka producer for topic: {}",
                        epoch.0, self.topic,
                    );
                    tokio::task::block_in_place(|| {
                        Self::flush_producer(producer, &self.topic, &shutdown)
                    })
                    .map_err(datafusion::error::DataFusionError::from)?;

                    producer.context().check_error().map_err(|e| {
                        datafusion::error::DataFusionError::from(
                            streamling_core::streamling_err!("Kafka producer error: {}", e)
                                .mark_retriable(),
                        )
                    })?;

                    let sink_id = get_reference_name_from_metric_key(&self.metric_metadata_id);
                    // Best-effort: see the postgres sink — a receiver dropped
                    // during shutdown must not panic the sink mid-drain.
                    if report_marker_at_sink(&sink_id, epoch.clone()) {
                        send_checkpoint_ack(epoch, &sink_id);
                    }
                    metrics_recorder.record_time(
                        "checkpoint_sink_flush",
                        ack_start.elapsed(),
                        self.metric_metadata_id.as_str(),
                    );
                }
            }

            // Compare against the global received count so the stop threshold
            // stays global across the concurrent per-partition streams.
            if let Some(num_records_before_stop) = self.num_records_before_stop
                && total_received >= num_records_before_stop
            {
                // Record-limit reached: request process-wide graceful shutdown
                // so every source drains and ends its stream — the same path
                // SIGTERM takes (test-only mode).
                streamling_core::shutdown::request_shutdown();
                break;
            }
        }

        tokio::task::block_in_place(|| Self::flush_producer(producer, &self.topic, &shutdown))
            .map_err(datafusion::error::DataFusionError::from)?;
        producer.context().check_error().map_err(|e| {
            datafusion::error::DataFusionError::from(
                streamling_core::streamling_err!("Kafka producer error: {}", e).mark_retriable(),
            )
        })?;

        info!(
            "[{}] write_all completed with {} rows (topic '{}')",
            get_reference_name_from_metric_key(&self.metric_metadata_id),
            row_count,
            self.topic
        );

        Ok(row_count as u64)
    }
}

impl Debug for KafkaSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSink").finish()
    }
}

impl DisplayAs for KafkaSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(f, "KafkaSink")
            }
        }
    }
}

#[derive(Debug)]
pub struct KafkaSinkTableProvider {
    metric_metadata_id: String,
    schema: SchemaRef,
    config: KafkaConfig,
    topic: String,
    topic_partitions: Option<i32>,
    format: KafkaFormat,
    num_records_before_stop: Option<u64>,
    primary_key: Option<String>,
    /// Maximum number of messages to batch before sending (maps to Kafka's batch.num.messages)
    batch_size: Option<u32>,
    /// Time interval to wait for batching messages in ms (maps to Kafka's linger.ms)
    batch_flush_interval_ms: Option<u64>,
    /// Maximum Kafka protocol request message size in bytes (maps to message.max.bytes)
    message_max_bytes: Option<u32>,
    /// Producer compression codec (maps to librdkafka's compression.type)
    compression: KafkaCompression,
    deduplicate: bool,
    compact_decimals: bool,
    telemetry: Option<Telemetry>,
}

impl KafkaSinkTableProvider {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        metric_metadata_id: String,
        schema: SchemaRef,
        config: KafkaConfig,
        topic: String,
        topic_partitions: Option<i32>,
        format: KafkaFormat,
        num_records_before_stop: Option<u64>,
        primary_key: Option<String>,
        batch_size: Option<u32>,
        batch_flush_interval_ms: Option<u64>,
        message_max_bytes: Option<u32>,
        compression: KafkaCompression,
        deduplicate: Option<bool>,
        compact_decimals: bool,
        telemetry: Option<Telemetry>,
    ) -> Self {
        Self {
            metric_metadata_id,
            schema,
            config,
            topic,
            topic_partitions,
            format,
            num_records_before_stop,
            primary_key,
            batch_size,
            batch_flush_interval_ms,
            message_max_bytes,
            compression,
            deduplicate: deduplicate.unwrap_or(true),
            compact_decimals,
            telemetry,
        }
    }
}

#[async_trait]
impl TableProvider for KafkaSinkTableProvider {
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
        not_impl_err!("Reading is not implemented for KafkaSinkTableProvider")
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        _insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let kafka_sink = Arc::new(KafkaSink::new(
            self.metric_metadata_id.clone(),
            self.schema.clone(),
            self.config.clone(),
            self.topic.clone(),
            self.topic_partitions,
            self.format.clone(),
            self.num_records_before_stop,
            self.primary_key.clone(),
            self.batch_size,
            self.batch_flush_interval_ms,
            self.message_max_bytes,
            self.compression,
            self.compact_decimals,
        ));
        let metric_metadata_id = self.metric_metadata_id.clone();
        // Acks follow a producer flush that reported no delivery error.
        let wrapper_data_sink = Arc::new(
            WrappingDataSink::new(
                kafka_sink,
                metric_metadata_id.clone(),
                self.primary_key.clone().filter(|_| self.deduplicate),
                self.telemetry.as_ref(),
            )
            .with_delivery_tracking(true),
        );
        Ok(Arc::new(ParallelSinkExec::new(
            input,
            wrapper_data_sink,
            get_reference_name_from_metric_key(&metric_metadata_id),
        )))
    }
}

#[cfg(test)]
mod tests {
    fn offsets(list: &KafkaTopicPartitionList) -> Vec<(i32, Offset)> {
        let mut out: Vec<(i32, Offset)> = list
            .elements()
            .iter()
            .map(|tp| (tp.partition(), tp.offset()))
            .collect();
        out.sort_by_key(|(p, _)| *p);
        out
    }

    fn assignment(partitions: &[i32]) -> KafkaTopicPartitionList {
        let mut list = KafkaTopicPartitionList::new();
        for p in partitions {
            list.add_partition("t", *p);
        }
        list
    }

    #[test]
    fn a_partition_without_rows_keeps_its_start_offset() {
        let mut position = assignment(&[0, 1]);
        position
            .set_partition_offset("t", 0, Offset::Offset(12))
            .unwrap();
        let mut start = assignment(&[0, 1]);
        start.set_all_offsets(Offset::Offset(10)).unwrap();
        assert_eq!(
            offsets(&position_or_start(position, &start).unwrap()),
            [(0, Offset::Offset(12)), (1, Offset::Offset(10))]
        );
    }

    /// A topic of a mock cluster, and the state of the source that reads it.
    struct StartsFixture {
        cluster: rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        topic: &'static str,
        config: KafkaConfig,
        state: Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
    }

    impl StartsFixture {
        /// Every partition holds one row.
        async fn new(topic: &'static str, partitions: i32) -> Self {
            use streamling_state::StateOperatorBackendFactory;
            use streamling_state::in_memory::InMemoryStateOperatorBackendFactory;

            let cluster = rdkafka::mocking::MockCluster::new(1).expect("mock cluster");
            cluster.create_topic(topic, partitions, 1).expect("topic");
            let mut config = test_kafka_config();
            config.brokers = cluster.bootstrap_servers();
            let state = InMemoryStateOperatorBackendFactory::new()
                .unwrap()
                .create::<TopicPartitionOffset>(topic);
            let fixture = Self {
                cluster,
                topic,
                config,
                state,
            };
            for partition in 0..partitions {
                fixture.produce(partition).await;
            }
            fixture
        }

        async fn produce(&self, partition: i32) {
            self.produce_row(partition, "row").await;
        }

        /// Has the partition drop the rows it held: the mock keeps 5 MB.
        async fn drop_rows(&self, partition: i32) {
            for _ in 0..7 {
                self.produce_row(partition, &"x".repeat(900_000)).await;
            }
        }

        async fn produce_row(&self, partition: i32, payload: &str) {
            use rdkafka::producer::{FutureProducer, FutureRecord};
            let producer: FutureProducer =
                KafkaCommon::build_client(&self.config).create().unwrap();
            let record = FutureRecord::<str, str>::to(self.topic)
                .partition(partition)
                .payload(payload);
            producer
                .send(record, StdDuration::from_secs(10))
                .await
                .expect("produce");
        }

        async fn save(&self, source: &str, partition: i32, offset: i64) -> String {
            let key = partition_state_key(source, self.topic, partition);
            let updated_at = 0;
            let state = TopicPartitionOffset { offset, updated_at };
            let state_key = StateKey::from(key.clone());
            self.state.put(state_key, state).await.unwrap();
            key
        }

        fn consumer(&self) -> StreamConsumer {
            KafkaCommon::build_client(&self.config)
                .set("group.id", self.topic)
                .create()
                .expect("consumer")
        }

        async fn starts(
            &self,
            source: &str,
            start_at: Option<&str>,
            restored: Option<&HashSet<String>>,
            seeded: &[i32],
        ) -> TopicStarts {
            let (_shutdown, stopping) = tokio::sync::watch::channel(false);
            KafkaSourceExec::topic_starts(
                &self.consumer(),
                &self.state,
                source,
                self.topic,
                start_at,
                restored,
                &seeded.iter().copied().collect(),
                stopping,
            )
            .await
            .unwrap()
        }
    }

    /// `starts` for a durable backend whose last commit holds `restored`.
    async fn checked(
        topic: &StartsFixture,
        mut starts: TopicStarts,
        restored: &[String],
        seeded: &[i32],
    ) -> streamling_core::error::Result<Vec<i64>> {
        let restored: HashSet<String> = restored.iter().cloned().collect();
        let (_shutdown, stopping) = tokio::sync::watch::channel(false);
        KafkaSourceExec::check_starts(
            &topic.consumer(),
            "source",
            topic.topic,
            &mut starts,
            (!restored.is_empty()).then_some(&restored),
            &seeded.iter().copied().collect(),
            stopping,
        )
        .await?;
        Ok(start_offsets(&starts))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_topic_that_kept_every_unread_row_passes_the_start_check() {
        let topic = StartsFixture::new("kept-topic", 2).await;
        // All rows read, and none yet.
        let restored = [
            topic.save("source", 0, 1).await,
            topic.save("source", 1, 0).await,
        ];
        let keys = restored.iter().cloned().collect();
        let starts = topic.starts("source", None, Some(&keys), &[]).await;
        assert_eq!(
            checked(&topic, starts, &restored, &[]).await.unwrap(),
            [1, 0]
        );

        topic.cluster.create_topic("empty-topic", 1, 1).unwrap();
        let empty = StartsFixture {
            topic: "empty-topic",
            ..topic
        };
        let restored = [empty.save("source", 0, 0).await];
        let keys = restored.iter().cloned().collect();
        let starts = empty.starts("source", None, Some(&keys), &[]).await;
        assert_eq!(checked(&empty, starts, &restored, &[]).await.unwrap(), [0]);
    }

    #[test]
    fn only_deleted_rows_that_were_not_read_fail_the_start_check() {
        let check = |offset, low, high| {
            let checked = check_retained("source", "topic", 3, offset, (low, high));
            checked.map_err(|error| error.to_string())
        };
        // Retention emptied the partition after the source had read it all.
        assert_eq!(check(7, 7, 7), Ok(()));
        // Compaction removes rows between the watermarks.
        assert_eq!(check(5, 0, 9), Ok(()));
        let error = check(5, 6, 9).unwrap_err();
        assert!(error.contains("partition 3 of topic 'topic' starts at offset 6, but source 'source' has read it only up to offset 5"), "{error}");
        assert!(error.contains("Use a new application ID"), "{error}");
        let error = check(10, 0, 9).unwrap_err();
        assert!(
            error.contains("ends at offset 9, but source 'source' has read it up to offset 10"),
            "{error}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_offsets_of_the_tables_commit_fail_when_the_topic_deleted_rows() {
        let topic = StartsFixture::new("deleted-topic", 2).await;
        let start = |offset, saved| PartitionStart { offset, saved };
        let starts = |first, second| TopicStarts::from([(0, first), (1, second)]);
        let low = {
            topic.drop_rows(1).await;
            let starts = topic.starts("other", None, None, &[]).await;
            start_offsets(&starts)[1]
        };
        assert!(low > 0);
        let keys = [0, 1].map(|partition| partition_state_key("source", topic.topic, partition));

        let committed = starts(start(1, true), start(0, true));
        let error = checked(&topic, committed.clone(), &keys, &[])
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains(&format!(
                "partition 1 of topic 'deleted-topic' starts at offset {low}"
            )),
            "{error}"
        );
        // The topic got partition 1 after the commit.
        let added = starts(start(1, true), start(low, false));
        let error = checked(&topic, added, &keys[..1], &[]).await.unwrap_err();
        assert!(error.to_string().contains("only up to offset 0"), "{error}");

        // A run that ended before its first commit, and a hybrid handoff.
        assert_eq!(
            checked(&topic, starts(start(0, false), start(0, false)), &[], &[])
                .await
                .unwrap(),
            [0, low]
        );
        assert_eq!(
            checked(&topic, committed, &keys, &[0, 1]).await.unwrap(),
            [1, low]
        );
    }

    fn start_offsets(starts: &TopicStarts) -> Vec<i64> {
        starts.values().map(|start| start.offset).collect()
    }

    /// No consumer group: a consumer that a table holds at a marker doesn't
    /// poll, and a rebalance would wait for it. Each instance must get its
    /// partitions although no other one polls.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_instances_of_a_source_with_tables_share_the_partitions_without_a_group() {
        let topic = StartsFixture::new("shared-topic", 5).await;
        topic.save("source", 3, 7).await;
        let starts = topic.starts("source", None, None, &[]).await;
        let assign = |instance| {
            let consumer = topic.consumer();
            let (start, saved) =
                KafkaSourceExec::assign_share(&consumer, topic.topic, &starts, instance, 2)
                    .unwrap();
            assert_eq!(consumer.assignment().unwrap().count(), start.count());
            (offsets(&start), offsets(&saved))
        };
        let at = |offsets: &[(i32, i64)]| -> Vec<(i32, Offset)> {
            offsets
                .iter()
                .map(|(partition, offset)| (*partition, Offset::Offset(*offset)))
                .collect()
        };
        assert_eq!(assign(0), (at(&[(0, 0), (2, 0), (4, 0)]), at(&[])));
        assert_eq!(assign(1), (at(&[(1, 0), (3, 7)]), at(&[(3, 7)])));
    }

    /// Checkpoints go on while a topic is idle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn offsets_that_did_not_move_are_saved_once() {
        let topic = StartsFixture::new("idle-topic", 2).await;
        let consumer = topic.consumer();
        let mut position = KafkaTopicPartitionList::new();
        for partition in 0..2 {
            position
                .add_partition_offset(topic.topic, partition, Offset::Offset(1))
                .unwrap();
        }
        consumer.assign(&position).unwrap();
        let state = streamling_state::testing::FailableStateBackend::new(topic.state.clone());
        let state = Arc::new(state);
        let saved: Arc<dyn StateOperatorBackend<TopicPartitionOffset>> = state.clone();
        let positions = SourcePositions::default();
        let mut committed = None;
        for epoch in (1..4).map(CheckpointEpoch) {
            let marker = CheckpointMessage::Marker {
                epoch: epoch.clone(),
                created_at_ms: 0,
            };
            positions.record(&[marker], &position);
            let covered = KafkaSourceExec::commit_offsets_for_finalized_epoch(
                &consumer,
                &saved,
                "source",
                &positions,
                &mut committed,
                &epoch,
                Duration::from_secs(10),
            );
            assert!(covered.await.unwrap());
        }
        assert_eq!(state.puts(), 2, "one for each partition");
    }

    /// A restart before the first checkpoint reads the same rows again: what
    /// `latest` meant is saved before the first of them is read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn latest_means_the_same_offsets_until_the_first_checkpoint() {
        let topic = StartsFixture::new("latest-topic", 2).await;
        for _ in 0..2 {
            let starts = topic.starts("source", Some("latest"), None, &[]).await;
            assert_eq!(start_offsets(&starts), [1, 1]);
            assert!(starts.values().all(|start| !start.saved));
            topic.produce(0).await;
        }
    }

    /// `latest` is for a source's first run. The rows that a partition got
    /// before the source found it are rows the source has not read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_partition_added_to_a_known_topic_starts_at_its_first_row() {
        let topic = StartsFixture::new("grown-topic", 3).await;
        topic.save("source", 0, 1).await;
        topic.save("source", 1, 1).await;
        let starts = topic.starts("source", Some("latest"), None, &[]).await;
        assert_eq!(start_offsets(&starts), [1, 1, 0]);

        // A handoff of a hybrid source whose snapshot lacks partition 2.
        topic.save("hybrid", 0, 1).await;
        topic.save("hybrid", 1, 1).await;
        for restored in [None, Some(&HashSet::from(["phase".to_string()]))] {
            let starts = topic
                .starts("hybrid", Some("latest"), restored, &[0, 1])
                .await;
            assert_eq!(start_offsets(&starts), [1, 1, 0]);
        }
    }

    /// The state backend may hold an offset that the tables' commit doesn't.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_offset_missing_from_the_tables_is_not_read_from_the_state_backend() {
        let topic = StartsFixture::new("stale-topic", 2).await;
        let restored = HashSet::from([topic.save("source", 0, 1).await]);
        topic.save("source", 1, 1).await;
        let starts = topic.starts("source", None, Some(&restored), &[]).await;
        assert_eq!(start_offsets(&starts), [1, 0]);
    }

    /// A broker that restarts while the source starts must not fail the
    /// pipeline.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_start_offsets_are_asked_for_again_after_an_error() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let topic = StartsFixture::new("failing-topic", 1).await;
        let error = RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN;
        // More than librdkafka repeats the request for by itself.
        topic
            .cluster
            .request_errors(RDKafkaApiKey::ListOffsets, &[error; 4]);
        let starts = topic.starts("source", Some("latest"), None, &[]).await;
        assert_eq!(start_offsets(&starts), [1]);
    }

    #[test]
    fn startup_offsets_cover_every_assigned_partition() {
        let mut persisted = KafkaTopicPartitionList::new();
        persisted
            .add_partition_offset("t", 1, Offset::Offset(42))
            .unwrap();
        for (start_at, unseeded) in [
            (None, Offset::Beginning),
            (Some("earliest"), Offset::Beginning),
            (Some("latest"), Offset::End),
        ] {
            let list = startup_offsets(&assignment(&[0, 1, 2]), &persisted, start_at).unwrap();
            assert_eq!(
                offsets(&list),
                [(0, unseeded), (1, Offset::Offset(42)), (2, unseeded)],
                "start_at {start_at:?}"
            );
        }
    }

    #[test]
    fn startup_offsets_without_state_are_start_at() {
        let list = startup_offsets(
            &assignment(&[0, 1]),
            &KafkaTopicPartitionList::new(),
            Some("latest"),
        )
        .unwrap();
        assert_eq!(offsets(&list), [(0, Offset::End), (1, Offset::End)]);
    }

    #[test]
    fn avro_schemas_differ_sees_a_logical_type() {
        // `Schema::eq` is Parsing-Canonical-Form equality and ignores
        // logicalType, so it cannot tell the pre-migration `bytes` field
        // from the decimal it became.
        let plain = apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"r","fields":[{"name":"v","type":"bytes"}]}"#,
        )
        .unwrap();
        let decimal = apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"r","fields":[{"name":"v","type":{"type":"bytes","logicalType":"decimal","precision":78,"scale":0}}]}"#,
        )
        .unwrap();
        assert!(super::avro_schemas_differ(&plain, &decimal));
        assert!(!super::avro_schemas_differ(&decimal, &decimal.clone()));
        let reparsed = apache_avro::Schema::parse_str(&decimal.canonical_form()).unwrap();
        // Canonical form drops the logical type: the two really do differ
        // for the encoder, and the check says so.
        assert!(super::avro_schemas_differ(&decimal, &reparsed));
    }
    use super::*;

    /// A topology-level source `filter:` is defined against the source's full
    /// payload schema. When the engine pushes a scan projection that prunes a
    /// column the filter references, the filter must still plan against the
    /// full schema (and the projection applied afterwards) — otherwise a
    /// perfectly valid filter becomes a fatal "invalid filter for source"
    /// error at startup.
    #[tokio::test]
    async fn source_filter_survives_scan_projection_pushdown() {
        use datafusion::catalog::TableProvider;
        use streamling_core::dynamic_table::DynamicTableRegistry;
        use streamling_state::StateOperatorBackendFactory;
        use streamling_state::in_memory::InMemoryStateOperatorBackendFactory;

        let session_manager =
            SessionManager::new(8192, 10, DynamicTableRegistry::new(), 1).unwrap();
        let state_backend = InMemoryStateOperatorBackendFactory::new()
            .unwrap()
            .create::<TopicPartitionOffset>("test-kafka-filter");

        let mut json_schema = BTreeMap::new();
        json_schema.insert("a".to_string(), "string".to_string());
        json_schema.insert("b".to_string(), "int64".to_string());
        json_schema.insert("c".to_string(), "string".to_string());

        let provider = KafkaSourceTableProvider::new(
            "src".to_string(),
            "src-metrics".to_string(),
            test_kafka_config(),
            "test-topic".to_string(),
            None,
            Some("c = 'x'".to_string()),
            1000,
            10,
            10,
            false,
            state_backend,
            session_manager.clone(),
            false,
            vec![],
            true,
            vec![],
            KafkaFormat::Json,
            Some(json_schema),
            1,
        )
        .unwrap();

        // The engine pushes a projection that keeps only column `a` (index 0)
        // — pruning `c`, which the source filter references.
        let state = session_manager.session_state();
        let plan = provider
            .scan(&state, Some(&vec![0]), &[], None)
            .await
            .expect(
                "source filter must plan against the full payload schema, \
                 not the projected scan schema",
            );

        // The scan contract still holds: output schema is the projected one.
        let schema = plan.schema();
        let fields: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(fields, vec!["a"], "scan must project to the pushed columns");
    }

    /// Unknown JSON schema types must stay user-facing after the same wrapping
    /// `streamling` applies when creating a Kafka source. The source returns a
    /// `DataFusionError::External` around a user-facing `StreamlingError`;
    /// wrapping via `streamling_with_context` would default to `internal=true`
    /// and make `--validate` report `success: false`. Recover with
    /// `StreamlingError::from` instead (same pattern as script-transform).
    #[test]
    fn unknown_json_schema_type_stays_user_facing_after_source_context() {
        use streamling_core::dynamic_table::DynamicTableRegistry;
        use streamling_state::StateOperatorBackendFactory;
        use streamling_state::in_memory::InMemoryStateOperatorBackendFactory;

        let session_manager =
            SessionManager::new(8192, 10, DynamicTableRegistry::new(), 1).unwrap();
        let state_backend = InMemoryStateOperatorBackendFactory::new()
            .unwrap()
            .create::<TopicPartitionOffset>("test-kafka-bad-schema");

        let mut json_schema = BTreeMap::new();
        json_schema.insert("id".to_string(), "uint64".to_string());
        json_schema.insert("blob".to_string(), "not_a_type".to_string());

        let df_err = KafkaSourceTableProvider::new(
            "s".to_string(),
            "s-metrics".to_string(),
            test_kafka_config(),
            "qa-validate-unused".to_string(),
            Some("earliest".to_string()),
            None,
            1000,
            10,
            10,
            false,
            state_backend,
            session_manager,
            false,
            vec![],
            false,
            vec![],
            KafkaFormat::Json,
            Some(json_schema),
            1,
        )
        .expect_err("unknown schema type must fail source creation");

        // Mirror the fixed call site in `streamling::lib`: recover via
        // `StreamlingError::from` so the user-facing flag survives the External wrap.
        let wrapped = StreamlingError::from(df_err)
            .context("kafka source 's': failed to create Kafka source");

        assert!(
            !wrapped.is_internal(),
            "unsupported JSON schema type must stay user-facing after Kafka source context, got: {wrapped}"
        );
        assert!(
            wrapped.to_string().contains("not_a_type"),
            "error should mention the bad type, got: {wrapped}"
        );
        assert!(
            wrapped
                .to_string()
                .contains("failed to create Kafka source"),
            "error should keep the Kafka source context, got: {wrapped}"
        );
    }

    #[test]
    fn json_payload_to_string_rejects_empty_payload() {
        let err = json_payload_to_string(b"", "orders", 3, 42).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("empty payload"), "{msg}");
        assert!(msg.contains("orders"), "should carry the topic: {msg}");
        assert!(msg.contains("42"), "should carry the offset: {msg}");
    }

    #[test]
    fn json_payload_to_string_rejects_invalid_utf8() {
        let err = json_payload_to_string(&[0xff, 0xfe], "orders", 0, 0).unwrap_err();
        assert!(err.to_string().contains("not valid UTF-8"));
    }

    #[test]
    fn json_payload_to_string_passes_valid_payload() {
        let json = json_payload_to_string(br#"{"id":1}"#, "orders", 0, 0).unwrap();
        assert_eq!(json, r#"{"id":1}"#);
    }

    fn test_kafka_config() -> KafkaConfig {
        KafkaConfig {
            brokers: "localhost:9092".to_string(),
            security_protocol: "plaintext".to_string(),
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            schema_registry_url: None,
            schema_registry_username: None,
            schema_registry_password: None,
            consumer_group_id: None,
            client_id: None,
            lag_report_interval_ms: None,
        }
    }

    #[test]
    fn build_producer_config_sets_requested_compression() {
        for compression in [
            KafkaCompression::None,
            KafkaCompression::Gzip,
            KafkaCompression::Lz4,
        ] {
            let cfg = KafkaSink::build_producer_config(
                &test_kafka_config(),
                None,
                None,
                None,
                compression,
            );
            assert_eq!(
                cfg.get("compression.type"),
                Some(compression.as_str()),
                "compression {compression:?} should reach the producer config"
            );
        }
    }

    #[test]
    fn build_producer_config_compression_overrides_optimizer_default() {
        // The optimizer seeds compression.type=lz4; an explicit gzip is applied
        // afterwards and must win.
        let cfg = KafkaSink::build_producer_config(
            &test_kafka_config(),
            None,
            None,
            None,
            KafkaCompression::Gzip,
        );
        assert_eq!(cfg.get("compression.type"), Some("gzip"));
    }

    #[test]
    fn build_producer_config_threads_optional_tunables() {
        let cfg = KafkaSink::build_producer_config(
            &test_kafka_config(),
            Some(5000),
            Some(250),
            Some(20_000_000),
            KafkaCompression::Lz4,
        );
        assert_eq!(cfg.get("batch.num.messages"), Some("5000"));
        assert_eq!(cfg.get("linger.ms"), Some("250"));
        assert_eq!(cfg.get("message.max.bytes"), Some("20000000"));
        // Invariants that must always hold for the sink producer.
        assert_eq!(cfg.get("acks"), Some("all"));
        assert_eq!(cfg.get("message.timeout.ms"), Some("600000"));
    }

    fn test_delivery() -> Arc<BatchDelivery> {
        let batch = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
        BatchDelivery::new(&batch, get_metrics_recorder().clone(), "test")
    }

    fn unreachable_broker_producer(extra_config: &[(&str, &str)]) -> KafkaThreadedProducer {
        // Port 1 never hosts a broker; producer creation is offline so this
        // still succeeds and everything sent just sits in the local queue.
        producer_for("127.0.0.1:1", extra_config)
    }

    fn producer_for(brokers: &str, extra_config: &[(&str, &str)]) -> KafkaThreadedProducer {
        let mut config = test_kafka_config();
        config.brokers = brokers.to_string();
        let mut builder =
            KafkaSink::build_producer_config(&config, None, None, None, KafkaCompression::None);
        for (key, value) in extra_config {
            builder.set(*key, *value);
        }
        builder
            .create_with_context(KafkaProducerContext::new())
            .expect("producer creation does not contact the broker")
    }

    fn send_with_delivery(
        producer: &KafkaThreadedProducer,
        topic: &str,
        delivery: &Arc<BatchDelivery>,
    ) {
        producer
            .send(BaseRecord::<str, str, _>::with_opaque_to(topic, delivery.clone()).payload("p"))
            .map_err(|(e, _)| e)
            .expect("send only queues locally");
    }

    /// The broker's acks, not the sends, drive the billed count, and every
    /// callback releases its message's share so the batch's Drop records.
    #[test]
    fn delivery_callback_counts_acked_messages_and_releases_batch() {
        let cluster = rdkafka::mocking::MockCluster::new(1).expect("mock cluster");
        cluster.create_topic("ack-topic", 1, 1).expect("mock topic");
        let producer = producer_for(&cluster.bootstrap_servers(), &[]);
        let delivery = test_delivery();
        send_with_delivery(&producer, "ack-topic", &delivery);
        send_with_delivery(&producer, "ack-topic", &delivery);

        producer
            .flush(Duration::from_secs(10))
            .expect("mock broker acks");

        assert_eq!(delivery.delivered.load(Ordering::Relaxed), 2);
        assert_eq!(
            Arc::strong_count(&delivery),
            1,
            "every callback released its clone"
        );
        assert!(producer.context().check_error().is_ok());
    }

    #[test]
    fn failed_delivery_is_not_counted() {
        let producer =
            unreachable_broker_producer(&[("linger.ms", "0"), ("message.timeout.ms", "1")]);
        let delivery = test_delivery();
        send_with_delivery(&producer, "fail-topic", &delivery);

        let deadline = StdInstant::now() + StdDuration::from_secs(10);
        while Arc::strong_count(&delivery) > 1 {
            assert!(StdInstant::now() < deadline, "delivery callback never ran");
            std::thread::sleep(StdDuration::from_millis(10));
        }

        assert_eq!(delivery.delivered.load(Ordering::Relaxed), 0);
        assert!(producer.context().check_error().is_err());
    }

    /// Counts the startup wait's fetch-timeout retry events.
    struct FetchRetryEvents(Arc<AtomicU64>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for FetchRetryEvents {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            struct IsRetry(bool);
            impl tracing::field::Visit for IsRetry {
                fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn Debug) {
                    if field.name() == "message" {
                        self.0 |= format!("{value:?}").contains("no partitions assigned after");
                    }
                }
            }
            let mut is_retry = IsRetry(false);
            event.record(&mut is_retry);
            if is_retry.0 {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Regression: the pre-consume startup
    /// wait looped forever with no shutdown observation — a SIGTERM during a
    /// broker outage or stuck rebalance at startup had no effect because the
    /// consume loop's shutdown handling hadn't been reached yet. Shutdown is
    /// sent only after two fetch timeouts, proving they retry rather than fail
    /// startup.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_wait_retries_fetch_timeouts_until_shutdown() {
        use tracing_subscriber::layer::SubscriberExt;
        let retries = Arc::new(AtomicU64::new(0));
        // The wait runs on this thread, so a thread-local subscriber sees its events.
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(FetchRetryEvents(retries.clone())),
        );

        // A black-hole "broker": accepts TCP connections and never answers.
        // (A refused port would surface a BrokerTransportFailure on the
        // stream and error out; the hang mode is a broker that just never
        // responds, so the fetch times out and the loop retries forever.)
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind black-hole broker");
        let broker_addr = listener.local_addr().expect("local addr").to_string();
        std::thread::spawn(move || {
            let mut held_sockets = Vec::new();
            while let Ok((socket, _)) = listener.accept() {
                held_sockets.push(socket);
            }
        });

        let mut config = test_kafka_config();
        config.brokers = broker_addr;
        let consumer: StreamConsumer<_> = KafkaCommon::build_client(&config)
            .set("group.id", "startup-cancel-test")
            .create_with_context(tracking("startup-cancel-topic"))
            .expect("consumer creation does not contact the broker");

        let (tx, rx) = tokio::sync::watch::channel(false);
        // Test-only helper task; the disallowed-methods lint targets production code.
        #[allow(clippy::disallowed_methods)]
        tokio::spawn({
            let retries = retries.clone();
            async move {
                while retries.load(Ordering::Relaxed) < 2 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                let _ = tx.send(true);
            }
        });

        let result = tokio::time::timeout(
            Duration::from_secs(10),
            KafkaSourceExec::wait_for_first_partitions_cancellable(
                &consumer,
                "startup-cancel-topic",
                Duration::from_millis(100),
                rx,
            ),
        )
        .await
        .expect("two fetch timeouts must retry, then shutdown must cancel the wait");
        let err = result.expect_err("cancelled startup must error");
        assert!(err.to_string().contains("cancelled by shutdown"), "{err}");
        assert!(retries.load(Ordering::Relaxed) >= 2);
    }

    /// Regression: on an idle topic the startup wait checked the assignment
    /// only before each fetch, so a group join that finished mid-fetch went
    /// unseen until the full fetch timeout elapsed. The maximal fetch timeout
    /// also proves the configured value cannot overflow the timer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_wait_returns_on_assignment_without_message() {
        let cluster = rdkafka::mocking::MockCluster::new(1).expect("mock cluster");
        cluster
            .create_topic("idle-topic", 1, 1)
            .expect("mock topic");
        let mut config = test_kafka_config();
        config.brokers = cluster.bootstrap_servers();
        let consumer: StreamConsumer<_> = KafkaCommon::build_client(&config)
            .set("group.id", "startup-assignment-test")
            .create_with_context(tracking("idle-topic"))
            .expect("consumer");
        consumer.subscribe(&["idle-topic"]).expect("subscribe");

        let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let assigned = tokio::time::timeout(
            Duration::from_secs(20),
            KafkaSourceExec::wait_for_first_partitions_cancellable(
                &consumer,
                "idle-topic",
                Duration::from_secs(u64::MAX),
                shutdown_rx,
            ),
        )
        .await
        .expect("the wait must return once partitions are assigned, not after the fetch timeout")
        .expect("an idle topic must not fail startup");
        assert_eq!(list_partitions(&assigned), [0].into());
        assert!(AssignmentTrackingContext::generation(&consumer) > 0);
    }

    fn tracking(topic: &str) -> AssignmentTrackingContext {
        AssignmentTrackingContext::new(
            0,
            topic.to_string(),
            PartitionAssignments::default(),
            Arc::default(),
            Handover::new(1).instance(0),
        )
    }

    /// Starts one of two instances of a source, and adds the partition and
    /// offset of each row that it reads to `rows`.
    async fn read_in_group(
        topic: &StartsFixture,
        handover: &Handover,
        assignments: &PartitionAssignments,
        instance: usize,
        rows: &Mutex<Vec<(i32, i64)>>,
    ) {
        let first_assigned_at = Arc::<OnceLock<StdInstant>>::default();
        let consumer: StreamConsumer<_> = KafkaCommon::build_client(&topic.config)
            .set("group.id", topic.topic)
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            // The mock waits 1 s less to rebalance, and 3 s for the first member.
            .set("session.timeout.ms", "4000")
            .set("heartbeat.interval.ms", "100")
            .create_with_context(AssignmentTrackingContext::new(
                instance,
                topic.topic.to_string(),
                assignments.clone(),
                first_assigned_at.clone(),
                handover.instance(instance),
            ))
            .expect("consumer");
        consumer.subscribe(&[topic.topic]).expect("subscribe");
        let (_shutdown, stopping) = tokio::sync::watch::channel(false);
        let startup = Startup {
            consumer: &consumer,
            state_backend: &topic.state,
            reference_name: "source",
            topic: topic.topic,
            start_at: None,
            metric_metadata_id: "source",
            subscribed_at: StdInstant::now(),
            shutdown_rx: stopping,
            task_wait: &TaskWaitMeter::claim(&TaskContext::default()),
        };
        startup.in_group(&first_assigned_at).await.expect("startup");
        loop {
            startup.after_rebalance().await.expect("rebalance");
            tokio::select! {
                row = consumer.recv() => {
                    let row = row.expect("row");
                    let mut rows = rows.lock().unwrap();
                    rows.push((row.partition(), row.offset()));
                }
                () = consumer.context().assigned.notified() => {}
            }
        }
    }

    /// The second instance joins after the first one read rows that no
    /// checkpoint covers yet: librdkafka alone starts every partition again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_instance_that_joins_later_repeats_and_skips_no_row() {
        let mut topic = StartsFixture::new("rebalance-topic", 4).await;
        let state = RemoteState::new(&mut topic, StdDuration::ZERO);
        let handover = Handover::new(2);
        let assignments = PartitionAssignments::default();
        let rows = Mutex::default();
        let read = |instance| read_in_group(&topic, &handover, &assignments, instance, &rows);
        let until = async |condition: &dyn Fn() -> bool| {
            while !condition() {
                sleep(Duration::from_millis(20)).await;
            }
        };
        let joins_later = async {
            until(&|| rows.lock().unwrap().len() == 4).await;
            read(1).await
        };
        let produce = async {
            until(&|| assignments.lock().get(&1).is_some_and(|own| own.len() == 2)).await;
            for _ in 0..4 {
                for partition in 0..4 {
                    topic.produce(partition).await;
                }
            }
            // A row that is read again comes before the new ones.
            let last_rows = || (0..4).all(|p| rows.lock().unwrap().contains(&(p, 4)));
            until(&last_rows).await;
        };
        let done = async {
            tokio::select! {
                () = read(0) => {}
                () = joins_later => {}
                () = produce => {}
            }
        };
        tokio::time::timeout(Duration::from_secs(60), done)
            .await
            .expect("both instances read");

        let mut rows = rows.into_inner().unwrap();
        rows.sort_unstable();
        let each_once: Vec<(i32, i64)> = (0..4)
            .flat_map(|partition| (0..5).map(move |offset| (partition, offset)))
            .collect();
        assert_eq!(rows, each_once);
        // The first partitions of each. Nothing else had to be looked up.
        assert_eq!(state.reads.load(Ordering::SeqCst), 4 + 2);
    }

    type StateResult<T> = std::result::Result<T, streamling_state::StateBackendError>;

    /// A state backend that takes a while to read an offset, or is gone for some
    /// reads.
    #[derive(Debug)]
    struct RemoteState {
        inner: Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
        delay: StdDuration,
        reads: AtomicU64,
        failures: AtomicU64,
    }

    impl RemoteState {
        fn new(topic: &mut StartsFixture, delay: StdDuration) -> Arc<Self> {
            let state = Arc::new(Self {
                inner: topic.state.clone(),
                delay,
                reads: AtomicU64::new(0),
                failures: AtomicU64::new(0),
            });
            topic.state = state.clone();
            state
        }
    }

    #[async_trait]
    impl StateOperatorBackend<TopicPartitionOffset> for RemoteState {
        async fn get(&self, key: StateKey) -> StateResult<Option<TopicPartitionOffset>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            sleep(self.delay).await;
            let next = |left: u64| left.checked_sub(1);
            let fails = self
                .failures
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, next);
            if fails.is_ok() {
                return Err(StateBackendError::new(
                    StateBackendErrorKind::Connection,
                    "gone",
                ));
            }
            self.inner.get(key).await
        }
        async fn put(&self, key: StateKey, value: TopicPartitionOffset) -> StateResult<()> {
            self.inner.put(key, value).await
        }
        async fn remove(&self, key: StateKey) -> StateResult<()> {
            self.inner.remove(key).await
        }
        async fn clear(&self) -> StateResult<()> {
            self.inner.clear().await
        }
    }

    /// The group has committed no offset, so librdkafka looks up where the
    /// partition starts, from 600 to 1,100 ms after the assignment. A seek in
    /// that time is undone once the answer comes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_offset_lookup_does_not_replace_the_saved_offset() {
        let mut topic = StartsFixture::new("lookup-topic", 1).await;
        for _ in 0..4 {
            topic.produce(0).await;
        }
        topic.save("source", 0, 3).await;
        RemoteState::new(&mut topic, StdDuration::from_millis(700));
        topic
            .cluster
            .broker_round_trip_time(1, StdDuration::from_millis(500))
            .expect("broker delay");
        let handover = Handover::new(1);
        let assignments = PartitionAssignments::default();
        let rows = Mutex::default();
        let done = async {
            tokio::select! {
                () = read_in_group(&topic, &handover, &assignments, 0, &rows) => {}
                () = async {
                    while !rows.lock().unwrap().contains(&(0, 4)) {
                        sleep(Duration::from_millis(20)).await;
                    }
                    // Long enough for one more lookup, and the rows from there.
                    sleep(Duration::from_secs(4)).await;
                } => {}
            }
        };
        tokio::time::timeout(Duration::from_secs(60), done)
            .await
            .expect("the source reads");
        assert_eq!(rows.into_inner().unwrap(), [(0, 3), (0, 4)]);
    }

    /// Another process of the group had the partition and stopped before it saved
    /// or committed anything. The state backend is gone for a while at that time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_partition_of_another_process_starts_at_its_saved_offset() {
        let mut topic = StartsFixture::new("two-processes-topic", 2).await;
        for partition in 0..2 {
            for _ in 0..4 {
                topic.produce(partition).await;
            }
            topic.save("source", partition, 3).await;
        }
        let state = RemoteState::new(&mut topic, StdDuration::ZERO);
        let handovers = [Handover::new(1), Handover::new(1)];
        let assignments: [PartitionAssignments; 2] = Default::default();
        let rows: [Mutex<Vec<(i32, i64)>>; 2] = Default::default();
        let read = |process: usize| {
            read_in_group(
                &topic,
                &handovers[process],
                &assignments[process],
                0,
                &rows[process],
            )
        };
        let owns = async |partitions: [usize; 2]| {
            while [0, 1].map(|process| assignments[process].owned().len()) != partitions {
                sleep(Duration::from_millis(20)).await;
            }
        };
        let done = async {
            let other = async {
                owns([2, 0]).await;
                tokio::select! {
                    () = read(1) => {}
                    () = owns([1, 1]) => {}
                }
                assignments[1].set(0, BTreeSet::new());
                state.failures.store(2, Ordering::SeqCst);
                owns([2, 0]).await;
                for partition in 0..2 {
                    topic.produce(partition).await;
                    while !rows[0].lock().unwrap().contains(&(partition, 5)) {
                        sleep(Duration::from_millis(20)).await;
                    }
                }
            };
            tokio::select! {
                () = read(0) => {}
                () = other => {}
            }
        };
        tokio::time::timeout(Duration::from_secs(60), done)
            .await
            .expect("the first process reads both partitions");
        assert_eq!(state.failures.load(Ordering::SeqCst), 0);
        let rows = rows[0].lock().unwrap();
        assert!(rows.iter().all(|(_, offset)| *offset >= 3), "{rows:?}");
    }

    /// The group asks the source to give its partition back, and then removes it
    /// because it doesn't: a blocked sink keeps the source from polling. librdkafka
    /// does not report the partition as lost in that order.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_member_that_the_group_removed_leaves_no_position() {
        let topic = StartsFixture::new("removed-topic", 1).await;
        let member = |context: AssignmentTrackingContext| -> StreamConsumer<_> {
            let consumer: StreamConsumer<_> = KafkaCommon::build_client(&topic.config)
                .set("group.id", topic.topic)
                .set("enable.auto.commit", "false")
                .set("session.timeout.ms", "4000")
                .set("heartbeat.interval.ms", "100")
                .create_with_context(context)
                .expect("consumer");
            consumer.subscribe(&[topic.topic]).expect("subscribe");
            consumer
        };
        let own = assignment(&[0]);
        let first = member(tracking(topic.topic));
        let joined = async {
            while first.context().take_assigned().is_none() {
                let _ = tokio::time::timeout(Duration::from_millis(20), first.recv()).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), joined)
            .await
            .expect("the group assigns the partition");
        let mut start = own.clone();
        start.set_all_offsets(Offset::Offset(0)).unwrap();
        first.context().assign(&first, &start).unwrap();
        assert_eq!(first.context().reads.not_released(&own).count(), 1);

        let second = member(tracking(topic.topic));
        let removed = async {
            while second.context().take_assigned().is_none() {
                let _ = tokio::time::timeout(Duration::from_millis(20), second.recv()).await;
            }
            // The first member's next heartbeat tells it.
            sleep(Duration::from_secs(1)).await;
        };
        tokio::time::timeout(Duration::from_secs(30), removed)
            .await
            .expect("the second member gets the partition");
        assert!(!first.assignment_lost(), "what librdkafka says");
        while !first.context().assignments.owned().is_empty() {
            let _ = tokio::time::timeout(Duration::from_millis(20), first.recv()).await;
        }
        assert_eq!(first.context().reads.not_released(&own).count(), 1);
    }

    /// A partition without rows since the start has an offset to save, so that a
    /// restart reads those that come in between. So does the source itself if the
    /// group removes it before a checkpoint saved that offset.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_latest_start_is_an_offset_to_save() {
        let topic = StartsFixture::new("latest-topic", 1).await;
        let consumer: StreamConsumer<_> = KafkaCommon::build_client(&topic.config)
            .set("group.id", topic.topic)
            .create_with_context(tracking(topic.topic))
            .expect("consumer");
        consumer.subscribe(&[topic.topic]).expect("subscribe");
        let (_shutdown, stopping) = tokio::sync::watch::channel(false);
        let startup = Startup {
            consumer: &consumer,
            state_backend: &topic.state,
            reference_name: "source",
            topic: topic.topic,
            start_at: Some("latest"),
            metric_metadata_id: "source",
            subscribed_at: StdInstant::now(),
            shutdown_rx: stopping,
            task_wait: &TaskWaitMeter::claim(&TaskContext::default()),
        };
        let first_assigned_at = OnceLock::new();
        let started = startup.in_group(&first_assigned_at);
        tokio::time::timeout(Duration::from_secs(20), started)
            .await
            .expect("the group assigns the partition")
            .expect("startup");
        let context = consumer.context();
        let to_save = || {
            let position = assignment(&[0]);
            context.reads.to_save(&position).unwrap();
            position.elements()[0].offset()
        };
        assert_eq!(to_save(), Offset::Offset(1));

        topic.produce(0).await;
        context.reads.release(&assignment(&[0]), None, 1);
        context.on_assigned(&assignment(&[0]), 3);
        startup.after_rebalance().await.expect("rebalance");
        assert_eq!(to_save(), Offset::Offset(1));
    }

    /// The registry holds a schema of an earlier version of this sink, and
    /// refuses the one that the sink has for the same columns now.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_schema_names_the_likely_cause() {
        let topic = StartsFixture::new("refused-topic", 1).await;
        let structs = |name: &str| {
            let item = DataType::Struct(vec![Field::new("k", DataType::Utf8, false)].into());
            Field::new_list(name, Field::new("item", item, false), false)
        };
        let schema = Arc::new(Schema::new(vec![structs("a"), structs("b")]));

        for (names, cause) in [
            (["same", "same"], "two structs the same name"),
            (["one", "other"], "add new ones after them"),
        ] {
            let fields = ["a", "b"].iter().zip(names).map(|(column, name)| {
                let record = serde_json::json!({"type": "record", "name": name, "fields": []});
                serde_json::json!({"name": column, "type": {"type": "array", "items": record}})
            });
            let fields: Vec<_> = fields.collect();
            let registered = serde_json::json!({"type": "record", "name": "r", "fields": fields});
            let latest = serde_json::json!({
                "subject": "refused-topic-value", "id": 7, "version": 1,
                "schema": registered.to_string(),
            });
            let mut registry = mockito::Server::new_async().await;
            let versions = "/subjects/refused-topic-value/versions";
            registry
                .mock("GET", format!("{versions}/latest").as_str())
                .with_body(latest.to_string())
                .create_async()
                .await;
            let refusal = registry
                .mock("POST", versions)
                .with_status(409)
                .with_body(r#"{"error_code": 409, "message": "incompatible"}"#)
                .create_async()
                .await;
            let mut config = topic.config.clone();
            config.schema_registry_url = Some(registry.url());
            let sink = KafkaSink::new(
                "sink".to_string(),
                Arc::clone(&schema),
                config,
                topic.topic.to_string(),
                None,
                KafkaFormat::Avro,
                None,
                None,
                None,
                None,
                None,
                KafkaCompression::None,
                false,
            );

            let error = sink.ensure_topic_and_schema_exist().await.unwrap_err();
            refusal.assert_async().await;
            assert!(error.to_string().contains(cause), "{error}");
        }
    }

    /// Regression: `flush_producer` used to
    /// retry its 10s blocking flush forever — with producers built with
    /// `message.timeout.ms=600000`, a broker outage at shutdown pinned the
    /// drain until the watchdog killed the process.
    #[test]
    fn flush_gives_up_between_attempts_once_shutdown_requested() {
        let producer = unreachable_broker_producer(&[]);
        producer
            .send(
                BaseRecord::<str, str, _>::with_opaque_to("flush-topic", test_delivery())
                    .payload("payload"),
            )
            .map_err(|(e, _)| e)
            .expect("send only queues locally");

        let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(true);
        let result = KafkaSink::flush_producer_bounded(
            &producer,
            "flush-topic",
            &shutdown_rx,
            StdDuration::from_millis(200),
        );

        let err = result.expect_err("a dead broker with shutdown requested must abandon the flush");
        assert!(err.to_string().contains("abandoned by shutdown"), "{err}");
        // The queued message can never be delivered; skip rd_kafka_destroy's
        // teardown wait the same way SafeKafkaConsumer::forget does.
        std::mem::forget(producer);
    }

    /// Regression: the `QueueFull` send loop
    /// had no shutdown check — against a wedged broker it polled and retried
    /// forever, so the drain never completed.
    #[test]
    fn queue_full_retry_gives_up_after_shutdown_window() {
        let producer = unreachable_broker_producer(&[("queue.buffering.max.messages", "1")]);
        producer
            .send(
                BaseRecord::<str, str, _>::with_opaque_to("qf-topic", test_delivery())
                    .payload("fills-the-queue"),
            )
            .map_err(|(e, _)| e)
            .expect("first send fits the single-slot queue");

        let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(true);
        let start = StdInstant::now();
        let result = KafkaSink::send_record_absorbing_queue_full(
            &producer,
            BaseRecord::<str, str, _>::with_opaque_to("qf-topic", test_delivery())
                .payload("overflows"),
            "qf-topic",
            &shutdown_rx,
            StdDuration::from_millis(300),
        );

        let err = result
            .expect_err("a queue pinned by a dead broker must not retry past the shutdown window");
        assert!(err.to_string().contains("abandoned by shutdown"), "{err}");
        assert!(
            start.elapsed() < StdDuration::from_secs(10),
            "the shutdown retry window must be honored, took {:?}",
            start.elapsed()
        );
        std::mem::forget(producer);
    }

    /// Without shutdown, `QueueFull` handling still retries (and succeeds once
    /// the queue frees up) — the bounded window only applies to the drain.
    #[test]
    fn queue_full_retry_keeps_retrying_without_shutdown() {
        let producer = unreachable_broker_producer(&[("queue.buffering.max.messages", "1")]);
        producer
            .send(
                BaseRecord::<str, str, _>::with_opaque_to("qf-topic", test_delivery())
                    .payload("fills-the-queue"),
            )
            .map_err(|(e, _)| e)
            .expect("first send fits the single-slot queue");

        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        // Flip the watch only after the loop has been retrying for a while,
        // proving the un-flipped watch alone never stops it.
        let flip = std::thread::spawn(move || {
            std::thread::sleep(StdDuration::from_millis(600));
            let _ = shutdown_tx.send(true);
        });
        let start = StdInstant::now();
        let result = KafkaSink::send_record_absorbing_queue_full(
            &producer,
            BaseRecord::<str, str, _>::with_opaque_to("qf-topic", test_delivery())
                .payload("overflows"),
            "qf-topic",
            &shutdown_rx,
            StdDuration::from_millis(0),
        );
        flip.join().expect("flip thread");

        result.expect_err("still wedged once shutdown finally arrives");
        assert!(
            start.elapsed() >= StdDuration::from_millis(600),
            "the loop must keep retrying until shutdown is requested, gave up after {:?}",
            start.elapsed()
        );
        std::mem::forget(producer);
    }

    #[test]
    fn build_schema_id_overrides_map_empty_returns_empty_map() {
        let map = build_schema_id_overrides_map("topic", vec![]).unwrap();
        assert!(map.is_empty());
    }

    #[test]
    fn build_schema_id_overrides_map_collects_unique_entries() {
        let map = build_schema_id_overrides_map(
            "topic",
            vec![
                SchemaIdOverride { from: 1, to: 10 },
                SchemaIdOverride { from: 2, to: 20 },
            ],
        )
        .unwrap();
        assert_eq!(map.get(&1), Some(&10));
        assert_eq!(map.get(&2), Some(&20));
    }

    #[test]
    fn build_schema_id_overrides_map_rejects_duplicate_from() {
        let err = build_schema_id_overrides_map(
            "my_topic",
            vec![
                SchemaIdOverride { from: 1, to: 10 },
                SchemaIdOverride { from: 1, to: 20 },
            ],
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("duplicate"),
            "error should mention duplicate: {msg}"
        );
        assert!(
            msg.contains("my_topic"),
            "error should mention topic: {msg}"
        );
        assert!(
            msg.contains('1'),
            "error should mention the duplicate id: {msg}"
        );
    }

    #[test]
    fn test_stall_watchdog_requires_previous_data() {
        assert!(!is_stalled_with_lag(
            false,
            Duration::from_secs(600),
            Duration::from_secs(60),
            Some(100)
        ));
    }

    #[test]
    fn test_stall_watchdog_ignores_non_positive_lag() {
        assert!(!is_stalled_with_lag(
            true,
            Duration::from_secs(600),
            Duration::from_secs(60),
            Some(0)
        ));
        assert!(!is_stalled_with_lag(
            true,
            Duration::from_secs(600),
            Duration::from_secs(60),
            None
        ));
    }

    #[test]
    fn test_stall_watchdog_fires_after_timeout_with_positive_lag() {
        assert!(is_stalled_with_lag(
            true,
            Duration::from_secs(301),
            Duration::from_secs(300),
            Some(42)
        ));
    }

    #[test]
    fn test_unavailable_lag_watchdog_only_fires_after_timeout() {
        assert!(!is_stalled_lag_unavailable(
            true,
            Duration::from_secs(301),
            Some(Duration::from_secs(300)),
            Duration::from_secs(300)
        ));
        assert!(is_stalled_lag_unavailable(
            true,
            Duration::from_secs(301),
            Some(Duration::from_secs(301)),
            Duration::from_secs(300)
        ));
        assert!(!is_stalled_lag_unavailable(
            true,
            Duration::from_secs(301),
            None,
            Duration::from_secs(300)
        ));
    }

    fn lags(points: &[(i32, i64)]) -> PartitionLags {
        Some(Arc::new(points.iter().copied().collect()))
    }

    fn assigned(instance: usize, partitions: &[i32]) -> PartitionAssignments {
        let assignments = PartitionAssignments::default();
        assignments.set(instance, partitions.iter().copied().collect());
        assignments
    }

    #[test]
    fn test_watchdog_reads_lag_from_channel() {
        let (tx, rx) = watch::channel(None);
        let mut watchdog =
            KafkaSourceWatchdogState::new(Duration::from_secs(60), rx, assigned(0, &[0, 1]), 0);

        watchdog.on_record();

        // Before any lag is published, watchdog sees None
        watchdog.refresh_lag();
        assert_eq!(watchdog.max_observed_lag, None);
        assert!(watchdog.lag_unavailable_since.is_some());

        // Lag task publishes positive lag
        tx.send(lags(&[(0, 500), (1, 20)])).unwrap();
        watchdog.refresh_lag();
        assert_eq!(watchdog.max_observed_lag, Some(500));
        assert!(watchdog.lag_unavailable_since.is_none());

        // Lag task publishes caught-up
        tx.send(lags(&[(0, 0), (1, 0)])).unwrap();
        watchdog.refresh_lag();
        assert_eq!(watchdog.max_observed_lag, Some(0));
        assert!(watchdog.lag_unavailable_since.is_none());

        // Lag task stopped
        tx.send(None).unwrap();
        watchdog.refresh_lag();
        assert_eq!(watchdog.max_observed_lag, None);
        assert!(watchdog.lag_unavailable_since.is_some());
    }

    #[test]
    fn test_watchdog_skips_refresh_before_data() {
        let (tx, rx) = watch::channel(None);
        let mut watchdog =
            KafkaSourceWatchdogState::new(Duration::from_secs(60), rx, assigned(0, &[0]), 0);

        tx.send(lags(&[(0, 100)])).unwrap();
        watchdog.refresh_lag();

        // Should not read from channel before first record
        assert_eq!(watchdog.max_observed_lag, None);
    }

    /// Every local instance's watchdog sees the lag of its own partitions,
    /// not of partitions another instance (or pod) consumes.
    #[test]
    fn test_watchdog_uses_only_own_partitions() {
        let assignments = assigned(0, &[0]);
        assignments.set(1, [1].into());
        let (tx, rx) = watch::channel(lags(&[(0, 900), (1, 7)]));
        let mut watchdog =
            KafkaSourceWatchdogState::new(Duration::from_secs(60), rx, assignments.clone(), 1);
        watchdog.on_record();

        watchdog.refresh_lag();
        assert_eq!(watchdog.max_observed_lag, Some(7));

        // A rebalance moves partition 0 to instance 1.
        assignments.set(0, BTreeSet::new());
        assignments.set(1, [0, 1].into());
        tx.send(lags(&[(0, 900), (1, 7)])).unwrap();
        watchdog.refresh_lag();
        assert_eq!(watchdog.max_observed_lag, Some(900));
    }

    #[test]
    fn test_own_max_lag() {
        let lags: BTreeMap<i32, i64> = [(0, 5), (1, 9)].into();
        assert_eq!(own_max_lag(&lags, &[0, 1].into()), Some(9));
        assert_eq!(own_max_lag(&lags, &[0].into()), Some(5));
        // Owning nothing means nothing to consume, not unknown lag.
        assert_eq!(own_max_lag(&lags, &BTreeSet::new()), Some(0));
        // Partitions without a known lag are skipped; none known is unknown.
        assert_eq!(own_max_lag(&lags, &[0, 2].into()), Some(5));
        assert_eq!(own_max_lag(&lags, &[2].into()), None);
    }

    #[test]
    fn test_partition_assignments_track_each_instance() {
        let assignments = PartitionAssignments::default();
        assignments.set(0, [0, 1].into());
        assignments.set(1, [2].into());
        assert_eq!(assignments.owned(), [0, 1, 2].into());
        let lags = [(0, 5), (1, 9), (2, 3)].into();
        assert_eq!(assignments.own_max_lag(1, &lags), Some(3));
        // An instance with no recorded assignment owns nothing.
        assert_eq!(assignments.own_max_lag(7, &lags), Some(0));

        // A rebalance replaces an instance's assignment, it never accumulates.
        assignments.set(0, [1].into());
        assert_eq!(assignments.owned(), [1, 2].into());
    }

    /// `kafka_assignment` ends when the instance first owns a partition: an
    /// empty rebalance does not stamp it, and a later one does not move it.
    #[test]
    fn first_assignment_is_stamped_once_and_only_when_nonempty() {
        let context = tracking("t");
        context.on_assigned(&KafkaTopicPartitionList::new(), 1);
        assert!(context.first_assigned_at.get().is_none());

        context.on_assigned(&assignment(&[0]), 2);
        let first = *context.first_assigned_at.get().expect("stamped");
        std::thread::sleep(StdDuration::from_millis(2));
        context.on_assigned(&assignment(&[0, 1]), 3);
        assert_eq!(context.first_assigned_at.get(), Some(&first));
    }

    /// Two instances of a source, of which the first reads partition 0 up to
    /// offset 7 and gives it up. `marked` is the marker it sent before.
    fn after_a_release(marked: Option<u64>) -> [AssignmentTrackingContext; 2] {
        let handover = Handover::new(2);
        let contexts = [0, 1].map(|instance| {
            AssignmentTrackingContext::new(
                instance,
                "t".to_string(),
                PartitionAssignments::default(),
                Arc::default(),
                handover.instance(instance),
            )
        });
        let first = &contexts[0];
        first.on_assigned(&assignment(&[0]), 1);
        let mut position = first.take_assigned().expect("partitions");
        first.reads.take(&position).unwrap();
        let (markers, receiver) = crossbeam::channel::unbounded();
        if let Some(epoch) = marked {
            let epoch = CheckpointEpoch(epoch);
            let created_at_ms = 0;
            let marker = CheckpointMessage::Marker {
                epoch,
                created_at_ms,
            };
            markers.send(marker).unwrap();
        }
        let schema = Arc::new(Schema::empty());
        let batch = first.before_the_first_row(&SourcePositions::default(), &receiver, &schema);
        assert_eq!(batch.is_some(), marked.is_some());
        position.set_all_offsets(Offset::Offset(7)).unwrap();
        first.reads.release(&assignment(&[0]), Some(&position), 1);
        contexts
    }

    /// Another process reads the partition, also if one of the instances has
    /// never had any and so never took one.
    #[test]
    fn an_idle_instance_does_not_keep_a_partition_that_left_the_process() {
        let [first, idle] = after_a_release(None);
        first.on_assigned(&KafkaTopicPartitionList::new(), 2);
        idle.on_assigned(&KafkaTopicPartitionList::new(), 2);
        first.on_assigned(&assignment(&[0]), 3);
        let assigned = first.take_assigned().expect("partitions");
        assert_eq!(first.reads.take(&assigned).unwrap(), 0);
    }

    /// The rows up to offset 7 came after the marker that the first instance
    /// sent before them, so checkpoint 5 must not save the partition.
    #[test]
    fn a_marker_before_the_first_row_counts_at_a_rebalance() {
        let [_, second] = after_a_release(Some(5));
        second.on_assigned(&assignment(&[0]), 2);
        let assigned = second.take_assigned().expect("partitions");
        assert_eq!(second.reads.take(&assigned).unwrap(), 1);
        second.reads.mark(4);
        let position = assignment(&[0]);
        second.reads.to_save(&position).unwrap();
        assert_eq!(position.elements()[0].offset(), Offset::Invalid);
        second.reads.mark(5);
        second.reads.to_save(&position).unwrap();
        assert_eq!(position.elements()[0].offset(), Offset::Offset(7));
    }

    /// The two assignment phases split `subscribe` to the end of the startup
    /// wait at the first assignment, with no gap or overlap.
    #[test]
    fn assignment_phases_are_contiguous() {
        let subscribed_at = StdInstant::now();
        let assigned_at = subscribed_at + StdDuration::from_millis(170);
        let waited_until = subscribed_at + StdDuration::from_millis(19_760);
        assert_eq!(
            assignment_phases(subscribed_at, Some(assigned_at), waited_until),
            (
                StdDuration::from_millis(170),
                StdDuration::from_millis(19_590)
            )
        );
        // Unstamped: the whole span is the assignment, nothing is counted twice.
        assert_eq!(
            assignment_phases(subscribed_at, None, waited_until),
            (StdDuration::from_millis(19_760), StdDuration::ZERO)
        );
    }
}

/// Real-payload regression check for the arrow-avro decode path (`ConfluentAvroDecoder` +
/// recursive `coerce_batch_to_target`): decoding the real blockchain `traces` schema + payload
/// must produce a `RecordBatch` whose schema matches streamling's `convert_avro_schema_to_arrow`
/// mapping (top-level wide decimal → `decimal_arb` + nested `List<Struct{…decimal_arb}>`) and
/// whose `decimal_arb` column round-trips. Lives inline per repo convention (no standalone test
/// files in library crates).
#[cfg(test)]
mod arrow_avro_real_payload_tests {
    use apache_avro::Schema as AvroSchema;
    use arrow::array::{Array, LargeBinaryArray};
    use arrow_schema::DataType;
    use streamling_core::formats::avro::arrow_avro::ConfluentAvroDecoder;
    use streamling_core::formats::avro::convert_avro_schema_to_arrow;
    use streamling_core::types::decimal_arb::{DecimalArbType, DecimalArbValue};

    fn manifest_path(rel: &str) -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(rel)
    }

    fn load_schema(filename: &str) -> AvroSchema {
        let json =
            std::fs::read_to_string(manifest_path(&format!("testdata/avro-schema/{filename}")))
                .unwrap();
        AvroSchema::parse_str(&json).unwrap()
    }

    fn load_schema_json(filename: &str) -> String {
        std::fs::read_to_string(manifest_path(&format!("testdata/avro-schema/{filename}"))).unwrap()
    }

    fn load_payload(filename: &str) -> Vec<u8> {
        std::fs::read(manifest_path(&format!("testdata/avro-payload/{filename}"))).unwrap()
    }

    /// These `.bin` fixtures were captured with a trailing `0x0a` newline that is NOT part of the
    /// avro datum (a real Kafka message carries exactly the avro bytes). arrow-avro's streaming
    /// decoder rejects trailing junk, so we trim the fixture to the true datum boundary (found via
    /// apache_avro).
    fn trim_to_datum_boundary(framed: &[u8], writer_schema: &AvroSchema) -> Vec<u8> {
        let body = &framed[5..];
        let mut cursor = std::io::Cursor::new(body);
        apache_avro::from_avro_datum(writer_schema, &mut cursor, None)
            .expect("decode to find boundary");
        let consumed = cursor.position() as usize;
        framed[..5 + consumed].to_vec()
    }

    fn arrow_avro_decode(framed: &[u8], writer_json: &str) -> arrow::record_batch::RecordBatch {
        let schema_id = u32::from_be_bytes([framed[1], framed[2], framed[3], framed[4]]);
        let mut decoder = ConfluentAvroDecoder::new();
        decoder
            .register_writer_schema(schema_id, writer_json)
            .expect("register writer schema");
        decoder.decode(framed).expect("arrow-avro decode");
        decoder.flush().expect("arrow-avro flush").expect("a batch")
    }

    #[test]
    fn arrow_avro_decodes_real_traces_to_target_schema() {
        // v1 (inlined nested records, no avro Refs) is the schema shape the arrow decode path
        // supports. v2/v5 use named-type Refs which `convert_avro_schema_to_arrow` itself
        // `todo!()`s on.
        let schema_file = "traces-value-v1-1271.json";
        let writer_schema = load_schema(schema_file);
        let writer_json = load_schema_json(schema_file);
        let target = convert_avro_schema_to_arrow(writer_schema.clone());

        for payload_file in [
            "arbitrum-one.raw.traces-1271.bin",
            "arbitrum-one.raw.traces-1271-p0-o366.bin",
        ] {
            println!("\n=== {schema_file} / {payload_file} ===");
            let framed = load_payload(payload_file);
            assert_eq!(framed[0], 0x00, "expected Confluent magic byte");
            let framed = trim_to_datum_boundary(&framed, &writer_schema);

            let batch = arrow_avro_decode(&framed, &writer_json);
            let schema = batch.schema();

            // The decoded batch must carry exactly streamling's target Arrow schema, recursively
            // (field types, nullability, and decimal_arb extension metadata).
            assert_eq!(
                schema.fields(),
                target.fields(),
                "decoded batch schema does not match convert_avro_schema_to_arrow"
            );
            assert_eq!(batch.num_rows(), 1, "expected one decoded row");

            // Top-level `value` (avro decimal precision 100, scale 0) → streamling.decimal_arb.
            let value_idx = target.index_of("value").unwrap();
            let value_field = schema.field(value_idx).clone();
            assert!(
                DecimalArbType::is_decimal_arb_field(&value_field),
                "`value` field is not tagged decimal_arb: {value_field:?}"
            );
            let (_p, scale) = DecimalArbType::precision_scale_from_field(&value_field)
                .expect("decimal_arb metadata");
            let value_col = batch
                .column(value_idx)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .expect("decimal_arb column is LargeBinary");
            assert!(
                !value_col.is_null(0),
                "`value` should be non-null in this row"
            );
            // The canonical payload decodes to a valid decimal_arb value at the declared scale.
            DecimalArbValue::from_canonical_bytes_at_scale(value_col.value(0), scale)
                .expect("`value` decodes as decimal_arb");

            // Nested high-precision decimals inside the array-of-records route to
            // streamling.decimal_arb (precision 100 > 76), lossless — they no longer fall
            // through to the truncating Decimal128(100,0) path.
            let xfers_idx = target.index_of("after_evm_transfers").unwrap();
            let DataType::List(elem) = schema.field(xfers_idx).data_type() else {
                panic!("after_evm_transfers is not a List");
            };
            let DataType::Struct(fields) = elem.data_type() else {
                panic!("after_evm_transfers element is not a Struct");
            };
            let nested_value = fields.iter().find(|f| f.name() == "value").unwrap();
            assert!(
                DecimalArbType::is_decimal_arb_field(nested_value),
                "nested transfer `value` should be decimal_arb, got {:?}",
                nested_value.data_type()
            );

            println!(
                "  OK: {} cols, schema + decimal_arb + nested types verified",
                batch.num_columns()
            );
        }
    }
}
