mod config_optimizer;
mod metadata;
mod schema_registry;

use streamling_config::{KafkaCompression, KafkaConfig};
use streamling_core::checkpoints::channels::{subscribe_with_id, unsubscribe};
use streamling_core::checkpoints::checkpoint_management::{
    CHECKPOINT_COORDINATOR_CHANNEL, CheckpointControl, CheckpointEpoch, CheckpointMessage,
    enrich_batch_metadata_with_checkpoints, extract_checkpoint_messages, now_ms,
    report_marker_at_sink, send_checkpoint_ack,
};
use streamling_core::data::{COLUMN_NAME_OP, RowKind};
use streamling_core::error::{ResultExt, StreamlingError};
use streamling_core::{
    streamling_err, streamling_retriable_err, streamling_user_bail, streamling_user_err,
};

use crate::table_providers::kafka::config_optimizer::KafkaConfigOptimizer;
use crate::table_providers::kafka::metadata::KafkaMetadata;
use crate::table_providers::kafka::schema_registry::{
    SubjectVersionsClient, is_writer_schema_ahead, patch_schema_id_with_overrides,
    post_avro_schema_with_retry, retry_registry_call,
};
use apache_avro::Schema as AvroSchema;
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
use datafusion::physical_expr::expressions::col as physical_col;
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
    execution_plan::{Boundedness, EmissionType},
    filter::FilterExec,
    project_schema,
    projection::ProjectionExec,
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
use streamling_core::schema::arrow_schema_from_type_map;
use streamling_core::session::SessionManager;
use streamling_core::topology::SchemaIdOverride;
use streamling_state::StateBackendErrorKind;
use streamling_state::StateKey;
use streamling_state::StateOperatorBackend;

use apache_avro::types::Value::Union;
use datafusion::arrow::error::ArrowError;
use datafusion::datasource::sink::DataSink;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::metrics::MetricsSet;
use futures::StreamExt;
use once_cell::sync::OnceCell;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::consumer::{
    BaseConsumer, CommitMode, Consumer, ConsumerContext, DefaultConsumerContext, Rebalance,
    StreamConsumer,
};
use rdkafka::message::{BorrowedHeaders, BorrowedMessage, Header, Headers, OwnedHeaders};
use rdkafka::producer::{BaseRecord, Producer, ThreadedProducer};
use rdkafka::util::Timeout;
use rdkafka::{
    ClientConfig, ClientContext, Message, Offset, TopicPartitionList as KafkaTopicPartitionList,
};
use schema_registry_converter::async_impl::schema_registry::{
    SrSettings, get_schema_by_id, get_schema_by_subject,
};
use schema_registry_converter::schema_registry_common::SubjectNameStrategy;
use serde_derive::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::{self, Debug, Formatter};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration as StdDuration, Instant as StdInstant, SystemTime, UNIX_EPOCH};
use streamling_core::operators::parallel_sink::ParallelSinkExec;
use streamling_core::operators::wrapping::WrappingDataSink;
use streamling_core::telemetry::arrow_bytes::batch_data_bytes;
use streamling_core::telemetry::provider::get_reference_name_from_metric_key;
use streamling_core::telemetry::recorder::{MetricsRecorder, SnapshotGauge, get_metrics_recorder};
use streamling_core::telemetry::task_wait::TaskWaitMeter;
use streamling_core::topology::Telemetry;
use tokio::sync::watch;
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

static CONSUMER_SEEK_TIMEOUT_SEC: u64 = 60;
static CONSUMER_ASSIGNMENT_TIMEOUT_SEC: u64 = 60;
static DEFAULT_CONSUMER_FETCH_TIMEOUT_SEC: u64 = 60;
static DEFAULT_STALL_WATCHDOG_TIMEOUT_SEC: u64 = 60;
static DEFAULT_LAG_REPORT_INTERVAL_MS: u64 = 30_000;
static WATCHDOG_LOG_INTERVAL: Duration = Duration::from_secs(60);
/// Kept short because the lookup runs inside the synchronous provider
/// constructor, which planning calls from an async context — it blocks a Tokio
/// worker thread for its duration.
static PARTITION_COUNT_FETCH_TIMEOUT_SEC: u64 = 10;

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

/// Consumer context that records the instance's partition assignment after
/// every rebalance.
struct AssignmentTrackingContext {
    instance: usize,
    topic: String,
    assignments: PartitionAssignments,
}

impl ClientContext for AssignmentTrackingContext {}

impl ConsumerContext for AssignmentTrackingContext {
    fn post_rebalance(&self, base_consumer: &BaseConsumer<Self>, _rebalance: &Rebalance<'_>) {
        // The default `rebalance` has already (un)assigned synchronously, so
        // `assignment()` reflects this rebalance for eager and cooperative alike.
        match base_consumer.assignment() {
            Ok(assignment) => self.assignments.set(
                self.instance,
                assignment
                    .elements_for_topic(&self.topic)
                    .iter()
                    .map(|element| element.partition())
                    .collect(),
            ),
            Err(e) => warn!(
                "Failed to read the partition assignment of topic '{}' after a rebalance: {}",
                self.topic, e
            ),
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
enum KafkaSinkConverter {
    Avro {
        converter: FromArrowToAvroConverter,
        schema: Arc<AvroSchema>,
        schema_id: u32,
    },
    Json {
        converter: FromArrowToJsonConverter,
    },
}

/// Encode an Avro value in Confluent Schema Registry wire format:
/// `[0x00, schema_id (big-endian u32), avro_datum...]`.
fn encode_confluent_avro_value(
    schema: &AvroSchema,
    schema_id: u32,
    value: apache_avro::types::Value,
) -> streamling_core::error::Result<Vec<u8>> {
    let datum = apache_avro::to_avro_datum(schema, value)
        .streamling_context("failed to encode Avro message")?;
    let mut payload = Vec::with_capacity(5 + datum.len());
    payload.push(0u8);
    payload.extend_from_slice(&schema_id.to_be_bytes());
    payload.extend_from_slice(&datum);
    Ok(payload)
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

struct KafkaCommon {}

impl KafkaCommon {
    /// Fetches the Avro schema from the schema registry asynchronously.
    /// Returns a tuple of (AvroSchema, schema_id).
    /// Requires schema_registry_url to be configured.
    async fn fetch_avro_schema_async(
        config: &KafkaConfig,
        topic: &str,
    ) -> streamling_core::error::Result<(AvroSchema, u32)> {
        let schema_registry_settings = config.get_schema_registry_settings().ok_or_else(|| {
            streamling_user_err!("schema_registry_url is required for Avro format")
        })?;

        let avro_schema_wrapper = get_schema_by_subject(
            &schema_registry_settings,
            &SubjectNameStrategy::TopicNameStrategy(topic.to_owned(), false),
        )
        .await
        .streamling_with_context(|| {
            format!("failed to fetch Avro schema from Schema Registry for topic {topic}")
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

    /// Synchronous wrapper over [`Self::fetch_avro_schema_async`] for non-async callers.
    fn fetch_avro_schema(
        config: &KafkaConfig,
        topic: &str,
    ) -> streamling_core::error::Result<(AvroSchema, u32)> {
        let config = config.clone();
        let topic = topic.to_owned();
        tokio::task::block_in_place(move || {
            tokio::runtime::Handle::current()
                .block_on(async move { Self::fetch_avro_schema_async(&config, &topic).await })
        })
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
            scope,
            parallelism,
            group_id,
            lag_group_id,
            assignments: PartitionAssignments::default(),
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
        consumer_offsets: &mut BTreeMap<CheckpointEpoch, KafkaTopicPartitionList>,
        committed_offsets: &mut Option<KafkaTopicPartitionList>,
        epoch: &CheckpointEpoch,
        // Hard bound on the state-backend persistence await (see the timeout
        // at the put_many below). The terminal caller sizes this from its
        // finalize slice so a dead backend cannot eat the shutdown budget;
        // the in-loop caller passes a generous liveness bound.
        state_put_timeout: Duration,
    ) -> streamling_core::error::Result<bool> {
        let Some(position) = consumer_offsets.get(epoch) else {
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

        if committed_offsets.as_ref().is_some_and(|co| position == co) {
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
                    Ok(_) => {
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
                                        backend.put_many(entries).await.map_err(|e| {
                                            let kind = e.kind();
                                            let msg = format!(
                                                "saving {partition_count} partition offset(s) to state backend: {e:?}"
                                            );
                                            match kind {
                                                // The backend is there but not
                                                // answering right now — a
                                                // failover, a pool timeout, a
                                                // brief partition. Worth
                                                // riding out; that is the
                                                // whole point of retrying
                                                // here.
                                                StateBackendErrorKind::Connection
                                                | StateBackendErrorKind::Query => {
                                                    StreamlingError::retriable(msg)
                                                }
                                                // Schema, credentials, a value
                                                // that will not serialize:
                                                // waiting cannot fix these.
                                                // Retrying them would burn the
                                                // caller's whole bound on
                                                // every finalize and then
                                                // report a config error as an
                                                // outage.
                                                StateBackendErrorKind::Initialization
                                                | StateBackendErrorKind::Serialization => {
                                                    streamling_err!("{}", msg)
                                                }
                                            }
                                        })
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
                    Err(e) => {
                        error!("Failed to commit position {:?}: {}", position, e);
                        broker_commit_failed = true;
                    }
                }
            } else {
                debug!("No valid offsets to commit");
            }
        }

        consumer_offsets.remove(epoch);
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
        starting_offsets: &Option<String>,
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
            .set(
                "auto.offset.reset",
                starting_offsets.as_deref().unwrap_or("earliest"),
            );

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

    async fn wait_for_assignment<C: ConsumerContext + 'static>(
        consumer: &StreamConsumer<C>,
    ) -> streamling_core::error::Result<KafkaTopicPartitionList> {
        let timeout = Duration::from_secs(CONSUMER_ASSIGNMENT_TIMEOUT_SEC);
        let tpl = tokio::time::timeout(timeout, async {
            loop {
                if let Ok(tpl) = consumer.assignment()
                    && !tpl.elements().is_empty()
                {
                    return tpl;
                }
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .map_err(|_| {
            streamling_retriable_err!(
                "partition assignment timed out after {}s",
                CONSUMER_ASSIGNMENT_TIMEOUT_SEC
            )
        })?;
        Ok(tpl)
    }

    /// Triggers the consumer poll loop until we observe either:
    /// - a partition assignment, or
    /// - the first message.
    ///
    /// If no message arrives within the fetch timeout, we keep retrying
    /// so idle topics do not fail source startup.
    async fn wait_for_initial_assignment_or_message<C: ConsumerContext + 'static>(
        consumer: &StreamConsumer<C>,
        topic: &str,
    ) -> streamling_core::error::Result<()> {
        let shutdown = streamling_core::shutdown::subscribe();
        Self::wait_for_initial_assignment_or_message_cancellable(consumer, topic, shutdown).await
    }

    /// [`Self::wait_for_initial_assignment_or_message`] with an explicit
    /// shutdown watch (unit-testable without flipping the process-global
    /// signal).
    ///
    /// A SIGTERM during startup used to be unobservable here: this wait looped
    /// forever (broker unreachable, stuck rebalance, idle topic) and the
    /// consume loop's shutdown handling hadn't been reached yet.
    async fn wait_for_initial_assignment_or_message_cancellable<C: ConsumerContext + 'static>(
        consumer: &StreamConsumer<C>,
        topic: &str,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> streamling_core::error::Result<()> {
        let fetch_timeout_sec = Self::consumer_fetch_timeout_sec();
        loop {
            if let Ok(tpl) = consumer.assignment()
                && !tpl.elements().is_empty()
            {
                return Ok(());
            }
            if *shutdown.borrow() {
                return Err(streamling_retriable_err!(
                    "Kafka source startup for topic '{}' cancelled by shutdown",
                    topic
                ));
            }

            let mut stream = consumer.stream();
            tokio::select! {
                fetched = tokio::time::timeout(
                    Duration::from_secs(fetch_timeout_sec),
                    stream.next(),
                ) => match fetched {
                    Ok(Some(Ok(_message))) => return Ok(()),
                    Ok(Some(Err(e))) => {
                        return Err(streamling_err!(
                            "fetching initial message from topic '{}': {:?}",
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
                            "initial message fetch timed out after {}s (topic: {}), no new records yet; retrying",
                            fetch_timeout_sec, topic
                        );
                    }
                },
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

    async fn find_offsets_in_state_backend(
        state_backend: Arc<dyn StateOperatorBackend<TopicPartitionOffset>>,
        reference_name: String,
        topic_partition_list: KafkaTopicPartitionList,
    ) -> KafkaTopicPartitionList {
        let mut state_topic_partition_list = KafkaTopicPartitionList::new();

        for topic_partition in TopicPartitionList::from(topic_partition_list).topic_partitions {
            let state_key = StateKey::from(topic_partition.state_key(reference_name.clone()));
            let topic_partition_state = state_backend.get(state_key).await.unwrap();

            if let Some(state) = topic_partition_state {
                state_topic_partition_list
                    .add_partition_offset(
                        &topic_partition.topic,
                        topic_partition.partition,
                        Offset::Offset(state.offset),
                    )
                    .unwrap();
            }
        }

        state_topic_partition_list
    }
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
        let consumer = SafeKafkaConsumer::new(Self::create_consumer(
            &self.kafka_config,
            &self.start_at,
            &self.reference_name,
            &self.group_id,
            false,
            AssignmentTrackingContext {
                instance: partition,
                topic: self.topic.clone(),
                assignments: self.assignments.clone(),
            },
        ));
        consumer
            .subscribe(&[&*self.topic])
            .streamling_with_context(|| format!("failed to subscribe to topic '{}'", self.topic))?;

        let mut consumer_offsets: BTreeMap<CheckpointEpoch, KafkaTopicPartitionList> =
            BTreeMap::new();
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
                &self.start_at,
                &self.reference_name,
                &self.lag_group_id,
                true,
                DefaultConsumerContext,
            ))
        });
        let topic = self.topic.clone();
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
            // first, wait for the consumer to be assigned partitions and then check the offsets
            // in the state backend

            // We have to call "poll" on a consumer to get the assignment
            // Unfortunately, the high-level StreamConsumer doesn't expose this method
            // So, instead, we trigger it indirectly by calling "next" on the stream
            // We'll seek to the correct position afterward based on state backend or config
            if let Err(e) = task_wait
                .wait_input(Self::wait_for_initial_assignment_or_message(&consumer, &topic))
                .await
            {
                // A shutdown requested while this instance was still starting
                // (e.g. the record-limit stop path firing off a sibling
                // instance's records) is a graceful stop, not a pipeline
                // failure: this instance consumed nothing, so ending its
                // stream empty is exact — there is no tail to lose. Letting
                // the cancellation error propagate instead fails the sink
                // future and turns a requested drain into exit 1.
                if *streamling_core::shutdown::subscribe().borrow() || *shutdown_rx.borrow() {
                    info!(
                        "Kafka source '{}': shutdown requested during startup; stopping before first assignment",
                        reference_name
                    );
                    unsubscribe(CHECKPOINT_COORDINATOR_CHANNEL, checkpoint_subscriber_id);
                    consumer.unsubscribe();
                    consumer.forget();
                    return Ok(());
                }
                return Err(e.into());
            }

            // A blocking call to wait for the assignment to finish
            let kafka_topic_partition_list =
                task_wait.wait_input(Self::wait_for_assignment(&consumer)).await?;
            let kafka_topic_partition_list_to_seek = Self::find_offsets_in_state_backend(
                state_backend.clone(),
                reference_name.clone(),
                kafka_topic_partition_list,
            ).await;

            if kafka_topic_partition_list_to_seek.count() > 0 {
                // One info! summary so the multi-partition case doesn't dump
                // N info! lines on startup; per-partition targets stay at
                // debug! since this fires once per pipeline lifetime.
                info!(
                    "Seeking {} partitions of topic '{}' from persisted state",
                    kafka_topic_partition_list_to_seek.count(),
                    topic
                );
                for topic_partition in kafka_topic_partition_list_to_seek.elements() {
                    debug!(
                        "Seeking to topic: {}, partition: {}, offset: {}",
                        topic_partition.topic(),
                        topic_partition.partition(),
                        topic_partition.offset().to_raw().unwrap()
                    );
                }

                let seek_result = consumer
                    // batch seek for performance
                    .seek_partitions(kafka_topic_partition_list_to_seek.clone(), Timeout::After(Duration::from_secs(CONSUMER_SEEK_TIMEOUT_SEC)))
                    .streamling_with_context(|| format!("failed to seek partitions from state (topic: {})", topic))?;

                trace!("Seek result: {:?}", seek_result);

                for topic_partition in seek_result.elements() {
                    if topic_partition.error().is_err() {
                        error!("Failed to seek to partition: {:?}", topic_partition.error());
                        return Err(streamling_err!("{}", topic_partition.error().unwrap_err()).into());
                    }
                }

                // if the seek was successful, we assume the offsets from the state were committed
                committed_offsets = Some(kafka_topic_partition_list_to_seek);
            } else {
                // No offsets found in the state backend, so we need to seek to the configured
                // starting position (earliest/latest) for all assigned partitions
                let target_offset = match start_at.as_deref() {
                    Some("latest") => Offset::End,
                    _ => Offset::Beginning, // "earliest" or default
                };

                debug!(
                    "No state found, seeking all partitions to {:?}",
                    target_offset
                );

                // Get the current assignment and set all partitions to the target offset
                let mut assignment = consumer
                    .assignment()
                    .streamling_with_context(|| format!("failed to get consumer assignment (topic: {})", topic))?;

                assignment
                    .set_all_offsets(target_offset)
                    .streamling_with_context(|| format!("failed to set offsets to {:?} (topic: {})", target_offset, topic))?;

                let seek_result = consumer
                    .seek_partitions(assignment, Timeout::After(Duration::from_secs(CONSUMER_SEEK_TIMEOUT_SEC)))
                    .streamling_with_context(|| format!("failed to seek partitions to {:?} (topic: {})", target_offset, topic))?;

                let mut seek_count = 0usize;
                for topic_partition in seek_result.elements() {
                    if topic_partition.error().is_err() {
                        error!("Failed to seek to partition: {:?}", topic_partition.error());
                        return Err(streamling_err!("{}", topic_partition.error().unwrap_err()).into());
                    }
                    seek_count += 1;
                    // Per-partition seek confirmation, kept at debug! since
                    // this fires once per pipeline lifetime.
                    debug!(
                        "Seeked to topic: {}, partition: {}, offset: {:?}",
                        topic_partition.topic(),
                        topic_partition.partition(),
                        topic_partition.offset()
                    );
                }
                debug!(
                    "Seeked {} partitions of topic '{}' to start_at={:?}",
                    seek_count, topic, target_offset
                );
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

            'outer: loop {
                // A shutdown requested before this iteration started (e.g.
                // before the first poll, or while sending the previous batch)
                // would not wake `changed()` below — the subscription has
                // already observed the value. Check it explicitly. No DATA is
                // buffered at the top of an iteration, but
                // `checkpoint_messages_buffer` may hold Markers/Finalizers
                // that arrived after the last batch was built (they ride the
                // NEXT batch, which never comes) — the post-loop flush below
                // delivers them on a synthetic batch.
                if drain_and_stop || *global_shutdown_rx.borrow() {
                    info!("Kafka source '{}': shutdown requested; stopping", reference_name);
                    graceful_exit = true;
                    break 'outer;
                }

                watchdog.refresh_lag();
                watchdog.check_and_alert(&topic);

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
                                Err(err) => {
                                    error!("Error reading from Kafka {:?}", err);
                                    // TODO: retries?
                                }
                            }
                        },
                        _ = sleep_until(deadline) => {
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

                // Enrich schema metadata with checkpoint messages
                let mut batch_metadata = HashMap::new();
                enrich_batch_metadata_with_checkpoints(&mut batch_metadata, &checkpoint_messages_buffer);
                let enriched_schema = Arc::new(Schema::new_with_metadata(
                    full_schema.fields.clone(),
                    batch_metadata,
                ));

                let record_batch = RecordBatch::try_new(enriched_schema, record_columns)?;
                // Clear checkpoint messages buffer after enriching the batch
                checkpoint_messages_buffer.clear();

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
                            checkpoint_messages_buffer.push(CheckpointMessage::Marker { epoch: epoch.clone(), created_at_ms });

                            match consumer.position() {
                                Ok(position) => {
                                    debug!("Current position: {:?}", position);
                                    consumer_offsets.insert(epoch.clone(), position);
                                }
                                Err(e) => {
                                    error!("Failed to get current position: {}", e);
                                }
                            }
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
                                &mut consumer_offsets,
                                &mut committed_offsets,
                                &epoch,
                                Duration::from_secs(60),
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

                match task_wait.send(tx.send(Ok(record_batch))).await {
                    Ok(_) => {}
                    Err(e) => {
                        // this could simply mean shutdown
                        warn!("Error sending record batch: {:?}", e);
                        break 'outer;
                    }
                }
                metrics_recorder.record_elapsed_compute(outer_loop_start_at.elapsed(), metric_metadata_id.as_str());
            }

            // Terminal checkpoint on graceful exit (§8.1 Decision 1B). The
            // loop above drained and sent the in-flight batch, but its offsets
            // commit only on a checkpoint Finalizer — and outside job mode no
            // terminal epoch used to be minted, so the drained tail was
            // written by the sinks yet never committed: every streaming
            // restart replayed it (duplicate publishes on non-idempotent
            // sinks). Mint the terminal epoch (idempotent across the sources
            // of a multi-source pipeline — first caller mints, the rest
            // reuse), record the position it covers, and ride its Marker on
            // the final flush batch below so the sinks flush and ack it.
            let terminal_epoch = match (&checkpoint_control, graceful_exit) {
                (Some(control), true) => {
                    let terminal = control.begin_terminal_checkpoint();
                    match consumer.position() {
                        Ok(position) => {
                            consumer_offsets.insert(terminal.clone(), position);
                        }
                        Err(e) => {
                            // Without a recorded position the finalize below
                            // degrades to a no-op commit — same replay window
                            // as before 1B, never worse.
                            error!(
                                "Kafka source '{}': failed to read consumer position for terminal epoch: {}",
                                reference_name, e
                            );
                        }
                    }
                    checkpoint_messages_buffer.push(CheckpointMessage::Marker {
                        epoch: terminal.clone(),
                        created_at_ms: now_ms(),
                    });
                    Some(terminal)
                }
                _ => None,
            };

            // Flush any checkpoint messages buffered to ride the next batch —
            // no exit path from the loop above produces one. Without this, a
            // Marker/Finalizer that arrived after the last batch was built is
            // silently dropped: the sinks never see it, the epoch cannot
            // collect this branch's acks, and its offsets are never committed
            // before teardown (replayed on restart, but the clean drain is
            // lost). Mirrors the end-of-stream flush in the ClickHouse and
            // hybrid sources. The terminal Marker minted above (if any) rides
            // this same batch, after all real data.
            {
                let flush_batch = crate::table_providers::clickhouse::build_checkpoint_flush_batch(
                    &mut checkpoint_messages_buffer,
                    full_schema.clone(),
                );
                if let Some(batch) = flush_batch
                    && task_wait.send(tx.send(Ok(batch))).await.is_err()
                {
                    warn!(
                        "Kafka source '{}': receiver dropped before final checkpoint flush",
                        reference_name
                    );
                }
            }

            // Wait (bounded, always under the watchdog budget) for the sinks
            // to ack the terminal epoch, then commit the drained tail's
            // offsets — closing the streaming-restart duplicate window. On
            // timeout the offsets stay uncommitted and the tail replays on
            // restart: exactly the pre-1B behaviour, never worse.
            if let (Some(control), Some(terminal)) = (&checkpoint_control, terminal_epoch) {
                let finalize_timeout =
                    streamling_core::shutdown::terminal_checkpoint_finalize_timeout();
                // The wait and the commit are timed separately so a slow
                // drained-tail commit is attributable from one log line:
                // "waited" is finalization latency (sink acks + notify wake),
                // "committed in" is the broker commit + state-backend
                // persistence that follows.
                let wait_started = std::time::Instant::now();
                // A wait on the sinks is neither input, work, nor a send.
                if tokio::time::timeout(
                    finalize_timeout,
                    task_wait.untimed(control.await_terminal_finalized()),
                )
                .await
                .is_ok()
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
                    match Self::commit_offsets_for_finalized_epoch(
                        &consumer,
                        &state_backend,
                        &reference_name,
                        &mut consumer_offsets,
                        &mut committed_offsets,
                        &terminal,
                        commit_timeout,
                    )
                    .await
                    {
                        Ok(true) => {
                            info!(
                                "Kafka source '{}': terminal epoch {} finalized; drained tail committed (waited {:?} for finalization, committed in {:?})",
                                reference_name,
                                terminal.0,
                                waited,
                                commit_started.elapsed()
                            );
                        }
                        // The broker commit failed: the offsets were NOT
                        // committed, so the success line above must not
                        // print — its presence is the primary pass criterion
                        // for drain verification, and printing it here would
                        // hide a replaying tail behind a "committed" claim.
                        Ok(false) => {
                            error!(
                                "Kafka source '{}': broker offset commit FAILED for terminal epoch {}; offsets stay uncommitted (tail replays on restart)",
                                reference_name, terminal.0
                            );
                        }
                        Err(e) => {
                            error!(
                                "Kafka source '{}': failed to commit offsets for terminal epoch {}: {} (tail replays on restart)",
                                reference_name, terminal.0, e
                            );
                        }
                    }
                } else {
                    warn!(
                        "Kafka source '{}': terminal epoch {} did not finalize within {:?}; offsets stay uncommitted (tail replays on restart)",
                        reference_name, terminal.0, finalize_timeout
                    );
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

    /// Attach the run loop's shutdown scope: helper tasks (the lag reporter)
    /// spawn through it so the drain ladder tracks and cancels them.
    pub fn with_scope(mut self, scope: Arc<streamling_core::shutdown::ComponentScope>) -> Self {
        self.scope = scope;
        self
    }

    /// Clamps `parallelism` to the topic's partition count.
    ///
    /// Instances beyond that count get an empty broker assignment, and
    /// `wait_for_assignment` fails the source after its timeout rather than
    /// idling — so an over-provisioned `parallelism` would take the pipeline
    /// down. Clamp and say so instead.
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
                    let exprs = indices
                        .iter()
                        .map(|&i| {
                            let field = unprojected_schema.field(i);
                            Ok((
                                physical_col(field.name(), &unprojected_schema)?,
                                field.name().clone(),
                            ))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let projection = ProjectionExec::try_new(exprs, filtered)?;
                    Ok(Arc::new(StreamingProjectionExec::from_original(
                        projection,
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

type RegisteredAvroSchema = (Arc<AvroSchema>, u32);
type InitOnceCell<T> = tokio::sync::OnceCell<std::result::Result<T, StreamlingError>>;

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
    /// Single-flight gate so concurrent per-partition `write_all` tasks create
    /// the Kafka topic once instead of racing `create_topics` (and cache any
    /// failure so waiting partitions don't serially re-run the full timeout).
    topic_ready: InitOnceCell<()>,
    /// Single-flight gate so concurrent per-partition `write_all` tasks register
    /// the Avro schema once and share the `(AvroSchema, schema_id)` pair for
    /// encoding without post-init per-partition Schema Registry GET stampedes.
    schema_ready: InitOnceCell<Option<RegisteredAvroSchema>>,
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
            topic_ready: tokio::sync::OnceCell::new(),
            schema_ready: tokio::sync::OnceCell::new(),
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

    fn send_batch_to_kafka_as_avro(
        &self,
        batch: &RecordBatch,
        producer: &KafkaThreadedProducer,
        converter: &FromArrowToAvroConverter,
        avro_schema: &AvroSchema,
        schema_id: u32,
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

        let mut encoded_payloads = Vec::with_capacity(num_rows);
        let mut total_bytes: usize = 0;
        for value in serialized_values.into_iter() {
            let value = Union(1, Box::new(value));
            let encode_start_at = Instant::now();
            let bytes = encode_confluent_avro_value(avro_schema, schema_id, value)?;
            metrics_recorder.record_time(
                "kafka_producer.msg_encode_latency",
                encode_start_at.elapsed(),
                self.metric_metadata_id.as_str(),
            );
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

    fn create_avro_converter(&self) -> FromArrowToAvroConverter {
        FromArrowToAvroConverter::new(self.schema.clone(), self.topic.clone())
    }

    fn create_json_converter(&self) -> FromArrowToJsonConverter {
        FromArrowToJsonConverter::new()
    }

    async fn ensure_topic_and_schema_exist(
        &self,
    ) -> streamling_core::error::Result<Option<(Arc<AvroSchema>, u32)>> {
        self.ensure_topic_exists().await?;
        self.ensure_avro_schema_exists().await
    }

    async fn ensure_topic_exists(&self) -> streamling_core::error::Result<()> {
        let outcome = self
            .topic_ready
            .get_or_init(|| self.ensure_topic_exists_once())
            .await;
        match outcome {
            Ok(()) => Ok(()),
            Err(e) => Err(e.clone_flags_with_message()),
        }
    }

    async fn ensure_topic_exists_once(&self) -> streamling_core::error::Result<()> {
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

        Ok(())
    }

    async fn ensure_avro_schema_exists(
        &self,
    ) -> streamling_core::error::Result<Option<(Arc<AvroSchema>, u32)>> {
        if self.format != KafkaFormat::Avro {
            return Ok(None);
        }
        let outcome = self
            .schema_ready
            .get_or_init(|| async { self.ensure_avro_schema_exists_once().await.map(Some) })
            .await;
        match outcome {
            Ok(schema) => Ok(schema.clone()),
            Err(e) => Err(e.clone_flags_with_message()),
        }
    }

    async fn ensure_avro_schema_exists_once(
        &self,
    ) -> streamling_core::error::Result<(Arc<AvroSchema>, u32)> {
        // Make sure the schema this sink encodes with is the subject's latest
        // version. When the registered schema matches ours, reuse its schema &
        // id directly; otherwise register ours as a new version (retrying
        // transient 5xx/429/408 failures) and return the registered pair so
        // every partition encodes locally without re-fetching from the registry.
        if self.config.schema_registry_url.is_none() {
            return Err(streamling_user_err!(
                "schema_registry_url is required for Avro format"
            ));
        }
        let avro_schema = to_avro(&self.topic, &self.schema.fields);
        let avro_schema =
            post_process_avro_schema_for_writing(avro_schema, self.primary_key.clone());

        match KafkaCommon::fetch_avro_schema_async(&self.config, &self.topic).await {
            Ok((existing, existing_id)) => {
                if !avro_schemas_differ(&existing, &avro_schema) {
                    debug!(
                        "Schema already registered for topic {} (id {}); nothing to register",
                        self.topic, existing_id
                    );
                    return Ok((Arc::new(existing), existing_id));
                }
                info!(
                    "Registered Avro schema for topic {} (id {}) differs from the schema this \
                     sink writes; registering a new version",
                    self.topic, existing_id
                );
            }
            Err(_) => {
                // Do not log the underlying `schema_registry_converter` error:
                // it formats `reqwest::Error` with the raw request URL, which
                // may contain credentials in userinfo or query parameters.
                debug!(
                    "Existing Avro schema lookup did not succeed for topic '{}'; proceeding to register",
                    self.topic
                );
            }
        }

        let subject = self
            .subject_name_strategy
            .get_subject()
            .streamling_with_context(|| {
                format!("failed to get subject name for topic '{}'", self.topic)
            })?;
        let schema_json = serde_json::to_string(&avro_schema).streamling_with_context(|| {
            format!("failed to serialize Avro schema for topic '{}'", self.topic)
        })?;

        let schema_id = post_avro_schema_with_retry(&self.config, &subject, &schema_json).await?;
        debug!(
            "Registered schema for topic '{}' (subject: '{}') with id: {}",
            self.topic, subject, schema_id
        );

        Ok((Arc::new(avro_schema), schema_id))
    }

    /// Wait for startup initialization (`ensure_topic_and_schema_exist`) while
    /// observing terminal upstream errors on `data` before the first `Ok` batch.
    ///
    /// `ParallelSinkExec` prefetches `data` on a sibling task and forwards
    /// upstream source/transform errors through the input stream rather than to
    /// the app separately. Polling `data` concurrently here forwards an
    /// upstream error promptly when it arrives before any `Ok` batch.
    ///
    /// Buffers at most one `Ok(batch)` (including an empty/checkpoint-only
    /// batch) so backpressure into upstream stays intact; once that batch is
    /// buffered, this method stops polling `data` until startup initialization
    /// finishes (bounded by the registration retry limit), so any error queued
    /// behind that batch waits for initialization or is surfaced after it. If
    /// `data` ends cleanly (`None`), startup still completes and
    /// `input_exhausted` prevents polling `data` again afterward.
    async fn init_while_observing_input(
        &self,
        data: &mut SendableRecordBatchStream,
    ) -> Result<(Option<RegisteredAvroSchema>, Option<RecordBatch>, bool)> {
        let init_fut = self.ensure_topic_and_schema_exist();
        tokio::pin!(init_fut);

        let mut buffered_batch: Option<RecordBatch> = None;
        let mut input_exhausted = false;

        let registered_avro = loop {
            if buffered_batch.is_some() || input_exhausted {
                break init_fut.await?;
            }
            tokio::select! {
                biased;
                res = &mut init_fut => break res?,
                next = data.next() => match next {
                    Some(Ok(batch)) => buffered_batch = Some(batch),
                    Some(Err(err)) => return Err(err),
                    None => input_exhausted = true,
                },
            }
        };

        Ok((registered_avro, buffered_batch, input_exhausted))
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

        let (registered_avro, mut buffered_batch, input_exhausted) =
            self.init_while_observing_input(&mut data).await?;

        // One producer per write stream, inside SafeKafkaProducer so its
        // rdkafka teardown runs on a detached OS thread and can never deadlock
        // the drain.
        let safe_producer = SafeKafkaProducer::new(self.create_producer()?);
        let producer: &KafkaThreadedProducer = &safe_producer;
        let metrics_recorder = get_metrics_recorder().clone();
        let shutdown = streamling_core::shutdown::subscribe();

        let sink_converter = match self.format {
            KafkaFormat::Avro => {
                let (schema, schema_id) = registered_avro.ok_or_else(|| {
                    streamling_err!(
                        "Avro schema was not registered for Kafka sink topic '{}'",
                        self.topic
                    )
                })?;
                KafkaSinkConverter::Avro {
                    converter: self.create_avro_converter(),
                    schema,
                    schema_id,
                }
            }
            KafkaFormat::Json => KafkaSinkConverter::Json {
                converter: self.create_json_converter(),
            },
        };

        loop {
            let batch = if let Some(batch) = buffered_batch.take() {
                batch
            } else if input_exhausted {
                break;
            } else {
                match data.next().await.transpose()? {
                    Some(batch) => batch,
                    None => break,
                }
            };
            let arrival_time_ms = now_ms();

            if batch.num_rows() != 0 {
                let start_at = Instant::now();
                // Counted by the broker's delivery acks, not here.
                let delivery =
                    BatchDelivery::new(&batch, metrics_recorder.clone(), &self.metric_metadata_id);
                match &sink_converter {
                    KafkaSinkConverter::Avro {
                        converter,
                        schema,
                        schema_id,
                    } => {
                        self.send_batch_to_kafka_as_avro(
                            &batch,
                            producer,
                            converter,
                            schema,
                            *schema_id,
                            metrics_recorder.clone(),
                            &delivery,
                        )?;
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
        ));
        let metric_metadata_id = self.metric_metadata_id.clone();
        let wrapper_data_sink = Arc::new(WrappingDataSink::new(
            kafka_sink,
            metric_metadata_id.clone(),
            self.primary_key.clone().filter(|_| self.deduplicate),
            self.telemetry.as_ref(),
        ));
        Ok(Arc::new(ParallelSinkExec::new(
            input,
            wrapper_data_sink,
            get_reference_name_from_metric_key(&metric_metadata_id),
        )))
    }
}

#[cfg(test)]
mod tests {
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

    /// Regression: the pre-consume startup
    /// wait looped forever with no shutdown observation — a SIGTERM during a
    /// broker outage or stuck rebalance at startup had no effect because the
    /// consume loop's shutdown handling hadn't been reached yet.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_wait_cancels_on_shutdown() {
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
        let consumer: StreamConsumer = KafkaCommon::build_client(&config)
            .set("group.id", "startup-cancel-test")
            .create()
            .expect("consumer creation does not contact the broker");

        let (tx, rx) = tokio::sync::watch::channel(false);
        // Test-only helper task; the disallowed-methods lint targets production code.
        #[allow(clippy::disallowed_methods)]
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let _ = tx.send(true);
        });

        let result = tokio::time::timeout(
            Duration::from_secs(10),
            KafkaSourceExec::wait_for_initial_assignment_or_message_cancellable(
                &consumer,
                "startup-cancel-topic",
                rx,
            ),
        )
        .await
        .expect("shutdown must cancel the startup wait promptly");
        let err = result.expect_err("cancelled startup must error");
        assert!(err.to_string().contains("cancelled by shutdown"), "{err}");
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

#[cfg(test)]
mod kafka_sink_single_flight_tests {
    use super::*;

    fn mk_avro_sink(server_url: String, topic: &str) -> Arc<KafkaSink> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("number", DataType::Int64, false),
        ]));
        let config = KafkaConfig {
            brokers: "localhost:9092".to_string(),
            security_protocol: "PLAINTEXT".to_string(),
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            schema_registry_url: Some(server_url),
            schema_registry_username: None,
            schema_registry_password: None,
            consumer_group_id: None,
            client_id: None,
            lag_report_interval_ms: None,
        };
        Arc::new(KafkaSink::new(
            "test_sink".to_string(),
            schema,
            config,
            topic.to_string(),
            Some(4),
            KafkaFormat::Avro,
            None,
            Some("id".to_string()),
            None,
            None,
            None,
            KafkaCompression::Lz4,
        ))
    }

    #[tokio::test]
    async fn kafka_sink_single_flights_concurrent_avro_schema_registration() {
        let mut server = mockito::Server::new_async().await;
        let topic = "ethereum.prism.raw_blocks.singleflight.test";
        let subject = format!("{topic}-value");

        // Initial GET returns 404 (brand-new subject) — must only be called once
        // across all 4 concurrent partitions.
        let get_mock = server
            .mock(
                "GET",
                format!("/subjects/{subject}/versions/latest").as_str(),
            )
            .with_status(404)
            .with_body(r#"{"error_code":40401,"message":"Subject not found"}"#)
            .expect(1)
            .create_async()
            .await;

        // First POST hits Confluent's 50002 register timeout, second succeeds.
        // Because all 4 partitions share `schema_ready`, total POSTs must be
        // exactly 2 (1 initial + 1 retry), never 4 concurrent stampeding POSTs.
        let post_timeout = server
            .mock("POST", format!("/subjects/{subject}/versions").as_str())
            .with_status(500)
            .with_body(r#"{"error_code":50002,"message":"Register operation timed out"}"#)
            .expect(1)
            .create_async()
            .await;
        let post_ok = server
            .mock("POST", format!("/subjects/{subject}/versions").as_str())
            .with_status(200)
            .with_body(r#"{"id":6248}"#)
            .expect(1)
            .create_async()
            .await;

        let sink = mk_avro_sink(server.url(), topic);

        let barrier = Arc::new(tokio::sync::Barrier::new(4));
        let results = futures::future::join_all((0..4).map(|_| {
            let sink = Arc::clone(&sink);
            let barrier = Arc::clone(&barrier);
            async move {
                barrier.wait().await;
                sink.ensure_avro_schema_exists().await
            }
        }))
        .await;

        for result in results {
            let (schema, id) = result
                .expect("all concurrent partitions should succeed once schema is registered")
                .expect("Avro sink must return registered schema and id");
            assert_eq!(id, 6248);

            // Cached schema + id encodes Confluent wire format locally without
            // issuing any further Schema Registry GET calls.
            let record = apache_avro::types::Value::Union(
                1,
                Box::new(apache_avro::types::Value::Record(vec![
                    (
                        "id".to_string(),
                        apache_avro::types::Value::String("0xabc".to_string()),
                    ),
                    ("number".to_string(), apache_avro::types::Value::Long(42)),
                ])),
            );
            let framed = encode_confluent_avro_value(&schema, id, record)
                .expect("direct Confluent Avro encode must succeed");
            assert_eq!(framed[0], 0x00);
            assert_eq!(u32::from_be_bytes(framed[1..5].try_into().unwrap()), 6248);
            let mut cursor = &framed[5..];
            let decoded = apache_avro::from_avro_datum(&schema, &mut cursor, None)
                .expect("encoded datum must decode cleanly against registered schema");
            assert!(matches!(decoded, apache_avro::types::Value::Union(1, _)));
        }

        get_mock.assert_async().await;
        post_timeout.assert_async().await;
        post_ok.assert_async().await;
    }

    #[tokio::test]
    async fn kafka_sink_caches_schema_registration_failure_across_concurrent_partitions() {
        let mut server = mockito::Server::new_async().await;
        let topic = "ethereum.prism.raw_blocks.singleflight.fail";
        let subject = format!("{topic}-value");

        let get_mock = server
            .mock(
                "GET",
                format!("/subjects/{subject}/versions/latest").as_str(),
            )
            .with_status(404)
            .with_body(r#"{"error_code":40401,"message":"Subject not found"}"#)
            .expect(1)
            .create_async()
            .await;
        let post_conflict = server
            .mock("POST", format!("/subjects/{subject}/versions").as_str())
            .with_status(409)
            .with_body(r#"{"error_code":409,"message":"Incompatible schema"}"#)
            .expect(1)
            .create_async()
            .await;

        let sink = mk_avro_sink(server.url(), topic);

        let barrier = Arc::new(tokio::sync::Barrier::new(4));
        let results = futures::future::join_all((0..4).map(|_| {
            let sink = Arc::clone(&sink);
            let barrier = Arc::clone(&barrier);
            async move {
                barrier.wait().await;
                sink.ensure_avro_schema_exists().await
            }
        }))
        .await;

        for result in results {
            let err = result.expect_err("all 4 partitions must receive the cached 409 error");
            assert!(
                !err.is_internal(),
                "409 user-error flag must be preserved across cached clones: {err:#}"
            );
            assert!(format!("{err:#}").contains("409"));
        }

        // Crucially: only ONE GET and ONE POST happened — waiting partitions did
        // not re-run initialization serially after the leader failed.
        get_mock.assert_async().await;
        post_conflict.assert_async().await;
    }

    #[tokio::test]
    async fn kafka_sink_reuses_already_registered_schema_without_posting() {
        let mut server = mockito::Server::new_async().await;
        let topic = "ethereum.prism.raw_blocks.singleflight.reuse";
        let subject = format!("{topic}-value");

        let sink = mk_avro_sink(server.url(), topic);
        let expected_avro_schema = post_process_avro_schema_for_writing(
            to_avro(topic, &sink.schema.fields),
            sink.primary_key.clone(),
        );
        let expected_schema_json = serde_json::to_string(&expected_avro_schema).unwrap();

        let get_body = serde_json::json!({
            "subject": subject,
            "version": 3,
            "id": 4242,
            "schema": expected_schema_json,
        });
        let get_mock = server
            .mock(
                "GET",
                format!("/subjects/{subject}/versions/latest").as_str(),
            )
            .with_status(200)
            .with_header("content-type", "application/vnd.schemaregistry.v1+json")
            .with_body(get_body.to_string())
            .expect(1)
            .create_async()
            .await;

        // Disallow POST: a sink with read-only Schema Registry permissions must
        // start cleanly when the latest registered schema already matches.
        let post_mock = server
            .mock("POST", format!("/subjects/{subject}/versions").as_str())
            .expect(0)
            .create_async()
            .await;

        let barrier = Arc::new(tokio::sync::Barrier::new(4));
        let results = futures::future::join_all((0..4).map(|_| {
            let sink = Arc::clone(&sink);
            let barrier = Arc::clone(&barrier);
            async move {
                barrier.wait().await;
                sink.ensure_avro_schema_exists().await
            }
        }))
        .await;

        for result in results {
            let (schema, id) = result
                .expect("all concurrent partitions should reuse the existing schema")
                .expect("Avro sink must return reused schema and id");
            assert_eq!(id, 4242);

            let record = apache_avro::types::Value::Union(
                1,
                Box::new(apache_avro::types::Value::Record(vec![
                    (
                        "id".to_string(),
                        apache_avro::types::Value::String("0xdef".to_string()),
                    ),
                    ("number".to_string(), apache_avro::types::Value::Long(99)),
                ])),
            );
            let framed = encode_confluent_avro_value(&schema, id, record)
                .expect("direct Confluent Avro encode must succeed");
            assert_eq!(framed[0], 0x00);
            assert_eq!(u32::from_be_bytes(framed[1..5].try_into().unwrap()), 4242);
        }

        get_mock.assert_async().await;
        post_mock.assert_async().await;
    }

    #[tokio::test]
    async fn encode_confluent_avro_value_matches_legacy_avro_encoder_bytes() {
        use schema_registry_converter::async_impl::avro::AvroEncoder;

        let mut server = mockito::Server::new_async().await;
        let topic = "ethereum.prism.raw_blocks.wire_parity";
        let subject = format!("{topic}-value");
        let schema_id = 6248u32;

        let sink = mk_avro_sink(server.url(), topic);
        let avro_schema = post_process_avro_schema_for_writing(
            to_avro(topic, &sink.schema.fields),
            sink.primary_key.clone(),
        );
        let schema_json = serde_json::to_string(&avro_schema).unwrap();

        let get_body = serde_json::json!({
            "subject": subject,
            "version": 1,
            "id": schema_id,
            "schema": schema_json,
        });
        let get_mock = server
            .mock(
                "GET",
                format!("/subjects/{subject}/versions/latest").as_str(),
            )
            .with_status(200)
            .with_header("content-type", "application/vnd.schemaregistry.v1+json")
            .with_body(get_body.to_string())
            .expect(1)
            .create_async()
            .await;

        let record = apache_avro::types::Value::Union(
            1,
            Box::new(apache_avro::types::Value::Record(vec![
                (
                    "id".to_string(),
                    apache_avro::types::Value::String("0xabc123".to_string()),
                ),
                (
                    "number".to_string(),
                    apache_avro::types::Value::Long(19_876_543),
                ),
            ])),
        );

        let direct_bytes = encode_confluent_avro_value(&avro_schema, schema_id, record.clone())
            .expect("direct encoding must succeed");

        let legacy_encoder = AvroEncoder::new(SrSettings::new(server.url()));
        let legacy_bytes = legacy_encoder
            .encode_value(
                record,
                &SubjectNameStrategy::TopicNameStrategy(topic.to_string(), false),
            )
            .await
            .expect("legacy AvroEncoder must succeed");

        assert_eq!(
            direct_bytes, legacy_bytes,
            "direct Confluent Avro framing must match legacy AvroEncoder byte-for-byte"
        );
        get_mock.assert_async().await;
    }

    #[derive(Debug)]
    struct GatedErrorExec {
        schema: SchemaRef,
        trigger: tokio::sync::watch::Receiver<bool>,
        error_message: String,
        properties: Arc<PlanProperties>,
    }

    impl GatedErrorExec {
        fn new(
            schema: SchemaRef,
            trigger: tokio::sync::watch::Receiver<bool>,
            error_message: impl Into<String>,
        ) -> Self {
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::clone(&schema)),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Unbounded {
                    requires_infinite_memory: false,
                },
            ));
            Self {
                schema,
                trigger,
                error_message: error_message.into(),
                properties,
            }
        }
    }

    impl DisplayAs for GatedErrorExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
            write!(f, "GatedErrorExec")
        }
    }

    impl ExecutionPlan for GatedErrorExec {
        fn name(&self) -> &'static str {
            "GatedErrorExec"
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
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
            let mut trigger = self.trigger.clone();
            let msg = self.error_message.clone();
            let stream = futures::stream::once(async move {
                let _ = trigger.wait_for(|&v| v).await;
                Err(datafusion::error::DataFusionError::Execution(msg))
            });
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream,
            )))
        }
    }

    #[tokio::test]
    async fn kafka_sink_surfaces_prefetched_upstream_error_during_sustained_registry_failure() {
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;

        let mut server = mockito::Server::new_async().await;
        let topic = "ethereum.prism.raw_blocks.upstream_err";
        let subject = format!("{topic}-value");

        let _get_404 = server
            .mock(
                "GET",
                format!("/subjects/{subject}/versions/latest").as_str(),
            )
            .with_status(404)
            .with_body(r#"{"error_code":40401,"message":"Subject not found"}"#)
            .expect_at_least(1)
            .create_async()
            .await;

        // Release the upstream error only after the first failing POST has been
        // served so the sink is deterministically inside its retry loop.
        let (post_seen_tx, post_seen_rx) = tokio::sync::watch::channel(false);
        let post_500 = server
            .mock("POST", format!("/subjects/{subject}/versions").as_str())
            .with_status(500)
            .with_body_from_request(move |_| {
                let _ = post_seen_tx.send(true);
                r#"{"error_code":50002,"message":"Register operation timed out"}"#.into()
            })
            .expect_at_least(1)
            .create_async()
            .await;

        let sink = mk_avro_sink(server.url(), topic);
        // Skip Kafka broker admin metadata/topic creation in this unit test so
        // `write_all` enters Schema Registry registration immediately.
        sink.topic_ready
            .set(Ok(()))
            .expect("topic_ready should be empty");

        let input: Arc<dyn ExecutionPlan> = Arc::new(GatedErrorExec::new(
            Arc::clone(&sink.schema),
            post_seen_rx,
            "upstream source exploded",
        ));
        let exec: Arc<dyn ExecutionPlan> = Arc::new(ParallelSinkExec::new(
            input,
            sink,
            "kafka_sink_upstream_err_test".to_string(),
        ));

        let ctx = SessionContext::new();
        let err = tokio::time::timeout(Duration::from_secs(3), collect(exec, ctx.task_ctx()))
            .await
            .expect(
                "prefetched upstream error must surface promptly while registration is retrying",
            )
            .expect_err("upstream error must fail ParallelSinkExec");

        let msg = format!("{err:#}");
        assert!(
            msg.contains("upstream source exploded"),
            "expected upstream error message, got: {msg}"
        );
        post_500.assert_async().await;
    }

    #[tokio::test]
    async fn kafka_sink_init_buffers_first_batch_while_waiting_for_registration() {
        let mut server = mockito::Server::new_async().await;
        let topic = "ethereum.prism.raw_blocks.buffer_first_batch";
        let subject = format!("{topic}-value");

        let _get_404 = server
            .mock(
                "GET",
                format!("/subjects/{subject}/versions/latest").as_str(),
            )
            .with_status(404)
            .with_body(r#"{"error_code":40401,"message":"Subject not found"}"#)
            .expect(1)
            .create_async()
            .await;
        let _post_500 = server
            .mock("POST", format!("/subjects/{subject}/versions").as_str())
            .with_status(500)
            .with_body(r#"{"error_code":50002,"message":"Register operation timed out"}"#)
            .expect(1)
            .create_async()
            .await;
        let _post_ok = server
            .mock("POST", format!("/subjects/{subject}/versions").as_str())
            .with_status(200)
            .with_body(r#"{"id":9001}"#)
            .expect(1)
            .create_async()
            .await;

        let sink = mk_avro_sink(server.url(), topic);
        sink.topic_ready
            .set(Ok(()))
            .expect("topic_ready should be empty");

        let batch = RecordBatch::try_new(
            Arc::clone(&sink.schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["row-1"])),
                Arc::new(arrow::array::Int64Array::from(vec![7])),
            ],
        )
        .unwrap();

        let mut data: SendableRecordBatchStream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                Arc::clone(&sink.schema),
                futures::stream::iter(vec![Ok(batch.clone())]),
            ),
        );

        let (registered, buffered, exhausted) = sink
            .init_while_observing_input(&mut data)
            .await
            .expect("registration should retry and succeed while preserving first batch");

        let (_, schema_id) = registered.expect("Avro schema should be registered");
        assert_eq!(schema_id, 9001);
        let buffered = buffered.expect("first batch arriving during retry must be buffered");
        assert_eq!(buffered.num_rows(), 1);
        assert!(!exhausted);
    }

    #[tokio::test]
    async fn kafka_sink_init_does_not_log_or_return_credentials_on_failed_lookup() {
        use std::sync::Mutex;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tracing::field::{Field, Visit};
        use tracing::span::{Attributes, Id, Record};
        use tracing::{Event, Metadata, Subscriber};

        struct CapturingSubscriber {
            events: Arc<Mutex<Vec<String>>>,
        }

        struct StringVisitor(String);
        impl Visit for StringVisitor {
            fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
                self.0.push_str(&format!("{}={:?} ", field.name(), value));
            }
            fn record_str(&mut self, field: &Field, value: &str) {
                self.0.push_str(&format!("{}={} ", field.name(), value));
            }
        }

        impl Subscriber for CapturingSubscriber {
            fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _span: &Attributes<'_>) -> Id {
                Id::from_u64(1)
            }
            fn record(&self, _span: &Id, _values: &Record<'_>) {}
            fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
            fn event(&self, event: &Event<'_>) {
                let mut visitor = StringVisitor(String::new());
                event.record(&mut visitor);
                self.events.lock().unwrap().push(visitor.0);
            }
            fn enter(&self, _span: &Id) {}
            fn exit(&self, _span: &Id) {}
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        #[allow(clippy::disallowed_methods)]
        let server_task = tokio::spawn(async move {
            // Connection 1 (startup GET via schema_registry_converter): close
            // immediately without responding so GET fails with a reqwest
            // transport error whose Display string carries the full URL.
            if let Ok((s1, _)) = listener.accept().await {
                drop(s1);
            }
            // Connection 2 (POST registration): fail fast with 401.
            if let Ok((mut s2, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = s2.read(&mut buf).await;
                let resp = "HTTP/1.1 401 Unauthorized\r\nContent-Length: 12\r\nConnection: close\r\n\r\nunauthorized";
                let _ = s2.write_all(resp.as_bytes()).await;
                let _ = s2.shutdown().await;
            }
        });

        let secret_url = format!("http://sr_user:secret_pw@{addr}/?api_key=secret_token");
        let sink = mk_avro_sink(secret_url, "ethereum.prism.raw_blocks.redact_lookup");

        let events = Arc::new(Mutex::new(Vec::new()));
        let subscriber = CapturingSubscriber {
            events: Arc::clone(&events),
        };
        let _guard = tracing::subscriber::set_default(subscriber);

        let err = sink
            .ensure_avro_schema_exists()
            .await
            .expect_err("401 registration after failed lookup must error");

        server_task.await.unwrap();

        let err_msg = format!("{err:#}");
        for secret in ["sr_user", "secret_pw", "secret_token"] {
            assert!(
                !err_msg.contains(secret),
                "sink init error leaked '{secret}': {err_msg}"
            );
        }
        let logged = events.lock().unwrap().join("\n");
        for secret in ["sr_user", "secret_pw", "secret_token"] {
            assert!(
                !logged.contains(secret),
                "sink init logs leaked '{secret}': {logged}"
            );
        }
    }
}
