use crate::data::RowKind;
use crate::error::StreamlingError;
use crate::formats::json::{FromArrowToJsonConverter, JsonToArrowConverter};
use crate::formats::{FromArrowConverter, ToArrowConverter};
use crate::retry::retry_if_retriable_until_cancelled;
use crate::utils::batch::enrich_batch_with_metadata;
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::DFSchemaRef;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::{
    Expr, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore,
};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PlanProperties, Statistics,
    execution_plan::{Boundedness, EmissionType},
};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use futures::StreamExt;
use md5::{Digest, Md5};
use reqwest::header::HeaderMap;
use serde_derive::Serialize;
use serde_json::value::RawValue;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use streamling_config::ExternalHttpHandlerConfig;
use streamling_plugin::egress_guard::{EgressGuard, find_refusal};
use tracing::{debug, warn};

use crate::telemetry::recorder::get_metrics_recorder;
use crate::telemetry::task_wait::TaskWaitMeter;

/// The guard configured for external HTTP handlers, if enabled.
pub fn egress_guard_from_config(config: &ExternalHttpHandlerConfig) -> Option<EgressGuard> {
    config
        .block_private_destinations
        .then(|| EgressGuard::new(&config.allowed_private_hosts))
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct ExternalHandlerConfig {
    pub url: String,
    pub headers: Option<BTreeMap<String, String>>,
    pub one_row_per_request: Option<bool>,
    pub payload_version: Option<u32>,
    pub trigger_max_count: u32,
    pub operator_timeout_sec: u32,
    pub schema_override: Option<BTreeMap<String, Option<String>>>,
    pub buffer_size: u32,
    pub metric_metadata_id: String,
    pub egress_guard: Option<EgressGuard>,
}

#[derive(PartialEq, Eq, PartialOrd, Hash)]
pub struct ExternalHandlerNode {
    input: LogicalPlan,
    config: ExternalHandlerConfig,
}

impl ExternalHandlerNode {
    pub fn new(input: LogicalPlan, config: ExternalHandlerConfig) -> Self {
        Self { input, config }
    }
}

impl Debug for ExternalHandlerNode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl UserDefinedLogicalNodeCore for ExternalHandlerNode {
    fn name(&self) -> &str {
        "ExternalHandler"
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
        write!(f, "ExternalHandler: url={}", self.config.url)
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        assert_eq!(inputs.len(), 1, "input size inconsistent");
        let config = self.config.clone();

        Ok(Self {
            input: inputs.swap_remove(0),
            config,
        })
    }

    fn supports_limit_pushdown(&self) -> bool {
        false
    }
}

pub(crate) struct ExternalHandlerExtensionPlanner {}

#[async_trait]
impl ExtensionPlanner for ExternalHandlerExtensionPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session_state: &SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(
            if let Some(node) = node.as_any().downcast_ref::<ExternalHandlerNode>() {
                assert_eq!(logical_inputs.len(), 1, "Inconsistent number of inputs");
                assert_eq!(physical_inputs.len(), 1, "Inconsistent number of inputs");
                let external_handler_exec = Arc::new(ExternalHandlerExec::new(
                    physical_inputs[0].clone(),
                    node.config.clone(),
                ));
                //wrap with telemetry exec to export metrics
                Some(external_handler_exec)
            } else {
                None
            },
        )
    }
}

struct ExternalHandlerExec {
    input: Arc<dyn ExecutionPlan>,
    config: ExternalHandlerConfig,
    cache: Arc<PlanProperties>,
}

impl ExternalHandlerExec {
    fn new(input: Arc<dyn ExecutionPlan>, config: ExternalHandlerConfig) -> Self {
        let cache = Self::compute_properties(&input);
        Self {
            input,
            config,
            cache: Arc::new(cache),
        }
    }

    fn compute_properties(input: &Arc<dyn ExecutionPlan>) -> PlanProperties {
        PlanProperties::new(
            EquivalenceProperties::new(input.schema()),
            // The input's width, but not its `Hash` claim: the endpoint returns
            // the rows it wants, so any column — the primary key included — may
            // come back rewritten. Inheriting the claim would elide a downstream
            // keyed sink's exchange on a placement that no longer holds.
            Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
            EmissionType::Incremental,
            Boundedness::Unbounded {
                requires_infinite_memory: false,
            },
        )
    }
}

impl Debug for ExternalHandlerExec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ExternalHandlerExec")
    }
}

impl DisplayAs for ExternalHandlerExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "ExternalHandlerExec: url={}, partitions={}",
                    self.config.url,
                    self.properties().output_partitioning().partition_count()
                )
            }
        }
    }
}

impl ExecutionPlan for ExternalHandlerExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        // Every input partition gets its own request stream and its own client.
        vec![Distribution::UnspecifiedDistribution]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(ExternalHandlerExec::new(
            children[0].clone(),
            self.config.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // One client per partition, deliberately: its `JsonToArrowConverter`
        // buffers the responses it is about to convert, so streams sharing one
        // would interleave into each other's output batches.
        let client = ExternalHandlerClient::new(
            self.schema(),
            self.config.url.clone(),
            self.config.headers.clone(),
            self.config.one_row_per_request,
            self.config.payload_version,
            self.config.trigger_max_count,
            self.config.operator_timeout_sec,
            self.config.schema_override.clone(),
            false,
            true,
            Some(self.config.metric_metadata_id.clone()),
            self.config.egress_guard.clone(),
        )?;

        let task_wait = TaskWaitMeter::claim(&context);
        let input_stream = self.input.execute(partition, context)?;

        let buffer_size = self.config.buffer_size as usize;

        let mut builder = RecordBatchReceiverStreamBuilder::new(self.schema(), buffer_size);
        let tx = builder.tx();

        builder.spawn(async move {
            let mut buffered_input = input_stream.ready_chunks(buffer_size);

            while let Some(batches) = task_wait.next(&mut buffered_input).await {
                let batches_futures =
                    futures::future::join_all(batches.into_iter().map(|item| async {
                        let data: Result<Option<RecordBatch>> = match item {
                            Ok(batch) => {
                                let input_metadata = batch.schema().metadata().clone();

                                if batch.num_rows() > 0 {
                                    client.execute(batch).await
                                } else {
                                    // For empty batches, manually propagate metadata
                                    let enriched_batch =
                                        enrich_batch_with_metadata(batch, input_metadata)?;
                                    Ok(Some(enriched_batch))
                                }
                            }
                            Err(e) => Err(e),
                        };

                        data
                    }));

                let batches = batches_futures.await;
                for item in batches {
                    let item = match item {
                        Ok(Some(modified_batch)) => Ok(modified_batch),
                        Err(e) => Err(e),
                        Ok(None) => continue,
                    };
                    // A dropped receiver means the consumer is gone; stop.
                    if task_wait.send(tx.send(item)).await.is_err() {
                        return Ok(());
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

/// Whether an HTTP status code is retriable.
///
/// - 408 Request Timeout and 429 Too Many Requests are always retriable.
/// - All 5xx server errors are retriable.
/// - Other 4xx client errors are non-retriable (bad request, auth failures, etc.).
fn is_retriable_status(status: reqwest::StatusCode) -> bool {
    status == reqwest::StatusCode::REQUEST_TIMEOUT
        || status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}

fn http_status_class(status: reqwest::StatusCode) -> &'static str {
    if status.is_informational() {
        "1xx"
    } else if status.is_success() {
        "2xx"
    } else if status.is_redirection() {
        "3xx"
    } else if status.is_client_error() {
        "4xx"
    } else if status.is_server_error() {
        "5xx"
    } else {
        "unknown"
    }
}

static DEFAULT_ONE_ROW_PER_REQUEST: bool = false;

static DEFAULT_PAYLOAD_VERSION: u32 = 0;

#[derive(Serialize, Debug)]
struct PayloadEnvelopeMetadata<'a> {
    op: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    key: Option<String>,
}

#[derive(Serialize, Debug)]
struct PayloadEnvelope<'a> {
    metadata: PayloadEnvelopeMetadata<'a>,
    data: &'a RawValue, // using RawValue since data is already serialized using FromArrowToJsonConverter
}

#[allow(dead_code)]
pub struct ExternalHandlerClient {
    schema: SchemaRef,
    url: String,
    client: reqwest::Client,
    headers: HashMap<String, String>,
    one_row_per_request: bool,
    payload_version: u32,
    mirror_payload: bool,
    trigger_max_count: u32,
    operator_timeout_sec: u32,
    skip_on_error: bool,
    from_json_converter: FromArrowToJsonConverter,
    to_json_converter: Arc<Mutex<JsonToArrowConverter>>,
    is_output_expected: bool,
    metric_metadata_id: Option<String>,
}

pub struct ExternalHandlerExecutionOutcome {
    pub batch: Option<RecordBatch>,
    pub delivered_rows: u64,
    pub skipped_rows: u64,
}

enum HttpSendOutcome {
    Delivered(String),
    Skipped {
        status: reqwest::StatusCode,
        response_body: String,
    },
}

impl ExternalHandlerClient {
    fn record_http_request_metric(
        &self,
        metrics_recorder: Option<&Arc<crate::telemetry::recorder::MetricsRecorder>>,
        outcome: &'static str,
        status_class: &'static str,
        request_started_at: Instant,
    ) {
        if let (Some(metric_metadata_id), Some(metrics_recorder)) =
            (&self.metric_metadata_id, metrics_recorder)
        {
            metrics_recorder.record_count_w_tags(
                "http_requests",
                1,
                vec![("outcome", outcome), ("status_class", status_class)],
                metric_metadata_id,
            );
            metrics_recorder.record_time_w_tags(
                "http_request_latency",
                request_started_at.elapsed(),
                vec![("outcome", outcome), ("status_class", status_class)],
                metric_metadata_id,
            );
        }
    }

    fn record_http_retry_metric(
        &self,
        metrics_recorder: Option<&Arc<crate::telemetry::recorder::MetricsRecorder>>,
        status_class: &'static str,
    ) {
        if let (Some(metric_metadata_id), Some(metrics_recorder)) =
            (&self.metric_metadata_id, metrics_recorder)
        {
            metrics_recorder.record_count_w_tags(
                "http_retries",
                1,
                vec![("status_class", status_class)],
                metric_metadata_id,
            );
        }
    }

    /// Send `decimal_arb` values in compact form (the webhook sink's
    /// `compact_decimals` option).
    pub fn with_compact_decimals(mut self, compact: bool) -> Self {
        self.from_json_converter = self.from_json_converter.with_compact_decimals(compact);
        self
    }

    /// Send the request body a Mirror webhook sink sent (the webhook sink's
    /// `payload_format: mirror` option).
    pub fn with_mirror_payload(mut self) -> Self {
        self.from_json_converter = FromArrowToJsonConverter::mirror();
        self.mirror_payload = true;
        self
    }

    pub fn new(
        schema: SchemaRef,
        url: String,
        headers: Option<BTreeMap<String, String>>,
        one_row_per_request: Option<bool>,
        payload_version: Option<u32>,
        trigger_max_count: u32,
        operator_timeout_sec: u32,
        schema_override: Option<BTreeMap<String, Option<String>>>,
        skip_on_error: bool,
        is_output_expected: bool,
        metric_metadata_id: Option<String>,
        egress_guard: Option<EgressGuard>,
    ) -> crate::error::Result<Self> {
        let one_row_per_request = one_row_per_request.unwrap_or(DEFAULT_ONE_ROW_PER_REQUEST);
        let payload_version = payload_version.unwrap_or(DEFAULT_PAYLOAD_VERSION);

        let mut client_builder = reqwest::Client::builder()
            .timeout(Duration::from_secs(operator_timeout_sec as u64))
            .connect_timeout(Duration::from_secs(10))
            .pool_idle_timeout(Duration::from_secs(20))
            .pool_max_idle_per_host(4)
            .tcp_keepalive(Duration::from_secs(15));
        if let Some(guard) = egress_guard {
            guard
                .check_url(&url)
                .map_err(|e| StreamlingError::user(e.to_string()))?;
            client_builder = guard.install(client_builder);
        }
        let client = client_builder.build().expect("failed to build HTTP client");

        let mut headers = if let Some(headers) = &headers {
            // Converting to HashMap since reqwest expects it
            let headers: HashMap<String, String> = headers
                .clone()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            headers
        } else {
            HashMap::new()
        };

        // Default to JSON content type
        if !headers.contains_key("Content-Type") {
            headers.insert("Content-Type".to_string(), "application/json".to_string());
        }

        debug!("Schema before overrides: {:?}", schema);

        let schema = Self::apply_schema_overrides(schema, schema_override);

        debug!("Schema after overrides: {:?}", schema);

        let from_json_converter = FromArrowToJsonConverter::new();
        let to_json_converter = Arc::new(Mutex::new(JsonToArrowConverter::new(
            schema.clone(),
            one_row_per_request,
            Self::unapply_envelope_field_to_extract(payload_version),
        )));

        debug_assert!(
            !(skip_on_error && is_output_expected),
            "skip_on_error is not compatible with output-producing handlers"
        );

        Ok(Self {
            schema,
            url,
            client,
            headers,
            one_row_per_request,
            payload_version,
            mirror_payload: false,
            trigger_max_count,
            operator_timeout_sec,
            skip_on_error,
            from_json_converter,
            to_json_converter,
            is_output_expected,
            metric_metadata_id,
        })
    }

    fn create_request_builder(&self) -> reqwest::RequestBuilder {
        let headers: HeaderMap = (&self.headers).try_into().expect("invalid HTTP headers");

        self.client.post(&self.url).headers(headers.clone())
    }

    /// Send an HTTP request with retry semantics via
    /// `retry_if_retriable_until_cancelled`.
    ///
    /// Retriable conditions (network errors, timeouts, 408, 429, 5xx) are retried
    /// indefinitely with exponential backoff unless `skip_on_error` is enabled.
    /// In skip mode, response errors are acknowledged immediately while transport
    /// failures still retry. Once process shutdown is requested the loop stops
    /// between attempts instead — a down endpoint used to retry forever and pin
    /// the drain; per-request timeouts bound
    /// each individual attempt.
    async fn send_with_retry(
        &self,
        body: String,
        operation_name: &str,
    ) -> crate::error::Result<HttpSendOutcome> {
        let metrics_recorder = self
            .metric_metadata_id
            .as_ref()
            .map(|_| get_metrics_recorder());
        let pending_retry_status_class = parking_lot::Mutex::new(None::<&'static str>);
        let mut shutdown = crate::shutdown::subscribe();
        retry_if_retriable_until_cancelled(
            || {
                let body = body.clone();
                let metrics_recorder = metrics_recorder.clone();
                let prc = &pending_retry_status_class;
                async move {
                    if let Some(status_class) = prc.lock().take() {
                        self.record_http_retry_metric(metrics_recorder.as_ref(), status_class);
                    }

                    let request_started_at = Instant::now();
                    let response = self
                        .create_request_builder()
                        .body(body)
                        .send()
                        .await
                        .map_err(|e| {
                            // Retrying cannot make a refused destination acceptable.
                            if let Some(refusal) = find_refusal(&e) {
                                self.record_http_request_metric(
                                    metrics_recorder.as_ref(),
                                    "non_retriable_error",
                                    "blocked_destination",
                                    request_started_at,
                                );
                                return StreamlingError::user(format!(
                                    "{operation_name}: {refusal}"
                                ));
                            }
                            let status_class = if e.is_timeout() {
                                "timeout"
                            } else {
                                "network_error"
                            };
                            self.record_http_request_metric(
                                metrics_recorder.as_ref(),
                                "retriable_error",
                                status_class,
                                request_started_at,
                            );
                            *prc.lock() = Some(status_class);
                            StreamlingError::retriable_with_cause(
                                format!("{operation_name}: error sending request"),
                                e,
                            )
                        })?;

                    let status = response.status();
                    if status.is_success() {
                        let status_class = http_status_class(status);
                        let response_body = response.text().await.map_err(|e| {
                            // The HTTP transaction succeeded (2xx) but reading the body
                            // failed. Use a distinct status_class so dashboards don't
                            // conflate these failures with successful 2xx requests.
                            self.record_http_request_metric(
                                metrics_recorder.as_ref(),
                                "retriable_error",
                                "body_read_error",
                                request_started_at,
                            );
                            *prc.lock() = Some("body_read_error");
                            StreamlingError::retriable_with_cause(
                                format!("{operation_name}: failed to read response body"),
                                e,
                            )
                        })?;
                        self.record_http_request_metric(
                            metrics_recorder.as_ref(),
                            "success",
                            status_class,
                            request_started_at,
                        );
                        return Ok(HttpSendOutcome::Delivered(response_body));
                    }

                    let response_body = response
                        .text()
                        .await
                        .unwrap_or_else(|_| "<failed to read body>".to_string());

                    if is_retriable_status(status) {
                        let status_class = http_status_class(status);
                        self.record_http_request_metric(
                            metrics_recorder.as_ref(),
                            "retriable_error",
                            status_class,
                            request_started_at,
                        );
                        if self.skip_on_error {
                            Ok(HttpSendOutcome::Skipped {
                                status,
                                response_body,
                            })
                        } else {
                            *prc.lock() = Some(status_class);
                            Err(StreamlingError::retriable(format!(
                                "{operation_name}: HTTP {status} - {response_body}"
                            )))
                        }
                    } else {
                        let status_class = http_status_class(status);
                        self.record_http_request_metric(
                            metrics_recorder.as_ref(),
                            "non_retriable_error",
                            status_class,
                            request_started_at,
                        );
                        if self.skip_on_error {
                            Ok(HttpSendOutcome::Skipped {
                                status,
                                response_body,
                            })
                        } else {
                            Err(StreamlingError::new(format!(
                                "{operation_name}: non-retriable HTTP {status} - {response_body}"
                            )))
                        }
                    }
                }
            },
            operation_name,
            &mut shutdown,
        )
        .await
    }

    fn apply_schema_overrides(
        schema: SchemaRef,
        overrides: Option<BTreeMap<String, Option<String>>>,
    ) -> SchemaRef {
        match overrides {
            Some(overrides) => {
                let mut new_fields: Vec<FieldRef> = schema
                    .fields()
                    .into_iter()
                    // first, filter out fields that have null values in the overrides map
                    .filter(|field| {
                        let name = field.name();
                        // no overrides configured
                        !overrides.contains_key(name) ||
                            // or an override configured and not null
                            overrides.get(name).unwrap().is_some()
                    })
                    // second, change types of the existing fields
                    .map(|field| {
                        let name = field.name();
                        let new_field: FieldRef = match overrides.get(name) {
                            Some(Some(new_field_type)) => {
                                let new_field_type: DataType = new_field_type.parse().unwrap();
                                Arc::new(Field::new(name, new_field_type, field.is_nullable()))
                            }
                            _ => field.clone(),
                        };
                        new_field
                    })
                    .collect();
                // finally, add new fields that are not present in the original schema
                for (name, new_field_type) in overrides.iter() {
                    if schema.field_with_name(name).is_err() && new_field_type.is_some() {
                        let new_field_type: DataType =
                            new_field_type.clone().unwrap().parse().unwrap();
                        new_fields.push(Arc::new(Field::new(name, new_field_type, true)));
                    }
                }
                Arc::new(Schema::new(new_fields))
            }
            None => schema,
        }
    }

    fn apply_envelope(&self, data: String, row_kind: RowKind) -> String {
        match self.payload_version {
            0 => data, // no envelope
            1 => {
                let (op, key) = if self.mirror_payload {
                    let op = row_kind.to_mirror_op();
                    // Mirror hashed Flink's text of the row. This key keeps
                    // what a receiver relies on: equal rows get equal keys.
                    let digest = Md5::new().chain_update(op).chain_update(&data).finalize();
                    (op, Some(BASE64.encode(digest)))
                } else {
                    (row_kind.as_str(), None)
                };
                // This shouldn't perform any parsing
                let raw_data = serde_json::from_str(data.as_str()).unwrap();
                let envelope = PayloadEnvelope {
                    metadata: PayloadEnvelopeMetadata { op, key },
                    data: raw_data,
                };
                serde_json::to_string(&envelope).expect("Failed to serialize payload envelope")
            }
            _ => panic!("Unsupported payload version: {}", self.payload_version),
        }
    }

    fn unapply_envelope_field_to_extract(payload_version: u32) -> Option<String> {
        match payload_version {
            0 => None,
            1 => Some("data".to_string()), // matches the envelope from `apply_envelope`
            _ => panic!("Unsupported payload version: {}", payload_version),
        }
    }

    pub async fn execute_with_stats(
        &self,
        batch: RecordBatch,
    ) -> Result<ExternalHandlerExecutionOutcome> {
        let mut responses: Vec<String> = vec![];
        let mut delivered_rows: u64 = 0;
        let mut skipped_rows: u64 = 0;

        let input_metadata = batch.schema().metadata().clone();

        let row_kinds = RowKind::extract_row_kinds_from_batch(&batch);
        let rows = self.from_json_converter.convert_from_batch(&batch)?;

        if self.one_row_per_request {
            for (i, row) in rows.into_iter().enumerate() {
                let row_kind = row_kinds.get(i).expect("row_kind index out of bounds");

                let json_row = String::from_utf8(row)
                    .map_err(|e| StreamlingError::new(format!("invalid UTF-8 in row: {}", e)))?;
                let json_row: String = self.apply_envelope(json_row, *row_kind);

                match self
                    .send_with_retry(json_row, &format!("HTTP handler POST {}", self.url))
                    .await
                {
                    Ok(HttpSendOutcome::Delivered(response)) => {
                        responses.push(response);
                        delivered_rows += 1;
                    }
                    Ok(HttpSendOutcome::Skipped {
                        status,
                        response_body,
                    }) => {
                        warn!(
                            status = %status,
                            response_body = %response_body,
                            row_index = i,
                            "skipping failed webhook delivery"
                        );
                        skipped_rows += 1;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        } else if !rows.is_empty() {
            for (i, chunk) in rows.chunks(self.trigger_max_count as usize).enumerate() {
                let json_rows: Vec<String> = chunk
                    .iter()
                    .map(|r| {
                        String::from_utf8(r.clone()).map_err(|e| {
                            StreamlingError::new(format!("invalid UTF-8 in row: {}", e))
                        })
                    })
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let json_rows = json_rows
                    .into_iter()
                    .enumerate()
                    .map(|(j, row)| {
                        let row_kind_index = i * self.trigger_max_count as usize + j;
                        self.apply_envelope(
                            row,
                            *row_kinds
                                .get(row_kind_index)
                                .expect("row_kind index out of bounds"),
                        )
                    })
                    .collect::<Vec<String>>();
                let json_rows = json_rows.join(",\n");
                let json_rows = format!("[{}]\n", json_rows);

                match self
                    .send_with_retry(json_rows, &format!("HTTP handler POST {}", self.url))
                    .await
                {
                    Ok(HttpSendOutcome::Delivered(response)) => {
                        responses.push(response);
                        delivered_rows += chunk.len() as u64;
                    }
                    Ok(HttpSendOutcome::Skipped {
                        status,
                        response_body,
                    }) => {
                        warn!(
                            status = %status,
                            response_body = %response_body,
                            batch_rows = chunk.len(),
                            "skipping failed webhook delivery"
                        );
                        skipped_rows += chunk.len() as u64;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }

        let batch = if self.is_output_expected {
            let mut to_json_converter_guard = self
                .to_json_converter
                .lock()
                .expect("JSON converter lock poisoned");

            for response in responses {
                (*to_json_converter_guard).buffer(response);
            }
            match (*to_json_converter_guard).convert_to_batch() {
                Ok(output_batch) => {
                    let enriched_batch = enrich_batch_with_metadata(output_batch, input_metadata)?;
                    Some(enriched_batch)
                }
                Err(e) => return Err(e),
            }
        } else {
            None
        };

        Ok(ExternalHandlerExecutionOutcome {
            batch,
            delivered_rows,
            skipped_rows,
        })
    }

    pub async fn execute(&self, batch: RecordBatch) -> Result<Option<RecordBatch>> {
        self.execute_with_stats(batch)
            .await
            .map(|outcome| outcome.batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray, UInt64Array};
    use std::collections::BTreeMap;
    use std::net::TcpListener;
    use std::sync::Arc;

    const DEFAULT_TRIGGER_MAX_COUNT: u32 = 2000;
    const DEFAULT_OPERATOR_TIMEOUT_SEC: u32 = 300;

    #[test]
    fn egress_guard_from_config_is_disabled_by_default() {
        let mut config = ExternalHttpHandlerConfig {
            trigger_max_count: 1,
            operator_timeout_sec: 1,
            buffer_size: 1,
            block_private_destinations: false,
            allowed_private_hosts: vec!["a.example".to_string()],
        };
        assert_eq!(egress_guard_from_config(&config), None);
        config.block_private_destinations = true;
        assert_eq!(
            egress_guard_from_config(&config),
            Some(EgressGuard::new(["a.example"]))
        );
    }

    #[test]
    fn test_apply_schema_overrides() {
        let original_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, true),
            Field::new("c", DataType::Utf8, false),
            Field::new("d", DataType::Int64, false),
        ]));

        let mut overrides: BTreeMap<String, Option<String>> = BTreeMap::new();
        // new field
        overrides.insert("x".to_string(), Some("Int32".to_string()));
        // change field type
        overrides.insert("a".to_string(), Some("Int64".to_string()));
        // remove field
        overrides.insert("b".to_string(), None);

        let new_schema =
            ExternalHandlerClient::apply_schema_overrides(original_schema, Some(overrides));

        assert_eq!(new_schema.fields().len(), 4);
        assert_eq!(
            new_schema.field_with_name("a").unwrap().data_type(),
            &DataType::Int64
        );
        assert_eq!(
            new_schema.field_with_name("c").unwrap().data_type(),
            &DataType::Utf8
        );
        assert_eq!(
            new_schema.field_with_name("d").unwrap().data_type(),
            &DataType::Int64
        );
        assert_eq!(
            new_schema.field_with_name("x").unwrap().data_type(),
            &DataType::Int32
        );
    }

    #[test]
    fn test_is_retriable_status() {
        use reqwest::StatusCode;

        assert!(is_retriable_status(StatusCode::INTERNAL_SERVER_ERROR));
        assert!(is_retriable_status(StatusCode::BAD_GATEWAY));
        assert!(is_retriable_status(StatusCode::SERVICE_UNAVAILABLE));
        assert!(is_retriable_status(StatusCode::GATEWAY_TIMEOUT));
        assert!(is_retriable_status(StatusCode::REQUEST_TIMEOUT));
        assert!(is_retriable_status(StatusCode::TOO_MANY_REQUESTS));

        assert!(!is_retriable_status(StatusCode::OK));
        assert!(!is_retriable_status(StatusCode::CREATED));
        assert!(!is_retriable_status(StatusCode::BAD_REQUEST));
        assert!(!is_retriable_status(StatusCode::UNAUTHORIZED));
        assert!(!is_retriable_status(StatusCode::FORBIDDEN));
        assert!(!is_retriable_status(StatusCode::NOT_FOUND));
        assert!(!is_retriable_status(StatusCode::CONFLICT));
        assert!(!is_retriable_status(StatusCode::UNPROCESSABLE_ENTITY));
    }

    #[test]
    fn test_http_status_class() {
        use reqwest::StatusCode;

        assert_eq!(http_status_class(StatusCode::OK), "2xx");
        assert_eq!(http_status_class(StatusCode::TEMPORARY_REDIRECT), "3xx");
        assert_eq!(http_status_class(StatusCode::BAD_REQUEST), "4xx");
        assert_eq!(http_status_class(StatusCode::SERVICE_UNAVAILABLE), "5xx");
    }

    mod test_helpers {
        use super::*;
        use axum::extract::{RawQuery, State};
        use axum::http::StatusCode;
        use axum::http::header::{HeaderName, LOCATION};
        use axum::routing::post;
        use axum::{Json, Router};
        use serde::{Deserialize, Serialize};
        use std::sync::Mutex;

        #[derive(Serialize, Deserialize, Debug)]
        pub struct TestMessage {
            pub block: u64,
            pub id: String,
            pub data: String,
            pub timestamp: u64,
            #[serde(rename = "_gs_op")]
            pub _gs_op: String,
        }

        impl TestMessage {
            pub fn schema() -> SchemaRef {
                Arc::new(Schema::new(vec![
                    Field::new("block", DataType::UInt64, false),
                    Field::new("id", DataType::Utf8, false),
                    Field::new("data", DataType::Utf8, false),
                    Field::new("timestamp", DataType::UInt64, false),
                    Field::new("_gs_op", DataType::Utf8, false),
                ]))
            }
        }

        #[derive(Serialize, Deserialize, Debug)]
        pub struct ModifiedTestMessage {
            pub block: u32,
            pub id: String,
            pub data: String,
            #[serde(rename = "_gs_op")]
            pub _gs_op: String,
        }

        #[derive(Serialize, Deserialize, Debug)]
        pub struct SlimTestMessage {
            pub id: String,
            pub data: String,
            #[serde(rename = "_gs_op")]
            pub _gs_op: String,
        }

        impl SlimTestMessage {
            pub fn schema() -> SchemaRef {
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Utf8, false),
                    Field::new("data", DataType::Utf8, false),
                    Field::new("_gs_op", DataType::Utf8, false),
                ]))
            }
        }

        #[derive(Serialize, Deserialize, Debug)]
        pub struct EnvelopeMetadata {
            pub op: String,
        }

        #[derive(Serialize, Deserialize, Debug)]
        pub struct SlimTestMessageEnvelope {
            pub metadata: EnvelopeMetadata,
            pub data: SlimTestMessage,
        }

        pub struct HttpServerAddress(pub String);

        #[derive(Clone)]
        pub struct HttpAppState {
            request_counter: Arc<Mutex<u64>>,
            bodies: Arc<Mutex<Vec<String>>>,
        }

        impl HttpAppState {
            fn new() -> Self {
                HttpAppState {
                    request_counter: Arc::new(Mutex::new(0)),
                    bodies: Arc::new(Mutex::new(Vec::new())),
                }
            }

            pub fn bodies(&self) -> Vec<String> {
                self.bodies.lock().unwrap().clone()
            }

            pub fn inc_requests(&self) {
                let mut counter = self.request_counter.lock().unwrap();
                *counter += 1;
            }

            pub fn total_requests(&self) -> u64 {
                let counter = self.request_counter.lock().unwrap();
                *counter
            }
        }

        fn find_available_port() -> std::io::Result<u16> {
            let listener = TcpListener::bind("127.0.0.1:0")?;
            let local_addr = listener.local_addr()?;
            Ok(local_addr.port())
        }

        pub async fn start_http_server() -> (HttpServerAddress, HttpAppState) {
            let state = HttpAppState::new();

            let app = Router::new()
                .route(
                    "/handler_slim_test_message",
                    post(http_handler_slim_test_message),
                )
                .route(
                    "/handler_slim_test_message_with_envelope",
                    post(http_handler_slim_test_message_with_envelope),
                )
                .route(
                    "/handler_slim_test_message_batch",
                    post(http_handler_slim_test_message_batch),
                )
                .route(
                    "/handler_slim_test_message_batch_with_envelope",
                    post(http_handler_slim_test_message_batch_with_envelope),
                )
                .route(
                    "/handler_schema_override",
                    post(http_handler_schema_override),
                )
                .route(
                    "/handler_fail_then_succeed",
                    post(http_handler_fail_then_succeed),
                )
                .route(
                    "/handler_non_retriable_error",
                    post(http_handler_non_retriable_error),
                )
                .route(
                    "/handler_retriable_error",
                    post(http_handler_retriable_error),
                )
                .route("/handler_slow_batch", post(http_handler_slow_batch))
                .route("/redirect", post(http_handler_redirect))
                .route("/capture", post(http_handler_capture))
                .with_state(state.clone());

            let port = find_available_port().unwrap();
            let address = format!("127.0.0.1:{port}");

            let listener = tokio::net::TcpListener::bind(address.clone())
                .await
                .unwrap();
            // Test task; not part of any pipeline drain.
            #[allow(clippy::disallowed_methods)]
            tokio::spawn(async {
                axum::serve(listener, app).await.unwrap();
            });

            (HttpServerAddress(address), state)
        }

        async fn http_handler_capture(State(state): State<HttpAppState>, body: String) {
            state.bodies.lock().unwrap().push(body);
        }

        /// Returns 503 for the first 2 requests, then 200 on the third.
        async fn http_handler_fail_then_succeed(
            State(state): State<HttpAppState>,
            Json(payload): Json<SlimTestMessage>,
        ) -> (StatusCode, Json<SlimTestMessage>) {
            state.inc_requests();
            let count = state.total_requests();
            if count <= 2 {
                return (StatusCode::SERVICE_UNAVAILABLE, Json(payload));
            }
            let updated_payload = SlimTestMessage {
                id: payload.id,
                data: format!("updated-{}", payload.data),
                _gs_op: payload._gs_op,
            };
            (StatusCode::OK, Json(updated_payload))
        }

        /// Always returns 400 Bad Request (non-retriable).
        async fn http_handler_non_retriable_error(
            State(state): State<HttpAppState>,
            body: String,
        ) -> (StatusCode, String) {
            state.inc_requests();
            let _ = body;
            (StatusCode::BAD_REQUEST, "bad request".to_string())
        }

        /// Always returns 503 Service Unavailable (retriable).
        async fn http_handler_retriable_error(
            State(state): State<HttpAppState>,
            body: String,
        ) -> (StatusCode, String) {
            state.inc_requests();
            let _ = body;
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "service unavailable".to_string(),
            )
        }

        async fn http_handler_slim_test_message(
            State(state): State<HttpAppState>,
            Json(payload): Json<SlimTestMessage>,
        ) -> (StatusCode, Json<SlimTestMessage>) {
            state.inc_requests();
            let updated_payload = SlimTestMessage {
                id: payload.id,
                data: format!("updated-{}", payload.data),
                _gs_op: payload._gs_op,
            };
            (StatusCode::OK, Json(updated_payload))
        }

        async fn http_handler_slim_test_message_with_envelope(
            State(state): State<HttpAppState>,
            Json(payload): Json<SlimTestMessageEnvelope>,
        ) -> (StatusCode, Json<SlimTestMessageEnvelope>) {
            state.inc_requests();
            let updated_payload = SlimTestMessageEnvelope {
                metadata: payload.metadata,
                data: SlimTestMessage {
                    id: payload.data.id,
                    data: format!("updated-{}", payload.data.data),
                    _gs_op: payload.data._gs_op,
                },
            };
            (StatusCode::OK, Json(updated_payload))
        }

        async fn http_handler_slim_test_message_batch(
            State(state): State<HttpAppState>,
            Json(payloads): Json<Vec<SlimTestMessage>>,
        ) -> (StatusCode, Json<Vec<SlimTestMessage>>) {
            state.inc_requests();
            let updated_payloads = payloads
                .into_iter()
                .map(|payload| SlimTestMessage {
                    id: payload.id,
                    data: format!("updated-{}", payload.data),
                    _gs_op: payload._gs_op,
                })
                .collect();
            (StatusCode::OK, Json(updated_payloads))
        }

        /// Echoes the batch after `SLOW_HANDLER_DELAY`, so the operator spends
        /// that long in its own HTTP work per request.
        async fn http_handler_slow_batch(
            State(state): State<HttpAppState>,
            Json(payloads): Json<Vec<SlimTestMessage>>,
        ) -> (StatusCode, Json<Vec<SlimTestMessage>>) {
            state.inc_requests();
            tokio::time::sleep(SLOW_HANDLER_DELAY).await;
            (StatusCode::OK, Json(payloads))
        }

        pub const SLOW_HANDLER_DELAY: Duration = Duration::from_millis(40);

        /// Redirects (307, keeping the POST) to the URL given as the raw query.
        async fn http_handler_redirect(
            RawQuery(target): RawQuery,
        ) -> (StatusCode, [(HeaderName, String); 1]) {
            (
                StatusCode::TEMPORARY_REDIRECT,
                [(LOCATION, target.unwrap_or_default())],
            )
        }

        async fn http_handler_slim_test_message_batch_with_envelope(
            State(state): State<HttpAppState>,
            Json(payloads): Json<Vec<SlimTestMessageEnvelope>>,
        ) -> (StatusCode, Json<Vec<SlimTestMessageEnvelope>>) {
            state.inc_requests();
            let updated_payloads = payloads
                .into_iter()
                .map(|payload| SlimTestMessageEnvelope {
                    metadata: payload.metadata,
                    data: SlimTestMessage {
                        id: payload.data.id,
                        data: format!("updated-{}", payload.data.data),
                        _gs_op: payload.data._gs_op,
                    },
                })
                .collect();
            (StatusCode::OK, Json(updated_payloads))
        }

        async fn http_handler_schema_override(
            State(state): State<HttpAppState>,
            Json(payload): Json<TestMessage>,
        ) -> (StatusCode, Json<ModifiedTestMessage>) {
            state.inc_requests();
            let updated_payload = ModifiedTestMessage {
                block: payload.block as u32,
                id: payload.id,
                data: format!("updated-{}", payload.data),
                _gs_op: payload._gs_op,
            };
            (StatusCode::OK, Json(updated_payload))
        }
    }

    use test_helpers::*;

    /// The bodies a webhook sink sends for an insert, an update, a delete and
    /// a repeat of the first insert.
    async fn captured_bodies(
        one_row_per_request: bool,
        payload_version: u32,
        mirror: bool,
    ) -> Vec<String> {
        let (http_server_address, http_server_state) = start_http_server().await;
        let client = ExternalHandlerClient::new(
            SlimTestMessage::schema(),
            format!("http://{}/capture", http_server_address.0),
            None,
            Some(one_row_per_request),
            Some(payload_version),
            DEFAULT_TRIGGER_MAX_COUNT,
            DEFAULT_OPERATOR_TIMEOUT_SEC,
            None,
            false,
            false,
            None,
            None,
        )
        .unwrap();
        let client = if mirror {
            client.with_mirror_payload()
        } else {
            client
        };
        let batch = RecordBatch::try_new(
            SlimTestMessage::schema(),
            vec![
                Arc::new(StringArray::from(vec!["1", "2", "3", "1"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma", "alpha"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i", "u", "d", "i"])) as ArrayRef,
            ],
        )
        .unwrap();
        client.execute(batch).await.unwrap();
        http_server_state.bodies()
    }

    #[tokio::test]
    async fn mirror_payload_single_row_without_envelope() {
        assert_eq!(
            captured_bodies(true, 0, true).await,
            vec![
                r#"{"id":"1","data":"alpha"}"#,
                r#"{"id":"2","data":"beta"}"#,
                r#"{"id":"3","data":"gamma"}"#,
                r#"{"id":"1","data":"alpha"}"#,
            ]
        );
    }

    #[tokio::test]
    async fn mirror_payload_single_row_with_envelope() {
        let bodies: Vec<serde_json::Value> = captured_bodies(true, 1, true)
            .await
            .iter()
            .map(|body| serde_json::from_str(body).unwrap())
            .collect();

        let ops: Vec<&str> = bodies
            .iter()
            .map(|body| body["metadata"]["op"].as_str().unwrap())
            .collect();
        assert_eq!(ops, vec!["INSERT", "UPDATE_AFTER", "DELETE", "INSERT"]);

        // Base64 of an MD5 digest, as in Mirror.
        let keys: Vec<&str> = bodies
            .iter()
            .map(|body| body["metadata"]["key"].as_str().unwrap())
            .collect();
        // `printf '%s' 'INSERT{"id":"1","data":"alpha"}' | openssl md5 -binary | base64`
        assert_eq!(keys[0], "vYuEBgXGB+MMecRMn+xf/w==");
        assert_eq!(keys[1], "Ssv699T5nu8u6ySC4pQ8yw==");
        assert_eq!(keys[0], keys[3], "equal rows have equal keys");
        assert_ne!(keys[0], keys[1]);
        assert_ne!(keys[1], keys[2]);

        assert_eq!(
            bodies[1],
            serde_json::json!({
                "metadata": {"op": "UPDATE_AFTER", "key": keys[1]},
                "data": {"id": "2", "data": "beta"},
            })
        );
    }

    #[tokio::test]
    async fn mirror_payload_key_covers_the_op() {
        let key = |row_kind| {
            let client = ExternalHandlerClient::new(
                SlimTestMessage::schema(),
                "http://localhost/unused".to_string(),
                None,
                Some(true),
                Some(1),
                DEFAULT_TRIGGER_MAX_COUNT,
                DEFAULT_OPERATOR_TIMEOUT_SEC,
                None,
                false,
                false,
                None,
                None,
            )
            .unwrap()
            .with_mirror_payload();
            let body = client.apply_envelope(r#"{"id":"1"}"#.to_string(), row_kind);
            let body: serde_json::Value = serde_json::from_str(&body).unwrap();
            body["metadata"]["key"].as_str().unwrap().to_string()
        };
        assert_ne!(key(RowKind::Insert), key(RowKind::Delete));
    }

    #[tokio::test]
    async fn mirror_payload_batch_rows_have_no_op_field() {
        let bodies = captured_bodies(false, 0, true).await;
        assert_eq!(bodies.len(), 1);
        let rows: serde_json::Value = serde_json::from_str(&bodies[0]).unwrap();
        assert_eq!(
            rows,
            serde_json::json!([
                {"id": "1", "data": "alpha"},
                {"id": "2", "data": "beta"},
                {"id": "3", "data": "gamma"},
                {"id": "1", "data": "alpha"},
            ])
        );

        let bodies = captured_bodies(false, 1, true).await;
        let rows: serde_json::Value = serde_json::from_str(&bodies[0]).unwrap();
        assert_eq!(rows[2]["metadata"]["op"], "DELETE");
        assert_eq!(
            rows[2]["data"],
            serde_json::json!({"id": "3", "data": "gamma"})
        );
    }

    /// The envelope carries the Mirror row form of every column type. The
    /// values are those of the encoder's own test in `formats/json.rs`.
    #[tokio::test]
    async fn mirror_payload_envelope_keeps_typed_values() {
        use arrow_schema::{Fields, TimeUnit};
        use datafusion::arrow::array::{
            Decimal128Array, Float64Array, MapArray, StructArray, Time32MillisecondArray,
        };
        use datafusion::arrow::buffer::OffsetBuffer;

        let entries = Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Float64, true),
        ]);
        let entry = StructArray::new(
            entries.clone(),
            vec![
                Arc::new(StringArray::from(vec!["k"])) as ArrayRef,
                Arc::new(Float64Array::from(vec![f64::INFINITY])) as ArrayRef,
            ],
            None,
        );
        let entry_field = Arc::new(Field::new("entries", DataType::Struct(entries), false));
        let rates = MapArray::new(
            entry_field.clone(),
            OffsetBuffer::new(vec![0, 1].into()),
            entry,
            None,
            false,
        );
        let inner = Fields::from(vec![Field::new("ratio", DataType::Float64, true)]);
        let nested = StructArray::new(
            inner.clone(),
            vec![Arc::new(Float64Array::from(vec![1.5])) as ArrayRef],
            None,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("at", DataType::Time32(TimeUnit::Millisecond), true),
            Field::new("ratio", DataType::Float64, true),
            Field::new("price", DataType::Decimal128(10, 2), true),
            Field::new("rates", DataType::Map(entry_field, false), true),
            Field::new("nested", DataType::Struct(inner), true),
            Field::new("_gs_op", DataType::Utf8, false),
        ]));
        let price = Decimal128Array::from(vec![150])
            .with_precision_and_scale(10, 2)
            .unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Time32MillisecondArray::from(vec![11_045_120])) as ArrayRef,
                Arc::new(Float64Array::from(vec![f64::NAN])) as ArrayRef,
                Arc::new(price) as ArrayRef,
                Arc::new(rates) as ArrayRef,
                Arc::new(nested) as ArrayRef,
                Arc::new(StringArray::from(vec!["d"])) as ArrayRef,
            ],
        )
        .unwrap();

        let (http_server_address, http_server_state) = start_http_server().await;
        let client = ExternalHandlerClient::new(
            schema,
            format!("http://{}/capture", http_server_address.0),
            None,
            Some(true),
            Some(1),
            DEFAULT_TRIGGER_MAX_COUNT,
            DEFAULT_OPERATOR_TIMEOUT_SEC,
            None,
            false,
            false,
            None,
            None,
        )
        .unwrap()
        .with_mirror_payload();
        client.execute(batch).await.unwrap();

        let data = concat!(
            r#"{"at":"03:04:05.12","ratio":"NaN","price":1.50,"#,
            r#""rates":{"k":"Infinity"},"nested":{"ratio":1.5}}"#
        );
        let key = BASE64.encode(
            Md5::new()
                .chain_update("DELETE")
                .chain_update(data)
                .finalize(),
        );
        assert_eq!(
            http_server_state.bodies(),
            vec![format!(
                r#"{{"metadata":{{"op":"DELETE","key":"{key}"}},"data":{data}}}"#
            )]
        );
    }

    #[tokio::test]
    async fn default_payload_is_unchanged() {
        assert_eq!(
            captured_bodies(true, 0, false).await[1],
            r#"{"id":"2","data":"beta","_gs_op":"u"}"#
        );
        assert_eq!(
            captured_bodies(true, 1, false).await[1],
            r#"{"metadata":{"op":"u"},"data":{"id":"2","data":"beta","_gs_op":"u"}}"#
        );
        assert_eq!(
            captured_bodies(false, 1, false).await[0],
            concat!(
                r#"[{"metadata":{"op":"i"},"data":{"id":"1","data":"alpha","_gs_op":"i"}},"#,
                "\n",
                r#"{"metadata":{"op":"u"},"data":{"id":"2","data":"beta","_gs_op":"u"}},"#,
                "\n",
                r#"{"metadata":{"op":"d"},"data":{"id":"3","data":"gamma","_gs_op":"d"}},"#,
                "\n",
                r#"{"metadata":{"op":"i"},"data":{"id":"1","data":"alpha","_gs_op":"i"}}]"#,
                "\n",
            )
        );
    }

    #[tokio::test]
    async fn test_external_handlers_single_row_envelope_zero() {
        let (http_server_address, http_server_state) = start_http_server().await;

        let client = ExternalHandlerClient::new(
            SlimTestMessage::schema(),
            format!("http://{}/handler_slim_test_message", http_server_address.0),
            None,
            Some(true),
            Some(0),
            DEFAULT_TRIGGER_MAX_COUNT,
            DEFAULT_OPERATOR_TIMEOUT_SEC,
            None,
            false,
            true,
            None,
            None,
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            SlimTestMessage::schema(),
            vec![
                Arc::new(StringArray::from(vec!["1", "2", "3"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i", "u", "i"])) as ArrayRef,
            ],
        )
        .unwrap();

        let updated_batch = client.execute(batch).await.unwrap().unwrap();

        assert_eq!(updated_batch.num_columns(), 3);
        assert_eq!(updated_batch.num_rows(), 3);

        let updated_data = updated_batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            updated_data,
            &StringArray::from(vec!["updated-alpha", "updated-beta", "updated-gamma"])
        );

        assert_eq!(http_server_state.total_requests(), 3);
    }

    #[tokio::test]
    async fn test_external_handlers_single_row_envelope_one() {
        let (http_server_address, http_server_state) = start_http_server().await;

        let client = ExternalHandlerClient::new(
            SlimTestMessage::schema(),
            format!(
                "http://{}/handler_slim_test_message_with_envelope",
                http_server_address.0
            ),
            None,
            Some(true),
            Some(1),
            DEFAULT_TRIGGER_MAX_COUNT,
            DEFAULT_OPERATOR_TIMEOUT_SEC,
            None,
            false,
            true,
            None,
            None,
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            SlimTestMessage::schema(),
            vec![
                Arc::new(StringArray::from(vec!["1", "2", "3"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i", "u", "i"])) as ArrayRef,
            ],
        )
        .unwrap();

        let updated_batch = client.execute(batch).await.unwrap().unwrap();

        assert_eq!(updated_batch.num_columns(), 3);
        assert_eq!(updated_batch.num_rows(), 3);

        let updated_data = updated_batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            updated_data,
            &StringArray::from(vec!["updated-alpha", "updated-beta", "updated-gamma"])
        );

        assert_eq!(http_server_state.total_requests(), 3);
    }

    #[tokio::test]
    async fn test_external_handlers_batch_envelope_zero() {
        let (http_server_address, http_server_state) = start_http_server().await;

        let client = ExternalHandlerClient::new(
            SlimTestMessage::schema(),
            format!(
                "http://{}/handler_slim_test_message_batch",
                http_server_address.0
            ),
            None,
            Some(false),
            Some(0),
            DEFAULT_TRIGGER_MAX_COUNT,
            DEFAULT_OPERATOR_TIMEOUT_SEC,
            None,
            false,
            true,
            None,
            None,
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            SlimTestMessage::schema(),
            vec![
                Arc::new(StringArray::from(vec!["1", "2", "3"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i", "u", "i"])) as ArrayRef,
            ],
        )
        .unwrap();

        let updated_batch = client.execute(batch).await.unwrap().unwrap();

        assert_eq!(updated_batch.num_columns(), 3);
        assert_eq!(updated_batch.num_rows(), 3);

        let updated_data = updated_batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            updated_data,
            &StringArray::from(vec!["updated-alpha", "updated-beta", "updated-gamma"])
        );

        assert_eq!(http_server_state.total_requests(), 1);
    }

    #[tokio::test]
    async fn test_external_handlers_batch_envelope_one() {
        let (http_server_address, http_server_state) = start_http_server().await;

        let client = ExternalHandlerClient::new(
            SlimTestMessage::schema(),
            format!(
                "http://{}/handler_slim_test_message_batch_with_envelope",
                http_server_address.0
            ),
            None,
            Some(false),
            Some(1),
            DEFAULT_TRIGGER_MAX_COUNT,
            DEFAULT_OPERATOR_TIMEOUT_SEC,
            None,
            false,
            true,
            None,
            None,
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            SlimTestMessage::schema(),
            vec![
                Arc::new(StringArray::from(vec!["1", "2", "3"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i", "u", "i"])) as ArrayRef,
            ],
        )
        .unwrap();

        let updated_batch = client.execute(batch).await.unwrap().unwrap();

        assert_eq!(updated_batch.num_columns(), 3);
        assert_eq!(updated_batch.num_rows(), 3);

        let updated_data = updated_batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            updated_data,
            &StringArray::from(vec!["updated-alpha", "updated-beta", "updated-gamma"])
        );

        assert_eq!(http_server_state.total_requests(), 1);
    }

    #[tokio::test]
    async fn test_external_handlers_schema_override() {
        let (http_server_address, http_server_state) = start_http_server().await;

        let client = ExternalHandlerClient::new(
            TestMessage::schema(),
            format!("http://{}/handler_schema_override", http_server_address.0),
            None,
            Some(true),
            Some(0),
            DEFAULT_TRIGGER_MAX_COUNT,
            DEFAULT_OPERATOR_TIMEOUT_SEC,
            // change block's type to u32, drop timestamp
            Some(BTreeMap::from([
                ("block".to_string(), Some("Int32".to_string())),
                ("timestamp".to_string(), None),
            ])),
            false,
            true,
            None,
            None,
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            TestMessage::schema(),
            vec![
                Arc::new(UInt64Array::from(vec![10, 20, 30])) as ArrayRef,
                Arc::new(StringArray::from(vec!["1", "2", "3"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![123, 234, 345])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i", "u", "i"])) as ArrayRef,
            ],
        )
        .unwrap();

        let updated_batch = client.execute(batch).await.unwrap().unwrap();

        assert_eq!(updated_batch.num_columns(), 4); // timestamp dropped
        assert_eq!(updated_batch.num_rows(), 3);

        let updated_data = updated_batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            updated_data,
            &StringArray::from(vec!["updated-alpha", "updated-beta", "updated-gamma"])
        );

        assert_eq!(http_server_state.total_requests(), 3);
    }

    #[tokio::test]
    async fn test_retry_on_server_error_then_succeed() {
        let (http_server_address, http_server_state) = start_http_server().await;

        let client = ExternalHandlerClient::new(
            SlimTestMessage::schema(),
            format!("http://{}/handler_fail_then_succeed", http_server_address.0),
            None,
            Some(true),
            Some(0),
            DEFAULT_TRIGGER_MAX_COUNT,
            DEFAULT_OPERATOR_TIMEOUT_SEC,
            None,
            false,
            true,
            None,
            None,
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            SlimTestMessage::schema(),
            vec![
                Arc::new(StringArray::from(vec!["1"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i"])) as ArrayRef,
            ],
        )
        .unwrap();

        let updated_batch = client.execute(batch).await.unwrap().unwrap();

        assert_eq!(updated_batch.num_columns(), 3);
        assert_eq!(updated_batch.num_rows(), 1);

        let updated_data = updated_batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(updated_data, &StringArray::from(vec!["updated-alpha"]));

        // 2 failed attempts + 1 success = 3 total requests
        assert_eq!(http_server_state.total_requests(), 3);
    }

    #[tokio::test]
    async fn test_non_retriable_error_fails_immediately() {
        let (http_server_address, http_server_state) = start_http_server().await;

        let client = ExternalHandlerClient::new(
            SlimTestMessage::schema(),
            format!(
                "http://{}/handler_non_retriable_error",
                http_server_address.0
            ),
            None,
            Some(true),
            Some(0),
            DEFAULT_TRIGGER_MAX_COUNT,
            DEFAULT_OPERATOR_TIMEOUT_SEC,
            None,
            false,
            false,
            None,
            None,
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            SlimTestMessage::schema(),
            vec![
                Arc::new(StringArray::from(vec!["1"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i"])) as ArrayRef,
            ],
        )
        .unwrap();

        let result = client.execute(batch).await;
        assert!(result.is_err());

        let df_err = result.unwrap_err();
        let err_msg = df_err.to_string();
        assert!(
            err_msg.contains("non-retriable HTTP 400"),
            "expected non-retriable error, got: {}",
            err_msg
        );

        // Recover StreamlingError from DataFusionError to verify flags
        if let datafusion::error::DataFusionError::External(boxed) = df_err {
            let se = boxed
                .downcast::<StreamlingError>()
                .expect("should be a StreamlingError");
            assert!(
                !se.is_retriable(),
                "non-retriable 4xx should not be retriable"
            );
            assert!(se.is_internal(), "should be an internal error");
        } else {
            panic!("expected DataFusionError::External, got: {df_err:?}");
        }

        // Only 1 request — no retries for 400
        assert_eq!(http_server_state.total_requests(), 1);
    }

    #[tokio::test]
    async fn test_skip_on_error_skips_on_http_error_response() {
        let (http_server_address, http_server_state) = start_http_server().await;

        let client = ExternalHandlerClient::new(
            SlimTestMessage::schema(),
            format!("http://{}/handler_retriable_error", http_server_address.0),
            None,
            Some(true),
            Some(0),
            DEFAULT_TRIGGER_MAX_COUNT,
            DEFAULT_OPERATOR_TIMEOUT_SEC,
            None,
            true,
            false,
            None,
            None,
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            SlimTestMessage::schema(),
            vec![
                Arc::new(StringArray::from(vec!["1"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i"])) as ArrayRef,
            ],
        )
        .unwrap();

        let outcome = client.execute_with_stats(batch).await.unwrap();
        assert_eq!(outcome.delivered_rows, 0);
        assert_eq!(outcome.skipped_rows, 1);
        assert!(outcome.batch.is_none());

        assert_eq!(http_server_state.total_requests(), 1);
    }

    #[tokio::test]
    async fn test_skip_on_error_continues_after_failed_row_in_batch() {
        let (http_server_address, http_server_state) = start_http_server().await;

        let client = ExternalHandlerClient::new(
            SlimTestMessage::schema(),
            format!("http://{}/handler_fail_then_succeed", http_server_address.0),
            None,
            Some(true),
            Some(0),
            DEFAULT_TRIGGER_MAX_COUNT,
            DEFAULT_OPERATOR_TIMEOUT_SEC,
            None,
            true,
            false,
            None,
            None,
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            SlimTestMessage::schema(),
            vec![
                Arc::new(StringArray::from(vec!["1", "2", "3"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i", "u", "i"])) as ArrayRef,
            ],
        )
        .unwrap();

        let outcome = client.execute_with_stats(batch).await.unwrap();
        assert_eq!(outcome.delivered_rows, 1);
        assert_eq!(outcome.skipped_rows, 2);
        assert!(outcome.batch.is_none());

        assert_eq!(http_server_state.total_requests(), 3);
    }

    #[tokio::test]
    async fn test_skip_on_error_retries_on_connection_refused() {
        let client = ExternalHandlerClient::new(
            SlimTestMessage::schema(),
            "http://127.0.0.1:1/unreachable".to_string(),
            None,
            Some(true),
            Some(0),
            DEFAULT_TRIGGER_MAX_COUNT,
            2, // short timeout
            None,
            true,
            false,
            None,
            None,
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            SlimTestMessage::schema(),
            vec![
                Arc::new(StringArray::from(vec!["1"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i"])) as ArrayRef,
            ],
        )
        .unwrap();

        let result =
            tokio::time::timeout(Duration::from_secs(2), client.execute_with_stats(batch)).await;

        assert!(
            result.is_err(),
            "expected timeout since retries should continue on connection errors"
        );
    }

    #[tokio::test]
    async fn test_retry_on_connection_refused() {
        // Use a port that nothing is listening on
        let client = ExternalHandlerClient::new(
            SlimTestMessage::schema(),
            "http://127.0.0.1:1/unreachable".to_string(),
            None,
            Some(true),
            Some(0),
            DEFAULT_TRIGGER_MAX_COUNT,
            2, // short timeout
            None,
            false,
            false,
            None,
            None,
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            SlimTestMessage::schema(),
            vec![
                Arc::new(StringArray::from(vec!["1"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i"])) as ArrayRef,
            ],
        )
        .unwrap();

        // The retry loop will retry forever, so we use a timeout to verify retries happen
        let result = tokio::time::timeout(Duration::from_secs(2), client.execute(batch)).await;

        // Should timeout because it retries forever on network errors
        assert!(
            result.is_err(),
            "expected timeout since retries should continue forever on connection errors"
        );
    }

    fn guarded_client(
        url: String,
        allowed_private_hosts: &[&str],
        skip_on_error: bool,
    ) -> crate::error::Result<ExternalHandlerClient> {
        ExternalHandlerClient::new(
            SlimTestMessage::schema(),
            url,
            None,
            Some(true),
            Some(0),
            DEFAULT_TRIGGER_MAX_COUNT,
            2,
            None,
            skip_on_error,
            !skip_on_error,
            None,
            Some(EgressGuard::new(allowed_private_hosts)),
        )
    }

    fn one_row_batch() -> RecordBatch {
        RecordBatch::try_new(
            SlimTestMessage::schema(),
            vec![
                Arc::new(StringArray::from(vec!["1"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["i"])) as ArrayRef,
            ],
        )
        .unwrap()
    }

    #[test]
    fn guard_refuses_private_ip_literal_before_dialing() {
        for url in ["http://10.100.0.1/", "http://[::1]:8080/hook"] {
            let err = match guarded_client(url.to_string(), &[], false) {
                Ok(_) => panic!("{url} must be refused at construction"),
                Err(err) => err,
            };
            assert!(!err.is_retriable(), "{url}: {err}");
            assert!(
                err.to_string()
                    .contains("resolves to a private or internal address"),
                "{url}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn guard_refuses_hostname_resolving_to_loopback_without_retrying() {
        let (http_server_address, http_server_state) = start_http_server().await;
        let port = http_server_address.0.rsplit(':').next().unwrap();
        let url = format!("http://localhost:{port}/handler_slim_test_message");

        // Skip mode retries transport failures forever, so it must not swallow
        // or retry a refusal either.
        for skip_on_error in [false, true] {
            let client = guarded_client(url.clone(), &[], skip_on_error).unwrap();
            let err = tokio::time::timeout(
                Duration::from_secs(10),
                client.execute_with_stats(one_row_batch()),
            )
            .await
            .expect("a refused destination must fail, not retry")
            .err()
            .expect("a refused destination must fail");
            assert!(
                err.to_string()
                    .contains("refusing to send to localhost: resolves to a private"),
                "skip_on_error={skip_on_error}: {err}"
            );
        }
        assert_eq!(http_server_state.total_requests(), 0);
    }

    #[tokio::test]
    async fn guard_allows_allowlisted_private_host() {
        let (http_server_address, http_server_state) = start_http_server().await;
        let port = http_server_address.0.rsplit(':').next().unwrap();
        let client = guarded_client(
            format!("http://localhost:{port}/handler_slim_test_message"),
            &["LOCALHOST."],
            false,
        )
        .unwrap();

        let batch = client.execute(one_row_batch()).await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(http_server_state.total_requests(), 1);
    }

    #[tokio::test]
    async fn guard_refuses_redirect_to_private_ip_literal() {
        let (http_server_address, http_server_state) = start_http_server().await;
        let port = http_server_address.0.rsplit(':').next().unwrap();
        let client = guarded_client(
            format!(
                "http://localhost:{port}/redirect?http://127.0.0.1:{port}/handler_slim_test_message"
            ),
            &["localhost"],
            false,
        )
        .unwrap();

        let err = tokio::time::timeout(Duration::from_secs(10), client.execute(one_row_batch()))
            .await
            .expect("a refused redirect must fail, not retry")
            .expect_err("a refused redirect must fail");
        assert!(
            err.to_string().contains("refusing to send to 127.0.0.1"),
            "{err}"
        );
        assert_eq!(http_server_state.total_requests(), 0);
    }

    /// A slow endpoint is the handler's own work, not upstream wait. Under a
    /// fast input and a fast consumer, the handler node must report the HTTP
    /// time as busy, not as `starved`.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // see wrapping_exec_emits_starved_when_input_is_slow
    async fn slow_handler_reports_busy_not_starved() {
        use crate::operators::wrapping::WrappingExec;
        use crate::telemetry::recorder::test_support;
        use datafusion::catalog::TableProvider;
        use datafusion::datasource::MemTable;
        use datafusion::prelude::SessionContext;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let node_id = "slow_handler_busy";
        test_support::init_recorder_with_node(node_id);

        let (http_server_address, _state) = start_http_server().await;

        const NUM_BATCHES: u32 = 3;
        let batches = (0..NUM_BATCHES)
            .map(|i| {
                RecordBatch::try_new(
                    SlimTestMessage::schema(),
                    vec![
                        Arc::new(StringArray::from(vec![i.to_string()])) as ArrayRef,
                        Arc::new(StringArray::from(vec!["alpha"])) as ArrayRef,
                        Arc::new(StringArray::from(vec!["i"])) as ArrayRef,
                    ],
                )
                .unwrap()
            })
            .collect();
        let mem_table = MemTable::try_new(SlimTestMessage::schema(), vec![batches]).unwrap();
        let ctx = SessionContext::new();
        let input = mem_table.scan(&ctx.state(), None, &[], None).await.unwrap();

        let handler: Arc<dyn ExecutionPlan> = Arc::new(ExternalHandlerExec::new(
            input,
            ExternalHandlerConfig {
                url: format!("http://{}/handler_slow_batch", http_server_address.0),
                headers: None,
                one_row_per_request: Some(false),
                payload_version: Some(0),
                trigger_max_count: DEFAULT_TRIGGER_MAX_COUNT,
                operator_timeout_sec: DEFAULT_OPERATOR_TIMEOUT_SEC,
                schema_override: None,
                // One batch per request round, so the requests run back to back.
                buffer_size: 1,
                metric_metadata_id: node_id.to_string(),
                egress_guard: None,
            },
        ));
        let wrapping = Arc::new(WrappingExec::new(
            handler,
            node_id.to_string(),
            vec![],
            vec![],
            None,
        ));

        let mut stream = wrapping.execute(0, ctx.task_ctx()).unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.expect("batch must be Ok").num_rows();
        }
        assert_eq!(rows, NUM_BATCHES as usize);

        let starved = test_support::node_wait_ms(node_id, "starved", None);
        let busy = test_support::node_wait_ms(node_id, "busy", None);
        let handler_ms = SLOW_HANDLER_DELAY.as_millis() as u64 * NUM_BATCHES as u64;
        // The input is in memory, so real input wait is near zero. Allow well
        // under one request of slack for scheduling jitter.
        assert!(
            starved < SLOW_HANDLER_DELAY.as_millis() as u64 / 2,
            "handler HTTP time must not be reported as starved: starved={starved}ms"
        );
        assert!(
            busy >= handler_ms / 2,
            "handler HTTP time (~{handler_ms}ms) must be reported as busy: \
             busy={busy}ms starved={starved}ms"
        );
    }
}
