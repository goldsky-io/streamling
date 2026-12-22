use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::arrow::error::Result as ArrowResult;
use datafusion::catalog::Session;
use datafusion::common::not_impl_err;
use datafusion::datasource::sink::DataSink;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use futures::StreamExt;
use std::collections::BTreeMap;
use std::fmt;
use std::fmt::Debug;
use std::sync::Arc;
use streamling_core::operators::parallel_sink::ParallelSinkExec;

use std::time::Instant;
use streamling_config::ExternalHttpHandlerConfig;
use streamling_core::checkpoints::checkpoint_management::{
    extract_checkpoint_messages, now_ms, process_checkpoint_acks,
};
use streamling_core::operators::external_handlers::{
    ExternalHandlerClient, ExternalHandlerExecutionOutcome, egress_guard_from_config,
};
use streamling_core::operators::wrapping::WrappingDataSink;
use streamling_core::telemetry::arrow_bytes::batch_data_bytes;
use streamling_core::telemetry::provider::get_reference_name_from_metric_key;
use streamling_core::telemetry::recorder::get_metrics_recorder;
use streamling_core::topology::{PayloadFormat, Telemetry};
use tracing::trace;

#[allow(dead_code)]
struct HttpSink {
    url: String,
    client: ExternalHandlerClient,
    schema: SchemaRef,
    buffer_size: u32,
    num_records_before_stop: Option<u64>, // for integration tests only!
    /// Global `num_records_before_stop` progress across the concurrent
    /// per-partition `write_all` streams (`ParallelSinkExec`).
    rows_received: std::sync::atomic::AtomicU64,
    source_name: String,
    metric_metadata_id: String,
}

impl HttpSink {
    fn new(
        schema: SchemaRef,
        config: ExternalHttpHandlerConfig,
        url: String,
        headers: Option<BTreeMap<String, String>>,
        one_row_per_request: Option<bool>,
        payload_version: Option<u32>,
        payload_format: Option<PayloadFormat>,
        skip_on_error: Option<bool>,
        compact_decimals: bool,
        num_records_before_stop: Option<u64>,
        source_name: String,
        metric_metadata_id: String,
    ) -> streamling_core::error::Result<Self> {
        let skip_on_error = skip_on_error.unwrap_or(false);
        let client = ExternalHandlerClient::new(
            schema.clone(),
            url.clone(),
            headers,
            one_row_per_request,
            payload_version,
            config.trigger_max_count,
            config.operator_timeout_sec,
            None,
            skip_on_error,
            false,
            Some(metric_metadata_id.clone()),
            egress_guard_from_config(&config),
        )?
        .with_compact_decimals(compact_decimals);
        // Mirror's async HTTP operator had a queue capacity of 1 (its default,
        // which the deployer did not override): one request in flight per
        // subtask. Batches sent together can pass each other, for example when
        // the first one is sent again, so this format sends one at a time.
        let (client, buffer_size) = match payload_format {
            Some(PayloadFormat::Mirror) => (client.with_mirror_payload(), 1),
            None => (client, config.buffer_size),
        };
        Ok(Self {
            url,
            client,
            schema,
            num_records_before_stop,
            rows_received: std::sync::atomic::AtomicU64::new(0),
            source_name,
            buffer_size,
            metric_metadata_id,
        })
    }
}

#[async_trait]
impl DataSink for HttpSink {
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
    ) -> datafusion::common::Result<u64> {
        let mut row_count = 0;

        let metrics_recorder = get_metrics_recorder().clone();
        let buffer_size = self.buffer_size as usize;

        let mut buffered_data = data.ready_chunks(buffer_size);
        while let Some(batches) = buffered_data.next().await {
            let arrival_time_ms = now_ms();
            let ack_start = Instant::now();
            let mut all_checkpoint_messages = Vec::new();

            // Extract checkpoint messages from batches BEFORE sending them
            // This is critical because the HTTP client returns None for successful sends
            // (is_output_expected=false), so we'd lose checkpoint markers if we extract after
            for batch in batches.iter().flatten() {
                all_checkpoint_messages
                    .extend(extract_checkpoint_messages(batch.schema().metadata()));
            }

            let batches_futures =
                futures::future::join_all(batches.into_iter().map(|item| async {
                    let data: datafusion::common::Result<(u64, u64, u64, ArrowResult<usize>)> =
                        match item {
                            Ok(batch) => {
                                let batch_count = batch.num_rows() as u64;
                                let batch_bytes = batch_data_bytes(&batch);
                                if batch_count > 0 {
                                    let start_at = Instant::now();
                                    let result = self.client.execute_with_stats(batch).await;
                                    metrics_recorder.record_elapsed_compute(
                                        start_at.elapsed(),
                                        self.metric_metadata_id.as_str(),
                                    );
                                    result.map(
                                        |ExternalHandlerExecutionOutcome {
                                             delivered_rows,
                                             skipped_rows,
                                             ..
                                         }| {
                                            (delivered_rows, skipped_rows, batch_count, batch_bytes)
                                        },
                                    )
                                } else {
                                    Ok((0, 0, 0, batch_bytes))
                                }
                            }
                            Err(e) => Err(e),
                        };

                    data
                }));

            let batches = batches_futures.await;
            for item in batches {
                match item {
                    Ok((delivered_rows, skipped_rows, batch_rows, batch_bytes)) => {
                        row_count += delivered_rows + skipped_rows;
                        self.rows_received.fetch_add(
                            delivered_rows + skipped_rows,
                            std::sync::atomic::Ordering::SeqCst,
                        );
                        metrics_recorder.record_sink_delivery(
                            delivered_rows,
                            batch_rows,
                            batch_bytes,
                            self.metric_metadata_id.as_str(),
                        );
                    }
                    Err(e) => return Err(e),
                }
            }

            trace!(
                "Extracted checkpoint messages from batch metadata: {:?}",
                all_checkpoint_messages
            );

            let sink_id = get_reference_name_from_metric_key(&self.metric_metadata_id);
            process_checkpoint_acks(
                all_checkpoint_messages,
                arrival_time_ms,
                ack_start,
                &metrics_recorder,
                &self.metric_metadata_id,
                &sink_id,
            );
            // Compare against the global received count so the stop threshold
            // stays global across the concurrent per-partition streams.
            let total_received = self.rows_received.load(std::sync::atomic::Ordering::SeqCst);
            if let Some(num_records_before_stop) = self.num_records_before_stop
                && total_received >= num_records_before_stop
                && !(num_records_before_stop == 0 && total_received == 0)
            {
                // Record-limit reached: request process-wide graceful shutdown
                // so every source drains and ends its stream — the same path
                // SIGTERM takes (test-only mode).
                streamling_core::shutdown::request_shutdown();
                break;
            }
        }

        // In tests, if the stream ends without reaching the limit, still notify completion
        if self.num_records_before_stop.is_some() {
            streamling_core::shutdown::request_shutdown();
        }

        Ok(row_count)
    }
}

impl Debug for HttpSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpSink").field("url", &self.url).finish()
    }
}

impl DisplayAs for HttpSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                let url = self.url.clone();
                write!(f, "HttpSink (url={url})")
            }
        }
    }
}

#[derive(Debug)]
pub struct HttpTableProvider {
    url: String,
    headers: Option<BTreeMap<String, String>>,
    one_row_per_request: Option<bool>,
    payload_version: Option<u32>,
    payload_format: Option<PayloadFormat>,
    skip_on_error: Option<bool>,
    compact_decimals: bool,
    schema: SchemaRef,
    config: ExternalHttpHandlerConfig,
    num_records_before_stop: Option<u64>,
    source_name: String,
    metric_metadata_id: String,
    telemetry: Option<Telemetry>,
}

impl HttpTableProvider {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: ExternalHttpHandlerConfig,
        url: String,
        headers: Option<BTreeMap<String, String>>,
        one_row_per_request: Option<bool>,
        payload_version: Option<u32>,
        payload_format: Option<PayloadFormat>,
        skip_on_error: Option<bool>,
        compact_decimals: bool,
        schema: SchemaRef,
        num_records_before_stop: Option<u64>,
        source_name: String,
        metric_metadata_id: String,
        telemetry: Option<Telemetry>,
    ) -> Self {
        Self {
            config,
            url,
            headers,
            one_row_per_request,
            payload_version,
            payload_format,
            skip_on_error,
            compact_decimals,
            schema,
            num_records_before_stop,
            source_name,
            metric_metadata_id,
            telemetry,
        }
    }
}

#[async_trait]
impl TableProvider for HttpTableProvider {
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
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!("Reading is not implemented for HttpTableProvider")
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        _insert_op: InsertOp,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        // TODO: check _insert_op
        let http_sink = Arc::new(HttpSink::new(
            self.schema(),
            self.config.clone(),
            self.url.clone(),
            self.headers.clone(),
            self.one_row_per_request,
            self.payload_version,
            self.payload_format,
            self.skip_on_error,
            self.compact_decimals,
            self.num_records_before_stop,
            self.source_name.clone(),
            self.metric_metadata_id.clone(),
        )?);
        // A webhook skipping errors acks requests the destination refused.
        let telemetry_data_sink = Arc::new(
            WrappingDataSink::new(
                http_sink,
                self.metric_metadata_id.clone(),
                None,
                self.telemetry.as_ref(),
            )
            .with_delivery_tracking(!self.skip_on_error.unwrap_or(false)),
        );
        Ok(Arc::new(ParallelSinkExec::new(
            input,
            telemetry_data_sink,
            get_reference_name_from_metric_key(&self.metric_metadata_id),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::prelude::SessionContext;
    use std::collections::HashMap;
    use streamling_core::checkpoints::checkpoint_management::{
        CheckpointEpoch, CheckpointMessage, enrich_batch_metadata_with_checkpoints,
    };
    use streamling_core::telemetry::delivery::{Tokens, sealed_tokens, with_tokens};

    /// Writes one stamped batch carrying the marker of `epoch` through a webhook
    /// sink built from this configuration, against a destination answering
    /// `status`, and returns the tokens the sink's ack of `epoch` would record.
    async fn tokens_sealed_for_ack(
        name: &str,
        skip_on_error: Option<bool>,
        status: usize,
        epoch: u64,
    ) -> Option<Tokens> {
        let mut server = mockito::Server::new_async().await;
        let requests = server
            .mock("POST", "/")
            .with_status(status)
            .expect_at_least(1)
            .create_async()
            .await;

        let mut metadata = HashMap::new();
        enrich_batch_metadata_with_checkpoints(
            &mut metadata,
            &[CheckpointMessage::Marker {
                epoch: CheckpointEpoch(epoch),
                created_at_ms: 0,
            }],
        );
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("_gs_op", DataType::Utf8, false),
            ],
            metadata,
        ));
        let batch = with_tokens(
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![1i64])),
                    Arc::new(StringArray::from(vec!["i"])),
                ],
            )
            .unwrap(),
            &Tokens::from([("app::blocks".to_string(), 1_000)]),
        );
        let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema.clone(), None).unwrap();

        let provider = HttpTableProvider::new(
            ExternalHttpHandlerConfig {
                trigger_max_count: 1,
                operator_timeout_sec: 5,
                buffer_size: 1,
                block_private_destinations: false,
                allowed_private_hosts: Vec::new(),
            },
            server.url(),
            None,
            None,
            None,
            None,
            skip_on_error,
            false,
            schema,
            None,
            "blocks".to_string(),
            format!("app::{name}"),
            None,
        );
        let ctx = SessionContext::new();
        let plan = provider
            .insert_into(&ctx.state(), input, InsertOp::Append)
            .await
            .unwrap();
        datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap();
        requests.assert_async().await;
        sealed_tokens(&CheckpointEpoch(epoch), name)
    }

    /// Sends an insert and then an update of one key as two batches that are
    /// both ready, to a destination that answers 503 to the first attempt of
    /// the insert. Returns the bodies in the order the destination accepted them.
    async fn accepted_bodies(payload_format: Option<PayloadFormat>) -> Vec<String> {
        let accepted = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = accepted.clone();
        let insert_refused = std::sync::atomic::AtomicBool::new(false);
        let mut server = mockito::Server::new_async().await;
        server
            .mock("POST", "/")
            .with_status_code_from_request(move |request| {
                let body = request.utf8_lossy_body().unwrap().to_string();
                let first_insert = body.contains("created")
                    && !insert_refused.swap(true, std::sync::atomic::Ordering::SeqCst);
                if first_insert {
                    return 503;
                }
                seen.lock().unwrap().push(body);
                200
            })
            .create_async()
            .await;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("state", DataType::Utf8, false),
            Field::new("_gs_op", DataType::Utf8, false),
        ]));
        let batch = |state: &str, op: &str| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![1i64])),
                    Arc::new(StringArray::from(vec![state])),
                    Arc::new(StringArray::from(vec![op])),
                ],
            )
            .unwrap()
        };
        let ready = futures::stream::iter([Ok(batch("created", "i")), Ok(batch("changed", "u"))]);
        let sink = HttpSink::new(
            schema.clone(),
            ExternalHttpHandlerConfig {
                trigger_max_count: 100,
                operator_timeout_sec: 5,
                buffer_size: 25,
                block_private_destinations: false,
                allowed_private_hosts: Vec::new(),
            },
            server.url(),
            None,
            Some(true),
            Some(0),
            payload_format,
            None,
            false,
            None,
            "rows".to_string(),
            "app::webhook_order".to_string(),
        )
        .unwrap();
        let input = Box::pin(RecordBatchStreamAdapter::new(schema, ready));
        sink.write_all(input, &SessionContext::new().task_ctx())
            .await
            .unwrap();
        accepted.lock().unwrap().clone()
    }

    /// A Mirror webhook sink sent one request at a time, so a receiver saw the
    /// changes of a key in order even when a request was sent again.
    #[tokio::test(flavor = "multi_thread")]
    async fn mirror_payload_sends_the_batches_of_a_key_in_order() {
        assert_eq!(
            accepted_bodies(Some(PayloadFormat::Mirror)).await,
            vec![
                r#"{"id":1,"state":"created"}"#,
                r#"{"id":1,"state":"changed"}"#,
            ]
        );
    }

    /// The default sends ready batches together: the update passes the insert
    /// that is sent again.
    #[tokio::test(flavor = "multi_thread")]
    async fn default_payload_sends_ready_batches_together() {
        assert_eq!(
            accepted_bodies(None).await,
            vec![
                r#"{"id":1,"state":"changed","_gs_op":"u"}"#,
                r#"{"id":1,"state":"created","_gs_op":"i"}"#,
            ]
        );
    }

    /// A webhook skipping errors acks an epoch whose request the destination
    /// refused, so that ack records no delivery; a webhook that only acks
    /// accepted requests records its rows' delivery.
    #[tokio::test(flavor = "multi_thread")]
    async fn webhook_records_delivery_only_when_its_ack_means_accepted() {
        assert_eq!(
            tokens_sealed_for_ack("webhook_skipping_errors", Some(true), 400, 9_200_001).await,
            None
        );
        assert_eq!(
            tokens_sealed_for_ack("webhook_accepting", None, 200, 9_200_002).await,
            Some(Tokens::from([("app::blocks".to_string(), 1_000)]))
        );
    }
}
