//! Physical operators, plus the checkpoint-marker plumbing they share.
//!
//! Streamling's checkpoint markers ride on RecordBatch *schema metadata*, which
//! stock DataFusion operators rebuild away.

pub mod broadcast;
pub mod checkpointable;
pub mod coalesce;
pub mod external_handlers;
pub mod filter;
pub mod inspect;
pub mod parallel_sink;
pub mod pg_aggregation;
pub mod planner;
pub mod projection;
pub mod rebatch;
pub mod repartition;
pub mod scan_sharing;
pub mod table_output;
pub mod unnest;
pub mod wasm_runner;
pub mod wrapping;

use crate::checkpoints::checkpoint_management::{
    CheckpointEpoch, CheckpointMessage, LastDelivered, MarkerAligner,
    enrich_batch_metadata_with_checkpoints, extract_checkpoint_messages, last_marker_epoch,
    strip_checkpoint_messages,
};
use crate::telemetry::task_wait::TaskWaitMeter;
use arrow::record_batch::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use datafusion::error::Result;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::{
    RecordBatchReceiverStreamBuilder, RecordBatchStreamAdapter,
};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream, execute_input_stream};
use futures::StreamExt;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::debug;

/// Operators that bound `CheckpointableExec` subtree metric aggregation.
///
/// DataFusion's `ExecutionPlan` has no local hook for this, so the walk still
/// downcasts a closed set; each type opts in here so "always bound" vs
/// source-owned lives on the operator, not as ad-hoc checks in the walk.
pub(crate) trait TopologyBoundary {
    /// `true` always bounds the walk; filter/projection return `source_owned`.
    fn bounds_metric_aggregation(&self) -> bool;
}

/// Returns `schema` with `messages` merged into its metadata.
pub(crate) fn schema_with_messages(
    schema: &SchemaRef,
    messages: &[CheckpointMessage],
) -> SchemaRef {
    let mut metadata: HashMap<String, String> = schema.metadata().clone();
    enrich_batch_metadata_with_checkpoints(&mut metadata, messages);
    Arc::new(Schema::new_with_metadata(schema.fields().clone(), metadata))
}

/// A zero-row batch whose only payload is `messages`.
///
/// Released markers travel on their own batch rather than riding the data batch
/// they arrived with, because alignment can release an epoch at a moment when no
/// data is being forwarded (e.g. when the last live input delivers its copy, or
/// when an input ends).
pub(crate) fn marker_only_batch(schema: &SchemaRef, messages: &[CheckpointMessage]) -> RecordBatch {
    RecordBatch::new_empty(schema_with_messages(schema, messages))
}

/// The last checkpoint epoch whose marker a write stream handed its sink. Once
/// the sink's write succeeded, it has flushed every epoch up to this one, which
/// is what the sink's ack gate needs to know when the stream finishes.
#[derive(Clone, Debug, Default)]
pub(crate) struct LastMarker(Arc<Mutex<Option<CheckpointEpoch>>>);

impl LastMarker {
    /// Wraps `data` so that every marker it carries is recorded as it is read.
    pub(crate) fn track(&self, data: SendableRecordBatchStream) -> SendableRecordBatchStream {
        let last = self.clone();
        let schema = data.schema();
        let tracked = data.inspect(move |batch| {
            if let Ok(batch) = batch
                && let Some(epoch) =
                    last_marker_epoch(&extract_checkpoint_messages(batch.schema().metadata()))
            {
                let mut recorded = last.0.lock();
                *recorded = recorded.clone().max(Some(epoch));
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, tracked))
    }

    pub(crate) fn epoch(&self) -> Option<CheckpointEpoch> {
        self.0.lock().clone()
    }
}

/// Spawns a task on `builder` that forwards one input partition into the
/// builder's output channel, re-attaching each batch's checkpoint-marker
/// metadata onto the output schema. `label` identifies the forwarding operator
/// in debug logs (e.g. a sql transform's reference name).
pub(crate) fn spawn_marker_preserving_forwarder(
    builder: &mut RecordBatchReceiverStreamBuilder,
    input: &Arc<dyn ExecutionPlan>,
    input_partition: usize,
    output_schema: &SchemaRef,
    context: &Arc<TaskContext>,
    label: String,
) -> Result<()> {
    let data = execute_input_stream(
        Arc::clone(input),
        Arc::clone(output_schema),
        input_partition,
        Arc::clone(context),
    )?;
    let mut stream = TaskWaitMeter::mark_subtree_polls(context, data);
    let tx = builder.tx();
    let output_schema = Arc::clone(output_schema);

    builder.spawn(async move {
        while let Some(batch) = stream.next().await {
            match batch {
                Ok(batch) => {
                    let schema = batch.schema();
                    let output_batch = if extract_checkpoint_messages(schema.metadata()).is_empty()
                    {
                        batch
                    } else {
                        // The output schema's metadata, and the batch's own: its checkpoint
                        // messages, delivery tokens and table marks.
                        let mut metadata = output_schema.metadata().clone();
                        metadata.extend(schema.metadata().clone());
                        let fields = output_schema.fields().clone();
                        RecordBatch::try_new(
                            Arc::new(Schema::new_with_metadata(fields, metadata)),
                            batch.columns().to_vec(),
                        )
                        .unwrap_or(batch)
                    };

                    // Forward the batch to the output stream
                    if tx.send(Ok(output_batch)).await.is_err() {
                        // The receiver was dropped, stop processing
                        break;
                    }
                }
                Err(e) => {
                    debug!(
                        "{} [partition {}]: error from input stream, stream will terminate: {}",
                        label, input_partition, e
                    );
                    let _ = tx.send(Err(e)).await;
                    break;
                }
            }
        }

        Ok(())
    });

    Ok(())
}

/// Like [`spawn_marker_preserving_forwarder`], but for merge points: several
/// forwarders share one `aligner`, so a checkpoint marker is emitted downstream
/// only once every live input has delivered its copy.
///
/// Data is never held back — only the marker is delayed — so at-least-once
/// delivery is preserved and the downstream sink flushes at least all pre-marker
/// data before acking.
pub(crate) fn spawn_aligning_forwarder(
    builder: &mut RecordBatchReceiverStreamBuilder,
    input: &Arc<dyn ExecutionPlan>,
    input_partition: usize,
    output_schema: &SchemaRef,
    context: &Arc<TaskContext>,
    label: String,
    aligner: Arc<Mutex<MarkerAligner>>,
) -> Result<()> {
    let data = execute_input_stream(
        Arc::clone(input),
        Arc::clone(output_schema),
        input_partition,
        Arc::clone(context),
    )?;
    let tx = builder.tx();
    let output_schema = Arc::clone(output_schema);

    builder.spawn(async move {
        let mut stream = data;
        let mut last_delivered = LastDelivered::default();

        while let Some(batch) = stream.next().await {
            match batch {
                Ok(batch) => {
                    let messages = extract_checkpoint_messages(batch.schema().metadata());
                    if messages.is_empty() {
                        if tx.send(Ok(batch)).await.is_err() {
                            return Ok(());
                        }
                        continue;
                    }
                    // Forward the rows without their markers, then let the
                    // aligner decide whether this copy completes the epoch.
                    if tx
                        .send(Ok(strip_checkpoint_messages(&batch)))
                        .await
                        .is_err()
                    {
                        return Ok(());
                    }
                    last_delivered.add(&messages);
                    let released = aligner.lock().observe(messages);
                    if !released.is_empty()
                        && tx
                            .send(Ok(marker_only_batch(&output_schema, &released)))
                            .await
                            .is_err()
                    {
                        return Ok(());
                    }
                }
                Err(e) => {
                    debug!(
                        "{} [partition {}]: error from input stream, stream will terminate: {}",
                        label, input_partition, e
                    );
                    let _ = tx.send(Err(e)).await;
                    return Ok(());
                }
            }
        }

        // This input will never deliver another marker; release any epoch that
        // was only waiting on it.
        let released = aligner.lock().input_done(last_delivered);
        if !released.is_empty() {
            let _ = tx
                .send(Ok(marker_only_batch(&output_schema, &released)))
                .await;
        }

        Ok(())
    });

    Ok(())
}
