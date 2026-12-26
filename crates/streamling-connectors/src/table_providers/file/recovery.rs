//! Checkpointed file readers share a barrier at every batch boundary.
//! A cursor counts source rows, independent of the reader's batch size.
use super::checkpoint::{CheckpointInbox, send_checkpoint_messages};
use super::reader::{PartitionReader, ReadPlan, RoundOutcome};
use super::{build_output_batch, to_df_err};
use datafusion::arrow::array::RecordBatch;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use futures::StreamExt;
use std::time::Duration;
use streamling_core::checkpoints::checkpoint_management::{
    CheckpointControl, CheckpointMessage, DEFAULT_CHECKPOINT_TIMEOUT_SEC, now_ms,
};
use streamling_core::table::in_memory::recovery::postgres::PipelineRecovery;
use tokio::sync::mpsc::Sender;

fn recovery_file(file: &PartitionedFile) -> (String, String) {
    let meta = &file.object_meta;
    let stamp = serde_json::json!([meta.size, meta.last_modified, meta.e_tag, meta.version]);
    (meta.location.to_string(), stamp.to_string())
}

pub(super) async fn remaining_files(
    recovery: &PipelineRecovery,
    listed: Vec<PartitionedFile>,
) -> DataFusionResult<Vec<PartitionedFile>> {
    recovery
        .validate_listing(
            &listed
                .iter()
                .map(|file| file.object_meta.location.as_ref())
                .collect(),
        )
        .map_err(to_df_err)?;
    let mut remaining = Vec::new();
    let mut files = listed.into_iter().peekable();
    while files.peek().is_some() {
        let page: Vec<_> = files.by_ref().take(128).collect();
        let identities = page.iter().map(recovery_file).collect::<Vec<_>>();
        let covered = recovery
            .covered_files(&identities)
            .await
            .map_err(to_df_err)?;
        for (file, identity) in page.into_iter().zip(identities) {
            recovery.resume_at(&identity).map_err(to_df_err)?;
            if !covered.contains(&identity.0) {
                remaining.push(file);
            }
        }
    }
    Ok(remaining)
}

pub(super) async fn read_partition(
    mut plan: impl ReadPlan,
    reader: PartitionReader,
    inbox: CheckpointInbox,
    control: &CheckpointControl,
    tx: &Sender<DataFusionResult<RecordBatch>>,
    finish: impl FnOnce() -> bool + Send,
) -> DataFusionResult<()> {
    let recovery = control
        .recovery()
        .expect("checkpoint reader requires recovery");
    if reader.limit.is_some() || reader.num_records_before_stop.is_some() {
        return Err(DataFusionError::Plan(
            "row limits cannot terminate a checkpointed scan".into(),
        ));
    }
    let shutdown = streamling_core::shutdown::subscribe();
    let mut delivered = None;
    struct Cursor {
        identity: (String, String),
        files: Vec<PartitionedFile>,
        consumed: usize,
        stream: datafusion::physical_plan::SendableRecordBatchStream,
        skip: usize,
    }
    let mut current: Option<Cursor> = None;
    loop {
        let mut messages = inbox.receive();
        let stopped = messages
            .iter()
            .any(|m| matches!(m, CheckpointMessage::SourceComplete(_)))
            || reader.stop_requested(&shutdown);
        messages.retain(|m| {
            matches!(
                m,
                CheckpointMessage::Finalizer(_) | CheckpointMessage::SourceComplete(_)
            )
        });
        let marker = control.pending_marker(delivered.as_ref());
        if (stopped || marker.is_some())
            && let Some(cursor) = &current
        {
            recovery
                .file_prefix(&cursor.identity, cursor.consumed)
                .map_err(to_df_err)?;
        }
        if let Some((epoch, created_at_ms)) = &marker {
            messages.push(CheckpointMessage::Marker {
                epoch: epoch.clone(),
                created_at_ms: *created_at_ms,
            });
            delivered = Some(epoch.clone());
        }
        if !send_checkpoint_messages(tx, &reader.output_schema, messages).await {
            return Err(datafusion::error::DataFusionError::Execution(
                "downstream closed before recovery marker".into(),
            ));
        }
        if let Some((epoch, _)) = marker {
            tokio::time::timeout(
                Duration::from_secs(DEFAULT_CHECKPOINT_TIMEOUT_SEC),
                recovery.wait(epoch.0),
            )
            .await
            .map_err(to_df_err)?
            .map_err(to_df_err)?;
        }

        if stopped {
            break;
        }
        if recovery.under_pressure() {
            // Give the coordinator time to publish its marker without
            // admitting another batch or parking behind the marker itself.
            tokio::time::sleep(Duration::from_millis(1)).await;
            continue;
        }
        if current.is_none() {
            match plan.next_round().await? {
                RoundOutcome::Exhausted => break,
                RoundOutcome::Idle { until } => {
                    // Idle continuous partitions must still contribute markers.
                    tokio::time::sleep_until(
                        until.min(tokio::time::Instant::now() + Duration::from_millis(50)),
                    )
                    .await;
                    continue;
                }
                RoundOutcome::Files(files) => {
                    let [file] = files.as_slice() else {
                        return Err(DataFusionError::Execution(
                            "expected one file per recovery cursor".into(),
                        ));
                    };
                    let identity = recovery_file(file);
                    let resume = recovery.resume_at(&identity).map_err(to_df_err)?;
                    let stream = reader.open_round(files.clone(), None)?;
                    current = Some(Cursor {
                        identity,
                        files,
                        consumed: resume,
                        stream,
                        skip: resume,
                    });
                }
            }
        }
        let Cursor {
            consumed,
            stream,
            skip,
            ..
        } = current.as_mut().expect("open reader");
        let Some(batch) = stream.next().await else {
            if *skip != 0 {
                return Err(DataFusionError::Execution(
                    "checkpoint offset past end of file".into(),
                ));
            }
            let Cursor {
                identity, files, ..
            } = current.take().expect("finished reader");
            recovery.file_emitted(identity);
            plan.recovery_advance(&files);
            continue;
        };
        let batch = batch?;
        if *skip >= batch.num_rows() {
            *skip -= batch.num_rows();
            continue;
        }
        let batch = if *skip > 0 {
            let offset = std::mem::take(skip);
            batch.slice(offset, batch.num_rows() - offset)
        } else {
            batch
        };
        let batch = build_output_batch(batch, &reader.projection.columns, &reader.output_schema)?;
        let rows = batch.num_rows();
        tx.send(Ok(batch)).await.map_err(|_| {
            DataFusionError::Execution("downstream closed within a recovery file".into())
        })?;
        *consumed += rows;
    }
    if finish() {
        let epoch = control.begin_terminal_checkpoint();
        if !send_checkpoint_messages(
            tx,
            &reader.output_schema,
            vec![CheckpointMessage::Marker {
                epoch: epoch.clone(),
                created_at_ms: now_ms(),
            }],
        )
        .await
        {
            return Err(datafusion::error::DataFusionError::Execution(
                "downstream closed before terminal recovery marker".into(),
            ));
        }
        tokio::time::timeout(
            Duration::from_secs(DEFAULT_CHECKPOINT_TIMEOUT_SEC),
            recovery.wait(epoch.0),
        )
        .await
        .map_err(to_df_err)?
        .map_err(to_df_err)?;
        send_checkpoint_messages(
            tx,
            &reader.output_schema,
            vec![CheckpointMessage::Finalizer(epoch)],
        )
        .await;
    }
    Ok(())
}
