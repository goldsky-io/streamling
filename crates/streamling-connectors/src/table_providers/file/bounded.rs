//! Bounded mode: the shared file queue, per-file progress, and the terminal
//! checkpoint that closes the source.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::error::Result as DataFusionResult;
use serde_derive::{Deserialize, Serialize};
use tokio::sync::mpsc::Sender;
use tracing::info;

use streamling_core::checkpoints::checkpoint_management::{CheckpointControl, CheckpointEpoch};
use streamling_core::checkpoints::sources::LivePartition;
use streamling_state::StateKey;

use super::checkpoint::{CheckpointInbox, send_checkpoint_messages};
use super::progress::{FileKey, PartialFile, Progress, ProgressTracker};
use super::reader::{PartitionReader, ReadEnd, ReadPlan, RoundOutcome, ended_clean, read_rounds};

/// Persisted progress for the bounded file source: the files already emitted
/// under a finalized checkpoint, as path ranges coalesced over the listing. A gap
/// between ranges is a file that was in flight, or emitted after its partition's
/// last finalized marker, and is re-read on restart.
///
/// A file uploaded after the job starts that sorts inside a completed range is
/// never read. That is correct for bounded mode, whose file set is conceptually
/// snapshotted when the job starts.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct BoundedProgress {
    pub completed: Vec<PathRange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub partial: Vec<PartialFile>,
}

impl BoundedProgress {
    pub(super) fn covers(&self, path: &str) -> bool {
        self.completed.iter().any(|range| range.contains(path))
    }
}

/// An inclusive range of object paths, compared as strings — the order the
/// listing is sorted in.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct PathRange {
    pub first: String,
    pub last: String,
}

impl PathRange {
    fn contains(&self, path: &str) -> bool {
        self.first.as_str() <= path && path <= self.last.as_str()
    }
}

/// Separate from [`watermark_state_key`], so switching a source's mode can never
/// half-read one state format as the other.
pub(super) fn bounded_progress_state_key(reference_name: &str) -> StateKey {
    StateKey::from(format!("{reference_name}:bounded_progress"))
}

/// Sorts `ranges` and merges the ones that overlap or have no path of the sorted
/// `listing` between them, so persisted progress stays a handful of ranges no
/// matter how many runs and partitions produced it.
fn coalesce_ranges(mut ranges: Vec<PathRange>, listing: &[String]) -> Vec<PathRange> {
    ranges.sort_by(|a, b| a.first.cmp(&b.first));
    let mut coalesced: Vec<PathRange> = Vec::with_capacity(ranges.len());
    for range in ranges {
        match coalesced.last_mut() {
            Some(previous)
                if range.first <= previous.last
                    || !lists_path_between(listing, &previous.last, &range.first) =>
            {
                if range.last > previous.last {
                    previous.last = range.last;
                }
            }
            _ => coalesced.push(range),
        }
    }
    coalesced
}

/// Whether the sorted `listing` holds a path strictly between `low` and `high`.
fn lists_path_between(listing: &[String], low: &str, high: &str) -> bool {
    let after_low = listing.partition_point(|path| path.as_str() <= low);
    listing
        .get(after_low)
        .is_some_and(|path| path.as_str() < high)
}

/// One bounded partition's reader of the scan's shared file queue. As with
/// DataFusion's `SharedWorkSource`, whichever partition finishes a file first
/// takes the next unopened one, so skewed file sizes don't leave partitions idle.
/// A round is one file, so a round boundary is a file boundary and progress needs
/// no row-to-file attribution.
pub(super) struct BoundedPlan {
    pub(super) partition: usize,
    pub(super) queue: Arc<Mutex<VecDeque<PartitionedFile>>>,
    pub(super) tracker: Arc<ProgressTracker<RangeProgress>>,
}

#[async_trait]
impl ReadPlan for BoundedPlan {
    async fn next_round(&mut self) -> DataFusionResult<RoundOutcome> {
        let next = self
            .queue
            .lock()
            .expect("bounded file queue mutex poisoned")
            .pop_front();
        Ok(match next {
            Some(file) => RoundOutcome::Files(vec![file]),
            None => RoundOutcome::Exhausted,
        })
    }

    fn advance(&mut self, round: &[PartitionedFile]) {
        for file in round {
            self.tracker.advance(self.partition, FileKey::from(file));
        }
    }

    fn open(&mut self, file: &PartitionedFile) -> u64 {
        self.tracker.open(self.partition, FileKey::from(file))
    }

    fn emitted(&mut self, rows: usize) {
        self.tracker.emitted(self.partition, rows);
    }

    fn snapshot(&mut self, epoch: &CheckpointEpoch) {
        self.tracker.snapshot(self.partition, epoch);
    }

    async fn persist(&mut self, epoch: &CheckpointEpoch) -> DataFusionResult<()> {
        self.tracker.persist(epoch).await
    }
}

/// Bounded progress: the completed files as path ranges, coalesced over the
/// listing.
pub(super) struct RangeProgress {
    /// Every path listed at scan time, sorted, so ranges adjacent in the
    /// listing coalesce.
    listing: Vec<String>,
    progress: BoundedProgress,
}

impl RangeProgress {
    pub(super) fn new(listing: Vec<String>, persisted: BoundedProgress) -> Self {
        Self {
            listing,
            progress: persisted,
        }
    }
}

impl Progress for RangeProgress {
    type Persisted = BoundedProgress;

    fn partial(&mut self) -> &mut Vec<PartialFile> {
        &mut self.progress.partial
    }

    fn commit(&mut self, files: Vec<FileKey>) -> BoundedProgress {
        let mut completed = std::mem::take(&mut self.progress.completed);
        completed.extend(files.into_iter().map(|file| PathRange {
            first: file.path.clone(),
            last: file.path,
        }));
        self.progress.completed = coalesce_ranges(completed, &self.listing);
        self.progress.clone()
    }
}

/// Runs one bounded partition to the end of its stream. After the read loop, the
/// last partition stays until a checkpoint covers every file and the progress is
/// persisted. The others flush the checkpoint messages that arrived after their
/// last batch.
pub(super) async fn read_bounded_partition(
    mut plan: BoundedPlan,
    mut reader: PartitionReader,
    mut inbox: CheckpointInbox,
    checkpoint_control: Option<CheckpointControl>,
    live: Option<Arc<LivePartition>>,
    tx: Sender<DataFusionResult<RecordBatch>>,
) -> DataFusionResult<()> {
    let end = read_rounds(&mut plan, &mut reader, &mut inbox, &tx).await;
    let is_last = plan.tracker.finish(plan.partition, ended_clean(&end));
    let end = end?;
    if end == ReadEnd::Disconnected {
        return Ok(());
    }
    // Every partition stopped by shutdown sends the terminal marker, because the
    // aligners wait for a copy of it per live stream.
    let control = checkpoint_control.filter(|_| end == ReadEnd::Stopped || is_last);
    let Some(control) = control else {
        inbox.drain(&mut plan).await?;
        let messages = std::mem::take(&mut inbox.buffer);
        reader
            .task_wait
            .send(send_checkpoint_messages(
                &tx,
                &reader.output_schema,
                messages,
            ))
            .await;
        return Ok(());
    };
    let mut last = control.last_checkpoint(
        &reader.reference_name,
        live,
        inbox.receiver(),
        std::mem::take(&mut inbox.buffer),
    );
    // A wait on the sinks is neither input, work, nor a send.
    while let Some(epoch) = reader
        .task_wait
        .untimed(last.finalized(&tx, &reader.output_schema))
        .await
    {
        plan.tracker.persist(&epoch).await?;
        if last.covers_end() {
            info!(
                "File source '{}': read to the end; epoch {} finalized; progress persisted",
                reader.reference_name, epoch.0
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table_providers::file::provider::{ExecMode, FileSourceExec};
    use crate::table_providers::file::test_support::*;
    use datafusion::datasource::TableProvider;
    use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
    use futures::StreamExt;
    use streamling_core::checkpoints::checkpoint_management::{
        CheckpointCoordinator, CheckpointMessage, extract_checkpoint_messages, now_ms,
    };

    fn tracker_of(plan: &Arc<dyn ExecutionPlan>) -> Arc<ProgressTracker<RangeProgress>> {
        let exec = plan
            .downcast_ref::<FileSourceExec>()
            .expect("a file source plan");
        match &exec.mode {
            ExecMode::Bounded { tracker, .. } => tracker.clone(),
            ExecMode::Continuous { .. } => panic!("expected a bounded plan"),
        }
    }

    fn range(first: &str, last: &str) -> PathRange {
        PathRange {
            first: first.to_string(),
            last: last.to_string(),
        }
    }

    fn file(path: &str) -> FileKey {
        FileKey {
            last_modified_ms: 0,
            path: path.to_string(),
        }
    }

    #[test]
    fn coalesce_ranges_merges_only_ranges_adjacent_in_the_listing() {
        let listing = |paths: &[&str]| {
            paths
                .iter()
                .map(|path| path.to_string())
                .collect::<Vec<_>>()
        };

        // `b` sits between the ranges, so they stay apart.
        assert_eq!(
            coalesce_ranges(
                vec![range("c", "c"), range("a", "a")],
                &listing(&["a", "b", "c"])
            ),
            vec![range("a", "a"), range("c", "c")]
        );
        // Nothing listed between them (`b` was deleted): they merge.
        assert_eq!(
            coalesce_ranges(
                vec![range("c", "d"), range("a", "a")],
                &listing(&["a", "c", "d"])
            ),
            vec![range("a", "d")]
        );
        // Overlapping ranges merge whatever the listing holds.
        assert_eq!(
            coalesce_ranges(
                vec![range("a", "c"), range("b", "b")],
                &listing(&["a", "b", "c"])
            ),
            vec![range("a", "c")]
        );
    }

    #[tokio::test]
    async fn bounded_progress_tracker_persists_the_files_emitted_before_each_marker() {
        let state_backend = bounded_backend("tracker");
        let key = bounded_progress_state_key("tracker_src");
        let listing = ["a", "b", "c", "d", "e", "f"].map(String::from).to_vec();
        let tracker = ProgressTracker::new(
            state_backend.clone(),
            key.clone(),
            RangeProgress::new(listing, BoundedProgress::default()),
            2,
        );
        let persisted = || async {
            state_backend
                .get(key.clone())
                .await
                .unwrap()
                .unwrap_or_default()
                .completed
        };

        // The partitions take files from one queue, so their files interleave.
        tracker.advance(0, file("a"));
        tracker.snapshot(0, &CheckpointEpoch(1));
        // Emitted after partition 0's marker copy: must not count toward epoch 1.
        tracker.advance(0, file("c"));
        tracker.advance(1, file("b"));
        tracker.snapshot(1, &CheckpointEpoch(1));
        assert!(persisted().await.is_empty(), "a marker persists nothing");

        tracker.persist(&CheckpointEpoch(1)).await.unwrap();
        assert_eq!(persisted().await, vec![range("a", "b")]);

        // Partition 1 finishes `e` while `d` is still in flight on partition 0.
        tracker.advance(1, file("e"));
        tracker.snapshot(0, &CheckpointEpoch(2));
        tracker.snapshot(1, &CheckpointEpoch(2));
        tracker.persist(&CheckpointEpoch(2)).await.unwrap();
        assert_eq!(
            persisted().await,
            vec![range("a", "c"), range("e", "e")],
            "the file in flight stays a gap"
        );

        // Partition 0 finishes `d` and its stream ends.
        tracker.advance(0, file("d"));
        assert!(!tracker.finish(0, true), "partition 1 is still reading");
        tracker.advance(1, file("f"));

        // Duplicate and older finalizers are no-ops, even though partition 0 has
        // since ended with `d` emitted.
        tracker.persist(&CheckpointEpoch(2)).await.unwrap();
        tracker.persist(&CheckpointEpoch(1)).await.unwrap();
        assert_eq!(persisted().await, vec![range("a", "c"), range("e", "e")]);

        // Partition 0 ended without seeing epoch 3's marker, so every file it
        // emitted counts, and the gap closes.
        tracker.snapshot(1, &CheckpointEpoch(3));
        tracker.persist(&CheckpointEpoch(3)).await.unwrap();
        assert_eq!(persisted().await, vec![range("a", "f")]);

        // Only the partition that takes the live count to zero is the last one.
        assert!(
            tracker.finish(1, true),
            "the last partition to finish is the last"
        );
    }

    /// The bounded source splits its files across the session's target partitions
    /// and keeps them as separate output partitions, which stay parallel through
    /// transforms and into `ParallelSinkExec`'s concurrent per-partition writes.
    #[tokio::test]
    async fn bounded_source_splits_files_across_partitions() {
        let dir = temp_dir_with("bounded", &csv_files(3));
        let (session_manager, provider) =
            bounded_provider(&dir, "bounded_src", None, bounded_backend("split"), None).await;

        let state = session_manager.session_state();
        let plan = provider.scan(&state, None, &[], None).await.unwrap();
        let expected_partitions = state.config().target_partitions().min(3);
        assert_eq!(
            plan.output_partitioning().partition_count(),
            expected_partitions,
            "the bounded source must spread its files across the target partitions"
        );

        let batches = collect_partitions(&plan, &session_manager).await;
        let _ = std::fs::remove_dir_all(&dir);
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(
            rows, 9,
            "every row must arrive exactly once across partitions"
        );
    }

    /// On resume, files covered by persisted ranges are dropped before the split;
    /// a listing they fully cover plans one empty partition that just ends.
    #[tokio::test]
    async fn bounded_scan_skips_files_covered_by_persisted_progress() {
        let dir = temp_dir_with("bounded_resume", &csv_files(4));
        let state_backend = bounded_backend("resume");
        let (session_manager, provider) =
            bounded_provider(&dir, "resume_src", Some(4), state_backend.clone(), None).await;
        let prefix = provider.discovery.table_url.prefix().clone();
        let path_of = |file: &str| prefix.clone().join(file).as_ref().to_string();
        let key = bounded_progress_state_key("resume_src");

        state_backend
            .put(
                key.clone(),
                BoundedProgress {
                    completed: vec![range(&path_of("0.csv"), &path_of("1.csv"))],
                    partial: Vec::new(),
                },
            )
            .await
            .unwrap();
        let plan = provider
            .scan(&session_manager.session_state(), None, &[], None)
            .await
            .unwrap();
        assert_eq!(
            plan.output_partitioning().partition_count(),
            2,
            "only the two uncovered files are planned"
        );
        let mut ids = int64_values(&collect_partitions(&plan, &session_manager).await, "id");
        ids.sort_unstable();
        assert_eq!(ids, vec![20, 21, 22, 30, 31, 32]);

        state_backend
            .put(
                key,
                BoundedProgress {
                    completed: vec![range(&path_of("0.csv"), &path_of("3.csv"))],
                    partial: Vec::new(),
                },
            )
            .await
            .unwrap();
        let plan = provider
            .scan(&session_manager.session_state(), None, &[], None)
            .await
            .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(plan.output_partitioning().partition_count(), 1);
        let rows: usize = collect_partitions(&plan, &session_manager)
            .await
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(rows, 0, "a fully covered listing reads nothing");
    }

    #[tokio::test]
    async fn bounded_progress_advances_only_after_a_file_is_fully_emitted() {
        let dir = temp_dir_with("bounded_advance", &csv_files(2));
        let rows =
            |batches: Vec<RecordBatch>| batches.iter().map(RecordBatch::num_rows).sum::<usize>();

        // A one-row record limit stops the partition right after the first file's
        // only batch, before that file's stream reports its end.
        let (session_manager, provider) = bounded_provider(
            &dir,
            "advance_src",
            Some(1),
            bounded_backend("advance"),
            Some(1),
        )
        .await;
        let plan = provider
            .scan(&session_manager.session_state(), None, &[], None)
            .await
            .unwrap();
        assert_eq!(rows(collect_partitions(&plan, &session_manager).await), 3);
        assert!(
            tracker_of(&plan).pending(0).is_empty(),
            "a file whose stream never ended must not count as emitted"
        );

        let (session_manager, provider) = bounded_provider(
            &dir,
            "advance_src",
            Some(1),
            bounded_backend("advance"),
            None,
        )
        .await;
        let plan = provider
            .scan(&session_manager.session_state(), None, &[], Some(2))
            .await
            .unwrap();
        assert_eq!(rows(collect_partitions(&plan, &session_manager).await), 2);
        assert!(
            tracker_of(&plan).pending(0).is_empty(),
            "a file the scan limit truncated must not count as emitted"
        );

        let plan = provider
            .scan(&session_manager.session_state(), None, &[], None)
            .await
            .unwrap();
        assert_eq!(rows(collect_partitions(&plan, &session_manager).await), 6);
        let prefix = provider.discovery.table_url.prefix().clone();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(
            tracker_of(&plan)
                .pending(0)
                .into_iter()
                .map(|file| file.path)
                .collect::<Vec<_>>(),
            vec![
                prefix.clone().join("0.csv").as_ref().to_string(),
                prefix.clone().join("1.csv").as_ref().to_string(),
            ],
            "reading to EOF records every file as emitted"
        );
    }

    /// A partition drains the coordinator between batches while it reads, so a
    /// marker rides the next batch and its `Finalizer` persists the files
    /// emitted before it — without waiting for the whole read to finish.
    ///
    /// The inbox is subscribed to a private channel: the coordinator channel is
    /// process-wide, so a marker sent on it would reach every other test's
    /// source running in the same binary.
    #[tokio::test]
    async fn bounded_partition_carries_markers_and_persists_while_reading() {
        const CHANNEL: &str = "file_source_marker_during_read_test";

        // Many more files than the stream's buffer holds, so the partition is still
        // reading when the marker and then the finalizer arrive.
        let dir = temp_dir_with("marker_during_read", &csv_files(60));
        let state_backend = bounded_backend("marker_during_read");
        let (session_manager, provider) =
            bounded_provider(&dir, "marker_src", Some(1), state_backend.clone(), None).await;
        let plan = provider
            .scan(&session_manager.session_state(), None, &[], None)
            .await
            .unwrap();
        let exec = plan
            .downcast_ref::<FileSourceExec>()
            .expect("a file source plan");

        let inbox = CheckpointInbox::subscribe_to(CHANNEL);
        let mut stream = exec
            .execute_with_inbox(0, session_manager.session_context().task_ctx(), inbox)
            .unwrap();

        // Two batches in, the first file has been read to its end and counted, so
        // a marker arriving now has progress to cover.
        for _ in 0..2 {
            stream.next().await.expect("a batch").unwrap();
        }
        streamling_core::checkpoints::channels::send(
            CHANNEL,
            CheckpointMessage::Marker {
                epoch: CheckpointEpoch(1),
                created_at_ms: now_ms(),
            },
        )
        .unwrap();

        let mut carried_marker = false;
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            if matches!(
                extract_checkpoint_messages(batch.schema().metadata()).as_slice(),
                [CheckpointMessage::Marker { epoch, .. }] if epoch.0 == 1
            ) {
                carried_marker = true;
                break;
            }
        }
        assert!(
            carried_marker,
            "a batch emitted after the marker must carry it downstream"
        );

        // Finalizing mid-read must persist what the marker covered, rather than
        // waiting for the source to reach the end of its queue.
        streamling_core::checkpoints::channels::send(
            CHANNEL,
            CheckpointMessage::Finalizer(CheckpointEpoch(1)),
        )
        .unwrap();
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }

        let prefix = provider.discovery.table_url.prefix().clone();
        let _ = std::fs::remove_dir_all(&dir);
        let persisted = state_backend
            .get(bounded_progress_state_key("marker_src"))
            .await
            .unwrap()
            .expect("the finalized epoch must persist progress");
        assert!(
            persisted.covers(prefix.clone().join("0.csv").as_ref()),
            "progress must cover the file emitted before the marker; got {persisted:?}"
        );
    }

    /// A `postgres_aggregate` sink adds up what it gets, so a restart must not
    /// send the first rows of an unfinished file again.
    #[tokio::test]
    async fn a_source_that_counts_rows_restarts_behind_the_marker_within_a_file() {
        const CHANNEL: &str = "file_source_counts_rows_test";
        const ROWS: i64 = 200_000;
        let name = "counts_rows";
        let rows = (0..ROWS).map(|id| format!("{id},a\n")).collect::<String>();
        let dir = temp_dir_with(name, &[("0.csv".to_string(), format!("id,name\n{rows}"))]);
        let state_backend = bounded_backend(name);
        let open = async || {
            let (session_manager, mut provider) =
                bounded_provider(&dir, name, None, state_backend.clone(), None).await;
            Arc::get_mut(&mut provider).unwrap().counts_rows = true;
            let state = session_manager.session_state();
            let plan = provider.scan(&state, None, &[], None).await.unwrap();
            let inbox = CheckpointInbox::subscribe_to(CHANNEL);
            plan.downcast_ref::<FileSourceExec>()
                .expect("a file source plan")
                .execute_with_inbox(0, session_manager.session_context().task_ctx(), inbox)
                .unwrap()
        };
        let send = |message| {
            streamling_core::checkpoints::channels::send(CHANNEL, message).unwrap();
        };

        let mut stream = open().await;
        let mut before_marker =
            int64_values(&[stream.next().await.expect("a batch").unwrap()], "id");
        send(CheckpointMessage::Marker {
            epoch: CheckpointEpoch(1),
            created_at_ms: now_ms(),
        });
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            if !extract_checkpoint_messages(batch.schema().metadata()).is_empty() {
                break;
            }
            before_marker.extend(int64_values(&[batch], "id"));
        }
        send(CheckpointMessage::Finalizer(CheckpointEpoch(1)));
        let key = || bounded_progress_state_key(name);
        while state_backend.get(key()).await.unwrap().is_none() {
            stream.next().await.expect("a batch").unwrap();
        }
        drop(stream);

        let mut ids = before_marker;
        assert!((ids.len() as i64) < ROWS, "the marker came within the file");
        let mut stream = open().await;
        while let Some(batch) = stream.next().await {
            ids.extend(int64_values(&[batch.unwrap()], "id"));
        }
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(ids.into_iter().eq(0..ROWS), "every row exactly once");
    }

    /// While another source reads, the last files are in the next periodic
    /// checkpoint. The one in flight at the end saves what it covers.
    #[tokio::test]
    #[serial_test::serial]
    async fn an_ended_source_beside_a_live_one_saves_progress_with_periodic_checkpoints() {
        const CHANNEL: &str = "file_source_ended_beside_live_test";
        const FILES: usize = 60;

        let name = "ended_beside_live";
        let dir = temp_dir_with(name, &csv_files(FILES));
        let state_backend = bounded_backend(name);
        let control = CheckpointCoordinator::new().control();
        let _live = control.source_scan(1);
        let (session_manager, provider) = bounded_provider_feeding(
            false,
            &dir,
            name,
            Some(1),
            state_backend.clone(),
            Some(control),
            None,
        )
        .await;
        let state = session_manager.session_state();
        let plan = provider.scan(&state, None, &[], None).await.unwrap();
        let exec = plan.downcast_ref::<FileSourceExec>().unwrap();
        let inbox = CheckpointInbox::subscribe_to(CHANNEL);
        let context = session_manager.session_context().task_ctx();
        let mut stream = exec.execute_with_inbox(0, context, inbox).unwrap();
        let send = |message| streamling_core::checkpoints::channels::send(CHANNEL, message);
        let marker = |epoch| CheckpointMessage::Marker {
            epoch: CheckpointEpoch(epoch),
            created_at_ms: 0,
        };
        let messages_of = |batch: &RecordBatch| -> Vec<(&str, u64)> {
            extract_checkpoint_messages(batch.schema().metadata())
                .into_iter()
                .map(|message| match message {
                    CheckpointMessage::Marker { epoch, .. } => ("marker", epoch.0),
                    CheckpointMessage::Finalizer(epoch) => ("finalizer", epoch.0),
                    other => panic!("{other:?}"),
                })
                .collect()
        };

        let mut rows = 0;
        let mut messages = Vec::new();
        while rows < 3 * FILES {
            let batch = stream.next().await.unwrap().unwrap();
            rows += batch.num_rows();
            messages.extend(messages_of(&batch));
            if rows == 6 {
                send(marker(1)).unwrap();
            }
        }
        assert_eq!(messages, [("marker", 1)], "in flight at the end");

        let prefix = provider.discovery.table_url.prefix().clone();
        let covered = async || {
            let saved = state_backend.get(bounded_progress_state_key(name)).await;
            let saved = saved.unwrap().unwrap_or_default();
            let covers = |file: &usize| {
                let path = prefix.clone().join(format!("{file}.csv"));
                saved.covers(path.as_ref())
            };
            (0..FILES).filter(covers).count()
        };
        for (epoch, all) in [(1, false), (2, true)] {
            if epoch == 2 {
                send(marker(2)).unwrap();
                let batch = stream.next().await.unwrap().unwrap();
                assert_eq!(messages_of(&batch), [("marker", 2)]);
                assert!(covered().await < FILES, "before the epoch finalizes");
            }
            send(CheckpointMessage::Finalizer(CheckpointEpoch(epoch))).unwrap();
            let batch = stream.next().await.unwrap().unwrap();
            assert_eq!(messages_of(&batch), [("finalizer", epoch)]);
            assert!(covered().await > 0, "{epoch}");
            assert_eq!(covered().await == FILES, all, "{epoch}");
        }
        assert!(stream.next().await.is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Like DataFusion's `SharedWorkSource`, the partitions share one queue of
    /// unopened files: a partition that runs ahead takes the files the others
    /// haven't started, instead of idling while they read their own share.
    #[tokio::test]
    async fn bounded_partitions_share_one_file_queue() {
        let dir = temp_dir_with("bounded_queue", &csv_files(4));
        let (session_manager, provider) =
            bounded_provider(&dir, "queue_src", Some(2), bounded_backend("queue"), None).await;
        let plan = provider
            .scan(&session_manager.session_state(), None, &[], None)
            .await
            .unwrap();
        assert_eq!(plan.output_partitioning().partition_count(), 2);

        // Partition 0 runs to the end before partition 1 starts.
        let mut partition_rows = Vec::new();
        for partition in 0..2 {
            let mut stream = plan
                .execute(partition, session_manager.session_context().task_ctx())
                .unwrap();
            let mut rows = 0;
            while let Some(batch) = stream.next().await {
                rows += batch.unwrap().num_rows();
            }
            partition_rows.push(rows);
        }
        let _ = std::fs::remove_dir_all(&dir);

        assert_eq!(
            partition_rows,
            vec![12, 0],
            "the partition that runs ahead reads every file; the other finds the queue empty"
        );
    }

    /// A table keeps the version of a key that arrives last, so files read at
    /// the same time could leave it an older one.
    #[tokio::test]
    async fn a_source_that_feeds_a_table_reads_one_file_at_a_time_in_order() {
        let name = "bounded_feeds_table";
        let dir = temp_dir_with(name, &csv_files(6));
        for (parallelism, partitions) in [(None, 1), (Some(3), 3)] {
            let (session_manager, provider) = bounded_provider_feeding(
                true,
                &dir,
                name,
                parallelism,
                bounded_backend(name),
                None,
                None,
            )
            .await;
            let state = session_manager.session_context().state();
            let plan = provider.scan(&state, None, &[], None).await.unwrap();
            assert_eq!(plan.output_partitioning().partition_count(), partitions);
            if partitions == 1 {
                let batches = collect_partitions(&plan, &session_manager).await;
                let expected: Vec<i64> = (0..6)
                    .flat_map(|file| (0..3).map(move |row| file * 10 + row))
                    .collect();
                assert_eq!(int64_values(&batches, "id"), expected);
            }
        }
        // As before for a source without tables.
        let (session_manager, provider) =
            bounded_provider(&dir, name, None, bounded_backend(name), None).await;
        let state = session_manager.session_context().state();
        let plan = provider.scan(&state, None, &[], None).await.unwrap();
        assert_eq!(
            plan.output_partitioning().partition_count(),
            state.config().target_partitions().min(6)
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_restart_skips_the_rows_a_checkpoint_took_of_an_unchanged_file() {
        let name = "partial_file";
        let backend = bounded_backend(name);
        let key = || StateKey::from(name);
        let tracker = |progress| {
            let progress = RangeProgress::new(vec!["a".to_string(), "b".to_string()], progress);
            ProgressTracker::new(backend.clone(), key(), progress, 1)
        };
        let run = tracker(BoundedProgress::default());
        assert_eq!(run.open(0, file("a")), 0);
        run.emitted(0, 7);
        run.advance(0, file("a"));
        assert_eq!(run.open(0, file("b")), 0);
        run.emitted(0, 3);
        run.snapshot(0, &CheckpointEpoch(1));
        run.emitted(0, 2);
        run.persist(&CheckpointEpoch(1)).await.unwrap();

        let saved = || async { backend.get(key()).await.unwrap().unwrap() };
        assert_eq!(saved().await.completed, vec![range("a", "a")]);
        let restarted = tracker(saved().await);
        assert_eq!(restarted.open(0, file("b")), 3);
        // The file's first rows can be others now.
        let changed = FileKey {
            last_modified_ms: 1,
            ..file("b")
        };
        assert_eq!(tracker(saved().await).open(0, changed), 0);

        restarted.emitted(0, 4);
        restarted.advance(0, file("b"));
        restarted.snapshot(0, &CheckpointEpoch(2));
        restarted.persist(&CheckpointEpoch(2)).await.unwrap();
        assert_eq!(saved().await.completed, vec![range("a", "b")]);
        assert_eq!(saved().await.partial, Vec::new());
    }
}
