//! Which source partitions still read, and the last checkpoint of one that
//! ended.

use super::checkpoint_management::{
    CheckpointControl, CheckpointEpoch, CheckpointMessage, get_checkpoint_metrics_recorder, now_ms,
};
use super::positions::checkpoint_batch;
use crate::telemetry::task_wait::with_extension;
use crossbeam::channel::Receiver;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::TaskContext;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::Sender;
use tracing::warn;

/// How many source partitions are still to read to their end. A leaf lock.
#[derive(Default)]
pub(super) struct Reading(Mutex<Partitions>);

#[derive(Default)]
struct Partitions {
    planned: usize,
    live: usize,
}

impl Reading {
    pub(super) fn all_ended(&self) -> bool {
        let partitions = self.0.lock();
        partitions.planned + partitions.live == 0
    }
}

/// The planned scan of a source. Its partitions count as still to read until
/// they end, or the plan is dropped without them.
pub struct SourceScan {
    control: CheckpointControl,
    partitions: usize,
    started: AtomicUsize,
}

impl SourceScan {
    /// Starts one partition. The source finds it in the returned context. It
    /// ends with the source's last checkpoint, or when the guard is dropped.
    pub fn start(&self, context: &TaskContext) -> (Arc<TaskContext>, LiveGuard) {
        self.started.fetch_add(1, Ordering::SeqCst);
        let mut partitions = self.control.reading.0.lock();
        partitions.planned = partitions.planned.saturating_sub(1);
        partitions.live += 1;
        drop(partitions);
        let live = Arc::new(LivePartition {
            control: self.control.clone(),
            ended: AtomicBool::new(false),
        });
        (
            with_extension(context, Arc::clone(&live)),
            LiveGuard(Arc::clone(&live)),
        )
    }
}

impl Drop for SourceScan {
    fn drop(&mut self) {
        let unread = self.partitions.saturating_sub(*self.started.get_mut());
        if unread > 0 {
            let mut partitions = self.control.reading.0.lock();
            partitions.planned = partitions.planned.saturating_sub(unread);
            drop(partitions);
            self.control.changed.notify_waiters();
        }
    }
}

impl fmt::Debug for SourceScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SourceScan")
            .field("partitions", &self.partitions)
            .finish_non_exhaustive()
    }
}

/// A source partition that reads.
pub struct LivePartition {
    control: CheckpointControl,
    ended: AtomicBool,
}

impl LivePartition {
    /// The partition that `context` executes, if the pipeline counts it.
    pub fn of(context: &TaskContext) -> Option<Arc<Self>> {
        context.session_config().get_extension::<Self>()
    }

    fn end(&self) {
        if !self.ended.swap(true, Ordering::SeqCst) {
            self.control.reading.0.lock().live -= 1;
            self.control.changed.notify_waiters();
        }
    }
}

/// Ends its partition on drop. The stream of the partition holds it.
pub struct LiveGuard(Arc<LivePartition>);

impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.0.end();
    }
}

/// How long a missed wake-up delays a [`LastCheckpoint`].
const POLL: Duration = Duration::from_millis(200);

/// The checkpoints that a partition still takes part in after its last row,
/// until one finalizes: the next periodic one while other sources read, else the
/// terminal one.
pub struct LastCheckpoint {
    control: CheckpointControl,
    source: String,
    receiver: Receiver<CheckpointMessage>,
    queued: VecDeque<CheckpointMessage>,
    /// The last marker sent.
    sent: u64,
    /// The first marker sent after the last row.
    first: Option<u64>,
    terminal: Option<u64>,
    /// The epoch the caller saves, whose finalizer is to be sent next.
    saved: Option<CheckpointEpoch>,
    covers_end: bool,
    deadline: Option<Instant>,
}

impl CheckpointControl {
    /// Registers a scan with `partitions` partitions.
    pub fn source_scan(&self, partitions: usize) -> Arc<SourceScan> {
        self.reading.0.lock().planned += partitions;
        Arc::new(SourceScan {
            control: self.clone(),
            partitions,
            started: AtomicUsize::new(0),
        })
    }

    /// Ends `partition` of `source`, whose last row was sent. `queued` are the
    /// messages it took from `receiver` and has not sent yet.
    pub fn last_checkpoint(
        &self,
        source: &str,
        partition: Option<Arc<LivePartition>>,
        receiver: Receiver<CheckpointMessage>,
        queued: Vec<CheckpointMessage>,
    ) -> LastCheckpoint {
        if let Some(partition) = partition {
            partition.end();
        }
        LastCheckpoint {
            control: self.clone(),
            source: source.to_string(),
            receiver,
            queued: queued.into(),
            sent: 0,
            first: None,
            terminal: None,
            saved: None,
            covers_end: false,
            deadline: None,
        }
    }

    /// No source is left to carry a periodic checkpoint, or shutdown stops them.
    fn is_terminal_due(&self) -> bool {
        self.reading.all_ended()
            || self.terminal_epoch.lock().is_some()
            || *crate::shutdown::subscribe().borrow()
    }
}

impl LastCheckpoint {
    /// Skips the markers up to `epoch`, which the source sent already.
    pub fn after(mut self, epoch: u64) -> Self {
        self.sent = epoch;
        self
    }

    /// Sends the markers that come to `output`, on empty batches of `schema`, until
    /// an epoch finalizes. The caller saves its position at that epoch and calls
    /// again, which sends the finalizer. `None` when there is nothing left to
    /// save: the last rows are finalized, or never will be.
    pub async fn finalized(
        &mut self,
        output: &Sender<DataFusionResult<RecordBatch>>,
        schema: &SchemaRef,
    ) -> Option<CheckpointEpoch> {
        loop {
            let message = match self.saved.take() {
                Some(epoch) => CheckpointMessage::Finalizer(epoch),
                None if self.covers_end => return None,
                None => {
                    let message = tokio::select! {
                        message = self.next() => message?,
                        _ = output.closed() => return None,
                    };
                    if let CheckpointMessage::Finalizer(epoch) = message {
                        self.saved = Some(epoch.clone());
                        return Some(epoch);
                    }
                    message
                }
            };
            let batch = checkpoint_batch(&mut vec![message], schema)?;
            output.send(Ok(batch)).await.ok()?;
        }
    }

    /// Whether the epoch that [`Self::finalized`] returned covers the last row.
    pub fn covers_end(&self) -> bool {
        self.covers_end
    }

    /// The next message to send. `None` if the last rows will not be finalized.
    async fn next(&mut self) -> Option<CheckpointMessage> {
        let changed = Arc::clone(&self.control.changed);
        loop {
            let changed = changed.notified();
            // Read before the messages, which hold what finalized until now.
            let stuck = self.control.is_stuck();
            if self.terminal.is_none() && self.control.is_terminal_due() {
                self.terminal = Some(self.control.begin_terminal_checkpoint().0);
            }
            if let Some(message) = self.take_queued() {
                return Some(message);
            }
            if let Some(epoch) = self.terminal.filter(|epoch| *epoch > self.sent) {
                self.sending(epoch);
                return Some(CheckpointMessage::Marker {
                    epoch: CheckpointEpoch(epoch),
                    created_at_ms: now_ms(),
                });
            }
            if self.is_lost(stuck).await {
                return None;
            }
            tokio::select! {
                _ = changed => {}
                _ = tokio::time::sleep(POLL) => {}
            }
        }
    }

    fn take_queued(&mut self) -> Option<CheckpointMessage> {
        while let Some(message) = self
            .queued
            .pop_front()
            .or_else(|| self.receiver.try_recv().ok())
        {
            match &message {
                // The terminal marker can overtake a periodic one.
                CheckpointMessage::Marker { epoch, .. } if epoch.0 > self.sent => {
                    self.sending(epoch.0);
                    return Some(message);
                }
                CheckpointMessage::Finalizer(epoch) => {
                    self.covers_end = self.awaited().is_some_and(|awaited| epoch.0 >= awaited);
                    return Some(message);
                }
                _ => {}
            }
        }
        None
    }

    fn sending(&mut self, epoch: u64) {
        self.sent = epoch;
        self.first.get_or_insert(epoch);
    }

    /// The epoch whose finalizer ends the stream.
    fn awaited(&self) -> Option<u64> {
        self.terminal.or(self.first)
    }

    /// Whether no finalizer will come: a sink failed (`stuck`) or never confirmed
    /// its writes, or the tables stopped before.
    async fn is_lost(&mut self, stuck: bool) -> bool {
        let awaited = self.awaited();
        let lost = match self.control.tables() {
            _ if stuck => true,
            Some(tables) if tables.epoch().is_err() => true,
            Some(tables) if tables.is_closed() => {
                match tokio::time::timeout(POLL, tables.close()).await {
                    Ok(Ok(last)) => awaited.is_none_or(|awaited| last < awaited),
                    Ok(Err(_)) => true,
                    Err(_) => false,
                }
            }
            _ => false,
        };
        let expired = *crate::shutdown::subscribe().borrow()
            && Instant::now()
                >= *self.deadline.get_or_insert_with(|| {
                    Instant::now() + crate::shutdown::terminal_checkpoint_finalize_timeout()
                });
        if lost || expired {
            warn!(
                "Source '{}': checkpoint {:?} did not finalize (sinks that never acked: {:?}); its \
                 position is not saved, so a restart reads the last rows again",
                self.source,
                awaited,
                self.control.pending_terminal_ack_sinks()
            );
            get_checkpoint_metrics_recorder()
                .record_count("checkpoint_terminal_finalizer_skipped", 1);
        }
        lost || expired
    }
}

#[cfg(test)]
pub(super) mod testing {
    use super::*;
    use crate::checkpoints::checkpoint_management::extract_checkpoint_messages;
    use datafusion::arrow::datatypes::Schema;
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;

    /// A source partition after its last row.
    pub struct Ended {
        sent: mpsc::Receiver<DataFusionResult<RecordBatch>>,
        /// The epoch that covers the last row.
        pub finalized: JoinHandle<Option<u64>>,
    }

    impl Ended {
        pub fn new(mut last: LastCheckpoint) -> Self {
            let (output, sent) = mpsc::channel(16);
            #[allow(clippy::disallowed_methods)]
            let finalized = tokio::spawn(async move {
                let schema = Arc::new(Schema::empty());
                let mut covering = None;
                while let Some(epoch) = last.finalized(&output, &schema).await {
                    covering = last.covers_end().then_some(epoch.0);
                }
                covering
            });
            Self { sent, finalized }
        }

        /// The next message the partition sends, `None` if none comes for a while.
        pub async fn next(&mut self) -> Option<CheckpointMessage> {
            let batch = tokio::time::timeout(Duration::from_millis(500), self.sent.recv()).await;
            let batch = batch.ok().flatten()?.unwrap();
            extract_checkpoint_messages(batch.schema().metadata()).pop()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::Ended;
    use super::*;
    use crate::checkpoints::channels::{send, subscribe};
    use crate::checkpoints::checkpoint_management::{
        CHECKPOINT_COORDINATOR_CHANNEL, CheckpointCoordinator,
    };
    use crate::operators::wrapping::WrappingSourceTableProvider;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::datasource::{MemTable, TableProvider};
    use datafusion::prelude::SessionContext;
    use futures::StreamExt;
    use serial_test::serial;

    /// A coordinator with a sink per source.
    struct Pipeline {
        coordinator: CheckpointCoordinator,
        control: CheckpointControl,
        messages: Receiver<CheckpointMessage>,
    }

    impl Pipeline {
        fn start(interval_sec: u64, sources: &[&str]) -> Self {
            let messages = subscribe(CHECKPOINT_COORDINATOR_CHANNEL);
            let mut coordinator = CheckpointCoordinator::new();
            let sinks = sources.iter().map(|source| source.to_string());
            coordinator.start(interval_sec, sinks.collect());
            Self {
                control: coordinator.control(),
                coordinator,
                messages,
            }
        }

        fn source(&self) -> Source {
            let context = TaskContext::default();
            let (context, guard) = self.control.source_scan(1).start(&context);
            Source {
                control: self.control.clone(),
                partition: LivePartition::of(&context),
                receiver: subscribe(CHECKPOINT_COORDINATOR_CHANNEL),
                guard,
            }
        }

        fn ack(&self, sink: &str, epoch: u64) {
            let ack = CheckpointMessage::Ack {
                epoch: CheckpointEpoch(epoch),
                sink_id: sink.to_string(),
            };
            send(CHECKPOINT_COORDINATOR_CHANNEL, ack).unwrap();
        }

        /// The epoch of the next marker the coordinator sends.
        async fn next_marker(&self) -> Option<u64> {
            let started = Instant::now();
            while started.elapsed() < Duration::from_millis(1500) {
                match self.messages.try_recv() {
                    Ok(CheckpointMessage::Marker { epoch, .. }) => return Some(epoch.0),
                    Ok(_) => {}
                    Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
                }
            }
            None
        }

        fn has_terminal(&self) -> bool {
            self.control.terminal_epoch.lock().is_some()
        }
    }

    struct Source {
        control: CheckpointControl,
        partition: Option<Arc<LivePartition>>,
        receiver: Receiver<CheckpointMessage>,
        guard: LiveGuard,
    }

    impl Source {
        /// Returns the guard too: the stream lives until its last message is read.
        fn end(self) -> (Ended, LiveGuard) {
            let receiver = self.receiver;
            let last = self
                .control
                .last_checkpoint("source", self.partition, receiver, Vec::new());
            (Ended::new(last), self.guard)
        }
    }

    fn marker(message: Option<CheckpointMessage>) -> Option<u64> {
        match message {
            Some(CheckpointMessage::Marker { epoch, .. }) => Some(epoch.0),
            _ => None,
        }
    }

    fn finalizer(message: Option<CheckpointMessage>) -> Option<u64> {
        match message {
            Some(CheckpointMessage::Finalizer(epoch)) => Some(epoch.0),
            _ => None,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn periodic_checkpoints_go_on_after_a_source_ends_beside_a_live_one() {
        let mut pipeline = Pipeline::start(1, &["file", "kafka"]);
        let _kafka = pipeline.source();
        let (mut file, stream) = pipeline.source().end();
        assert_eq!(pipeline.next_marker().await, Some(1));
        assert_eq!(marker(file.next().await), Some(1));

        pipeline.ack("kafka", 1);
        assert!(file.next().await.is_none(), "the file's sink still writes");
        assert!(!file.finalized.is_finished());
        pipeline.ack("file", 1);
        assert_eq!(finalizer(file.next().await), Some(1));
        assert_eq!(file.finalized.await.unwrap(), Some(1));
        drop(stream);
        pipeline.control.sink_completed("file");

        for epoch in 2..4 {
            assert_eq!(pipeline.next_marker().await, Some(epoch));
            pipeline.ack("kafka", epoch);
        }
        assert!(!pipeline.has_terminal());
        pipeline.coordinator.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn the_last_source_to_end_begins_the_terminal_checkpoint_at_once() {
        let mut pipeline = Pipeline::start(3600, &["a", "b"]);
        let b = pipeline.source();
        let (mut a, _stream) = pipeline.source().end();
        assert!(a.next().await.is_none(), "b still reads");
        assert!(!pipeline.has_terminal());

        let (mut b, _stream) = b.end();
        assert_eq!(marker(a.next().await), Some(1));
        assert_eq!(marker(b.next().await), Some(1));
        pipeline.ack("a", 1);
        pipeline.ack("b", 1);
        assert_eq!(a.finalized.await.unwrap(), Some(1));
        assert_eq!(b.finalized.await.unwrap(), Some(1));
        assert!(pipeline.control.is_terminal_finalized());
        pipeline.coordinator.stop().await;
    }

    /// One source may read a small file before the others start.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn a_planned_source_counts_as_live_until_its_plan_is_gone() {
        let mut pipeline = Pipeline::start(3600, &["a", "b"]);
        let planned = pipeline.control.source_scan(2);
        let (mut a, _stream) = pipeline.source().end();
        assert!(a.next().await.is_none(), "b did not start yet");
        let (_, started) = planned.start(&TaskContext::default());
        drop(planned);
        assert!(a.next().await.is_none(), "one partition of b reads");
        drop(started);
        assert_eq!(marker(a.next().await), Some(1));
        pipeline.coordinator.stop().await;
    }

    /// The epoch in flight does not cover the last rows, but its position is
    /// to be saved.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn an_ended_source_gets_the_finalizer_of_the_epoch_in_flight() {
        let mut pipeline = Pipeline::start(1, &["file", "kafka"]);
        let _kafka = pipeline.source();
        let file = pipeline.source();
        assert_eq!(pipeline.next_marker().await, Some(1));
        // It sent the marker, then more rows.
        assert_eq!(marker(file.receiver.recv().ok()), Some(1));
        let (mut file, _stream) = file.end();
        pipeline.ack("file", 1);
        pipeline.ack("kafka", 1);
        assert_eq!(finalizer(file.next().await), Some(1));
        assert!(!file.finalized.is_finished(), "rows followed the marker");

        assert_eq!(pipeline.next_marker().await, Some(2));
        assert_eq!(marker(file.next().await), Some(2));
        pipeline.ack("file", 2);
        pipeline.ack("kafka", 2);
        assert_eq!(finalizer(file.next().await), Some(2));
        assert_eq!(file.finalized.await.unwrap(), Some(2));
        pipeline.coordinator.stop().await;
    }

    /// The failed sink acked the epoch in flight, so that one still finalizes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn a_failed_sink_ends_the_wait_for_epochs_it_did_not_ack() {
        let mut pipeline = Pipeline::start(1, &["good", "bad"]);
        let _kafka = pipeline.source();
        let (mut file, _stream) = pipeline.source().end();
        assert_eq!(pipeline.next_marker().await, Some(1));
        assert_eq!(marker(file.next().await), Some(1));
        pipeline.ack("bad", 1);
        let _terminal = pipeline.control.begin_terminal_checkpoint();
        assert_eq!(marker(file.next().await), Some(2));

        pipeline.control.sink_failed("bad");
        assert!(file.next().await.is_none());
        assert!(!file.finalized.is_finished(), "the good sink may ack 1");
        pipeline.ack("good", 1);
        assert_eq!(finalizer(file.next().await), Some(1));
        let ended = tokio::time::timeout(Duration::from_secs(2), file.finalized).await;
        assert_eq!(ended.expect("nothing will finalize").unwrap(), None);
        pipeline.coordinator.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn a_marker_that_the_terminal_one_overtook_is_not_sent() {
        let mut pipeline = Pipeline::start(3600, &["file"]);
        let terminal = pipeline.control.begin_terminal_checkpoint();
        let (mut file, _stream) = pipeline.source().end();
        assert_eq!(marker(file.next().await), Some(terminal.0));
        let overtaken = CheckpointMessage::Marker {
            epoch: CheckpointEpoch(terminal.0 - 1),
            created_at_ms: 0,
        };
        send(CHECKPOINT_COORDINATOR_CHANNEL, overtaken).unwrap();
        assert!(file.next().await.is_none());
        pipeline.coordinator.stop().await;
    }

    /// The wrapper of a source counts its scan, whatever ends it.
    #[tokio::test]
    async fn a_wrapped_source_reads_until_its_stream_ends() {
        let control = CheckpointCoordinator::new().control();
        let schema = Arc::new(Schema::empty());
        let table = MemTable::try_new(schema, vec![Vec::new(), Vec::new()]).unwrap();
        let source =
            WrappingSourceTableProvider::new(Arc::new(table), "source".to_string(), None, None)
                .with_checkpoint_control(control.clone());
        let context = SessionContext::new();
        let plan = source.scan(&context.state(), None, &[], None).await;
        let plan = plan.unwrap();
        assert!(!control.reading.all_ended(), "planned");
        let mut first = plan.execute(0, context.task_ctx()).unwrap();
        let second = plan.execute(1, context.task_ctx()).unwrap();
        assert!(first.next().await.is_none());
        assert!(!control.reading.all_ended(), "the second partition reads");
        drop(second);
        assert!(control.reading.all_ended());
    }
}
