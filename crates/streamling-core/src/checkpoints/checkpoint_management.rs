use crate::checkpoints::channels::{
    SubscriberId, forget_marker_in_flight, send, send_marker_in_flight, subscribe_with_id,
    unsubscribe,
};
use crate::checkpoints::sources::Reading;
use crate::error::Result;
use crate::table::checkpoints::TableCheckpoints;
use crate::telemetry::delivery;
use crate::telemetry::recorder::{
    ControlPlaneMetricsRecorder, MetricsRecorder, get_control_plane_metrics_recorder,
};
use arrow::array::RecordBatch;
use arrow::datatypes::Schema;
use crossbeam::channel::RecvTimeoutError;
use parking_lot::Mutex;
use serde_derive::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tracing::{debug, error, info, warn};

pub const CHECKPOINT_COORDINATOR_CHANNEL: &str = "_checkpoint_coordinator";

/// The metadata key used to store checkpoint messages in batch schema metadata.
pub const CHECKPOINT_MESSAGES_KEY: &str = "checkpoint_messages";

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct CheckpointEpoch(pub u64);

/// The message types for the checkpoint coordinator
/// - Marker: A new checkpoint epoch marker. This is propagated through topology nodes.
///   Contains epoch and creation timestamp (ms since UNIX epoch) for propagation timing.
/// - Ack: An acknowledgment for a checkpoint epoch. Sinks MUST flush/commit their state before sending this.
/// - Finalizer: A message to finalize a checkpoint epoch. Should be used by sources/operators to flush/commit their state.
///
/// # Finalizer consumer contract (load-bearing — read before adding a connector)
///
/// Every Finalizer consumer MUST be idempotent and non-blocking, and MUST
/// NEVER gate progress on receiving the Finalizer for one specific epoch:
/// - Finalizers can be delivered more than once for the same epoch.
/// - Finalizers can be SKIPPED entirely: a timer epoch still in flight when a
///   terminal checkpoint begins is retained but may never collect its
///   remaining acks (a source that stopped can no longer carry its marker), a
///   timed-out epoch is dropped when a newer epoch finalizes (or by the
///   retained-epoch cap) and never gets one, and a terminal epoch that never
///   finalizes has its Finalizer withheld deliberately.
/// - Commit/cleanup semantics must therefore be cumulative (offsets, current
///   state snapshots) or range-based (`<= N-1` truncation), so a later
///   Finalizer covers any skipped one.
///
/// A consumer that waits for an exact epoch's Finalizer will wedge terminal
/// checkpoints and hang shutdown.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CheckpointMessage {
    Marker {
        epoch: CheckpointEpoch,
        created_at_ms: u64,
    },
    Ack {
        epoch: CheckpointEpoch,
        sink_id: String,
    },
    Finalizer(CheckpointEpoch),
    SourceComplete(String), // Source name that has completed
}

/// Helper to get current time in milliseconds since UNIX epoch
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Send an ack for `epoch` on behalf of `sink_id`.
///
/// The coordinator subscriber can exit before a sink's last stream does, so a
/// failed send is logged rather than fatal — the pipeline is shutting down and
/// there is nothing left to finalize.
pub fn send_checkpoint_ack(epoch: CheckpointEpoch, sink_id: &str) {
    if let Err(e) = send(
        CHECKPOINT_COORDINATOR_CHANNEL,
        CheckpointMessage::Ack {
            epoch: epoch.clone(),
            sink_id: sink_id.to_string(),
        },
    ) {
        error!(
            "failed to send checkpoint ack for epoch {} from sink '{}': {}",
            epoch.0, sink_id, e
        );
    }
}

/// Process checkpoint messages from a batch: record arrival latency, send ack,
/// and record sink flush time. This is the standard pattern used by all sinks.
///
/// `arrival_time_ms` should be captured via `now_ms()` at the start of batch processing,
/// before any flush work begins, to accurately measure marker propagation time.
///
/// When the sink writes several partition streams concurrently the ack is gated
/// by [`report_marker_at_sink`], so the coordinator only sees the epoch once
/// every stream has flushed it.
pub fn process_checkpoint_acks(
    messages: Vec<CheckpointMessage>,
    arrival_time_ms: u64,
    ack_start: Instant,
    metrics_recorder: &MetricsRecorder,
    metric_metadata_id: &str,
    sink_id: &str,
) {
    for message in messages {
        if let CheckpointMessage::Marker {
            epoch,
            created_at_ms,
        } = message
        {
            let arrival_latency_ms = arrival_time_ms.saturating_sub(created_at_ms);
            metrics_recorder.record_time(
                "checkpoint_marker_arrival",
                Duration::from_millis(arrival_latency_ms),
                metric_metadata_id,
            );
            // Best-effort: during shutdown a source may have dropped its
            // channel receiver already; `send_checkpoint_ack` logs instead of
            // panicking so a failed broadcast can't kill the sink mid-drain.
            if report_marker_at_sink(sink_id, epoch.clone()) {
                send_checkpoint_ack(epoch, sink_id);
            }
            metrics_recorder.record_time(
                "checkpoint_sink_flush",
                ack_start.elapsed(),
                metric_metadata_id,
            );
        }
    }
}

/// Per-epoch bookkeeping for [`MarkerAligner`].
#[derive(Debug)]
struct MarkerState {
    created_at_ms: u64,
    copies: usize,
    released: bool,
}

/// The last epochs of which one input of a [`MarkerAligner`] delivered a marker
/// and a finalizer.
#[derive(Clone, Debug, Default)]
pub struct LastDelivered {
    marker: Option<CheckpointEpoch>,
    finalizer: Option<CheckpointEpoch>,
}

impl LastDelivered {
    pub fn of(messages: &[CheckpointMessage]) -> Self {
        let mut last = Self::default();
        last.add(messages);
        last
    }

    pub fn add(&mut self, messages: &[CheckpointMessage]) {
        for message in messages {
            let (last, epoch) = match message {
                CheckpointMessage::Marker { epoch, .. } => (&mut self.marker, epoch),
                CheckpointMessage::Finalizer(epoch) => (&mut self.finalizer, epoch),
                CheckpointMessage::Ack { .. } | CheckpointMessage::SourceComplete(_) => continue,
            };
            if last.as_ref() < Some(epoch) {
                *last = Some(epoch.clone());
            }
        }
    }
}

/// Aligns checkpoint markers arriving on several concurrent streams down to a
/// single copy.
///
/// Streamling's correctness invariant is that **every stream carries at most one
/// marker copy per epoch**: a sink acks an epoch as soon as it sees a marker, and
/// the coordinator finalizes on the first ack per sink name. Any place where N
/// streams merge into one — `StreamingCoalesceExec`, a `StreamingRepartitionExec`
/// output, a sink writing N partitions — must therefore hold a marker back until
/// every live input has delivered it, or the source commits offsets for data that
/// is still in flight on the slower streams.
///
/// The same goes for a finalizer: each input is a source partition that saves its
/// own position first, and a sink may delete what a replay from the position
/// before it needs. Finalizers are cumulative, so an epoch that an input skipped
/// waits for the next one.
///
/// Alignment only ever *delays* a message; data is never blocked, so at-least-once
/// delivery is preserved.
#[derive(Debug)]
pub struct MarkerAligner {
    inputs: usize,
    /// The last epochs each finished input delivered. Every input delivers
    /// markers in epoch order, so a finished input delivered every epoch up to
    /// its watermark and will never deliver a later one.
    finished: Vec<LastDelivered>,
    /// Released epochs stay recorded so a late copy from a slower input is
    /// absorbed rather than releasing the same epoch a second time. Entries are
    /// pruned when the epoch is finalized.
    epochs: BTreeMap<CheckpointEpoch, MarkerState>,
    /// The copies of each finalizer that is not released yet.
    finalizers: BTreeMap<CheckpointEpoch, usize>,
    /// The last finalizer released.
    finalized: Option<CheckpointEpoch>,
    seen_source_completions: HashSet<String>,
}

impl MarkerAligner {
    pub fn new(inputs: usize) -> Self {
        Self {
            inputs,
            finished: Vec::new(),
            epochs: BTreeMap::new(),
            finalizers: BTreeMap::new(),
            finalized: None,
            seen_source_completions: HashSet::new(),
        }
    }

    /// Feed the messages observed on one input stream, returning the messages
    /// that may now be forwarded downstream.
    pub fn observe(&mut self, messages: Vec<CheckpointMessage>) -> Vec<CheckpointMessage> {
        let mut released = Vec::new();
        for message in messages {
            match message {
                CheckpointMessage::Marker {
                    ref epoch,
                    created_at_ms,
                } => {
                    let required = self.required_copies(|last| &last.marker, epoch);
                    let state = self.epochs.entry(epoch.clone()).or_insert(MarkerState {
                        created_at_ms,
                        copies: 0,
                        released: false,
                    });
                    if state.released {
                        continue;
                    }
                    state.copies += 1;
                    if state.copies >= required {
                        state.released = true;
                        released.push(CheckpointMessage::Marker {
                            epoch: epoch.clone(),
                            created_at_ms,
                        });
                    }
                }
                CheckpointMessage::Finalizer(epoch) => {
                    self.epochs.retain(|e, _| *e > epoch);
                    if self.finalized.as_ref() < Some(&epoch) {
                        *self.finalizers.entry(epoch).or_default() += 1;
                        released.extend(self.complete_finalizers());
                    }
                }
                // A completion is a broadcast notification rather than a
                // per-stream barrier: forwarding the first copy is both necessary
                // and sufficient.
                CheckpointMessage::SourceComplete(ref source) => {
                    if self.seen_source_completions.insert(source.clone()) {
                        released.push(message);
                    }
                }
                CheckpointMessage::Ack { .. } => released.push(message),
            }
        }
        released
    }

    /// Record that one input stream has ended after delivering every epoch up
    /// to `last_delivered`. Pending epochs after its watermark no longer wait
    /// for it; the ones up to it already counted its copy. Once every input
    /// has ended no copy can arrive any more, so every pending epoch is
    /// released.
    pub fn input_done(&mut self, last_delivered: LastDelivered) -> Vec<CheckpointMessage> {
        self.finished.push(last_delivered);
        let mut released = self.complete_finalizers();
        let complete: Vec<_> = self
            .epochs
            .iter()
            .filter(|(epoch, state)| {
                !state.released && state.copies >= self.required_copies(|last| &last.marker, epoch)
            })
            .map(|(epoch, _)| epoch.clone())
            .collect();
        for epoch in complete {
            if let Some(state) = self.epochs.get_mut(&epoch) {
                state.released = true;
                released.push(CheckpointMessage::Marker {
                    epoch,
                    created_at_ms: state.created_at_ms,
                });
            }
        }
        released
    }

    /// The pending finalizers up to the last one that every input delivered.
    fn complete_finalizers(&mut self) -> Vec<CheckpointMessage> {
        let last = self.finalizers.iter().rev().find(|(epoch, copies)| {
            **copies >= self.required_copies(|last| &last.finalizer, epoch)
        });
        let Some((last, _)) = last else {
            return Vec::new();
        };
        let last = last.clone();
        let later = self.finalizers.split_off(&CheckpointEpoch(last.0 + 1));
        let complete = std::mem::replace(&mut self.finalizers, later);
        self.finalized = Some(last);
        complete
            .into_keys()
            .map(CheckpointMessage::Finalizer)
            .collect()
    }

    /// Copies of `epoch` to wait for: one per input, except the inputs that
    /// finished before it, and none once all finished.
    fn required_copies(
        &self,
        last: impl Fn(&LastDelivered) -> &Option<CheckpointEpoch>,
        epoch: &CheckpointEpoch,
    ) -> usize {
        if self.finished.len() >= self.inputs {
            return 0;
        }
        let finished_before = self
            .finished
            .iter()
            .filter(|input| last(input).as_ref() < Some(epoch))
            .count();
        self.inputs - finished_before
    }
}

/// Tracks, per sink, how many concurrent write streams must flush an epoch
/// before the sink acks it. See [`MarkerAligner`] for why this gate exists.
static SINK_ACK_GATES: once_cell::sync::Lazy<Mutex<HashMap<String, MarkerAligner>>> =
    once_cell::sync::Lazy::new(|| Mutex::new(HashMap::new()));

/// Declare that `sink_id` is written by `streams` concurrent partition streams.
///
/// Sinks that never register are treated as single-stream, which is exactly the
/// ungated behaviour they had before.
pub fn register_sink_streams(sink_id: &str, streams: usize) {
    if streams <= 1 {
        return;
    }
    SINK_ACK_GATES
        .lock()
        .insert(sink_id.to_string(), MarkerAligner::new(streams));
}

/// Report that one write stream of `sink_id` has flushed `epoch`. Returns true
/// when this was the last stream outstanding and the ack should be sent.
pub fn report_marker_at_sink(sink_id: &str, epoch: CheckpointEpoch) -> bool {
    let mut gates = SINK_ACK_GATES.lock();
    let Some(gate) = gates.get_mut(sink_id) else {
        return true;
    };
    !gate
        .observe(vec![CheckpointMessage::Marker {
            epoch,
            created_at_ms: now_ms(),
        }])
        .is_empty()
}

/// Report that one write stream of `sink_id` has finished after flushing every
/// epoch up to `last_flushed`, returning any epochs that become ackable because
/// the stream will never report them itself.
///
/// Report only a stream whose write succeeded: a failed stream must stay
/// required, so that no epoch it did not flush is ever acked.
pub fn sink_stream_done(
    sink_id: &str,
    last_flushed: Option<CheckpointEpoch>,
) -> Vec<CheckpointEpoch> {
    let mut gates = SINK_ACK_GATES.lock();
    let Some(gate) = gates.get_mut(sink_id) else {
        return Vec::new();
    };
    let last_flushed = LastDelivered {
        marker: last_flushed,
        finalizer: None,
    };
    gate.input_done(last_flushed)
        .into_iter()
        .filter_map(|m| match m {
            CheckpointMessage::Marker { epoch, .. } => Some(epoch),
            _ => None,
        })
        .collect()
}

#[derive(Debug)]
enum EpochState {
    Started {
        created_at: Instant,
    },
    InProgress {
        acked_sinks: HashSet<String>,
        created_at: Instant,
    },
    /// Missed the timeout, so it no longer blocks the producer from minting
    /// the next epoch, but a late ack from every sink still finalizes it.
    TimedOut {
        acked_sinks: HashSet<String>,
        created_at: Instant,
    },
    Finalized,
}

/// Default checkpoint timeout in seconds (5 minutes)
pub const DEFAULT_CHECKPOINT_TIMEOUT_SEC: u64 = 300;

/// Component ID used for checkpoint coordinator metrics
const CHECKPOINT_COORDINATOR_COMPONENT_ID: &str = "checkpoint_coordinator";

/// Get the control-plane metrics recorder for the checkpoint coordinator.
pub(super) fn get_checkpoint_metrics_recorder() -> Arc<ControlPlaneMetricsRecorder> {
    get_control_plane_metrics_recorder(CHECKPOINT_COORDINATOR_COMPONENT_ID)
}

pub struct CheckpointCoordinator {
    /// The tables of a plugin backend, committed before a finalizer is sent.
    tables: Option<Arc<TableCheckpoints>>,
    epochs: Arc<Mutex<BTreeMap<CheckpointEpoch, EpochState>>>,
    /// Monotonically increasing epoch counter. Never reuses epoch numbers,
    /// even if previous epochs time out or are dropped.
    next_epoch: Arc<AtomicU64>,
    /// The sinks the coordinator waits on to ack an epoch before finalizing it.
    /// Mutable so a sink whose upstream source has completed can be dropped
    /// (via [`CheckpointControl::sink_completed`]) and stop blocking
    /// finalization. Populated in [`CheckpointCoordinator::start`]; shared with
    /// the subscriber/producer tasks and any [`CheckpointControl`] handle.
    expected_sinks: Arc<Mutex<HashSet<String>>>,
    /// Set once a terminal checkpoint has begun (no source reads any more or a
    /// shutdown was requested). Gates the timer producer so it stops issuing new
    /// epochs and never clears the terminal epoch out of the map.
    terminal_started: Arc<AtomicBool>,
    /// The terminal epoch, once begun. [`CheckpointControl::await_terminal_finalized`]
    /// resolves when this epoch reaches `Finalized`.
    terminal_epoch: Arc<Mutex<Option<CheckpointEpoch>>>,
    /// The sinks that failed. They ack no further epoch, and stay expected.
    failed_sinks: Arc<Mutex<HashSet<String>>>,
    /// The source partitions that still read.
    reading: Arc<Reading>,
    /// Woken when an epoch finalizes, a marker is sent or a source partition
    /// ends, so that waiters need not poll.
    changed: Arc<tokio::sync::Notify>,
    running: Arc<AtomicBool>,
    handles: Vec<tokio::task::JoinHandle<()>>,
    /// Subscriber id for the coordinator's own channel subscription, so
    /// [`CheckpointCoordinator::stop`] can unsubscribe and not leave a dead
    /// sender in the global channel map.
    subscriber_id: Option<SubscriberId>,
    timeout_sec: u64,
}

/// A cloneable handle for signalling checkpoint lifecycle events to the
/// coordinator from outside its subscriber task — e.g. the pipeline run loop
/// observing a sink future drain, or a bounded source completing. These are
/// control-plane signals, so they are handle methods rather than
/// `CheckpointMessage` variants: the on-the-wire protocol stays limited to
/// data-plane markers, acks, and finalizers.
#[derive(Clone)]
pub struct CheckpointControl {
    /// The tables of a plugin backend, committed before a finalizer is sent.
    tables: Option<Arc<TableCheckpoints>>,
    epochs: Arc<Mutex<BTreeMap<CheckpointEpoch, EpochState>>>,
    expected_sinks: Arc<Mutex<HashSet<String>>>,
    next_epoch: Arc<AtomicU64>,
    terminal_started: Arc<AtomicBool>,
    pub(super) terminal_epoch: Arc<Mutex<Option<CheckpointEpoch>>>,
    failed_sinks: Arc<Mutex<HashSet<String>>>,
    pub(super) reading: Arc<Reading>,
    pub(super) changed: Arc<tokio::sync::Notify>,
}

impl std::fmt::Debug for CheckpointControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckpointControl").finish_non_exhaustive()
    }
}

/// Lock discipline for [`CheckpointControl`]'s fields:
/// `begin_terminal_checkpoint` is the only method allowed to hold `epochs`
/// and `terminal_epoch` simultaneously (acquired in that order). Every other
/// method takes ONE lock at a time, binding-and-dropping each guard before
/// acquiring the next — see `is_terminal_finalized` for the match-scrutinee
/// temporary that silently violates this. The subscriber/producer paths lock
/// `epochs` then `expected_sinks`, so no method here may hold
/// `expected_sinks` while acquiring `epochs`. `send` may be called under
/// `epochs`: `CHECKPOINT_CHANNELS` is a leaf lock.
impl CheckpointControl {
    /// The pipeline's plugin table backend, if it has one.
    pub fn tables(&self) -> Option<&Arc<TableCheckpoints>> {
        self.tables.as_ref()
    }

    /// Resolves with the reason once a table checkpoint failed, even while the
    /// sources are idle.
    pub async fn table_failure(&self) -> String {
        match &self.tables {
            Some(tables) => tables.failure().await,
            None => std::future::pending().await,
        }
    }

    /// Mark a sink as drained: it will never ack again, so drop it from the
    /// expected-ack set and finalize any in-flight epoch the remaining live
    /// sinks have already acked. Without this, an epoch waiting on a completed
    /// sink — and any shutdown gated on finalization — blocks forever (the
    /// multi-source completion case: one branch finishes while others run on).
    pub fn sink_completed(&self, sink_id: &str) {
        // Snapshot the remaining set and release its lock before touching
        // `epochs`, so we never hold both locks at once. The subscriber/producer
        // paths lock epochs-then-expected; taking only one lock at a time here
        // keeps the lock order acyclic.
        let expected_snapshot: HashSet<String> = {
            let mut expected = self.expected_sinks.lock();
            if !expected.remove(sink_id) {
                // Unknown sink or already removed — nothing to do.
                return;
            }
            expected.clone()
        };
        // Deliberate relaxation: two sinks completing concurrently may each
        // snapshot before the other's removal lands, so a snapshot can be
        // stale-LARGER than the live set — `finalize_ready_epochs` then
        // conservatively declines to finalize, and the other call (whose
        // snapshot does reflect both removals) finishes the job. Snapshots are
        // never stale-smaller, so nothing finalizes early.
        info!(
            "Sink completed: {} (removed from expected ack set, {} live sink(s) remain)",
            sink_id,
            expected_snapshot.len()
        );

        // Some sources end without a terminal marker. Once every sink drained,
        // the terminal checkpoint covers the tables' last rows. The subscriber
        // commits it and sends the finalizer.
        if let Some(tables) = &self.tables {
            if expected_snapshot.is_empty() && !tables.is_closed() {
                self.begin_terminal_checkpoint();
            }
            return;
        }
        let newly_finalized = finalize_ready_epochs(&self.epochs, &expected_snapshot);
        if newly_finalized.is_empty() {
            return;
        }

        // Single-sender guarantee: the transition to `Finalized` happens under
        // the epochs lock (here in `finalize_ready_epochs`, or in the
        // subscriber's ack arm), and only the path that performed the
        // transition broadcasts the Finalizer — the ack arm no-ops on an
        // already-`Finalized` epoch. Even if a duplicate ever slipped through,
        // every Finalizer consumer is idempotent (offset commits, state saves,
        // `DELETE <= N-1` truncation).
        let metrics_recorder = get_checkpoint_metrics_recorder();
        for epoch in newly_finalized {
            metrics_recorder.record_count("checkpoint_epochs_succeeded", 1);
            metrics_recorder.record_count("checkpoint_finalizers_sent", 1);
            info!("Epoch {} finalized after sink completion", epoch.0);
        }
        self.changed.notify_waiters();
        record_in_flight_gauge(&self.epochs, &metrics_recorder);
    }

    /// Mark a sink as failed. It stays expected, so that no epoch it did not ack
    /// finalizes, but the sources stop waiting for one.
    pub fn sink_failed(&self, sink_id: &str) {
        self.failed_sinks.lock().insert(sink_id.to_string());
        self.changed.notify_waiters();
    }

    /// Whether every epoch in flight lacks the ack of a failed sink, so none will
    /// finalize. The finalizers of earlier epochs were sent by then.
    pub(crate) fn is_stuck(&self) -> bool {
        let failed = self.failed_sinks.lock().clone();
        !failed.is_empty()
            && self.epochs.lock().values().all(|state| match state {
                EpochState::Started { .. } | EpochState::Finalized => true,
                EpochState::InProgress { acked_sinks, .. }
                | EpochState::TimedOut { acked_sinks, .. } => !failed.is_subset(acked_sinks),
            })
    }

    /// Begin the terminal checkpoint: the single final epoch, which covers all
    /// data before the pipeline tears down. It begins once no source reads any
    /// more, or on shutdown. A source that ends earlier takes part in the next
    /// periodic checkpoint instead, see [`Self::last_checkpoint`], so that those
    /// go on for the others. The caller must emit the returned epoch as a
    /// `Marker` on a final (synthetic) batch so it flows to the sinks after the
    /// last data.
    ///
    /// Setting `terminal_started` first, then minting and inserting under the
    /// epochs lock, prevents the timer producer from clearing this epoch: the
    /// producer re-checks `terminal_started` under the same lock before it
    /// clears/inserts, so it can never race a fresh timer epoch over the
    /// terminal one. Idempotent: a second call returns the existing terminal
    /// epoch.
    pub fn begin_terminal_checkpoint(&self) -> CheckpointEpoch {
        self.terminal_started.store(true, Ordering::SeqCst);

        // Lock order: `epochs` then `terminal_epoch` — the ONE place both are
        // held at once, which makes this order the pipeline-wide invariant.
        // Every other path must either take `terminal_epoch` alone and drop it
        // before touching `epochs` (see `await_terminal_finalized` /
        // `is_terminal_finalized`), or nest inside `epochs` like here.
        let mut epochs = self.epochs.lock();
        if let Some(existing) = self.terminal_epoch.lock().clone() {
            return existing;
        }
        // In-flight timer epochs are RETAINED alongside the terminal epoch
        // (they used to be dropped here). Their markers were broadcast before
        // terminal began and are still riding batches through the pipeline,
        // so acks for them keep arriving — the subscriber's ack arm handles
        // any epoch in this map, so a late-acked timer epoch still finalizes
        // and its Finalizer still commits durable state (Kafka offsets,
        // ClickHouse split state) for branches that are still producing.
        // Dropping them threw that last periodic checkpoint away and widened
        // the §5.4 replay window by up to one checkpoint interval per branch
        // for no benefit.
        //
        // An epoch whose remaining markers can no longer reach a sink (its
        // source stopped without them) never finalizes: the run loop and the
        // sources await the terminal epoch from here on, so the sweep marks it
        // `TimedOut` (a `checkpoint_epochs_failed` metric), and the terminal
        // epoch's finalization prunes it, as does the retained-epoch cap.
        //
        // Skipped Finalizers remain safe for every audited consumer (all
        // fire-and-forget; none matches an exact epoch in a way that can
        // stall):
        // - Kafka source: exact-match offset lookup with a silent no-op on
        //   miss; commits are cumulative, so the next finalized epoch covers
        //   any skipped one (bounded replay, never a wait).
        // - ClickHouse source: persists the split recorded at the finalized
        //   epoch's Marker (`SourcePositions`), dropping older ones;
        //   a skipped epoch delays persistence to the next one.
        // - Postgres sink: range truncation (`DELETE <= N-1`).
        // - Plugin operators/sinks: Finalizers are forwarded to the plugin,
        //   whose contract requires idempotent, non-blocking handling.
        // Any FUTURE consumer must follow the same rule: never gate progress
        // on receiving the Finalizer for one specific epoch.
        let epoch_num = self.next_epoch.fetch_add(1, Ordering::SeqCst);
        let terminal = CheckpointEpoch(epoch_num);
        epochs.insert(
            terminal.clone(),
            EpochState::Started {
                created_at: Instant::now(),
            },
        );
        *self.terminal_epoch.lock() = Some(terminal.clone());
        info!("Begin terminal checkpoint: epoch {}", terminal.0);
        terminal
    }

    /// Resolve once the terminal checkpoint has finalized (all live sinks
    /// acked it). Returns immediately if no terminal checkpoint was begun, or
    /// once a source closed the tables' checkpoints without one.
    ///
    /// Ordering requirement: this is "wait for the terminal checkpoint that
    /// EXISTS", not "wait for one to appear" — a caller that races ahead of
    /// [`Self::begin_terminal_checkpoint`] falls through the `None` arm and
    /// skips the wait entirely. Callers must therefore hold the same
    /// `CheckpointControl` that minted the terminal epoch and only await
    /// AFTER `begin_terminal_checkpoint` returned, or gate on a signal that
    /// implies it (as the run loop does: it awaits only after every sink future
    /// drained, which the `begin` call of the last source precedes).
    pub async fn await_terminal_finalized(&self) {
        loop {
            let terminal = self.terminal_epoch.lock().clone();
            match terminal {
                None => return,
                Some(epoch) => {
                    if matches!(self.epochs.lock().get(&epoch), Some(EpochState::Finalized)) {
                        return;
                    }
                    if let Some(tables) = &self.tables
                        && tables.is_closed()
                        && tables.close().await.is_ok_and(|last| last < epoch.0)
                    {
                        return;
                    }
                }
            }
            // Wake immediately on a finalization (every transition to
            // `Finalized` calls `notify_waiters`), with a coarse fallback poll
            // so an edge lost between the state check above and waiter
            // registration can never wedge the wait. 200ms is deliberate:
            // rare enough to be free, and worst-case latency only applies to
            // the lost-edge race — the notify path is the fast path. Don't
            // tighten it into a busy-poll or widen it into drain latency.
            tokio::select! {
                _ = self.changed.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
        }
    }

    /// Sink ids still expected to ack the terminal epoch, sorted. Empty when
    /// no terminal checkpoint was begun or it already finalized. Diagnostic
    /// only — the answer can be stale by the time the caller logs it, so it
    /// must not gate control flow.
    pub fn pending_terminal_ack_sinks(&self) -> Vec<String> {
        // One lock at a time (see the impl-level lock discipline): clone the
        // terminal epoch, then the expected set, then inspect epochs.
        let terminal = self.terminal_epoch.lock().clone();
        let Some(epoch) = terminal else {
            return Vec::new();
        };
        let expected: HashSet<String> = self.expected_sinks.lock().clone();
        let epochs = self.epochs.lock();
        unacked_sinks(epochs.get(&epoch), &expected)
    }

    /// Returns true if a terminal checkpoint was begun and has finalized.
    pub fn is_terminal_finalized(&self) -> bool {
        // Bind (and drop) the terminal_epoch guard BEFORE locking epochs: a
        // match-scrutinee temporary lives to the end of the match, which would
        // acquire terminal_epoch -> epochs and invert
        // begin_terminal_checkpoint's epochs -> terminal_epoch order (silent
        // parking_lot deadlock). Same pattern as await_terminal_finalized.
        let terminal = self.terminal_epoch.lock().clone();
        match terminal {
            None => false,
            Some(epoch) => matches!(self.epochs.lock().get(&epoch), Some(EpochState::Finalized)),
        }
    }
}

/// Expected sinks that have not acked an epoch in `state`, sorted. A missing
/// epoch (no acks yet, or already dropped) counts as unacked by every sink.
fn unacked_sinks(state: Option<&EpochState>, expected: &HashSet<String>) -> Vec<String> {
    let mut pending: Vec<String> = match state {
        Some(EpochState::Finalized) => Vec::new(),
        Some(
            EpochState::InProgress { acked_sinks, .. } | EpochState::TimedOut { acked_sinks, .. },
        ) => expected
            .iter()
            .filter(|s| !acked_sinks.contains(*s))
            .cloned()
            .collect(),
        Some(EpochState::Started { .. }) | None => expected.iter().cloned().collect(),
    };
    pending.sort();
    pending
}

/// `state` label for an unacked epoch: `started` means no sink acked (its
/// Marker may never have reached a source); `in_progress` means some did.
fn unacked_state_label(state: Option<&EpochState>) -> &'static str {
    match state {
        None | Some(EpochState::Started { .. }) => "started",
        Some(EpochState::InProgress { .. } | EpochState::Finalized) => "in_progress",
        Some(EpochState::TimedOut { acked_sinks, .. }) if acked_sinks.is_empty() => "started",
        Some(EpochState::TimedOut { .. }) => "in_progress",
    }
}

/// Count a failed epoch against every sink that never acked it, so a stuck
/// sink is identifiable while `checkpoint_epochs_failed` stays one per epoch.
fn record_unacked_by_sink(
    metrics_recorder: &ControlPlaneMetricsRecorder,
    state: &str,
    sinks: &[String],
) {
    for sink_id in sinks {
        metrics_recorder.record_count_w_tags(
            "checkpoint_epochs_unacked_by_sink",
            1,
            vec![("sink_id", sink_id.as_str()), ("state", state)],
        );
    }
}

/// An epoch the timeout sweep expired, with the sinks it was still waiting on.
#[derive(Debug, PartialEq)]
struct TimedOutEpoch {
    epoch: CheckpointEpoch,
    state: &'static str,
    unacked: Vec<String>,
}

/// Expire timed-out epochs into `TimedOut`, snapshotting each one's unacked
/// sinks first.
fn expire_timed_out_epochs(
    epochs: &mut BTreeMap<CheckpointEpoch, EpochState>,
    expected: &HashSet<String>,
    timeout: Duration,
    exempt: &[CheckpointEpoch],
) -> Vec<TimedOutEpoch> {
    timed_out_epochs(epochs, timeout, exempt)
        .into_iter()
        .filter_map(|epoch| {
            let state = epochs.get_mut(&epoch)?;
            let timed_out = TimedOutEpoch {
                state: unacked_state_label(Some(state)),
                unacked: unacked_sinks(Some(state), expected),
                epoch,
            };
            *state = match std::mem::replace(state, EpochState::Finalized) {
                EpochState::Started { created_at } => EpochState::TimedOut {
                    acked_sinks: HashSet::new(),
                    created_at,
                },
                EpochState::InProgress {
                    acked_sinks,
                    created_at,
                } => EpochState::TimedOut {
                    acked_sinks,
                    created_at,
                },
                done @ (EpochState::TimedOut { .. } | EpochState::Finalized) => done,
            };
            Some(timed_out)
        })
        .collect()
}

/// Drop every unfinalized epoch older than the just-finalized `finalized`.
/// Its Finalizer already covers them (commits are cumulative), and a late
/// Finalizer for an older epoch would move Kafka commits backwards.
fn prune_superseded_epochs(
    epochs: &mut BTreeMap<CheckpointEpoch, EpochState>,
    finalized: &CheckpointEpoch,
) {
    epochs.retain(|epoch, state| epoch >= finalized || matches!(state, EpochState::Finalized));
}

// ponytail: fixed cap. Dropping is safe because commits are cumulative (see
// the Finalizer contract above); 64 × (timeout + interval) ≈ 5.9 h of Marker
// latency at 300 s vs. 28 min seen in prod. Derive it from observed latency if
// that ceiling is ever hit.
const MAX_RETAINED_TIMED_OUT_EPOCHS: usize = 64;
const _: () = assert!(MAX_RETAINED_TIMED_OUT_EPOCHS >= 8);

/// Keep only `TimedOut` epochs (a late ack can still finalize them), at most
/// `max` of them, dropping the oldest first.
fn retain_timed_out_epochs(epochs: &mut BTreeMap<CheckpointEpoch, EpochState>, max: usize) {
    epochs.retain(|_, state| matches!(state, EpochState::TimedOut { .. }));
    while epochs.len() > max {
        epochs.pop_first();
    }
}

/// Lets a test interleave another finalization at the exact point where
/// `finalize_ready_epochs` broadcasts its Finalizers.
#[cfg(test)]
static BEFORE_FINALIZER_SEND_HOOK: Mutex<Option<Box<dyn Fn() + Send>>> = Mutex::new(None);

#[cfg(test)]
fn run_before_finalizer_send_hook() {
    if let Some(hook) = BEFORE_FINALIZER_SEND_HOOK.lock().as_ref() {
        hook();
    }
}

/// Transition every non-finalized epoch that the given (already shrunk)
/// expected-sink set has fully acked into `Finalized` and broadcast their
/// Finalizers, returning the newly finalized epochs.
fn finalize_ready_epochs(
    epochs: &Arc<Mutex<BTreeMap<CheckpointEpoch, EpochState>>>,
    expected: &HashSet<String>,
) -> Vec<CheckpointEpoch> {
    let mut newly_finalized = Vec::new();
    let mut epochs_guard = epochs.lock();
    for (epoch, state) in epochs_guard.iter_mut() {
        let is_complete = match state {
            // A Started epoch has no acks yet; it can only be considered
            // complete if no sinks remain to ack it at all.
            EpochState::Started { .. } => expected.is_empty(),
            EpochState::InProgress { acked_sinks, .. }
            | EpochState::TimedOut { acked_sinks, .. } => {
                expected.iter().all(|s| acked_sinks.contains(s))
            }
            EpochState::Finalized => false,
        };
        if is_complete {
            *state = EpochState::Finalized;
            newly_finalized.push(epoch.clone());
        }
    }
    if let Some(newest) = newly_finalized.last() {
        prune_superseded_epochs(&mut epochs_guard, newest);
    }
    #[cfg(test)]
    run_before_finalizer_send_hook();
    // Sent before the guard drops so a concurrent ack-arm finalization of a
    // newer epoch cannot broadcast first.
    for epoch in &newly_finalized {
        let _ = send(
            CHECKPOINT_COORDINATOR_CHANNEL,
            CheckpointMessage::Finalizer(epoch.clone()),
        );
    }
    newly_finalized
}

/// Collect the epochs a timeout sweep should expire: `Started`/`InProgress`
/// epochs older than `timeout`, excluding the `exempt` ones: the terminal epoch
/// (its lifecycle is owned by the shutdown path's bounded wait) and the one
/// tables staged and still have to commit.
///
/// Extracted as a free function so the expiry decision is unit-testable
/// without driving the timeout task's sleep loop.
fn timed_out_epochs(
    epochs: &BTreeMap<CheckpointEpoch, EpochState>,
    timeout: Duration,
    exempt: &[CheckpointEpoch],
) -> Vec<CheckpointEpoch> {
    epochs
        .iter()
        .filter(|(epoch, state)| match state {
            EpochState::Started { created_at } | EpochState::InProgress { created_at, .. } => {
                created_at.elapsed() > timeout && !exempt.contains(epoch)
            }
            EpochState::TimedOut { .. } | EpochState::Finalized => false,
        })
        .map(|(epoch, _)| epoch.clone())
        .collect()
}

/// Record the current number of non-finalized epochs as a gauge metric.
/// Acquires the epochs lock internally, so callers must NOT hold it.
fn record_in_flight_gauge(
    epochs: &Arc<Mutex<BTreeMap<CheckpointEpoch, EpochState>>>,
    metrics_recorder: &ControlPlaneMetricsRecorder,
) {
    let epochs_guard = epochs.lock();
    let in_flight = epochs_guard
        .values()
        .filter(|s| !matches!(s, EpochState::Finalized))
        .count();
    metrics_recorder.record_gauge("checkpoint_epochs_in_flight", in_flight as u64);
}

/// The checkpoint coordinator is responsible for managing checkpoint epochs and acknowledgments
/// from the topology nodes. It will periodically send out checkpoint markers and finalize epochs
/// when all expected acknowledgments are received.
impl CheckpointCoordinator {
    pub fn new() -> Self {
        Self::with_timeout(DEFAULT_CHECKPOINT_TIMEOUT_SEC)
    }

    pub fn with_timeout(timeout_sec: u64) -> Self {
        Self {
            epochs: Arc::new(Mutex::new(BTreeMap::new())),
            next_epoch: Arc::new(AtomicU64::new(1)),
            tables: None,
            expected_sinks: Arc::new(Mutex::new(HashSet::new())),
            terminal_started: Arc::new(AtomicBool::new(false)),
            terminal_epoch: Arc::new(Mutex::new(None)),
            failed_sinks: Arc::default(),
            reading: Arc::default(),
            changed: Arc::default(),
            running: Arc::new(AtomicBool::new(false)),
            handles: Vec::new(),
            subscriber_id: None,
            timeout_sec,
        }
    }

    /// Commits `tables` with every checkpoint. Epochs continue from their last
    /// committed one.
    pub fn set_tables(&mut self, tables: Arc<TableCheckpoints>) -> Result<()> {
        self.next_epoch.store(tables.epoch()? + 1, Ordering::SeqCst);
        self.tables = Some(tables);
        Ok(())
    }

    /// Returns a cloneable control handle for signalling lifecycle events
    /// (sink completion, beginning the terminal checkpoint) from outside the
    /// coordinator's tasks. The handle shares the coordinator's state, so it is
    /// valid before or after [`CheckpointCoordinator::start`].
    pub fn control(&self) -> CheckpointControl {
        CheckpointControl {
            tables: self.tables.clone(),
            epochs: Arc::clone(&self.epochs),
            expected_sinks: Arc::clone(&self.expected_sinks),
            next_epoch: Arc::clone(&self.next_epoch),
            terminal_started: Arc::clone(&self.terminal_started),
            terminal_epoch: Arc::clone(&self.terminal_epoch),
            failed_sinks: Arc::clone(&self.failed_sinks),
            reading: Arc::clone(&self.reading),
            changed: Arc::clone(&self.changed),
        }
    }

    pub fn start(&mut self, sender_interval_sec: u64, expected_sinks: Vec<String>) {
        let num_of_expected_acks = expected_sinks.len() as u32;
        info!(
            "Starting checkpoint coordinator, interval: {}s, acks: {}, sinks: {:?}, timeout: {}s",
            sender_interval_sec, num_of_expected_acks, expected_sinks, self.timeout_sec
        );

        self.running.store(true, Ordering::SeqCst);

        // Populate the shared expected-ack set in place (rather than replacing
        // the Arc) so any control handle taken before `start` observes it.
        *self.expected_sinks.lock() = expected_sinks.into_iter().collect();
        let expected_sinks = Arc::clone(&self.expected_sinks);

        let (receiver, subscriber_id) = subscribe_with_id(CHECKPOINT_COORDINATOR_CHANNEL);
        self.subscriber_id = Some(subscriber_id);
        let epochs = Arc::clone(&self.epochs);
        let running = Arc::clone(&self.running);
        let expected_sinks_sub = Arc::clone(&expected_sinks);
        let terminal_epoch = Arc::clone(&self.terminal_epoch);
        let changed_sub = Arc::clone(&self.changed);

        // Sanctioned: structured concurrency — the handle is stored on self
        // and joined by `stop()`, which the run loop awaits under the budget.
        let tables = self.tables.clone();
        #[allow(clippy::disallowed_methods)]
        let subscriber_handle = tokio::spawn(async move {
            let metrics_recorder = get_checkpoint_metrics_recorder();
            // The last epoch that the table backend left to a later one.
            let mut skipped = 0;

            while running.load(Ordering::SeqCst) {
                match receiver.recv_timeout(Duration::from_millis(100)) {
                    Ok(CheckpointMessage::Ack { epoch, sink_id }) => {
                        debug!(
                            "[CheckpointCoordinator] Received checkpoint ACK for epoch: {} from sink: {}",
                            epoch.0, sink_id
                        );

                        // Warn if this sink_id is not in the expected list
                        {
                            let expected = expected_sinks_sub.lock();
                            if !expected.contains(&sink_id) {
                                warn!(
                                    "Received ack from unexpected sink '{}' for epoch {} (expected: {:?})",
                                    sink_id, epoch.0, *expected
                                );
                                continue;
                            }
                        }

                        // Record ack received metric
                        metrics_recorder.record_count_w_tags(
                            "checkpoint_acks_received",
                            1,
                            vec![("sink_id", sink_id.as_str())],
                        );

                        let mut finalized_epoch_duration = None;
                        let mut first_ack = false;

                        // Only lock for the brief state modification
                        {
                            let mut epochs_guard = epochs.lock();
                            if let Some(state) = epochs_guard.get_mut(&epoch) {
                                match state {
                                    EpochState::Started { created_at } => {
                                        let ack_latency = created_at.elapsed();
                                        metrics_recorder.record_time_w_tags(
                                            "checkpoint_per_sink_ack_latency",
                                            ack_latency,
                                            vec![("sink_id", sink_id.as_str())],
                                        );

                                        first_ack = true;
                                        let acked_sinks = HashSet::from([sink_id.clone()]);
                                        let ack_count = acked_sinks.len() as u32;
                                        info!(
                                            "Epoch {} ack {}/{} from '{}' (age {:?})",
                                            epoch.0,
                                            ack_count,
                                            num_of_expected_acks,
                                            sink_id,
                                            ack_latency
                                        );

                                        let is_complete = expected_sinks_sub
                                            .lock()
                                            .iter()
                                            .all(|s| acked_sinks.contains(s));
                                        if is_complete && tables.is_none() {
                                            finalized_epoch_duration = Some(ack_latency);
                                            *state = EpochState::Finalized;
                                        } else {
                                            *state = EpochState::InProgress {
                                                acked_sinks,
                                                created_at: *created_at,
                                            };
                                        }
                                    }
                                    EpochState::InProgress {
                                        acked_sinks,
                                        created_at,
                                    }
                                    | EpochState::TimedOut {
                                        acked_sinks,
                                        created_at,
                                    } => {
                                        let ack_latency = created_at.elapsed();
                                        metrics_recorder.record_time_w_tags(
                                            "checkpoint_per_sink_ack_latency",
                                            ack_latency,
                                            vec![("sink_id", sink_id.as_str())],
                                        );

                                        first_ack = acked_sinks.insert(sink_id.clone());
                                        let ack_count = acked_sinks.len() as u32;
                                        info!(
                                            "Epoch {} ack {}/{} from '{}' (age {:?})",
                                            epoch.0,
                                            ack_count,
                                            num_of_expected_acks,
                                            sink_id,
                                            ack_latency
                                        );

                                        let is_complete = expected_sinks_sub
                                            .lock()
                                            .iter()
                                            .all(|s| acked_sinks.contains(s));
                                        if is_complete && tables.is_none() {
                                            finalized_epoch_duration = Some(created_at.elapsed());
                                            *state = EpochState::Finalized;
                                        }
                                    }
                                    EpochState::Finalized => {
                                        debug!(
                                            "Received ack from '{}' for finalized epoch: {}",
                                            sink_id, epoch.0
                                        );
                                    }
                                }
                            } else {
                                warn!(
                                    "Received ack from '{}' for unknown epoch: {} (not in epochs map)",
                                    sink_id, epoch.0
                                );
                            }
                            if finalized_epoch_duration.is_some() {
                                prune_superseded_epochs(&mut epochs_guard, &epoch);
                                info!("Epoch finalized: {}", epoch.0);
                                // Sent under the epochs lock so Finalizers
                                // leave in finalization order. Best-effort: a
                                // receiver dropped during shutdown must not
                                // panic the coordinator.
                                let _ = send(
                                    CHECKPOINT_COORDINATOR_CHANNEL,
                                    CheckpointMessage::Finalizer(epoch.clone()),
                                );
                            }
                        }

                        if first_ack {
                            delivery::record_ack(&epoch, &sink_id);
                        }

                        if let Some(epoch_duration) = finalized_epoch_duration {
                            metrics_recorder
                                .record_time("checkpoint_epoch_duration", epoch_duration);

                            metrics_recorder.record_count("checkpoint_epochs_succeeded", 1);
                            metrics_recorder.record_count("checkpoint_finalizers_sent", 1);

                            changed_sub.notify_waiters();

                            record_in_flight_gauge(&epochs, &metrics_recorder);
                        }
                    }
                    Ok(CheckpointMessage::SourceComplete(source_name)) => {
                        info!("Source completed: {}", source_name);
                        // SourceComplete messages are handled by the channel system directly during send calls.
                        // No additional processing needed here.
                    }
                    Ok(_) => {} // Ignore other messages
                    Err(RecvTimeoutError::Timeout) => {
                        // Short sleep to yield CPU
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    Err(e) => {
                        error!("Error receiving message: {:?}", e);
                    }
                }
                if let Some(tables) = tables.as_ref().filter(|tables| !tables.is_closed()) {
                    let ready = {
                        let epochs = epochs.lock();
                        let terminal = terminal_epoch.lock().clone();
                        let sinks = expected_sinks_sub.lock();
                        epochs
                            .range(CheckpointEpoch(skipped + 1)..)
                            .filter_map(|(epoch, state)| {
                                let (acked, created_at) = match state {
                                    EpochState::Started { created_at } => (false, created_at),
                                    EpochState::InProgress {
                                        acked_sinks,
                                        created_at,
                                    }
                                    | EpochState::TimedOut {
                                        acked_sinks,
                                        created_at,
                                    } => (sinks.is_subset(acked_sinks), created_at),
                                    EpochState::Finalized => return None,
                                };
                                // With no sink left the commit takes the tables'
                                // last rows, which only the terminal epoch covers.
                                let ready = if sinks.is_empty() {
                                    terminal.as_ref() == Some(epoch)
                                } else {
                                    acked
                                };
                                ready.then(|| (epoch.clone(), *created_at))
                            })
                            .next_back()
                            .map(|(epoch, started)| (epoch, started, sinks.clone()))
                    };
                    if let Some((epoch, created_at, live)) = ready {
                        match tables.commit(epoch.0, &live).await {
                            Ok(false) => {
                                skipped = epoch.0;
                                continue;
                            }
                            Ok(true) => {}
                            Err(error) => {
                                error!("table checkpoint {} failed: {error}", epoch.0);
                                metrics_recorder.record_count("checkpoint_epochs_failed", 1);
                                tables.fail(format!("checkpoint {}: {error}", epoch.0));
                                break;
                            }
                        }
                        // It covers every earlier epoch.
                        let mut guard = epochs.lock();
                        for (_, state) in guard.range_mut(..=epoch.clone()) {
                            *state = EpochState::Finalized;
                        }
                        drop(guard);
                        metrics_recorder
                            .record_time("checkpoint_epoch_duration", created_at.elapsed());
                        metrics_recorder.record_count("checkpoint_finalizers_sent", 1);
                        record_in_flight_gauge(&epochs, &metrics_recorder);
                        info!("Table checkpoint committed: {}", epoch.0);
                        let _ = send(
                            CHECKPOINT_COORDINATOR_CHANNEL,
                            CheckpointMessage::Finalizer(epoch),
                        );
                        changed_sub.notify_waiters();
                        metrics_recorder.record_count("checkpoint_epochs_succeeded", 1);
                    }
                }
            }
        });
        self.handles.push(subscriber_handle);

        let epochs = Arc::clone(&self.epochs);
        let running = Arc::clone(&self.running);
        let next_epoch_counter = Arc::clone(&self.next_epoch);
        let expected_sinks_prod = Arc::clone(&expected_sinks);
        let terminal_started_prod = Arc::clone(&self.terminal_started);
        let changed_prod = Arc::clone(&self.changed);
        let tables = self.tables.clone();

        // Sanctioned: structured concurrency — the handle is stored on self
        // and joined by `stop()`, which the run loop awaits under the budget.
        #[allow(clippy::disallowed_methods)]
        let producer_handle = tokio::spawn(async move {
            let metrics_recorder = get_checkpoint_metrics_recorder();
            // Kept across iterations until it resolves: a wakeup that arrives
            // while an epoch is in flight must start the next one.
            let mut wanted = tables.as_ref().map(|tables| tables.checkpoint_wanted());

            while running.load(Ordering::SeqCst) {
                let sleep_start = Instant::now();
                debug!(
                    "Checkpoint producer starting interval sleep ({}s)",
                    sender_interval_sec
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(sender_interval_sec)) => {}
                    result = async {
                        match &mut wanted {
                            Some(wanted) => wanted.await,
                            None => std::future::pending().await,
                        }
                    } => {
                        let Some(tables) = &tables else { continue };
                        if let Err(error) = result {
                            tables.fail(error.to_string());
                            break;
                        }
                        wanted = Some(tables.checkpoint_wanted());
                        info!("The table backend asked for a checkpoint");
                    }
                    _ = async {
                        while running.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    } => {
                        // running flag changed to false, exit early
                        break;
                    }
                }

                let sleep_elapsed = sleep_start.elapsed();
                if sleep_elapsed > Duration::from_secs(sender_interval_sec + 5) {
                    warn!(
                        "Checkpoint producer sleep took {:?}, expected {}s",
                        sleep_elapsed, sender_interval_sec
                    );
                } else {
                    debug!("Checkpoint producer sleep took {:?}", sleep_elapsed);
                }

                if !running.load(Ordering::SeqCst) {
                    break;
                }

                // A terminal checkpoint has begun (no source reads any more or
                // shutdown was requested). Stop the timer producer: the terminal
                // epoch is the only one that should exist now, and the source
                // will not produce more data for a fresh timer marker to ride.
                if terminal_started_prod.load(Ordering::SeqCst) {
                    debug!("Terminal checkpoint started; stopping timer producer");
                    break;
                }

                // Wait for the previous epoch to finalize or time out before creating a new
                // one, and for the tables to commit what they staged
                let finalization_start = Instant::now();
                let mut last_log = Instant::now();
                debug!("Checkpoint producer checking for previous epoch finalization");
                loop {
                    let (last_epoch_finalized, epoch_debug) = {
                        let epochs_guard = epochs.lock();
                        let entry = epochs_guard.iter().next_back();
                        let finalized = entry.is_none_or(|(_, state)| match state {
                            EpochState::Finalized | EpochState::TimedOut { .. } => true,
                            EpochState::Started { .. } | EpochState::InProgress { .. } => false,
                        }) && tables.as_ref().is_none_or(|tables| {
                            tables
                                .awaiting_commit(&expected_sinks_prod.lock())
                                .is_none()
                        });
                        let debug_info = entry
                            .map(|(e, state)| format!("epoch={}, state={:?}", e.0, state))
                            .unwrap_or_else(|| "no epochs".to_string());
                        (finalized, debug_info)
                    };

                    if last_epoch_finalized {
                        break;
                    }

                    // Log epoch state every 10 seconds while waiting, including missing sinks
                    if last_log.elapsed() > Duration::from_secs(10) {
                        let missing_sinks = {
                            let epochs_guard = epochs.lock();
                            let expected = expected_sinks_prod.lock().clone();
                            unacked_sinks(epochs_guard.values().next_back(), &expected)
                        };
                        warn!(
                            "Checkpoint producer still waiting for finalization ({:?} elapsed): {} — missing sinks: {:?}",
                            finalization_start.elapsed(),
                            epoch_debug,
                            missing_sinks
                        );
                        last_log = Instant::now();
                    }

                    tokio::time::sleep(Duration::from_millis(100)).await;

                    if !running.load(Ordering::SeqCst) {
                        return;
                    }
                }

                let finalization_elapsed = finalization_start.elapsed();
                metrics_recorder.record_time("checkpoint_finalization_wait", finalization_elapsed);
                if finalization_elapsed > Duration::from_secs(5) {
                    warn!(
                        "Checkpoint producer waited {:?} for previous epoch to finalize",
                        finalization_elapsed
                    );
                } else {
                    debug!(
                        "Checkpoint producer finalization check took {:?}",
                        finalization_elapsed
                    );
                }

                let created_at = Instant::now();
                let created_at_ms = now_ms();
                // Mint and insert under the epochs lock, re-checking the terminal
                // flag inside that same critical section. `begin_terminal_checkpoint`
                // sets the flag and inserts its epoch under this same lock
                // (in-flight timer epochs are RETAINED, not cleared — late acks
                // still finalize them), so this re-check guarantees a fresh
                // timer epoch can never race in after the terminal epoch began.
                let new_epoch = {
                    let mut epochs_guard = epochs.lock();
                    if terminal_started_prod.load(Ordering::SeqCst) {
                        debug!("Terminal checkpoint started; stopping timer producer");
                        break;
                    }
                    let epoch_num = next_epoch_counter.fetch_add(1, Ordering::SeqCst);
                    let new_epoch = CheckpointEpoch(epoch_num);
                    retain_timed_out_epochs(&mut epochs_guard, MAX_RETAINED_TIMED_OUT_EPOCHS);
                    epochs_guard.insert(new_epoch.clone(), EpochState::Started { created_at });
                    new_epoch
                };

                record_in_flight_gauge(&epochs, &metrics_recorder);

                info!("Sending checkpoint with epoch: {}", new_epoch.0);
                let marker = CheckpointMessage::Marker {
                    epoch: new_epoch.clone(),
                    created_at_ms,
                };
                let sent = send_marker_in_flight(CHECKPOINT_COORDINATOR_CHANNEL, marker);
                changed_prod.notify_waiters();
                match sent {
                    Ok(successful_sends) => {
                        // Record markers sent metric
                        metrics_recorder.record_count("checkpoint_markers_sent", 1);

                        if successful_sends == 0 {
                            warn!(
                                "Checkpoint marker for epoch {} sent but no receivers were available",
                                new_epoch.0
                            );
                        } else {
                            debug!(
                                "Checkpoint marker for epoch {} sent to {} receiver(s)",
                                new_epoch.0, successful_sends
                            );
                        }
                    }
                    Err(e) => {
                        error!(
                            "Failed to send checkpoint marker for epoch {}: {:?}. \
                            If this happened outside of a shutdown scenario, it may be an issue that cause some checkpoints to be missed.",
                            new_epoch.0, e
                        );
                        // Remove the epoch from tracking since we failed to send it
                        let mut epochs_guard = epochs.lock();
                        epochs_guard.remove(&new_epoch);
                    }
                }
            }
        });
        self.handles.push(producer_handle);

        // Timeout checker task — periodically EXPIRES stalled epochs so the
        // timer producer (which waits for the newest epoch to finalize before
        // minting the next one) can never wedge permanently on an epoch whose
        // Marker was lost. A Marker is lost when the broadcast reaches no
        // source subscriber — e.g. the producer's first interval fires while a
        // large plan (many sources, plugin UDF compilation) is still being
        // built, so no source `execute()` has subscribed yet. Expiring the
        // epoch restores liveness: the next minted epoch's Marker reaches the
        // (by then live) subscribers and finalizes normally.
        //
        // An expired epoch stays in the map, because its Marker may instead be
        // queued behind a backlog (a slow handler transform) and still reach
        // every sink. Its late acks finalize it; dropping them would leave a
        // pipeline whose Markers always take longer than the timeout with no
        // checkpoint at all. Any finalization prunes the older unfinalized
        // epochs, so lost Markers don't accumulate once checkpoints succeed
        // and Finalizers stay monotonic; when nothing finalizes,
        // `MAX_RETAINED_TIMED_OUT_EPOCHS` bounds them. The terminal epoch is exempt — its
        // lifecycle is owned by the shutdown path's bounded wait. So is an epoch
        // the tables staged, see `TableCheckpoints::awaiting_commit`.
        let epochs = Arc::clone(&self.epochs);
        let expected_sinks_timeout = Arc::clone(&expected_sinks);
        let running = Arc::clone(&self.running);
        let terminal_epoch_for_timeout = Arc::clone(&self.terminal_epoch);
        let tables = self.tables.clone();
        let timeout_duration = Duration::from_secs(self.timeout_sec);
        // Sweep at half the timeout, clamped to [1s, 30s] — 30s for the
        // production default, sub-second-free short cadences for tests that
        // construct the coordinator with a small timeout.
        let check_interval = Duration::from_secs((self.timeout_sec / 2).clamp(1, 30));

        // Sanctioned: structured concurrency — the handle is stored on self
        // and joined by `stop()`, which the run loop awaits under the budget.
        #[allow(clippy::disallowed_methods)]
        let timeout_handle = tokio::spawn(async move {
            let metrics_recorder = get_checkpoint_metrics_recorder();
            let poll_interval = Duration::from_millis(500); // Poll for shutdown frequently

            while running.load(Ordering::SeqCst) {
                // Sleep in small increments to respond quickly to shutdown
                let mut elapsed = Duration::ZERO;
                while elapsed < check_interval && running.load(Ordering::SeqCst) {
                    tokio::time::sleep(poll_interval).await;
                    elapsed += poll_interval;
                }

                if !running.load(Ordering::SeqCst) {
                    break;
                }

                // Lock discipline: take `terminal_epoch` alone and drop it
                // before touching `epochs` (see the CheckpointControl lock
                // notes — only `begin_terminal_checkpoint` may hold both).
                let terminal: Option<CheckpointEpoch> =
                    { terminal_epoch_for_timeout.lock().clone() };

                // Collect, expire, and count in-flight under a single lock to
                // avoid a race where the ack handler finalizes an epoch
                // between these phases.
                let (expired, in_flight) = {
                    let mut epochs_guard = epochs.lock();
                    // epochs -> expected_sinks is the sanctioned lock order.
                    let expected = expected_sinks_timeout.lock().clone();
                    let staged = tables
                        .as_ref()
                        .and_then(|tables| tables.awaiting_commit(&expected))
                        .map(CheckpointEpoch);
                    let exempt: Vec<_> = terminal.into_iter().chain(staged).collect();
                    let expired = expire_timed_out_epochs(
                        &mut epochs_guard,
                        &expected,
                        timeout_duration,
                        &exempt,
                    );
                    let in_flight = epochs_guard
                        .values()
                        .filter(|s| !matches!(s, EpochState::Finalized))
                        .count();
                    (expired, in_flight)
                };
                metrics_recorder.record_gauge("checkpoint_epochs_in_flight", in_flight as u64);

                for TimedOutEpoch {
                    epoch,
                    state,
                    unacked,
                } in &expired
                {
                    warn!(
                        "Checkpoint epoch {} ({}) timed out after {:?} waiting on sink(s) {:?}; minting a \
                         fresh epoch (a late ack from every sink still finalizes this one)",
                        epoch.0, state, timeout_duration, unacked
                    );
                    record_unacked_by_sink(&metrics_recorder, state, unacked);
                }

                if !expired.is_empty() {
                    metrics_recorder.record_count("checkpoint_epochs_failed", expired.len() as u64);
                }
            }
        });
        self.handles.push(timeout_handle);
    }

    pub async fn stop(&mut self) {
        debug!("Stopping checkpoint coordinator");
        self.running.store(false, Ordering::SeqCst);

        for handle in std::mem::take(&mut self.handles) {
            let _ = handle.await;
        }

        // A terminal epoch that never finalized is a broken drain contract —
        // its offsets were not committed and the drained tail replays on
        // restart. It is exempt from the timeout checker (by design), so
        // without this sweep it failed without ever touching
        // `checkpoint_epochs_failed`: on a fleet monitored through metrics, a
        // shutdown that lost its tail looked purely successful. Only the
        // terminal epoch is counted — ordinary in-flight timer epochs at
        // teardown are routine (fast-exit leaves them uncommitted on purpose;
        // the replayed tail covers them). The final flush in main() exports
        // this before the process exits. Lock discipline: bind and drop the
        // terminal_epoch guard BEFORE locking epochs (see
        // is_terminal_finalized for why).
        let terminal = self.terminal_epoch.lock().clone();
        if let Some(epoch) = terminal {
            let expected: HashSet<String> = self.expected_sinks.lock().clone();
            let unacked = match self.epochs.lock().get(&epoch) {
                Some(EpochState::Finalized) => None,
                state => Some((unacked_state_label(state), unacked_sinks(state, &expected))),
            };
            if let Some((state, unacked)) = unacked {
                warn!(
                    "Terminal checkpoint epoch {} ({}) never finalized before coordinator stop (unacked sink(s): {:?}); recording it as failed (offsets stay uncommitted; the tail replays on restart)",
                    epoch.0, state, unacked
                );
                let metrics_recorder = get_checkpoint_metrics_recorder();
                metrics_recorder.record_count("checkpoint_epochs_failed", 1);
                record_unacked_by_sink(&metrics_recorder, state, &unacked);
            }
        }

        // The subscriber task has exited and dropped its receiver; remove the
        // now-dead sender from the global channel map so later sends don't fail
        // against it.
        if let Some(subscriber_id) = self.subscriber_id.take() {
            unsubscribe(CHECKPOINT_COORDINATOR_CHANNEL, subscriber_id);
        }
        forget_marker_in_flight(CHECKPOINT_COORDINATOR_CHANNEL);

        info!("Checkpoint coordinator stopped");
    }
}

impl Default for CheckpointCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

// TODO: use something more efficient than JSON, can be Rust-only
pub fn enrich_batch_metadata_with_checkpoints(
    batch_metadata: &mut HashMap<String, String>,
    messages: &[CheckpointMessage],
) {
    let serialized = serde_json::to_string(messages).unwrap_or_else(|_| "[]".to_string());
    batch_metadata.insert(CHECKPOINT_MESSAGES_KEY.to_string(), serialized);
}

pub fn extract_checkpoint_messages(
    batch_metadata: &HashMap<String, String>,
) -> Vec<CheckpointMessage> {
    if let Some(serialized) = batch_metadata.get(CHECKPOINT_MESSAGES_KEY) {
        serde_json::from_str(serialized).unwrap_or_else(|_| Vec::new())
    } else {
        Vec::new()
    }
}

/// The latest epoch among the markers in `messages`.
pub fn last_marker_epoch(messages: &[CheckpointMessage]) -> Option<CheckpointEpoch> {
    messages
        .iter()
        .filter_map(|message| match message {
            CheckpointMessage::Marker { epoch, .. } => Some(epoch.clone()),
            _ => None,
        })
        .max()
}

/// Remove checkpoint messages metadata from a record batch, preserving all other metadata and data.
///
/// This is used by the batch accumulator to strip checkpoint markers from remainder slices
/// after a batch is split, preventing duplicate checkpoint acks.
pub fn strip_checkpoint_messages(batch: &RecordBatch) -> RecordBatch {
    let mut metadata = batch.schema().metadata().clone();
    if metadata.remove(CHECKPOINT_MESSAGES_KEY).is_some() {
        let schema = Arc::new(Schema::new_with_metadata(
            batch.schema().fields().clone(),
            metadata,
        ));
        RecordBatch::try_new(schema, batch.columns().to_vec()).unwrap_or_else(|_| batch.clone())
    } else {
        batch.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoints::sources::testing::Ended;
    use crate::plugin::test_plugins::plugin_tables;

    fn marker(epoch: u64) -> CheckpointMessage {
        CheckpointMessage::Marker {
            epoch: CheckpointEpoch(epoch),
            created_at_ms: 0,
        }
    }

    fn epochs_of(messages: &[CheckpointMessage]) -> Vec<u64> {
        messages
            .iter()
            .filter_map(|m| match m {
                CheckpointMessage::Marker { epoch, .. } => Some(epoch.0),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn aligner_releases_a_marker_only_after_every_input_delivers_it() {
        let mut aligner = MarkerAligner::new(2);
        assert!(
            aligner.observe(vec![marker(1)]).is_empty(),
            "one of two inputs is not enough"
        );
        assert_eq!(
            epochs_of(&aligner.observe(vec![marker(1)])),
            vec![1],
            "the second copy completes the epoch"
        );
    }

    #[test]
    fn aligner_absorbs_a_late_copy_of_an_already_released_epoch() {
        let mut aligner = MarkerAligner::new(2);
        aligner.observe(vec![marker(1)]);
        assert_eq!(epochs_of(&aligner.observe(vec![marker(1)])), vec![1]);
        // A third copy (e.g. from an input that ended and was re-counted) must
        // not release the epoch a second time — that would break the
        // "at most one copy per stream per epoch" invariant the sink ack relies on.
        assert!(aligner.observe(vec![marker(1)]).is_empty());
    }

    #[test]
    fn aligner_releases_an_epoch_an_ended_input_never_delivered() {
        let mut aligner = MarkerAligner::new(2);
        assert!(aligner.observe(vec![marker(7)]).is_empty());
        assert_eq!(
            epochs_of(&aligner.input_done(LastDelivered::of(&[marker(6)]))),
            vec![7],
            "an input that ended before epoch 7 can no longer withhold it"
        );
    }

    /// Counting alone, the ended input's own copy would stand in for the
    /// other input's once the ended one stopped being required.
    #[test]
    fn aligner_waits_for_the_others_when_an_input_ends_after_delivering_an_epoch() {
        let mut aligner = MarkerAligner::new(2);
        assert!(aligner.observe(vec![marker(5)]).is_empty());
        assert!(
            aligner
                .input_done(LastDelivered::of(&[marker(5)]))
                .is_empty(),
            "the other input has not delivered epoch 5"
        );
        assert_eq!(epochs_of(&aligner.observe(vec![marker(5)])), vec![5]);
    }

    #[test]
    fn aligner_releases_every_pending_epoch_once_all_inputs_ended() {
        let mut aligner = MarkerAligner::new(2);
        aligner.observe(vec![marker(5)]);
        aligner.input_done(LastDelivered::of(&[marker(5)]));
        assert_eq!(
            epochs_of(&aligner.input_done(LastDelivered::of(&[marker(5)]))),
            vec![5],
            "no copy can arrive any more"
        );
    }

    #[test]
    fn aligner_releases_later_epochs_at_the_reduced_input_count() {
        let mut aligner = MarkerAligner::new(2);
        aligner.input_done(LastDelivered::default());
        assert_eq!(
            epochs_of(&aligner.observe(vec![marker(3)])),
            vec![3],
            "with one input left a single copy completes the epoch"
        );
    }

    fn finalizer(epoch: u64) -> CheckpointMessage {
        CheckpointMessage::Finalizer(CheckpointEpoch(epoch))
    }

    fn finalizers_of(messages: &[CheckpointMessage]) -> Vec<u64> {
        messages
            .iter()
            .filter_map(|m| match m {
                CheckpointMessage::Finalizer(epoch) => Some(epoch.0),
                _ => None,
            })
            .collect()
    }

    /// Each input of a merge saves its own position before it forwards the
    /// finalizer, and a sink deletes what it needs until all of them did.
    #[test]
    fn aligner_releases_a_finalizer_only_after_every_input_delivers_it() {
        let mut aligner = MarkerAligner::new(2);
        assert!(aligner.observe(vec![finalizer(1)]).is_empty());
        assert_eq!(finalizers_of(&aligner.observe(vec![finalizer(1)])), [1]);
        assert!(
            aligner.observe(vec![finalizer(1)]).is_empty(),
            "a late copy"
        );

        // The second input never delivers epoch 2, whose rows epoch 3 covers.
        assert!(aligner.observe(vec![finalizer(2), finalizer(3)]).is_empty());
        assert_eq!(finalizers_of(&aligner.observe(vec![finalizer(3)])), [2, 3]);
    }

    #[test]
    fn aligner_does_not_wait_for_the_finalizer_of_an_ended_input() {
        let ended = |epoch| LastDelivered::of(&[finalizer(epoch)]);
        let mut aligner = MarkerAligner::new(2);
        assert!(aligner.observe(vec![finalizer(1)]).is_empty());
        assert!(
            aligner.input_done(ended(1)).is_empty(),
            "the other input has not saved its position yet"
        );
        assert_eq!(finalizers_of(&aligner.observe(vec![finalizer(1)])), [1]);

        let mut aligner = MarkerAligner::new(3);
        aligner.observe(vec![finalizer(2)]);
        aligner.observe(vec![finalizer(2)]);
        assert_eq!(finalizers_of(&aligner.input_done(ended(1))), [2]);

        let mut aligner = MarkerAligner::new(2);
        let messages = vec![finalizer(1), marker(2)];
        let last_delivered = LastDelivered::of(&messages);
        aligner.observe(messages);
        assert!(aligner.input_done(last_delivered).is_empty());
        let released = aligner.input_done(LastDelivered::default());
        assert!(matches!(
            released[..],
            [
                CheckpointMessage::Finalizer(CheckpointEpoch(1)),
                // When the coordinator created it, not when the last input ended.
                CheckpointMessage::Marker {
                    created_at_ms: 0,
                    ..
                }
            ]
        ));
    }

    #[test]
    fn aligner_forwards_a_completion_once() {
        let mut aligner = MarkerAligner::new(2);
        let complete = CheckpointMessage::SourceComplete("src".to_string());
        assert_eq!(aligner.observe(vec![complete.clone()]).len(), 1);
        assert!(aligner.observe(vec![complete]).is_empty());
    }

    #[test]
    fn sink_gate_acks_once_every_stream_reported() {
        let sink = "gate_test_sink";
        register_sink_streams(sink, 2);
        assert!(
            !report_marker_at_sink(sink, CheckpointEpoch(1)),
            "the first of two write streams must not ack"
        );
        assert!(
            report_marker_at_sink(sink, CheckpointEpoch(1)),
            "the last write stream releases the ack"
        );
    }

    #[test]
    fn sink_gate_releases_when_a_write_stream_finishes() {
        let sink = "gate_test_sink_stream_done";
        register_sink_streams(sink, 2);
        assert!(!report_marker_at_sink(sink, CheckpointEpoch(4)));
        assert_eq!(
            sink_stream_done(sink, Some(CheckpointEpoch(3))),
            vec![CheckpointEpoch(4)],
            "a stream that finished before epoch 4 cannot flush it, so it is released"
        );
    }

    /// One stream flushed the epoch and then ended; the other has not
    /// flushed it yet.
    #[test]
    fn a_finished_stream_does_not_flush_an_epoch_for_the_others() {
        let sink = "gate_test_sink_finished_after_flushing";
        register_sink_streams(sink, 2);
        assert!(!report_marker_at_sink(sink, CheckpointEpoch(2)));

        assert!(
            sink_stream_done(sink, Some(CheckpointEpoch(2))).is_empty(),
            "the other stream has not flushed the epoch"
        );
        assert!(
            report_marker_at_sink(sink, CheckpointEpoch(2)),
            "the ack is released once the other stream flushed it"
        );
    }

    #[test]
    fn a_released_epoch_is_not_acked_twice() {
        let sink = "gate_test_sink_released_once";
        register_sink_streams(sink, 2);
        assert!(!report_marker_at_sink(sink, CheckpointEpoch(3)));

        assert_eq!(sink_stream_done(sink, None), vec![CheckpointEpoch(3)]);
        assert!(!report_marker_at_sink(sink, CheckpointEpoch(3)));
    }

    #[test]
    fn unregistered_sink_acks_immediately() {
        assert!(
            report_marker_at_sink("never_registered_sink", CheckpointEpoch(1)),
            "single-stream sinks keep their ungated behaviour"
        );
    }

    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Fields};
    use serial_test::serial;
    use streamling_plugin::api::table::TableBackend;
    use streamling_plugin::table_store::testing::MemoryDatabase;
    use tokio::time::sleep;

    fn create_test_batch_with_metadata(
        num_rows: usize,
        metadata: HashMap<String, String>,
    ) -> RecordBatch {
        let fields: Fields = vec![Field::new("id", DataType::Int32, false)].into();
        let schema = Arc::new(Schema::new_with_metadata(fields, metadata));
        let ids: Vec<i32> = (0..num_rows as i32).collect();
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(ids))]).unwrap()
    }

    #[test]
    fn test_strip_checkpoint_messages() {
        let mut metadata = HashMap::new();
        metadata.insert("custom_key".to_string(), "custom_value".to_string());
        enrich_batch_metadata_with_checkpoints(
            &mut metadata,
            &[CheckpointMessage::Marker {
                epoch: CheckpointEpoch(1),
                created_at_ms: 1000,
            }],
        );

        let batch = create_test_batch_with_metadata(10, metadata);

        // Verify checkpoint metadata exists before stripping
        assert!(!extract_checkpoint_messages(batch.schema().metadata()).is_empty());

        let stripped = strip_checkpoint_messages(&batch);

        // Checkpoint metadata should be removed
        assert!(extract_checkpoint_messages(stripped.schema().metadata()).is_empty());
        // Other metadata should be preserved
        assert_eq!(
            stripped.schema().metadata().get("custom_key"),
            Some(&"custom_value".to_string())
        );
        // Data should be preserved
        assert_eq!(stripped.num_rows(), 10);
    }

    #[test]
    fn test_strip_checkpoint_messages_no_op() {
        let mut metadata = HashMap::new();
        metadata.insert("custom_key".to_string(), "custom_value".to_string());

        let batch = create_test_batch_with_metadata(5, metadata);

        let stripped = strip_checkpoint_messages(&batch);

        // Should be unchanged
        assert_eq!(
            stripped.schema().metadata().get("custom_key"),
            Some(&"custom_value".to_string())
        );
        assert!(
            !stripped
                .schema()
                .metadata()
                .contains_key(CHECKPOINT_MESSAGES_KEY)
        );
        assert_eq!(stripped.num_rows(), 5);
    }

    #[tokio::test]
    #[serial]
    async fn test_unexpected_ack_does_not_finalize_epoch() {
        let mut coordinator = CheckpointCoordinator::with_timeout(300);
        let epoch = CheckpointEpoch(42);

        {
            let mut epochs = coordinator.epochs.lock();
            epochs.insert(
                epoch.clone(),
                EpochState::Started {
                    created_at: Instant::now(),
                },
            );
        }

        coordinator.start(3600, vec!["expected_sink".to_string()]);

        send(
            CHECKPOINT_COORDINATOR_CHANNEL,
            CheckpointMessage::Ack {
                epoch: epoch.clone(),
                sink_id: "unexpected_sink".to_string(),
            },
        )
        .unwrap();

        sleep(Duration::from_millis(100)).await;

        {
            let epochs = coordinator.epochs.lock();
            assert!(matches!(
                epochs.get(&epoch),
                Some(EpochState::Started { .. })
            ));
        }

        send(
            CHECKPOINT_COORDINATOR_CHANNEL,
            CheckpointMessage::Ack {
                epoch: epoch.clone(),
                sink_id: "expected_sink".to_string(),
            },
        )
        .unwrap();

        sleep(Duration::from_millis(100)).await;

        {
            let epochs = coordinator.epochs.lock();
            assert!(matches!(epochs.get(&epoch), Some(EpochState::Finalized)));
        }

        coordinator.stop().await;
    }

    #[tokio::test]
    #[serial]
    #[allow(clippy::await_holding_lock)]
    async fn test_delayed_sink_ack_records_delivery_lag_per_source() {
        use crate::telemetry::delivery::tests::{blocks, stamp};
        use crate::telemetry::delivery::{DELIVERY_LAG, SinkDeliveries};
        use crate::telemetry::recorder::test_support;
        let _guard = test_support::TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        test_support::init_recorder_with_nodes(&["coord_fast_src", "coord_slow_src"]);

        let (receiver, subscriber) = subscribe_with_id(CHECKPOINT_COORDINATOR_CHANNEL);
        let mut coordinator = CheckpointCoordinator::with_timeout(300);
        coordinator.start(1, vec!["coord_delayed_sink".to_string()]);
        let epoch = tokio::task::spawn_blocking(move || {
            loop {
                if let CheckpointMessage::Marker { epoch, .. } = receiver
                    .recv_timeout(Duration::from_secs(5))
                    .expect("the producer mints an epoch every second")
                {
                    return epoch;
                }
            }
        })
        .await
        .unwrap();
        unsubscribe(CHECKPOINT_COORDINATOR_CHANNEL, subscriber);

        // The sink receives one batch per source, then the epoch's marker.
        let now_s = (now_ms() / 1_000) as i64;
        let mut sink = SinkDeliveries::new("coord_delayed_sink");
        sink.observe(stamp("coord_fast_src").stamp(blocks(&[now_s - 1])), &[]);
        sink.observe(
            stamp("coord_slow_src").stamp(blocks(&[now_s - 60])),
            std::slice::from_ref(&epoch),
        );

        let samples = |id| test_support::histogram_samples(DELIVERY_LAG, id, "coord_delayed_sink");
        // The sink is still writing: nothing is delivered yet.
        sleep(Duration::from_millis(500)).await;
        assert_eq!(samples("coord_fast_src").1, 0);

        send_checkpoint_ack(epoch.clone(), "coord_delayed_sink");
        send_checkpoint_ack(epoch, "coord_delayed_sink");
        sleep(Duration::from_millis(300)).await;
        coordinator.stop().await;

        let (fast_sum, fast_count) = samples("coord_fast_src");
        let (slow_sum, slow_count) = samples("coord_slow_src");
        assert_eq!((fast_count, slow_count), (1, 1));
        // Block time to ack, including the sink's delay.
        assert!((1_500..10_000).contains(&fast_sum), "{fast_sum}");
        assert!((60_500..70_000).contains(&slow_sum), "{slow_sum}");
    }

    #[tokio::test]
    #[serial]
    async fn test_sink_completion_unblocks_finalization() {
        // Two sinks are expected. The epoch is acked by sink_b only, so it
        // stays in progress waiting on sink_a. When sink_a's branch finishes (a
        // bounded source completed), sink_a will never ack again. Marking it
        // complete must remove it from the expected set and let the epoch
        // finalize on the remaining live sink — otherwise the coordinator (and
        // any shutdown gated on finalization) blocks forever.
        let mut coordinator = CheckpointCoordinator::with_timeout(300);
        let epoch = CheckpointEpoch(1042);

        {
            let mut epochs = coordinator.epochs.lock();
            epochs.insert(
                epoch.clone(),
                EpochState::Started {
                    created_at: Instant::now(),
                },
            );
        }

        coordinator.start(
            3600,
            vec!["sink_a_dereg".to_string(), "sink_b_dereg".to_string()],
        );

        // Only sink_b acks; epoch is now InProgress waiting on sink_a.
        send(
            CHECKPOINT_COORDINATOR_CHANNEL,
            CheckpointMessage::Ack {
                epoch: epoch.clone(),
                sink_id: "sink_b_dereg".to_string(),
            },
        )
        .unwrap();

        sleep(Duration::from_millis(100)).await;

        {
            let epochs = coordinator.epochs.lock();
            assert!(
                matches!(epochs.get(&epoch), Some(EpochState::InProgress { .. })),
                "epoch should still be in progress, waiting on sink_a"
            );
        }

        // sink_a's branch finished and will never ack. Deregister it via the
        // control handle (no checkpoint message involved).
        coordinator.control().sink_completed("sink_a_dereg");

        sleep(Duration::from_millis(100)).await;

        {
            let epochs = coordinator.epochs.lock();
            assert!(
                matches!(epochs.get(&epoch), Some(EpochState::Finalized)),
                "epoch should finalize once the only outstanding sink completes"
            );
        }

        coordinator.stop().await;
    }

    #[tokio::test]
    #[serial]
    async fn test_terminal_checkpoint_blocks_until_acked() {
        // A bounded source, on completion, begins a terminal checkpoint and the
        // pipeline must not tear down until that epoch finalizes. The await must
        // block until the sink acks the terminal marker, then return.
        let mut coordinator = CheckpointCoordinator::with_timeout(300);
        coordinator.start(3600, vec!["sink_terminal".to_string()]);
        let control = coordinator.control();

        let terminal = control.begin_terminal_checkpoint();

        // No sink has acked the terminal marker yet, so the await must block.
        assert!(
            !control.is_terminal_finalized(),
            "terminal epoch must not be finalized before any sink acks"
        );
        assert!(
            tokio::time::timeout(
                Duration::from_millis(150),
                control.await_terminal_finalized()
            )
            .await
            .is_err(),
            "await_terminal_finalized must block until the terminal epoch is acked"
        );

        // The sink processes the terminal marker, flushes, and acks.
        send(
            CHECKPOINT_COORDINATOR_CHANNEL,
            CheckpointMessage::Ack {
                epoch: terminal.clone(),
                sink_id: "sink_terminal".to_string(),
            },
        )
        .unwrap();

        // Now the terminal checkpoint finalizes and the await returns.
        tokio::time::timeout(Duration::from_secs(2), control.await_terminal_finalized())
            .await
            .expect("await_terminal_finalized must return once the terminal epoch finalizes");
        assert!(
            control.is_terminal_finalized(),
            "is_terminal_finalized must report true once the terminal epoch finalizes"
        );

        {
            let epochs = coordinator.epochs.lock();
            assert!(
                matches!(epochs.get(&terminal), Some(EpochState::Finalized)),
                "terminal epoch should be finalized after the sink acks"
            );
        }

        coordinator.stop().await;
    }

    #[test]
    #[serial]
    fn test_sink_completion_unblocks_finalization_synchronous() {
        // Direct-state variant of the multi-source case with no coordinator
        // tasks running: an InProgress epoch acked by sink_b, waiting on sink_a,
        // must finalize synchronously the moment sink_a is marked completed.
        // `#[serial]` because `sink_completed` broadcasts the Finalizer on the
        // global coordinator channel — running in parallel with a
        // channel-driving serial test would inject a spurious message into its
        // subscription.
        let coordinator = CheckpointCoordinator::with_timeout(300);
        let epoch = CheckpointEpoch(1042);

        {
            let mut expected = coordinator.expected_sinks.lock();
            expected.insert("sink_a_dereg".to_string());
            expected.insert("sink_b_dereg".to_string());
        }

        {
            let mut epochs = coordinator.epochs.lock();
            let mut acked_sinks = HashSet::new();
            acked_sinks.insert("sink_b_dereg".to_string());
            epochs.insert(
                epoch.clone(),
                EpochState::InProgress {
                    acked_sinks,
                    created_at: Instant::now(),
                },
            );
        }

        let control = coordinator.control();
        control.sink_completed("sink_a_dereg");

        let epochs = coordinator.epochs.lock();
        assert!(
            matches!(epochs.get(&epoch), Some(EpochState::Finalized)),
            "epoch should finalize synchronously once the only outstanding sink completes"
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_failed_sink_keeps_epochs_stalled() {
        // The inverse of sink completion: a sink that FAILED is deliberately
        // NOT deregistered (the run loop only calls sink_completed on Ok), so
        // an epoch it never acked must stay un-finalized — its missing acks
        // are the coordinator's only signal that the data is not durable.
        // Offsets must not commit; the watchdog bounds the resulting stall.
        let mut coordinator = CheckpointCoordinator::with_timeout(300);
        coordinator.start(
            3600,
            vec!["sink_ok_stall".to_string(), "sink_failed_stall".to_string()],
        );
        let control = coordinator.control();

        let terminal = control.begin_terminal_checkpoint();

        // The healthy sink acks; the failed sink never does and is never
        // deregistered.
        send(
            CHECKPOINT_COORDINATOR_CHANNEL,
            CheckpointMessage::Ack {
                epoch: terminal.clone(),
                sink_id: "sink_ok_stall".to_string(),
            },
        )
        .unwrap();
        control.sink_completed("sink_ok_stall");

        // The terminal epoch must NOT finalize.
        assert!(
            tokio::time::timeout(
                Duration::from_millis(300),
                control.await_terminal_finalized()
            )
            .await
            .is_err(),
            "an epoch missing a failed sink's ack must stay un-finalized"
        );
        assert!(
            !control.is_terminal_finalized(),
            "failed sink's epoch must not report finalized"
        );

        coordinator.stop().await;
    }

    #[test]
    fn test_begin_terminal_checkpoint_is_idempotent() {
        // A second begin returns the same terminal epoch and does not mint a new
        // one (e.g. if both a bounded-completion path and the shutdown path fire).
        let coordinator = CheckpointCoordinator::with_timeout(300);
        let control = coordinator.control();

        let first = control.begin_terminal_checkpoint();
        let second = control.begin_terminal_checkpoint();
        assert_eq!(first, second, "terminal epoch must be stable across calls");

        let epochs = coordinator.epochs.lock();
        assert_eq!(
            epochs.len(),
            1,
            "only the single terminal epoch should exist"
        );
    }

    /// Regression: beginning the
    /// terminal checkpoint used to CLEAR in-flight timer epochs, throwing away
    /// the last periodic checkpoint of every still-running branch — late acks
    /// hit "unknown epoch" and the epoch's Finalizer (which commits Kafka
    /// offsets / ClickHouse split state) was never sent, widening the
    /// crash-replay window by up to one checkpoint interval per branch.
    /// In-flight epochs must survive terminal begin and still finalize.
    #[test]
    #[serial]
    fn test_terminal_begin_retains_in_flight_timer_epochs() {
        let coordinator = CheckpointCoordinator::with_timeout(300);
        let timer_epoch = CheckpointEpoch(2042);

        {
            let mut expected = coordinator.expected_sinks.lock();
            expected.insert("sink_a_retain".to_string());
            expected.insert("sink_b_retain".to_string());
        }
        {
            let mut epochs = coordinator.epochs.lock();
            let mut acked_sinks = HashSet::new();
            acked_sinks.insert("sink_b_retain".to_string());
            epochs.insert(
                timer_epoch.clone(),
                EpochState::InProgress {
                    acked_sinks,
                    created_at: Instant::now(),
                },
            );
        }

        let control = coordinator.control();
        let terminal = control.begin_terminal_checkpoint();

        {
            let epochs = coordinator.epochs.lock();
            assert!(
                epochs.contains_key(&timer_epoch),
                "in-flight timer epoch must survive terminal begin"
            );
            assert!(epochs.contains_key(&terminal), "terminal epoch must exist");
        }

        // The retained epoch still finalizes when its outstanding sink
        // completes (same for a late ack via the subscriber).
        control.sink_completed("sink_a_retain");
        let epochs = coordinator.epochs.lock();
        assert!(
            matches!(epochs.get(&timer_epoch), Some(EpochState::Finalized)),
            "retained timer epoch must still finalize after terminal begin"
        );
    }

    #[test]
    fn test_timed_out_epochs_selects_only_stale_non_terminal() {
        let timeout = Duration::from_secs(60);
        let stale = Instant::now() - Duration::from_secs(120);
        let fresh = Instant::now();

        let mut epochs: BTreeMap<CheckpointEpoch, EpochState> = BTreeMap::new();
        epochs.insert(
            CheckpointEpoch(1),
            EpochState::Started { created_at: stale },
        );
        epochs.insert(
            CheckpointEpoch(2),
            EpochState::InProgress {
                acked_sinks: HashSet::from(["a".to_string()]),
                created_at: stale,
            },
        );
        epochs.insert(
            CheckpointEpoch(3),
            EpochState::Started { created_at: fresh },
        );
        epochs.insert(CheckpointEpoch(4), EpochState::Finalized);
        // Epoch 5 is stale but terminal — exempt: the shutdown path owns its
        // (bounded) wait and must be able to observe it until that expires.
        epochs.insert(
            CheckpointEpoch(5),
            EpochState::Started { created_at: stale },
        );

        let terminal = CheckpointEpoch(5);
        let expired = timed_out_epochs(&epochs, timeout, &[terminal]);
        assert_eq!(
            expired,
            vec![CheckpointEpoch(1), CheckpointEpoch(2)],
            "stale Started and InProgress epochs expire; fresh, finalized, \
             and terminal epochs are kept"
        );

        let expired_no_terminal = timed_out_epochs(&epochs, timeout, &[]);
        assert_eq!(
            expired_no_terminal,
            vec![CheckpointEpoch(1), CheckpointEpoch(2), CheckpointEpoch(5)],
            "without a terminal epoch, every stale epoch expires"
        );
    }

    #[test]
    fn test_unacked_state_label_tracks_ack_progress_of_timed_out_epochs() {
        let timed_out = |acked: &[&str]| EpochState::TimedOut {
            acked_sinks: acked.iter().map(|s| s.to_string()).collect(),
            created_at: Instant::now(),
        };
        assert_eq!(unacked_state_label(Some(&timed_out(&["a"]))), "in_progress");
        assert_eq!(unacked_state_label(Some(&timed_out(&[]))), "started");
    }

    #[test]
    fn test_unacked_sinks_blames_only_sinks_that_did_not_ack() {
        let expected: HashSet<String> = ["full_block", "traces_by_block", "logs"]
            .into_iter()
            .map(String::from)
            .collect();
        let now = Instant::now();

        let partial = EpochState::InProgress {
            acked_sinks: HashSet::from(["full_block".to_string(), "logs".to_string()]),
            created_at: now,
        };
        assert_eq!(
            unacked_sinks(Some(&partial), &expected),
            vec!["traces_by_block".to_string()],
            "only the sink that never acked is blamed"
        );

        let all = vec![
            "full_block".to_string(),
            "logs".to_string(),
            "traces_by_block".to_string(),
        ];
        assert_eq!(
            unacked_sinks(Some(&EpochState::Started { created_at: now }), &expected),
            all,
            "a Started epoch has no acks: every expected sink is unacked"
        );
        assert_eq!(
            unacked_sinks(None, &expected),
            all,
            "a missing epoch counts as unacked by all"
        );
        assert!(
            unacked_sinks(Some(&EpochState::Finalized), &expected).is_empty(),
            "a finalized epoch blames no sink"
        );
    }

    #[test]
    fn test_expire_timed_out_epochs_reports_unacked_and_keeps_acks() {
        let timeout = Duration::from_secs(1);
        let stale = Instant::now() - Duration::from_secs(5);
        let expected: HashSet<String> = ["a", "b"].into_iter().map(String::from).collect();
        let mut epochs = BTreeMap::new();
        epochs.insert(
            CheckpointEpoch(1),
            EpochState::Started { created_at: stale },
        );
        epochs.insert(
            CheckpointEpoch(2),
            EpochState::InProgress {
                acked_sinks: HashSet::from(["a".to_string()]),
                created_at: stale,
            },
        );
        epochs.insert(
            CheckpointEpoch(3),
            EpochState::Started {
                created_at: Instant::now(),
            },
        );

        let expired = expire_timed_out_epochs(&mut epochs, &expected, timeout, &[]);

        assert_eq!(
            expired,
            vec![
                TimedOutEpoch {
                    epoch: CheckpointEpoch(1),
                    state: "started",
                    unacked: vec!["a".to_string(), "b".to_string()],
                },
                TimedOutEpoch {
                    epoch: CheckpointEpoch(2),
                    state: "in_progress",
                    unacked: vec!["b".to_string()],
                },
            ],
            "a partially acked epoch blames only the sink that never acked"
        );
        assert!(
            matches!(
                epochs.get(&CheckpointEpoch(2)),
                Some(EpochState::TimedOut { acked_sinks, .. }) if acked_sinks.contains("a")
            ),
            "an expired epoch stays in the map with the acks it already had"
        );
        assert!(
            matches!(
                epochs.get(&CheckpointEpoch(3)),
                Some(EpochState::Started { .. })
            ),
            "the fresh epoch is untouched"
        );
        assert!(
            timed_out_epochs(&epochs, timeout, &[]).is_empty(),
            "an already-expired epoch is not expired (and counted as failed) again"
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_timeout_sweep_expires_lost_epoch_until_a_newer_one_finalizes() {
        // An epoch whose Marker never reached any source (broadcast before the
        // sources subscribed) can never be acked. The timeout sweep must expire
        // it so the producer's finalization wait unblocks, and the next epoch
        // to finalize must drop it so a stray ack can't commit it out of order.
        let mut coordinator = CheckpointCoordinator::with_timeout(1);
        let stale_epoch = CheckpointEpoch(7);
        {
            let mut epochs = coordinator.epochs.lock();
            epochs.insert(
                stale_epoch.clone(),
                EpochState::Started {
                    created_at: Instant::now() - Duration::from_secs(5),
                },
            );
        }

        // Long producer interval: only the timeout sweep and the subscriber run.
        coordinator.start(3600, vec!["expected_sink".to_string()]);

        // Sweep cadence for timeout_sec=1 is 1s; give it two cycles.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            {
                let epochs = coordinator.epochs.lock();
                if matches!(epochs.get(&stale_epoch), Some(EpochState::TimedOut { .. })) {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "stale epoch was not expired by the timeout sweep"
            );
            sleep(Duration::from_millis(100)).await;
        }

        let next_epoch = CheckpointEpoch(8);
        {
            let mut epochs = coordinator.epochs.lock();
            epochs.insert(
                next_epoch.clone(),
                EpochState::Started {
                    created_at: Instant::now(),
                },
            );
        }
        send(
            CHECKPOINT_COORDINATOR_CHANNEL,
            CheckpointMessage::Ack {
                epoch: next_epoch.clone(),
                sink_id: "expected_sink".to_string(),
            },
        )
        .unwrap();
        sleep(Duration::from_millis(200)).await;
        {
            let epochs = coordinator.epochs.lock();
            assert!(
                matches!(epochs.get(&next_epoch), Some(EpochState::Finalized)),
                "the epoch after an expired one must finalize normally"
            );
            assert!(
                !epochs.contains_key(&stale_epoch),
                "a newer finalized epoch supersedes the expired one"
            );
        }

        coordinator.stop().await;
    }

    /// Regression: an epoch whose Marker is queued behind a backlog (a slow
    /// handler transform) reaches the sinks after the timeout. Its late acks
    /// used to hit "unknown epoch", so a pipeline whose Markers always took
    /// longer than the timeout never committed a checkpoint.
    #[tokio::test]
    #[serial]
    async fn test_late_acks_finalize_a_timed_out_epoch() {
        let finalizers = crate::checkpoints::channels::subscribe(CHECKPOINT_COORDINATOR_CHANNEL);
        let mut coordinator = CheckpointCoordinator::with_timeout(1);
        coordinator.start(
            1,
            vec!["sink_a_late".to_string(), "sink_b_late".to_string()],
        );

        // Nothing acks epoch 1 in time: it expires and the producer moves on.
        let first = CheckpointEpoch(1);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            {
                let epochs = coordinator.epochs.lock();
                if matches!(epochs.get(&first), Some(EpochState::TimedOut { .. }))
                    && epochs.contains_key(&CheckpointEpoch(2))
                {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "epoch 1 did not time out, or the producer did not mint epoch 2"
            );
            sleep(Duration::from_millis(100)).await;
        }

        for sink_id in ["sink_a_late", "sink_b_late"] {
            send(
                CHECKPOINT_COORDINATOR_CHANNEL,
                CheckpointMessage::Ack {
                    epoch: first.clone(),
                    sink_id: sink_id.to_string(),
                },
            )
            .unwrap();
        }

        let deadline = Instant::now() + Duration::from_secs(2);
        'wait: loop {
            // try_recv, not recv_timeout: a blocking wait would starve the
            // coordinator tasks on this single-threaded test runtime.
            while let Ok(message) = finalizers.try_recv() {
                if let CheckpointMessage::Finalizer(epoch) = message {
                    assert_eq!(epoch, first, "only the late-acked epoch finalizes");
                    break 'wait;
                }
            }
            assert!(
                Instant::now() < deadline,
                "late acks for a timed-out epoch must still send its Finalizer"
            );
            sleep(Duration::from_millis(50)).await;
        }

        coordinator.stop().await;
    }

    #[tokio::test]
    #[serial]
    async fn test_timeout_sweep_never_expires_terminal_epoch() {
        // The terminal epoch is exempt from timeout expiry — the shutdown
        // path's bounded wait owns its lifecycle.
        let mut coordinator = CheckpointCoordinator::with_timeout(1);
        let control = coordinator.control();
        let terminal = control.begin_terminal_checkpoint();
        {
            // Age the terminal epoch far past the timeout.
            let mut epochs = coordinator.epochs.lock();
            epochs.insert(
                terminal.clone(),
                EpochState::Started {
                    created_at: Instant::now() - Duration::from_secs(60),
                },
            );
        }

        coordinator.start(3600, vec!["expected_sink".to_string()]);
        sleep(Duration::from_millis(2600)).await;

        {
            let epochs = coordinator.epochs.lock();
            assert!(
                epochs.contains_key(&terminal),
                "terminal epoch must survive timeout sweeps"
            );
        }

        coordinator.stop().await;
    }

    const TABLE: &str = "tokens";
    const SINK: &str = "out";
    /// Longer than anything a checkpoint waits for.
    const SETTLE: Duration = Duration::from_millis(500);

    #[derive(Debug, PartialEq)]
    enum Sent {
        Marker(u64),
        Finalizer(u64),
    }

    /// The coordinator of a table on the test plugin's backend and a sink.
    struct TablePipeline {
        coordinator: CheckpointCoordinator,
        control: CheckpointControl,
        tables: Arc<TableCheckpoints>,
        backends: HashMap<String, Arc<dyn TableBackend>>,
        database: Arc<MemoryDatabase>,
        messages: crossbeam::channel::Receiver<CheckpointMessage>,
        subscriber: SubscriberId,
    }

    impl TablePipeline {
        /// `application` keeps the test's database apart.
        async fn start(application: &str) -> Self {
            Self::start_with(application, &[TABLE], 3600, DEFAULT_CHECKPOINT_TIMEOUT_SEC).await
        }

        async fn start_with(
            application: &str,
            tables: &[&str],
            interval_sec: u64,
            timeout_sec: u64,
        ) -> Self {
            let checkpoints = TableCheckpoints::open(
                plugin_tables(application, &[]),
                Duration::from_secs(timeout_sec),
            );
            let checkpoints = checkpoints.await.unwrap();
            let mut backends = HashMap::new();
            for table in tables {
                let backend = checkpoints.table(table).await.unwrap();
                backends.insert(table.to_string(), backend);
            }
            let (messages, subscriber) = subscribe_with_id(CHECKPOINT_COORDINATOR_CHANNEL);
            let mut coordinator = CheckpointCoordinator::with_timeout(timeout_sec);
            coordinator.set_tables(Arc::clone(&checkpoints)).unwrap();
            let sinks = tables.iter().chain([&SINK]).map(|sink| sink.to_string());
            coordinator.start(interval_sec, sinks.collect());
            Self {
                control: coordinator.control(),
                coordinator,
                tables: checkpoints,
                backends,
                database: MemoryDatabase::of(application),
                messages,
                subscriber,
            }
        }

        /// `table` got the marker of `epoch`.
        async fn stage(&self, table: &str, epoch: u64) {
            let prepare = self.backends[table].prepare(epoch);
            self.tables.stage(table, epoch, prepare).await.unwrap();
        }

        /// The next marker or finalizer, `None` if none is sent for a while.
        async fn next(&self) -> Option<Sent> {
            self.next_within(SETTLE).await
        }

        async fn next_within(&self, limit: Duration) -> Option<Sent> {
            let started = Instant::now();
            while started.elapsed() < limit {
                match self.messages.try_recv() {
                    Ok(CheckpointMessage::Marker { epoch, .. }) => {
                        return Some(Sent::Marker(epoch.0));
                    }
                    Ok(CheckpointMessage::Finalizer(epoch)) => {
                        return Some(Sent::Finalizer(epoch.0));
                    }
                    Ok(_) => {}
                    Err(_) => sleep(Duration::from_millis(5)).await,
                }
            }
            None
        }

        fn ack(&self, epoch: u64) {
            for sink_id in self.backends.keys().map(String::as_str).chain([SINK]) {
                let message = CheckpointMessage::Ack {
                    epoch: CheckpointEpoch(epoch),
                    sink_id: sink_id.to_string(),
                };
                send(CHECKPOINT_COORDINATOR_CHANNEL, message).unwrap();
            }
        }

        fn commits(&self) -> Vec<(u64, Vec<String>, bool)> {
            self.database.commits.lock().clone()
        }

        async fn stop(mut self) {
            self.coordinator.stop().await;
            unsubscribe(CHECKPOINT_COORDINATOR_CHANNEL, self.subscriber);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn the_finalizer_follows_the_commit_and_no_wakeup_is_lost() {
        let pipeline = TablePipeline::start("commit_first").await;
        assert_eq!(pipeline.next().await, None, "the interval is an hour");
        pipeline.database.checkpoint_wanted.notify_one();
        assert_eq!(pipeline.next().await, Some(Sent::Marker(1)));

        let gate = pipeline.database.commit_gate.lock().await;
        pipeline.stage(TABLE, 1).await;
        pipeline.ack(1);
        // Asked for while the epoch is in flight.
        pipeline.database.checkpoint_wanted.notify_one();
        assert_eq!(pipeline.next().await, None, "the commit hasn't returned");
        drop(gate);
        assert_eq!(pipeline.next().await, Some(Sent::Finalizer(1)));
        assert_eq!(pipeline.commits(), [(1, vec![TABLE.to_string()], true)]);
        assert_eq!(pipeline.next().await, Some(Sent::Marker(2)));
        pipeline.stop().await;

        let restarted = TablePipeline::start("commit_first").await;
        restarted.database.checkpoint_wanted.notify_one();
        assert_eq!(
            restarted.next().await,
            Some(Sent::Marker(2)),
            "epochs continue from the last commit"
        );
        restarted.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn a_failed_commit_sends_no_finalizer_and_fails_an_idle_pipeline() {
        let pipeline = TablePipeline::start("failed_commit").await;
        pipeline.database.fail_commits.store(true, Ordering::SeqCst);
        pipeline.database.checkpoint_wanted.notify_one();
        assert_eq!(pipeline.next().await, Some(Sent::Marker(1)));
        pipeline.stage(TABLE, 1).await;
        pipeline.ack(1);
        let failure = tokio::time::timeout(SETTLE, pipeline.control.table_failure());
        let failure = failure.await.expect("the pipeline fails");
        assert!(failure.contains("the disk is full"), "{failure}");
        assert_eq!(pipeline.next().await, None);
        // A source that ends now doesn't wait for a finalizer.
        let (_, messages) = crossbeam::channel::unbounded();
        let last = pipeline
            .control
            .last_checkpoint("source", None, messages, Vec::new());
        let ended = Ended::new(last);
        let finalized = tokio::time::timeout(SETTLE, ended.finalized).await;
        assert_eq!(finalized.unwrap().unwrap(), None);
        pipeline.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn a_later_epoch_covers_one_the_backend_skips() {
        let pipeline = TablePipeline::start("skipped").await;
        pipeline.database.checkpoint_wanted.notify_one();
        assert_eq!(pipeline.next().await, Some(Sent::Marker(1)));
        assert_eq!(pipeline.control.begin_terminal_checkpoint().0, 2);
        pipeline.stage(TABLE, 1).await;
        pipeline.stage(TABLE, 2).await;
        pipeline.ack(1);
        let sent = pipeline.next().await;
        assert!(sent.is_none() || sent == Some(Sent::Marker(2)), "{sent:?}");
        let live = || vec![TABLE.to_string()];
        assert_eq!(pipeline.commits(), [(1, live(), false)], "asked once");
        pipeline.ack(2);
        assert_eq!(pipeline.next().await, Some(Sent::Finalizer(2)));
        assert_eq!(pipeline.next().await, None, "one finalizer covers both");
        assert_eq!(pipeline.commits(), [(1, live(), false), (2, live(), true)]);
        pipeline.stop().await;
    }

    /// The timeout of the tests below, in seconds, and enough time for an
    /// epoch to expire and the next marker to be sent.
    const TIMEOUT: u64 = 1;
    const EXPIRY: Duration = Duration::from_secs(4);

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn a_staged_epoch_outlives_the_timeout_and_late_acks_commit_it() {
        let pipeline = TablePipeline::start_with("slow_sink", &[TABLE], 1, TIMEOUT).await;
        for epoch in 1..=2 {
            assert_eq!(
                pipeline.next_within(EXPIRY).await,
                Some(Sent::Marker(epoch))
            );
            pipeline.stage(TABLE, epoch).await;
            assert_eq!(
                pipeline.next_within(EXPIRY).await,
                None,
                "a later marker would rule out the commit"
            );
            pipeline.ack(epoch);
            assert_eq!(pipeline.next().await, Some(Sent::Finalizer(epoch)));
        }
        let live = || vec![TABLE.to_string()];
        assert_eq!(pipeline.commits(), [(1, live(), true), (2, live(), true)]);
        pipeline.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn late_acks_commit_an_epoch_that_expired_before_a_table_staged_it() {
        let pipeline = TablePipeline::start_with("slow_marker", &[TABLE], 1, TIMEOUT).await;
        for epoch in 1..=2 {
            assert_eq!(
                pipeline.next_within(EXPIRY).await,
                Some(Sent::Marker(epoch))
            );
        }
        pipeline.stage(TABLE, 1).await;
        pipeline.ack(1);
        assert_eq!(pipeline.next().await, Some(Sent::Finalizer(1)));

        // Epoch 2 expires, and is staged only then.
        assert_eq!(pipeline.next_within(EXPIRY).await, Some(Sent::Marker(3)));
        pipeline.stage(TABLE, 2).await;
        assert_eq!(pipeline.next_within(EXPIRY).await, None);
        pipeline.stage(TABLE, 3).await;
        pipeline.ack(2);
        assert_eq!(pipeline.next().await, None, "epoch 3 took over its rows");
        pipeline.ack(3);
        assert_eq!(pipeline.next().await, Some(Sent::Finalizer(3)));
        pipeline.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn a_marker_one_table_never_got_does_not_block_later_checkpoints() {
        let tables = [TABLE, "pools"];
        let pipeline = TablePipeline::start_with("lost_marker", &tables, 1, TIMEOUT).await;
        assert_eq!(pipeline.next_within(EXPIRY).await, Some(Sent::Marker(1)));
        pipeline.stage(TABLE, 1).await;
        assert_eq!(pipeline.next_within(EXPIRY).await, Some(Sent::Marker(2)));
        for table in tables {
            pipeline.stage(table, 2).await;
        }
        assert_eq!(pipeline.next_within(EXPIRY).await, None);
        pipeline.ack(2);
        assert_eq!(pipeline.next().await, Some(Sent::Finalizer(2)));
        pipeline.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn a_source_that_subscribes_after_the_marker_gets_it() {
        let pipeline = TablePipeline::start("late_source").await;
        pipeline.database.checkpoint_wanted.notify_one();
        assert_eq!(pipeline.next().await, Some(Sent::Marker(1)));
        let marker_of = || {
            let (source, id) = subscribe_with_id(CHECKPOINT_COORDINATOR_CHANNEL);
            unsubscribe(CHECKPOINT_COORDINATOR_CHANNEL, id);
            source.try_recv().ok().map(|message| epochs_of(&[message]))
        };
        assert_eq!(marker_of(), Some(vec![1]));
        pipeline.stage(TABLE, 1).await;
        pipeline.ack(1);
        assert_eq!(pipeline.next().await, Some(Sent::Finalizer(1)));
        assert_eq!(marker_of(), None, "not in flight");

        pipeline.database.checkpoint_wanted.notify_one();
        assert_eq!(pipeline.next().await, Some(Sent::Marker(2)));
        pipeline.stop().await;
        assert_eq!(marker_of(), None, "of another pipeline");
    }

    /// Like the next phase of a hybrid source.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn a_source_that_subscribes_late_gets_the_marker_without_tables_too() {
        let (first, first_id) = subscribe_with_id(CHECKPOINT_COORDINATOR_CHANNEL);
        let mut coordinator = CheckpointCoordinator::new();
        coordinator.start(1, vec![SINK.to_string()]);
        let marker = first.recv_timeout(Duration::from_secs(10)).unwrap();
        let (late, late_id) = subscribe_with_id(CHECKPOINT_COORDINATOR_CHANNEL);
        let got = late.try_recv().map(|message| epochs_of(&[message]));
        coordinator.stop().await;
        for id in [first_id, late_id] {
            unsubscribe(CHECKPOINT_COORDINATOR_CHANNEL, id);
        }
        assert_eq!(got, Ok(epochs_of(&[marker])));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn the_tail_is_committed_once_every_sink_ends_without_a_marker() {
        let pipeline = TablePipeline::start("tail").await;
        pipeline.control.sink_completed(TABLE);
        assert_eq!(pipeline.commits(), [], "a sink is still running");
        pipeline.control.sink_completed(SINK);
        pipeline.control.await_terminal_finalized().await;
        assert!(pipeline.control.is_terminal_finalized());
        assert_eq!(pipeline.commits(), [(1, Vec::new(), true)]);
        pipeline.stop().await;
    }

    /// The tables hold rows past the last marker, and a plugin source that read
    /// them saved no position there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn a_stopped_source_leaves_the_tables_at_the_last_committed_epoch() {
        for marker_in_flight in [false, true] {
            let application = format!("stopped_{marker_in_flight}");
            let pipeline = TablePipeline::start(&application).await;
            pipeline.database.checkpoint_wanted.notify_one();
            assert_eq!(pipeline.next().await, Some(Sent::Marker(1)));
            pipeline.stage(TABLE, 1).await;
            pipeline.ack(1);
            assert_eq!(pipeline.next().await, Some(Sent::Finalizer(1)));
            if marker_in_flight {
                // No source delivers it.
                pipeline.database.checkpoint_wanted.notify_one();
                assert_eq!(pipeline.next().await, Some(Sent::Marker(2)));
            }

            assert_eq!(pipeline.tables.close().await.unwrap(), 1);
            pipeline.control.sink_completed(TABLE);
            pipeline.control.sink_completed(SINK);
            assert_eq!(pipeline.next().await, None);
            assert_eq!(pipeline.commits(), [(1, vec![TABLE.to_string()], true)]);
            let done = pipeline.control.await_terminal_finalized();
            tokio::time::timeout(SETTLE, done).await.unwrap();
            pipeline.stop().await;
        }
    }

    /// The commit of an epoch that a source delivered before it stopped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn a_stopping_source_learns_of_the_commit_in_flight() {
        let pipeline = TablePipeline::start("stopping").await;
        pipeline.database.checkpoint_wanted.notify_one();
        assert_eq!(pipeline.next().await, Some(Sent::Marker(1)));
        let gate = pipeline.database.commit_gate.lock().await;
        pipeline.stage(TABLE, 1).await;
        pipeline.ack(1);
        assert_eq!(pipeline.next().await, None);
        let mut close = Box::pin(pipeline.tables.close());
        assert!(futures::poll!(&mut close).is_pending());
        drop(gate);
        assert_eq!(close.await.unwrap(), 1);
        pipeline.stop().await;
    }

    /// Every sink drained after the marker of epoch 1, whose position the
    /// sources save without the rows after it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn only_the_terminal_epoch_takes_the_rows_after_the_last_marker() {
        let pipeline = TablePipeline::start("after_the_marker").await;
        pipeline.database.checkpoint_wanted.notify_one();
        assert_eq!(pipeline.next().await, Some(Sent::Marker(1)));
        // The last sink is gone, and the terminal epoch isn't begun yet.
        let sinks = std::mem::take(&mut *pipeline.control.expected_sinks.lock());
        pipeline.ack(1);
        assert_eq!(pipeline.next().await, None);
        *pipeline.control.expected_sinks.lock() = sinks;

        pipeline.control.sink_completed(TABLE);
        pipeline.control.sink_completed(SINK);
        assert_eq!(pipeline.next().await, Some(Sent::Finalizer(2)));
        assert_eq!(pipeline.commits(), [(2, Vec::new(), true)]);
        pipeline.stop().await;
    }

    /// Finalizers must leave in epoch order even when `sink_completed` and
    /// the ack arm finalize adjacent epochs concurrently: Kafka commits the
    /// offsets of each Finalizer, so an older one arriving last moves the
    /// committed position backwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn test_concurrent_finalizers_stay_in_epoch_order() {
        let older = CheckpointEpoch(7001);
        let newer = CheckpointEpoch(7002);
        let (finalizers, finalizers_id) = subscribe_with_id(CHECKPOINT_COORDINATOR_CHANNEL);
        let mut coordinator = CheckpointCoordinator::with_timeout(300);
        coordinator.start(
            3600,
            vec![
                "sink_a_order".to_string(),
                "sink_b_order".to_string(),
                "sink_s_order".to_string(),
            ],
        );
        {
            let mut epochs = coordinator.epochs.lock();
            for (epoch, acked) in [
                (&older, vec!["sink_a_order", "sink_b_order"]),
                (&newer, vec!["sink_a_order"]),
            ] {
                epochs.insert(
                    epoch.clone(),
                    EpochState::InProgress {
                        acked_sinks: acked.into_iter().map(String::from).collect(),
                        created_at: Instant::now(),
                    },
                );
            }
        }

        let hook_newer = newer.clone();
        *BEFORE_FINALIZER_SEND_HOOK.lock() = Some(Box::new(move || {
            let (probe, probe_id) = subscribe_with_id(CHECKPOINT_COORDINATOR_CHANNEL);
            send(
                CHECKPOINT_COORDINATOR_CHANNEL,
                CheckpointMessage::Ack {
                    epoch: hook_newer.clone(),
                    sink_id: "sink_b_order".to_string(),
                },
            )
            .unwrap();
            // Give the ack arm the chance to finalize `newer` first. Once the
            // send happens under the epochs lock the ack arm blocks and this
            // wait just times out.
            let deadline = Instant::now() + Duration::from_millis(300);
            while let Some(left) = deadline.checked_duration_since(Instant::now()) {
                match probe.recv_timeout(left) {
                    Ok(CheckpointMessage::Finalizer(epoch)) if epoch == hook_newer => break,
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
            unsubscribe(CHECKPOINT_COORDINATOR_CHANNEL, probe_id);
        }));

        let control = coordinator.control();
        let completer = std::thread::spawn(move || control.sink_completed("sink_s_order"));
        completer.join().unwrap();
        *BEFORE_FINALIZER_SEND_HOOK.lock() = None;

        let mut order = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(2);
        while order.len() < 2 && Instant::now() < deadline {
            match finalizers.recv_timeout(Duration::from_millis(50)) {
                Ok(CheckpointMessage::Finalizer(epoch)) if epoch == older || epoch == newer => {
                    order.push(epoch.0)
                }
                _ => {}
            }
        }
        unsubscribe(CHECKPOINT_COORDINATOR_CHANNEL, finalizers_id);
        coordinator.stop().await;

        assert_eq!(
            order,
            vec![older.0, newer.0],
            "Finalizers left out of epoch order"
        );
    }

    #[test]
    #[serial]
    fn retain_timed_out_epochs_caps_oldest_first_and_late_acks_still_finalize() {
        // `#[serial]` because `finalize_ready_epochs` broadcasts a Finalizer.
        let max = 4;
        let timed_out = || EpochState::TimedOut {
            acked_sinks: HashSet::new(),
            created_at: Instant::now(),
        };
        let mut epochs: BTreeMap<CheckpointEpoch, EpochState> = (1..=max as u64 + 3)
            .map(|e| (CheckpointEpoch(e), timed_out()))
            .collect();
        epochs.insert(CheckpointEpoch(100), EpochState::Finalized);
        epochs.insert(
            CheckpointEpoch(101),
            EpochState::Started {
                created_at: Instant::now(),
            },
        );

        retain_timed_out_epochs(&mut epochs, max);

        assert_eq!(
            epochs.keys().map(|e| e.0).collect::<Vec<_>>(),
            vec![4, 5, 6, 7],
            "only the newest `max` TimedOut epochs survive"
        );
        assert!(
            epochs
                .values()
                .all(|s| matches!(s, EpochState::TimedOut { .. }))
        );

        // A late full ack still finalizes the oldest retained epoch.
        if let Some(EpochState::TimedOut { acked_sinks, .. }) = epochs.get_mut(&CheckpointEpoch(4))
        {
            acked_sinks.insert("a".to_string());
        }
        let epochs = Arc::new(Mutex::new(epochs));
        let finalized = finalize_ready_epochs(&epochs, &HashSet::from(["a".to_string()]));
        assert_eq!(finalized, vec![CheckpointEpoch(4)]);
        let guard = epochs.lock();
        assert!(matches!(
            guard.get(&CheckpointEpoch(4)),
            Some(EpochState::Finalized)
        ));
        assert_eq!(
            guard.keys().map(|e| e.0).collect::<Vec<_>>(),
            vec![4, 5, 6, 7],
            "newer TimedOut epochs remain"
        );
    }
}
