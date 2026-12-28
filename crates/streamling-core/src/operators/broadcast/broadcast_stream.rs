use datafusion::execution::RecordBatchStream;
use datafusion::{
    arrow::{datatypes::SchemaRef, record_batch::RecordBatch},
    common::DataFusionError,
    error::Result as DFResult,
    physical_plan::SendableRecordBatchStream,
};
use futures::StreamExt;
use futures::future;
use futures::stream::Stream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};
use tokio::sync::mpsc::{Receiver, Sender, channel, error::TrySendError};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::telemetry::node_time::NodeTime;

/// How long a full consumer channel keeps being retried after shutdown has
/// been requested before the broadcast drops that consumer. Sized like the
/// Kafka sink's QueueFull window: long enough for a healthy consumer to drain
/// mid-drain, short enough to stay inside the shutdown watchdog budget.
const SHUTDOWN_STALLED_CONSUMER_WINDOW: tokio::time::Duration =
    tokio::time::Duration::from_secs(10);

#[derive(Clone, Debug)]
pub struct BroadcastStream {
    inner: Arc<BroadcastState>,
    /// Cancelled by `stop()` / `abort()` (only AFTER consumer slots have been
    /// updated and cleared) so `run_broadcast` wakes immediately out of both
    /// `source_stream.next()` and full-channel send retries.
    stop_token: CancellationToken,
    /// Set right before closing consumer channels when `source_stream` returns
    /// `None` (natural upstream EOF, as opposed to an explicit `stop()`).
    eof: Arc<AtomicBool>,
    channel_capacity: usize,
    /// `metric_metadata_id` (metric_key form `"{app}::{name}"`) of the producer
    /// feeding this broadcast. Per-consumer blocked-send time is emitted as
    /// `node_wait{state="blocked"}` carrying `id=<producer>` and
    /// `downstream_id=<consumer>`. Always threaded through in production; `None`
    /// (tests only) means blocked-send is not attributed.
    upstream_metadata_id: Option<Arc<str>>,
}

/// Terminal status of the upstream `source_stream` driven by `run_broadcast`.
#[derive(Debug)]
enum UpstreamState {
    Running,
    Error(DataFusionError),
    Ended,
}

#[derive(Debug)]
struct BroadcastState {
    schema: SchemaRef,
    consumers: Mutex<Vec<ConsumerSlot>>,
    /// Broadcasts the upstream stream's terminal state (`Error` or `Ended`) so
    /// `MultiSinkExec` wakes immediately on upstream errors even when every
    /// consumer channel is full, and resolves cleanly to `None` on normal EOF.
    upstream_state_tx: tokio::sync::watch::Sender<UpstreamState>,
}

/// A registered consumer plus the flag that poisons its stream when the
/// broadcast abandons it (see `run_broadcast`'s failure handling).
#[derive(Clone, Debug)]
struct ConsumerSlot {
    tx: Sender<DFResult<RecordBatch>>,
    abandoned: Arc<AtomicBool>,
    /// This consumer's blocked-send time, tagged with the downstream it feeds;
    /// `None` when not attributed (see `add_consumer`). One per consumer: two
    /// consumers can feed the same downstream, and their sends overlap.
    blocked_time: Option<Arc<NodeTime>>,
}

/// Why a send to one consumer gave up.
#[derive(Debug)]
enum SendFailure {
    /// The consumer's receiver is gone — routine at teardown.
    Closed,
    /// The consumer stayed full through the post-shutdown stalled window; at
    /// least one batch was never delivered to it.
    Stalled,
    /// The broadcast was stopped or aborted while waiting on a full channel.
    Stopped,
}

impl BroadcastStream {
    /// Create a new broadcast handle without starting the background task.
    /// Call `start()` after adding all consumers to avoid dropping batches.
    pub fn new(schema: SchemaRef, channel_capacity: usize) -> Self {
        let (upstream_state_tx, _upstream_state_rx) =
            tokio::sync::watch::channel(UpstreamState::Running);
        BroadcastStream {
            inner: Arc::new(BroadcastState {
                schema,
                consumers: Mutex::new(Vec::new()),
                upstream_state_tx,
            }),
            stop_token: CancellationToken::new(),
            eof: Arc::new(AtomicBool::new(false)),
            channel_capacity,
            upstream_metadata_id: None,
        }
    }

    /// Set the producing node's `metric_metadata_id` so per-consumer blocked-send
    /// time is attributed to that node (data-plane). See `upstream_metadata_id`.
    pub fn with_upstream_metadata_id(mut self, upstream_metadata_id: Option<Arc<str>>) -> Self {
        self.upstream_metadata_id = upstream_metadata_id;
        self
    }

    /// Start the background broadcasting task.
    /// Should be called after all consumers have been added. The driver task
    /// is tracked by `scope` (DataPath stage): `run_broadcast` ends when the
    /// source stream ends — which shutdown forces — or when every consumer is
    /// gone, so the drain ladder observes its wind-down without needing to
    /// cancel it.
    pub fn start(
        &self,
        source_stream: SendableRecordBatchStream,
        scope: &crate::shutdown::ComponentScope,
    ) {
        let clone_for_task = self.clone();
        scope.spawn(async move {
            clone_for_task.run_broadcast(source_stream).await;
        });
    }

    /// Retry sending with fixed delay until success or channel closed. The
    /// time this takes is the backpressure the consumer exerted for the batch.
    ///
    /// Once shutdown is requested the retry window becomes bounded: a consumer
    /// that is alive-but-stalled (e.g. a sink wedged against a sick backend)
    /// used to pin the broadcast — and with it every OTHER consumer of the
    /// shared scan — forever. A healthy consumer drains its channel well within
    /// the window, so the tail keeps flowing during a normal drain; only the
    /// stalled one gets dropped.
    async fn try_send_batch_with_retry_forever(
        tx: &Sender<DFResult<RecordBatch>>,
        batch_result: &DFResult<RecordBatch>,
        shutdown: &tokio::sync::watch::Receiver<bool>,
        stop_token: &CancellationToken,
        stalled_window: tokio::time::Duration,
    ) -> Result<(), SendFailure> {
        let mut full_since: Option<tokio::time::Instant> = None;
        loop {
            if stop_token.is_cancelled() {
                return Err(SendFailure::Stopped);
            }
            let to_send = match batch_result {
                Ok(batch) => Ok(batch.clone()),
                Err(e) => Err(Self::clone_df_error(e)),
            };

            match tx.try_send(to_send) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(_)) => {
                    if stop_token.is_cancelled() {
                        return Err(SendFailure::Stopped);
                    }
                    let since = *full_since.get_or_insert_with(tokio::time::Instant::now);
                    if *shutdown.borrow() && since.elapsed() >= stalled_window {
                        warn!(
                            "Broadcast consumer still full {:?} after shutdown was requested; \
                             dropping it so the drain can proceed",
                            since.elapsed()
                        );
                        return Err(SendFailure::Stalled);
                    }
                    tokio::select! {
                        biased;
                        () = stop_token.cancelled() => return Err(SendFailure::Stopped),
                        () = tokio::time::sleep(tokio::time::Duration::from_millis(1)) => {}
                    }
                }
                Err(TrySendError::Closed(_)) => {
                    return Err(SendFailure::Closed);
                }
            }
        }
    }

    /// Return the upstream error immediately if `run_broadcast` has already
    /// observed one, without blocking.
    pub fn upstream_error(&self) -> Option<DataFusionError> {
        match &*self.inner.upstream_state_tx.borrow() {
            UpstreamState::Error(e) => Some(Self::clone_df_error(e)),
            UpstreamState::Running | UpstreamState::Ended => None,
        }
    }

    /// Wait until the upstream `source_stream` terminates.
    ///
    /// Returns `Some(err)` immediately when `run_broadcast` observes an
    /// upstream `Err`, even if every consumer channel is full. Returns `None`
    /// when `run_broadcast` exits without an upstream error (clean EOF,
    /// `stop()`, `abort()`, or panic).
    pub async fn wait_upstream_error(&self) -> Option<DataFusionError> {
        let mut rx = self.inner.upstream_state_tx.subscribe();
        loop {
            match &*rx.borrow_and_update() {
                UpstreamState::Error(e) => return Some(Self::clone_df_error(e)),
                UpstreamState::Ended => return None,
                UpstreamState::Running => {}
            }
            if rx.changed().await.is_err() {
                return None;
            }
        }
    }

    /// The task that reads from the single source stream and broadcasts to all active consumers.
    async fn run_broadcast(&self, mut source_stream: SendableRecordBatchStream) {
        /// Transitions `UpstreamState::Running -> Ended` on every exit path
        /// (clean EOF, `stop()`, `abort()`, or panic) so waiters on
        /// `wait_upstream_error` never hang once the driver exits.
        struct EndGuard<'a>(&'a tokio::sync::watch::Sender<UpstreamState>);
        impl Drop for EndGuard<'_> {
            fn drop(&mut self) {
                self.0.send_if_modified(|state| {
                    if matches!(state, UpstreamState::Running) {
                        *state = UpstreamState::Ended;
                        true
                    } else {
                        false
                    }
                });
            }
        }
        let _end_guard = EndGuard(&self.inner.upstream_state_tx);

        // Per-consumer blocked-send time is emitted as `node_wait{state="blocked"}`
        // carrying `id=<producer>` and `downstream_id=<consumer>`. In production
        // `upstream_metadata_id` is always set; consumers with an empty
        // `downstream_id` (a fan-out edge the rule couldn't reach) are not attributed.
        let shutdown = crate::shutdown::subscribe();
        loop {
            let next_item = tokio::select! {
                biased;
                () = self.stop_token.cancelled() => break,
                () = self.all_consumers_gone() => break,
                item = source_stream.next() => item,
            };

            match next_item {
                Some(batch_result) => {
                    // Publish any upstream error BEFORE fanning out so
                    // `MultiSinkExec` wakes immediately even when every
                    // consumer channel is full, and stop after this item
                    // without polling `None` (which would falsely mark `eof`).
                    let is_err = if let Err(e) = &batch_result {
                        self.inner.upstream_state_tx.send_if_modified(|state| {
                            if matches!(state, UpstreamState::Running) {
                                *state = UpstreamState::Error(Self::clone_df_error(e));
                                true
                            } else {
                                false
                            }
                        });
                        true
                    } else {
                        false
                    };

                    // Concurrent retry sends (avoids deadlocks during consumer
                    // startup). The sends race, so each consumer's blocked span is
                    // timed independently and they overlap in wall-clock: the
                    // producer's real block on this batch is the slowest edge
                    // (join_all == max), not the sum. Per-edge blocked is therefore
                    // correct for attribution (which consumer is slow), but
                    // `sum by (id)` over a fan-out can exceed wall-clock (up to N×);
                    // use `max by (id)` for a wall-clock producer-block signal.
                    let consumers = self.inner.consumers.lock().unwrap().clone();
                    let send_futures: Vec<_> = consumers
                        .iter()
                        .map(|slot| {
                            let blocked_time = &slot.blocked_time;
                            let batch_result = &batch_result;
                            let shutdown = &shutdown;
                            let stop_token = &self.stop_token;
                            async move {
                                if let Some(blocked_time) = &blocked_time {
                                    blocked_time.open();
                                }
                                let result = Self::try_send_batch_with_retry_forever(
                                    &slot.tx,
                                    batch_result,
                                    shutdown,
                                    stop_token,
                                    SHUTDOWN_STALLED_CONSUMER_WINDOW,
                                )
                                .await;
                                // A consumer given up on still blocked the
                                // producer until then.
                                if let Some(blocked_time) = &blocked_time {
                                    blocked_time.close();
                                }
                                result
                            }
                        })
                        .collect();

                    let results = future::join_all(send_futures).await;
                    // A failed consumer must actually be REMOVED, in both
                    // arms. Leaving it registered meant every subsequent
                    // batch paid the full stalled window again (one wedged
                    // sink × N queued batches could out-wait the whole
                    // shutdown budget), and — worse — a sink that unwedged
                    // AFTER a batch was skipped could drain the later
                    // batches plus the terminal marker, ack the terminal
                    // epoch, and let offsets commit over the gap it never
                    // received. The abandoned flag is set BEFORE the sender
                    // is dropped so the consumer's stream ends in an error
                    // (see BroadcastConsumer::poll_next): a failed sink is
                    // never deregistered, so its missing ack keeps the
                    // epoch from finalizing and the gap replays on restart.
                    let mut failed: Vec<ConsumerSlot> = Vec::new();
                    for (slot, result) in consumers.iter().zip(results) {
                        match result {
                            Ok(()) => {}
                            Err(SendFailure::Stopped) => {
                                // `abort()`/`stop()` already poisoned/cleared
                                // `consumers` before cancelling `stop_token`.
                            }
                            Err(SendFailure::Closed) => {
                                warn!(
                                    "Consumer channel closed, removing from broadcast. If this happens outside of a shutdown, this is a bug."
                                );
                                failed.push(slot.clone());
                            }
                            Err(SendFailure::Stalled) => {
                                slot.abandoned.store(true, Ordering::SeqCst);
                                warn!(
                                    "Abandoning the stalled broadcast consumer: its stream will end in an error so its epochs cannot finalize over the missed batch(es); the tail replays on restart"
                                );
                                failed.push(slot.clone());
                            }
                        }
                    }
                    if !failed.is_empty() {
                        let mut guard = self.inner.consumers.lock().unwrap();
                        guard.retain(|live| !failed.iter().any(|f| f.tx.same_channel(&live.tx)));
                    }
                    if is_err {
                        break;
                    }
                }
                None => {
                    self.eof.store(true, Ordering::SeqCst);
                    break;
                }
            }
        }

        // Cleanup: clear all consumers so they see an end-of-stream
        let mut guard = self.inner.consumers.lock().unwrap();
        guard.clear(); // dropping all senders => all receivers get None
    }

    async fn all_consumers_gone(&self) {
        loop {
            let consumers = self.inner.consumers.lock().unwrap().clone();
            let Some(live) = consumers.iter().find(|slot| !slot.tx.is_closed()) else {
                return;
            };
            live.tx.closed().await;
        }
    }

    /// Add a new consumer. Returns a handle that can receive from this broadcast.
    ///
    /// `downstream_id` names the node this consumer feeds, so blocked-send time
    /// on its full channel is attributed to it (multi-sink passes the slow sink's
    /// reference name). Empty string opts out of attribution.
    pub fn add_consumer(&self, downstream_id: String) -> BroadcastConsumer {
        // Each consumer gets its own bounded receiver
        let (tx, rx) = channel(self.channel_capacity);
        let abandoned = Arc::new(AtomicBool::new(false));
        // Not attributed when no producer id (tests only) or empty downstream id.
        let blocked_time = self
            .upstream_metadata_id
            .as_deref()
            .filter(|_| !downstream_id.is_empty())
            .map(|metadata_id| {
                NodeTime::wall(
                    crate::telemetry::recorder::get_metrics_recorder(),
                    metadata_id,
                    "blocked",
                    &downstream_id,
                )
            });

        let mut consumers = self.inner.consumers.lock().unwrap();
        consumers.push(ConsumerSlot {
            tx,
            abandoned: abandoned.clone(),
            blocked_time,
        });

        BroadcastConsumer {
            schema: self.inner.schema.clone(),
            receiver: rx,
            abandoned,
            abandonment_reported: false,
        }
    }

    /// Reconstruct a `DataFusionError` preserving the variant kind so that
    /// user-facing / internal classification survives the broadcast fan-out.
    /// `DataFusionError` does not implement `Clone`, so we rebuild it from its
    /// string representation while keeping the discriminant.
    fn clone_df_error(err: &DataFusionError) -> DataFusionError {
        match err {
            DataFusionError::Plan(msg) => DataFusionError::Plan(msg.clone()),
            DataFusionError::NotImplemented(msg) => DataFusionError::NotImplemented(msg.clone()),
            DataFusionError::Internal(msg) => DataFusionError::Internal(msg.clone()),
            DataFusionError::Execution(msg) => DataFusionError::Execution(msg.clone()),
            DataFusionError::External(boxed) => {
                if let Some(se) = (**boxed).downcast_ref::<crate::error::StreamlingError>() {
                    DataFusionError::External(Box::new(se.clone_flags_with_message()))
                } else {
                    warn!(
                        error = %boxed,
                        "clone_df_error: External error is not a StreamlingError; \
                         collapsing to Execution(String), which changes error classification"
                    );
                    DataFusionError::Execution(boxed.to_string())
                }
            }
            DataFusionError::Configuration(msg) => DataFusionError::Configuration(msg.clone()),
            DataFusionError::ResourcesExhausted(msg) => {
                DataFusionError::ResourcesExhausted(msg.clone())
            }
            DataFusionError::Context(ctx, inner) => {
                DataFusionError::Context(ctx.clone(), Box::new(Self::clone_df_error(inner)))
            }
            other => {
                warn!(
                    error = %other,
                    "clone_df_error: collapsing non-clonable variant to Execution(String), \
                     which changes error classification"
                );
                DataFusionError::Execution(other.to_string())
            }
        }
    }

    pub fn is_eof(&self) -> bool {
        self.eof.load(Ordering::SeqCst)
    }

    /// Poison every active consumer so none can observe a clean EOF (`None`),
    /// then stop the broadcast and drop all consumer senders. Used on fail-fast
    /// teardown so sibling sinks racing against `JoinSet::abort_all()` cannot
    /// synchronously see `Poll::Ready(None)`, flush a truncated stream, and ack
    /// checkpoints over undelivered batches.
    pub fn abort(&self) {
        // Poison and clear every registered consumer BEFORE cancelling
        // `stop_token` so `run_broadcast` cannot observe cancellation and drop
        // its cloned senders while `abandoned` is still `false`.
        let mut guard = self
            .inner
            .consumers
            .lock()
            .expect("broadcast consumers mutex poisoned");
        for slot in guard.iter() {
            slot.abandoned.store(true, Ordering::SeqCst);
        }
        guard.clear();
        self.stop_token.cancel();
    }

    pub fn stop(&self) {
        info!("Stopping broadcast stream...");

        // Drop all consumers before cancelling `stop_token` so `run_broadcast`
        // wakes immediately and sees an already-cleared consumer list.
        let mut guard = self
            .inner
            .consumers
            .lock()
            .expect("broadcast consumers mutex poisoned");
        guard.clear(); // dropping all senders => each consumer sees a `None` and shuts down
        self.stop_token.cancel();
    }
}

pub struct BroadcastConsumer {
    schema: SchemaRef,
    receiver: Receiver<DFResult<RecordBatch>>,
    /// Set by the broadcast BEFORE it drops this consumer's sender when it
    /// gives up on a stalled channel: at least one batch was never delivered,
    /// so the stream must end in an ERROR, never cleanly. A clean end would
    /// let the sink flush, complete Ok, and be deregistered from the
    /// expected-ack set — after which the terminal epoch could finalize and
    /// commit offsets over the batch this consumer never received. Failing
    /// the stream keeps the sink's future erroring instead: failed sinks are
    /// never deregistered, their missing acks stall the epoch, offsets stay
    /// uncommitted, and the gap replays on restart (at-least-once holds).
    abandoned: Arc<AtomicBool>,
    abandonment_reported: bool,
}

impl Stream for BroadcastConsumer {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Forward poll to the underlying mpsc receiver. On end-of-channel,
        // surface the abandonment (exactly once) instead of a clean end —
        // see the `abandoned` field for why this is load-bearing.
        match Pin::new(&mut self.receiver).poll_recv(cx) {
            Poll::Ready(None)
                if self.abandoned.load(Ordering::SeqCst) && !self.abandonment_reported =>
            {
                self.abandonment_reported = true;
                Poll::Ready(Some(Err(DataFusionError::Execution(
                    "broadcast abandoned this consumer: it stayed stalled through the \
                     post-shutdown window, so at least one batch was never delivered; \
                     failing the stream so its epochs cannot finalize over the gap \
                     (the missed tail replays on restart)"
                        .to_string(),
                ))))
            }
            other => other,
        }
    }
}

impl RecordBatchStream for BroadcastConsumer {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn empty_batch() -> DFResult<RecordBatch> {
        let schema = Arc::new(arrow_schema::Schema::empty());
        Ok(RecordBatch::new_empty(schema))
    }

    fn test_scope() -> Arc<crate::shutdown::ComponentScope> {
        crate::shutdown::ComponentScope::detached("test")
    }

    /// Idle (not-requested) shutdown watch for tests that only care about send timing.
    async fn try_send_idle(
        tx: &Sender<DFResult<RecordBatch>>,
        batch_result: &DFResult<RecordBatch>,
    ) -> Result<Duration, SendFailure> {
        let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let stop_token = CancellationToken::new();
        let start = std::time::Instant::now();
        BroadcastStream::try_send_batch_with_retry_forever(
            tx,
            batch_result,
            &shutdown_rx,
            &stop_token,
            tokio::time::Duration::from_secs(30),
        )
        .await
        .map(|()| start.elapsed())
    }

    /// The abandonment contract: a consumer the broadcast gave up on must
    /// still receive everything that WAS queued, and then end in an ERROR —
    /// never cleanly. A clean end would let the sink complete Ok, be
    /// deregistered, and the terminal epoch commit offsets over the batch
    /// this consumer never received.
    #[tokio::test]
    async fn abandoned_consumer_drains_queue_then_errors() {
        let schema = Arc::new(arrow_schema::Schema::empty());
        let bs = BroadcastStream::new(schema, 1);
        let mut consumer = bs.add_consumer(String::new());

        {
            let slots = bs.inner.consumers.lock().unwrap();
            slots[0]
                .tx
                .try_send(empty_batch())
                .expect("queue one batch");
            // Order matters: flag BEFORE the sender drops, exactly as
            // run_broadcast does it.
            slots[0].abandoned.store(true, Ordering::SeqCst);
        }
        bs.inner.consumers.lock().unwrap().clear(); // drop the sender

        let first = consumer.next().await;
        assert!(
            matches!(first, Some(Ok(_))),
            "the queued batch must still be delivered: {first:?}"
        );
        let second = consumer.next().await;
        match second {
            Some(Err(e)) => assert!(
                e.to_string().contains("broadcast abandoned this consumer"),
                "unexpected error: {e}"
            ),
            other => panic!("abandoned consumer must end in an error, got {other:?}"),
        }
        assert!(
            consumer.next().await.is_none(),
            "after the abandonment error the stream ends"
        );
    }

    /// Without abandonment, end-of-channel stays a clean end (healthy drain).
    #[tokio::test]
    async fn non_abandoned_consumer_ends_cleanly() {
        let schema = Arc::new(arrow_schema::Schema::empty());
        let bs = BroadcastStream::new(schema, 1);
        let mut consumer = bs.add_consumer(String::new());
        bs.inner.consumers.lock().unwrap().clear();
        assert!(consumer.next().await.is_none());
    }

    /// Regression: a consumer that is
    /// alive-but-stalled pinned the broadcast retry loop forever — and with it
    /// every other consumer of the shared scan. Once shutdown is requested and
    /// the window elapses, the stalled consumer must be dropped.
    #[tokio::test]
    async fn stalled_consumer_dropped_after_shutdown_window() {
        let (tx, _rx) = channel::<DFResult<RecordBatch>>(1);
        tx.try_send(empty_batch()).expect("fills the channel");
        // Receiver kept alive but never drained: alive-but-stalled.

        let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(true);
        let stop_token = CancellationToken::new();
        let batch = empty_batch();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            BroadcastStream::try_send_batch_with_retry_forever(
                &tx,
                &batch,
                &shutdown_rx,
                &stop_token,
                tokio::time::Duration::from_millis(100),
            ),
        )
        .await
        .expect("stalled consumer must be given up on, not retried forever");
        assert!(result.is_err(), "the stalled consumer must be dropped");
    }

    /// Without shutdown the loop keeps retrying and delivers once the consumer
    /// drains — the bounded window applies only to the drain.
    #[tokio::test]
    async fn stalled_consumer_recovers_without_shutdown() {
        let (tx, mut rx) = channel::<DFResult<RecordBatch>>(1);
        tx.try_send(empty_batch()).expect("fills the channel");

        let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let stop_token = CancellationToken::new();
        // Free a slot after a while, well past the (irrelevant) window.
        // Test task; not part of any pipeline drain.
        #[allow(clippy::disallowed_methods)]
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            let _ = rx.recv().await;
            // Keep the receiver alive so the channel doesn't close.
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        });

        let batch = empty_batch();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            BroadcastStream::try_send_batch_with_retry_forever(
                &tx,
                &batch,
                &shutdown_rx,
                &stop_token,
                tokio::time::Duration::from_millis(100),
            ),
        )
        .await
        .expect("send must complete once the consumer drains");
        assert!(result.is_ok(), "no shutdown => keep retrying until it fits");
    }

    #[test]
    fn clone_df_error_preserves_execution_message() {
        let original = DataFusionError::Execution("something went wrong".into());
        let cloned = BroadcastStream::clone_df_error(&original);

        match cloned {
            DataFusionError::Execution(msg) => {
                assert_eq!(msg, "something went wrong");
            }
            other => panic!("expected Execution variant, got: {other}"),
        }
    }

    #[test]
    fn clone_df_error_preserves_plan_message() {
        let original = DataFusionError::Plan("bad plan".into());
        let cloned = BroadcastStream::clone_df_error(&original);

        match cloned {
            DataFusionError::Plan(msg) => assert_eq!(msg, "bad plan"),
            other => panic!("expected Plan variant, got: {other}"),
        }
    }

    #[test]
    fn clone_df_error_preserves_not_implemented_message() {
        let original = DataFusionError::NotImplemented("not yet".into());
        let cloned = BroadcastStream::clone_df_error(&original);

        match cloned {
            DataFusionError::NotImplemented(msg) => assert_eq!(msg, "not yet"),
            other => panic!("expected NotImplemented variant, got: {other}"),
        }
    }

    #[test]
    fn clone_df_error_preserves_context_recursively() {
        let inner = DataFusionError::Execution("inner error".into());
        let original = DataFusionError::Context("outer context".into(), Box::new(inner));
        let cloned = BroadcastStream::clone_df_error(&original);

        match cloned {
            DataFusionError::Context(ctx, inner) => {
                assert_eq!(ctx, "outer context");
                match *inner {
                    DataFusionError::Execution(msg) => assert_eq!(msg, "inner error"),
                    other => panic!("expected inner Execution, got: {other}"),
                }
            }
            other => panic!("expected Context variant, got: {other}"),
        }
    }

    #[test]
    fn clone_df_error_preserves_internal_message() {
        let original = DataFusionError::Internal("invariant broken".into());
        let cloned = BroadcastStream::clone_df_error(&original);

        match cloned {
            DataFusionError::Internal(msg) => assert_eq!(msg, "invariant broken"),
            other => panic!("expected Internal variant, got: {other}"),
        }
    }

    #[test]
    fn clone_df_error_preserves_configuration_message() {
        let original = DataFusionError::Configuration("bad config".into());
        let cloned = BroadcastStream::clone_df_error(&original);

        match cloned {
            DataFusionError::Configuration(msg) => assert_eq!(msg, "bad config"),
            other => panic!("expected Configuration variant, got: {other}"),
        }
    }

    #[test]
    fn clone_df_error_preserves_resources_exhausted_message() {
        let original = DataFusionError::ResourcesExhausted("out of memory".into());
        let cloned = BroadcastStream::clone_df_error(&original);

        match cloned {
            DataFusionError::ResourcesExhausted(msg) => assert_eq!(msg, "out of memory"),
            other => panic!("expected ResourcesExhausted variant, got: {other}"),
        }
    }

    #[test]
    fn clone_df_error_warns_and_collapses_non_clonable_variant() {
        let original = DataFusionError::ArrowError(
            Box::new(datafusion::arrow::error::ArrowError::ComputeError(
                "arrow went wrong".into(),
            )),
            None,
        );
        let cloned = BroadcastStream::clone_df_error(&original);

        match cloned {
            DataFusionError::Execution(msg) => {
                assert!(
                    msg.contains("arrow went wrong"),
                    "message should contain the original error text, got: {msg}"
                );
            }
            other => panic!("expected Execution fallback, got: {other}"),
        }
    }

    #[test]
    fn clone_df_error_preserves_external_streamling_error() {
        use crate::error::StreamlingError;

        let se = StreamlingError::user("bad input").mark_retriable();
        let original = DataFusionError::External(Box::new(se));
        let cloned = BroadcastStream::clone_df_error(&original);

        let recovered = crate::error::StreamlingError::from(cloned);
        assert!(
            !recovered.is_internal(),
            "user-facing flag should survive clone"
        );
        assert!(
            recovered.is_retriable(),
            "retriable flag should survive clone"
        );
        assert_eq!(recovered.to_string(), "bad input");
    }

    fn one_row_batch() -> RecordBatch {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1i64]))]).unwrap()
    }

    /// `upstream_metadata_id` drives attribution in `run_broadcast`: when set,
    /// blocked-send time is attributed to the producer via the data-plane
    /// recorder; when unset (tests only) blocked-send is not attributed.
    #[test]
    fn with_upstream_metadata_id_sets_producer_attribution() {
        let schema = one_row_batch().schema();
        let broadcast = BroadcastStream::new(schema, 4);
        assert!(
            broadcast.upstream_metadata_id.is_none(),
            "default leaves blocked-send unattributed"
        );
        let broadcast = broadcast.with_upstream_metadata_id(Some(Arc::from("app::producer")));
        assert_eq!(
            broadcast.upstream_metadata_id.as_deref(),
            Some("app::producer")
        );
    }

    /// A consumer that drains promptly imposes ~no backpressure: the retry
    /// helper returns near-zero blocked time. This is the control case for the
    /// attribution guarantee — fast sinks must not be charged.
    #[tokio::test]
    async fn blocked_send_is_near_zero_for_fast_consumer() {
        let batch_result: DFResult<RecordBatch> = Ok(one_row_batch());
        let (tx, mut rx) = channel::<DFResult<RecordBatch>>(4);

        let blocked = try_send_idle(&tx, &batch_result)
            .await
            .expect("send to open channel must succeed");
        let _ = rx.recv().await;

        assert!(
            blocked < Duration::from_millis(5),
            "fast consumer should not block, got {blocked:?}"
        );
    }

    /// When a consumer's channel is full, the broadcast producer blocks on it.
    /// The helper returns the time spent blocked, which is the per-edge signal
    /// `run_broadcast` attributes to the slow sink via its `downstream_id`. A
    /// slow consumer must accrue materially more blocked time than a fast one.
    #[tokio::test]
    async fn blocked_send_time_attributed_to_slow_consumer() {
        let batch_result: DFResult<RecordBatch> = Ok(one_row_batch());

        // Fast consumer: open channel, returns immediately.
        let (fast_tx, mut fast_rx) = channel::<DFResult<RecordBatch>>(4);
        let fast_blocked = try_send_idle(&fast_tx, &batch_result)
            .await
            .expect("fast send must succeed");
        let _ = fast_rx.recv().await;

        // Slow consumer: capacity 1, pre-filled so the next send blocks until a
        // slot is freed ~30ms later by a concurrent drain.
        let (slow_tx, mut slow_rx) = channel::<DFResult<RecordBatch>>(1);
        slow_tx
            .try_send(Ok(one_row_batch()))
            .expect("pre-fill the single slot");

        let sender = try_send_idle(&slow_tx, &batch_result);
        let drainer = async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            slow_rx.recv().await
        };
        let (slow_result, _drained) = tokio::join!(sender, drainer);
        let slow_blocked = slow_result.expect("slow send eventually succeeds after drain");

        assert!(
            slow_blocked >= Duration::from_millis(20),
            "slow consumer should block until the slot frees (~30ms), got {slow_blocked:?}"
        );
        assert!(
            slow_blocked > fast_blocked,
            "slow consumer ({slow_blocked:?}) must accrue more blocked time than fast ({fast_blocked:?})"
        );
    }

    /// End-to-end runtime proof that `run_broadcast` emits
    /// `node_wait{state="blocked"}` tagged `id=<producer>` +
    /// `downstream_id=<consumer>`, attributing blocked-send time to the *slow*
    /// consumer and materially less to the fast one. Complements the
    /// helper-level `blocked_send_time_attributed_to_slow_consumer` (which
    /// checks the returned `Duration`) by asserting the emitted counter tags.
    // The std `TEST_LOCK` is held across await to serialize against every other
    // test mutating the global recorder singleton. Safe here: this
    // `#[tokio::test]` owns its single-threaded runtime and neither the spawned
    // broadcast task nor the drainer task ever contends this lock.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn run_broadcast_emits_blocked_tagged_to_slow_consumer() {
        use crate::telemetry::recorder::test_support;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let producer_id = "bcast_producer_unit";
        test_support::init_recorder_with_node(producer_id);

        let schema = one_row_batch().schema();
        // Capacity 1 so a slow consumer's channel fills after one batch and the
        // producer blocks on subsequent sends.
        let broadcast = BroadcastStream::new(schema.clone(), 1)
            .with_upstream_metadata_id(Some(Arc::from(producer_id)));
        let mut slow_consumer = broadcast.add_consumer("slow_consumer".to_string());
        let mut fast_consumer = broadcast.add_consumer("fast_consumer".to_string());

        // Source yields several batches back-to-back; the backpressure comes
        // from the slow consumer, not the source.
        let batches: Vec<DFResult<RecordBatch>> = (0..6).map(|_| Ok(one_row_batch())).collect();
        let source: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches),
        ));
        broadcast.start(source, &test_scope());

        // Slow consumer: drains with a delay so its bounded channel stays full
        // and the producer accrues blocked-send time on this edge.
        // Test task; not part of any pipeline drain.
        #[allow(clippy::disallowed_methods)]
        let slow_drainer = tokio::spawn(async move {
            let mut n = 0usize;
            while let Some(_batch) = slow_consumer.next().await {
                n += 1;
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            n
        });
        // Fast consumer: drain promptly.
        let mut fast_n = 0usize;
        while let Some(_batch) = fast_consumer.next().await {
            fast_n += 1;
        }
        let slow_n = slow_drainer.await.expect("slow drainer task panicked");

        assert_eq!(slow_n, 6, "slow consumer must receive every batch");
        assert_eq!(fast_n, 6, "fast consumer must receive every batch");

        let slow_blocked =
            test_support::node_wait_ms(producer_id, "blocked", Some("slow_consumer"));
        let fast_blocked =
            test_support::node_wait_ms(producer_id, "blocked", Some("fast_consumer"));
        assert!(
            slow_blocked >= 3,
            "producer must accrue blocked-send time on the slow edge, got {slow_blocked}ms"
        );
        assert!(
            slow_blocked > fast_blocked,
            "slow edge ({slow_blocked}ms) must be charged more than fast edge ({fast_blocked}ms)"
        );
    }

    /// A consumer that stops reading must show as `blocked` while it is stuck,
    /// not only after it resumes.
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn run_broadcast_reports_a_stuck_consumer_while_it_is_stuck() {
        use crate::telemetry::recorder::test_support;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let producer_id = "bcast_producer_stuck";
        test_support::init_recorder_with_node(producer_id);

        let schema = one_row_batch().schema();
        let broadcast = BroadcastStream::new(schema.clone(), 1)
            .with_upstream_metadata_id(Some(Arc::from(producer_id)));
        let mut stuck_consumer = broadcast.add_consumer("stuck_consumer".to_string());
        let batches: Vec<DFResult<RecordBatch>> = (0..3).map(|_| Ok(one_row_batch())).collect();
        let source: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches),
        ));
        broadcast.start(source, &test_scope());

        // The consumer reads nothing: the second send stays blocked.
        tokio::time::sleep(Duration::from_millis(2_300)).await;
        let during_stall =
            test_support::node_wait_ms(producer_id, "blocked", Some("stuck_consumer"));
        assert!(
            during_stall >= 1_000,
            "the open blocked send must be reported while it lasts, got {during_stall}ms"
        );
        let mut received = 0;
        while stuck_consumer.next().await.is_some() {
            received += 1;
        }
        assert_eq!(received, 3);
    }

    /// Two consumers can feed the same downstream (a self-join). A fast twin
    /// must not end the stuck twin's blocked span.
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn run_broadcast_times_each_consumer_of_one_downstream_on_its_own() {
        use crate::telemetry::recorder::test_support;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let _guard = test_support::TEST_LOCK.lock().unwrap();
        let producer_id = "bcast_producer_twins";
        test_support::init_recorder_with_node(producer_id);

        let schema = one_row_batch().schema();
        let broadcast = BroadcastStream::new(schema.clone(), 1)
            .with_upstream_metadata_id(Some(Arc::from(producer_id)));
        // The stuck twin is polled first, so its span opens before the fast
        // twin's send closes.
        let mut stuck_twin = broadcast.add_consumer("self_join".to_string());
        let mut fast_twin = broadcast.add_consumer("self_join".to_string());
        let batches: Vec<DFResult<RecordBatch>> = (0..3).map(|_| Ok(one_row_batch())).collect();
        let source: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches),
        ));
        broadcast.start(source, &test_scope());

        // The stuck twin reads nothing, so the second send to it stays blocked
        // while the fast twin takes its batches.
        let (_, ()) = tokio::join!(
            async {
                fast_twin.next().await;
                fast_twin.next().await;
            },
            tokio::time::sleep(Duration::from_millis(2_300)),
        );
        let during_stall = test_support::node_wait_ms(producer_id, "blocked", Some("self_join"));
        assert!(
            during_stall >= 1_000,
            "the stuck twin's open send must be reported, got {during_stall}ms"
        );
        while stuck_twin.next().await.is_some() {}
    }

    /// A closed consumer channel surfaces as `Err`, which `run_broadcast` logs
    /// (typically during shutdown) rather than attributing as backpressure.
    #[tokio::test]
    async fn blocked_send_returns_err_when_channel_closed() {
        let batch_result: DFResult<RecordBatch> = Ok(one_row_batch());
        let (tx, rx) = channel::<DFResult<RecordBatch>>(1);
        drop(rx);
        let result = try_send_idle(&tx, &batch_result).await;
        assert!(result.is_err(), "closed channel must return Err");
    }

    /// A consumer whose receiver has been dropped (closed channel) must be
    /// pruned from the shared consumer list after its first failed send, so the
    /// producer stops re-scheduling doomed sends to it on every later batch.
    #[tokio::test]
    async fn run_broadcast_prunes_closed_consumer() {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let schema = one_row_batch().schema();
        // Capacity 1: after the first batch the live consumer's channel is full,
        // so the producer parks on it and never reaches end-of-stream (which
        // would otherwise clear all consumers), keeping the assertion stable.
        let broadcast = BroadcastStream::new(schema.clone(), 1);
        // Live consumer we keep in scope (but never drain), plus a dead one whose
        // receiver we drop to close its channel.
        let _live_consumer = broadcast.add_consumer("live".to_string());
        let dead_consumer = broadcast.add_consumer("dead".to_string());
        drop(dead_consumer);

        assert_eq!(
            broadcast.inner.consumers.lock().unwrap().len(),
            2,
            "both consumers are registered before broadcasting starts"
        );

        let batches: Vec<DFResult<RecordBatch>> = (0..5).map(|_| Ok(one_row_batch())).collect();
        let source: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches),
        ));
        broadcast.start(source, &test_scope());

        // Give the background task time to send the first batch (Err to the dead
        // consumer) and prune it.
        tokio::time::sleep(Duration::from_millis(50)).await;

        {
            let remaining = broadcast.inner.consumers.lock().unwrap();
            assert_eq!(
                remaining.len(),
                1,
                "the closed consumer must be pruned after its first failed send"
            );
            assert!(
                !remaining[0].tx.is_closed(),
                "the surviving consumer is the live one"
            );
        }

        broadcast.stop();
    }

    /// Nobody would take what the driver of a shared scan reads once its last
    /// consumer is gone, and an idle source would never tell it.
    #[tokio::test]
    async fn run_broadcast_ends_with_its_last_consumer() {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let schema = one_row_batch().schema();
        let broadcast = BroadcastStream::new(schema.clone(), 1);
        let first = broadcast.add_consumer("first".to_string());
        let mut last = broadcast.add_consumer("last".to_string());
        let (batches, source) = channel::<DFResult<RecordBatch>>(1);
        broadcast.start(
            Box::pin(RecordBatchStreamAdapter::new(
                schema,
                tokio_stream::wrappers::ReceiverStream::new(source),
            )),
            &test_scope(),
        );

        drop(first);
        batches.send(Ok(one_row_batch())).await.unwrap();
        assert!(last.next().await.expect("the source is open").is_ok());

        drop(last);
        tokio::time::timeout(Duration::from_secs(2), batches.closed())
            .await
            .expect("the driver must drop the source stream");
        assert!(!broadcast.is_eof());
    }

    /// Upstream errors must wake `wait_upstream_error` immediately even when
    /// every consumer channel is full, and `run_broadcast` must stop without
    /// polling `None` or falsely marking `eof = true`.
    #[tokio::test]
    async fn run_broadcast_publishes_upstream_error_immediately_and_does_not_mark_eof() {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let schema = one_row_batch().schema();
        let broadcast = BroadcastStream::new(schema.clone(), 1);
        // Consumer never drains, so its capacity-1 channel fills on batch 1.
        let _stuck_consumer = broadcast.add_consumer("stuck".to_string());

        let source: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            async_stream::stream! {
                yield Ok(one_row_batch());
                yield Err(DataFusionError::Execution("upstream decode error".to_string()));
            },
        ));
        broadcast.start(source, &test_scope());

        let err = tokio::time::timeout(Duration::from_secs(2), broadcast.wait_upstream_error())
            .await
            .expect("wait_upstream_error must wake even while consumer channel is full")
            .expect("upstream error must be published");
        assert!(err.to_string().contains("upstream decode error"), "{err}");

        // Abort unblocks the full-channel send inside `run_broadcast`.
        broadcast.abort();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !broadcast.is_eof(),
            "an upstream error must never set eof = true"
        );
    }

    /// Stopping/aborting a broadcast must immediately unblock
    /// `try_send_batch_with_retry_forever` even when shutdown has not been
    /// requested and the consumer channel is full.
    #[tokio::test]
    async fn stopped_flag_unblocks_full_channel_send() {
        let (tx, _rx) = channel::<DFResult<RecordBatch>>(1);
        tx.try_send(empty_batch()).expect("fills the channel");

        let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let stop_token = CancellationToken::new();
        let token_cancel = stop_token.clone();
        #[allow(clippy::disallowed_methods)]
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            token_cancel.cancel();
        });

        let batch = empty_batch();
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            BroadcastStream::try_send_batch_with_retry_forever(
                &tx,
                &batch,
                &shutdown_rx,
                &stop_token,
                Duration::from_secs(30),
            ),
        )
        .await
        .expect("stopped broadcast must exit retry loop promptly");
        assert!(matches!(res, Err(SendFailure::Stopped)));
    }

    /// On clean EOF, `wait_upstream_error` must resolve promptly to `None`
    /// rather than hanging forever.
    #[tokio::test]
    async fn wait_upstream_error_resolves_to_none_on_clean_eof() {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let schema = one_row_batch().schema();
        let broadcast = BroadcastStream::new(schema.clone(), 2);
        let mut consumer = broadcast.add_consumer("ok_consumer".to_string());

        let source: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(vec![Ok(one_row_batch())]),
        ));
        broadcast.start(source, &test_scope());

        assert!(consumer.next().await.expect("first batch").is_ok());
        assert!(consumer.next().await.is_none());

        let res = tokio::time::timeout(Duration::from_secs(2), broadcast.wait_upstream_error())
            .await
            .expect("wait_upstream_error must resolve on clean EOF");
        assert!(res.is_none());
        assert!(broadcast.is_eof());
    }

    /// Calling `abort()` while `run_broadcast` is parked on an unyielding
    /// upstream `source_stream.next()` must cancel the driver promptly, drop
    /// `source_stream`, poison every consumer, and never mark `eof = true`.
    #[tokio::test]
    async fn abort_cancels_parked_run_broadcast_and_drops_source_stream() {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let source_dropped = Arc::new(AtomicBool::new(false));
        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let schema = one_row_batch().schema();
        let broadcast = BroadcastStream::new(schema.clone(), 1);
        let mut consumer = broadcast.add_consumer("waiting_consumer".to_string());

        let flag = DropFlag(Arc::clone(&source_dropped));
        let source: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            async_stream::stream! {
                let _flag = flag;
                yield Ok(one_row_batch());
                std::future::pending::<()>().await;
            },
        ));
        broadcast.start(source, &test_scope());

        // Drain the first batch so `run_broadcast` parks inside `source_stream.next()`.
        assert!(consumer.next().await.expect("first batch").is_ok());
        tokio::time::sleep(Duration::from_millis(20)).await;

        broadcast.abort();

        // Driver must exit promptly and drop `source_stream`.
        tokio::time::timeout(Duration::from_secs(2), async {
            while !source_dropped.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("abort() must cancel run_broadcast even while parked on source_stream.next()");

        assert!(!broadcast.is_eof());
        let tail = consumer
            .next()
            .await
            .expect("aborted consumer must yield error");
        assert!(tail.is_err(), "aborted consumer must never see clean EOF");
        assert!(
            tokio::time::timeout(Duration::from_secs(2), broadcast.wait_upstream_error())
                .await
                .expect("wait_upstream_error must resolve after abort")
                .is_none()
        );
    }
}
