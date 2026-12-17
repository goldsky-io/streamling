//! Block-to-delivery latency: how long after its event (block) time a source's
//! data is acknowledged by each sink it feeds.
//!
//! Minting a timer checkpoint epoch snapshots the event-time watermark of every
//! tracked source. Every row behind a snapshot passed its source before the
//! epoch's marker could reach the source, so a sink's checkpoint ack of the
//! epoch confirms it durably wrote those rows. The first ack of an epoch by a
//! sink records `ack time - watermark` on `delivery_lag`, once per upstream
//! source whose watermark advanced since that sink's previous delivery: one
//! observation per (source, sink) per successful delivery, and none for an
//! epoch the sink never acks.
//!
//! Only sources whose scan is unbounded register, so hybrid backfill phases and
//! bounded table scans never record; job mode disables tracking for the whole
//! pipeline.

use crate::checkpoints::checkpoint_management::{CheckpointEpoch, now_ms};
use crate::telemetry::provider::strip_hybrid_phase_suffix;
use crate::telemetry::recorder::{MetricsRecorder, get_metrics_recorder};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

/// Histogram of block-to-delivery latency, in milliseconds, tagged with the
/// source's node tags plus `sink_id`.
pub const DELIVERY_LAG: &str = "delivery_lag";

/// Bucket layout of [`DELIVERY_LAG`]: dense where a per-minute p90 alert
/// threshold sits (seconds to minutes), up to two hours.
pub(crate) const DELIVERY_LAG_BOUNDARIES_MS: [f64; 18] = [
    1_000.0,
    2_000.0,
    5_000.0,
    10_000.0,
    15_000.0,
    20_000.0,
    30_000.0,
    45_000.0,
    60_000.0,
    90_000.0,
    120_000.0,
    180_000.0,
    300_000.0,
    600_000.0,
    900_000.0,
    1_800_000.0,
    3_600_000.0,
    7_200_000.0,
];

/// Snapshots retained for epochs that some sink has not acked yet. An ack for
/// an older epoch records nothing.
const MAX_SNAPSHOTS: usize = 128;

/// Running max event time of a source, in unix milliseconds; shared with the
/// source's `EventTimeInstrumentation`.
pub type Watermark = Arc<std::sync::Mutex<Option<u64>>>;

struct TrackedSource {
    /// Metric key the observations are recorded under: a hybrid phase records
    /// as its hybrid source.
    metadata_id: String,
    watermark: Watermark,
    sinks: HashSet<String>,
}

#[derive(Default)]
struct Tracker {
    disabled: bool,
    sources: Vec<TrackedSource>,
    /// Per epoch: `(source index, watermark)` at mint time.
    snapshots: BTreeMap<CheckpointEpoch, Vec<(usize, u64)>>,
    /// The watermark last delivered per `(source index, sink)`.
    delivered: HashMap<(usize, String), u64>,
}

impl Tracker {
    fn register(&mut self, metadata_id: &str, watermark: Watermark, sinks: HashSet<String>) {
        if sinks.is_empty() {
            return;
        }
        let metadata_id = strip_hybrid_phase_suffix(metadata_id).to_string();
        match self
            .sources
            .iter_mut()
            .find(|s| s.metadata_id == metadata_id)
        {
            Some(source) => {
                source.watermark = watermark;
                source.sinks = sinks;
            }
            None => self.sources.push(TrackedSource {
                metadata_id,
                watermark,
                sinks,
            }),
        }
    }

    fn snapshot(&mut self, epoch: CheckpointEpoch) {
        if self.disabled || self.sources.is_empty() {
            return;
        }
        let watermarks: Vec<(usize, u64)> = self
            .sources
            .iter()
            .enumerate()
            .filter_map(|(i, s)| {
                let watermark = *s.watermark.lock().unwrap_or_else(|e| e.into_inner());
                watermark.map(|w| (i, w))
            })
            .collect();
        if watermarks.is_empty() {
            return;
        }
        self.snapshots.insert(epoch, watermarks);
        while self.snapshots.len() > MAX_SNAPSHOTS {
            self.snapshots.pop_first();
        }
    }

    /// `(metadata_id, lag_ms)` for each source `sink_id`'s ack of `epoch`
    /// delivered new data for.
    fn ack(&mut self, epoch: &CheckpointEpoch, sink_id: &str, now_ms: u64) -> Vec<(String, u64)> {
        let Some(watermarks) = self.snapshots.get(epoch) else {
            return Vec::new();
        };
        let mut observations = Vec::new();
        for &(i, watermark) in watermarks {
            let source = &self.sources[i];
            if !source.sinks.contains(sink_id) {
                continue;
            }
            let delivered = self.delivered.entry((i, sink_id.to_string())).or_default();
            if watermark <= *delivered {
                continue;
            }
            *delivered = watermark;
            observations.push((source.metadata_id.clone(), now_ms.saturating_sub(watermark)));
        }
        observations
    }
}

static TRACKER: LazyLock<Mutex<Tracker>> = LazyLock::new(Mutex::default);

/// Track a source's watermark for delivery latency. `metadata_id` is the
/// source's metric key. Re-registering the same source replaces its watermark.
pub fn register_source(metadata_id: &str, watermark: Watermark) {
    let sinks = get_metrics_recorder().downstream_sinks(metadata_id);
    TRACKER.lock().register(metadata_id, watermark, sinks);
}

/// Stop recording delivery latency for this process: a job-mode pipeline only
/// backfills.
pub fn disable() {
    TRACKER.lock().disabled = true;
}

/// Snapshot every tracked source's watermark for a timer epoch about to be
/// broadcast.
pub(crate) fn snapshot_epoch(epoch: &CheckpointEpoch) {
    TRACKER.lock().snapshot(epoch.clone());
}

/// Record the delivery latency of `sink_id`'s first ack of `epoch`.
pub(crate) fn record_ack(epoch: &CheckpointEpoch, sink_id: &str) {
    let observations = TRACKER.lock().ack(epoch, sink_id, now_ms());
    if observations.is_empty() {
        return;
    }
    record(&get_metrics_recorder(), sink_id, observations);
}

#[cfg(test)]
pub(crate) fn is_tracked(metadata_id: &str) -> bool {
    TRACKER
        .lock()
        .sources
        .iter()
        .any(|s| s.metadata_id == metadata_id)
}

fn record(recorder: &MetricsRecorder, sink_id: &str, observations: Vec<(String, u64)>) {
    for (metadata_id, lag_ms) in observations {
        recorder.record_time_w_tags(
            DELIVERY_LAG,
            Duration::from_millis(lag_ms),
            vec![("sink_id", sink_id)],
            &metadata_id,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn watermark(ms: u64) -> Watermark {
        Arc::new(std::sync::Mutex::new(Some(ms)))
    }

    fn sinks(names: &[&str]) -> HashSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    fn set(w: &Watermark, ms: u64) {
        *w.lock().unwrap() = Some(ms);
    }

    #[test]
    fn two_sources_record_separate_latencies_at_a_delayed_ack() {
        let mut tracker = Tracker::default();
        tracker.register("app::blocks", watermark(1_000), sinks(&["out"]));
        tracker.register("app::logs", watermark(5_000), sinks(&["out"]));
        tracker.snapshot(CheckpointEpoch(1));

        // The sink acks 20s after the newest block: each source keeps its own lag.
        let mut observed = tracker.ack(&CheckpointEpoch(1), "out", 21_000);
        observed.sort();
        assert_eq!(
            observed,
            vec![
                ("app::blocks".to_string(), 20_000),
                ("app::logs".to_string(), 16_000)
            ]
        );
    }

    #[test]
    fn one_observation_per_successful_delivery() {
        let mut tracker = Tracker::default();
        let w = watermark(1_000);
        tracker.register("app::blocks", w.clone(), sinks(&["out"]));
        tracker.snapshot(CheckpointEpoch(1));
        assert_eq!(tracker.ack(&CheckpointEpoch(1), "out", 2_000).len(), 1);
        // A repeated ack of the same epoch is not a second delivery.
        assert!(tracker.ack(&CheckpointEpoch(1), "out", 3_000).is_empty());

        // No new rows since the last delivery: nothing delivered, nothing recorded.
        tracker.snapshot(CheckpointEpoch(2));
        assert!(tracker.ack(&CheckpointEpoch(2), "out", 4_000).is_empty());

        set(&w, 4_000);
        tracker.snapshot(CheckpointEpoch(3));
        assert_eq!(
            tracker.ack(&CheckpointEpoch(3), "out", 4_500),
            vec![("app::blocks".to_string(), 500)]
        );
    }

    #[test]
    fn unacked_epoch_records_nothing_until_a_later_ack_delivers_it() {
        let mut tracker = Tracker::default();
        let w = watermark(1_000);
        tracker.register("app::blocks", w.clone(), sinks(&["out"]));
        // Epoch 1's write fails: the sink never acks it.
        tracker.snapshot(CheckpointEpoch(1));
        set(&w, 2_000);
        tracker.snapshot(CheckpointEpoch(2));
        assert_eq!(
            tracker.ack(&CheckpointEpoch(2), "out", 9_000),
            vec![("app::blocks".to_string(), 7_000)]
        );
    }

    #[test]
    fn sink_records_only_its_upstream_sources() {
        let mut tracker = Tracker::default();
        tracker.register("app::blocks", watermark(1_000), sinks(&["a"]));
        tracker.register("app::logs", watermark(1_000), sinks(&["b"]));
        tracker.snapshot(CheckpointEpoch(1));
        assert_eq!(
            tracker.ack(&CheckpointEpoch(1), "a", 3_000),
            vec![("app::blocks".to_string(), 2_000)]
        );
        // Each sink delivers independently.
        assert_eq!(
            tracker.ack(&CheckpointEpoch(1), "b", 4_000),
            vec![("app::logs".to_string(), 3_000)]
        );
    }

    #[test]
    fn hybrid_phase_records_as_its_source() {
        let mut tracker = Tracker::default();
        tracker.register("app::blocks::unbounded", watermark(1_000), sinks(&["out"]));
        tracker.snapshot(CheckpointEpoch(1));
        assert_eq!(
            tracker.ack(&CheckpointEpoch(1), "out", 1_500),
            vec![("app::blocks".to_string(), 500)]
        );
    }

    #[test]
    fn disabled_and_unfed_sources_record_nothing() {
        let mut tracker = Tracker::default();
        tracker.register("app::orphan", watermark(1_000), HashSet::new());
        tracker.register(
            "app::blocks",
            Arc::new(std::sync::Mutex::new(None)),
            sinks(&["out"]),
        );
        tracker.snapshot(CheckpointEpoch(1));
        assert!(tracker.ack(&CheckpointEpoch(1), "out", 2_000).is_empty());

        let mut tracker = Tracker::default();
        tracker.register("app::blocks", watermark(1_000), sinks(&["out"]));
        tracker.disabled = true;
        tracker.snapshot(CheckpointEpoch(1));
        assert!(tracker.ack(&CheckpointEpoch(1), "out", 2_000).is_empty());
    }

    #[test]
    fn ack_records_histogram_with_source_and_sink_identity() {
        use crate::telemetry::recorder::test_support;
        let _guard = test_support::TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        test_support::init_recorder_with_sources_and_sink(
            &["delivery_src_a", "delivery_src_b"],
            "delivery_sink",
        );
        let now = now_ms();
        register_source("delivery_src_a", watermark(now - 3_000));
        register_source("delivery_src_b", watermark(now - 40_000));
        // Epochs far above any a coordinator test mints on the shared tracker.
        let epoch = CheckpointEpoch(9_000_001);
        snapshot_epoch(&epoch);
        record_ack(&epoch, "delivery_sink");
        record_ack(&epoch, "delivery_sink");
        // A failed write never acks.
        snapshot_epoch(&CheckpointEpoch(9_000_002));

        let (a_sum, a_count) =
            test_support::histogram_samples(DELIVERY_LAG, "delivery_src_a", "delivery_sink");
        let (b_sum, b_count) =
            test_support::histogram_samples(DELIVERY_LAG, "delivery_src_b", "delivery_sink");
        assert_eq!((a_count, b_count), (1, 1));
        assert!((3_000..3_000 + 5_000).contains(&a_sum), "{a_sum}");
        assert!((40_000..40_000 + 5_000).contains(&b_sum), "{b_sum}");
        assert_eq!(
            test_support::histogram_bounds(DELIVERY_LAG),
            Some(DELIVERY_LAG_BOUNDARIES_MS.to_vec())
        );
    }
}
