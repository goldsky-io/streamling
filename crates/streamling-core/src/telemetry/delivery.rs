//! Block-to-delivery latency: how long after its event (block) time a source's
//! data is acknowledged by each sink that wrote it.
//!
//! A live source stamps every non-empty batch it outputs (after its own filter)
//! with a delivery token: its newest event time among those rows, keyed by the
//! source. Tokens ride the batch's schema metadata next to checkpoint markers,
//! so they stay in stream order with the data. A sink collects the tokens of the
//! non-empty batches it receives; the next checkpoint marker in its stream seals
//! them into that epoch, and the sink's first ack of the epoch records
//! `ack time - token` on `delivery_lag` once per source. An epoch the sink never
//! acks records nothing, and neither does a source none of whose rows reached
//! the sink in that epoch. Only sinks whose ack means the destination accepted
//! every row they received collect tokens (`WrappingDataSink::with_delivery_tracking`).
//!
//! Bounded scans (hybrid backfill phases, table scans) do not stamp, and job
//! mode disables stamping for the whole process.

use crate::checkpoints::checkpoint_management::{CheckpointEpoch, now_ms};
use crate::telemetry::EventTimeReader;
use crate::telemetry::provider::strip_hybrid_phase_suffix;
use crate::telemetry::recorder::{MetricsRecorder, get_metrics_recorder};
use arrow::array::{RecordBatch, RecordBatchOptions};
use arrow::datatypes::Schema;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use tracing::debug;

/// Histogram of block-to-delivery latency, in milliseconds, tagged with the
/// source's node tags plus `sink_id`.
pub const DELIVERY_LAG: &str = "delivery_lag";

/// Batch schema metadata key holding a batch's delivery tokens: a JSON object
/// of source metric key to newest event time, unix milliseconds.
pub const DELIVERY_TOKENS_KEY: &str = "delivery_tokens";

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

/// Sealed epochs a sink has not acked yet. An ack for an older epoch records
/// nothing.
const MAX_SEALED: usize = 1024;

/// Source metric key -> newest event time, unix milliseconds.
pub type Tokens = BTreeMap<String, u64>;

static DISABLED: AtomicBool = AtomicBool::new(false);

/// `(epoch, sink)` -> tokens the sink wrote before that epoch's marker.
static SEALED: LazyLock<Mutex<BTreeMap<(CheckpointEpoch, String), Tokens>>> =
    LazyLock::new(Mutex::default);

/// Stop stamping delivery tokens for this process: a job-mode pipeline only
/// backfills.
pub fn disable() {
    DISABLED.store(true, Ordering::Relaxed);
}

pub(crate) fn enabled() -> bool {
    !DISABLED.load(Ordering::Relaxed)
}

/// The delivery tokens `metadata` carries.
pub fn tokens(metadata: &HashMap<String, String>) -> Option<Tokens> {
    let serialized = metadata.get(DELIVERY_TOKENS_KEY)?;
    serde_json::from_str(serialized).ok()
}

/// Keep, per source, the newer of the two event times.
pub fn merge_tokens(into: &mut Tokens, from: Tokens) {
    for (source, event_time) in from {
        let newest = into.entry(source).or_default();
        *newest = (*newest).max(event_time);
    }
}

/// `batch` with its delivery tokens replaced by `tokens`; none when empty.
pub fn with_tokens(batch: RecordBatch, tokens: &Tokens) -> RecordBatch {
    let mut metadata = batch.schema().metadata().clone();
    if tokens.is_empty() {
        if metadata.remove(DELIVERY_TOKENS_KEY).is_none() {
            return batch;
        }
    } else {
        let serialized = serde_json::to_string(tokens).expect("token map serializes");
        metadata.insert(DELIVERY_TOKENS_KEY.to_string(), serialized);
    }
    let schema = Arc::new(Schema::new_with_metadata(
        batch.schema().fields().clone(),
        metadata,
    ));
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema, batch.columns().to_vec(), &options)
        .expect("only metadata changed")
}

/// Stamps a live source's output batches with its delivery token.
#[derive(Debug, Clone)]
pub struct DeliveryStamp {
    /// Metric key the source's observations record under: a hybrid phase
    /// records as its hybrid source.
    source: String,
    reader: EventTimeReader,
}

impl DeliveryStamp {
    pub fn new(metadata_id: &str, reader: EventTimeReader) -> Self {
        Self {
            source: strip_hybrid_phase_suffix(metadata_id).to_string(),
            reader,
        }
    }

    pub fn column_name(&self) -> &str {
        self.reader.column_name()
    }

    /// `batch` carrying this source's newest event time among its rows. A batch
    /// without rows, or without a readable event time, carries no token.
    pub fn stamp(&self, batch: RecordBatch) -> RecordBatch {
        let mut newest = None;
        // The source's event-time instrumentation already warns on a misread.
        if let Err(e) = self.reader.for_each_value(&batch, |value| {
            newest = newest.max(value);
        }) {
            debug!("delivery token skipped for source '{}': {}", self.source, e);
            return batch;
        }
        let Some(newest) = newest else {
            return batch;
        };
        let mut tokens = tokens(batch.schema().metadata()).unwrap_or_default();
        merge_tokens(&mut tokens, Tokens::from([(self.source.clone(), newest)]));
        with_tokens(batch, &tokens)
    }
}

/// One sink write stream's view of the tokens it delivers.
#[derive(Debug)]
pub struct SinkDeliveries {
    sink_id: String,
    pending: Tokens,
}

impl SinkDeliveries {
    pub fn new(sink_id: impl Into<String>) -> Self {
        Self {
            sink_id: sink_id.into(),
            pending: Tokens::new(),
        }
    }

    /// Account for `batch`, about to be written, whose checkpoint markers are
    /// `markers`. Returns the batch without its tokens.
    pub fn observe(&mut self, batch: RecordBatch, markers: &[CheckpointEpoch]) -> RecordBatch {
        let Some(tokens) = tokens(batch.schema().metadata()) else {
            self.seal(markers);
            return batch;
        };
        // A batch whose rows were all dropped upstream delivered nothing.
        if batch.num_rows() > 0 {
            merge_tokens(&mut self.pending, tokens);
        }
        self.seal(markers);
        with_tokens(batch, &Tokens::new())
    }

    /// The batch's rows precede its markers, so its tokens belong to the first.
    fn seal(&mut self, markers: &[CheckpointEpoch]) {
        if self.pending.is_empty() {
            return;
        }
        let Some(epoch) = markers.iter().min() else {
            return;
        };
        let pending = std::mem::take(&mut self.pending);
        let mut sealed = SEALED.lock();
        merge_tokens(
            sealed
                .entry((epoch.clone(), self.sink_id.clone()))
                .or_default(),
            pending,
        );
        while sealed.len() > MAX_SEALED {
            sealed.pop_first();
        }
    }
}

/// The tokens `sink_id` sealed into `epoch` that its ack would record.
#[cfg(any(test, feature = "test-utils"))]
pub fn sealed_tokens(epoch: &CheckpointEpoch, sink_id: &str) -> Option<Tokens> {
    SEALED
        .lock()
        .get(&(epoch.clone(), sink_id.to_string()))
        .cloned()
}

/// `(source, lag_ms)` for each source `sink_id`'s ack of `epoch` delivered.
fn take_observations(epoch: &CheckpointEpoch, sink_id: &str, now_ms: u64) -> Vec<(String, u64)> {
    let Some(tokens) = SEALED.lock().remove(&(epoch.clone(), sink_id.to_string())) else {
        return Vec::new();
    };
    tokens
        .into_iter()
        .map(|(source, event_time)| (source, now_ms.saturating_sub(event_time)))
        .collect()
}

/// Record the delivery latency of `sink_id`'s first ack of `epoch`.
pub(crate) fn record_ack(epoch: &CheckpointEpoch, sink_id: &str) {
    let observations = take_observations(epoch, sink_id, now_ms());
    if observations.is_empty() {
        return;
    }
    record(&get_metrics_recorder(), sink_id, observations);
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
pub(crate) mod tests {
    use super::*;
    use crate::topology::EventTimeUnit;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field};

    /// A batch of `block_timestamp` seconds.
    pub(crate) fn blocks(seconds: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "block_timestamp",
            DataType::Int64,
            true,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(seconds.to_vec()))]).unwrap()
    }

    pub(crate) fn stamp(source: &str) -> DeliveryStamp {
        DeliveryStamp::new(
            source,
            EventTimeReader::new("block_timestamp", Some(EventTimeUnit::Seconds)),
        )
    }

    fn epoch(n: u64) -> CheckpointEpoch {
        CheckpointEpoch(n)
    }

    #[test]
    fn stamp_carries_the_newest_event_time_of_the_rows() {
        let stamped = stamp("app::blocks").stamp(blocks(&[3, 9, 5]));
        assert_eq!(
            tokens(stamped.schema().metadata()),
            Some(Tokens::from([("app::blocks".to_string(), 9_000)]))
        );
        // No rows: nothing to deliver.
        let empty = stamp("app::blocks").stamp(blocks(&[]));
        assert_eq!(tokens(empty.schema().metadata()), None);
    }

    #[test]
    fn hybrid_phase_stamps_as_its_source() {
        let stamped = stamp("app::blocks::unbounded").stamp(blocks(&[1]));
        assert_eq!(
            tokens(stamped.schema().metadata()),
            Some(Tokens::from([("app::blocks".to_string(), 1_000)]))
        );
    }

    #[test]
    fn two_sources_record_separate_latencies_at_a_delayed_ack() {
        let fast = stamp("app::fast_src").stamp(blocks(&[100]));
        let slow = stamp("app::slow_src").stamp(blocks(&[40]));
        let mut sink = SinkDeliveries::new("two_sources_sink");
        sink.observe(fast, &[]);
        sink.observe(slow, &[epoch(1)]);

        // The sink acks 20s after the fast source's block.
        let mut observed = take_observations(&epoch(1), "two_sources_sink", 120_000);
        observed.sort();
        assert_eq!(
            observed,
            vec![
                ("app::fast_src".to_string(), 20_000),
                ("app::slow_src".to_string(), 80_000)
            ]
        );
        // A repeated ack delivers nothing new.
        assert!(take_observations(&epoch(1), "two_sources_sink", 130_000).is_empty());
    }

    #[test]
    fn filtered_empty_batch_delivers_nothing() {
        // A transform dropped every row but forwarded the batch for its marker.
        let stamped = stamp("app::blocks").stamp(blocks(&[5]));
        let emptied = stamped.slice(0, 0);
        let mut sink = SinkDeliveries::new("filtered_sink");
        let written = sink.observe(emptied, &[epoch(1)]);
        assert_eq!(tokens(written.schema().metadata()), None);
        assert!(take_observations(&epoch(1), "filtered_sink", 9_000).is_empty());
    }

    #[test]
    fn rows_ahead_of_a_marker_belong_to_its_epoch() {
        let mut sink = SinkDeliveries::new("ordered_sink");
        // A batch filled while the epoch was minted still precedes its marker.
        sink.observe(stamp("app::blocks").stamp(blocks(&[10])), &[]);
        sink.observe(blocks(&[]), &[epoch(1)]);
        sink.observe(stamp("app::blocks").stamp(blocks(&[20])), &[]);
        sink.observe(blocks(&[]), &[epoch(2)]);
        assert_eq!(
            take_observations(&epoch(1), "ordered_sink", 12_000),
            vec![("app::blocks".to_string(), 2_000)]
        );
        assert_eq!(
            take_observations(&epoch(2), "ordered_sink", 21_000),
            vec![("app::blocks".to_string(), 1_000)]
        );
    }

    #[test]
    fn unacked_epoch_records_nothing() {
        let mut sink = SinkDeliveries::new("failed_sink");
        sink.observe(stamp("app::blocks").stamp(blocks(&[10])), &[epoch(1)]);
        // Epoch 1 is never acked; epoch 2 only reports what came after it.
        sink.observe(stamp("app::blocks").stamp(blocks(&[20])), &[epoch(2)]);
        assert_eq!(
            take_observations(&epoch(2), "failed_sink", 25_000),
            vec![("app::blocks".to_string(), 5_000)]
        );
    }

    #[test]
    fn ack_records_histogram_with_source_and_sink_identity() {
        use crate::telemetry::recorder::test_support;
        let _guard = test_support::TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        test_support::init_recorder_with_nodes(&[
            "delivery_src_a",
            "delivery_src_b",
            "delivery_app::hybrid_src",
        ]);
        let now_s = (now_ms() / 1_000) as i64;
        let mut sink = SinkDeliveries::new("delivery_sink");
        sink.observe(stamp("delivery_src_a").stamp(blocks(&[now_s - 3])), &[]);
        // A hybrid's live phase records under the hybrid source's own entry.
        sink.observe(
            stamp("delivery_app::hybrid_src::unbounded").stamp(blocks(&[now_s - 7])),
            &[],
        );
        sink.observe(
            stamp("delivery_src_b").stamp(blocks(&[now_s - 40])),
            &[epoch(9_000_001)],
        );
        record_ack(&epoch(9_000_001), "delivery_sink");
        record_ack(&epoch(9_000_001), "delivery_sink");

        let (a_sum, a_count) =
            test_support::histogram_samples(DELIVERY_LAG, "delivery_src_a", "delivery_sink");
        let (b_sum, b_count) =
            test_support::histogram_samples(DELIVERY_LAG, "delivery_src_b", "delivery_sink");
        let (h_sum, h_count) = test_support::histogram_samples(
            DELIVERY_LAG,
            "delivery_app::hybrid_src",
            "delivery_sink",
        );
        assert_eq!((a_count, b_count, h_count), (1, 1, 1));
        assert!((7_000..9_000).contains(&h_sum), "{h_sum}");
        assert!((3_000..5_000).contains(&a_sum), "{a_sum}");
        assert!((40_000..42_000).contains(&b_sum), "{b_sum}");
        assert_eq!(
            test_support::histogram_bounds(DELIVERY_LAG),
            Some(DELIVERY_LAG_BOUNDARIES_MS.to_vec())
        );
    }
}
