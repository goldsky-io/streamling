use crate::checkpoints::checkpoint_management::{
    CheckpointMessage, enrich_batch_metadata_with_checkpoints, extract_checkpoint_messages,
    strip_checkpoint_messages,
};
use crate::table::read::latest_mark_stamps;
use crate::telemetry::delivery;
use crate::utils::batch::enrich_batch_with_metadata;
use datafusion::arrow::array::{Array, AsArray, OffsetSizeTrait, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::DataType;
use datafusion::error::DataFusionError;
use futures::StreamExt;
use futures::stream::Stream;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

/// Default for `max_batch_bytes`: the most bytes one emitted batch may take
/// once a sink materializes it, i.e. copies every view and dictionary value out
/// per row (the ClickHouse sink casts `Utf8View` to `LargeUtf8`). Rows sharing
/// one value pay for it once each, so `batch_size` alone cannot bound sink
/// memory. The config load keeps any override under `i32::MAX`; a row's bytes
/// are never fewer than its i32 offset units (string bytes, list elements), so
/// that also keeps `concat_batches` clear of i32 offset overflow for string,
/// binary, list and map columns. Dictionary values no row refers to are not
/// counted, although a concat copies them.
pub const DEFAULT_MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;

/// Adds each row's materialized size in bytes to `sizes`, one entry per row.
fn add_row_bytes(array: &dyn Array, sizes: &mut [usize]) {
    match array.data_type() {
        DataType::Utf8View => add_view_lengths(array.as_string_view().views(), sizes),
        DataType::BinaryView => add_view_lengths(array.as_binary_view().views(), sizes),
        DataType::Utf8 => add_offset_lengths(array.as_string::<i32>().value_offsets(), sizes),
        DataType::LargeUtf8 => add_offset_lengths(array.as_string::<i64>().value_offsets(), sizes),
        DataType::Binary => add_offset_lengths(array.as_binary::<i32>().value_offsets(), sizes),
        DataType::LargeBinary => {
            add_offset_lengths(array.as_binary::<i64>().value_offsets(), sizes)
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            add_child_ranges(list.value_offsets(), list.values().as_ref(), sizes);
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            add_child_ranges(list.value_offsets(), list.values().as_ref(), sizes);
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            add_child_ranges(map.value_offsets(), map.entries(), sizes);
        }
        DataType::FixedSizeList(_, width) => {
            let child = row_bytes(array.as_fixed_size_list().values().as_ref());
            for (size, chunk) in sizes.iter_mut().zip(child.chunks((*width as usize).max(1))) {
                *size += chunk.iter().sum::<usize>();
            }
        }
        DataType::Struct(_) => {
            for column in array.as_struct().columns() {
                add_row_bytes(column.as_ref(), sizes);
            }
        }
        DataType::Dictionary(key_type, _) => {
            let dictionary = array.as_any_dictionary();
            let key_width = key_type.primitive_width().unwrap_or(0);
            let values = dictionary.values();
            if values.is_empty() {
                sizes.iter_mut().for_each(|size| *size += key_width);
                return;
            }
            let value_bytes = row_bytes(values.as_ref());
            let keys = dictionary.keys();
            for (row, (size, key)) in sizes
                .iter_mut()
                .zip(dictionary.normalized_keys())
                .enumerate()
            {
                // A null key's normalized index is arbitrary: it has no value.
                *size += key_width
                    + if keys.is_valid(row) {
                        value_bytes[key]
                    } else {
                        0
                    };
            }
        }
        data_type => {
            let width = match data_type {
                DataType::FixedSizeBinary(width) => *width as usize,
                DataType::Boolean => 1,
                DataType::Null => 0,
                // Rarer layouts (Union, RunEndEncoded, ListView): spread the slice's buffers evenly.
                _ => data_type.primitive_width().unwrap_or_else(|| {
                    (array.to_data().get_slice_memory_size().unwrap_or(0) / array.len().max(1))
                        .max(1)
                }),
            };
            sizes.iter_mut().for_each(|size| *size += width);
        }
    }
}

fn row_bytes(array: &dyn Array) -> Vec<usize> {
    let mut sizes = vec![0; array.len()];
    add_row_bytes(array, &mut sizes);
    sizes
}

fn add_view_lengths(views: &[u128], sizes: &mut [usize]) {
    for (size, view) in sizes.iter_mut().zip(views) {
        // A view's low 32 bits are its value's length, inline or not.
        *size += *view as u32 as usize;
    }
}

fn add_offset_lengths<O: OffsetSizeTrait>(offsets: &[O], sizes: &mut [usize]) {
    for (size, window) in sizes.iter_mut().zip(offsets.windows(2)) {
        *size += window[1].as_usize() - window[0].as_usize();
    }
}

fn add_child_ranges<O: OffsetSizeTrait>(offsets: &[O], values: &dyn Array, sizes: &mut [usize]) {
    let start = offsets[0].as_usize();
    let end = offsets[offsets.len() - 1].as_usize();
    let child = row_bytes(values.slice(start, end - start).as_ref());
    for (size, window) in sizes.iter_mut().zip(offsets.windows(2)) {
        // An element counts at least 1 byte: list offsets count elements, and
        // the byte limit is what keeps a merged batch's i32 offsets in range.
        *size += child[window[0].as_usize() - start..window[1].as_usize() - start]
            .iter()
            .map(|bytes| (*bytes).max(1))
            .sum::<usize>();
    }
}

/// A queued batch, each of its rows' materialized size in bytes, and how many
/// rows from its front have already been flushed.
struct Pending {
    batch: RecordBatch,
    row_bytes: Vec<usize>,
    taken: usize,
}

impl Pending {
    fn new(batch: RecordBatch) -> Self {
        let mut row_bytes = vec![0; batch.num_rows()];
        for column in batch.columns() {
            add_row_bytes(column.as_ref(), &mut row_bytes);
        }
        Self {
            batch,
            row_bytes,
            taken: 0,
        }
    }

    fn remaining(&self) -> &[usize] {
        &self.row_bytes[self.taken..]
    }

    /// Takes the next `rows` rows without the checkpoint messages: a marker
    /// follows every row of its batch, so it leaves with the last of them.
    fn take(&mut self, rows: usize) -> RecordBatch {
        let head = strip_checkpoint_messages(&self.batch.slice(self.taken, rows));
        self.taken += rows;
        head
    }

    /// The rows not yet taken, with the checkpoint messages.
    fn into_batch(self) -> RecordBatch {
        if self.taken == 0 {
            self.batch
        } else {
            self.batch
                .slice(self.taken, self.batch.num_rows() - self.taken)
        }
    }
}

pub struct BatchAccumulator {
    batch_size: usize,
    batch_flush_interval: Option<Duration>,
    max_batch_bytes: usize,
    accumulated_batches: VecDeque<Pending>,
    current_row_count: usize,
    current_bytes: usize,
    last_flush_time: Instant,
}

impl BatchAccumulator {
    pub fn new(batch_size: usize, batch_flush_interval: Option<Duration>) -> Self {
        Self {
            batch_size,
            batch_flush_interval,
            max_batch_bytes: DEFAULT_MAX_BATCH_BYTES,
            accumulated_batches: VecDeque::new(),
            current_row_count: 0,
            current_bytes: 0,
            last_flush_time: Instant::now(),
        }
    }

    fn with_max_batch_bytes(mut self, max_batch_bytes: usize) -> Self {
        self.max_batch_bytes = max_batch_bytes;
        self
    }

    pub fn push(&mut self, batch: RecordBatch) -> Option<VecDeque<RecordBatch>> {
        // Check if batch has checkpoint metadata - empty batches with checkpoint data must be preserved
        let has_checkpoint_data =
            !extract_checkpoint_messages(batch.schema().metadata()).is_empty();

        if batch.num_rows() == 0 {
            // If empty batch has checkpoint metadata, add it to accumulated batches
            if has_checkpoint_data {
                self.accumulated_batches.push_back(Pending::new(batch));
                // Nothing precedes it, so releasing now cannot ack ahead of data.
                if self.current_row_count == 0 {
                    return self.flush();
                }
            }
            return None;
        }

        let pending = Pending::new(batch);
        self.current_row_count += pending.row_bytes.len();
        self.current_bytes += pending.row_bytes.iter().sum::<usize>();
        self.accumulated_batches.push_back(pending);

        if self.should_flush_by_size() {
            self.flush()
        } else {
            None
        }
    }

    pub fn should_flush_by_size(&self) -> bool {
        self.current_row_count >= self.batch_size || self.current_bytes >= self.max_batch_bytes
    }

    pub fn should_flush_by_time(&self) -> bool {
        match self.batch_flush_interval {
            Some(interval) => self.last_flush_time.elapsed() >= interval,
            None => false,
        }
    }

    pub fn check_time_flush(&mut self) -> Option<VecDeque<RecordBatch>> {
        if self.should_flush_by_time() && !self.accumulated_batches.is_empty() {
            self.flush()
        } else {
            None
        }
    }

    /// Flushes up to `batch_size` rows and `max_batch_bytes` materialized
    /// bytes from the front of the queue, splitting the batch where a limit
    /// falls. The first row always goes, so a row over `max_batch_bytes` goes
    /// out alone. A single call may leave data accumulated; call in a loop
    /// until `None` (queue empty) to drain everything.
    pub fn flush(&mut self) -> Option<VecDeque<RecordBatch>> {
        if self.accumulated_batches.is_empty() {
            return None;
        }

        let mut batches_to_return = VecDeque::new();
        let mut rows_included = 0;
        let mut bytes_included = 0;

        while let Some(mut pending) = self.accumulated_batches.pop_front() {
            // With batch_size 0 nothing would ever be packed and flush() could
            // return None while still holding data; the first batch has no
            // row limit so every flush makes progress.
            let row_budget = if self.batch_size == 0 && batches_to_return.is_empty() {
                usize::MAX
            } else {
                self.batch_size.saturating_sub(rows_included)
            };

            let mut rows = 0;
            let remaining = pending.remaining();
            let remaining_rows = remaining.len();
            for &row_bytes in remaining.iter().take(row_budget) {
                if rows_included + rows > 0 && bytes_included + row_bytes > self.max_batch_bytes {
                    break;
                }
                bytes_included += row_bytes;
                rows += 1;
            }
            rows_included += rows;

            if rows < remaining_rows {
                if rows > 0 {
                    batches_to_return.push_back(pending.take(rows));
                }
                self.accumulated_batches.push_front(pending);
                break;
            }
            batches_to_return.push_back(pending.into_batch());
        }

        self.current_row_count -= rows_included;
        self.current_bytes -= bytes_included;
        self.last_flush_time = Instant::now();

        if batches_to_return.is_empty() {
            None
        } else {
            Some(batches_to_return)
        }
    }

    pub fn is_empty(&self) -> bool {
        self.accumulated_batches.is_empty()
    }

    pub fn current_row_count(&self) -> usize {
        self.current_row_count
    }
}

/// Merge a VecDeque of RecordBatches into a single RecordBatch.
///
/// Preserves all checkpoint messages from all batches, and stamps each
/// table's latest mark among the data batches. Only performs actual
/// data copying (via `concat_batches`) when there are multiple data batches;
/// a single data batch is returned directly.
///
/// Returns `Ok(None)` only when the input is empty.
pub fn merge_batches(
    batches: VecDeque<RecordBatch>,
) -> Result<Option<RecordBatch>, DataFusionError> {
    if batches.is_empty() {
        return Ok(None);
    }

    let mut all_checkpoint_messages: Vec<CheckpointMessage> = Vec::new();
    let mut data_batches: Vec<RecordBatch> = Vec::new();
    // Only rows deliver: an emptied batch's tokens are dropped.
    let mut tokens = delivery::Tokens::new();

    for batch in &batches {
        let messages = extract_checkpoint_messages(batch.schema().metadata());
        all_checkpoint_messages.extend(messages);

        if batch.num_rows() > 0 {
            if let Some(batch_tokens) = delivery::tokens(batch.schema().metadata()) {
                delivery::merge_tokens(&mut tokens, batch_tokens);
            }
            data_batches.push(strip_checkpoint_messages(batch));
        }
    }

    let marks = latest_mark_stamps(
        data_batches
            .iter()
            .map(|batch| batch.schema_ref().metadata()),
    )?;
    let merged = if data_batches.is_empty() {
        // All batches were empty (checkpoint-only). Return an empty batch preserving schema.
        strip_checkpoint_messages(&batches[0])
    } else if data_batches.len() == 1 {
        data_batches
            .into_iter()
            .next()
            .expect("guaranteed by len == 1 check")
    } else {
        let schema = data_batches[0].schema();
        delivery::with_tokens(concat_batches(&schema, data_batches.iter())?, &tokens)
    };

    if all_checkpoint_messages.is_empty() && marks.is_empty() {
        return Ok(Some(merged));
    }
    // Replaces the metadata, so it starts from the merged batch's.
    let mut metadata: HashMap<String, String> = merged.schema().metadata().clone();
    metadata.extend(marks);
    if !all_checkpoint_messages.is_empty() {
        enrich_batch_metadata_with_checkpoints(&mut metadata, &all_checkpoint_messages);
    }
    Ok(Some(enrich_batch_with_metadata(merged, metadata)?))
}

/// How far to shift one stream's flush timer so that accumulators created
/// together — one per partition, or one per fan-out sink — spread their flushes
/// evenly across the interval instead of firing on the same tick.
///
/// `tokio::time::interval` is anchored to creation time, not to the last flush,
/// so without this every stream started at the same moment keeps flushing on the
/// same grid for the life of the job. Each flush merges, copies and serializes a
/// full `batch_size` batch, so simultaneous flushes stack those peaks into one
/// memory spike.
fn flush_stagger(interval: Duration, position: usize, total: usize) -> Duration {
    if total <= 1 || position >= total {
        return Duration::ZERO;
    }
    interval.mul_f64(position as f64 / total as f64)
}

pub struct AsyncBatchAccumulator {
    accumulator: BatchAccumulator,
    batch_flush_interval: Option<Duration>,
    flush_stagger: Duration,
    name: String,
}

impl AsyncBatchAccumulator {
    pub fn new(batch_size: usize, batch_flush_interval: Option<Duration>) -> Self {
        Self {
            accumulator: BatchAccumulator::new(batch_size, batch_flush_interval),
            batch_flush_interval,
            flush_stagger: Duration::ZERO,
            name: String::new(),
        }
    }

    pub fn with_name(mut self, name: String) -> Self {
        self.name = name;
        self
    }

    /// Offsets this stream's flush timer by its share of the interval, so
    /// concurrent streams don't flush in lockstep — see [`flush_stagger`].
    /// `position` is this stream's index among `total` streams sharing the sink.
    pub fn with_flush_stagger(mut self, position: usize, total: usize) -> Self {
        self.flush_stagger = self
            .batch_flush_interval
            .map(|interval| flush_stagger(interval, position, total))
            .unwrap_or_default();
        self
    }

    /// Bytes a flushed batch may hold once view and dictionary values are copied out.
    pub fn with_max_batch_bytes(mut self, max_batch_bytes: usize) -> Self {
        self.accumulator = self.accumulator.with_max_batch_bytes(max_batch_bytes);
        self
    }

    /// Transforms an input stream into a stream of merged, re-batched RecordBatches.
    ///
    /// Each output batch contains up to `batch_size` rows and `max_batch_bytes`
    /// materialized bytes (merged via `concat_batches` when multiple small
    /// batches are accumulated). When `batch_flush_interval` is set, partial
    /// batches are emitted after the interval. When it is `None`, only
    /// size-based flushing is used.
    pub fn process_stream<S>(
        mut self,
        mut stream: S,
    ) -> impl Stream<Item = Result<RecordBatch, DataFusionError>>
    where
        S: Stream<Item = Result<RecordBatch, DataFusionError>> + Unpin + 'static,
    {
        async_stream::stream! {
            // Helper macro: merge batches, yield Ok on success, yield Err and return on failure
            macro_rules! yield_merged {
                ($batches:expr) => {
                    match merge_batches($batches) {
                        Ok(Some(merged)) => yield Ok(merged),
                        Ok(None) => {}
                        Err(e) => {
                            yield Err(e);
                            return;
                        }
                    }
                };
            }

            // Macro for processing a single batch from the input stream
            macro_rules! handle_batch {
                ($batch:expr) => {
                    let batch = $batch;
                    // A batch carrying checkpoint messages drains the accumulator
                    // rather than waiting for `batch_size` rows or a flush
                    // interval that may not be configured at all. The source that
                    // sent the marker can hold its stream open until the epoch
                    // finalizes, so holding it back here deadlocks the pipeline
                    // instead of merely delaying a checkpoint. Markers arrive once
                    // an epoch, so the partial flush costs next to nothing.
                    let carries_checkpoint =
                        !extract_checkpoint_messages(batch.schema().metadata()).is_empty();
                    if let Some(batches) = self.accumulator.push(batch) {
                        yield_merged!(batches);
                    }
                    while (carries_checkpoint && !self.accumulator.is_empty())
                        || self.accumulator.should_flush_by_size()
                    {
                        if let Some(batches) = self.accumulator.flush() {
                            yield_merged!(batches);
                        } else {
                            break;
                        }
                    }
                };
            }

            if let Some(interval) = self.batch_flush_interval {
                // Time + size based flushing
                let mut timer = tokio::time::interval_at(
                    tokio::time::Instant::now() + self.flush_stagger,
                    interval,
                );
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                loop {
                    tokio::select! {
                        batch_opt = stream.next() => {
                            match batch_opt {
                                Some(Ok(batch)) => { handle_batch!(batch); }
                                Some(Err(e)) => {
                                    tracing::debug!("BatchAccumulator [{}]: Error from input stream: {}", self.name, e);
                                    yield Err(e);
                                    return;
                                }
                                None => {
                                    while let Some(batches) = self.accumulator.flush() {
                                        yield_merged!(batches);
                                    }
                                    break;
                                }
                            }
                        }
                        _ = timer.tick() => {
                            if self.accumulator.should_flush_by_time()
                                && let Some(batches) = self.accumulator.flush() {
                                yield_merged!(batches);
                            }
                        }
                    }
                }
            } else {
                // Size-only flushing (no timer)
                while let Some(result) = stream.next().await {
                    match result {
                        Ok(batch) => { handle_batch!(batch); }
                        Err(e) => {
                            tracing::debug!("BatchAccumulator [{}]: Error from input stream: {}", self.name, e);
                            yield Err(e);
                            return;
                        }
                    }
                }
                // Flush remaining
                while let Some(batches) = self.accumulator.flush() {
                    yield_merged!(batches);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, BooleanArray, Int32Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use futures::stream;
    use std::sync::Arc;
    use tokio::time::{sleep, timeout};

    fn create_test_batch(num_rows: usize) -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]);

        let ids: Vec<i32> = (0..num_rows as i32).collect();
        let names: Vec<String> = (0..num_rows).map(|i| format!("name_{}", i)).collect();

        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from(
                    names.iter().map(|s| s.as_str()).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_batch_size_threshold() {
        let accumulator = AsyncBatchAccumulator::new(100, Some(Duration::from_secs(1)));

        let batches = vec![
            Ok(create_test_batch(50)),
            Ok(create_test_batch(30)),
            Ok(create_test_batch(30)),
        ];
        let input = stream::iter(batches);

        let output: Vec<RecordBatch> = accumulator
            .process_stream(Box::pin(input))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();

        assert_eq!(output.len(), 2); // First flush at 100 rows, second flush for remaining 10
        assert_eq!(output[0].num_rows(), 100); // First flush: 50 + 30 + 20 = 100
        assert_eq!(output[1].num_rows(), 10); // Second flush: remaining 10 rows
    }

    #[test]
    fn test_partial_batch_splitting() {
        let mut accumulator = BatchAccumulator::new(75, Some(Duration::from_secs(60)));

        let batch1 = create_test_batch(50);
        assert!(accumulator.push(batch1).is_none());

        let batch2 = create_test_batch(50);
        let result = accumulator.push(batch2);
        assert!(result.is_some());

        let flushed = result.unwrap();
        let total_rows: usize = flushed.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 75);
        assert_eq!(accumulator.current_row_count(), 25);
    }

    #[test]
    fn test_manual_time_check() {
        let mut accumulator = BatchAccumulator::new(1000, Some(Duration::from_millis(50)));

        let batch1 = create_test_batch(10);
        assert!(accumulator.push(batch1).is_none());

        assert!(accumulator.check_time_flush().is_none());

        std::thread::sleep(Duration::from_millis(60));

        let result = accumulator.check_time_flush();
        assert!(result.is_some());

        let flushed = result.unwrap();
        let total_rows: usize = flushed.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 10);
    }

    #[test]
    fn test_flush_drains_below_batch_size() {
        let mut accumulator = BatchAccumulator::new(1000, Some(Duration::from_secs(60)));

        accumulator.push(create_test_batch(10));
        accumulator.push(create_test_batch(20));
        accumulator.push(create_test_batch(30));

        let flushed = accumulator.flush().unwrap();
        assert_eq!(flushed.len(), 3);
        let total_rows: usize = flushed.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 60);
        assert_eq!(accumulator.current_row_count(), 0);
        assert!(accumulator.is_empty());
        assert!(accumulator.flush().is_none());
    }

    #[test]
    fn test_empty_batch_handling() {
        let mut accumulator = BatchAccumulator::new(100, Some(Duration::from_secs(60)));

        let empty_batch = create_test_batch(0);
        // Empty batch without checkpoint data should be discarded
        assert!(accumulator.push(empty_batch).is_none());
        assert_eq!(accumulator.current_row_count(), 0);

        let normal_batch = create_test_batch(50);
        assert!(accumulator.push(normal_batch).is_none());
        assert_eq!(accumulator.current_row_count(), 50);
    }

    #[test]
    fn test_empty_batch_with_checkpoint_metadata_preserved() {
        use crate::checkpoints::checkpoint_management::{
            CheckpointEpoch, CheckpointMessage, enrich_batch_metadata_with_checkpoints,
        };
        use crate::utils::batch::enrich_batch_with_metadata;
        use std::collections::HashMap;

        let mut accumulator = BatchAccumulator::new(100, Some(Duration::from_secs(60)));

        // Create an empty batch with checkpoint metadata
        let empty_batch = create_test_batch(0);
        let mut metadata = HashMap::new();
        enrich_batch_metadata_with_checkpoints(
            &mut metadata,
            &[CheckpointMessage::Marker {
                epoch: CheckpointEpoch(1),
                created_at_ms: 1000,
            }],
        );
        let empty_batch_with_checkpoint =
            enrich_batch_with_metadata(empty_batch, metadata).unwrap();

        // With no data pending there is nothing the marker could be acked ahead
        // of, so it is released immediately instead of waiting for the timer.
        let batches = accumulator
            .push(empty_batch_with_checkpoint)
            .expect("Empty batch with checkpoint data should be released immediately");
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 0);

        // Verify checkpoint metadata is preserved
        let checkpoint_messages = extract_checkpoint_messages(batches[0].schema().metadata());
        assert_eq!(checkpoint_messages.len(), 1);
        assert!(matches!(
            &checkpoint_messages[0],
            CheckpointMessage::Marker {
                epoch: CheckpointEpoch(1),
                ..
            }
        ));

        // Row count should not be incremented for empty batches
        assert_eq!(accumulator.current_row_count(), 0);
    }

    #[test]
    fn test_empty_batch_with_checkpoint_added_to_accumulated_batches() {
        use crate::checkpoints::checkpoint_management::{
            CheckpointEpoch, CheckpointMessage, enrich_batch_metadata_with_checkpoints,
        };
        use crate::utils::batch::enrich_batch_with_metadata;
        use std::collections::HashMap;

        let mut accumulator = BatchAccumulator::new(100, Some(Duration::from_secs(60)));

        // Add some accumulated batches
        let batch1 = create_test_batch(50);
        assert!(accumulator.push(batch1).is_none());
        assert_eq!(accumulator.current_row_count(), 50);

        let batch2 = create_test_batch(30);
        assert!(accumulator.push(batch2).is_none());
        assert_eq!(accumulator.current_row_count(), 80);

        // Create an empty batch with checkpoint metadata
        let empty_batch = create_test_batch(0);
        let mut metadata = HashMap::new();
        enrich_batch_metadata_with_checkpoints(
            &mut metadata,
            &[CheckpointMessage::Marker {
                epoch: CheckpointEpoch(1),
                created_at_ms: 1000,
            }],
        );
        let empty_batch_with_checkpoint =
            enrich_batch_with_metadata(empty_batch, metadata).unwrap();

        // Empty batch with checkpoint should be added to accumulated batches, not returned immediately
        // This ensures checkpoint is only acknowledged after all prior data is written
        let result = accumulator.push(empty_batch_with_checkpoint);
        assert!(
            result.is_none(),
            "Empty batch with checkpoint data should be added to accumulated batches, not returned immediately"
        );

        // Row count should not change (empty batch doesn't increment count)
        assert_eq!(accumulator.current_row_count(), 80);

        // Accumulator should have 3 batches now: 2 data batches + 1 checkpoint batch
        assert_eq!(accumulator.accumulated_batches.len(), 3);

        // Now flush - checkpoint batch should be included with the data batches
        let flushed = accumulator.flush();
        assert!(
            flushed.is_some(),
            "Should flush accumulated batches including checkpoint"
        );
        let batches = flushed.unwrap();

        // Should have all 3 batches: 2 data batches + 1 checkpoint batch
        assert_eq!(
            batches.len(),
            3,
            "Should flush all accumulated batches including checkpoint batch"
        );
        assert_eq!(batches[0].num_rows(), 50);
        assert_eq!(batches[1].num_rows(), 30);
        assert_eq!(batches[2].num_rows(), 0);

        // Verify checkpoint metadata is on the last batch
        let checkpoint_messages = extract_checkpoint_messages(batches[2].schema().metadata());
        assert_eq!(checkpoint_messages.len(), 1);
        assert!(matches!(
            &checkpoint_messages[0],
            CheckpointMessage::Marker {
                epoch: CheckpointEpoch(1),
                ..
            }
        ));

        // Accumulator should be empty after flush
        assert_eq!(accumulator.current_row_count(), 0);
        assert!(accumulator.is_empty());
    }

    #[tokio::test]
    async fn test_async_accumulator_flush_remaining_after_completion() {
        let accumulator = AsyncBatchAccumulator::new(100, Some(Duration::from_millis(50)));

        let batches = vec![Ok(create_test_batch(30)), Ok(create_test_batch(20))];
        let input = stream::iter(batches);

        let output: Vec<RecordBatch> = accumulator
            .process_stream(Box::pin(input))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();

        let total_rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert!(!output.is_empty());
        assert_eq!(total_rows, 50);
    }

    #[tokio::test]
    async fn test_async_accumulator_size_trigger() {
        let accumulator = AsyncBatchAccumulator::new(75, Some(Duration::from_secs(60)));

        let batches = vec![
            Ok(create_test_batch(50)),
            Ok(create_test_batch(50)),
            Ok(create_test_batch(25)),
        ];
        let input = stream::iter(batches);

        let output: Vec<RecordBatch> = accumulator
            .process_stream(Box::pin(input))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();

        assert_eq!(output.len(), 2);
        assert_eq!(output[0].num_rows(), 75);
        assert_eq!(output[1].num_rows(), 50);
    }

    #[tokio::test]
    async fn test_async_accumulator_time_flush() {
        let flush_interval = Duration::from_millis(10);
        let accumulator = AsyncBatchAccumulator::new(1000, Some(flush_interval));

        let input = Box::pin(stream::unfold(0, |state| async move {
            match state {
                0 => {
                    // First batch immediately
                    Some((Ok(create_test_batch(20)), 1))
                }
                1 => {
                    // Wait to trigger time-based flush
                    sleep(Duration::from_millis(15)).await;
                    Some((Ok(create_test_batch(0)), 2))
                }
                2 => {
                    // Another wait
                    sleep(Duration::from_millis(15)).await;
                    Some((Ok(create_test_batch(15)), 3))
                }
                _ => None,
            }
        }));

        let output: Vec<RecordBatch> = timeout(
            Duration::from_secs(2),
            accumulator.process_stream(input).collect::<Vec<_>>(),
        )
        .await
        .expect("timed out")
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

        let total_rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 35);
        assert!(
            output.len() >= 2,
            "Expected at least 2 output batches, got {}",
            output.len()
        );
    }

    #[tokio::test]
    async fn test_async_accumulator_time_flush_cant_exceed_batch_size_on_remainder() {
        let batch_size = 1_000usize;
        let flush_interval = Duration::from_millis(50);
        let accumulator = AsyncBatchAccumulator::new(batch_size, Some(flush_interval));

        let input = Box::pin(stream::unfold(0, |state| async move {
            match state {
                0 => {
                    // One big batch that exceeds batch_size by 1,500
                    Some((Ok(create_test_batch(2_500)), 1))
                }
                1 => {
                    sleep(Duration::from_millis(150)).await;
                    None
                }
                _ => None,
            }
        }));

        let output: Vec<RecordBatch> = timeout(
            Duration::from_secs(2),
            accumulator.process_stream(input).collect::<Vec<_>>(),
        )
        .await
        .expect("timed out")
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

        assert_eq!(
            output[0].num_rows(),
            batch_size,
            "First flush should equal batch_size"
        );
        assert_eq!(
            output[1].num_rows(),
            batch_size,
            "Second flush should equal batch_size"
        );
        assert_eq!(output[2].num_rows(), 500, "Third flush should be remainder");
    }

    #[test]
    fn test_batch_split_data_loss() {
        // Tests if, when a batch is split, the remaining data in the batch is not lost.
        let mut accumulator = BatchAccumulator::new(100, Some(Duration::from_secs(60)));

        for rows in [30, 80, 25] {
            // 80: large batch that will be split; 25: was lost in a previous bug.
            let pending = Pending::new(create_test_batch(rows));
            accumulator.current_row_count += rows;
            accumulator.current_bytes += pending.row_bytes.iter().sum::<usize>();
            accumulator.accumulated_batches.push_back(pending);
        }

        let result = accumulator.flush();
        assert!(result.is_some());

        let flushed = result.unwrap();
        let flushed_rows: usize = flushed.iter().map(|b| b.num_rows()).sum();

        // Get the remaining data to verify total
        let remaining_rows = accumulator
            .flush()
            .map(|batches| batches.iter().map(|b| b.num_rows()).sum::<usize>())
            .unwrap_or(0);

        // Expected: 100 flushed + 35 remaining = 135 total
        assert_eq!(flushed_rows + remaining_rows, 135);
    }

    #[tokio::test]
    async fn test_async_accumulator_continues_flushing_when_batch_exceeds_size() {
        // Test that when a batch comes in that exceeds batch_size, it continues flushing
        // until all rows are processed (even within a single push)
        let accumulator = AsyncBatchAccumulator::new(5, Some(Duration::from_secs(60)));

        // Send a single batch of 13 rows - with batch_size=5, this should flush 5, 5, 3
        let input = stream::iter(vec![Ok(create_test_batch(13))]);

        let output: Vec<RecordBatch> = accumulator
            .process_stream(Box::pin(input))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();

        let total_rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 13, "All 13 rows should be processed");
        assert_eq!(output.len(), 3, "Should flush 3 times: 5, 5, 3");
        assert_eq!(output[0].num_rows(), 5);
        assert_eq!(output[1].num_rows(), 5);
        assert_eq!(output[2].num_rows(), 3);
    }

    #[tokio::test]
    async fn test_async_accumulator_processes_all_records_with_batch_size_one() {
        // Test the specific scenario from the bug: batch_size=1, single batch with multiple rows
        let accumulator = AsyncBatchAccumulator::new(1, Some(Duration::from_secs(60)));

        let input = stream::iter(vec![Ok(create_test_batch(3))]);

        let output: Vec<RecordBatch> = accumulator
            .process_stream(Box::pin(input))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();

        let total_rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3, "All 3 rows should be processed");
        assert_eq!(
            output.len(),
            3,
            "Should flush 3 times (once per row with batch_size=1)"
        );
    }

    #[tokio::test]
    async fn test_async_accumulator_empty_stream_produces_no_output() {
        let accumulator = AsyncBatchAccumulator::new(1000, Some(Duration::from_millis(20)));

        let empty_batches: Vec<Result<RecordBatch, DataFusionError>> = vec![];
        let input = stream::iter(empty_batches);

        let output: Vec<Result<RecordBatch, DataFusionError>> = accumulator
            .process_stream(Box::pin(input))
            .collect::<Vec<_>>()
            .await;

        assert!(
            output.is_empty(),
            "Empty input stream should produce no output"
        );
    }

    #[tokio::test]
    async fn test_async_accumulator_flushes_on_timer_when_idle() {
        // Verify that accumulated data is flushed on timer tick even when no new
        // batches arrive. This is important for checkpoint-only batches during
        // idle periods.
        let flush_interval = Duration::from_millis(25);
        let accumulator = AsyncBatchAccumulator::new(1000, Some(flush_interval));

        // Stream that sends one small batch, then goes idle for a long time
        let input = Box::pin(stream::unfold(0, |state| async move {
            match state {
                0 => Some((Ok(create_test_batch(5)), 1)),
                _ => {
                    sleep(Duration::from_secs(10)).await;
                    None
                }
            }
        }));

        let mut output_stream = Box::pin(accumulator.process_stream(input));

        // The 5-row batch should be flushed by the timer within 200ms,
        // not stuck waiting for batch_size=1000
        let first_batch = timeout(Duration::from_millis(200), output_stream.next())
            .await
            .expect("Timer should flush the accumulated batch within 200ms")
            .expect("Stream should produce at least one batch")
            .expect("Batch should not be an error");

        assert_eq!(first_batch.num_rows(), 5);
    }

    #[test]
    fn test_flush_stagger_spreads_streams_across_the_interval() {
        let interval = Duration::from_secs(10);

        assert_eq!(flush_stagger(interval, 0, 3), Duration::ZERO);
        assert_eq!(flush_stagger(interval, 1, 3), interval.mul_f64(1.0 / 3.0));
        assert_eq!(flush_stagger(interval, 2, 3), interval.mul_f64(2.0 / 3.0));

        // A lone stream has nothing to spread against, and an out-of-range
        // position must not shift the timer past the interval.
        assert_eq!(flush_stagger(interval, 0, 1), Duration::ZERO);
        assert_eq!(flush_stagger(interval, 3, 3), Duration::ZERO);
        assert_eq!(flush_stagger(interval, 0, 0), Duration::ZERO);
    }

    /// Without staggering, every accumulator started together flushes on the
    /// same grid and their merge/copy/encode peaks stack. Position 1 of 2 must
    /// shift this stream's grid by half an interval.
    #[tokio::test]
    async fn test_flush_stagger_shifts_the_time_flush_grid() {
        let interval = Duration::from_millis(200);
        let accumulator =
            AsyncBatchAccumulator::new(1_000_000, Some(interval)).with_flush_stagger(1, 2);

        // One small batch, then silence: only the timer can flush it.
        let input = Box::pin(stream::unfold(0, |state| async move {
            match state {
                0 => Some((Ok(create_test_batch(5)), 1)),
                _ => {
                    sleep(Duration::from_secs(10)).await;
                    None
                }
            }
        }));
        let mut output = Box::pin(accumulator.process_stream(input));

        // Unstaggered this flushes at one interval (200ms); offset by half an
        // interval its first flush cannot land before 300ms.
        assert!(
            timeout(Duration::from_millis(250), output.next())
                .await
                .is_err(),
            "staggered stream flushed on the unstaggered grid"
        );

        let batch = timeout(Duration::from_secs(2), output.next())
            .await
            .expect("staggered flush must still arrive one interval after the offset")
            .expect("stream should produce a batch")
            .expect("batch should not be an error");
        assert_eq!(batch.num_rows(), 5);
    }

    /// With no flush interval there is no timer to move a marker along, so a
    /// batch carrying one has to drain the accumulator as it arrives. The source
    /// that sent it can hold its stream open until the epoch finalizes, so
    /// waiting here for `batch_size` rows that never come deadlocks the pipeline
    /// — which is what a `script` transform with `batch_size` and no interval hit.
    #[tokio::test]
    async fn test_async_accumulator_flushes_checkpoint_batches_without_a_timer() {
        use crate::checkpoints::checkpoint_management::{
            CheckpointEpoch, CheckpointMessage, enrich_batch_metadata_with_checkpoints,
        };
        use crate::utils::batch::enrich_batch_with_metadata;

        // A batch size far above the rows pushed: nothing but the marker can
        // flush them.
        let accumulator = AsyncBatchAccumulator::new(1000, None);

        let mut metadata = std::collections::HashMap::new();
        enrich_batch_metadata_with_checkpoints(
            &mut metadata,
            &[CheckpointMessage::Marker {
                epoch: CheckpointEpoch(7),
                created_at_ms: 1000,
            }],
        );
        let checkpoint_batch = enrich_batch_with_metadata(create_test_batch(0), metadata).unwrap();

        // The input never ends, so the end-of-stream flush cannot be what
        // delivers the marker.
        let input = Box::pin(
            stream::iter(vec![Ok(create_test_batch(3)), Ok(checkpoint_batch)])
                .chain(stream::pending()),
        );
        let mut output_stream = Box::pin(accumulator.process_stream(input));

        let flushed = timeout(Duration::from_millis(500), output_stream.next())
            .await
            .expect("a marker must flush without waiting for more rows")
            .expect("Stream should produce at least one batch")
            .expect("Batch should not be an error");

        assert_eq!(
            flushed.num_rows(),
            3,
            "the rows accumulated before the marker must go downstream with it"
        );
        assert_eq!(
            extract_checkpoint_messages(flushed.schema().metadata()).len(),
            1,
            "the marker must ride the flushed batch"
        );
    }

    #[tokio::test]
    async fn test_async_accumulator_flushes_checkpoint_only_batches_on_timer() {
        // Verify that a checkpoint-only (empty) batch parked behind pending data
        // is flushed on a timer tick, so acks are not delayed during idle periods.
        use crate::checkpoints::checkpoint_management::{
            CheckpointEpoch, CheckpointMessage, enrich_batch_metadata_with_checkpoints,
        };
        use crate::utils::batch::enrich_batch_with_metadata;

        let flush_interval = Duration::from_millis(25);
        let accumulator = AsyncBatchAccumulator::new(1000, Some(flush_interval));

        // Create a checkpoint-only batch (0 rows, with checkpoint metadata)
        let empty = create_test_batch(0);
        let mut metadata = std::collections::HashMap::new();
        enrich_batch_metadata_with_checkpoints(
            &mut metadata,
            &[CheckpointMessage::Marker {
                epoch: CheckpointEpoch(1),
                created_at_ms: 1000,
            }],
        );
        let checkpoint_batch = enrich_batch_with_metadata(empty, metadata).unwrap();

        // A data row parks the marker behind it, then the stream goes idle, so
        // only the timer can release either.
        let input = Box::pin(stream::unfold(
            (0, Some(checkpoint_batch)),
            |(step, checkpoint)| async move {
                match step {
                    0 => Some((Ok(create_test_batch(5)), (1, checkpoint))),
                    1 => Some((Ok(checkpoint.unwrap()), (2, None))),
                    _ => {
                        sleep(Duration::from_secs(10)).await;
                        None
                    }
                }
            },
        ));

        let mut output_stream = Box::pin(accumulator.process_stream(input));

        // The checkpoint batch should be flushed by the timer within 200ms
        let first_batch = timeout(Duration::from_millis(200), output_stream.next())
            .await
            .expect("Timer should flush checkpoint batch within 200ms")
            .expect("Stream should produce at least one batch")
            .expect("Batch should not be an error");

        let checkpoint_messages = extract_checkpoint_messages(first_batch.schema().metadata());
        assert_eq!(
            checkpoint_messages.len(),
            1,
            "Checkpoint metadata should be preserved"
        );
    }

    #[test]
    fn test_marker_only_batch_released_when_no_data_is_pending() {
        for batch_size in [0, 5, usize::MAX] {
            let mut accumulator = BatchAccumulator::new(batch_size, None);

            let flushed = accumulator
                .push(create_test_batch_with_checkpoint(0, 1))
                .unwrap_or_else(|| {
                    panic!(
                        "marker-only batch must be released immediately (batch_size {batch_size})"
                    )
                });

            assert_eq!(flushed.len(), 1);
            assert_eq!(flushed[0].num_rows(), 0);
            assert_eq!(
                extract_checkpoint_messages(flushed[0].schema().metadata()).len(),
                1
            );
            assert!(accumulator.is_empty());
        }
    }

    #[tokio::test]
    async fn test_async_accumulator_releases_marker_only_batch_without_threshold_or_timer() {
        let accumulator = AsyncBatchAccumulator::new(0, None);

        // Marker, then silence: nothing but the size trigger can release it.
        let input = Box::pin(stream::unfold(
            Some(create_test_batch_with_checkpoint(0, 1)),
            |state| async move {
                match state {
                    Some(batch) => Some((Ok(batch), None)),
                    None => {
                        sleep(Duration::from_secs(10)).await;
                        None
                    }
                }
            },
        ));

        let mut output = Box::pin(accumulator.process_stream(input));
        let batch = timeout(Duration::from_millis(200), output.next())
            .await
            .expect("marker-only batch must be yielded without waiting for data")
            .expect("stream should produce a batch")
            .expect("batch should not be an error");

        assert_eq!(batch.num_rows(), 0);
        assert_eq!(
            extract_checkpoint_messages(batch.schema().metadata()).len(),
            1
        );
    }

    #[test]
    fn test_marker_only_batch_waits_behind_pending_data() {
        let mut accumulator = BatchAccumulator::new(5, None);

        assert!(accumulator.push(create_test_batch(2)).is_none());
        assert!(
            accumulator
                .push(create_test_batch_with_checkpoint(0, 1))
                .is_none(),
            "marker must wait behind pending data while below the size threshold"
        );

        let flushed = accumulator.flush().expect("flush must drain the queue");
        let total_rows: usize = flushed.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);
        assert!(
            !extract_checkpoint_messages(flushed.back().unwrap().schema().metadata()).is_empty(),
            "the parked marker must be flushed behind the data it follows"
        );
        assert!(
            flushed
                .iter()
                .take(flushed.len() - 1)
                .all(|b| extract_checkpoint_messages(b.schema().metadata()).is_empty()),
            "no batch ahead of the marker may carry checkpoint metadata"
        );
    }

    fn create_test_batch_with_checkpoint(num_rows: usize, epoch: u64) -> RecordBatch {
        use crate::checkpoints::checkpoint_management::{
            CheckpointEpoch, CheckpointMessage, enrich_batch_metadata_with_checkpoints,
        };
        use crate::utils::batch::enrich_batch_with_metadata;
        use std::collections::HashMap;

        let batch = create_test_batch(num_rows);
        let mut metadata = HashMap::new();
        enrich_batch_metadata_with_checkpoints(
            &mut metadata,
            &[CheckpointMessage::Marker {
                epoch: CheckpointEpoch(epoch),
                created_at_ms: 1000,
            }],
        );
        enrich_batch_with_metadata(batch, metadata).unwrap()
    }

    #[test]
    fn test_split_emits_checkpoint_metadata_once_with_the_last_rows() {
        let mut accumulator = BatchAccumulator::new(100, Some(Duration::from_secs(60)));
        let markers = |batches: &VecDeque<RecordBatch>| -> usize {
            batches
                .iter()
                .map(|b| extract_checkpoint_messages(b.schema().metadata()).len())
                .sum()
        };

        let first = accumulator
            .push(create_test_batch_with_checkpoint(150, 1))
            .expect("150 rows pass the 100-row limit");
        assert_eq!(first.iter().map(|b| b.num_rows()).sum::<usize>(), 100);
        assert_eq!(markers(&first), 0, "50 rows the marker follows are queued");

        let second = accumulator.flush().expect("the remainder is queued");
        assert_eq!(second.iter().map(|b| b.num_rows()).sum::<usize>(), 50);
        assert_eq!(markers(&second), 1);
    }

    /// Same columns with a 1,000-byte `name` per row and the input's schema
    /// metadata, as a widening transform between two rebatchers returns.
    fn widen(batch: &RecordBatch) -> RecordBatch {
        let names: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(1000); batch.num_rows()]));
        RecordBatch::try_new(batch.schema(), vec![batch.column(0).clone(), names]).unwrap()
    }

    /// A sink acks a marker once it has written the batch carrying it, so a
    /// marker ahead of rows it follows lets a crash resume past unwritten rows.
    #[test]
    fn test_byte_split_keeps_marker_behind_the_rows_it_follows() {
        // The first rebatcher merges a trailing marker onto the rows before it.
        let mut first = BatchAccumulator::new(1000, None);
        assert!(first.push(create_test_batch(10)).is_none());
        assert!(
            first
                .push(create_test_batch_with_checkpoint(0, 1))
                .is_none()
        );
        let merged = merge_batches(first.flush().unwrap()).unwrap().unwrap();

        // The second splits the widened rows on bytes: 1,004 each, two per batch.
        let mut second = BatchAccumulator::new(1000, None).with_max_batch_bytes(3000);
        let mut flushed = Vec::new();
        if let Some(batches) = second.push(widen(&merged)) {
            flushed.push(merge_batches(batches).unwrap().unwrap());
        }
        drain(&mut second, &mut flushed);

        let markers: Vec<usize> = flushed
            .iter()
            .map(|b| extract_checkpoint_messages(b.schema().metadata()).len())
            .collect();
        assert_eq!(markers, [0, 0, 0, 0, 1]);
    }

    /// `List<Null>` children hold no bytes, but i32 list offsets count them, so
    /// the byte limit has to bound how many one merged batch concatenates.
    #[test]
    fn test_byte_limit_bounds_list_children_that_hold_no_bytes() {
        use datafusion::arrow::array::{ListArray, NullArray};
        use datafusion::arrow::buffer::OffsetBuffer;

        let field = Arc::new(Field::new_list_field(DataType::Null, true));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "l",
            DataType::List(field.clone()),
            false,
        )]));
        let batch = || {
            let list = ListArray::new(
                field.clone(),
                OffsetBuffer::from_lengths([1000]),
                Arc::new(NullArray::new(1000)),
                None,
            );
            RecordBatch::try_new(schema.clone(), vec![Arc::new(list)]).unwrap()
        };

        let mut accumulator = BatchAccumulator::new(100_000, None).with_max_batch_bytes(2500);
        let mut flushed = Vec::new();
        for _ in 0..5 {
            if let Some(batches) = accumulator.push(batch()) {
                flushed.push(merge_batches(batches).unwrap().unwrap());
            }
        }
        drain(&mut accumulator, &mut flushed);

        let children: Vec<usize> = flushed
            .iter()
            .map(|b| b.column(0).as_list::<i32>().values().len())
            .collect();
        assert_eq!(children, [2000, 2000, 1000]);
    }

    #[test]
    fn test_large_batch_produces_single_checkpoint_ack() {
        let mut accumulator = BatchAccumulator::new(100, Some(Duration::from_secs(60)));

        // Push a 500-row batch with checkpoint marker
        let batch = create_test_batch_with_checkpoint(500, 1);

        // Count checkpoint messages from all returned batches (push + flush cycles)
        let mut total_checkpoint_messages = 0;

        // push() triggers the first flush when batch_size is exceeded
        if let Some(batches) = accumulator.push(batch) {
            for b in &batches {
                total_checkpoint_messages +=
                    extract_checkpoint_messages(b.schema().metadata()).len();
            }
        }

        // Continue flushing remaining rows
        while let Some(batches) = accumulator.flush() {
            for b in &batches {
                total_checkpoint_messages +=
                    extract_checkpoint_messages(b.schema().metadata()).len();
            }
        }

        assert_eq!(
            total_checkpoint_messages, 1,
            "Should have exactly 1 checkpoint message across all flush cycles, got {}",
            total_checkpoint_messages
        );
    }

    #[test]
    fn test_checkpoint_metadata_preserved_when_previous_batches_exactly_fill_capacity() {
        let mut accumulator = BatchAccumulator::new(100, Some(Duration::from_secs(60)));

        assert!(accumulator.push(create_test_batch(40)).is_none());
        assert!(accumulator.push(create_test_batch(60)).is_some());

        let checkpoint_batch = create_test_batch_with_checkpoint(10, 7);
        assert!(accumulator.push(checkpoint_batch).is_none());

        let flushed = accumulator.flush().expect("checkpoint batch should flush");
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].num_rows(), 10);

        let checkpoint_messages = extract_checkpoint_messages(flushed[0].schema().metadata());
        assert_eq!(checkpoint_messages.len(), 1);
        assert!(matches!(
            &checkpoint_messages[0],
            crate::checkpoints::checkpoint_management::CheckpointMessage::Marker {
                epoch: crate::checkpoints::checkpoint_management::CheckpointEpoch(7),
                ..
            }
        ));
    }

    #[test]
    fn test_multiple_batches_with_different_epochs_preserved() {
        let mut accumulator = BatchAccumulator::new(100, Some(Duration::from_secs(60)));

        // Push two batches with different epoch markers
        let batch1 = create_test_batch_with_checkpoint(50, 1);
        let batch2 = create_test_batch_with_checkpoint(50, 2);

        // Collect checkpoint messages from all returned batches
        let mut all_epochs: Vec<u64> = Vec::new();

        let count_epochs = |batches: &VecDeque<RecordBatch>, epochs: &mut Vec<u64>| {
            for b in batches {
                for msg in extract_checkpoint_messages(b.schema().metadata()) {
                    if let crate::checkpoints::checkpoint_management::CheckpointMessage::Marker {
                        epoch,
                        ..
                    } = msg
                    {
                        epochs.push(epoch.0);
                    }
                }
            }
        };

        if let Some(batches) = accumulator.push(batch1) {
            count_epochs(&batches, &mut all_epochs);
        }
        if let Some(batches) = accumulator.push(batch2) {
            count_epochs(&batches, &mut all_epochs);
        }

        // Flush remaining
        while let Some(batches) = accumulator.flush() {
            count_epochs(&batches, &mut all_epochs);
        }

        assert_eq!(
            all_epochs.len(),
            2,
            "Should have exactly 2 checkpoint messages, got {:?}",
            all_epochs
        );
        assert!(all_epochs.contains(&1), "Should contain epoch 1");
        assert!(all_epochs.contains(&2), "Should contain epoch 2");
    }

    // ==================== byte limit tests ====================

    /// Mirrors `edge.evm.logs` 1.0.0 at mainnet block 26528203:
    /// every log row of a transaction shares its 256,010-character calldata as
    /// one `Utf8View` value, so the block is a few MB as views and over a GB
    /// once a sink copies each row's value out.
    fn shared_calldata_batch(rows: usize) -> RecordBatch {
        use datafusion::arrow::array::{StringViewArray, UInt32Array};
        use datafusion::arrow::compute::take;

        let calldata = "a".repeat(256_010);
        let one = StringViewArray::from(vec![calldata.as_str()]);
        let input = take(&one, &UInt32Array::from(vec![0u32; rows]), None).unwrap();
        let schema = Schema::new(vec![Field::new("input", DataType::Utf8View, false)]);
        RecordBatch::try_new(Arc::new(schema), vec![input]).unwrap()
    }

    /// Bytes the batch takes once every `Utf8View` value is copied out, as the
    /// ClickHouse sink's cast to `LargeUtf8` does.
    fn materialized_view_bytes(batch: &RecordBatch) -> usize {
        batch
            .column(0)
            .as_string_view()
            .iter()
            .map(|value| value.map_or(0, str::len))
            .sum()
    }

    fn drain(accumulator: &mut BatchAccumulator, flushed: &mut Vec<RecordBatch>) {
        while let Some(batches) = accumulator.flush() {
            flushed.push(merge_batches(batches).unwrap().unwrap());
        }
    }

    #[test]
    fn test_shared_view_rows_flush_within_materialized_byte_limit() {
        let mut accumulator = BatchAccumulator::new(100_000, None);
        let mut flushed = Vec::new();
        for _ in 0..2 {
            if let Some(batches) = accumulator.push(shared_calldata_batch(1000)) {
                flushed.push(merge_batches(batches).unwrap().unwrap());
            }
            while accumulator.should_flush_by_size() {
                let batches = accumulator
                    .flush()
                    .expect("size trigger implies queued rows");
                flushed.push(merge_batches(batches).unwrap().unwrap());
            }
        }
        drain(&mut accumulator, &mut flushed);

        assert_eq!(
            flushed.iter().map(RecordBatch::num_rows).sum::<usize>(),
            2000
        );
        for batch in &flushed {
            let bytes = materialized_view_bytes(batch);
            assert!(
                bytes <= DEFAULT_MAX_BATCH_BYTES,
                "a {}-row batch materializes {} MiB; limit {} MiB",
                batch.num_rows(),
                bytes >> 20,
                DEFAULT_MAX_BATCH_BYTES >> 20
            );
        }
    }

    #[test]
    fn test_row_over_byte_limit_flushes_alone() {
        let mut accumulator = BatchAccumulator::new(100_000, None).with_max_batch_bytes(100_000);

        let first = accumulator
            .push(shared_calldata_batch(3))
            .expect("rows over the limit must flush on push");
        let mut flushed = vec![merge_batches(first).unwrap().unwrap()];
        drain(&mut accumulator, &mut flushed);

        let rows: Vec<usize> = flushed.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(rows, [1, 1, 1]);
        assert!(accumulator.is_empty());
    }

    #[tokio::test]
    async fn test_async_accumulator_byte_limit_bounds_merged_batches() {
        let limit = 3 * 256_010;
        let accumulator = AsyncBatchAccumulator::new(1_000_000, None).with_max_batch_bytes(limit);

        let input = stream::iter((0..4).map(|_| Ok(shared_calldata_batch(5))));

        let output: Vec<RecordBatch> = accumulator
            .process_stream(Box::pin(input))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();

        let total_rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 20, "no rows may be lost");
        for batch in &output {
            assert!(materialized_view_bytes(batch) <= limit);
        }
    }

    #[tokio::test]
    async fn test_async_accumulator_batch_size_zero_loses_no_rows() {
        // batch_size 0 means "no accumulation": every batch passes through,
        // and the end-of-stream drain must not drop queued data.
        let accumulator = AsyncBatchAccumulator::new(0, None);

        let input = stream::iter((0..3).map(|_| Ok(create_test_batch(10))));

        let output: Vec<RecordBatch> = accumulator
            .process_stream(Box::pin(input))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();

        let total_rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 30);
    }

    #[test]
    fn test_row_bytes_of_sliced_flat_columns() {
        // Int32 (4 bytes) + "name_{i}"; a slice counts only its own rows.
        let batch = create_test_batch(10).slice(5, 5);
        let expected: Vec<usize> = (5..10).map(|i| 4 + format!("name_{i}").len()).collect();
        assert_eq!(Pending::new(batch).row_bytes, expected);

        let views = shared_calldata_batch(3).slice(1, 2);
        assert_eq!(Pending::new(views).row_bytes, [256_010, 256_010]);

        // A Boolean slice costs its own rows, not the buffer it was cut from.
        let flags: ArrayRef = Arc::new(BooleanArray::from(vec![true; 100_000]));
        let schema = Schema::new(vec![Field::new("flag", DataType::Boolean, false)]);
        let flags = RecordBatch::try_new(Arc::new(schema), vec![flags]).unwrap();
        assert_eq!(Pending::new(flags.slice(7, 3)).row_bytes, [1, 1, 1]);
    }

    #[test]
    fn test_row_bytes_of_nested_and_dictionary_columns() {
        use datafusion::arrow::array::{
            DictionaryArray, Int64Array, ListBuilder, StringViewBuilder, StructArray,
        };
        use datafusion::arrow::datatypes::{Fields, Int32Type};

        let mut builder = ListBuilder::new(StringViewBuilder::new());
        builder.append_value([Some("ab")]);
        builder.append_value([Some("cde"), Some("f")]);
        builder.append(true);
        let list = builder.finish();
        assert_eq!(row_bytes(&list), [2, 4, 0]);
        // The slice's child range starts past offset 0.
        assert_eq!(row_bytes(&list.slice(1, 2)), [4, 0]);

        let fields = Fields::from(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ]);
        let strukt = StructArray::new(
            fields,
            vec![
                Arc::new(StringArray::from(vec!["abc", "defg"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2])),
            ],
            None,
        );
        assert_eq!(row_bytes(&strukt), [11, 12]);

        // Each row pays for its dictionary value, shared or not.
        let dictionary: DictionaryArray<Int32Type> = vec!["abc", "abc", "de"].into_iter().collect();
        assert_eq!(row_bytes(&dictionary), [7, 7, 6]);

        // A null key points at no value, whatever index its slot holds.
        let wide = "x".repeat(1000);
        let nullable = DictionaryArray::<Int32Type>::new(
            vec![None, Some(0), None].into(),
            Arc::new(StringArray::from(vec![wide.as_str()])),
        );
        assert_eq!(row_bytes(&nullable), [4, 1004, 4]);
        assert_eq!(row_bytes(&nullable.slice(1, 2)), [1004, 4]);
    }

    // ==================== merge_batches tests ====================

    #[test]
    fn test_merge_batches_empty_input() {
        let result = merge_batches(VecDeque::new()).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_merge_batches_single_batch_no_copy() {
        let batch = create_test_batch(50);
        let mut batches = VecDeque::new();
        batches.push_back(batch);

        let merged = merge_batches(batches).unwrap().unwrap();
        assert_eq!(merged.num_rows(), 50);
    }

    #[test]
    fn test_merge_batches_multiple_data_batches() {
        let mut batches = VecDeque::new();
        batches.push_back(create_test_batch(30));
        batches.push_back(create_test_batch(20));
        batches.push_back(create_test_batch(50));

        let merged = merge_batches(batches).unwrap().unwrap();
        assert_eq!(merged.num_rows(), 100);
        assert_eq!(merged.num_columns(), 2);
    }

    #[test]
    fn test_merge_batches_preserves_checkpoint_metadata() {
        let mut batches = VecDeque::new();
        batches.push_back(create_test_batch_with_checkpoint(30, 1));
        batches.push_back(create_test_batch(20));
        batches.push_back(create_test_batch_with_checkpoint(10, 2));

        let merged = merge_batches(batches).unwrap().unwrap();
        assert_eq!(merged.num_rows(), 60);

        let messages = extract_checkpoint_messages(merged.schema().metadata());
        assert_eq!(
            messages.len(),
            2,
            "Both checkpoint messages should be preserved"
        );
    }

    #[test]
    fn merge_batches_keeps_delivery_tokens_of_rows_only() {
        let token = |source: &str, ms: u64| delivery::Tokens::from([(source.to_string(), ms)]);
        let merged = merge_batches(VecDeque::from([
            delivery::with_tokens(create_test_batch(2), &token("app::a", 1_000)),
            delivery::with_tokens(create_test_batch(3), &token("app::b", 2_000)),
            // A transform emptied this batch: its token delivered nothing.
            delivery::with_tokens(create_test_batch(0), &token("app::c", 3_000)),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(merged.num_rows(), 5);
        assert_eq!(
            delivery::tokens(merged.schema().metadata()),
            Some(delivery::Tokens::from([
                ("app::a".to_string(), 1_000),
                ("app::b".to_string(), 2_000)
            ]))
        );
    }

    #[test]
    fn test_merge_batches_checkpoint_only_batches() {
        use crate::checkpoints::checkpoint_management::{CheckpointEpoch, CheckpointMessage};

        let mut batches = VecDeque::new();
        // Create empty batch with checkpoint
        let empty = create_test_batch(0);
        let mut metadata = HashMap::new();
        enrich_batch_metadata_with_checkpoints(
            &mut metadata,
            &[CheckpointMessage::Marker {
                epoch: CheckpointEpoch(5),
                created_at_ms: 1000,
            }],
        );
        let checkpoint_batch = enrich_batch_with_metadata(empty, metadata).unwrap();
        batches.push_back(checkpoint_batch);

        let merged = merge_batches(batches).unwrap().unwrap();
        assert_eq!(merged.num_rows(), 0);

        let messages = extract_checkpoint_messages(merged.schema().metadata());
        assert_eq!(messages.len(), 1);
    }

    #[test]
    fn test_merge_batches_mixed_data_and_checkpoint_only() {
        use crate::checkpoints::checkpoint_management::{CheckpointEpoch, CheckpointMessage};

        let mut batches = VecDeque::new();
        batches.push_back(create_test_batch(40));

        // Add empty checkpoint-only batch
        let empty = create_test_batch(0);
        let mut metadata = HashMap::new();
        enrich_batch_metadata_with_checkpoints(
            &mut metadata,
            &[CheckpointMessage::Marker {
                epoch: CheckpointEpoch(3),
                created_at_ms: 1000,
            }],
        );
        let checkpoint_batch = enrich_batch_with_metadata(empty, metadata).unwrap();
        batches.push_back(checkpoint_batch);

        batches.push_back(create_test_batch(10));

        let merged = merge_batches(batches).unwrap().unwrap();
        assert_eq!(merged.num_rows(), 50);

        let messages = extract_checkpoint_messages(merged.schema().metadata());
        assert_eq!(
            messages.len(),
            1,
            "Checkpoint from empty batch should be preserved"
        );
    }

    #[test]
    fn test_size_triggered_flush_merges_to_single_batch() {
        let mut accumulator = BatchAccumulator::new(100, Some(Duration::from_secs(60)));

        // Push batches that exceed batch_size. The third push triggers flush via push(),
        // so we capture that result to verify merge works.
        assert!(accumulator.push(create_test_batch(30)).is_none());
        assert!(accumulator.push(create_test_batch(40)).is_none());
        let flushed = accumulator.push(create_test_batch(40));
        assert!(flushed.is_some());

        let merged = merge_batches(flushed.unwrap()).unwrap().unwrap();
        assert_eq!(merged.num_rows(), 100);
    }

    #[test]
    fn test_flush_below_batch_size_merges_to_single_batch() {
        let mut accumulator = BatchAccumulator::new(1000, Some(Duration::from_secs(60)));

        accumulator.push(create_test_batch(10));
        accumulator.push(create_test_batch(20));
        accumulator.push(create_test_batch(30));

        let merged = merge_batches(accumulator.flush().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(merged.num_rows(), 60);
    }
}
