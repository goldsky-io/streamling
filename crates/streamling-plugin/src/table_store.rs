//! A versioned in-memory table store, for table backends to build on.
//!
//! - [`InMemoryBackend`] is a complete memory-only [`TableBackend`]: it never
//!   evicts, and starts empty after a restart.
//! - [`EvictingTable`] is the same store for a durable backend. It tracks what
//!   changed since the last checkpoint and, while the tables sharing a
//!   [`Budget`] exceed it, the ones above an equal share of it drop their least
//!   recently used committed rows, which they read back from the backend's
//!   [`ColdStorage`] on demand.
//!
//! # Checkpoints of an [`EvictingTable`]
//!
//! The backend decides where rows go and when they are durable. It drives each
//! table through a [`LockedTable`]:
//!
//! 1. At startup, [`check_definition`] compares the pipeline's definition with
//!    the saved one. [`LockedTable::restore`] takes the saved [`Catalog`], and
//!    [`LockedTable::restore_key`] the hash of every saved key. Rows stay cold.
//! 2. In [`TableBackend::prepare`], the backend deletes the rows of
//!    [`LockedTable::dropped_namespaces`], writes [`LockedTable::changes`] and
//!    [`LockedTable::catalog`], then calls [`LockedTable::mark_staged`].
//! 3. In `commit`, it locks every table, stages the ones that ended, commits,
//!    and calls [`LockedTable::mark_committed`] on each before it unlocks any,
//!    so no cold read sees the new rows under the old state. Then it calls
//!    [`Budget::committed`].
//!
//! Until `mark_committed`, changed keys stay in memory and shadow the storage,
//! including the deleted ones. A cold read of another epoch than the table's
//! fails.
//!
//! # Storage
//!
//! Each namespace's storage is append-only, because Arrow arrays can't be
//! edited in place:
//!
//! - A chunk is the upserts of one write.
//! - The index maps each key to its live row, the key's latest version.
//!   Every other stored row (an older version, a deleted key's row) is dead.
//! - Each chunk counts its live rows, so a fully dead chunk is dropped
//!   without being read. Chunk ids keep growing, so dropping chunks from the
//!   front leaves the other ids valid.
//!
//! Every commit then cleans a little. While dead rows exceed `max_dead_ratio`
//! of the live ones, the live rows of the oldest chunks, which are mostly
//! dead, are copied into new chunks, the index is pointed at the copies
//! and the old chunks are dropped. A step visits a budget of rows
//! proportional to the rows just written (`clean` explains the factor), so
//! the work is spread over writes, and a step that runs out mid-chunk resumes
//! there next time. Storage stays at about `1 + max_dead_ratio` times the
//! live rows.
//!
//! For example, with a `max_dead_ratio` of 0.25:
//!
//! | Step                 | Chunks                     | Index          | Stored / live / dead |
//! |----------------------|----------------------------|----------------|----------------------|
//! | write `A1 B2 C3`     | `c0:[A1 B2 C3]`            | A→c0 B→c0 C→c0 | 3 / 3 / 0            |
//! | write `A10`, del `B` | `c0:[A1 B2 C3]` `c1:[A10]` | A→c1 C→c0      | 4 / 2 / 2            |
//! | clean                | `c2:[C3 A10]`              | A→c2 C→c2      | 2 / 2 / 0            |
//!
//! A versioned namespace journals each key a transaction changes with the
//! key's live row before it. The dead rows the journal points to stay
//! readable, even after the cleaner drops their chunk, until `finalize`
//! trims the entries. A range column's min, max and null count are kept per
//! chunk, so `evict_below` skips the chunks wholly above its bound.
//!
//! A transaction holds the store's write lock from `begin` until it commits
//! or drops, so a lookup never sees a partial apply. It records what it
//! changes, so dropping it rolls the changes back, the cold rows it loaded
//! included.

mod budget;
mod cache;
mod checkpoint;
mod definition;
mod journal;
mod page;
mod range;
#[cfg(any(test, feature = "table-testing"))]
pub mod testing;
mod views;

pub use budget::Budget;
pub use cache::{ColdRows, ColdStorage, KeyHash};
pub use checkpoint::{Catalog, Changes, EvictingTable, LockedTable, SavedRow};
pub use definition::check_definition;
pub use range::RangePosition;

use crate::api::table::{
    LookupRows, Mark, NamespaceSpec, NamespaceStats, Result, ScanCursor, StoredState,
    StreamlingError, TableBackend, TableTransaction, Version,
};
use arrow::array::{
    Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, Scalar, new_null_array,
};
use arrow::compute::kernels::boolean::or_kleene;
use arrow::compute::kernels::cmp::{lt, lt_eq};
use arrow::compute::{filter, interleave, interleave_record_batch, is_null};
use arrow::row::{RowConverter, Rows, SortField};
use async_trait::async_trait;
use cache::{Cold, RowCache};
use checkpoint::Uncommitted;
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use datafusion::logical_expr::Accumulator;
use journal::{ChangeRef, Journal};
use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use streamling_common::error::ResultExt;
use streamling_common::{
    streamling_bail, streamling_err, streamling_user_bail, streamling_user_err,
};
use tokio::sync::{OwnedRwLockWriteGuard, RwLock};
use views::compact_views;

/// A `max_dead_ratio` that keeps storage within 1.25 times the live rows.
pub const DEFAULT_MAX_DEAD_RATIO: f64 = 0.25;

/// Floor of a cleaning step's budget, so tiny writes still merge old chunks
/// into chunks of a useful size.
const MIN_CLEANING_ROWS: usize = 1024;
/// Limit on what the cleaner copies into one chunk, so its copies take little
/// memory at a time and no string column outgrows its 32-bit offsets.
const MAX_MOVED_BYTES: usize = 64 * 1024 * 1024;
/// Bytes of a scan cursor: the chunk id, then the row, as little-endian u64s.
const CURSOR_BYTES: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RowLocation {
    chunk: usize,
    row: usize,
}

/// A live key's row and its newest journal entry.
#[derive(Clone, Copy, Debug)]
struct IndexEntry {
    location: RowLocation,
    newest_change: Option<ChangeRef>,
}

struct Chunk {
    bytes: usize,
    batch: RecordBatch,
    /// Rows of `batch` the index points to.
    live_rows: usize,
    /// Journal entries that point into `batch`, which keep it readable after
    /// the cleaner drops the chunk.
    held: usize,
    /// Bounds of the range column over all of `batch`'s rows.
    statistics: Option<ColumnStatistics>,
}

#[derive(Debug, PartialEq)]
struct ColumnStatistics {
    min: ScalarValue,
    max: ScalarValue,
    null_count: usize,
}

impl ColumnStatistics {
    fn of(values: &ArrayRef) -> Result<Self> {
        let values = [Arc::clone(values)];
        let mut min = MinAccumulator::try_new(values[0].data_type())?;
        min.update_batch(&values)?;
        let mut max = MaxAccumulator::try_new(values[0].data_type())?;
        max.update_batch(&values)?;
        Ok(Self {
            min: min.evaluate()?,
            max: max.evaluate()?,
            null_count: values[0].null_count(),
        })
    }

    /// Whether a row may be null, or below `bound` (or equal when
    /// `inclusive`). Unknown when the bound doesn't compare.
    fn may_hold_below(&self, bound: &ScalarValue, inclusive: bool) -> bool {
        self.null_count > 0 || may_be_below(&self.min, bound, inclusive)
    }
}

/// Whether `value` is below `bound`, or equal when `inclusive`, or doesn't
/// compare to it.
fn may_be_below(value: &ScalarValue, bound: &ScalarValue, inclusive: bool) -> bool {
    match value.partial_cmp(bound) {
        Some(Ordering::Less) | None => true,
        Some(Ordering::Equal) => inclusive,
        Some(Ordering::Greater) => false,
    }
}

/// Which of `values` are null or below `bound`, or equal when `inclusive`.
fn is_outside(
    values: &ArrayRef,
    bound: &Scalar<ArrayRef>,
    inclusive: bool,
) -> Result<BooleanArray> {
    let below = if inclusive {
        lt_eq(values, bound)?
    } else {
        lt(values, bound)?
    };
    Ok(or_kleene(&below, &is_null(values)?)?)
}

/// The rows of one namespace.
struct Namespace {
    /// `None` for a store that never evicts.
    cache: Option<RowCache>,
    spec: NamespaceSpec,
    key_indices: Vec<usize>,
    /// Encodes keys, so equal keys yield equal bytes.
    converter: RowConverter,
    range_index: Option<usize>,
    /// Oldest first. A chunk's id is its position plus `first_chunk_id`, so
    /// ids stay valid while the cleaner drops chunks from the front.
    chunks: VecDeque<Chunk>,
    first_chunk_id: usize,
    /// The front chunk's next row to clean.
    cleaning_cursor: usize,
    /// Encoded key to its live row.
    index: HashMap<Box<[u8]>, IndexEntry>,
    total_rows: usize,
    chunk_bytes: usize,
    key_bytes: usize,
    /// `None` for an unversioned namespace.
    journal: Option<Journal>,
    /// Chunks the cleaner dropped that journal entries still point into, by
    /// id, with how many do.
    retired: HashMap<usize, (RecordBatch, usize)>,
    retired_bytes: usize,
}

impl Namespace {
    fn try_new(table: &str, spec: &NamespaceSpec) -> Result<Self> {
        let key_indices = spec
            .key
            .iter()
            .map(|column| {
                spec.schema.index_of(column).map_err(|_| {
                    streamling_err!(
                        "table '{}': key column '{}' is not in namespace '{}'",
                        table,
                        column,
                        spec.name
                    )
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let converter = RowConverter::new(
            key_indices
                .iter()
                .map(|&index| SortField::new(spec.schema.field(index).data_type().clone()))
                .collect(),
        )
        .map_err(|e| {
            streamling_user_err!("table '{}': unsupported primary key type: {}", table, e)
        })?;
        let range_index = spec
            .range_column
            .as_ref()
            .map(|column| spec.schema.index_of(column))
            .transpose()?;
        Ok(Self {
            cache: None,
            spec: spec.clone(),
            key_indices,
            converter,
            range_index,
            chunks: VecDeque::new(),
            first_chunk_id: 0,
            cleaning_cursor: 0,
            index: HashMap::new(),
            total_rows: 0,
            chunk_bytes: 0,
            key_bytes: 0,
            journal: spec.versioned.then(Journal::default),
            retired: HashMap::new(),
            retired_bytes: 0,
        })
    }

    fn chunk(&self, id: usize) -> &Chunk {
        &self.chunks[id - self.first_chunk_id]
    }

    fn chunk_mut(&mut self, id: usize) -> &mut Chunk {
        &mut self.chunks[id - self.first_chunk_id]
    }

    /// The rows of a live or retired chunk.
    fn batch(&self, id: usize) -> &RecordBatch {
        match id.checked_sub(self.first_chunk_id) {
            Some(offset) => &self.chunks[offset].batch,
            None => &self.retired[&id].0,
        }
    }

    /// How many journal entries point into a live or retired chunk.
    fn held_mut(&mut self, id: usize) -> &mut usize {
        match id.checked_sub(self.first_chunk_id) {
            Some(offset) => &mut self.chunks[offset].held,
            None => {
                &mut self
                    .retired
                    .get_mut(&id)
                    .expect("a held chunk is live or retired")
                    .1
            }
        }
    }

    fn hold(&mut self, location: RowLocation) {
        *self.held_mut(location.chunk) += 1;
    }

    /// Frees a retired chunk once no journal entry points into it.
    fn unhold(&mut self, location: RowLocation) {
        let held = self.held_mut(location.chunk);
        *held -= 1;
        if *held == 0
            && let Some((batch, _)) = self.retired.remove(&location.chunk)
        {
            self.retired_bytes -= batch.get_array_memory_size();
        }
    }

    /// The row at `location` is no longer the live row of its key.
    fn release(&mut self, location: RowLocation) {
        self.chunk_mut(location.chunk).live_rows -= 1;
    }

    fn next_chunk_id(&self) -> usize {
        self.first_chunk_id + self.chunks.len()
    }

    fn push_chunk(&mut self, batch: RecordBatch, live_rows: usize) -> Result<()> {
        let batch = compact_views(batch)?;
        let statistics = self
            .range_index
            .map(|index| ColumnStatistics::of(batch.column(index)))
            .transpose()?;
        self.total_rows += batch.num_rows();
        let bytes = batch.get_array_memory_size();
        self.chunk_bytes += bytes;
        self.chunks.push_back(Chunk {
            bytes,
            batch,
            live_rows,
            held: 0,
            statistics,
        });
        Ok(())
    }

    /// Drops the front chunk, retiring it while journal entries point into
    /// it.
    fn pop_front_chunk(&mut self) {
        if let Some(chunk) = self.chunks.pop_front() {
            let bytes = chunk.bytes;
            self.total_rows -= chunk.batch.num_rows();
            self.chunk_bytes -= bytes;
            if chunk.held > 0 {
                self.retired_bytes += bytes;
                self.retired
                    .insert(self.first_chunk_id, (chunk.batch, chunk.held));
            }
            self.first_chunk_id += 1;
            self.cleaning_cursor = 0;
        }
    }

    /// Drops a chunk a rolled-back transaction appended, which nothing
    /// holds.
    fn pop_back_chunk(&mut self) {
        if let Some(chunk) = self.chunks.pop_back() {
            self.total_rows -= chunk.batch.num_rows();
            self.chunk_bytes -= chunk.bytes;
        }
    }

    /// The rows at `locations`, in order.
    fn rows_at(&self, locations: &[RowLocation]) -> Result<RecordBatch> {
        if locations.is_empty() {
            return Ok(RecordBatch::new_empty(Arc::clone(&self.spec.schema)));
        }
        let mut sources: Vec<&RecordBatch> = Vec::new();
        // Chunk id to its position in `sources`.
        let mut chunk_sources: HashMap<usize, usize> = HashMap::new();
        let mut indices = Vec::with_capacity(locations.len());
        for location in locations {
            let source = *chunk_sources.entry(location.chunk).or_insert_with(|| {
                sources.push(self.batch(location.chunk));
                sources.len() - 1
            });
            indices.push((source, location.row));
        }
        interleave_record_batch(&sources, &indices)
            .streamling_context("failed to read the stored rows")
    }

    /// The column at `column_index` of the rows at `locations`, null where
    /// there is none.
    fn gather(&self, column_index: usize, locations: &[Option<RowLocation>]) -> Result<ArrayRef> {
        let missing = new_null_array(self.spec.schema.field(column_index).data_type(), 1);
        // Source 0 is a single null for keys with no row. Each chunk a hit
        // reads from is added once, so the cost follows hits, not chunk count.
        let mut sources: Vec<&dyn Array> = vec![missing.as_ref()];
        let mut chunk_sources: HashMap<usize, usize> = HashMap::new();
        let indices: Vec<(usize, usize)> = locations
            .iter()
            .map(|location| match location {
                Some(location) => {
                    let source = *chunk_sources.entry(location.chunk).or_insert_with(|| {
                        sources.push(self.batch(location.chunk).column(column_index).as_ref());
                        sources.len() - 1
                    });
                    (source, location.row)
                }
                None => (0, 0),
            })
            .collect();
        interleave(&sources, &indices).streamling_context("failed to read the looked-up rows")
    }

    /// `keys`, the key columns, encoded like the index's keys.
    fn encode_keys(&self, table: &str, keys: &[ArrayRef]) -> Result<Rows> {
        if keys.len() != self.key_indices.len() {
            streamling_bail!(
                "table '{}': namespace '{}' has {} key columns, got {}",
                table,
                self.spec.name,
                self.key_indices.len(),
                keys.len()
            );
        }
        self.converter
            .convert_columns(keys)
            .streamling_context("failed to encode the keys")
    }

    fn stored_keys(&self, batch: &RecordBatch) -> Vec<ArrayRef> {
        self.key_indices
            .iter()
            .map(|&index| Arc::clone(batch.column(index)))
            .collect()
    }

    /// The location of each of `keys`' rows as of `mark`, or the latest
    /// commit without one.
    fn locate(&self, keys: &Rows, mark: Option<Mark>) -> Vec<Option<RowLocation>> {
        keys.iter()
            .map(|key| {
                let entry = self.index.get(key.as_ref());
                let current = entry.map(|entry| entry.location);
                match (&self.journal, mark) {
                    (Some(journal), Some(mark)) => {
                        let newest_change = match entry {
                            Some(entry) => entry.newest_change,
                            None => journal.removed_newest_change(key.as_ref()),
                        };
                        journal.resolve(mark, current, newest_change)
                    }
                    _ => current,
                }
            })
            .collect()
    }

    fn lookup_encoded(
        &self,
        encoded: &Rows,
        projection: &[usize],
        mark: Option<Mark>,
    ) -> Result<LookupRows> {
        let locations = self.locate(encoded, mark);
        let columns = projection
            .iter()
            .map(|&index| self.gather(index, &locations))
            .collect::<Result<Vec<_>>>()?;
        // A missing key's row is all nulls.
        let fields: Vec<_> = projection
            .iter()
            .map(|&index| self.spec.schema.field(index).clone().with_nullable(true))
            .collect();
        let rows = RecordBatch::try_new_with_options(
            Arc::new(arrow::datatypes::Schema::new(fields)),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(locations.len())),
        )?;
        Ok(LookupRows {
            rows,
            found: locations
                .iter()
                .map(|location| Some(location.is_some()))
                .collect(),
        })
    }

    /// The chunks with a live row that may hold rows whose column at
    /// `column_index` is null or below `bound` (or equal when `inclusive`),
    /// by id. The range column's statistics rule the others out.
    fn chunks_below(
        &self,
        column_index: usize,
        bound: &ScalarValue,
        inclusive: bool,
    ) -> Vec<usize> {
        let prunes = self.range_index == Some(column_index);
        (self.first_chunk_id..)
            .zip(&self.chunks)
            .filter(|(_, chunk)| {
                chunk.live_rows > 0
                    && (!prunes
                        || chunk
                            .statistics
                            .as_ref()
                            .is_none_or(|statistics| statistics.may_hold_below(bound, inclusive)))
            })
            .map(|(id, _)| id)
            .collect()
    }

    fn too_many_dead_rows(&self, max_dead_ratio: f64, total_rows: usize) -> bool {
        let live_rows = self.index.len();
        total_rows.saturating_sub(live_rows) as f64 > max_dead_ratio * live_rows as f64
    }

    /// While dead rows exceed `max_dead_ratio` of the live ones, moves the
    /// live rows of the oldest chunks into new ones, visiting at most a budget
    /// of rows. A chunk without live rows is dropped unvisited.
    ///
    /// Visiting k = 1 + 1/max_dead_ratio rows per written row reclaims dead
    /// rows as fast as writes create them once they make up 1/k of storage,
    /// which is max_dead_ratio of the live rows; the oldest chunks, cleaned
    /// first, hold at least their share of dead rows.
    ///
    /// A chunk keeps its input's buffers alive. If upstream hands over slices
    /// of larger buffers, memory exceeds what the row counts suggest. The
    /// upgrade path is to trigger on `get_array_memory_size` instead.
    fn clean(&mut self, max_dead_ratio: f64, written_rows: usize) -> Result<()> {
        let rows_per_write = 1.0 + 1.0 / max_dead_ratio;
        let budget =
            ((written_rows as f64 * rows_per_write).ceil() as usize).max(MIN_CLEANING_ROWS);
        self.clean_with_budget(max_dead_ratio, budget)
    }

    fn clean_with_budget(&mut self, max_dead_ratio: f64, budget: usize) -> Result<()> {
        let mut visited = 0;
        while visited < budget && self.too_many_dead_rows(max_dead_ratio, self.total_rows) {
            let Some(front) = self.chunks.front() else {
                break;
            };
            if front.live_rows == 0 {
                self.pop_front_chunk();
                continue;
            }
            visited += self.move_live_rows(max_dead_ratio, budget - visited)?;
        }
        Ok(())
    }

    /// Moves live rows of the oldest chunks into one new chunk, up to
    /// [`MAX_MOVED_BYTES`] or one chunk's, and returns how many rows it
    /// visited. An error changes nothing.
    fn move_live_rows(&mut self, max_dead_ratio: f64, budget: usize) -> Result<usize> {
        let mut sources: Vec<&RecordBatch> = Vec::new();
        // The visited keys of each source, from the row it starts at.
        let mut visited_keys: Vec<(usize, Rows)> = Vec::new();
        // Moved rows as `(position in sources, row)`, in their new order.
        let mut moved: Vec<(usize, usize)> = Vec::new();
        let mut visited = 0;
        let mut bytes = 0;
        // `moved` rows count toward storage: the new chunk will hold them.
        let mut total_rows = self.total_rows;
        for (id, chunk) in (self.first_chunk_id..).zip(&self.chunks) {
            if visited == budget
                || !self.too_many_dead_rows(max_dead_ratio, total_rows + moved.len())
                || (!sources.is_empty() && bytes + chunk.bytes > MAX_MOVED_BYTES)
            {
                break;
            }
            let start = if sources.is_empty() {
                self.cleaning_cursor
            } else {
                0
            };
            let rows = if chunk.live_rows == 0 {
                0
            } else {
                (chunk.batch.num_rows() - start).min(budget - visited)
            };
            let key_columns: Vec<ArrayRef> = self
                .key_indices
                .iter()
                .map(|&index| chunk.batch.column(index).slice(start, rows))
                .collect();
            let keys = self
                .converter
                .convert_columns(&key_columns)
                .streamling_context("failed to encode the stored keys")?;
            let moved_before = moved.len();
            for (offset, key) in keys.iter().enumerate() {
                let row = start + offset;
                // A row is live if the index still points to it.
                if let Some(entry) = self.index.get(key.as_ref())
                    && entry.location == (RowLocation { chunk: id, row })
                {
                    moved.push((sources.len(), row));
                }
            }
            if moved.len() - moved_before == chunk.live_rows {
                total_rows -= chunk.batch.num_rows();
            }
            visited += rows;
            bytes += chunk.bytes;
            sources.push(&chunk.batch);
            visited_keys.push((start, keys));
        }

        let target = self.next_chunk_id();
        if !moved.is_empty() {
            let batch = interleave_record_batch(&sources, &moved)
                .streamling_context("failed to move the live rows")?;
            self.push_chunk(batch, moved.len())?;
        }
        for (row, (source, source_row)) in moved.into_iter().enumerate() {
            let (start, keys) = &visited_keys[source];
            let entry = self
                .index
                .get_mut(keys.row(source_row - start).as_ref())
                .expect("moved row is indexed");
            entry.location = RowLocation { chunk: target, row };
            self.chunk_mut(self.first_chunk_id + source).live_rows -= 1;
        }
        for (start, keys) in &visited_keys {
            // The rest of a chunk without live rows is dead.
            if self.chunk(self.first_chunk_id).live_rows == 0 {
                self.pop_front_chunk();
            } else {
                self.cleaning_cursor = start + keys.num_rows();
            }
        }
        Ok(visited)
    }

    fn stats(&self) -> NamespaceStats {
        NamespaceStats {
            namespace: self.spec.name.clone(),
            live_rows: self.index.len() as u64 + self.cache.as_ref().map_or(0, RowCache::cold_rows),
            journal_rows: self.journal.as_ref().map_or(0, Journal::count) as u64,
            memory_bytes: Some((self.chunk_bytes + self.key_bytes) as u64),
            retired_bytes: Some(self.retired_bytes as u64),
        }
    }
}

struct Store {
    /// What the next checkpoint writes. `None` for a memory-only store.
    uncommitted: Option<Uncommitted>,
    next_version: Version,
    floor: Mark,
    meta: HashMap<String, Vec<u8>>,
    namespaces: HashMap<String, Namespace>,
}

/// See the module docs.
pub struct InMemoryBackend {
    /// `None` for a memory-only store.
    cold: Option<Arc<Cold>>,
    /// The table's name, for errors.
    table: String,
    /// Cleaning runs while dead rows exceed this fraction of the live rows.
    max_dead_ratio: f64,
    store: Arc<RwLock<Store>>,
}

impl InMemoryBackend {
    /// A memory-only store. `max_dead_ratio` must be a positive number.
    pub fn try_new(table: &str, max_dead_ratio: f64) -> Result<Self> {
        Self::with_cold(table, max_dead_ratio, None)
    }

    fn with_cold(
        table: &str,
        max_dead_ratio: f64,
        cold: Option<(Arc<Cold>, Uncommitted)>,
    ) -> Result<Self> {
        if !(max_dead_ratio.is_finite() && max_dead_ratio > 0.0) {
            streamling_user_bail!(
                "table '{}': max_dead_ratio must be a positive number, got {}",
                table,
                max_dead_ratio
            );
        }
        let (cold, uncommitted) = cold.unzip();
        Ok(Self {
            table: table.to_string(),
            max_dead_ratio,
            store: Arc::new(RwLock::new(Store {
                next_version: 0,
                uncommitted,
                floor: Mark::default(),
                meta: HashMap::new(),
                namespaces: HashMap::new(),
            })),
            cold,
        })
    }

    fn unknown_namespace(&self, namespace: &str) -> StreamlingError {
        streamling_err!("table '{}': no namespace '{}'", self.table, namespace)
    }

    /// A lookup that reads the rows it lacks from cold storage, and has the
    /// table to itself meanwhile.
    async fn lookup_through(
        &self,
        cold: &Cold,
        namespace: &str,
        keys: &RecordBatch,
        projection: &[usize],
        mark: Option<Mark>,
    ) -> Result<LookupRows> {
        let mut store = match self.store.try_write() {
            Ok(store) => store,
            Err(_) => self.store.write().await,
        };
        store.check_mark(&self.table, mark)?;
        let Store {
            namespaces,
            uncommitted,
            ..
        } = &mut *store;
        let ns = namespaces
            .get_mut(namespace)
            .ok_or_else(|| self.unknown_namespace(namespace))?;
        let encoded = ns.encode_keys(&self.table, keys.columns())?;
        ns.load(&self.table, &encoded, uncommitted.as_ref(), None)
            .await?;
        let result = ns.lookup_encoded(&encoded, projection, mark);
        ns.account(uncommitted.as_ref());
        cold.budget.evict_missed(cold, &mut store)?;
        drop(store);
        cold.budget.reclaim(false)?;
        result
    }
}

impl fmt::Debug for InMemoryBackend {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("InMemoryBackend")
            .field("table", &self.table)
            .finish()
    }
}

#[async_trait]
impl TableBackend for InMemoryBackend {
    async fn open(&self) -> Result<StoredState> {
        let store = self.store.read().await;
        Ok(StoredState {
            next_version: store.next_version,
            floor: store.floor,
            meta: store.meta.clone(),
        })
    }

    async fn create_namespace(&self, spec: &NamespaceSpec) -> Result<()> {
        let mut store = self.store.write().await;
        if let Some(existing) = store.namespaces.get(&spec.name) {
            if existing.spec.schema.fields() != spec.schema.fields()
                || existing.spec.key != spec.key
            {
                streamling_bail!(
                    "table '{}': namespace '{}' exists with another schema or key",
                    self.table,
                    spec.name
                );
            }
            return Ok(());
        }
        let mut namespace = Namespace::try_new(&self.table, spec)?;
        if self.cold.is_some() {
            page::check_types(&self.table, spec)?;
        }
        namespace.cache = self.cold.clone().map(RowCache::new);
        store.namespaces.insert(spec.name.clone(), namespace);
        if let Some(uncommitted) = &mut store.uncommitted {
            uncommitted.namespace_changed(&spec.name);
        }
        Ok(())
    }

    async fn drop_namespace(&self, name: &str) -> Result<()> {
        let mut store = self.store.write().await;
        if store.namespaces.remove(name).is_some()
            && let Some(uncommitted) = &mut store.uncommitted
        {
            uncommitted.namespace_changed(name);
        }
        Ok(())
    }

    async fn begin(&self) -> Result<Box<dyn TableTransaction>> {
        let store = self.store.clone().write_owned().await;
        Ok(Box::new(InMemoryTransaction {
            table: self.table.clone(),
            max_dead_ratio: self.max_dead_ratio,
            version: store.next_version,
            cold: self.cold.clone(),
            store,
            undo: HashMap::new(),
            meta_undo: HashMap::new(),
            committed: false,
        }))
    }

    async fn lookup(
        &self,
        namespace: &str,
        keys: &RecordBatch,
        projection: &[usize],
        mark: Option<Mark>,
    ) -> Result<LookupRows> {
        if let Some(cold) = &self.cold
            && !cold.budget.is_roomy()
        {
            return self
                .lookup_through(cold, namespace, keys, projection, mark)
                .await;
        }
        // The synchronous lookup bridge needs an uncontended read to finish
        // on its first poll, even after Tokio's cooperative budget runs out.
        let store = match self.store.try_read() {
            Ok(store) => store,
            Err(_) => self.store.read().await,
        };
        store.check_mark(&self.table, mark)?;
        let ns = store
            .namespaces
            .get(namespace)
            .ok_or_else(|| self.unknown_namespace(namespace))?;
        let encoded = ns.encode_keys(&self.table, keys.columns())?;
        if let Some(cold) = &self.cold
            && ns
                .unloaded(&encoded, store.uncommitted.as_ref())
                .next()
                .is_some()
        {
            drop(store);
            return self
                .lookup_through(cold, namespace, keys, projection, mark)
                .await;
        }
        ns.lookup_encoded(&encoded, projection, mark)
    }

    /// Nothing survives a crash.
    async fn prepare(&self, _epoch: u64) -> Result<()> {
        if self.cold.is_some() {
            streamling_bail!(
                "table '{}': the backend of an evicting table must stage it",
                self.table
            );
        }
        Ok(())
    }

    async fn finalize(&self, horizon: Mark, trim: bool) -> Result<()> {
        if !trim {
            return Ok(());
        }
        let mut store = self.store.write().await;
        store.floor = store.floor.max(horizon);
        let Store {
            namespaces,
            uncommitted,
            ..
        } = &mut *store;
        for namespace in namespaces.values_mut() {
            let Some(journal) = &mut namespace.journal else {
                continue;
            };
            for location in journal.trim(horizon) {
                namespace.unhold(location);
            }
            namespace.account(uncommitted.as_ref());
        }
        Ok(())
    }

    async fn stats(&self) -> Result<Vec<NamespaceStats>> {
        Ok(self
            .store
            .read()
            .await
            .namespaces
            .values()
            .map(Namespace::stats)
            .collect())
    }
}

impl Store {
    fn check_mark(&self, table: &str, mark: Option<Mark>) -> Result<()> {
        if let Some(mark) = mark
            && mark < self.floor
        {
            streamling_bail!(
                "table '{}': no table version at mark {}: it was already collected",
                table,
                mark.0
            );
        }
        Ok(())
    }
}

/// What a transaction changed in a namespace, to roll it back.
struct NamespaceUndo {
    /// Chunks from this id on were appended by the transaction.
    first_new_chunk: usize,
    /// Cold keys the transaction loaded.
    loaded: Vec<Box<[u8]>>,
    journal_end: u64,
    /// Each key's index entry before the transaction first changed it.
    index: HashMap<Box<[u8]>, Option<IndexEntry>>,
    /// Each key's newest journal entry of `removed` before the transaction
    /// first changed it.
    removed: HashMap<Box<[u8]>, Option<ChangeRef>>,
    /// The cleaning budget at commit follows them.
    written_rows: usize,
    /// Where the expiry of cold rows goes on: the ones before it are gone.
    expiry: Option<ColdPosition>,
}

enum ColdPosition {
    Range(RangePosition),
    /// In a storage that can't scan by range, for a column index, bound and
    /// whether it is included.
    Key(KeyHash, (usize, ScalarValue, bool)),
}

impl NamespaceUndo {
    fn new(namespace: &Namespace) -> Self {
        Self {
            first_new_chunk: namespace.next_chunk_id(),
            loaded: Vec::new(),
            journal_end: namespace.journal.as_ref().map_or(0, Journal::end),
            index: HashMap::new(),
            removed: HashMap::new(),
            written_rows: 0,
            expiry: None,
        }
    }

    fn rollback(self, namespace: &mut Namespace) {
        if let Some(journal) = &mut namespace.journal {
            let freed = journal.truncate(self.journal_end);
            for (key, newest_change) in self.removed {
                journal.set_removed(key, newest_change);
            }
            for location in freed {
                namespace.unhold(location);
            }
        }
        for (key, before) in self.index {
            if let Some(cache) = &mut namespace.cache {
                if before.is_some() {
                    cache.touch(&key);
                } else {
                    cache.forget(&key);
                }
            }
            if namespace.index.remove(&key).is_some() {
                namespace.key_bytes -= key.len();
            }
            if let Some(before) = before {
                // Every change of a key released the row it had before.
                namespace.chunk_mut(before.location.chunk).live_rows += 1;
                namespace.key_bytes += key.len();
                namespace.index.insert(key, before);
            }
        }
        for key in self.loaded {
            namespace.unload(&key);
        }
        while namespace.next_chunk_id() > self.first_new_chunk {
            namespace.pop_back_chunk();
        }
    }
}

struct InMemoryTransaction {
    cold: Option<Arc<Cold>>,
    table: String,
    max_dead_ratio: f64,
    version: Version,
    store: OwnedRwLockWriteGuard<Store>,
    undo: HashMap<String, NamespaceUndo>,
    /// Each meta key's value before the transaction first set it.
    meta_undo: HashMap<String, Option<Vec<u8>>>,
    committed: bool,
}

impl InMemoryTransaction {
    /// The namespace, and its undo log.
    fn namespace(&mut self, name: &str) -> Result<(&mut Namespace, &mut NamespaceUndo)> {
        let namespace =
            self.store.namespaces.get_mut(name).ok_or_else(|| {
                streamling_err!("table '{}': no namespace '{}'", self.table, name)
            })?;
        let undo = self
            .undo
            .entry(name.to_string())
            .or_insert_with(|| NamespaceUndo::new(namespace));
        Ok((namespace, undo))
    }

    /// Removes `key`'s live row, and returns it.
    fn remove(
        version: Version,
        namespace: &mut Namespace,
        undo: &mut NamespaceUndo,
        key: &[u8],
    ) -> Option<RowLocation> {
        let (key, entry) = namespace.index.remove_entry(key)?;
        if let Some(cache) = &mut namespace.cache {
            cache.forget(&key);
        }
        undo.index.entry(key.clone()).or_insert(Some(entry));
        namespace.key_bytes -= key.len();
        if let Some(journal) = &mut namespace.journal {
            let newest_change = if journal.changed_in(version, entry.newest_change) {
                entry.newest_change
            } else {
                Some(journal.record(version, entry.newest_change, Some(entry.location)))
            };
            let before = journal.set_removed(key.clone(), newest_change);
            undo.removed.entry(key).or_insert(before);
            if newest_change != entry.newest_change {
                namespace.hold(entry.location);
            }
        }
        namespace.release(entry.location);
        Some(entry.location)
    }

    /// Points `key`'s index entry at `location`, and returns the row it
    /// replaces.
    fn upsert(
        version: Version,
        namespace: &mut Namespace,
        undo: &mut NamespaceUndo,
        key: &[u8],
        location: RowLocation,
    ) -> Option<RowLocation> {
        if let Some(cache) = &mut namespace.cache {
            cache.touch(key);
        }
        match namespace.index.get_mut(key) {
            Some(entry) => {
                undo.index.entry(key.into()).or_insert(Some(*entry));
                let replaced = std::mem::replace(&mut entry.location, location);
                let journaled = match &mut namespace.journal {
                    Some(journal) if !journal.changed_in(version, entry.newest_change) => {
                        entry.newest_change =
                            Some(journal.record(version, entry.newest_change, Some(replaced)));
                        true
                    }
                    _ => false,
                };
                if journaled {
                    namespace.hold(replaced);
                }
                namespace.release(replaced);
                Some(replaced)
            }
            None => {
                undo.index.entry(key.into()).or_insert(None);
                namespace.key_bytes += key.len();
                let newest_change = match &mut namespace.journal {
                    Some(journal) => {
                        let previous = journal.take_removed(key);
                        undo.removed.entry(key.into()).or_insert(previous);
                        if journal.changed_in(version, previous) {
                            previous
                        } else {
                            Some(journal.record(version, previous, None))
                        }
                    }
                    None => None,
                };
                namespace.index.insert(
                    key.into(),
                    IndexEntry {
                        location,
                        newest_change,
                    },
                );
                None
            }
        }
    }
}

#[async_trait]
impl TableTransaction for InMemoryTransaction {
    fn version(&self) -> Version {
        self.version
    }

    async fn get(&mut self, namespace: &str, keys: &RecordBatch) -> Result<LookupRows> {
        let table = self.table.clone();
        let encoded = self
            .namespace(namespace)?
            .0
            .encode_keys(&table, keys.columns())?;
        self.load(namespace, &encoded).await?;
        let (namespace, _) = self.namespace(namespace)?;
        let projection: Vec<usize> = (0..namespace.spec.schema.fields().len()).collect();
        namespace.lookup_encoded(&encoded, &projection, None)
    }

    async fn write(
        &mut self,
        namespace: &str,
        upserts: &RecordBatch,
        deletes: &RecordBatch,
    ) -> Result<RecordBatch> {
        let (table, version) = (self.table.clone(), self.version);
        let name = namespace;
        let (namespace, _) = self.namespace(name)?;
        let upserts = RecordBatch::try_new(
            Arc::clone(&namespace.spec.schema),
            upserts.columns().to_vec(),
        )
        .streamling_with_context(|| {
            format!(
                "table '{}': rows don't match namespace '{}'",
                table, namespace.spec.name
            )
        })?;
        let upserted_keys = namespace.encode_keys(&table, &namespace.stored_keys(&upserts))?;
        let deleted_keys = namespace.encode_keys(&table, deletes.columns())?;
        if namespace.has_cold_rows() {
            self.load(name, &upserted_keys).await?;
            self.load(name, &deleted_keys).await?;
        }
        let (namespace, undo) = self.namespace(name)?;
        if let Some(cache) = &mut namespace.cache {
            cache.accessed();
        }
        let mut removed = Vec::new();
        let new_chunk = namespace.next_chunk_id();
        if upserts.num_rows() > 0 {
            namespace.push_chunk(upserts.clone(), 0)?;
        }
        for (row, key) in upserted_keys.iter().enumerate() {
            let location = RowLocation {
                chunk: new_chunk,
                row,
            };
            removed.extend(Self::upsert(
                version,
                namespace,
                undo,
                key.as_ref(),
                location,
            ));
            namespace.chunk_mut(new_chunk).live_rows += 1;
        }
        for key in deleted_keys.iter() {
            removed.extend(Self::remove(version, namespace, undo, key.as_ref()));
        }
        undo.written_rows += upserts.num_rows() + deletes.num_rows();
        namespace.rows_at(&removed)
    }

    async fn evict_below(
        &mut self,
        namespace: &str,
        column: &str,
        bound: &ScalarValue,
        inclusive: bool,
        limit: usize,
    ) -> Result<RecordBatch> {
        let (version, name) = (self.version, namespace);
        let (namespace, undo) = self.namespace(name)?;
        let column_index = namespace.spec.schema.index_of(column)?;
        let candidates: Vec<(usize, RecordBatch)> = namespace
            .chunks_below(column_index, bound, inclusive)
            .into_iter()
            .map(|id| (id, namespace.chunk(id).batch.clone()))
            .collect();
        let bound_array = Scalar::new(bound.to_array()?);
        let mut evicted = Vec::new();
        'chunks: for (chunk, batch) in candidates {
            let outside = is_outside(batch.column(column_index), &bound_array, inclusive)?;
            if !outside.has_true() {
                continue;
            }
            let key_columns = namespace
                .key_indices
                .iter()
                .map(|&index| filter(batch.column(index), &outside))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let keys = namespace
                .converter
                .convert_columns(&key_columns)
                .streamling_context("failed to encode the stored keys")?;
            for (row, key) in outside.values().set_indices().zip(keys.iter()) {
                let location = RowLocation { chunk, row };
                if namespace
                    .index
                    .get(key.as_ref())
                    .is_some_and(|entry| entry.location == location)
                {
                    Self::remove(version, namespace, undo, key.as_ref());
                    evicted.push(location);
                    if evicted.len() == limit {
                        break 'chunks;
                    }
                }
            }
        }
        if evicted.len() < limit && namespace.needs_cold_scan(column, bound, inclusive) {
            let limit = limit - evicted.len();
            let cold = self
                .evict_cold(name, column, bound, inclusive, limit)
                .await?;
            evicted.extend(cold);
        }
        let (namespace, undo) = self.namespace(name)?;
        undo.written_rows += evicted.len();
        namespace.rows_at(&evicted)
    }

    async fn scan(
        &mut self,
        namespace: &str,
        cursor: Option<ScanCursor>,
        limit: usize,
    ) -> Result<(RecordBatch, Option<ScanCursor>)> {
        let table = self.table.clone();
        // Resident cursors are 16 bytes. An empty cursor starts the cold
        // pass, which subsequently resumes from a 32-byte key hash.
        if let Some(ScanCursor(bytes)) = &cursor
            && bytes.len() != CURSOR_BYTES
            && self
                .store
                .namespaces
                .get(namespace)
                .is_some_and(|ns| ns.cache.is_some())
        {
            let after = match bytes.as_slice() {
                [] => None,
                hash => Some(
                    hash.try_into()
                        .map_err(|_| streamling_err!("table '{}': invalid scan cursor", table))?,
                ),
            };
            return self.scan_cold(namespace, after, limit).await;
        }
        let (namespace, _) = self.namespace(namespace)?;
        let (mut chunk, mut row) = match cursor {
            Some(ScanCursor(bytes)) => {
                let bytes: [u8; CURSOR_BYTES] = bytes
                    .try_into()
                    .map_err(|_| streamling_err!("table '{}': invalid scan cursor", table))?;
                let (chunk, row) = bytes.split_at(CURSOR_BYTES / 2);
                (
                    u64::from_le_bytes(chunk.try_into().expect("half a cursor")) as usize,
                    u64::from_le_bytes(row.try_into().expect("half a cursor")) as usize,
                )
            }
            None => (namespace.first_chunk_id, 0),
        };
        let mut live = Vec::new();
        while chunk < namespace.next_chunk_id() && live.len() < limit {
            let batch = &namespace.chunk(chunk).batch;
            if namespace.chunk(chunk).live_rows == 0 || row >= batch.num_rows() {
                (chunk, row) = (chunk + 1, 0);
                continue;
            }
            let end = batch.num_rows().min(row + limit - live.len());
            let key_columns: Vec<ArrayRef> = namespace
                .key_indices
                .iter()
                .map(|&index| batch.column(index).slice(row, end - row))
                .collect();
            let keys = namespace
                .converter
                .convert_columns(&key_columns)
                .streamling_context("failed to encode the stored keys")?;
            for (offset, key) in keys.iter().enumerate() {
                let location = RowLocation {
                    chunk,
                    row: row + offset,
                };
                if namespace
                    .index
                    .get(key.as_ref())
                    .is_some_and(|entry| entry.location == location)
                {
                    live.push(location);
                }
            }
            row = end;
        }
        let next = (chunk < namespace.next_chunk_id())
            .then(|| {
                let mut bytes = (chunk as u64).to_le_bytes().to_vec();
                bytes.extend((row as u64).to_le_bytes());
                ScanCursor(bytes)
            })
            .or_else(|| namespace.has_cold_rows().then(|| ScanCursor(Vec::new())));
        Ok((namespace.rows_at(&live)?, next))
    }

    async fn set_meta(&mut self, key: &str, value: Vec<u8>) -> Result<()> {
        let before = self.store.meta.insert(key.to_string(), value);
        self.meta_undo.entry(key.to_string()).or_insert(before);
        Ok(())
    }

    async fn commit(mut self: Box<Self>) -> Result<()> {
        self.committed = true;
        self.store.next_version = self.version + 1;
        let max_dead_ratio = self.max_dead_ratio;
        let Store {
            namespaces,
            uncommitted,
            ..
        } = &mut *self.store;
        for (name, undo) in std::mem::take(&mut self.undo) {
            let namespace = namespaces.get_mut(&name).expect("transaction namespace");
            namespace.clean(max_dead_ratio, undo.written_rows)?;
            if let Some(uncommitted) = uncommitted {
                uncommitted.record(&name, undo.index.into_keys());
                namespace.account(Some(uncommitted));
            }
        }
        if let Some(cold) = self.cold.take() {
            cold.budget.evict_missed(&cold, &mut self.store)?;
            drop(self);
            cold.budget.reclaim(true)?;
        }
        Ok(())
    }
}

impl Drop for InMemoryTransaction {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        for (name, undo) in std::mem::take(&mut self.undo) {
            if let Some(namespace) = self.store.namespaces.get_mut(&name) {
                undo.rollback(namespace);
            }
        }
        for (key, value) in std::mem::take(&mut self.meta_undo) {
            match value {
                Some(value) => self.store.meta.insert(key, value),
                None => self.store.meta.remove(&key),
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::conformance::{self, BackendFactory};
    use super::testing::{MemoryDatabase, MemoryTable, MemoryTables};
    use super::*;
    use crate::api::table::{TableBackendContext, TableBackendPlugin};
    use crate::ffi::{PluginMetricsChannel, PluginMetricsRecorder};
    use abi_stable::external_types::crossbeam_channel;
    use arrow::array::{AsArray, Int64Array, ListArray, StringArray, StringViewArray, StructArray};
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
    use futures::FutureExt;

    const TABLE: &str = "tokens";
    const NAMESPACE: &str = "rows";
    const MAX_DEAD_RATIO: f64 = 0.25;

    struct Factory;

    #[async_trait]
    impl BackendFactory for Factory {
        async fn create(&self, store: &str) -> Arc<dyn TableBackend> {
            Arc::new(InMemoryBackend::try_new(store, MAX_DEAD_RATIO).unwrap())
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn satisfies_the_backend_contract() {
        conformance::run(&Factory).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_durable_backend_commits_positions_with_the_rows() {
        conformance::positions_commit_with_the_rows(async || {
            let context = TableBackendContext {
                application_id: "positions".to_string(),
                definition: String::new(),
            };
            let metrics = PluginMetricsChannel::new(crossbeam_channel::bounded(1));
            let recorder = PluginMetricsRecorder::new(metrics.sender.clone());
            let tables = MemoryTables::create(context, HashMap::new(), recorder).unwrap();
            let committed = tables.open().await.unwrap();
            (tables, committed)
        })
        .await;
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("ts", DataType::Int64, true),
        ]))
    }

    async fn backend(versioned: bool) -> InMemoryBackend {
        backend_cleaning_at(versioned, MAX_DEAD_RATIO).await
    }

    async fn backend_cleaning_at(versioned: bool, max_dead_ratio: f64) -> InMemoryBackend {
        let backend = InMemoryBackend::try_new(TABLE, max_dead_ratio).unwrap();
        backend.create_namespace(&spec(versioned)).await.unwrap();
        backend
    }

    fn rows(rows: &[(i64, &str, Option<i64>)]) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.2))),
            ],
        )
        .unwrap()
    }

    fn keys(ids: &[i64]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(ids.to_vec()))],
        )
        .unwrap()
    }

    /// Commits a transaction upserting `upserts` (each `(id, name)`) and
    /// deleting `deletes`, and returns its mark.
    async fn write(backend: &InMemoryBackend, upserts: &[(i64, &str)], deletes: &[i64]) -> Mark {
        let upserts: Vec<(i64, &str, Option<i64>)> =
            upserts.iter().map(|&(id, name)| (id, name, None)).collect();
        let mut transaction = backend.begin().await.unwrap();
        transaction
            .write(NAMESPACE, &rows(&upserts), &keys(deletes))
            .await
            .unwrap();
        let mark = Mark::after(transaction.version());
        transaction.commit().await.unwrap();
        mark
    }

    async fn names(
        backend: &InMemoryBackend,
        ids: &[i64],
        mark: Option<Mark>,
    ) -> Vec<Option<String>> {
        let found = backend
            .lookup(NAMESPACE, &keys(ids), &[1], mark)
            .await
            .unwrap();
        found
            .rows
            .column(0)
            .as_string::<i32>()
            .iter()
            .map(|name| name.map(str::to_string))
            .collect()
    }

    /// Tables that share one budget, but not a database, because each commits
    /// alone.
    struct EvictingFactory {
        budget: Arc<Budget>,
        databases: parking_lot::Mutex<Vec<(String, Arc<MemoryDatabase>)>>,
    }

    #[async_trait]
    impl BackendFactory for EvictingFactory {
        async fn create(&self, store: &str) -> Arc<dyn TableBackend> {
            let database = Arc::default();
            let mut table = memory_table(store, &database, &self.budget).await;
            table.evict_eagerly = true;
            self.databases.lock().push((store.to_string(), database));
            Arc::new(table)
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_evicting_table_satisfies_the_backend_contract() {
        let factory = EvictingFactory {
            budget: budget(1),
            databases: Default::default(),
        };
        conformance::run(&factory).await;
        let databases = factory.databases.into_inner();
        let warm: Vec<&str> = databases
            .iter()
            .filter(|(_, database)| database.cold_reads() == 0)
            .map(|(store, _)| store.as_str())
            .collect();
        // These two leave no rows behind to read.
        assert_eq!(warm, ["conformance_namespaces", "conformance_meta"]);
    }

    fn budget(bytes: usize) -> Arc<Budget> {
        Budget::new(std::num::NonZeroUsize::new(bytes))
    }

    async fn memory_table(
        name: &str,
        database: &Arc<MemoryDatabase>,
        budget: &Arc<Budget>,
    ) -> MemoryTable {
        MemoryTable::open(name, database, budget).await.unwrap()
    }

    fn spec(versioned: bool) -> NamespaceSpec {
        NamespaceSpec {
            name: NAMESPACE.to_string(),
            schema: schema(),
            key: vec!["id".to_string()],
            versioned,
            range_column: Some("ts".to_string()),
        }
    }

    fn resident(backend: &InMemoryBackend) -> usize {
        inspect(backend, |namespace| namespace.index.len())
    }

    fn evict(backend: &InMemoryBackend) {
        let mut store = backend.store.try_write().unwrap();
        let Store {
            namespaces,
            uncommitted,
            ..
        } = &mut *store;
        let namespace = namespaces.get_mut(NAMESPACE).unwrap();
        namespace
            .trim_cache(usize::MAX, uncommitted.as_ref())
            .unwrap();
    }

    #[tokio::test]
    async fn a_staged_epoch_excludes_later_changes() {
        let (database, budget) = (Arc::default(), budget(1 << 20));
        let table = memory_table(TABLE, &database, &budget).await;
        let tables = [&table];
        let store = &table.store;
        store.create_namespace(&spec(false)).await.unwrap();
        write(store, &[(1, "old"), (2, "keep")], &[]).await;
        table.prepare(1).await.unwrap();
        write(store, &[(1, "new"), (3, "added")], &[2]).await;
        assert!(database.commit(1, &tables, &[], &budget).await.unwrap());
        let latest = [Some("new".into()), None, Some("added".into())];
        assert_eq!(names(store, &[1, 2, 3], None).await, latest);
        let saved = database.rows(TABLE);
        assert_eq!(saved.len(), 2);
        assert!(saved[0].contains("old") && saved[1].contains("keep"));

        table.prepare(2).await.unwrap();
        assert_eq!(database.rows(TABLE), saved, "staged, not committed");
        assert!(database.commit(2, &tables, &[], &budget).await.unwrap());
        write(store, &[(1, "uncommitted")], &[]).await;
        table.prepare(3).await.unwrap();
        table.prepare(4).await.unwrap();
        assert!(!database.commit(3, &tables, &[], &budget).await.unwrap());

        database.crash();
        let table = memory_table(TABLE, &database, &budget).await;
        assert_eq!(table.store.lock().await.epoch(), 2);
        assert_eq!(names(&table.store, &[1, 2, 3], None).await, latest);
    }

    #[tokio::test]
    async fn tables_share_a_budget() {
        let (database, budget) = (Arc::default(), budget(32 * 1024));
        let left = memory_table("left", &database, &budget).await;
        let right = memory_table("right", &database, &budget).await;
        for table in [&left, &right] {
            table.create_namespace(&spec(false)).await.unwrap();
        }
        let tables = [&left, &right];
        let (left, right) = (&left.store, &right.store);
        let large = "x".repeat(19 * 1024);
        write(left, &[(1, &large)], &[]).await;
        assert!(database.commit(1, &tables, &[], &budget).await.unwrap());
        assert_eq!(resident(left), 1);
        write(right, &[(1, &large)], &[]).await;
        assert_eq!(resident(left), 0, "an idle table gives up its rows");
        assert_eq!(resident(right), 1);
        write(right, &[(2, &large)], &[]).await;
        tokio::time::timeout(std::time::Duration::from_secs(1), budget.pressure())
            .await
            .expect("uncommitted rows over the limit ask for a checkpoint");
        assert_eq!(resident(right), 2, "uncommitted rows stay in memory");
        assert!(database.commit(2, &tables, &[], &budget).await.unwrap());
        assert_eq!(resident(right), 1);
        assert_eq!(names(left, &[1], None).await, some(&[&large]));
        assert_eq!(resident(right), 0);
        assert_eq!(names(right, &[1, 2], None).await, some(&[&large, &large]));

        // Storage moved to another writer's epoch, so nothing read from it fits
        // the rows in memory, a missing row included.
        database.overtake(3);
        assert!(
            left.lookup(NAMESPACE, &keys(&[1]), &[1], None)
                .await
                .is_err()
        );
    }

    /// Writes `ids`, each with `name`, without committing them to storage.
    async fn write_named(store: &InMemoryBackend, ids: std::ops::Range<i64>, name: &str) {
        let rows: Vec<_> = ids.map(|id| (id, name)).collect();
        write(store, &rows, &[]).await;
    }

    #[tokio::test]
    async fn lookups_of_rows_in_memory_run_side_by_side() {
        let (database, budget) = (Arc::default(), budget(1024 * 1024));
        let table = memory_table("t", &database, &budget).await;
        table.create_namespace(&spec(false)).await.unwrap();
        let store = &table.store;
        write(store, &[(1, "a"), (2, "b")], &[]).await;
        assert!(database.commit(1, &[&table], &[], &budget).await.unwrap());
        write(store, &[(3, "c")], &[2]).await;

        let resident = [1, 2, 3, 4];
        let expected = [Some("a"), None, Some("c"), None].map(|name| name.map(str::to_string));
        let other = store.store.read().await;
        assert_eq!(
            names(store, &resident, None).now_or_never().unwrap(),
            expected
        );
        drop(other);

        evict(store);
        let reads = database.cold_reads();
        let other = store.store.read().await;
        // Changed since the commit, so storage isn't asked for it.
        assert_eq!(
            names(store, &[2, 3], None).now_or_never().unwrap(),
            expected[1..3]
        );
        let mut waiting = std::pin::pin!(names(store, &resident, None));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        assert_eq!(database.cold_reads(), reads);
        drop(other);
        assert_eq!(waiting.await, expected);
        assert_eq!(database.cold_reads(), reads + 1);
    }

    #[tokio::test]
    async fn a_large_table_gives_up_its_rows_before_a_small_one() {
        let (database, budget) = (Arc::default(), budget(256 * 1024));
        let small = memory_table("small", &database, &budget).await;
        let large = memory_table("large", &database, &budget).await;
        for table in [&small, &large] {
            table.create_namespace(&spec(false)).await.unwrap();
        }
        let tables = [&small, &large];
        write_named(&small.store, 0..20, "dimension").await;
        for epoch in 1..=10 {
            let ids = epoch as i64 * 50;
            write_named(&large.store, ids..ids + 50, &"x".repeat(1024)).await;
            assert!(database.commit(epoch, &tables, &[], &budget).await.unwrap());
        }
        assert!(resident(&large.store) < 500);
        assert!(budget.used() <= budget.limit());
        assert_eq!(resident(&small.store), 20);
    }

    #[tokio::test]
    async fn a_table_in_use_is_trimmed_when_it_commits() {
        let (database, budget) = (Arc::default(), budget(512 * 1024));
        let busy = memory_table("busy", &database, &budget).await;
        let other = memory_table("other", &database, &budget).await;
        for table in [&busy, &other] {
            table.create_namespace(&spec(false)).await.unwrap();
        }
        let tables = [&busy, &other];
        write_named(&busy.store, 0..200, &"x".repeat(1024)).await;
        assert!(database.commit(1, &tables, &[], &budget).await.unwrap());
        assert_eq!(resident(&busy.store), 200);

        let transaction = busy.store.begin().await.unwrap();
        // It gets the lock as soon as the transaction releases it.
        let mut waiting = std::pin::pin!(busy.store.begin());
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        write_named(&other.store, 0..200, &"x".repeat(1024)).await;
        assert!(budget.used() > budget.limit());
        transaction.commit().await.unwrap();
        assert!(budget.used() <= budget.limit());
        assert_eq!(resident(&other.store), 200, "not committed");
        drop(waiting.await.unwrap());
        assert_consistent(&busy.store);
    }

    #[tokio::test]
    async fn unchanged_rows_are_evicted_while_a_checkpoint_is_awaited() {
        let (database, budget) = (Arc::default(), budget(64 * 1024));
        let changing = memory_table("changing", &database, &budget).await;
        let read = memory_table("read", &database, &budget).await;
        for table in [&changing, &read] {
            table.create_namespace(&spec(false)).await.unwrap();
        }
        let tables = [&changing, &read];
        let name = "x".repeat(1024);
        write_named(&read.store, 0..200, &name).await;
        assert!(database.commit(1, &tables, &[], &budget).await.unwrap());

        write_named(&changing.store, 0..80, &name).await;
        tokio::time::timeout(std::time::Duration::from_secs(1), budget.pressure())
            .await
            .expect("a checkpoint is wanted");
        for id in 0..200 {
            assert_eq!(names(&read.store, &[id], None).await, some(&[&name]));
        }
        let kept = resident(&read.store);
        assert!(kept < 50, "{kept} rows stayed in memory");
        assert_eq!(resident(&changing.store), 80);
    }

    #[tokio::test]
    async fn eviction_copies_the_kept_rows_in_chunks_of_a_bounded_size() {
        const ROWS: i64 = 160;
        // Less than twice the rows, so that a lookup counts as a use.
        let (database, budget) = (Arc::default(), budget(256 << 20));
        let table = memory_table(TABLE, &database, &budget).await;
        table.create_namespace(&spec(false)).await.unwrap();
        let store = &table.store;
        let name = "x".repeat(1024 * 1024);
        for id in (0..ROWS).step_by(2) {
            write_named(store, id..id + 2, &name).await;
        }
        let even: Vec<i64> = (0..ROWS).step_by(2).collect();
        store
            .lookup(NAMESPACE, &keys(&even), &[0], None)
            .await
            .unwrap();
        {
            let mut store = store.store.try_write().unwrap();
            let namespace = store.namespaces.get_mut(NAMESPACE).unwrap();
            // Half of the rows, one of each chunk.
            namespace
                .trim_cache(namespace.chunk_bytes / 2, None)
                .unwrap();
        }
        assert_eq!(resident(store), even.len());
        let chunks = inspect(store, |n| {
            n.chunks.iter().map(|c| c.bytes).collect::<Vec<_>>()
        });
        assert!(chunks.iter().all(|&bytes| bytes <= MAX_MOVED_BYTES));
        assert!(chunks.len() < 5, "small chunks are merged");
        assert_consistent(store);
    }

    #[tokio::test]
    async fn evicted_views_are_freed() {
        let text = |id: i64| format!("{id:0>200}");
        let ids = || Int64Array::from_iter_values(0..1000);
        let views =
            || -> ArrayRef { Arc::new(StringViewArray::from_iter_values((0..1000).map(text))) };
        let field =
            |name: &str, values: &ArrayRef| Field::new(name, values.data_type().clone(), true);
        let inner = views();
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(field("text", &inner)),
            inner,
        )]));
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(field("item", &nested)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, 1000)),
            Arc::clone(&nested),
            None,
        ));
        for column in [views(), nested, list] {
            let (database, budget) = (Arc::default(), budget(1 << 30));
            let table = memory_table(TABLE, &database, &budget).await;
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                field("column", &column),
            ]));
            let spec = NamespaceSpec {
                schema: Arc::clone(&schema),
                range_column: None,
                ..spec(false)
            };
            table.create_namespace(&spec).await.unwrap();
            let rows = RecordBatch::try_new(schema, vec![Arc::new(ids()), column]).unwrap();
            let mut tx = table.store.begin().await.unwrap();
            tx.write(NAMESPACE, &rows, &keys(&[])).await.unwrap();
            tx.commit().await.unwrap();
            let before = inspect(&table.store, |n| n.chunk_bytes);
            {
                let mut store = table.store.store.try_write().unwrap();
                let namespace = store.namespaces.get_mut(NAMESPACE).unwrap();
                namespace.trim_cache(before / 2, None).unwrap();
            }
            let kept = resident(&table.store);
            let after = inspect(&table.store, |n| n.chunk_bytes);
            assert!((300..700).contains(&kept), "{kept} rows");
            assert!(after < before * 7 / 10, "{after} of {before} bytes");
            assert_eq!(rows.slice(1000 - kept, kept), stored(&table.store));
        }
    }

    /// The rows in memory, in order.
    fn stored(backend: &InMemoryBackend) -> RecordBatch {
        inspect(backend, |namespace| {
            let mut locations: Vec<_> = namespace.index.values().map(|e| e.location).collect();
            locations.sort_unstable_by_key(|l| (l.chunk, l.row));
            namespace.rows_at(&locations).unwrap()
        })
    }

    #[tokio::test]
    async fn eviction_preserves_versions_and_window_deletes() {
        let (database, budget) = (Arc::default(), budget(1 << 20));
        let table = memory_table(TABLE, &database, &budget).await;
        let tables = [&table];
        let store = &table.store;
        store.create_namespace(&spec(true)).await.unwrap();
        let mut tx = store.begin().await.unwrap();
        let initial = rows(&[
            (1, "A", Some(1)),
            (2, "B", Some(2)),
            (3, "C", Some(3)),
            (4, "D", Some(4)),
        ]);
        tx.write(NAMESPACE, &initial, &keys(&[])).await.unwrap();
        tx.commit().await.unwrap();
        assert_eq!(resident(store), 4);
        assert!(database.commit(1, &tables, &[], &budget).await.unwrap());
        evict(store);
        assert_eq!(resident(store), 0);
        assert_eq!(store.stats().await.unwrap()[0].live_rows, 4);
        assert_eq!(
            names(store, &[1, 2, 3, 4], Some(Mark(0))).await,
            vec![None; 4]
        );
        assert_eq!(
            names(store, &[2, 2, 5, 1], None).await,
            [Some("B".into()), Some("B".into()), None, Some("A".into())]
        );
        evict(store);
        let mut tx = store.begin().await.unwrap();
        let old = tx
            .write(NAMESPACE, &rows(&[(2, "rollback", None)]), &keys(&[4]))
            .await
            .unwrap();
        assert_eq!(old.num_rows(), 2);
        assert!(!tx.get(NAMESPACE, &keys(&[4])).await.unwrap().found.value(0));
        drop(tx);
        assert_consistent(store);
        evict(store);
        assert_eq!(names(store, &[2, 4], None).await, some(&["B", "D"]));
        write(store, &[(2, "new")], &[4]).await;
        assert_eq!(
            names(store, &[2, 4], None).await,
            [Some("new".into()), None]
        );
        assert_eq!(
            names(store, &[2, 4], Some(Mark(1))).await,
            some(&["B", "D"])
        );
        names(store, &[1], None).await;
        names(store, &[3], None).await;
        assert!(database.commit(2, &tables, &[], &budget).await.unwrap());
        evict(store);
        assert_eq!(
            names(store, &[2, 4], Some(Mark(1))).await,
            some(&["B", "D"])
        );
        store.finalize(Mark(2), true).await.unwrap();
        assert!(
            store
                .lookup(NAMESPACE, &keys(&[2]), &[1], Some(Mark(1)))
                .await
                .is_err()
        );

        let table = memory_table(TABLE, &database, &budget).await;
        let tables = [&table];
        let store = &table.store;
        assert_eq!(resident(store), 0);
        assert_eq!(store.stats().await.unwrap()[0].live_rows, 3);
        let mut tx = store.begin().await.unwrap();
        let mut ids = Vec::new();
        let mut cursor = None;
        loop {
            let (page, next) = tx.scan(NAMESPACE, cursor, 1).await.unwrap();
            ids.extend_from_slice(
                page.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values(),
            );
            if next.is_none() {
                break;
            }
            cursor = next;
        }
        ids.sort_unstable();
        assert_eq!(ids, [1, 2, 3]);
        let cutoff = ScalarValue::Int64(Some(2));
        let expired = tx
            .evict_below(NAMESPACE, "ts", &cutoff, false, 10)
            .await
            .unwrap();
        assert_eq!(expired.num_rows(), 2);
        drop(tx);
        assert!(inspect(store, |ns| ns.needs_cold_scan("ts", &cutoff, false)));
        let mut tx = store.begin().await.unwrap();
        let expired = tx
            .evict_below(NAMESPACE, "ts", &cutoff, false, 10)
            .await
            .unwrap();
        assert_eq!(expired.num_rows(), 2);
        tx.commit().await.unwrap();
        assert!(!inspect(store, |ns| ns.needs_cold_scan("ts", &cutoff, false)));
        assert!(inspect(store, |ns| ns.needs_cold_scan("ts", &cutoff, true)));
        assert_eq!(
            names(store, &[1, 2, 3, 4], None).await,
            [None, None, Some("C".into()), None]
        );
        assert!(database.commit(3, &tables, &[], &budget).await.unwrap());
        let table = memory_table(TABLE, &database, &budget).await;
        assert_eq!(table.stats().await.unwrap()[0].live_rows, 1);
        assert_eq!(names(&table.store, &[3], None).await, some(&["C"]));
    }

    /// A table of `rows`, each with its id as its time, that are only in
    /// `database`.
    async fn cold_table(
        rows_in_table: i64,
        database: &Arc<MemoryDatabase>,
        budget: &Arc<Budget>,
    ) -> MemoryTable {
        let table = memory_table(TABLE, database, budget).await;
        table.create_namespace(&spec(true)).await.unwrap();
        let stored: Vec<_> = (0..rows_in_table).map(|id| (id, "a", Some(id))).collect();
        let mut tx = table.store.begin().await.unwrap();
        tx.write(NAMESPACE, &rows(&stored), &keys(&[]))
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert!(database.commit(1, &[&table], &[], budget).await.unwrap());
        evict(&table.store);
        assert_eq!(resident(&table.store), 0);
        table
    }

    /// The ids of the rows below `bound`, evicted `limit` at a time.
    async fn expire(tx: &mut dyn TableTransaction, bound: i64, limit: usize) -> Vec<i64> {
        let mut ids = Vec::new();
        loop {
            let bound = ScalarValue::Int64(Some(bound));
            let evicted = tx.evict_below(NAMESPACE, "ts", &bound, false, limit);
            let evicted = evicted.await.unwrap();
            let evicted_ids = evicted.column(0).as_primitive::<Int64Type>();
            ids.extend_from_slice(evicted_ids.values());
            if evicted.num_rows() < limit {
                ids.sort_unstable();
                return ids;
            }
        }
    }

    #[tokio::test]
    async fn a_rising_bound_reads_only_the_cold_rows_it_expires() {
        const ROWS: i64 = 1000;
        const PASSES: i64 = 50;
        let (database, budget) = (Arc::default(), budget(1 << 20));
        let table = cold_table(ROWS, &database, &budget).await;
        for bound in 1..=PASSES {
            let mut tx = table.store.begin().await.unwrap();
            assert_eq!(expire(&mut *tx, bound, 100).await, [bound - 1]);
            tx.commit().await.unwrap();
        }
        assert_eq!(database.cold_reads(), PASSES as usize);
        assert_consistent(&table.store);

        // The deleted rows leave the storage, and restored rows are found again.
        assert!(database.commit(2, &[&table], &[], &budget).await.unwrap());
        let restored = memory_table(TABLE, &database, &budget).await;
        let mut tx = restored.store.begin().await.unwrap();
        let expired = expire(&mut *tx, PASSES + 2, 100).await;
        assert_eq!(expired, [PASSES, PASSES + 1]);
        assert_eq!(database.cold_reads(), PASSES as usize + 2);
    }

    #[tokio::test]
    async fn a_large_expiry_reads_every_cold_row_once() {
        const ROWS: i64 = 2000;
        for index in [true, false] {
            let (database, budget) = (Arc::<MemoryDatabase>::default(), budget(1 << 20));
            database
                .no_range_index
                .store(!index, std::sync::atomic::Ordering::Relaxed);
            let table = cold_table(ROWS, &database, &budget).await;
            let all: Vec<i64> = (0..ROWS).collect();
            let mut tx = table.store.begin().await.unwrap();
            assert_eq!(expire(&mut *tx, ROWS, 100).await, all);
            assert_eq!(database.cold_reads(), ROWS as usize, "index: {index}");

            // A rollback puts them back.
            drop(tx);
            assert_consistent(&table.store);
            let mut tx = table.store.begin().await.unwrap();
            assert_eq!(expire(&mut *tx, ROWS / 2, 100).await, all[..all.len() / 2]);
            assert_eq!(expire(&mut *tx, ROWS, 100).await, all[all.len() / 2..]);
            tx.commit().await.unwrap();
            assert_consistent(&table.store);
            assert_eq!(table.stats().await.unwrap()[0].live_rows, 0);
        }
    }

    #[tokio::test]
    async fn an_old_row_that_becomes_cold_is_still_expired() {
        for index in [true, false] {
            let (database, budget) = (Arc::<MemoryDatabase>::default(), budget(1 << 20));
            database
                .no_range_index
                .store(!index, std::sync::atomic::Ordering::Relaxed);
            let table = cold_table(20, &database, &budget).await;
            let store = &table.store;
            let mut tx = store.begin().await.unwrap();
            assert_eq!(expire(&mut *tx, 10, 100).await.len(), 10);
            tx.commit().await.unwrap();

            // Late rows, committed before a pass sees them.
            let mut tx = store.begin().await.unwrap();
            let late = rows(&[
                (30, "late", Some(3)),
                (31, "null", None),
                (32, "new", Some(40)),
            ]);
            tx.write(NAMESPACE, &late, &keys(&[])).await.unwrap();
            tx.commit().await.unwrap();
            assert!(database.commit(2, &[&table], &[], &budget).await.unwrap());
            evict(store);
            let mut tx = store.begin().await.unwrap();
            assert_eq!(expire(&mut *tx, 10, 100).await, [30, 31]);
            assert_eq!(expire(&mut *tx, 12, 100).await, [10, 11]);
            tx.commit().await.unwrap();
        }
    }

    #[tokio::test]
    async fn only_committed_changes_are_staged() {
        async fn changed(table: &MemoryTable) -> usize {
            let mut locked = table.store.lock().await;
            locked.changes().map(|page| page.unwrap().rows.len()).sum()
        }
        let (database, budget) = (Arc::default(), budget(1 << 20));
        let table = memory_table(TABLE, &database, &budget).await;
        let tables = [&table];
        let store = &table.store;
        store.create_namespace(&spec(true)).await.unwrap();
        write(store, &[(1, "base"), (3, "removed")], &[]).await;
        assert!(database.commit(1, &tables, &[], &budget).await.unwrap());
        let mut tx = store.begin().await.unwrap();
        tx.write(NAMESPACE, &rows(&[(2, "abort", None)]), &keys(&[1]))
            .await
            .unwrap();
        drop(tx);
        assert_eq!(changed(&table).await, 0);
        write(store, &[(1, "first")], &[3]).await;
        write(store, &[(1, "last")], &[]).await;
        assert_eq!(changed(&table).await, 2);
        assert!(database.commit(2, &tables, &[], &budget).await.unwrap());
        let restored = memory_table(TABLE, &database, &budget).await;
        assert_eq!(changed(&restored).await, 0);
        assert_eq!(
            names(&restored.store, &[1, 2, 3], None).await,
            [Some("last".into()), None, None]
        );
        store.drop_namespace(NAMESPACE).await.unwrap();
        store.create_namespace(&spec(true)).await.unwrap();
        assert_eq!(changed(&table).await, 0);
        assert!(database.commit(3, &tables, &[], &budget).await.unwrap());
        assert!(database.rows(TABLE).is_empty());
        let restored = memory_table(TABLE, &database, &budget).await;
        assert_eq!(
            names(&restored.store, &[1, 2, 3], None).await,
            [None, None, None]
        );
    }

    fn some(values: &[&str]) -> Vec<Option<String>> {
        values.iter().map(|name| Some(name.to_string())).collect()
    }

    /// Reads the namespace's state.
    fn inspect<T>(backend: &InMemoryBackend, read: impl FnOnce(&Namespace) -> T) -> T {
        read(&backend.store.try_read().expect("idle store").namespaces[NAMESPACE])
    }

    /// Every counter matches what it counts.
    fn assert_consistent(backend: &InMemoryBackend) {
        inspect(backend, |namespace| {
            assert_eq!(
                namespace
                    .chunks
                    .iter()
                    .map(|chunk| chunk.live_rows)
                    .sum::<usize>(),
                namespace.index.len(),
                "live rows"
            );
            assert_eq!(
                namespace
                    .chunks
                    .iter()
                    .map(|chunk| chunk.batch.num_rows())
                    .sum::<usize>(),
                namespace.total_rows,
                "total rows"
            );
            assert_eq!(
                namespace
                    .chunks
                    .iter()
                    .map(|chunk| chunk.batch.get_array_memory_size())
                    .sum::<usize>(),
                namespace.chunk_bytes,
                "chunk bytes"
            );
            assert_eq!(
                namespace.index.keys().map(|key| key.len()).sum::<usize>(),
                namespace.key_bytes,
                "key bytes"
            );
            let mut held: HashMap<usize, usize> = HashMap::new();
            if let Some(journal) = &namespace.journal {
                for before in journal.befores() {
                    *held.entry(before.chunk).or_default() += 1;
                }
            }
            for (id, chunk) in (namespace.first_chunk_id..).zip(&namespace.chunks) {
                assert_eq!(
                    chunk.held,
                    held.remove(&id).unwrap_or(0),
                    "chunk {id} holds"
                );
            }
            for (id, (_, count)) in &namespace.retired {
                assert_eq!(
                    *count,
                    held.remove(id).unwrap_or(0),
                    "retired chunk {id} holds"
                );
            }
            assert!(held.is_empty(), "every held chunk is live or retired");
        });
    }

    #[test]
    fn rejects_a_max_dead_ratio_that_is_not_a_positive_number() {
        for ratio in [0.0, -0.5, f64::NAN, f64::INFINITY] {
            let err = InMemoryBackend::try_new(TABLE, ratio)
                .expect_err("the ratio must be rejected")
                .to_string();
            assert!(
                err.contains("max_dead_ratio must be a positive number"),
                "{ratio}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn cleaning_keeps_contents_and_remaps_the_index() {
        let backend = backend(false).await;
        write(&backend, &[(1, "a"), (2, "b"), (3, "c")], &[]).await;
        // Each write leaves 2 dead rows, more than a quarter of the 3 live
        // ones, so every chunk holding a dead row is cleaned.
        write(&backend, &[(1, "a2"), (2, "b2")], &[]).await;
        write(&backend, &[(1, "a3"), (3, "c3")], &[]).await;

        inspect(&backend, |namespace| {
            assert_eq!(namespace.first_chunk_id, 3);
            assert_eq!(namespace.total_rows, 3);
        });
        assert_eq!(
            names(&backend, &[1, 2, 3], None).await,
            some(&["a3", "b2", "c3"])
        );
        // Key 2 was moved by the cleaner; the delete releases it at its new place.
        write(&backend, &[], &[2]).await;
        assert_eq!(
            names(&backend, &[1, 2, 3], None).await,
            [Some("a3".to_string()), None, Some("c3".to_string())]
        );
        assert_consistent(&backend);
    }

    #[tokio::test]
    async fn lookup_follows_cleaning() {
        let backend = backend(false).await;
        write(&backend, &[(1, "a"), (2, "b")], &[]).await;
        write(&backend, &[(1, "a2")], &[]).await;
        write(&backend, &[(1, "a3"), (2, "b2")], &[]).await;
        inspect(&backend, |namespace| {
            assert_eq!(namespace.first_chunk_id, 3)
        });
        assert_eq!(names(&backend, &[2, 1], None).await, some(&["b2", "a3"]));
    }

    #[tokio::test]
    async fn cleaning_keeps_dead_rows_within_the_ratio() {
        const KEYS: i64 = 4096;
        const BATCH: i64 = 512;
        const UPDATE_BATCHES: i64 = 64;
        // Coprime with KEYS, so updates sweep the keys in a scattered order.
        const STRIDE: i64 = 2053;
        let backend = backend(false).await;
        for start in (0..KEYS).step_by(BATCH as usize) {
            let inserts: Vec<(i64, &str)> = (start..start + BATCH).map(|id| (id, "a")).collect();
            write(&backend, &inserts, &[]).await;
        }
        for round in 0..UPDATE_BATCHES {
            let updates: Vec<(i64, &str)> = (0..BATCH)
                .map(|i| (((round * BATCH + i) * STRIDE) % KEYS, "b"))
                .collect();
            write(&backend, &updates, &[]).await;
            inspect(&backend, |namespace| {
                let live = namespace.index.len();
                let dead = namespace.total_rows - live;
                assert!(
                    dead as f64 <= MAX_DEAD_RATIO * live as f64 + BATCH as f64,
                    "round {round}: {dead} dead rows for {live} live ones"
                );
            });
        }
    }

    #[tokio::test]
    async fn hot_key_updates_drop_dead_chunks() {
        const UPDATES: usize = 1000;
        let backend = backend(false).await;
        for _ in 0..UPDATES {
            write(&backend, &[(1, "a")], &[]).await;
            inspect(&backend, |namespace| {
                assert_eq!((namespace.chunks.len(), namespace.total_rows), (1, 1));
            });
        }
    }

    #[tokio::test]
    async fn cleaning_resumes_mid_chunk() {
        const KEYS: i64 = 3000;
        const UPDATE_BATCH: i64 = 100;
        // 800 dead rows exceed a quarter of the 3000 live ones only after the
        // last batch, whose cleaning budget is MIN_CLEANING_ROWS.
        const UPDATE_BATCHES: i64 = 8;
        let backend = backend(false).await;
        let names_by_id: Vec<String> = (0..KEYS).map(|id| format!("v{id}")).collect();
        let inserts: Vec<(i64, &str)> = (0..KEYS)
            .map(|id| (id, names_by_id[id as usize].as_str()))
            .collect();
        write(&backend, &inserts, &[]).await;
        for start in (0..UPDATE_BATCH * UPDATE_BATCHES).step_by(UPDATE_BATCH as usize) {
            let updates: Vec<(i64, &str)> =
                (start..start + UPDATE_BATCH).map(|id| (id, "u")).collect();
            write(&backend, &updates, &[]).await;
        }

        inspect(&backend, |namespace| {
            assert_eq!(
                namespace.first_chunk_id, 0,
                "the insert chunk is partly cleaned"
            );
            assert_eq!(namespace.cleaning_cursor, MIN_CLEANING_ROWS);
        });
        // 900 was moved, 2900 is past the cursor, 5 was updated.
        assert_eq!(
            names(&backend, &[900, 2900, 5], None).await,
            some(&["v900", "v2900", "u"])
        );
        write(&backend, &[], &[900, 2900]).await;
        assert_eq!(names(&backend, &[900, 2900], None).await, [None, None]);
        assert_consistent(&backend);
    }

    #[tokio::test]
    async fn the_journal_holds_dropped_chunks_until_trimmed() {
        let backend = backend(true).await;
        let first = write(&backend, &[(1, "a"), (2, "b"), (3, "c")], &[]).await;
        let second = write(&backend, &[(1, "a2"), (2, "b2")], &[]).await;
        inspect(&backend, |namespace| {
            assert!(
                namespace.retired_bytes > 0,
                "the cleaner dropped the first chunk, which a read at the first write needs"
            );
        });
        assert_eq!(
            names(&backend, &[1, 2, 3], Some(first)).await,
            some(&["a", "b", "c"])
        );
        assert_consistent(&backend);

        backend.finalize(second, true).await.unwrap();

        inspect(&backend, |namespace| {
            assert_eq!(namespace.retired_bytes, 0);
            assert_eq!(namespace.journal.as_ref().unwrap().count(), 0);
        });
        assert_eq!(
            names(&backend, &[1, 2, 3], Some(second)).await,
            some(&["a2", "b2", "c"])
        );
        assert_consistent(&backend);
    }

    #[tokio::test]
    async fn a_retired_chunk_stays_until_its_last_entry_is_trimmed() {
        const KEYS: i64 = 10;
        let backend = backend(true).await;
        let inserts: Vec<(i64, &str)> = (1..=KEYS).map(|id| (id, "old")).collect();
        write(&backend, &inserts, &[]).await;
        // Within the dead-row ratio, so the first chunk stays live.
        let second = write(&backend, &[(1, "new")], &[]).await;
        let updates: Vec<(i64, &str)> = (2..=KEYS).map(|id| (id, "new")).collect();
        let third = write(&backend, &updates, &[]).await;
        inspect(&backend, |namespace| {
            assert!(
                namespace.first_chunk_id > 0,
                "the cleaner dropped the first chunk, held by the second and third writes' entries"
            );
        });

        backend.finalize(second, true).await.unwrap();
        inspect(&backend, |namespace| assert!(namespace.retired_bytes > 0));
        assert_eq!(
            names(&backend, &[1, 2], Some(second)).await,
            some(&["new", "old"])
        );

        backend.finalize(third, true).await.unwrap();
        inspect(&backend, |namespace| assert_eq!(namespace.retired_bytes, 0));
        assert_consistent(&backend);
    }

    #[tokio::test]
    async fn a_rolled_back_transaction_leaves_every_counter_as_it_was() {
        let backend = backend(true).await;
        write(&backend, &[(1, "a"), (2, "b"), (3, "c")], &[]).await;
        write(&backend, &[(1, "a2")], &[3]).await;
        let mut transaction = backend.begin().await.unwrap();
        transaction
            .write(
                NAMESPACE,
                &rows(&[(1, "x", Some(1)), (4, "d", None)]),
                &keys(&[2]),
            )
            .await
            .unwrap();
        transaction
            .write(
                NAMESPACE,
                &rows(&[(2, "y", None), (3, "z", None)]),
                &keys(&[1, 4]),
            )
            .await
            .unwrap();
        transaction
            .evict_below(NAMESPACE, "ts", &ScalarValue::Int64(Some(0)), false, 10)
            .await
            .unwrap();
        drop(transaction);

        assert_consistent(&backend);
        assert_eq!(
            names(&backend, &[1, 2, 3, 4], None).await,
            [Some("a2".to_string()), Some("b".to_string()), None, None]
        );
        let mark = write(&backend, &[(3, "c2")], &[]).await;
        assert_eq!(
            names(&backend, &[1, 2, 3], Some(mark)).await,
            some(&["a2", "b", "c2"])
        );
        assert_consistent(&backend);
    }

    #[tokio::test]
    async fn eviction_skips_the_chunks_wholly_above_the_bound() {
        // High enough that no chunk is cleaned.
        const NO_CLEANING_RATIO: f64 = 100.0;
        let backend = backend_cleaning_at(false, NO_CLEANING_RATIO).await;
        // Chunks 0 to 3: above, straddling, below, above but with a null.
        for rows_of_chunk in [
            rows(&[(1, "a", Some(10)), (2, "b", Some(20))]),
            rows(&[(3, "c", Some(1)), (4, "d", Some(20))]),
            rows(&[(5, "e", Some(1))]),
            rows(&[(6, "f", Some(20)), (7, "g", None)]),
        ] {
            let mut transaction = backend.begin().await.unwrap();
            transaction
                .write(NAMESPACE, &rows_of_chunk, &keys(&[]))
                .await
                .unwrap();
            transaction.commit().await.unwrap();
        }
        let bound = ScalarValue::Int64(Some(5));
        let chunks_below = |backend: &InMemoryBackend| {
            inspect(backend, |namespace| {
                namespace.chunks_below(2, &bound, false)
            })
        };
        assert_eq!(chunks_below(&backend), [1, 2, 3]);

        let mut transaction = backend.begin().await.unwrap();
        let evicted = transaction
            .evict_below(NAMESPACE, "ts", &bound, false, 10)
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let mut evicted_ids = evicted
            .column(0)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .values()
            .to_vec();
        evicted_ids.sort();
        assert_eq!(evicted_ids, [3, 5, 7]);
        assert_eq!(
            chunks_below(&backend),
            [1, 3],
            "a chunk without live rows isn't evaluated, whatever its statistics"
        );
    }

    #[tokio::test]
    async fn cleaned_chunks_get_statistics() {
        let backend = backend(false).await;
        let mut transaction = backend.begin().await.unwrap();
        transaction
            .write(
                NAMESPACE,
                &rows(&[
                    (1, "a", Some(1)),
                    (2, "b", Some(2)),
                    (3, "c", Some(3)),
                    (4, "d", Some(4)),
                ]),
                &keys(&[]),
            )
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        // Dead rows exceed the ratio, so chunk 0's live rows move to chunk 2.
        write(&backend, &[(1, "a"), (2, "b")], &[]).await;

        inspect(&backend, |namespace| {
            assert_eq!((namespace.first_chunk_id, namespace.chunks.len()), (1, 2));
            for chunk in &namespace.chunks {
                assert_eq!(
                    chunk.statistics.as_ref(),
                    Some(&ColumnStatistics::of(chunk.batch.column(2)).unwrap())
                );
            }
            assert_eq!(
                namespace.chunks[1].statistics.as_ref().unwrap().min,
                ScalarValue::Int64(Some(3))
            );
        });
    }

    #[test]
    fn index_entries_take_24_bytes() {
        const INDEX_ENTRY_BYTES: usize = 24;
        const CHANGE_LINK_BYTES: usize = 8;
        assert_eq!(size_of::<Option<ChangeRef>>(), CHANGE_LINK_BYTES);
        assert_eq!(size_of::<IndexEntry>(), INDEX_ENTRY_BYTES);
    }
}
