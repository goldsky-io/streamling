//! Read-through cache over the last committed rows. Uncommitted keys,
//! deletions included, always shadow the cold storage.
use super::budget::Budget;
use super::checkpoint::Uncommitted;
use super::page::{PAGE_ROWS, decode, hash_keys};
use super::*;
use datafusion::parquet::bloom_filter::Sbbf;
use hashlink::LinkedHashSet;
use std::collections::HashSet;
use std::time::Instant;

/// Identifies a row in cold storage: the SHA-256 of its key as JSON, which is
/// the same in every process.
pub type KeyHash = [u8; 32];

/// Saved rows, read from one snapshot.
#[derive(Clone, Debug)]
pub struct ColdRows {
    /// The epoch the snapshot was committed at, also when `rows` is empty. A
    /// read of another epoch than the table's fails.
    pub epoch: u64,
    /// Each row's key hash, and the row as [`Changes`] encoded it.
    pub rows: Vec<(KeyHash, Vec<u8>)>,
}

/// The committed rows of one table. Reads see the last committed epoch, never
/// what is only staged.
#[async_trait]
pub trait ColdStorage: Send + Sync {
    /// The rows of `keys`, in any order. A key without a row is left out.
    async fn fetch(&self, namespace: &str, keys: &[KeyHash]) -> Result<ColdRows>;

    /// The first `limit` rows after `after`, or from the start without one, in
    /// key hash order. Fewer only at the end.
    async fn scan(
        &self,
        namespace: &str,
        after: Option<&KeyHash>,
        limit: usize,
    ) -> Result<ColdRows>;
}

pub(super) struct Cold {
    pub(super) storage: Arc<dyn ColdStorage>,
    pub(super) budget: Arc<Budget>,
}

pub(super) struct RowCache {
    cold: Arc<Cold>,
    /// Resident keys, least recently used first.
    recent: LinkedHashSet<Box<[u8]>>,
    /// Rows only cold storage has.
    cold_rows: u64,
    /// A complete expiration pass proves no cold row matches this cutoff.
    /// Moving a potentially older row to cold storage invalidates the proof.
    checked: Option<(ScalarValue, bool)>,
    pub(super) last_used: Instant,
    accounted: usize,
    /// The keys cold storage may have.
    filter: Sbbf,
    filter_bytes: usize,
}

impl RowCache {
    pub(super) fn new(cold: Arc<Cold>) -> Self {
        // A fixed-size filter stays bounded as cardinality grows. Saturation
        // increases cold reads, never changes the result of a lookup.
        let filter_bytes = (cold.budget.limit() / 256)
            .clamp(32, 2 * 1024 * 1024)
            .next_power_of_two();
        Self {
            cold,
            last_used: Instant::now(),
            accounted: 0,
            filter: Sbbf::new_with_num_of_bytes(filter_bytes),
            filter_bytes,
            recent: Default::default(),
            cold_rows: 0,
            checked: None,
        }
    }

    pub(super) fn remember(&mut self, hash: &KeyHash) {
        self.filter.insert(hash.as_slice());
    }

    pub(super) fn restore(&mut self, hash: &KeyHash) {
        self.remember(hash);
        self.cold_rows += 1;
    }

    pub(super) fn cold_rows(&self) -> u64 {
        self.cold_rows
    }

    pub(super) fn accessed(&mut self) {
        self.last_used = Instant::now();
    }

    pub(super) fn touch(&mut self, key: &[u8]) {
        if !self.recent.to_back(key) {
            self.recent.insert(key.into());
        }
    }

    pub(super) fn forget(&mut self, key: &[u8]) {
        self.recent.remove(key);
    }
}

impl Drop for RowCache {
    fn drop(&mut self) {
        self.cold.budget.account(self.accounted, 0);
    }
}

impl Namespace {
    pub(super) fn has_cold_rows(&self) -> bool {
        self.cache.as_ref().is_some_and(|c| c.cold_rows > 0)
    }

    /// The rows cold storage returned, and their keys. Fails unless they are of
    /// `epoch`, the table's own, and each has the key it was saved under.
    fn decode_cold(&self, table: &str, epoch: u64, cold: &ColdRows) -> Result<(RecordBatch, Rows)> {
        if cold.epoch != epoch {
            streamling_bail!(
                "table '{}': cold storage is at epoch {}, not the table's {}",
                table,
                cold.epoch,
                epoch
            );
        }
        let batch = decode(
            &self.spec.schema,
            cold.rows.iter().map(|(_, row)| row.as_slice()),
        )?;
        let keys = self.encode_keys(table, &self.stored_keys(&batch))?;
        let hashes = hash_keys(table, self, keys.iter().map(|key| key.data()))?;
        if !cold.rows.iter().map(|(hash, _)| hash).eq(&hashes) {
            streamling_bail!(
                "table '{}': a cold row of namespace '{}' has another key than it was saved under",
                table,
                self.spec.name
            );
        }
        Ok((batch, keys))
    }

    pub(super) fn needs_cold_scan(
        &self,
        column: &str,
        bound: &ScalarValue,
        inclusive: bool,
    ) -> bool {
        let Some(cache) = &self.cache else {
            return false;
        };
        if cache.cold_rows == 0 {
            return false;
        }
        if self.spec.range_column.as_deref() != Some(column) {
            return true;
        }
        let Some((previous, included)) = &cache.checked else {
            return true;
        };
        match previous.partial_cmp(bound) {
            Some(Ordering::Greater) => false,
            Some(Ordering::Equal) => inclusive && !included,
            _ => true,
        }
    }

    /// Fetches the keys that are neither resident nor changed since the last
    /// checkpoint.
    pub(super) async fn load(
        &mut self,
        table: &str,
        keys: &Rows,
        uncommitted: Option<&Uncommitted>,
        mut undo: Option<&mut NamespaceUndo>,
    ) -> Result<()> {
        let (Some(cache), Some(uncommitted)) = (&mut self.cache, uncommitted) else {
            return Ok(());
        };
        cache.accessed();
        let dirty = uncommitted.keys(&self.spec.name);
        let mut missing = HashSet::new();
        for key in keys.iter() {
            let key = key.data();
            if !self.index.contains_key(key)
                && cache.cold_rows > 0
                && !dirty.is_some_and(|d| d.contains(key))
                && !undo.as_ref().is_some_and(|u| u.index.contains_key(key))
            {
                missing.insert(key);
            }
        }
        let storage = Arc::clone(&cache.cold.storage);
        let requests = missing.iter().copied().collect::<Vec<_>>();
        for page in requests.chunks(PAGE_ROWS) {
            let mut hashes = hash_keys(table, self, page.iter().copied())?;
            let cache = self.cache.as_ref().expect("cache enabled");
            hashes.retain(|hash| cache.filter.check(hash.as_slice()));
            if hashes.is_empty() {
                continue;
            }
            let rows = storage.fetch(&self.spec.name, &hashes).await?;
            let (batch, encoded) = self.decode_cold(table, uncommitted.epoch, &rows)?;
            if batch.num_rows() == 0 {
                continue;
            }
            let fetched: HashSet<&[u8]> = encoded.iter().map(|key| key.data()).collect();
            let count = batch.num_rows();
            let cold_rows = self.cache.as_ref().expect("cache enabled").cold_rows;
            if fetched.len() != count || !fetched.is_subset(&missing) || count as u64 > cold_rows {
                streamling_bail!(
                    "table '{}': cold storage returned other rows of namespace '{}' than requested",
                    table,
                    self.spec.name
                );
            }
            let chunk = self.next_chunk_id();
            self.push_chunk(batch, count)?;
            let cache = self.cache.as_mut().expect("cache enabled");
            cache.cold_rows -= count as u64;
            for (row, key) in encoded.iter().enumerate() {
                let key = key.data();
                let newest_change = self.journal.as_mut().and_then(|j| j.take_removed(key));
                self.index.insert(
                    key.into(),
                    IndexEntry {
                        location: RowLocation { chunk, row },
                        newest_change,
                    },
                );
                self.key_bytes += key.len();
                // Keep this page evictable if the next read is cancelled.
                cache.touch(key);
                if let Some(undo) = &mut undo {
                    undo.loaded.push(key.into());
                }
            }
        }
        // A page arrives in the storage's order. Recency follows the caller.
        let cache = self.cache.as_mut().expect("cache enabled");
        for key in keys.iter() {
            if self.index.contains_key(key.as_ref()) {
                cache.touch(key.as_ref());
            }
        }
        Ok(())
    }

    /// Removes only the resident copy. Journal references must remain reachable
    /// for older readers even when a newer checkpoint has replaced the row.
    pub(super) fn unload(&mut self, key: &[u8]) {
        let Some((key, entry)) = self.index.remove_entry(key) else {
            return;
        };
        self.release(entry.location);
        self.key_bytes -= key.len();
        let cache = self.cache.as_mut().expect("cache enabled");
        if let Some((bound, inclusive)) = &cache.checked
            && self.chunks[entry.location.chunk - self.first_chunk_id]
                .statistics
                .as_ref()
                .is_none_or(|stats| stats.may_hold_below(bound, *inclusive))
        {
            cache.checked = None;
        }
        cache.cold_rows += 1;
        cache.forget(&key);
        if let Some(journal) = &mut self.journal
            && let Some(change) = entry.newest_change
            && journal.active(change)
        {
            journal.set_removed(key, Some(change));
        }
    }

    /// Reports the namespace's memory to the budget. Arrow buffers include dead
    /// rows awaiting compaction. The index, LRU, dirty-key copies, journal
    /// entries and retired chunks count too.
    pub(super) fn account(&mut self, uncommitted: Option<&Uncommitted>) {
        let Some(cache) = &mut self.cache else { return };
        let dirty = uncommitted.and_then(|u| u.keys(&self.spec.name));
        let index = self.index.len() * (size_of::<IndexEntry>() + size_of::<Box<[u8]>>());
        let recent = cache.recent.len() * (size_of::<Box<[u8]>>() + 2 * size_of::<usize>());
        let journal = self.journal.as_ref().map_or(0, Journal::memory_bytes);
        let pending = dirty.map_or(0, |keys| {
            keys.len() * (size_of::<Box<[u8]>>() + self.key_bytes / self.index.len().max(1))
        });
        let bytes = self.chunk_bytes
            + self.retired_bytes
            + self.key_bytes * 2
            + index
            + recent
            + journal
            + pending
            + cache.filter_bytes;
        cache.cold.budget.account(cache.accounted, bytes);
        cache.accounted = bytes;
    }

    /// Evicts about `bytes` of committed rows. Uncommitted ones stay.
    pub(super) fn trim_cache(
        &mut self,
        mut bytes: usize,
        uncommitted: Option<&Uncommitted>,
    ) -> Result<()> {
        let Some(cache) = &self.cache else {
            return Ok(());
        };
        let dirty = uncommitted.and_then(|u| u.keys(&self.spec.name));
        let mut remaining = cache.recent.len();
        let mut evicted = 0;
        while remaining > 0 {
            let cache = self.cache.as_mut().expect("cache enabled");
            if bytes == 0 {
                break;
            }
            remaining -= 1;
            let key = cache.recent.pop_front().expect("nonempty LRU");
            if dirty.is_some_and(|d| d.contains(&key)) {
                cache.recent.insert(key);
                continue;
            }
            let Some(entry) = self.index.get(&key) else {
                continue;
            };
            let chunk = self.chunk(entry.location.chunk);
            let estimate =
                chunk.bytes / chunk.batch.num_rows() + key.len() * 2 + size_of::<IndexEntry>();
            self.unload(&key);
            bytes = bytes.saturating_sub(estimate);
            evicted += 1;
        }
        if evicted > 0 {
            self.clean_with_budget(0.0, self.total_rows)?;
            self.shrink_cache();
        }
        self.account(uncommitted);
        Ok(())
    }

    /// Releases allocations from an unusually large interval once it is durable.
    pub(super) fn shrink_cache(&mut self) {
        if self.index.capacity() > self.index.len().saturating_mul(4) {
            self.index.shrink_to_fit();
        }
        if let Some(cache) = &mut self.cache
            && cache.recent.capacity() > cache.recent.len().saturating_mul(4)
        {
            cache.recent.shrink_to_fit();
        }
    }
}

impl InMemoryTransaction {
    pub(super) async fn load(&mut self, name: &str, keys: &Rows) -> Result<()> {
        let Store {
            namespaces,
            uncommitted,
            ..
        } = &mut *self.store;
        let ns = namespaces
            .get_mut(name)
            .ok_or_else(|| streamling_err!("table '{}': no namespace '{}'", self.table, name))?;
        if ns.cache.is_none() {
            return Ok(());
        }
        let undo = self
            .undo
            .entry(name.into())
            .or_insert_with(|| NamespaceUndo::new(ns));
        ns.load(&self.table, keys, uncommitted.as_ref(), Some(undo))
            .await
    }

    /// Cold storage is ordered by key, so a range pass must visit all of it.
    /// Only the rows leaving the window are promoted into the transaction.
    pub(super) async fn evict_cached(
        &mut self,
        name: &str,
        column: &str,
        bound: &ScalarValue,
        inclusive: bool,
        limit: usize,
    ) -> Result<RecordBatch> {
        let ns = &self.store.namespaces[name];
        let indices = ns.key_indices.clone();
        let schema = ns.spec.schema.clone();
        let is_range = ns.spec.range_column.as_deref() == Some(column);
        let column = schema.index_of(column)?;
        let scalar = Scalar::new(bound.to_array()?);
        let mut cursor = None;
        let mut removed = Vec::new();
        let mut remaining = limit;
        while remaining > 0 {
            let (page, next) = self.scan(name, cursor, remaining.min(PAGE_ROWS)).await?;
            let values = page.column(column);
            let below = if inclusive {
                lt_eq(values, &scalar)?
            } else {
                lt(values, &scalar)?
            };
            let outside = or_kleene(&below, &is_null(values)?)?;
            if outside.has_true() {
                let deletes =
                    arrow::compute::filter_record_batch(&page.project(&indices)?, &outside)?;
                let rows = self
                    .write(name, &RecordBatch::new_empty(schema.clone()), &deletes)
                    .await?;
                remaining -= rows.num_rows();
                removed.push(rows);
            }
            if next.is_none() {
                // Every matching cold row was promoted by write(). If the
                // transaction rolls back, unload() checks its bounds again.
                if is_range {
                    self.store
                        .namespaces
                        .get_mut(name)
                        .expect("scanned namespace")
                        .cache
                        .as_mut()
                        .expect("cached namespace")
                        .checked = Some((bound.clone(), inclusive));
                }
                break;
            }
            cursor = next;
        }
        Ok(arrow::compute::concat_batches(&schema, &removed)?)
    }

    /// A page of the rows only cold storage has, after the key hash `after`.
    /// Rows the resident pass of the scan visited, or that changed since the
    /// last checkpoint, are skipped.
    pub(super) async fn scan_cold(
        &self,
        name: &str,
        mut after: Option<KeyHash>,
        limit: usize,
    ) -> Result<(RecordBatch, Option<ScanCursor>)> {
        let ns = &self.store.namespaces[name];
        let cache = ns.cache.as_ref().expect("cache enabled");
        let uncommitted = self.store.uncommitted.as_ref().expect("cache enabled");
        let dirty = uncommitted.keys(name);
        let undo = self.undo.get(name);
        let size = limit.min(PAGE_ROWS);
        loop {
            let rows = cache.cold.storage.scan(name, after.as_ref(), size).await?;
            let (batch, keys) = ns.decode_cold(&self.table, uncommitted.epoch, &rows)?;
            let keep = arrow::array::BooleanArray::from_iter(keys.iter().map(|k| {
                let key = k.data();
                Some(
                    !ns.index.contains_key(key)
                        && !dirty.is_some_and(|d| d.contains(key))
                        && !undo.is_some_and(|u| u.index.contains_key(key)),
                )
            }));
            let last = rows.rows.last().map(|(hash, _)| *hash);
            let next = last.filter(|_| rows.rows.len() == size);
            if keep.has_true() || next.is_none() {
                let page = arrow::compute::filter_record_batch(&batch, &keep)?;
                return Ok((page, next.map(|hash| ScanCursor(hash.to_vec()))));
            }
            after = next;
        }
    }
}
