//! Read-through cache over the last committed rows. Uncommitted keys,
//! deletions included, always shadow the cold storage.
use super::budget::Budget;
use super::checkpoint::Uncommitted;
use super::page::{PAGE_ROWS, decode, hash_keys};
use super::range::{encode_range, position_of};
use super::*;
use arrow::array::BooleanArray;
use arrow::compute::filter_record_batch;
use datafusion::parquet::bloom_filter::Sbbf;
use hashlink::LinkedHashSet;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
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
    /// Each row's key hash, and its [`SavedRow::json`].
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

    /// The first `limit` rows between `after` and `end`, both excluded, in the
    /// order of their [`SavedRow::range`], then key hash. Fewer only at `end`.
    /// Rows without a range value don't count.
    ///
    /// This is how the rows that left a window are found, on every pass, so it
    /// needs an index. `None` without one: every pass then scans all rows.
    async fn scan_range(
        &self,
        _namespace: &str,
        _after: &RangePosition,
        _end: &RangePosition,
        _limit: usize,
    ) -> Result<Option<ColdRows>> {
        Ok(None)
    }
}

pub(super) struct Cold {
    pub(super) storage: Arc<dyn ColdStorage>,
    pub(super) budget: Arc<Budget>,
    /// The table was in use when the budget wanted to evict its rows.
    pub(super) missed_eviction: AtomicBool,
}

pub(super) struct RowCache {
    cold: Arc<Cold>,
    /// Resident keys, least recently used first.
    recent: LinkedHashSet<Box<[u8]>>,
    /// Rows only cold storage has.
    cold_rows: u64,
    /// No cold row is null or below this value of the range column, or at it
    /// if true, apart from rows that changed since the last checkpoint. Expiry
    /// raises it, and an older row that becomes cold lowers it.
    expired: Option<(ScalarValue, bool)>,
    pub(super) last_used: Instant,
    /// Bytes this namespace holds, as the budget knows it.
    pub(super) accounted: usize,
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
        cold.budget.namespaces.fetch_add(1, Relaxed);
        Self {
            cold,
            last_used: Instant::now(),
            accounted: 0,
            filter: Sbbf::new_with_num_of_bytes(filter_bytes),
            filter_bytes,
            recent: Default::default(),
            cold_rows: 0,
            expired: None,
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
        self.cold.budget.namespaces.fetch_sub(1, Relaxed);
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
        let Some((expired, included)) = &cache.expired else {
            return true;
        };
        match expired.partial_cmp(bound) {
            Some(Ordering::Greater) => false,
            Some(Ordering::Equal) => inclusive && !included,
            _ => true,
        }
    }

    /// Adds `rows`, just read from cold storage, whose encoded keys are `keys`.
    fn admit(
        &mut self,
        rows: RecordBatch,
        keys: &Rows,
        mut undo: Option<&mut NamespaceUndo>,
    ) -> Result<()> {
        let chunk = self.next_chunk_id();
        let count = rows.num_rows();
        let cache = self.cache.as_mut().expect("cache enabled");
        cache.cold_rows = cache.cold_rows.checked_sub(count as u64).ok_or_else(|| {
            streamling_err!(
                "cold storage has more rows of namespace '{}' than were saved",
                self.spec.name
            )
        })?;
        self.push_chunk(rows, count)?;
        let cache = self.cache.as_mut().expect("cache enabled");
        for (row, key) in keys.iter().enumerate() {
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
        Ok(())
    }

    /// The keys of which only cold storage knows whether there is a row: neither
    /// resident nor changed since the last checkpoint.
    pub(super) fn unloaded<'k>(
        &self,
        keys: &'k Rows,
        uncommitted: Option<&Uncommitted>,
    ) -> impl Iterator<Item = &'k [u8]> {
        let dirty = uncommitted.and_then(|u| u.keys(&self.spec.name));
        let cold = self.has_cold_rows();
        keys.iter().map(|key| key.data()).filter(move |&key| {
            cold && !self.index.contains_key(key) && !dirty.is_some_and(|d| d.contains(key))
        })
    }

    /// Fetches the [`unloaded`](Self::unloaded) keys.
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
        let storage = Arc::clone(&cache.cold.storage);
        let missing: HashSet<&[u8]> = self
            .unloaded(keys, Some(uncommitted))
            .filter(|&key| !undo.as_ref().is_some_and(|u| u.index.contains_key(key)))
            .collect();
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
            self.admit(batch, &encoded, undo.as_deref_mut())?;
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
        let chunk = &self.chunks[entry.location.chunk - self.first_chunk_id];
        if let Some((bound, inclusive)) = &cache.expired
            && let Some(column) = self.range_index
            && chunk
                .statistics
                .as_ref()
                .is_none_or(|stats| stats.may_hold_below(bound, *inclusive))
        {
            match ScalarValue::try_from_array(chunk.batch.column(column), entry.location.row) {
                Ok(value) if value.is_null() => cache.expired = None,
                Ok(value) if may_be_below(&value, bound, *inclusive) => {
                    cache.expired = Some((value, false));
                }
                Ok(_) => {}
                Err(_) => cache.expired = None,
            }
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

    /// Deletes and returns up to `limit` of the rows only cold storage has whose
    /// `column` is null or below `bound`, or at it when `inclusive`. Each is
    /// read once, and stays in the transaction until it ends.
    pub(super) async fn evict_cold(
        &mut self,
        name: &str,
        column: &str,
        bound: &ScalarValue,
        inclusive: bool,
        limit: usize,
    ) -> Result<Vec<RowLocation>> {
        let ns = &self.store.namespaces[name];
        let schema = Arc::clone(&ns.spec.schema);
        let is_range = ns.spec.range_column.as_deref() == Some(column);
        let column = schema.index_of(column)?;
        let mut evicted = Vec::new();
        while evicted.len() < limit {
            let size = (limit - evicted.len()).min(PAGE_ROWS);
            let ns = &self.store.namespaces[name];
            let cache = ns.cache.as_ref().expect("cache enabled");
            let resumed = self.undo.get(name).and_then(|undo| undo.expiry.as_ref());
            let storage = &cache.cold.storage;

            let mut by_range = None;
            if is_range && let Some(end) = position_of(bound, inclusive)? {
                let after = match (resumed, &cache.expired) {
                    (Some(ColdPosition::Range(after)), _) => after.clone(),
                    (_, Some((expired, included))) => {
                        position_of(expired, *included)?.unwrap_or_default()
                    }
                    _ => RangePosition::default(),
                };
                by_range = storage.scan_range(name, &after, &end, size).await?;
            }
            let is_indexed = by_range.is_some();
            let cutoff = (column, bound.clone(), inclusive);
            let rows = match (by_range, resumed) {
                (Some(rows), _) => rows,
                (None, Some(ColdPosition::Key(after, of))) if *of == cutoff => {
                    storage.scan(name, Some(after), size).await?
                }
                (None, _) => storage.scan(name, None, size).await?,
            };

            let (batch, keys) = ns.decode_cold(&self.table, self.uncommitted().epoch, &rows)?;
            let values = batch.column(column);
            let scalar = Scalar::new(bound.to_array()?);
            let outside = is_outside(values, &scalar, inclusive)?;
            let expired = arrow::compute::and(&outside, &self.only_cold(name, &keys))?;
            let position = match rows.rows.last() {
                Some((hash, _)) if is_indexed => {
                    let last = values.slice(values.len() - 1, 1);
                    let range = encode_range(&last)?.and_then(|mut range| range.pop());
                    Some(ColdPosition::Range(RangePosition {
                        range: range.unwrap_or_default(),
                        key: hash.to_vec(),
                    }))
                }
                Some((hash, _)) => Some(ColdPosition::Key(*hash, cutoff)),
                None => None,
            };
            let finished = rows.rows.len() < size;
            let expired = filter_record_batch(&batch, &expired)?;

            let version = self.version;
            let (ns, undo) = self.namespace(name)?;
            if expired.num_rows() > 0 {
                let keys = ns
                    .converter
                    .convert_columns(&ns.stored_keys(&expired))
                    .streamling_context("failed to encode the stored keys")?;
                ns.admit(expired, &keys, Some(&mut *undo))?;
                for key in keys.iter() {
                    evicted.extend(Self::remove(version, ns, undo, key.as_ref()));
                }
            }
            if finished {
                undo.expiry = None;
                if is_range {
                    let cache = ns.cache.as_mut().expect("cache enabled");
                    cache.expired = Some((bound.clone(), inclusive));
                }
                break;
            }
            if position.is_some() {
                undo.expiry = position;
            }
        }
        Ok(evicted)
    }

    fn uncommitted(&self) -> &Uncommitted {
        self.store.uncommitted.as_ref().expect("cache enabled")
    }

    /// Which of `keys` have a row in cold storage that nothing in memory
    /// shadows.
    fn only_cold(&self, name: &str, keys: &Rows) -> BooleanArray {
        let ns = &self.store.namespaces[name];
        let dirty = self.uncommitted().keys(name);
        let undo = self.undo.get(name);
        let only_cold = |key: &[u8]| {
            !ns.index.contains_key(key)
                && !dirty.is_some_and(|d| d.contains(key))
                && !undo.is_some_and(|u| u.index.contains_key(key))
        };
        keys.iter().map(|key| Some(only_cold(key.data()))).collect()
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
        let size = limit.min(PAGE_ROWS);
        loop {
            let rows = cache.cold.storage.scan(name, after.as_ref(), size).await?;
            let (batch, keys) = ns.decode_cold(&self.table, self.uncommitted().epoch, &rows)?;
            let keep = self.only_cold(name, &keys);
            let last = rows.rows.last().map(|(hash, _)| *hash);
            let next = last.filter(|_| rows.rows.len() == size);
            if keep.has_true() || next.is_none() {
                let page = filter_record_batch(&batch, &keep)?;
                return Ok((page, next.map(|hash| ScanCursor(hash.to_vec()))));
            }
            after = next;
        }
    }
}
