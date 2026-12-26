//! Read-through cache over the coordinator's last committed rows. Dirty keys
//! (including deletions) always shadow Postgres until the decision is durable.
use super::budget::Budget;
use super::*;
use anyhow::{Context, ensure};
use datafusion::parquet::bloom_filter::Sbbf;
use hashlink::LinkedHashSet;
use std::time::Instant;

pub(in crate::table::in_memory) struct ColdStore {
    // Only the coordinator owns the writer session. A retained SQL plan
    // must not keep its advisory lock alive after the pipeline shuts down.
    pub(super) owner: std::sync::Weak<postgres::PipelineRecovery>,
    pub(super) app: String,
    pub(super) table: String,
    pub(in crate::table::in_memory) budget: Arc<Budget>,
}

pub(in crate::table::in_memory) struct RowCache {
    db: Arc<ColdStore>,
    recent: LinkedHashSet<Box<[u8]>>,
    cold: u64,
    // A complete expiration pass proves no cold row matches this cutoff.
    // Moving a potentially older row to cold storage invalidates the proof.
    checked: Option<(ScalarValue, bool)>,
    ready: bool,
    pub(super) last_used: Instant,
    accounted: usize,
    filter: Sbbf,
    filter_bytes: usize,
}

type Changes = HashSet<Box<[u8]>>;

impl RowCache {
    pub(in crate::table::in_memory) fn new(db: Arc<ColdStore>) -> Self {
        // A fixed-size filter stays bounded as cardinality grows. Saturation
        // increases database probes, never changes the result of a lookup.
        let filter_bytes = (db.budget.limit / 256)
            .clamp(32, 2 * 1024 * 1024)
            .next_power_of_two();
        Self {
            db,
            last_used: Instant::now(),
            accounted: 0,
            filter: Sbbf::new_with_num_of_bytes(filter_bytes),
            filter_bytes,
            recent: Default::default(),
            cold: 0,
            checked: None,
            ready: false,
        }
    }

    pub(super) fn remember(&mut self, hash: &[u8]) {
        self.filter.insert(hash);
    }

    pub(super) fn restored(&mut self, count: u64) {
        self.cold = count;
        self.ready = true;
    }

    pub(in crate::table::in_memory) fn cold_rows(&self) -> u64 {
        self.cold
    }

    pub(in crate::table::in_memory) fn accessed(&mut self) {
        self.last_used = Instant::now();
    }

    pub(in crate::table::in_memory) fn touch(&mut self, key: &[u8]) {
        if !self.recent.to_back(key) {
            self.recent.insert(key.into());
        }
    }

    pub(in crate::table::in_memory) fn forget(&mut self, key: &[u8]) {
        self.recent.remove(key);
    }
}

impl Drop for RowCache {
    fn drop(&mut self) {
        self.db.budget.account(self.accounted, 0);
    }
}

impl ColdStore {
    /// Reassemble fragments in index order. A scan continues after the last
    /// hash visited, so it can skip rows shadowed by the in-memory overlay.
    async fn fetch(
        &self,
        ns: &Namespace,
        hashes: Option<&[Vec<u8>]>,
        after: &[u8],
        limit: usize,
    ) -> anyhow::Result<(RecordBatch, Vec<u8>)> {
        let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "WITH page AS (SELECT key_hash, string_agg(payload, ''::bytea ORDER BY part) AS payload,
                    min(part)=0 AND count(*)=max(part)::bigint+1 AS complete
             FROM aggregate_checkpoint_rows WHERE app=",
        );
        query
            .push_bind(&self.app)
            .push(" AND tbl=")
            .push_bind(&self.table)
            .push(" AND ns=")
            .push_bind(&ns.spec.name);
        // Keep the indexed point lookup and the ordered scan separate so a
        // generic prepared plan can still seek straight to the requested keys.
        if let Some(hashes) = hashes {
            query
                .push(" AND key_hash = ANY(")
                .push_bind(hashes)
                .push(")");
        } else {
            query.push(" AND key_hash > ").push_bind(after);
        }
        query
            .push(" GROUP BY key_hash ORDER BY key_hash LIMIT ")
            .push_bind(i64::try_from(limit)?);
        // The head and page share a statement snapshot. Even an empty page
        // must fail closed if a replacement writer has advanced the head.
        let owner = self
            .owner
            .upgrade()
            .context("checkpoint coordinator stopped")?;
        query
            .push(
                ") SELECT h.epoch, p.key_hash, p.payload, p.complete
            FROM aggregate_checkpoint_head h LEFT JOIN page p ON true
            WHERE h.app=",
            )
            .push_bind(&self.app)
            .push(" ORDER BY p.key_hash");
        let rows = query
            .build_query_as::<(i64, Option<Vec<u8>>, Option<Vec<u8>>, Option<bool>)>()
            .fetch_all(&owner.readers)
            .await
            .context("read checkpoint cache misses")?;
        let epoch = owner.read_epoch.load(std::sync::atomic::Ordering::Acquire);
        ensure!(
            rows.first().is_some_and(|r| r.0 == epoch),
            "checkpoint head changed during cold read"
        );
        let records = rows
            .into_iter()
            .filter_map(|(_, key, payload, ok)| {
                key.map(|key| (key, payload.unwrap_or_default(), ok.unwrap_or(false)))
            })
            .collect::<Vec<_>>();
        if records.is_empty() {
            return Ok((RecordBatch::new_empty(ns.spec.schema.clone()), vec![]));
        }
        let mut bytes = Vec::new();
        for (_, payload, complete) in &records {
            ensure!(*complete, "missing checkpoint fragment in {}", ns.spec.name);
            bytes.extend_from_slice(payload);
            bytes.push(b'\n');
        }
        let batch = JsonToArrowConverter::try_new(ns.spec.schema.clone(), true, None, false)?
            .decode_ndjson(&bytes)?;
        ensure!(
            batch.num_rows() == records.len(),
            "invalid checkpoint row count"
        );
        let keys = ns.encode_keys(&self.table, &ns.stored_keys(&batch))?;
        let actual = page::hash_keys(ns, keys.iter().map(|key| key.data()))?;
        ensure!(
            records
                .iter()
                .zip(actual)
                .all(|((key, _, _), actual)| *key == actual),
            "checkpoint row key mismatch in {}",
            ns.spec.name
        );
        Ok((
            batch,
            records.last().context("empty checkpoint page")?.0.clone(),
        ))
    }
}

impl Namespace {
    pub(in crate::table::in_memory) fn has_cold_rows(&self) -> bool {
        self.cache.as_ref().is_some_and(|c| c.cold > 0)
    }

    pub(in crate::table::in_memory) fn needs_cold_scan(
        &self,
        column: &str,
        bound: &ScalarValue,
        inclusive: bool,
    ) -> bool {
        let Some(cache) = &self.cache else {
            return false;
        };
        if cache.cold == 0 {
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

    /// Fetch only nonresident keys untouched since the last checkpoint.
    pub(in crate::table::in_memory) async fn load(
        &mut self,
        keys: &Rows,
        dirty: Option<&Changes>,
        mut undo: Option<&mut NamespaceUndo>,
    ) -> Result<()> {
        let Some(cache) = &mut self.cache else {
            return Ok(());
        };
        cache.accessed();
        let mut missing = HashSet::new();
        for key in keys.iter() {
            let key = key.data();
            if !self.index.contains_key(key)
                && cache.cold > 0
                && !dirty.is_some_and(|d| d.contains(key))
                && !undo.as_ref().is_some_and(|u| u.index.contains_key(key))
            {
                missing.insert(key);
            }
        }
        let db = cache.db.clone();
        let requests = missing.iter().copied().collect::<Vec<_>>();
        for page in requests.chunks(page::PAGE_ROWS) {
            let mut hashes = page::hash_keys(self, page.iter().copied())?;
            let cache = self.cache.as_ref().expect("cache enabled");
            hashes.retain(|hash| cache.filter.check(hash.as_slice()));
            if hashes.is_empty() {
                continue;
            }
            let (batch, _) = db.fetch(self, Some(&hashes), &[], hashes.len()).await?;
            if batch.num_rows() == 0 {
                continue;
            }
            let encoded = self.encode_keys(&db.table, &self.stored_keys(&batch))?;
            if encoded.iter().any(|key| !missing.contains(key.as_ref())) {
                streamling_bail!("unexpected key in checkpoint response");
            }
            let chunk = self.next_chunk_id();
            let count = batch.num_rows();
            let cold = self.cache.as_ref().expect("cache enabled").cold;
            if count as u64 > cold {
                streamling_bail!("checkpoint row count changed during cache fill");
            }
            self.push_chunk(batch, count)?;
            let cache = self.cache.as_mut().expect("cache enabled");
            cache.cold -= count as u64;
            for (row, key) in encoded.iter().enumerate() {
                let key = key.as_ref();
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
        // A database page arrives in index order. Recency follows the caller.
        let cache = self.cache.as_mut().expect("cache enabled");
        for key in keys.iter() {
            if self.index.contains_key(key.as_ref()) {
                cache.touch(key.as_ref());
            }
        }
        Ok(())
    }

    /// Remove only the resident copy. Journal references must remain reachable
    /// for older readers even when a newer checkpoint has replaced the row.
    pub(in crate::table::in_memory) fn unload(&mut self, key: &[u8]) {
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
        cache.cold += 1;
        cache.forget(&key);
        if let Some(journal) = &mut self.journal
            && let Some(change) = entry.newest_change
            && journal.active(change)
        {
            journal.set_removed(key, Some(change));
        }
    }

    /// Arrow buffers include dead rows awaiting compaction. Count the index,
    /// LRU, dirty-key copies, pending journal entries and retired chunks too.
    pub(in crate::table::in_memory) fn account(&mut self, dirty: Option<&Changes>) {
        let Some(cache) = &mut self.cache else { return };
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
        cache.db.budget.account(cache.accounted, bytes);
        cache.accounted = bytes;
    }

    /// Reclaim only committed rows. Dirty rows remain pinned.
    pub(in crate::table::in_memory) fn trim_cache(
        &mut self,
        mut bytes: usize,
        dirty: Option<&Changes>,
    ) -> Result<()> {
        let Some(cache) = &self.cache else {
            return Ok(());
        };
        let mut remaining = if cache.ready { cache.recent.len() } else { 0 };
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
        self.account(dirty);
        Ok(())
    }

    pub(super) fn after_checkpoint(&mut self, dirty: Option<&Changes>) {
        if let Some(cache) = &mut self.cache {
            cache.ready = true;
        }
        self.account(dirty);
        self.shrink_cache();
    }

    fn shrink_cache(&mut self) {
        // Release allocations from an unusually large interval once it is durable.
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
    pub(in crate::table::in_memory) async fn load(
        &mut self,
        name: &str,
        keys: &Rows,
    ) -> Result<()> {
        let Store {
            namespaces,
            recovery,
            ..
        } = &mut *self.store;
        let ns = namespaces
            .get_mut(name)
            .ok_or_else(|| streamling_err!("unknown namespace '{}'", name))?;
        if ns.cache.is_none() {
            return Ok(());
        }
        let undo = self
            .undo
            .entry(name.into())
            .or_insert_with(|| NamespaceUndo::new(ns));
        ns.load(
            keys,
            recovery.as_ref().and_then(|r| r.keys(name)),
            Some(undo),
        )
        .await
    }

    /// The checkpoint index is by key, so a range pass must also visit cold
    /// pages. Only rows leaving the window are promoted into the transaction.
    pub(in crate::table::in_memory) async fn evict_cached(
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
            let (page, next) = self
                .scan(name, cursor, remaining.min(page::PAGE_ROWS))
                .await?;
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

    pub(in crate::table::in_memory) async fn scan_cold(
        &self,
        name: &str,
        mut after: Vec<u8>,
        limit: usize,
    ) -> Result<(RecordBatch, Option<ScanCursor>)> {
        let ns = &self.store.namespaces[name];
        let cache = ns.cache.as_ref().expect("cache enabled");
        let dirty = self.store.recovery.as_ref().and_then(|r| r.keys(name));
        let undo = self.undo.get(name);
        let size = limit.min(page::PAGE_ROWS);
        loop {
            let (batch, last) = cache.db.fetch(ns, None, &after, size).await?;
            let keys = ns.encode_keys(&self.table, &ns.stored_keys(&batch))?;
            let keep = arrow::array::BooleanArray::from_iter(keys.iter().map(|k| {
                let key = k.as_ref();
                Some(
                    !ns.index.contains_key(key)
                        && !dirty.is_some_and(|d| d.contains(key))
                        && !undo.is_some_and(|u| u.index.contains_key(key)),
                )
            }));
            let more = batch.num_rows() == size && size > 0;
            if keep.has_true() || !more {
                let page = arrow::compute::filter_record_batch(&batch, &keep)?;
                return Ok((page, more.then_some(ScanCursor(last))));
            }
            after = last;
        }
    }
}
