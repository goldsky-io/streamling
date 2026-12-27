use super::*;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;
use tokio::sync::Notify;

/// A memory target shared by several [`EvictingTable`]s. Committed rows are
/// evicted to stay under it. Uncommitted rows, untrimmed history and transient
/// allocations can push usage above it.
pub struct Budget {
    limit: usize,
    used: AtomicUsize,
    /// Usage that starts an eviction. The limit, or a step above what an
    /// eviction had to leave, so uncommitted rows aren't gone through on every
    /// access.
    evict_above: AtomicUsize,
    tables: parking_lot::Mutex<Vec<Table>>,
    /// How many namespaces share the budget.
    pub(super) namespaces: AtomicUsize,
    /// A checkpoint was requested and hasn't committed.
    pending: AtomicBool,
    pressure: Notify,
}

struct Table {
    store: Weak<RwLock<Store>>,
    cold: Weak<Cold>,
}

impl Budget {
    /// `limit` in bytes defaults to a quarter of the smaller of the host's
    /// memory and the container's limit. `NonZeroUsize::MAX` never evicts.
    pub fn new(limit: Option<NonZeroUsize>) -> Arc<Self> {
        let limit = limit.map_or_else(default_budget, NonZeroUsize::get);
        tracing::info!(memory_budget_bytes = limit, "Shared table memory target");
        Arc::new(Self {
            limit,
            used: AtomicUsize::new(0),
            evict_above: AtomicUsize::new(limit),
            tables: Default::default(),
            namespaces: AtomicUsize::new(0),
            pending: AtomicBool::new(false),
            pressure: Notify::new(),
        })
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Bytes the tables hold.
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    /// Whether the tables are far from an eviction, so that it doesn't matter
    /// yet which rows were read last.
    pub(super) fn is_roomy(&self) -> bool {
        self.used() <= self.limit / 2
    }

    pub(super) fn register(&self, store: &Arc<RwLock<Store>>, cold: &Arc<Cold>) {
        self.tables.lock().push(Table {
            store: Arc::downgrade(store),
            cold: Arc::downgrade(cold),
        });
    }

    pub(super) fn account(&self, previous: usize, current: usize) {
        if current > previous {
            self.used.fetch_add(current - previous, Ordering::Relaxed);
        } else if previous > current {
            self.used.fetch_sub(previous - current, Ordering::Relaxed);
        }
    }

    /// Resolves once per checkpoint interval, when only a commit can bring the
    /// tables back under the target. Serve
    /// [`TableBackendPlugin::checkpoint_wanted`](crate::api::table::TableBackendPlugin::checkpoint_wanted)
    /// with it.
    pub async fn pressure(&self) {
        loop {
            self.pressure.notified().await;
            if self.pending.load(Ordering::Acquire) {
                return;
            }
        }
    }

    /// Evicts what the last commit made evictable. Call it after the tables are
    /// unlocked.
    pub fn committed(&self) -> Result<()> {
        self.pending.store(false, Ordering::Release);
        self.evict_above.store(self.limit, Ordering::Relaxed);
        self.reclaim(false)
    }

    /// Evicts committed rows while over the target, and asks for a checkpoint if
    /// that isn't enough and `changed`. Runs after the caller unlocked its
    /// store.
    pub(super) fn reclaim(&self, changed: bool) -> Result<()> {
        if self.used() > self.evict_above.load(Ordering::Relaxed) {
            self.evict()?;
        }
        let used = self.used();
        if changed && used > self.limit && !self.pending.swap(true, Ordering::AcqRel) {
            tracing::info!(
                resident_bytes = used,
                memory_budget_bytes = self.limit,
                "Table state needs a checkpoint"
            );
            self.pressure.notify_one();
        }
        Ok(())
    }

    /// Doesn't wait for a table in use: that one evicts its own rows before its
    /// exclusive lock is released, in [`Self::evict_missed`]. If it is only
    /// read, its next exclusive user does.
    fn evict(&self) -> Result<()> {
        let tables = self.tables.lock();
        let mut stores = Vec::new();
        for table in tables.iter() {
            let (Some(store), Some(cold)) = (table.store.upgrade(), table.cold.upgrade()) else {
                continue;
            };
            match store.try_write_owned() {
                Ok(mut store) => {
                    if self.above_share(&mut store).next().is_some() {
                        stores.push(store);
                    }
                }
                Err(_) => cold.missed_eviction.store(true, Ordering::Relaxed),
            }
        }
        self.trim(stores.iter_mut().map(|store| &mut **store))
    }

    /// Call it with a changed or read `store` before unlocking it.
    pub(super) fn evict_missed(&self, cold: &Cold, store: &mut Store) -> Result<()> {
        if cold.missed_eviction.swap(false, Ordering::Relaxed) && self.used() > self.limit {
            self.trim([store])?;
        }
        Ok(())
    }

    /// What an eviction goes down to. The headroom avoids a compaction on every
    /// subsequent insert.
    fn target(&self) -> usize {
        self.limit - self.limit / 10
    }

    /// The namespaces of `store` with more than an equal share of the target,
    /// and how much more. Only they give up rows, so a small table stays in
    /// memory next to a large one, and together they always hold what is over
    /// the target.
    fn above_share<'a>(
        &self,
        store: &'a mut Store,
    ) -> impl Iterator<Item = (Instant, usize, &'a mut Namespace, Option<&'a Uncommitted>)> {
        let share = self.target() / self.namespaces.load(Ordering::Relaxed).max(1);
        let uncommitted = store.uncommitted.as_ref();
        store.namespaces.values_mut().filter_map(move |namespace| {
            let cache = namespace.cache.as_ref()?;
            let excess = cache.accounted.checked_sub(share).filter(|&e| e > 0)?;
            Some((cache.last_used, excess, namespace, uncommitted))
        })
    }

    /// Evicts from the least recently used namespaces first.
    fn trim<'a>(&self, stores: impl IntoIterator<Item = &'a mut Store>) -> Result<()> {
        let stores = stores.into_iter();
        let mut namespaces: Vec<_> = stores.flat_map(|store| self.above_share(store)).collect();
        namespaces.sort_unstable_by_key(|(last_used, ..)| *last_used);
        for (_, excess, namespace, uncommitted) in namespaces {
            let over = self.used().saturating_sub(self.target());
            if over == 0 {
                break;
            }
            namespace.trim_cache(over.min(excess), uncommitted)?;
        }
        let used = self.used();
        let next = if used > self.limit {
            used.saturating_add(self.limit / 10)
        } else {
            self.limit
        };
        self.evict_above.store(next, Ordering::Relaxed);
        Ok(())
    }
}

fn default_budget() -> usize {
    let host = std::fs::read_to_string("/proc/meminfo").ok().and_then(|s| {
        s.lines().find_map(|line| {
            line.strip_prefix("MemTotal:")?
                .split_whitespace()
                .next()?
                .parse::<usize>()
                .ok()?
                .checked_mul(1024)
        })
    });
    let groups = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let ceiling = memory_ceiling(Path::new("/sys/fs/cgroup"), &groups, host);
    (ceiling.unwrap_or(1024 * 1024 * 1024) / 4).max(1)
}

// Container runtimes may expose the limit at the mount root or on a parent
// of the process's own cgroup. Unlimited and malformed values are skipped.
fn memory_ceiling(root: &Path, groups: &str, mut limit: Option<usize>) -> Option<usize> {
    for line in groups.lines() {
        let mut parts = line.splitn(3, ':');
        let (Some(_), Some(controllers), Some(path)) = (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let (base, file) = if controllers.is_empty() {
            (root.to_owned(), "memory.max")
        } else if controllers.split(',').any(|c| c == "memory") {
            (root.join("memory"), "memory.limit_in_bytes")
        } else {
            continue;
        };
        let dir = base.join(path.trim_start_matches('/'));
        for parent in dir.ancestors().take_while(|p| p.starts_with(&base)) {
            if let Ok(value) = std::fs::read_to_string(parent.join(file))
                && let Ok(bytes) = value.trim().parse::<usize>()
                && bytes > 0
            {
                limit = Some(limit.map_or(bytes, |old| old.min(bytes)));
            }
        }
    }
    limit
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn respects_container_and_parent_limits() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("parent/task")).unwrap();
        std::fs::write(root.join("parent/memory.max"), "8000").unwrap();
        std::fs::write(root.join("parent/task/memory.max"), "max").unwrap();
        assert_eq!(
            memory_ceiling(root, "0::/parent/task", Some(32000)),
            Some(8000)
        );
        assert_eq!(
            memory_ceiling(root, "0::/parent/task", Some(2000)),
            Some(2000)
        );
        std::fs::create_dir(root.join("memory")).unwrap();
        std::fs::write(root.join("memory/memory.limit_in_bytes"), "4000").unwrap();
        assert_eq!(memory_ceiling(root, "5:memory:/unknown", None), Some(4000));
        assert_eq!(memory_ceiling(root, "", None), None);
    }
}
