use super::*;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::Notify;

/// A memory target shared by several [`EvictingTable`]s. Committed rows are
/// evicted to stay under it. Uncommitted rows, untrimmed history and transient
/// allocations can push usage above it.
pub struct Budget {
    limit: usize,
    used: AtomicUsize,
    tables: parking_lot::Mutex<Vec<Weak<RwLock<Store>>>>,
    /// A checkpoint was requested and hasn't committed.
    pending: AtomicBool,
    pressure: Notify,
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
            tables: Default::default(),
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

    pub(super) fn register(&self, store: &Arc<RwLock<Store>>) {
        self.tables.lock().push(Arc::downgrade(store));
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
        self.reclaim(false)
    }

    /// Evicts committed rows while over the target, and asks for a checkpoint if
    /// that isn't enough and `changed`. Runs after the caller unlocked its
    /// store, and skips stores in use instead of waiting for them.
    pub(super) fn reclaim(&self, changed: bool) -> Result<()> {
        if self.used.load(Ordering::Relaxed) <= self.limit || self.pending.load(Ordering::Acquire) {
            return Ok(());
        }
        let tables = self.tables.lock();
        let mut stores: Vec<_> = tables
            .iter()
            .filter_map(Weak::upgrade)
            .filter_map(|store| store.try_write_owned().ok())
            .collect();
        let mut candidates = Vec::new();
        for store in &mut stores {
            let Store {
                namespaces,
                uncommitted,
                ..
            } = &mut **store;
            for ns in namespaces.values_mut() {
                if let Some(cache) = &ns.cache {
                    candidates.push((cache.last_used, ns, uncommitted.as_ref()));
                }
            }
        }
        candidates.sort_unstable_by_key(|c| c.0);
        // Leave headroom to avoid a compaction on every subsequent insert.
        let target = self.limit - self.limit / 10;
        for (_, ns, uncommitted) in candidates {
            let used = self.used.load(Ordering::Relaxed);
            if used <= target {
                break;
            }
            ns.trim_cache(used - target, uncommitted)?;
        }
        let used = self.used.load(Ordering::Relaxed);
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
