//! One working-set target across all tables owned by a checkpoint coordinator.
use super::*;
use std::path::Path;
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::Notify;

pub(in crate::table::in_memory) struct Budget {
    pub(super) limit: usize,
    used: AtomicUsize,
    tables: parking_lot::Mutex<Vec<Weak<InMemoryBackend>>>,
    pending: AtomicBool,
    pressure: Notify,
}

impl Budget {
    pub(super) fn new(limit: Option<std::num::NonZeroUsize>) -> Arc<Self> {
        let limit = limit.map_or_else(default_budget, std::num::NonZeroUsize::get);
        tracing::info!(memory_budget_bytes = limit, "Shared table memory target");
        Arc::new(Self {
            limit,
            used: AtomicUsize::new(0),
            tables: Default::default(),
            pending: AtomicBool::new(false),
            pressure: Notify::new(),
        })
    }

    pub(super) fn register(&self, table: &Arc<InMemoryBackend>) {
        self.tables.lock().push(Arc::downgrade(table));
    }

    pub(super) fn account(&self, previous: usize, current: usize) {
        if current > previous {
            self.used.fetch_add(current - previous, Ordering::Relaxed);
        } else if previous > current {
            self.used.fetch_sub(previous - current, Ordering::Relaxed);
        }
    }

    pub(super) async fn wait(&self) {
        loop {
            self.pressure.notified().await;
            if self.pending.load(Ordering::Acquire) {
                return;
            }
        }
    }

    pub(super) fn committed(&self) {
        self.pending.store(false, Ordering::Release);
    }

    /// Called after releasing the writer. Never wait for another transaction
    /// or take a database connection in the reclamation path.
    pub(in crate::table::in_memory) fn reclaim(&self, changed: bool) -> Result<()> {
        if self.used.load(Ordering::Relaxed) <= self.limit || self.pending.load(Ordering::Acquire) {
            return Ok(());
        }
        let tables = self.tables.lock();
        let mut stores: Vec<_> = tables
            .iter()
            .filter_map(Weak::upgrade)
            .filter_map(|backend| {
                backend
                    .store
                    .clone()
                    .try_write_owned()
                    .ok()
                    .map(|store| (store, backend.max_dead_ratio))
            })
            .collect();
        let mut candidates = Vec::new();
        for (store, ratio) in &mut stores {
            let Store {
                namespaces,
                recovery,
                ..
            } = &mut **store;
            for (name, ns) in namespaces {
                if let Some(cache) = &ns.cache {
                    candidates.push((
                        cache.last_used,
                        ns,
                        recovery.as_ref().and_then(|r| r.keys(name)),
                        *ratio,
                    ));
                }
            }
        }
        candidates.sort_unstable_by_key(|c| c.0);
        // Leave headroom to avoid a compaction on every subsequent insert.
        let target = self.limit - self.limit / 10;
        for (_, ns, dirty, ratio) in candidates {
            let used = self.used.load(Ordering::Relaxed);
            if used <= target {
                break;
            }
            ns.trim_cache(used - target, dirty, ratio)?;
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
