//! What a durable backend saves of an [`EvictingTable`], and when its rows
//! become evictable.
use super::page::encode_page;
use super::*;
use arrow::datatypes::Schema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::ops::Deref;
use std::sync::atomic::AtomicBool;

const CATALOG_FORMAT: u8 = 3;

/// The keys changed over an interval, and the namespaces dropped or created
/// in it.
#[derive(Default)]
struct DirtyKeys {
    keys: HashMap<String, HashSet<Box<[u8]>>>,
    dropped: HashSet<String>,
}

impl DirtyKeys {
    fn namespace_changed(&mut self, name: &str) {
        self.keys.remove(name);
        self.dropped.insert(name.to_owned());
    }

    fn record(&mut self, name: &str, keys: impl Iterator<Item = Box<[u8]>>) {
        if let Some(dirty) = self.keys.get_mut(name) {
            dirty.extend(keys);
        } else {
            self.keys.insert(name.to_owned(), keys.collect());
        }
    }
}

/// What cold storage doesn't have yet.
pub(super) struct Uncommitted {
    /// The epoch cold storage is at.
    pub(super) epoch: u64,
    /// Since the last commit. These rows shadow cold storage and stay resident.
    dirty: DirtyKeys,
    /// The staged epoch and the changes since. They are kept apart so that
    /// committing the epoch can't clear a newer write.
    staged: Option<(u64, DirtyKeys)>,
}

impl Uncommitted {
    fn new(epoch: u64) -> Self {
        Self {
            epoch,
            dirty: DirtyKeys::default(),
            staged: None,
        }
    }

    pub(super) fn keys(&self, namespace: &str) -> Option<&HashSet<Box<[u8]>>> {
        self.dirty.keys.get(namespace)
    }

    pub(super) fn record(&mut self, namespace: &str, keys: impl Iterator<Item = Box<[u8]>>) {
        match &mut self.staged {
            Some((_, later)) => {
                let keys: Vec<_> = keys.collect();
                later.record(namespace, keys.iter().cloned());
                self.dirty.record(namespace, keys.into_iter());
            }
            None => self.dirty.record(namespace, keys),
        }
    }

    pub(super) fn namespace_changed(&mut self, namespace: &str) {
        if let Some((_, later)) = &mut self.staged {
            later.namespace_changed(namespace);
        }
        self.dirty.namespace_changed(namespace);
    }
}

/// What a table's rows are read back with. Save it with every epoch, for
/// example as JSON.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Catalog {
    format: u8,
    next_version: Version,
    meta: BTreeMap<String, Vec<u8>>,
    namespaces: Vec<SavedNamespace>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SavedNamespace {
    name: String,
    schema: Schema,
    key: Vec<String>,
    versioned: bool,
    range_column: Option<String>,
}

impl Catalog {
    pub fn namespaces(&self) -> impl Iterator<Item = &str> {
        self.namespaces.iter().map(|ns| ns.name.as_str())
    }
}

/// A page of changed rows.
#[derive(Debug)]
pub struct Changes<'a> {
    pub namespace: &'a str,
    /// Each changed key's hash and its row, `None` for a deleted key.
    pub rows: Vec<(KeyHash, Option<SavedRow>)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedRow {
    pub json: Vec<u8>,
    /// The row's value of the namespace's range column, for
    /// [`ColdStorage::scan_range`]: bytes that sort like the values, at most 32.
    /// `None` without such a column, or if its type has no order here.
    pub range: Option<Vec<u8>>,
}

/// An [`InMemoryBackend`] that evicts committed rows to a [`ColdStorage`]. See
/// the module docs for how its backend checkpoints it.
///
/// It derefs to the store, which serves every
/// [`TableBackend`](crate::api::table::TableBackend) call but `prepare`.
pub struct EvictingTable {
    store: InMemoryBackend,
    cold: Arc<Cold>,
}

impl Deref for EvictingTable {
    type Target = InMemoryBackend;

    fn deref(&self) -> &InMemoryBackend {
        &self.store
    }
}

impl EvictingTable {
    /// An empty table in storage whose last commit is `epoch`, 0 if there is
    /// none. `max_dead_ratio` must be a positive number.
    pub fn try_new(
        table: &str,
        epoch: u64,
        max_dead_ratio: f64,
        storage: Arc<dyn ColdStorage>,
        budget: &Arc<Budget>,
    ) -> Result<Self> {
        let cold = Arc::new(Cold {
            storage,
            budget: Arc::clone(budget),
            missed_eviction: AtomicBool::new(false),
        });
        let store = InMemoryBackend::with_cold(
            table,
            max_dead_ratio,
            Some((Arc::clone(&cold), Uncommitted::new(epoch))),
        )?;
        budget.register(&store.store, &cold);
        Ok(Self { store, cold })
    }

    /// Waits for the transaction in progress, and holds off reads and
    /// transactions until the lock is dropped.
    pub async fn lock(&self) -> LockedTable {
        LockedTable {
            table: self.store.table.clone(),
            cold: Arc::clone(&self.cold),
            store: Arc::clone(&self.store.store).write_owned().await,
        }
    }
}

/// An [`EvictingTable`] at rest, to save or restore.
pub struct LockedTable {
    table: String,
    cold: Arc<Cold>,
    store: OwnedRwLockWriteGuard<Store>,
}

impl LockedTable {
    fn uncommitted(&self) -> &Uncommitted {
        self.store.uncommitted.as_ref().expect("an evicting table")
    }

    fn uncommitted_mut(&mut self) -> &mut Uncommitted {
        self.store.uncommitted.as_mut().expect("an evicting table")
    }

    /// Fills the new table with what its last commit saved. Follow it with
    /// [`Self::restore_key`] for every saved row.
    pub fn restore(&mut self, catalog: Catalog) -> Result<()> {
        if catalog.format != CATALOG_FORMAT {
            streamling_bail!(
                "table '{}': unknown catalog format {}",
                self.table,
                catalog.format
            );
        }
        if !self.store.namespaces.is_empty() {
            streamling_bail!("table '{}': only a new table can be restored", self.table);
        }
        for saved in catalog.namespaces {
            let spec = NamespaceSpec {
                name: saved.name,
                schema: Arc::new(saved.schema),
                key: saved.key,
                versioned: saved.versioned,
                range_column: saved.range_column,
            };
            let mut namespace = Namespace::try_new(&self.table, &spec)?;
            namespace.cache = Some(RowCache::new(Arc::clone(&self.cold)));
            namespace.account(None);
            self.store.namespaces.insert(spec.name, namespace);
        }
        self.store.next_version = catalog.next_version;
        // No reader survives a restart.
        self.store.floor = Mark(catalog.next_version);
        self.store.meta = catalog.meta.into_iter().collect();
        Ok(())
    }

    /// Counts a saved row, which stays cold until it is read.
    pub fn restore_key(&mut self, namespace: &str, key: &KeyHash) -> Result<()> {
        let Some(cache) = self
            .store
            .namespaces
            .get_mut(namespace)
            .and_then(|namespace| namespace.cache.as_mut())
        else {
            streamling_bail!("table '{}': no namespace '{}'", self.table, namespace);
        };
        cache.restore(key);
        Ok(())
    }

    /// The last committed epoch.
    pub fn epoch(&self) -> u64 {
        self.uncommitted().epoch
    }

    /// The epoch staged since the last commit.
    pub fn staged(&self) -> Option<u64> {
        self.uncommitted().staged.as_ref().map(|(epoch, _)| *epoch)
    }

    /// Namespaces dropped or created since the last commit. Delete their saved
    /// rows before writing [`Self::changes`].
    pub fn dropped_namespaces(&self) -> impl Iterator<Item = &str> {
        self.uncommitted().dirty.dropped.iter().map(String::as_str)
    }

    /// Every row that changed since the last commit, staged or not. Pages are
    /// bounded, except that one row is never split.
    pub fn changes(&mut self) -> impl Iterator<Item = Result<Changes<'_>>> + Send {
        let Store {
            namespaces,
            uncommitted,
            ..
        } = &mut *self.store;
        let uncommitted = uncommitted.as_ref().expect("an evicting table");
        let table = &self.table;
        namespaces.iter_mut().flat_map(move |(name, namespace)| {
            let mut keys = uncommitted.keys(name).into_iter().flatten().peekable();
            std::iter::from_fn(move || {
                keys.peek()?;
                Some(encode_page(table, namespace, &mut keys).map(|rows| {
                    let cache = namespace.cache.as_mut().expect("an evicting table");
                    // Never undone: a failed commit or a deleted row only adds
                    // false positives.
                    for (hash, _) in rows.iter().filter(|(_, row)| row.is_some()) {
                        cache.remember(hash);
                    }
                    Changes {
                        namespace: name,
                        rows,
                    }
                }))
            })
        })
    }

    /// What to save beside the rows.
    pub fn catalog(&self) -> Catalog {
        let mut namespaces: Vec<_> = self
            .store
            .namespaces
            .values()
            .map(|namespace| SavedNamespace {
                name: namespace.spec.name.clone(),
                schema: namespace.spec.schema.as_ref().clone(),
                key: namespace.spec.key.clone(),
                versioned: namespace.spec.versioned,
                range_column: namespace.spec.range_column.clone(),
            })
            .collect();
        namespaces.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Catalog {
            format: CATALOG_FORMAT,
            next_version: self.store.next_version,
            meta: self.store.meta.clone().into_iter().collect(),
            namespaces,
        }
    }

    /// The changes and the catalog are written for `epoch`, but not committed.
    /// Later changes belong to the next epoch.
    pub fn mark_staged(&mut self, epoch: u64) {
        self.uncommitted_mut().staged = Some((epoch, DirtyKeys::default()));
    }

    /// `epoch`, the last one staged, is committed: cold reads return it, and
    /// its rows may be evicted.
    pub fn mark_committed(&mut self, epoch: u64) -> Result<()> {
        let staged = self.staged();
        if staged != Some(epoch) {
            streamling_bail!(
                "table '{}': epoch {} committed, but {:?} is staged",
                self.table,
                epoch,
                staged
            );
        }
        let uncommitted = self.uncommitted_mut();
        uncommitted.dirty = uncommitted
            .staged
            .take()
            .map(|(_, later)| later)
            .unwrap_or_default();
        uncommitted.epoch = epoch;
        let Store {
            namespaces,
            uncommitted,
            ..
        } = &mut *self.store;
        for namespace in namespaces.values_mut() {
            namespace.account(uncommitted.as_ref());
            namespace.shrink_cache();
        }
        Ok(())
    }
}
