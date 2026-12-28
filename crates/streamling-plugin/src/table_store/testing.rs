//! For testing table backends: the checks every backend must pass, and
//! [`MemoryTables`], a durable backend whose database is in memory.
pub mod conformance;

use super::*;
use crate::api::table::{Committed, SourcePosition, TableBackendContext, TableBackendPlugin};
use crate::ffi::PluginMetricsRecorder;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use streamling_common::streamling_retriable_err;
use tokio::sync::Notify;

/// The stored tables of one application. They outlive the backend, as in a
/// database.
#[derive(Default)]
pub struct MemoryDatabase {
    state: Mutex<Epochs>,
    cold_reads: AtomicUsize,
    /// The epoch, live tables and result of each finished
    /// [`MemoryTables::commit`](TableBackendPlugin::commit).
    pub commits: Mutex<Vec<(u64, Vec<String>, bool)>>,
    pub fail_commits: AtomicBool,
    /// Leaves out [`ColdStorage::scan_range`].
    pub no_range_index: AtomicBool,
    /// Transactions wait while a test holds it.
    pub write_gate: tokio::sync::Mutex<()>,
    /// Commits wait while a test holds it.
    pub commit_gate: tokio::sync::Mutex<()>,
    /// Finished commits don't return while a test holds it.
    pub committed_gate: tokio::sync::Mutex<()>,
    /// Asks for a checkpoint.
    pub checkpoint_wanted: Notify,
}

#[derive(Default)]
struct Epochs {
    committed: Snapshot,
    staged: Option<Snapshot>,
    file: Option<PathBuf>,
}

impl Epochs {
    fn save(&self) -> Result<()> {
        let Some(file) = &self.file else {
            return Ok(());
        };
        let tables = serde_json::to_vec(&self.committed)
            .streamling_context("failed to encode the tables")?;
        let new = file.with_extension("new");
        std::fs::write(&new, tables)
            .and_then(|()| std::fs::rename(&new, file))
            .streamling_context("failed to write the tables")
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Snapshot {
    epoch: u64,
    positions: Vec<SourcePosition>,
    definition: String,
    tables: BTreeMap<String, SavedTable>,
}

#[derive(Clone, Serialize, Deserialize)]
struct SavedTable {
    catalog: Catalog,
    #[serde(with = "rows_as_list")]
    rows: Rows,
}

/// Saved rows by namespace and key hash.
type Rows = BTreeMap<(String, KeyHash), SavedRow>;

/// JSON has only string keys.
mod rows_as_list {
    use super::*;
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(
        rows: &Rows,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(rows)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Rows, D::Error> {
        Vec::deserialize(deserializer).map(BTreeMap::from_iter)
    }
}

impl MemoryDatabase {
    /// The process's database of `application_id`.
    pub fn of(application_id: &str) -> Arc<Self> {
        static DATABASES: LazyLock<Mutex<HashMap<String, Arc<MemoryDatabase>>>> =
            LazyLock::new(Mutex::default);
        let mut databases = DATABASES.lock();
        Arc::clone(databases.entry(application_id.to_owned()).or_default())
    }

    /// The last committed epoch.
    pub fn epoch(&self) -> u64 {
        self.state.lock().committed.epoch
    }

    /// The position of `source` in the last commit, by key.
    pub fn positions(&self, source: &str) -> BTreeMap<String, String> {
        let state = self.state.lock();
        let positions = state.committed.positions.iter();
        positions
            .filter(|position| position.source == source)
            .map(|position| {
                let json = String::from_utf8_lossy(&position.position);
                (position.key.clone(), json.into_owned())
            })
            .collect()
    }

    /// The epoch staged since.
    pub fn staged(&self) -> Option<u64> {
        self.state.lock().staged.as_ref().map(|staged| staged.epoch)
    }

    /// How many rows were read back from here.
    pub fn cold_reads(&self) -> usize {
        self.cold_reads.load(Ordering::Relaxed)
    }

    /// The committed rows of `table`, as JSON.
    pub fn rows(&self, table: &str) -> Vec<String> {
        let state = self.state.lock();
        let mut rows: Vec<String> = state
            .committed
            .tables
            .get(table)
            .into_iter()
            .flat_map(|table| table.rows.values())
            .map(|row| String::from_utf8_lossy(&row.json).into_owned())
            .collect();
        rows.sort();
        rows
    }

    /// Moves the head to `epoch`, as another writer would.
    pub fn overtake(&self, epoch: u64) {
        self.state.lock().committed.epoch = epoch;
    }

    /// Reads what an earlier process committed from `file`, if it exists, and
    /// writes every later commit there.
    pub fn keep_in(&self, file: &Path) -> Result<()> {
        let mut state = self.state.lock();
        if file.exists() {
            let saved = std::fs::read(file).streamling_context("failed to read the tables")?;
            state.committed =
                serde_json::from_slice(&saved).streamling_context("failed to decode the tables")?;
        }
        state.file = Some(file.to_owned());
        Ok(())
    }

    /// Refuses `definition` if rows were committed under another one.
    fn claim(&self, definition: &str) -> Result<()> {
        let committed = &mut self.state.lock().committed;
        if committed.epoch > 0 {
            return check_definition(&committed.definition, definition);
        }
        committed.definition = definition.to_owned();
        Ok(())
    }

    /// Loses what is staged, as a crash does.
    pub fn crash(&self) {
        self.state.lock().staged = None;
    }

    /// Stages the table `name` unless `epoch` or a later one already is.
    fn stage(&self, name: &str, epoch: u64, table: &mut LockedTable) -> Result<()> {
        if epoch <= table.epoch() || table.staged() >= Some(epoch) {
            return Ok(());
        }
        let mut state = self.state.lock();
        let Epochs {
            committed, staged, ..
        } = &mut *state;
        let staged = staged.get_or_insert_with(|| committed.clone());
        staged.epoch = staged.epoch.max(epoch);
        let saved = staged
            .tables
            .entry(name.to_owned())
            .or_insert_with(|| SavedTable {
                catalog: table.catalog(),
                rows: BTreeMap::new(),
            });
        saved.catalog = table.catalog();
        for dropped in table.dropped_namespaces() {
            saved.rows.retain(|(namespace, _), _| namespace != dropped);
        }
        for page in table.changes() {
            let page = page?;
            for (hash, row) in page.rows {
                let key = (page.namespace.to_owned(), hash);
                match row {
                    Some(row) => saved.rows.insert(key, row),
                    None => saved.rows.remove(&key),
                };
            }
        }
        table.mark_staged(epoch);
        Ok(())
    }

    /// Commits `epoch` for `tables` at once. Returns false if a later one is
    /// staged.
    pub async fn commit(
        &self,
        epoch: u64,
        tables: &[&MemoryTable],
        positions: &[SourcePosition],
        budget: &Budget,
    ) -> Result<bool> {
        let mut locked = Vec::new();
        for table in tables {
            locked.push((&table.name, table.store.lock().await));
        }
        if self
            .state
            .lock()
            .staged
            .as_ref()
            .is_some_and(|staged| staged.epoch > epoch)
        {
            return Ok(false);
        }
        for (name, table) in &mut locked {
            self.stage(name, epoch, table)?;
        }
        {
            let mut state = self.state.lock();
            match state.staged.take() {
                Some(staged) => state.committed = staged,
                None => state.committed.epoch = epoch,
            }
            state.committed.positions = positions.to_vec();
            state.save()?;
        }
        for (_, table) in &mut locked {
            table.mark_committed(epoch)?;
        }
        drop(locked);
        budget.committed()?;
        Ok(true)
    }

    fn read(&self, table: &str, read: impl FnOnce(&Rows) -> Vec<(KeyHash, Vec<u8>)>) -> ColdRows {
        let state = self.state.lock();
        let rows = state
            .committed
            .tables
            .get(table)
            .map_or_else(Vec::new, |table| read(&table.rows));
        self.cold_reads.fetch_add(rows.len(), Ordering::Relaxed);
        ColdRows {
            epoch: state.committed.epoch,
            rows,
        }
    }
}

struct MemoryStorage {
    table: String,
    database: Arc<MemoryDatabase>,
}

#[async_trait]
impl ColdStorage for MemoryStorage {
    async fn fetch(&self, namespace: &str, keys: &[KeyHash]) -> Result<ColdRows> {
        Ok(self.database.read(&self.table, |rows| {
            keys.iter()
                .filter_map(|key| {
                    let row = rows.get(&(namespace.to_owned(), *key))?;
                    Some((*key, row.json.clone()))
                })
                .collect()
        }))
    }

    async fn scan(
        &self,
        namespace: &str,
        after: Option<&KeyHash>,
        limit: usize,
    ) -> Result<ColdRows> {
        Ok(self.database.read(&self.table, |rows| {
            rows.iter()
                .filter(|((ns, key), _)| ns == namespace && after.is_none_or(|after| key > after))
                .take(limit)
                .map(|((_, key), row)| (*key, row.json.clone()))
                .collect()
        }))
    }

    async fn scan_range(
        &self,
        namespace: &str,
        after: &RangePosition,
        end: &RangePosition,
        limit: usize,
    ) -> Result<Option<ColdRows>> {
        if self.database.no_range_index.load(Ordering::Relaxed) {
            return Ok(None);
        }
        Ok(Some(self.database.read(&self.table, |rows| {
            let mut found: Vec<_> = rows
                .iter()
                .filter(|((ns, _), _)| ns == namespace)
                .filter_map(|((_, key), row)| {
                    let position = RangePosition {
                        range: row.range.clone()?,
                        key: key.to_vec(),
                    };
                    (position > *after && position < *end).then_some((position, key, row))
                })
                .collect();
            found.sort_by(|a, b| a.0.cmp(&b.0));
            let page = found.into_iter().take(limit);
            page.map(|(_, key, row)| (*key, row.json.clone())).collect()
        })))
    }
}

/// An [`EvictingTable`] on a [`MemoryDatabase`].
pub struct MemoryTable {
    pub name: String,
    pub store: EvictingTable,
    database: Arc<MemoryDatabase>,
    budget: Arc<Budget>,
    /// Commit before every read and transaction, so with a tiny budget every
    /// row they need was evicted.
    pub evict_eagerly: bool,
}

impl MemoryTable {
    /// The table at the last committed epoch.
    pub async fn open(
        name: &str,
        database: &Arc<MemoryDatabase>,
        budget: &Arc<Budget>,
    ) -> Result<Self> {
        let storage = Arc::new(MemoryStorage {
            table: name.to_owned(),
            database: Arc::clone(database),
        });
        let (epoch, saved) = {
            let committed = &database.state.lock().committed;
            (committed.epoch, committed.tables.get(name).cloned())
        };
        let store = EvictingTable::try_new(name, epoch, DEFAULT_MAX_DEAD_RATIO, storage, budget)?;
        if let Some(saved) = saved {
            let mut locked = store.lock().await;
            locked.restore(saved.catalog)?;
            for (namespace, key) in saved.rows.keys() {
                locked.restore_key(namespace, key)?;
            }
        }
        Ok(Self {
            name: name.to_owned(),
            store,
            database: Arc::clone(database),
            budget: Arc::clone(budget),
            evict_eagerly: false,
        })
    }

    async fn before_read(&self) -> Result<()> {
        if self.evict_eagerly {
            let epoch = self.database.epoch() + 1;
            let positions = self.database.state.lock().committed.positions.clone();
            self.database
                .commit(epoch, &[self], &positions, &self.budget)
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl TableBackend for MemoryTable {
    async fn open(&self) -> Result<StoredState> {
        self.store.open().await
    }

    async fn create_namespace(&self, spec: &NamespaceSpec) -> Result<()> {
        self.store.create_namespace(spec).await
    }

    async fn drop_namespace(&self, name: &str) -> Result<()> {
        self.store.drop_namespace(name).await
    }

    async fn begin(&self) -> Result<Box<dyn TableTransaction>> {
        drop(self.database.write_gate.lock().await);
        self.before_read().await?;
        self.store.begin().await
    }

    async fn lookup(
        &self,
        namespace: &str,
        keys: &RecordBatch,
        projection: &[usize],
        mark: Option<Mark>,
    ) -> Result<LookupRows> {
        self.before_read().await?;
        self.store.lookup(namespace, keys, projection, mark).await
    }

    async fn prepare(&self, epoch: u64) -> Result<()> {
        let mut locked = self.store.lock().await;
        self.database.stage(&self.name, epoch, &mut locked)
    }

    async fn finalize(&self, horizon: Mark, trim: bool) -> Result<()> {
        self.store.finalize(horizon, trim).await
    }

    async fn stats(&self) -> Result<Vec<NamespaceStats>> {
        self.store.stats().await
    }
}

/// Set to any value for tables that are only in memory and not durable.
pub const VOLATILE: &str = "volatile";
/// `retriable`, `fatal` or `panic`: how `open` fails.
pub const FAIL_OPEN: &str = "fail_open";
/// How often `open` fails because another process still has the tables.
pub const LOCKED_OPENS: &str = "locked_opens";
/// Set to any value for [`MemoryTable::evict_eagerly`].
pub const EVICT_EAGERLY: &str = "evict_eagerly";

/// A file that keeps the tables for a later process.
pub const FILE: &str = "file";
/// `prepared:<epoch>` or `committed:<epoch>`: aborts the process right before or
/// after the commit of that epoch, or of the first later one.
pub const CRASH: &str = "crash";

/// Tables that evict to the application's [`MemoryDatabase`] whatever was
/// committed. Its options are the constants above.
pub struct MemoryTables {
    database: Arc<MemoryDatabase>,
    definition: String,
    budget: Arc<Budget>,
    tables: Mutex<Vec<Arc<MemoryTable>>>,
    options: HashMap<String, String>,
    locked_opens: AtomicUsize,
    crash: Option<(String, u64)>,
}

impl MemoryTables {
    fn reach(&self, step: &str, epoch: u64) {
        if let Some((at, from)) = &self.crash
            && at == step
            && epoch >= *from
        {
            std::process::abort();
        }
    }
}

#[async_trait]
impl TableBackendPlugin for MemoryTables {
    fn create(
        context: TableBackendContext,
        options: HashMap<String, String>,
        _: PluginMetricsRecorder,
    ) -> Result<Self> {
        let locked_opens = match options.get(LOCKED_OPENS) {
            Some(count) => count
                .parse()
                .map_err(|_| streamling_user_err!("{} must be a number", LOCKED_OPENS))?,
            None => 0,
        };
        let crash = match options.get(CRASH) {
            Some(crash) => {
                let parsed = crash
                    .split_once(':')
                    .and_then(|(step, epoch)| Some((step.to_owned(), epoch.parse().ok()?)));
                Some(parsed.ok_or_else(|| {
                    streamling_user_err!("{} must be <step>:<epoch>, not '{}'", CRASH, crash)
                })?)
            }
            None => None,
        };
        Ok(Self {
            crash,
            database: MemoryDatabase::of(&context.application_id),
            definition: context.definition,
            budget: Budget::new(Some(NonZeroUsize::MIN)),
            tables: Mutex::default(),
            options,
            locked_opens: AtomicUsize::new(locked_opens),
        })
    }

    fn durable(&self) -> bool {
        !self.options.contains_key(VOLATILE)
    }

    async fn open(&self) -> Result<Committed> {
        match self.options.get(FAIL_OPEN).map(String::as_str) {
            Some("retriable") => return Err(streamling_retriable_err!("connection refused")),
            Some("panic") => panic!("open blew up"),
            Some(_) => streamling_bail!("bad credentials"),
            None => {}
        }
        let decrement = |opens: usize| opens.checked_sub(1);
        if self
            .locked_opens
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, decrement)
            .is_ok()
        {
            return Err(streamling_retriable_err!("another process has the tables"));
        }
        self.database.crash();
        if let Some(file) = self.options.get(FILE) {
            self.database.keep_in(Path::new(file))?;
        }
        self.database.claim(&self.definition)?;
        let committed = &self.database.state.lock().committed;
        Ok(Committed {
            epoch: committed.epoch,
            positions: committed.positions.clone(),
        })
    }

    async fn table(&self, name: &str) -> Result<Arc<dyn TableBackend>> {
        if !self.durable() {
            let table = InMemoryBackend::try_new(name, DEFAULT_MAX_DEAD_RATIO)?;
            return Ok(Arc::new(table));
        }
        let mut table = MemoryTable::open(name, &self.database, &self.budget).await?;
        table.evict_eagerly = self.options.contains_key(EVICT_EAGERLY);
        let table = Arc::new(table);
        self.tables.lock().push(Arc::clone(&table));
        Ok(table)
    }

    async fn commit(
        &self,
        epoch: u64,
        live: &[String],
        positions: &[SourcePosition],
    ) -> Result<bool> {
        let _gate = self.database.commit_gate.lock().await;
        if self.database.fail_commits.load(Ordering::SeqCst) {
            streamling_bail!("the disk is full");
        }
        let tables = self.tables.lock().clone();
        for table in &tables {
            if live.contains(&table.name) && table.store.lock().await.staged() < Some(epoch) {
                streamling_bail!("table '{}' isn't prepared for {}", table.name, epoch);
            }
        }
        self.reach("prepared", epoch);
        let refs: Vec<&MemoryTable> = tables.iter().map(Arc::as_ref).collect();
        let committed = self
            .database
            .commit(epoch, &refs, positions, &self.budget)
            .await?;
        self.reach("committed", epoch);
        let commit = (epoch, live.to_vec(), committed);
        self.database.commits.lock().push(commit);
        drop(self.database.committed_gate.lock().await);
        Ok(committed)
    }

    async fn checkpoint_wanted(&self) {
        self.database.checkpoint_wanted.notified().await;
    }
}
