//! Table backends: the storage `table` transforms run on. The host parses
//! changelogs, runs windows, maintains aggregates and aligns checkpoint
//! markers. A backend decides everything about storage: what stays in memory,
//! what it evicts, and how it survives a restart.
//!
//! A [`TableBackendPlugin`] serves every table of a pipeline that selects it,
//! so tables can share a memory limit and one atomic checkpoint. Each table is
//! a [`TableBackend`], a versioned keyed store. Register the plugin with
//! `register_plugin_table_backend!`. [`crate::table_store`] is an in-memory
//! implementation to build on, with optional eviction to colder storage.
//!
//! # Checkpoints
//!
//! 1. Every live partition of a table reaches the marker of epoch `e`. The host
//!    holds them there and calls [`TableBackend::prepare`]`(e)`, where a
//!    database backend begins its transaction, if none is open, and writes the
//!    table's changes.
//! 2. Every table and sink acknowledges `e`. The host calls
//!    [`TableBackendPlugin::commit`]`(e)` with the sources' positions at `e`,
//!    which completes the transaction.
//! 3. Only then does the host broadcast the finalizer of `e`.
//!
//! A restart reads the sources from the positions [`TableBackendPlugin::open`]
//! returns, so the tables get every row once.

use crate::ffi::PluginMetricsRecorder;
use arrow::array::{BooleanArray, RecordBatch};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::common::ScalarValue;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
pub use streamling_common::error::{Result, StreamlingError};

/// One committed apply. Versions strictly increase for a store's lifetime,
/// across restarts too for a durable backend.
pub type Version = u64;

/// A moment a reader sees a store at: a read at mark `M` sees every version
/// below `M` and nothing later. The mark of the apply at version `v` is
/// `v + 1`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Mark(pub u64);

impl Mark {
    /// The mark that sees `version` and every version before it.
    pub fn after(version: Version) -> Self {
        Self(version + 1)
    }
}

/// What a store persisted, as `open` finds it. Empty for a new or volatile
/// store.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct StoredState {
    pub next_version: Version,
    /// The lowest readable mark.
    pub floor: Mark,
    pub meta: HashMap<String, Vec<u8>>,
}

/// A keyed set of rows in a store.
#[derive(Clone, Debug, PartialEq)]
pub struct NamespaceSpec {
    pub name: String,
    pub schema: SchemaRef,
    /// Key columns, in order. Never null.
    pub key: Vec<String>,
    /// Whether changes are journaled, so the namespace reads as of a mark.
    pub versioned: bool,
    /// The column a range window evicts by, which a backend may index.
    pub range_column: Option<String>,
}

/// Where a paged scan continues. Opaque and backend-defined.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanCursor(pub Vec<u8>);

/// One row per looked-up key, in input order: the requested columns of the
/// key's row, all null where `found` is false.
#[derive(Clone, Debug)]
pub struct LookupRows {
    pub rows: RecordBatch,
    pub found: BooleanArray,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamespaceStats {
    pub namespace: String,
    pub live_rows: u64,
    pub journal_rows: u64,
    pub memory_bytes: Option<u64>,
    pub retired_bytes: Option<u64>,
}

/// The pipeline a backend stores tables for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableBackendContext {
    pub application_id: String,
    /// What decides the content of the stored rows: the sources that feed the
    /// tables, the SQL up to them, and their own SQL, keys, windows and
    /// aggregates. Versioned JSON, without tuning and credentials. A durable
    /// backend saves it, and must refuse rows of another definition: see
    /// [`check_definition`](crate::table_store::check_definition).
    pub definition: String,
}

/// Where a source continues after a restart: one entry of its state.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SourcePosition {
    pub source: String,
    /// Unique within `source`.
    pub key: String,
    pub position: Vec<u8>,
}

/// What a backend committed last. The default if there is nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Committed {
    pub epoch: u64,
    pub positions: Vec<SourcePosition>,
}

/// The storage of a pipeline's tables. An error with the `retriable` flag,
/// such as a lost connection, is retried with backoff where the call says so;
/// any other error fails the pipeline.
#[async_trait]
pub trait TableBackendPlugin: Send + Sync + 'static {
    /// `options` come from the app config's `table.backends.<id>`. Fails
    /// naming any missing option. Must not connect: `open` does.
    fn create(
        context: TableBackendContext,
        options: HashMap<String, String>,
        metrics: PluginMetricsRecorder,
    ) -> Result<Self>
    where
        Self: Sized;

    /// Whether tables survive a restart. The host only accepts pipelines it
    /// can replay onto a durable backend's rows.
    fn durable(&self) -> bool {
        true
    }

    /// Called once, before any table opens. A durable backend takes ownership
    /// of the application's rows here, failing retriably while another process
    /// has it. Returns the last commit.
    async fn open(&self) -> Result<Committed>;

    /// The storage of `table`, holding its last committed rows. Called once per
    /// table, before data flows.
    async fn table(&self, table: &str) -> Result<Arc<dyn TableBackend>>;

    /// Every live table and sink reached `epoch`. Makes all prepared changes
    /// durable at once: after a crash, either all tables are at `epoch` or none
    /// is. `live` names the tables still receiving input, each prepared for
    /// `epoch`. The others ended, and their last rows belong to this epoch.
    ///
    /// `positions` are stored with the rows, in place of those of the last
    /// commit: a key that is not among them is gone.
    ///
    /// A pipeline that stops before its inputs end doesn't commit the rows after
    /// the last epoch. They replay, so the store must drop what it staged of them.
    ///
    /// Returns false, having committed nothing, when a later epoch was already
    /// prepared, which then covers this one. Not retried.
    async fn commit(
        &self,
        epoch: u64,
        live: &[String],
        positions: &[SourcePosition],
    ) -> Result<bool>;

    /// Resolves when the backend wants a checkpoint before the next interval,
    /// for example to evict rows it may not drop until they are committed.
    async fn checkpoint_wanted(&self) {
        std::future::pending().await
    }
}

/// One table's storage: its namespace and its aggregates'. Calls are retried
/// while they fail retriably, except on a transaction, where the host re-runs
/// the whole apply. So a retriable failure in a transaction must leave the
/// store as if the transaction never began, or, after an unknown commit
/// outcome, committed.
#[async_trait]
pub trait TableBackend: Send + Sync {
    /// What the store holds. Called before data flows.
    async fn open(&self) -> Result<StoredState>;

    /// Idempotent. Fails if the namespace exists with another schema or key.
    async fn create_namespace(&self, spec: &NamespaceSpec) -> Result<()>;

    /// Idempotent.
    async fn drop_namespace(&self, name: &str) -> Result<()>;

    /// Starts the next apply. The host never begins two transactions on one
    /// store at once.
    async fn begin(&self) -> Result<Box<dyn TableTransaction>>;

    /// For each row of `keys` (the key columns, never null), the
    /// `projection` columns of the key's row as of `mark`, or the latest
    /// commit without one. Fails below the floor, checked atomically with
    /// the read.
    async fn lookup(
        &self,
        namespace: &str,
        keys: &RecordBatch,
        projection: &[usize],
        mark: Option<Mark>,
    ) -> Result<LookupRows>;

    /// Stages every committed version for `epoch`, which
    /// [`TableBackendPlugin::commit`] makes durable. No transaction is open and
    /// none begins until this returns. Epochs may be skipped. Not retried.
    async fn prepare(&self, epoch: u64) -> Result<()>;

    /// Every version below `horizon` is finalized. With `trim`, drops their
    /// journal entries and raises the floor to `horizon`. Without it, the floor
    /// stays and every read at or above it keeps its answer. Idempotent.
    /// Never runs inside a transaction.
    async fn finalize(&self, horizon: Mark, trim: bool) -> Result<()>;

    async fn stats(&self) -> Result<Vec<NamespaceStats>>;
}

/// One apply's writes, visible all at once on `commit`. Dropping it without
/// committing rolls it back.
#[async_trait]
pub trait TableTransaction: Send {
    fn version(&self) -> Version;

    /// The keys' rows, including this transaction's own writes.
    async fn get(&mut self, namespace: &str, keys: &RecordBatch) -> Result<LookupRows>;

    /// Upserts `upserts` and deletes the keys in `deletes`. The keys are
    /// unique within the call. Returns the replaced or deleted rows of the
    /// keys that had one.
    async fn write(
        &mut self,
        namespace: &str,
        upserts: &RecordBatch,
        deletes: &RecordBatch,
    ) -> Result<RecordBatch>;

    /// Deletes up to `limit` rows whose `column` is below `bound` (or equal
    /// when `inclusive`) or null, and returns them. `bound` has the column's
    /// type.
    async fn evict_below(
        &mut self,
        namespace: &str,
        column: &str,
        bound: &ScalarValue,
        inclusive: bool,
        limit: usize,
    ) -> Result<RecordBatch>;

    /// Up to `limit` rows from `cursor`, and the cursor to continue from
    /// (`None` at the end). The pages visit each row once.
    async fn scan(
        &mut self,
        namespace: &str,
        cursor: Option<ScanCursor>,
        limit: usize,
    ) -> Result<(RecordBatch, Option<ScanCursor>)>;

    async fn set_meta(&mut self, key: &str, value: Vec<u8>) -> Result<()>;

    async fn commit(self: Box<Self>) -> Result<()>;
}
