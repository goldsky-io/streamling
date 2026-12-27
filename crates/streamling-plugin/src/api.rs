#![allow(dead_code)]
//! This module defines the API that can be used for implementing plugins.
//! NOTE: this API is NOT FFI-safe and is intended for use in the plugin AFTER the FFI layer.
//! See `plugin_interface::ffi` for the FFI-safe types and traits.
//!
//! # Shutdown and durability lifecycle (what a plugin must implement)
//!
//! Plugins do NOT observe process signals and there is no separate shutdown
//! API to implement. SIGTERM is handled once, by the host; what a plugin sees
//! is the same message protocol it already handles in steady state, delivered
//! in a guaranteed order. Handling that protocol correctly IS handling
//! shutdown:
//!
//! ```text
//! steady state:   NextBatch* → CheckpointMarker → [Finalizer] → NextBatch* → …
//! shutdown:       NextBatch* → CheckpointMarker → Finalizer → Terminate
//!                 (the last marker is the TERMINAL checkpoint — it looks
//!                  exactly like every other marker on purpose)
//! ```
//!
//! The rules, per hook:
//!
//! - **`process_checkpoint_marker` is the durability point — the only one.**
//!   For a sink, returning `Ok` acks the epoch, which tells the host that
//!   everything received up to this marker survives a crash. Flush buffered
//!   data durably BEFORE returning. Do not defer durability to `terminate()`:
//!   on graceful shutdown the terminal marker arrives after the last batch,
//!   so a plugin that flushes on markers never has unflushed acked data at
//!   exit. A plugin does not need to know (and is not told) whether a marker
//!   is terminal — treat every marker identically.
//! - **`process_checkpoint_finalizer` must be idempotent, non-blocking, and
//!   must never wait for a specific epoch** (see the method docs). Use it for
//!   commit-on-finalize bookkeeping only.
//! - **`terminate` / `is_running`** (`SupportsGracefulShutdown`): `terminate`
//!   flips your running flag and releases what is WORTH releasing (see
//!   below); the dispatcher then exits its loop. Data flushing should already
//!   have happened on the last marker — a best-effort flush here is cheap
//!   insurance, not the contract.
//! - **Never retry forever.** Any network call inside a handler needs a
//!   bounded retry budget or an `is_running()` check between attempts. The
//!   host bounds you regardless — after shutdown it abandons sends to a
//!   plugin that stops consuming (≈5s grace) and a watchdog hard-exits the
//!   process at the shutdown budget — but a plugin that wedges forfeits its
//!   own drain window.
//!
//! ## Does resource cleanup matter if the process is exiting anyway?
//!
//! Split resources in two:
//!
//! - **Local resources (memory, threads, file handles): no.** Process exit
//!   reclaims them; spending shutdown-budget seconds on them competes with
//!   the flush that actually matters. Do nothing.
//! - **Resources with REMOTE state: yes, close them if it is fast.** A
//!   connection pool with server-side sessions, a consumer-group membership,
//!   a lease, or an open transaction outlives the process on the remote end
//!   until it times out — which slows down the replacement pod (rebalance
//!   delays, held locks, connection-count pressure). A graceful close on
//!   `terminate()` releases them immediately. If closing is slow or flaky,
//!   skip it: the watchdog treats a slow `terminate()` the same as a hang.
//!
//! Priority order inside the shutdown budget: durability (marker acks) →
//! fast remote releases → exit. Anything slower than a second or two in
//! `terminate()` is usually a bug.

pub mod table;

use crate::r#async::PluginAsyncRuntimeObj;
use crate::ffi::PluginMetricsRecorder;
use crate::{
    PluginInitializationError, PluginInstanceContext, PluginLabel, PluginStateBackendConfig,
    partition_instance_name,
};
use abi_stable::traits::IntoReprRust;
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::io;
use std::sync::{Arc, RwLock};
use streamling_config::StateBackendConfig;
use streamling_state::{
    StateBackendError, StateBackendErrorKind, StateBackendFactories, StateKey,
    StateOperatorBackend, StateOperatorBackendFactory,
};

/// Source positions by the state key each was saved under.
pub type SourcePositionsByKey = HashMap<String, Value>;

pub static STREAMLING_COLUMN_NAME_OP: &str = "_gs_op";

/// Creates a plugin's state backends, each keyed by a reference name.
///
/// # State of a partition-aware plugin
///
/// A plugin registered with `register_partitioned_plugin_*!` always gets a
/// [`Self::for_partition`] factory: at every width, and on a host that
/// predates partitioned plugins too, which runs it as partition 0 of 1. Its
/// two constructors key state differently from a single-stream plugin's:
///
/// | | single-stream plugin | partition-aware plugin, instance `i` |
/// |---|---|---|
/// | [`Self::create`] | `{reference_name}` | `{reference_name}[i]` |
/// | [`Self::create_shared`] | `{reference_name}` | `{reference_name}` |
///
/// ⚠️ So converting a single-stream plugin to partition-aware moves its
/// `create()` state from `{reference_name}` to `{reference_name}[0]`, even at
/// width 1 and on an old host. Nothing fails: every running pipeline restarts
/// with empty state (a source from its configured start). Decide where each
/// piece of state lives before converting:
///
/// - **Node-wide: [`Self::create_shared`].** Always an option. It is the key
///   the single-stream plugin wrote, at every width, so existing pipelines keep
///   their state and changing the width needs no migration. The instances
///   share it, so they must coordinate their writes: one writer, a distinct
///   `_kv` key per partition, or one value they agree on (e.g. a low watermark
///   across partitions, written once per checkpoint). Every instance of a node
///   runs in one process, so they can coordinate in memory.
/// - **Per partition: [`Self::create`].** For state that belongs to one
///   partition's slice of the stream. It is never redistributed: when the width
///   changes, an index keeps its key but may own a different slice, indices
///   past the new width are orphaned, and new ones start empty. Use it only
///   when the slice an index owns cannot change (e.g. one native shard per
///   partition) or the state can be rebuilt.
/// - **Migrate once.** An instance that finds no `create()` state can seed it
///   from what the single-stream plugin left under `create_shared()` (default
///   key), provided that state can be split between partitions.
///
/// A plugin that is partition-aware from its first release has no old state,
/// but the width question stands: whatever lives under `create()` must survive
/// `parallelism` changing. Changing hosts never moves state: a partition-aware
/// plugin gets the same keys at width 1 on either.
pub struct PluginStateBackendFactory {
    factories: StateBackendFactories,
    application_namespace: String,
    plugin_reference_name: String,
    /// Set for a partition instance of a partitioned plugin; scopes `create`
    /// to that partition.
    partition_index: Option<u32>,
    /// The positions of this node in the last commit of the pipeline's tables,
    /// until the plugin writes the key. `None` without tables on a durable
    /// backend.
    committed: Option<Arc<Mutex<SourcePositionsByKey>>>,
}

impl PluginStateBackendFactory {
    pub fn new(config: PluginStateBackendConfig) -> Self {
        let committed = config
            .committed_positions()
            .expect("Failed to deserialize the committed source positions");
        let state_backend_config: StateBackendConfig =
            serde_json::from_str(&config.serialized_config)
                .expect("Failed to deserialize StateBackendConfig");

        let factories = StateBackendFactories::new(state_backend_config)
            .expect("Failed to create State Backend Factory");

        PluginStateBackendFactory {
            factories,
            application_namespace: config.application_namespace.into_rust(),
            plugin_reference_name: config.plugin_reference_name.into_rust(),
            partition_index: None,
            committed: committed.map(|positions| Arc::new(Mutex::new(positions))),
        }
    }

    /// Whether the pipeline has tables on a durable backend, whose commits ask
    /// a source for its position. See [`RestorableSource`].
    pub fn has_durable_tables(&self) -> bool {
        self.committed.is_some()
    }

    /// Factory for one partition instance: `create` is scoped to the
    /// partition, `create_shared` to the whole node.
    pub fn for_partition(
        config: PluginStateBackendConfig,
        context: &PluginInstanceContext,
    ) -> Self {
        PluginStateBackendFactory {
            partition_index: Some(context.partition_index),
            ..Self::new(config)
        }
    }

    /// State owned by this instance. For a partition instance it is keyed by
    /// the partition (`{reference_name}[{index}]`), so instances never see
    /// each other's state; otherwise it is the node's state.
    ///
    /// ⚠️ For a plugin converted from single-stream this is not where its
    /// existing state is, and a width change does not move it. See the type's
    /// docs before using it in a partition-aware plugin.
    pub fn create<V>(&self) -> Arc<PluginStateBackend<V>>
    where
        V: Serialize + for<'de> Deserialize<'de> + Send + Sync + Unpin + Clone + Debug + 'static,
    {
        let reference_name = match self.partition_index {
            Some(index) => partition_instance_name(&self.plugin_reference_name, index),
            None => self.plugin_reference_name.clone(),
        };
        self.create_named(reference_name)
    }

    /// State shared by every partition instance of the node, for coordinated
    /// node-wide bookkeeping. Instances write it concurrently, so they must
    /// coordinate (e.g. through distinct `_kv` keys). Its default key is the
    /// one a single-stream plugin's [`Self::create`] uses, so it is where a
    /// plugin that used to be single-stream finds the state it wrote then, and
    /// the one choice that is compatible at every width. See the type's docs.
    pub fn create_shared<V>(&self) -> Arc<PluginStateBackend<V>>
    where
        V: Serialize + for<'de> Deserialize<'de> + Send + Sync + Unpin + Clone + Debug + 'static,
    {
        self.create_named(self.plugin_reference_name.clone())
    }

    fn create_named<V>(&self, reference_name: String) -> Arc<PluginStateBackend<V>>
    where
        V: Serialize + for<'de> Deserialize<'de> + Send + Sync + Unpin + Clone + Debug + 'static,
    {
        let inner = self.factories.create(&self.application_namespace);
        Arc::new(PluginStateBackend {
            inner,
            reference_name,
            kv_prefix: RwLock::new(None),
            committed: self.committed.clone(),
        })
    }
}

/// State backend for plugins.
/// - `get()` / `put(value)` use the default key: `{reference_name}`
/// - `get_kv(key)` / `put_kv(key, value)` use key: `{prefix}:{key}` (prefix defaults to reference_name)
/// - `set_prefix(None)` resets to default (reference_name)
/// - `set_prefix(Some("custom"))` sets prefix to "custom"
/// - `set_prefix(Some(""))` removes prefix (global state)
pub struct PluginStateBackend<V>
where
    V: Serialize + for<'de> Deserialize<'de> + Send + Sync + Clone + Debug + 'static,
{
    inner: Arc<dyn StateOperatorBackend<V>>,
    reference_name: String,
    kv_prefix: RwLock<Option<String>>,
    /// See [`PluginStateBackendFactory::committed`].
    committed: Option<Arc<Mutex<SourcePositionsByKey>>>,
}

impl<V> PluginStateBackend<V>
where
    V: Serialize + for<'de> Deserialize<'de> + Send + Sync + Clone + Debug + 'static,
{
    /// See [`PluginStateBackendFactory::has_durable_tables`].
    pub fn has_durable_tables(&self) -> bool {
        self.committed.is_some()
    }

    /// From the first write on, the state backend has the newer value.
    fn forget_committed(&self) {
        if let Some(committed) = &self.committed {
            committed.lock().remove(&self.reference_name);
        }
    }

    fn default_key(&self) -> StateKey {
        StateKey(self.reference_name.clone())
    }

    fn build_kv_key(&self, key: &str) -> StateKey {
        let prefix = self.kv_prefix.read().unwrap();
        match prefix.as_ref() {
            None => StateKey(format!("{}:{}", self.reference_name, key)),
            Some(p) if p.is_empty() => StateKey(key.to_string()),
            Some(p) => StateKey(format!("{}:{}", p, key)),
        }
    }

    /// Set the prefix for `_kv` methods.
    /// - `None` -> reset to default, keys become `{reference_name}:{key}`
    /// - `Some("custom")` -> keys become `custom:{key}`
    /// - `Some("")` -> keys become `{key}` (global state, no prefix)
    pub fn set_prefix(&self, prefix: Option<&str>) {
        let mut p = self.kv_prefix.write().unwrap();
        *p = prefix.map(|s| s.to_string());
    }

    /// The saved value. Beside tables on a durable backend, a source starts with
    /// the position that their last commit holds.
    pub async fn get(&self) -> Result<Option<V>, StateBackendError> {
        let committed = self.committed.as_ref();
        let committed = committed.and_then(|c| c.lock().get(&self.reference_name).cloned());
        if let Some(position) = committed {
            return serde_json::from_value(position).map(Some).map_err(|error| {
                StateBackendError::with_source(
                    StateBackendErrorKind::Serialization,
                    "the position in the last checkpoint of the tables can't be read",
                    error,
                )
            });
        }
        self.inner.get(self.default_key()).await
    }

    pub async fn put(&self, value: V) -> Result<(), StateBackendError> {
        self.forget_committed();
        self.inner.put(self.default_key(), value).await
    }

    pub async fn remove(&self) -> Result<(), StateBackendError> {
        self.forget_committed();
        self.inner.remove(self.default_key()).await
    }

    pub async fn get_kv(&self, key: &str) -> Result<Option<V>, StateBackendError> {
        self.inner.get(self.build_kv_key(key)).await
    }

    pub async fn put_kv(&self, key: &str, value: V) -> Result<(), StateBackendError> {
        self.inner.put(self.build_kv_key(key), value).await
    }

    pub async fn remove_kv(&self, key: &str) -> Result<(), StateBackendError> {
        self.inner.remove(self.build_kv_key(key)).await
    }

    /// Clear the state for the current reference_name (removes the default key)
    pub async fn clear(&self) -> Result<(), StateBackendError> {
        self.remove().await
    }
}

impl<V> Debug for PluginStateBackend<V>
where
    V: Serialize + for<'de> Deserialize<'de> + Send + Sync + Clone + Debug + 'static,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let prefix = self.kv_prefix.read().unwrap();
        f.debug_struct("PluginStateBackend")
            .field("reference_name", &self.reference_name)
            .field("kv_prefix", &prefix)
            .finish()
    }
}

#[derive(Debug)]
pub enum PluginError {
    ArrowError(ArrowError),
    IoError(io::Error),
    Internal(String),
    Execution(String),
    State(StateBackendError),
}

impl fmt::Display for PluginError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ArrowError(e) => write!(f, "{e}"),
            Self::IoError(e) => write!(f, "{e}"),
            Self::Internal(msg) => f.write_str(msg),
            Self::Execution(msg) => f.write_str(msg),
            Self::State(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for PluginError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ArrowError(e) => Some(e),
            Self::IoError(e) => Some(e),
            Self::State(e) => Some(e),
            Self::Internal(_) | Self::Execution(_) => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct CheckpointEpoch(pub u64);

#[async_trait]
pub trait SupportsGracefulShutdown {
    /// Returns true if the plugin is still running.
    fn is_running(&self) -> bool;

    /// Attempts to gracefully shut down the plugin.
    async fn terminate(&self) -> Result<(), PluginError>;
}

/// Optional, non-FFI trait for the plugins to implement preprocessor support.
/// Preprocessors transform the raw topology config string before parsing.
#[async_trait]
pub trait PreprocessorPlugin: Send + Sync {
    async fn preprocess_topology(&self, config: String) -> Result<String, PluginError>;
}

/// Optional, non-FFI trait for the plugins to implement source support.
#[async_trait]
pub trait SourcePlugin: SupportsGracefulShutdown + Send + Sync {
    async fn initialize(&self) -> Result<(), PluginError>;
    fn output_schema(&self) -> Result<SchemaRef, PluginError>;
    /// Identity labels for this plugin instance. Typically derived from options at
    /// construction time (e.g. `chain_slug`, `network`, `topic`). Returned labels flow
    /// through `PluginResult::labels` into the metrics subsystem as Prometheus labels.
    /// Default: no labels.
    ///
    /// A partitioned plugin's instances must all return exactly the labels its
    /// `describe` returned: labels identify the node, so they cannot vary per
    /// partition (for example, by carrying the partition index).
    fn labels(&self) -> Vec<PluginLabel> {
        Vec::new()
    }
    /// Return an empty batch to indicate missing data if needed.
    async fn generate_batch(&self) -> Result<RecordBatch, PluginError>;
    /// Returning a successful result indicates that the checkpoint marker was processed
    /// successfully, and the mark should be propagated downstream.
    ///
    /// The epoch holds the batches that `generate_batch` returned so far, and no
    /// others. The position to save for it must cover exactly their rows, or a restart
    /// gives tables on a durable backend rows again that they already hold.
    async fn process_checkpoint_marker(&self, epoch: CheckpointEpoch) -> Result<(), PluginError>;
    /// Called when `epoch` finalized end-to-end (every live sink acked it).
    /// Contract: MUST be idempotent, MUST NOT block, and MUST NEVER wait for
    /// one specific epoch's Finalizer — at shutdown the host drops in-flight
    /// timer epochs without ever sending their Finalizers, and only a later
    /// terminal epoch (covering their work) finalizes. An implementation that
    /// gates on an exact epoch will stall the shutdown drain.
    async fn process_checkpoint_finalizer(&self, epoch: CheckpointEpoch)
    -> Result<(), PluginError>;
    /// Implement it to resume tables on a durable backend exactly. Without it, a
    /// crash right after they commit applies the last rows to them twice, and the
    /// host warns at startup.
    fn restorable(&self) -> Option<&dyn RestorableSource> {
        None
    }
}

/// A source whose position goes into the commits of tables on a durable backend,
/// in one transaction with their rows. Those commits, and not the state backend,
/// decide where the source resumes.
#[async_trait]
pub trait RestorableSource: Send + Sync {
    /// The position right behind the batches that `generate_batch` returned so
    /// far: not a row less, not a row more. Called after each
    /// `process_checkpoint_marker`, and once more when the source stopped running
    /// by itself. Only called if [`PluginStateBackendFactory::has_durable_tables`].
    ///
    /// After a restart, `get` of the backend that
    /// [`PluginStateBackendFactory::create`] made returns this value, so it is the
    /// JSON of what the source saves there. A source that can take rows back has
    /// to include what it needs to do so after a restart.
    async fn position(&self) -> Result<Value, PluginError>;
}

/// Optional, non-FFI trait for the plugins to implement transform support.
#[async_trait]
pub trait TransformPlugin: SupportsGracefulShutdown + Send + Sync {
    async fn initialize(&self) -> Result<(), PluginError>;
    fn output_schema(&self) -> Result<SchemaRef, PluginError>;
    /// See `SourcePlugin::labels`.
    fn labels(&self) -> Vec<PluginLabel> {
        Vec::new()
    }
    /// Whether the output for a batch depends on the batches before it, on time or
    /// on an outside system. The host runs such a transform beside tables on a
    /// durable backend only if this is `false`: after a restart, it gets just the
    /// rows behind the tables' last commit.
    fn keeps_state(&self) -> bool {
        true
    }
    /// Return an empty batch to indicate missing data if needed.
    async fn process_batch(&self, data: RecordBatch) -> Result<RecordBatch, PluginError>;
    /// Returning a successful result indicates that the checkpoint marker was processed
    /// successfully, and the mark should be propagated downstream.
    async fn process_checkpoint_marker(&self, epoch: CheckpointEpoch) -> Result<(), PluginError>;
    /// See `SourcePlugin::process_checkpoint_finalizer` for the consumer
    /// contract (idempotent, non-blocking, never wait for a specific epoch).
    async fn process_checkpoint_finalizer(&self, epoch: CheckpointEpoch)
    -> Result<(), PluginError>;
}

/// Optional, non-FFI trait for the plugins to implement sink support.
#[async_trait]
pub trait SinkPlugin: SupportsGracefulShutdown + Send + Sync {
    async fn initialize(&self) -> Result<(), PluginError>;
    /// See `SourcePlugin::labels`.
    fn labels(&self) -> Vec<PluginLabel> {
        Vec::new()
    }
    async fn process_batch(&self, data: RecordBatch) -> Result<(), PluginError>;
    /// Returning a successful result indicates that the checkpoint marker was processed
    /// successfully, and an acknowledgment should be sent back to the source.
    /// For a sink, "processed successfully" means DURABLY flushed: the ack
    /// tells the source everything up to this marker survives a crash, so
    /// buffered-but-unpublished data must be flushed before returning `Ok`.
    async fn process_checkpoint_marker(&self, epoch: CheckpointEpoch) -> Result<(), PluginError>;
    /// See `SourcePlugin::process_checkpoint_finalizer` for the consumer
    /// contract (idempotent, non-blocking, never wait for a specific epoch).
    async fn process_checkpoint_finalizer(&self, epoch: CheckpointEpoch)
    -> Result<(), PluginError>;
}

/// Planning-time constraints on how many partitions a partitioned plugin can
/// run with. The host resolves the width from the topology before creating
/// any instance; an instance cannot change it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionCount {
    pub minimum: u32,
    pub maximum: Option<u32>,
    /// Width a source runs with when the topology does not set `parallelism`
    /// (e.g. its native shard count). Transforms and sinks inherit their
    /// input's width instead.
    pub preferred: Option<u32>,
}

impl Default for PartitionCount {
    /// Any width, no preference.
    fn default() -> Self {
        PartitionCount {
            minimum: 1,
            maximum: None,
            preferred: None,
        }
    }
}

/// How the host must place input rows before routing physical partition `i`
/// to instance `i`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InputPlacement {
    /// All rows of a primary key land on one instance. The key is the node's
    /// configured primary key, or its upstream node's when unset.
    ByPrimaryKey,
    /// All rows sharing these columns' values land on one instance.
    ByColumns(Vec<String>),
    /// Any instance will do. The host may deal whole batches across instances
    /// (when the node's `parallelism` differs from its input's width), so rows
    /// of one key, such as an insert and the delete that undoes it, can reach
    /// different instances and leave them in any order.
    RoundRobin,
    /// Instance `i` reads input stream `i`, with no exchange in between: the
    /// node runs as wide as its input, and each stream's rows reach their
    /// instance in order. For a stateless or per-stream transform over an
    /// already partitioned input. The host rejects a `parallelism` on the node,
    /// which would need an exchange. Transforms only: sinks that read one node
    /// share one exchange.
    Forward,
}

/// What a partitioned source reports about itself before any instance exists.
/// Every instance must produce this schema and these labels.
#[derive(Clone, Debug)]
pub struct SourceDescription {
    pub output_schema: SchemaRef,
    pub labels: Vec<PluginLabel>,
    pub partition_count: PartitionCount,
}

/// What a partitioned transform reports about itself before any instance
/// exists. Every instance must produce this schema and these labels.
#[derive(Clone, Debug)]
pub struct TransformDescription {
    pub output_schema: SchemaRef,
    pub labels: Vec<PluginLabel>,
    pub input_placement: InputPlacement,
    pub partition_count: PartitionCount,
}

/// What a partitioned sink reports about itself before any instance exists.
/// Every instance must declare these labels.
#[derive(Clone, Debug)]
pub struct SinkDescription {
    pub labels: Vec<PluginLabel>,
    pub input_placement: InputPlacement,
    pub partition_count: PartitionCount,
}

/// A source that runs as one instance per physical stream. Register it with
/// `register_partitioned_plugin_source!`.
///
/// `describe` runs at planning time and must not construct a running
/// instance: validate options and report metadata only. It must not open
/// connections that outlive the call or reserve durable resources; read-only
/// schema discovery is fine. `create` is then called once per partition.
///
/// Before converting a single-stream plugin, decide where its state lives:
/// its `create()` state moves (see [`PluginStateBackendFactory`]).
pub trait PartitionedSourcePlugin: SourcePlugin + Sized + 'static {
    fn describe(
        options: &HashMap<String, String>,
    ) -> Result<SourceDescription, PluginInitializationError>;

    fn create(
        context: PluginInstanceContext,
        runtime: PluginAsyncRuntimeObj,
        state_backend_factory: PluginStateBackendFactory,
        metrics_recorder: PluginMetricsRecorder,
        options: HashMap<String, String>,
    ) -> Result<Self, PluginInitializationError>;
}

/// A transform that runs as one instance per physical stream. Register it
/// with `register_partitioned_plugin_transform!`. See
/// [`PartitionedSourcePlugin`] for the `describe` contract and state.
pub trait PartitionedTransformPlugin: TransformPlugin + Sized + 'static {
    fn describe(
        input_schema: SchemaRef,
        options: &HashMap<String, String>,
    ) -> Result<TransformDescription, PluginInitializationError>;

    fn create(
        context: PluginInstanceContext,
        input_schema: SchemaRef,
        runtime: PluginAsyncRuntimeObj,
        state_backend_factory: PluginStateBackendFactory,
        metrics_recorder: PluginMetricsRecorder,
        options: HashMap<String, String>,
    ) -> Result<Self, PluginInitializationError>;
}

/// A sink that runs as one instance per physical stream. Register it with
/// `register_partitioned_plugin_sink!`. See [`PartitionedSourcePlugin`] for
/// the `describe` contract and state.
pub trait PartitionedSinkPlugin: SinkPlugin + Sized + 'static {
    fn describe(
        input_schema: SchemaRef,
        options: &HashMap<String, String>,
    ) -> Result<SinkDescription, PluginInitializationError>;

    fn create(
        context: PluginInstanceContext,
        input_schema: SchemaRef,
        runtime: PluginAsyncRuntimeObj,
        state_backend_factory: PluginStateBackendFactory,
        metrics_recorder: PluginMetricsRecorder,
        options: HashMap<String, String>,
    ) -> Result<Self, PluginInitializationError>;
}

/// Trait for plugins to implement side output support.
/// Side outputs observe data from all sources without modifying the pipeline.
/// Unlike other plugin types, side outputs use direct FFI invocation (no channels).
/// One instance is created per source via `new(source_name, schema, options, metrics_recorder)`.
pub trait SideOutputPlugin: Send + Sync {
    fn process_batch(&self, batch: &RecordBatch) -> Result<(), String>;
    fn shutdown(&self);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PluginInstanceContext;

    const REFERENCE_NAME: &str = "blocks";

    fn in_memory_config() -> PluginStateBackendConfig {
        PluginStateBackendConfig::new(
            "app".to_string(),
            REFERENCE_NAME.to_string(),
            r#"{"backend_type":"InMemory","postgres":null,"sqlite":null}"#.to_string(),
        )
    }

    fn context(partition_index: u32) -> PluginInstanceContext {
        PluginInstanceContext {
            reference_name: REFERENCE_NAME.into(),
            partition_index,
            partition_count: 4,
        }
    }

    // Two instances of one node must never read each other's per-stream
    // state; the node-wide namespace is the one they coordinate through.
    #[tokio::test(flavor = "multi_thread")]
    async fn partition_state_is_scoped_to_its_partition() {
        let factory = PluginStateBackendFactory::for_partition(in_memory_config(), &context(2));

        assert_eq!(factory.create::<u64>().reference_name, "blocks[2]");
        assert_eq!(factory.create_shared::<u64>().reference_name, "blocks");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn single_stream_state_is_node_wide() {
        let factory = PluginStateBackendFactory::new(in_memory_config());

        assert_eq!(factory.create::<u64>().reference_name, "blocks");
        assert_eq!(factory.create_shared::<u64>().reference_name, "blocks");
    }
}
