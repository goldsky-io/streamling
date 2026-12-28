//! Table backends across the FFI boundary: the objects the host calls, and
//! the adapters that serve them from a [`TableBackendPlugin`].
//!
//! Every call returns a future the host awaits. The adapters run each call
//! on a runtime the plugin library owns: the runtime the host passes wraps
//! the host's Tokio, whose threads have no reactor for the library's own copy
//! of Tokio.

use crate::api::table::{
    Committed, LookupRows, Mark, NamespaceSpec, NamespaceStats, Result, ScanCursor, SourcePosition,
    StoredState, StreamlingError, TableBackend, TableBackendContext, TableBackendPlugin,
    TableTransaction,
};
use crate::r#async::{DirectTokioProxy, PluginAsyncRuntimeObj};
use crate::ffi::{
    PluginMetricsRecorder, PluginOptions, SafeArrowArray, SafeArrowColumn, SafeArrowSchema,
};
use crate::panic_payload_to_string;
use abi_stable::sabi_trait::TD_Opaque;
use abi_stable::std_types::{RBox, RErr, ROk, ROption, RResult, RString, RVec, Tuple2};
use abi_stable::{StableAbi, sabi_trait};
use arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch};
use async_ffi::{FfiFuture, FutureExt};
use datafusion::common::ScalarValue;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use streamling_common::streamling_err;
use tokio::runtime::Handle;
use tokio::task::JoinError;

/// A failed call: a [`StreamlingError`] without its cause.
#[repr(C)]
#[derive(StableAbi, Clone, Debug)]
pub struct PluginTableError {
    pub message: RString,
    pub retriable: bool,
}

impl From<StreamlingError> for PluginTableError {
    fn from(error: StreamlingError) -> Self {
        Self {
            message: error.to_string().into(),
            retriable: error.is_retriable(),
        }
    }
}

impl From<PluginTableError> for StreamlingError {
    fn from(error: PluginTableError) -> Self {
        let message = error.message.into_string();
        if error.retriable {
            Self::retriable(message)
        } else {
            Self::new(message)
        }
    }
}

pub type TableResult<T> = RResult<T, PluginTableError>;

#[repr(C)]
#[derive(StableAbi, Clone, Debug)]
pub struct PluginTableBackendContext {
    pub application_id: RString,
    pub definition: RString,
}

impl From<TableBackendContext> for PluginTableBackendContext {
    fn from(context: TableBackendContext) -> Self {
        Self {
            application_id: context.application_id.into(),
            definition: context.definition.into(),
        }
    }
}

#[repr(C)]
#[derive(StableAbi)]
pub struct FfiSourcePosition {
    pub source: RString,
    pub key: RString,
    pub position: RVec<u8>,
}

impl From<SourcePosition> for FfiSourcePosition {
    fn from(position: SourcePosition) -> Self {
        Self {
            source: position.source.into(),
            key: position.key.into(),
            position: position.position.into(),
        }
    }
}

impl From<FfiSourcePosition> for SourcePosition {
    fn from(position: FfiSourcePosition) -> Self {
        Self {
            source: position.source.into(),
            key: position.key.into(),
            position: position.position.into(),
        }
    }
}

#[repr(C)]
#[derive(StableAbi)]
pub struct FfiCommitted {
    pub epoch: u64,
    pub positions: RVec<FfiSourcePosition>,
}

impl From<Committed> for FfiCommitted {
    fn from(committed: Committed) -> Self {
        Self {
            epoch: committed.epoch,
            positions: committed.positions.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<FfiCommitted> for Committed {
    fn from(committed: FfiCommitted) -> Self {
        Self {
            epoch: committed.epoch,
            positions: committed.positions.into_iter().map(Into::into).collect(),
        }
    }
}

#[repr(C)]
#[derive(StableAbi)]
pub struct FfiStoredState {
    pub next_version: u64,
    pub floor: u64,
    pub meta: RVec<Tuple2<RString, RVec<u8>>>,
}

impl From<StoredState> for FfiStoredState {
    fn from(state: StoredState) -> Self {
        Self {
            next_version: state.next_version,
            floor: state.floor.0,
            meta: state
                .meta
                .into_iter()
                .map(|(key, value)| Tuple2(key.into(), value.into()))
                .collect(),
        }
    }
}

impl From<FfiStoredState> for StoredState {
    fn from(state: FfiStoredState) -> Self {
        Self {
            next_version: state.next_version,
            floor: Mark(state.floor),
            meta: state
                .meta
                .into_iter()
                .map(|Tuple2(key, value)| (key.into(), value.into()))
                .collect(),
        }
    }
}

#[repr(C)]
#[derive(StableAbi)]
pub struct FfiNamespaceSpec {
    pub name: RString,
    pub schema: SafeArrowSchema,
    pub key: RVec<RString>,
    pub versioned: bool,
    pub range_column: ROption<RString>,
}

impl From<&NamespaceSpec> for FfiNamespaceSpec {
    fn from(spec: &NamespaceSpec) -> Self {
        Self {
            name: spec.name.as_str().into(),
            schema: Arc::clone(&spec.schema).into(),
            key: spec
                .key
                .iter()
                .map(|column| column.as_str().into())
                .collect(),
            versioned: spec.versioned,
            range_column: spec.range_column.as_deref().map(RString::from).into(),
        }
    }
}

impl From<FfiNamespaceSpec> for NamespaceSpec {
    fn from(spec: FfiNamespaceSpec) -> Self {
        Self {
            name: spec.name.into(),
            schema: spec.schema.into(),
            key: spec.key.into_iter().map(Into::into).collect(),
            versioned: spec.versioned,
            range_column: spec.range_column.map(Into::into).into(),
        }
    }
}

#[repr(C)]
#[derive(StableAbi)]
pub struct FfiLookupRows {
    pub rows: SafeArrowArray,
    pub found: SafeArrowColumn,
}

impl From<LookupRows> for FfiLookupRows {
    fn from(rows: LookupRows) -> Self {
        Self {
            rows: rows.rows.into(),
            found: (Arc::new(rows.found) as ArrayRef).into(),
        }
    }
}

impl TryFrom<FfiLookupRows> for LookupRows {
    type Error = StreamlingError;

    fn try_from(rows: FfiLookupRows) -> Result<Self> {
        let found = ArrayRef::from(rows.found);
        let found = found
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                streamling_err!(
                    "a lookup's found mask must be Boolean, got {}",
                    found.data_type()
                )
            })?
            .clone();
        Ok(Self {
            rows: rows.rows.into(),
            found,
        })
    }
}

#[repr(C)]
#[derive(StableAbi)]
pub struct FfiNamespaceStats {
    pub namespace: RString,
    pub live_rows: u64,
    pub journal_rows: u64,
    pub memory_bytes: ROption<u64>,
    pub retired_bytes: ROption<u64>,
}

impl From<NamespaceStats> for FfiNamespaceStats {
    fn from(stats: NamespaceStats) -> Self {
        Self {
            namespace: stats.namespace.into(),
            live_rows: stats.live_rows,
            journal_rows: stats.journal_rows,
            memory_bytes: stats.memory_bytes.into(),
            retired_bytes: stats.retired_bytes.into(),
        }
    }
}

impl From<FfiNamespaceStats> for NamespaceStats {
    fn from(stats: FfiNamespaceStats) -> Self {
        Self {
            namespace: stats.namespace.into(),
            live_rows: stats.live_rows,
            journal_rows: stats.journal_rows,
            memory_bytes: stats.memory_bytes.into(),
            retired_bytes: stats.retired_bytes.into(),
        }
    }
}

#[repr(C)]
#[derive(StableAbi)]
pub struct FfiScanPage {
    pub rows: SafeArrowArray,
    pub next: ROption<RVec<u8>>,
}

/// A scalar as a one-row column.
pub fn scalar_to_ffi(value: &ScalarValue) -> Result<SafeArrowColumn> {
    value
        .to_array()
        .map(SafeArrowColumn::from)
        .map_err(|e| streamling_err!("failed to encode {value}: {e}"))
}

pub fn scalar_from_ffi(value: SafeArrowColumn) -> Result<ScalarValue> {
    ScalarValue::try_from_array(&ArrayRef::from(value), 0)
        .map_err(|e| streamling_err!("failed to decode a scalar: {e}"))
}

/// [`TableBackendPlugin`] across the FFI boundary.
#[sabi_trait]
pub trait TableBackendPluginFfi: Send + Sync {
    fn durable(&self) -> bool;
    fn open(&self) -> FfiFuture<TableResult<FfiCommitted>>;
    fn table(&self, table: RString) -> FfiFuture<TableResult<TableBackendFfiObj>>;
    fn commit(
        &self,
        epoch: u64,
        live: RVec<RString>,
        positions: RVec<FfiSourcePosition>,
    ) -> FfiFuture<TableResult<bool>>;
    /// Await one future until it resolves before asking for the next: dropping
    /// it can lose a wakeup.
    fn checkpoint_wanted(&self) -> FfiFuture<TableResult<()>>;
}

pub type TableBackendPluginFfiObj = TableBackendPluginFfi_TO<'static, RBox<()>>;

/// [`TableBackend`] across the FFI boundary.
#[sabi_trait]
pub trait TableBackendFfi: Send + Sync {
    fn open(&self) -> FfiFuture<TableResult<FfiStoredState>>;
    fn create_namespace(&self, spec: FfiNamespaceSpec) -> FfiFuture<TableResult<()>>;
    fn drop_namespace(&self, name: RString) -> FfiFuture<TableResult<()>>;
    fn begin(&self) -> FfiFuture<TableResult<TableTransactionFfiObj>>;
    fn lookup(
        &self,
        namespace: RString,
        keys: SafeArrowArray,
        projection: RVec<u64>,
        mark: ROption<u64>,
    ) -> FfiFuture<TableResult<FfiLookupRows>>;
    fn prepare(&self, epoch: u64) -> FfiFuture<TableResult<()>>;
    fn finalize(&self, horizon: u64, trim: bool) -> FfiFuture<TableResult<()>>;
    fn stats(&self) -> FfiFuture<TableResult<RVec<FfiNamespaceStats>>>;
}

pub type TableBackendFfiObj = TableBackendFfi_TO<'static, RBox<()>>;

pub use transaction_ffi::*;

// What `#[sabi_trait]` generates for the by-value `commit` casts a pointer to
// its own type.
#[allow(clippy::unnecessary_cast)]
mod transaction_ffi {
    use super::*;

    /// [`TableTransaction`] across the FFI boundary. Dropping it without
    /// committing rolls it back.
    #[sabi_trait]
    pub trait TableTransactionFfi: Send {
        fn version(&self) -> u64;
        fn get(
            &mut self,
            namespace: RString,
            keys: SafeArrowArray,
        ) -> FfiFuture<TableResult<FfiLookupRows>>;
        fn write(
            &mut self,
            namespace: RString,
            upserts: SafeArrowArray,
            deletes: SafeArrowArray,
        ) -> FfiFuture<TableResult<SafeArrowArray>>;
        /// `bound` is a one-row column.
        fn evict_below(
            &mut self,
            namespace: RString,
            column: RString,
            bound: SafeArrowColumn,
            inclusive: bool,
            limit: u64,
        ) -> FfiFuture<TableResult<SafeArrowArray>>;
        fn scan(
            &mut self,
            namespace: RString,
            cursor: ROption<RVec<u8>>,
            limit: u64,
        ) -> FfiFuture<TableResult<FfiScanPage>>;
        fn set_meta(&mut self, key: RString, value: RVec<u8>) -> FfiFuture<TableResult<()>>;
        fn commit(self) -> FfiFuture<TableResult<()>>;
    }

    pub type TableTransactionFfiObj = TableTransactionFfi_TO<'static, RBox<()>>;
}

/// A table backend a plugin library provides, under its id.
#[repr(C)]
#[derive(StableAbi)]
pub struct PluginTableBackendDescriptor {
    pub id: RString,
    /// One instance per pipeline. `options` come from the app config's
    /// `table.backends.<id>`.
    pub create: extern "C" fn(
        context: PluginTableBackendContext,
        options: PluginOptions,
        runtime: PluginAsyncRuntimeObj,
        metrics: PluginMetricsRecorder,
    ) -> TableResult<TableBackendPluginFfiObj>,
}

/// Creates `T` and serves it across the FFI boundary. Called by
/// the code `register_plugin_table_backend!` generates.
pub fn create_table_backend<T: TableBackendPlugin>(
    context: PluginTableBackendContext,
    options: PluginOptions,
    metrics: PluginMetricsRecorder,
) -> TableResult<TableBackendPluginFfiObj> {
    let context = TableBackendContext {
        application_id: context.application_id.into(),
        definition: context.definition.into(),
    };
    // Rationale: as for the other plugin factories, a panic is only turned
    // into an error; no state of the failed backend is observed after it.
    match std::panic::catch_unwind(AssertUnwindSafe(|| {
        T::create(context, options.as_rust(), metrics).map(|backend| (backend.durable(), backend))
    })) {
        Ok(Ok((durable, backend))) => ROk(TableBackendPluginFfi_TO::from_value(
            Plugin {
                durable,
                inner: Arc::new(backend),
                runtime: DirectTokioProxy::new().handle(),
            },
            TD_Opaque,
        )),
        Ok(Err(error)) => RErr(error.into()),
        Err(panic) => RErr(PluginTableError {
            message: format!(
                "table backend panicked while being created: {}",
                panic_payload_to_string(panic)
            )
            .into(),
            retriable: false,
        }),
    }
}

/// Runs `call` on the plugin's runtime. A panic in it is a failure the host
/// doesn't retry.
fn run<T, F>(runtime: &Handle, call: F) -> FfiFuture<TableResult<T>>
where
    T: Send + 'static,
    F: Future<Output = Result<T>> + Send + 'static,
{
    let task = runtime.spawn(call);
    async move { outcome(task.await) }.into_ffi()
}

fn outcome<T>(result: std::result::Result<Result<T>, JoinError>) -> TableResult<T> {
    match result {
        Ok(result) => result.map_err(PluginTableError::from).into(),
        Err(error) => RErr(PluginTableError {
            message: format!("table backend call failed: {error}").into(),
            retriable: false,
        }),
    }
}

struct Plugin<T> {
    durable: bool,
    inner: Arc<T>,
    runtime: Handle,
}

impl<T: TableBackendPlugin> TableBackendPluginFfi for Plugin<T> {
    fn durable(&self) -> bool {
        self.durable
    }

    fn open(&self) -> FfiFuture<TableResult<FfiCommitted>> {
        let inner = Arc::clone(&self.inner);
        run(&self.runtime, async move { Ok(inner.open().await?.into()) })
    }

    fn table(&self, table: RString) -> FfiFuture<TableResult<TableBackendFfiObj>> {
        let inner = Arc::clone(&self.inner);
        let runtime = self.runtime.clone();
        run(&self.runtime, async move {
            let inner = inner.table(&table).await?;
            Ok(TableBackendFfi_TO::from_value(
                PluginTable { inner, runtime },
                TD_Opaque,
            ))
        })
    }

    fn commit(
        &self,
        epoch: u64,
        live: RVec<RString>,
        positions: RVec<FfiSourcePosition>,
    ) -> FfiFuture<TableResult<bool>> {
        let inner = Arc::clone(&self.inner);
        run(&self.runtime, async move {
            let live: Vec<String> = live.into_iter().map(Into::into).collect();
            let positions: Vec<SourcePosition> = positions.into_iter().map(Into::into).collect();
            inner.commit(epoch, &live, &positions).await
        })
    }

    fn checkpoint_wanted(&self) -> FfiFuture<TableResult<()>> {
        let inner = Arc::clone(&self.inner);
        // Aborted with the future: it may never resolve, and holds the backend.
        let mut task = tokio::task::JoinSet::new();
        task.spawn_on(
            async move {
                inner.checkpoint_wanted().await;
                Ok(())
            },
            &self.runtime,
        );
        async move {
            match task.join_next().await {
                Some(result) => outcome(result),
                None => ROk(()),
            }
        }
        .into_ffi()
    }
}

struct PluginTable {
    inner: Arc<dyn TableBackend>,
    runtime: Handle,
}

impl TableBackendFfi for PluginTable {
    fn open(&self) -> FfiFuture<TableResult<FfiStoredState>> {
        let inner = Arc::clone(&self.inner);
        run(
            &self.runtime,
            async move { inner.open().await.map(Into::into) },
        )
    }

    fn create_namespace(&self, spec: FfiNamespaceSpec) -> FfiFuture<TableResult<()>> {
        let inner = Arc::clone(&self.inner);
        run(&self.runtime, async move {
            inner.create_namespace(&NamespaceSpec::from(spec)).await
        })
    }

    fn drop_namespace(&self, name: RString) -> FfiFuture<TableResult<()>> {
        let inner = Arc::clone(&self.inner);
        run(
            &self.runtime,
            async move { inner.drop_namespace(&name).await },
        )
    }

    fn begin(&self) -> FfiFuture<TableResult<TableTransactionFfiObj>> {
        let inner = Arc::clone(&self.inner);
        let runtime = self.runtime.clone();
        run(&self.runtime, async move {
            let transaction = inner.begin().await?;
            Ok(TableTransactionFfi_TO::from_value(
                PluginTableTransaction {
                    version: transaction.version(),
                    inner: Arc::new(tokio::sync::Mutex::new(Some(transaction))),
                    runtime,
                },
                TD_Opaque,
            ))
        })
    }

    fn lookup(
        &self,
        namespace: RString,
        keys: SafeArrowArray,
        projection: RVec<u64>,
        mark: ROption<u64>,
    ) -> FfiFuture<TableResult<FfiLookupRows>> {
        let inner = Arc::clone(&self.inner);
        run(&self.runtime, async move {
            let projection: Vec<usize> = projection.iter().map(|&index| index as usize).collect();
            inner
                .lookup(
                    &namespace,
                    &RecordBatch::from(keys),
                    &projection,
                    mark.into_option().map(Mark),
                )
                .await
                .map(Into::into)
        })
    }

    fn prepare(&self, epoch: u64) -> FfiFuture<TableResult<()>> {
        let inner = Arc::clone(&self.inner);
        run(&self.runtime, async move { inner.prepare(epoch).await })
    }

    fn finalize(&self, horizon: u64, trim: bool) -> FfiFuture<TableResult<()>> {
        let inner = Arc::clone(&self.inner);
        run(&self.runtime, async move {
            inner.finalize(Mark(horizon), trim).await
        })
    }

    fn stats(&self) -> FfiFuture<TableResult<RVec<FfiNamespaceStats>>> {
        let inner = Arc::clone(&self.inner);
        run(&self.runtime, async move {
            Ok(inner.stats().await?.into_iter().map(Into::into).collect())
        })
    }
}

/// The transaction, shared with the call running on the plugin's runtime.
/// `None` once committed.
type SharedTransaction = Arc<tokio::sync::Mutex<Option<Box<dyn TableTransaction>>>>;

struct PluginTableTransaction {
    version: u64,
    inner: SharedTransaction,
    runtime: Handle,
}

impl PluginTableTransaction {
    /// Runs `call` on the transaction, on the plugin's runtime.
    fn run<T, F>(&self, call: F) -> FfiFuture<TableResult<T>>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(
                &'a mut Box<dyn TableTransaction>,
            ) -> futures::future::BoxFuture<'a, Result<T>>
            + Send
            + 'static,
    {
        let inner = Arc::clone(&self.inner);
        run(&self.runtime, async move {
            let mut transaction = inner.lock().await;
            let transaction = transaction
                .as_mut()
                .ok_or_else(|| streamling_err!("the transaction already committed"))?;
            call(transaction).await
        })
    }
}

impl TableTransactionFfi for PluginTableTransaction {
    fn version(&self) -> u64 {
        self.version
    }

    fn get(
        &mut self,
        namespace: RString,
        keys: SafeArrowArray,
    ) -> FfiFuture<TableResult<FfiLookupRows>> {
        let keys = RecordBatch::from(keys);
        self.run(move |transaction| {
            Box::pin(async move { transaction.get(&namespace, &keys).await.map(Into::into) })
        })
    }

    fn write(
        &mut self,
        namespace: RString,
        upserts: SafeArrowArray,
        deletes: SafeArrowArray,
    ) -> FfiFuture<TableResult<SafeArrowArray>> {
        let (upserts, deletes) = (RecordBatch::from(upserts), RecordBatch::from(deletes));
        self.run(move |transaction| {
            Box::pin(async move {
                transaction
                    .write(&namespace, &upserts, &deletes)
                    .await
                    .map(Into::into)
            })
        })
    }

    fn evict_below(
        &mut self,
        namespace: RString,
        column: RString,
        bound: SafeArrowColumn,
        inclusive: bool,
        limit: u64,
    ) -> FfiFuture<TableResult<SafeArrowArray>> {
        let bound = scalar_from_ffi(bound);
        self.run(move |transaction| {
            Box::pin(async move {
                transaction
                    .evict_below(&namespace, &column, &bound?, inclusive, limit as usize)
                    .await
                    .map(Into::into)
            })
        })
    }

    fn scan(
        &mut self,
        namespace: RString,
        cursor: ROption<RVec<u8>>,
        limit: u64,
    ) -> FfiFuture<TableResult<FfiScanPage>> {
        let cursor = cursor.into_option().map(|cursor| ScanCursor(cursor.into()));
        self.run(move |transaction| {
            Box::pin(async move {
                let (rows, next) = transaction.scan(&namespace, cursor, limit as usize).await?;
                Ok(FfiScanPage {
                    rows: rows.into(),
                    next: next.map(|ScanCursor(cursor)| RVec::from(cursor)).into(),
                })
            })
        })
    }

    fn set_meta(&mut self, key: RString, value: RVec<u8>) -> FfiFuture<TableResult<()>> {
        self.run(move |transaction| {
            Box::pin(async move { transaction.set_meta(&key, value.into()).await })
        })
    }

    fn commit(self) -> FfiFuture<TableResult<()>> {
        let inner = Arc::clone(&self.inner);
        run(&self.runtime, async move {
            let transaction = inner
                .lock()
                .await
                .take()
                .ok_or_else(|| streamling_err!("the transaction already committed"))?;
            transaction.commit().await
        })
    }
}
