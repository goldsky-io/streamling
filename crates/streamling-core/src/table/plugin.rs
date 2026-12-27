//! Table backends from plugin libraries: [`PluginTables`] is a pipeline's
//! backend behind its FFI object, and the registry holds the backends the
//! loaded libraries provide, by id.

use crate::error::{Result, StreamlingError};
use crate::plugin::telemetry::process_plugin_metrics;
use crate::shutdown::ComponentScope;
use crate::streamling_user_err;
use crate::telemetry::recorder::get_metrics_recorder;
use abi_stable::external_types::crossbeam_channel;
use abi_stable::std_types::{RResult, RString, RVec};
use arrow::array::RecordBatch;
use async_trait::async_trait;
use datafusion::common::ScalarValue;
use futures::future::BoxFuture;
use lazy_static::lazy_static;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use streamling_plugin::PluginOptions;
use streamling_plugin::api::table::{
    Committed, LookupRows, Mark, NamespaceSpec, NamespaceStats, ScanCursor, SourcePosition,
    StoredState, TableBackend, TableBackendContext, TableTransaction, Version,
};
use streamling_plugin::ffi::{PluginMetricsChannel, PluginMetricsRecorder};
use streamling_plugin::table_backend::{
    FfiNamespaceSpec, PluginTableBackendDescriptor, PluginTableError, TableBackendFfiObj,
    TableBackendPluginFfiObj, TableTransactionFfiObj, scalar_to_ffi,
};
use tracing::info;

lazy_static! {
    static ref TABLE_BACKEND_DESCRIPTORS: RwLock<HashMap<String, PluginTableBackendDescriptor>> =
        RwLock::new(HashMap::new());
}

/// Registers the table backends a loaded plugin library provides.
pub fn store_plugin_table_backends(descriptors: RVec<PluginTableBackendDescriptor>) {
    let mut registry = TABLE_BACKEND_DESCRIPTORS
        .write()
        .expect("table backend descriptors write lock");
    for descriptor in descriptors {
        info!("Registered plugin table backend: {}", descriptor.id);
        registry.insert(descriptor.id.to_string(), descriptor);
    }
}

/// The plugin table backend `id`, for the tables of one pipeline. Doesn't
/// connect. Its metrics are forwarded under `metric_metadata_id` by a task of
/// `scope`.
pub fn create_plugin_tables(
    id: &str,
    context: TableBackendContext,
    options: HashMap<String, String>,
    metric_metadata_id: String,
    channel_capacity: usize,
    scope: &ComponentScope,
) -> Result<PluginTables> {
    let registry = TABLE_BACKEND_DESCRIPTORS
        .read()
        .expect("table backend descriptors read lock");
    let Some(descriptor) = registry.get(id) else {
        let mut loaded: Vec<&str> = registry.keys().map(String::as_str).collect();
        loaded.sort();
        return Err(streamling_user_err!(
            "no table backend '{}'; check that its plugin library is in plugin.path. Loaded table backends: [{}]",
            id,
            loaded.join(", ")
        ));
    };
    let metrics = PluginMetricsChannel::new(crossbeam_channel::bounded(channel_capacity));
    let recorder = PluginMetricsRecorder::new(metrics.sender.clone());
    // Exits when the backend drops its recorder and the channel disconnects.
    scope.spawn(process_plugin_metrics(
        metrics.receiver,
        get_metrics_recorder(),
        metric_metadata_id,
        id.to_string(),
        scope.stage_token().clone(),
    ));
    let plugin = (descriptor.create)(
        context.into(),
        PluginOptions::new(options),
        crate::plugin::host_async_runtime(),
        recorder,
    )
    .into_result()
    .map_err(|error| {
        streamling_user_err!("table backend '{}' failed to start: {}", id, error.message)
    })?;
    Ok(PluginTables {
        name: format!("table backend '{id}'"),
        plugin,
    })
}

/// A pipeline's plugin table backend.
pub struct PluginTables {
    /// Names the backend in errors.
    name: String,
    plugin: TableBackendPluginFfiObj,
}

impl PluginTables {
    /// Whether its tables survive a restart.
    pub fn durable(&self) -> bool {
        self.plugin.durable()
    }

    pub(super) fn name(&self) -> &str {
        &self.name
    }

    pub(super) async fn open(&self) -> Result<Committed> {
        Ok(result(&self.name, self.plugin.open().await)?.into())
    }

    pub(super) async fn table(&self, table: &str) -> Result<Arc<dyn TableBackend>> {
        let name = format!("table '{table}'");
        let backend = result(&name, self.plugin.table(table.into()).await)?;
        Ok(Arc::new(PluginTable { name, backend }))
    }

    pub(super) async fn commit(
        &self,
        epoch: u64,
        live: Vec<String>,
        positions: Vec<SourcePosition>,
    ) -> Result<bool> {
        let live = live.into_iter().map(RString::from).collect();
        let positions = positions.into_iter().map(Into::into).collect();
        result(&self.name, self.plugin.commit(epoch, live, positions).await)
    }

    /// Await it until it resolves before asking again: dropping it can lose a
    /// wakeup.
    pub(super) fn checkpoint_wanted(&self) -> BoxFuture<'static, Result<()>> {
        let (name, wanted) = (self.name.clone(), self.plugin.checkpoint_wanted());
        Box::pin(async move { result(&name, wanted.await) })
    }
}

/// A table of a [`PluginTables`].
struct PluginTable {
    /// Names the table in errors.
    name: String,
    backend: TableBackendFfiObj,
}

fn result<T>(name: &str, result: RResult<T, PluginTableError>) -> Result<T> {
    result
        .into_result()
        .map_err(|error| StreamlingError::from(error).context(name.to_string()))
}

#[async_trait]
impl TableBackend for PluginTable {
    async fn open(&self) -> Result<StoredState> {
        Ok(result(&self.name, self.backend.open().await)?.into())
    }

    async fn create_namespace(&self, spec: &NamespaceSpec) -> Result<()> {
        result(
            &self.name,
            self.backend
                .create_namespace(FfiNamespaceSpec::from(spec))
                .await,
        )
    }

    async fn drop_namespace(&self, name: &str) -> Result<()> {
        result(&self.name, self.backend.drop_namespace(name.into()).await)
    }

    async fn begin(&self) -> Result<Box<dyn TableTransaction>> {
        let transaction = result(&self.name, self.backend.begin().await)?;
        Ok(Box::new(PluginTableTransaction {
            name: self.name.clone(),
            version: transaction.version(),
            transaction,
        }))
    }

    async fn lookup(
        &self,
        namespace: &str,
        keys: &RecordBatch,
        projection: &[usize],
        mark: Option<Mark>,
    ) -> Result<LookupRows> {
        let rows = self
            .backend
            .lookup(
                namespace.into(),
                keys.clone().into(),
                projection.iter().map(|&index| index as u64).collect(),
                mark.map(|mark| mark.0).into(),
            )
            .await;
        result(&self.name, rows)?.try_into()
    }

    async fn prepare(&self, epoch: u64) -> Result<()> {
        result(&self.name, self.backend.prepare(epoch).await)
    }

    async fn finalize(&self, horizon: Mark, trim: bool) -> Result<()> {
        result(&self.name, self.backend.finalize(horizon.0, trim).await)
    }

    async fn stats(&self) -> Result<Vec<NamespaceStats>> {
        Ok(result(&self.name, self.backend.stats().await)?
            .into_iter()
            .map(Into::into)
            .collect())
    }
}

struct PluginTableTransaction {
    name: String,
    version: Version,
    transaction: TableTransactionFfiObj,
}

#[async_trait]
impl TableTransaction for PluginTableTransaction {
    fn version(&self) -> Version {
        self.version
    }

    async fn get(&mut self, namespace: &str, keys: &RecordBatch) -> Result<LookupRows> {
        let rows = self
            .transaction
            .get(namespace.into(), keys.clone().into())
            .await;
        result(&self.name, rows)?.try_into()
    }

    async fn write(
        &mut self,
        namespace: &str,
        upserts: &RecordBatch,
        deletes: &RecordBatch,
    ) -> Result<RecordBatch> {
        let removed = self
            .transaction
            .write(
                namespace.into(),
                upserts.clone().into(),
                deletes.clone().into(),
            )
            .await;
        Ok(result(&self.name, removed)?.into())
    }

    async fn evict_below(
        &mut self,
        namespace: &str,
        column: &str,
        bound: &ScalarValue,
        inclusive: bool,
        limit: usize,
    ) -> Result<RecordBatch> {
        let evicted = self
            .transaction
            .evict_below(
                namespace.into(),
                column.into(),
                scalar_to_ffi(bound)?,
                inclusive,
                limit as u64,
            )
            .await;
        Ok(result(&self.name, evicted)?.into())
    }

    async fn scan(
        &mut self,
        namespace: &str,
        cursor: Option<ScanCursor>,
        limit: usize,
    ) -> Result<(RecordBatch, Option<ScanCursor>)> {
        let page = self
            .transaction
            .scan(
                namespace.into(),
                cursor.map(|ScanCursor(cursor)| RVec::from(cursor)).into(),
                limit as u64,
            )
            .await;
        let page = result(&self.name, page)?;
        Ok((
            page.rows.into(),
            page.next
                .into_option()
                .map(|cursor| ScanCursor(cursor.into())),
        ))
    }

    async fn set_meta(&mut self, key: &str, value: Vec<u8>) -> Result<()> {
        result(
            &self.name,
            self.transaction
                .set_meta(RString::from(key), value.into())
                .await,
        )
    }

    async fn commit(self: Box<Self>) -> Result<()> {
        let name = self.name;
        result(&name, self.transaction.commit().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::test_plugins::{self, plugin_tables};
    use streamling_plugin::table_store::testing::conformance::{self, BackendFactory};
    use streamling_plugin::table_store::testing::{
        EVICT_EAGERLY, FAIL_OPEN, MemoryDatabase, VOLATILE,
    };

    struct Factory(PluginTables);

    #[async_trait]
    impl BackendFactory for Factory {
        async fn create(&self, store: &str) -> Arc<dyn TableBackend> {
            self.0.table(store).await.unwrap()
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_plugin_backend_satisfies_the_backend_contract_through_ffi() {
        let volatile = plugin_tables("volatile", &[(VOLATILE, "")]);
        assert!(!volatile.durable());
        conformance::run(&Factory(volatile)).await;

        let evicting = plugin_tables("evicting", &[(EVICT_EAGERLY, "")]);
        assert!(evicting.durable());
        conformance::run(&Factory(evicting)).await;
        assert!(MemoryDatabase::of("evicting").cold_reads() > 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn plugin_errors_keep_their_retriable_flag() {
        for (failure, retriable, message) in [
            ("retriable", true, "connection refused"),
            ("fatal", false, "bad credentials"),
            ("panic", false, "open blew up"),
        ] {
            let tables = plugin_tables("errors", &[(FAIL_OPEN, failure)]);
            let err = tables.open().await.unwrap_err();
            assert_eq!(err.is_retriable(), retriable, "{err}");
            let err = err.to_string();
            assert!(err.contains(message), "{err}");
            assert!(err.contains("table backend 'test.table_backend'"), "{err}");
        }
    }

    #[test]
    fn an_unknown_backend_lists_the_loaded_ones() {
        test_plugins::install();
        let err = create_plugin_tables(
            "missing",
            TableBackendContext {
                application_id: "app".to_string(),
                definition: String::new(),
            },
            HashMap::new(),
            "app".to_string(),
            1,
            &ComponentScope::detached("test"),
        )
        .err()
        .expect("an unknown id is refused")
        .to_string();
        assert!(
            err.contains("no table backend 'missing'") && err.contains(test_plugins::TABLE_BACKEND),
            "{err}"
        );
    }
}
