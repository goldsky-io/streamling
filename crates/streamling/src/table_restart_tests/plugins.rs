//! A plugin source of the same rows as the other sources, and a plugin transform.

use super::{ROWS, Row, row};
use async_trait::async_trait;
use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use streamling_plugin::api::{PluginStateBackendFactory, SupportsGracefulShutdown};
use streamling_plugin::ffi::PluginMetricsRecorder;
use streamling_plugin::{
    CheckpointEpoch, PluginError, PluginStateBackend, RestorableSource, SourcePlugin,
    TransformPlugin, init_plugin, register_plugin_source, register_plugin_transform,
};

fn schema() -> SchemaRef {
    let numbers = ["seq", "id", "k", "num"].map(|name| Field::new(name, DataType::Int64, false));
    let op = Field::new("_gs_op", DataType::Utf8, false);
    Arc::new(Schema::new([numbers.to_vec(), vec![op]].concat()))
}

/// One row per batch.
struct Rows {
    state: Arc<PluginStateBackend<u64>>,
    next: AtomicU64,
    /// Its position at each marker, which it saves on the finalizer.
    marked: Mutex<BTreeMap<u64, u64>>,
    bounded: bool,
    running: AtomicBool,
    restorable: bool,
}

impl Rows {
    fn new(
        _: PluginAsyncRuntimeObj,
        state: PluginStateBackendFactory,
        _: PluginMetricsRecorder,
        options: HashMap<String, String>,
    ) -> Self {
        Self {
            state: state.create(),
            next: AtomicU64::new(0),
            marked: Mutex::default(),
            bounded: options["mode"] == "bounded",
            running: AtomicBool::new(true),
            restorable: !options.contains_key("silent"),
        }
    }
}

#[async_trait]
impl SupportsGracefulShutdown for Rows {
    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
    async fn terminate(&self) -> Result<(), PluginError> {
        self.running.store(false, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl SourcePlugin for Rows {
    async fn initialize(&self) -> Result<(), PluginError> {
        let next = self.state.get().await.map_err(PluginError::State)?;
        self.next.store(next.unwrap_or(0), Ordering::SeqCst);
        Ok(())
    }
    fn output_schema(&self) -> Result<SchemaRef, PluginError> {
        Ok(schema())
    }
    async fn generate_batch(&self) -> Result<RecordBatch, PluginError> {
        let next = self.next.load(Ordering::SeqCst);
        // The SDK may drop the last batch of a stopped source that reports no position.
        let end = ROWS as u64 - u64::from(self.restorable);
        if self.bounded && next >= end {
            self.running.store(false, Ordering::SeqCst);
        }
        if next == ROWS as u64 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            return Ok(RecordBatch::new_empty(schema()));
        }
        self.next.store(next + 1, Ordering::SeqCst);
        let Row { seq, id, k, num } = row(next);
        let numbers = [seq, id, k, num]
            .map(|number| Arc::new(Int64Array::from(vec![number as i64])) as _)
            .to_vec();
        let op = Arc::new(StringArray::from(vec!["i"])) as _;
        RecordBatch::try_new(schema(), [numbers, vec![op]].concat())
            .map_err(PluginError::ArrowError)
    }
    async fn process_checkpoint_marker(&self, epoch: CheckpointEpoch) -> Result<(), PluginError> {
        let next = self.next.load(Ordering::SeqCst);
        self.marked.lock().unwrap().insert(epoch.0, next);
        Ok(())
    }
    async fn process_checkpoint_finalizer(
        &self,
        epoch: CheckpointEpoch,
    ) -> Result<(), PluginError> {
        let next = self.marked.lock().unwrap().remove(&epoch.0);
        match next {
            Some(next) => self.state.put(next).await.map_err(PluginError::State),
            None => Ok(()),
        }
    }
    fn restorable(&self) -> Option<&dyn RestorableSource> {
        self.restorable.then_some(self)
    }
}

#[async_trait]
impl RestorableSource for Rows {
    async fn position(&self) -> Result<Value, PluginError> {
        Ok(self.next.load(Ordering::SeqCst).into())
    }
}

/// Passes its rows on.
struct Same {
    schema: SchemaRef,
    keeps_state: bool,
    running: AtomicBool,
}

impl Same {
    fn new(
        schema: SchemaRef,
        _: PluginAsyncRuntimeObj,
        _: PluginStateBackendFactory,
        _: PluginMetricsRecorder,
        options: HashMap<String, String>,
    ) -> Self {
        let keeps_state = options.contains_key("stateful");
        Self {
            schema,
            keeps_state,
            running: AtomicBool::new(true),
        }
    }
}

#[async_trait]
impl SupportsGracefulShutdown for Same {
    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
    async fn terminate(&self) -> Result<(), PluginError> {
        self.running.store(false, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl TransformPlugin for Same {
    async fn initialize(&self) -> Result<(), PluginError> {
        Ok(())
    }
    fn output_schema(&self) -> Result<SchemaRef, PluginError> {
        Ok(self.schema.clone())
    }
    async fn process_batch(&self, data: RecordBatch) -> Result<RecordBatch, PluginError> {
        Ok(data)
    }
    async fn process_checkpoint_marker(&self, _: CheckpointEpoch) -> Result<(), PluginError> {
        Ok(())
    }
    async fn process_checkpoint_finalizer(&self, _: CheckpointEpoch) -> Result<(), PluginError> {
        Ok(())
    }
    fn keeps_state(&self) -> bool {
        self.keeps_state
    }
}

register_plugin_source!("restart", "rows", Rows);
register_plugin_transform!("restart", "same", Same);
init_plugin!();
