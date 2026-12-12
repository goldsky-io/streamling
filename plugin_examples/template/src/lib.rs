use arrow::array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use streamling_plugin::api::{PluginStateBackendFactory, SupportsGracefulShutdown};
use streamling_plugin::ffi::PluginMetricsRecorder;
use streamling_plugin::{
    CheckpointEpoch, PluginError, SinkPlugin, init_plugin_with_async_runtime, register_plugin_sink,
};
use tracing::info;

/// Minimal example sink plugin that logs batch row counts and checkpoint markers.
pub struct LogSink {
    _rt: streamling_plugin::r#async::PluginAsyncRuntimeObj,
    schema: SchemaRef,
    options: HashMap<String, String>,
    running: Arc<AtomicBool>,
    _state_backend_factory: PluginStateBackendFactory,
    metrics_recorder: PluginMetricsRecorder,
}

impl LogSink {
    pub fn new(
        schema: SchemaRef,
        rt: streamling_plugin::r#async::PluginAsyncRuntimeObj,
        state_backend_factory: PluginStateBackendFactory,
        metrics_recorder: PluginMetricsRecorder,
        options: HashMap<String, String>,
    ) -> Self {
        Self {
            _rt: rt,
            schema,
            options,
            running: Arc::new(AtomicBool::new(true)),
            _state_backend_factory: state_backend_factory,
            metrics_recorder,
        }
    }
}

#[async_trait]
impl SupportsGracefulShutdown for LogSink {
    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    async fn terminate(&self) -> Result<(), PluginError> {
        self.running.store(false, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl SinkPlugin for LogSink {
    async fn initialize(&self) -> Result<(), PluginError> {
        info!(
            schema_fields = self.schema.fields().len(),
            option_count = self.options.len(),
            "Initialized template.log_sink"
        );
        Ok(())
    }

    async fn process_batch(&self, batch: RecordBatch) -> Result<(), PluginError> {
        let rows = batch.num_rows();
        self.metrics_recorder
            .record_count("template_log_sink_rows", rows as u64);
        info!(rows, "Processed batch in template.log_sink");
        Ok(())
    }

    async fn process_checkpoint_marker(&self, epoch: CheckpointEpoch) -> Result<(), PluginError> {
        info!(epoch = epoch.0, "Checkpoint marker in template.log_sink");
        Ok(())
    }

    async fn process_checkpoint_finalizer(
        &self,
        epoch: CheckpointEpoch,
    ) -> Result<(), PluginError> {
        info!(epoch = epoch.0, "Checkpoint finalizer in template.log_sink");
        Ok(())
    }
}

register_plugin_sink!("template", "log_sink", LogSink);
init_plugin_with_async_runtime!();

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn library_exports_are_linked() {
        assert_eq!(std::mem::size_of::<LogSink>() > 0, true);
    }
}
