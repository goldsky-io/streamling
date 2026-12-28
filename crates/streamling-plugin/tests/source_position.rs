//! What a source tells a host whose pipeline has tables on a durable backend
//! about its position, and that neither an older host nor an older SDK notices.

use abi_stable::external_types::crossbeam_channel::{self, RReceiver};
use abi_stable::nonexhaustive_enum::NonExhaustive;
use abi_stable::std_types::RResult;
use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;
use streamling_config::StateBackendConfig;
use streamling_plugin::api::SupportsGracefulShutdown;
use streamling_plugin::r#async::DirectTokioProxy;
use streamling_plugin::ffi::{PluginMetricsChannel, PluginMsg_NE};
use streamling_plugin::{
    CheckpointEpoch, PluginChannel, PluginChannels, PluginCheckpointEpoch, PluginError,
    PluginInstanceContext, PluginLabel, PluginMsg, PluginOptions, PluginResult, PluginStateBackend,
    PluginStateBackendConfig, RestorableSource, SourcePlugin, api::PluginStateBackendFactory,
    source_generator,
};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]))
}

/// Emits the numbers from its position up to `end`, one per batch.
struct Numbers {
    state: Arc<PluginStateBackend<i64>>,
    next: AtomicI64,
    end: i64,
}

#[async_trait]
impl SupportsGracefulShutdown for Numbers {
    fn is_running(&self) -> bool {
        self.next.load(Ordering::SeqCst) < self.end
    }
    async fn terminate(&self) -> Result<(), PluginError> {
        self.next.store(self.end, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl SourcePlugin for Numbers {
    async fn initialize(&self) -> Result<(), PluginError> {
        let next = self.state.get().await.map_err(PluginError::State)?;
        self.next.store(next.unwrap_or(0), Ordering::SeqCst);
        Ok(())
    }
    fn output_schema(&self) -> Result<SchemaRef, PluginError> {
        Ok(schema())
    }
    fn labels(&self) -> Vec<PluginLabel> {
        vec![PluginLabel::new("chain", "test")]
    }
    async fn generate_batch(&self) -> Result<RecordBatch, PluginError> {
        let next = self.next.fetch_add(1, Ordering::SeqCst);
        let column = Arc::new(Int64Array::from(vec![next]));
        RecordBatch::try_new(schema(), vec![column]).map_err(PluginError::ArrowError)
    }
    async fn process_checkpoint_marker(&self, _: CheckpointEpoch) -> Result<(), PluginError> {
        Ok(())
    }
    async fn process_checkpoint_finalizer(&self, _: CheckpointEpoch) -> Result<(), PluginError> {
        Ok(())
    }
    fn restorable(&self) -> Option<&dyn RestorableSource> {
        Some(self)
    }
}

#[async_trait]
impl RestorableSource for Numbers {
    async fn position(&self) -> Result<Value, PluginError> {
        Ok(json!(self.next.load(Ordering::SeqCst)))
    }
}

const STATE: &str = r#"{"backend_type":"InMemory","postgres":null,"sqlite":null}"#;

/// `committed`: the positions in the last commit of the tables, if there are any.
fn config(committed: Option<Value>) -> PluginStateBackendConfig {
    let config =
        PluginStateBackendConfig::new("app".to_string(), "numbers".to_string(), STATE.to_string());
    match committed {
        Some(positions) => {
            let positions = serde_json::from_value(positions).unwrap();
            config.with_committed_positions(&positions).unwrap()
        }
        None => config,
    }
}

fn channels(output: usize) -> PluginChannels {
    PluginChannels {
        input: PluginChannel::new(crossbeam_channel::bounded(8)),
        output: PluginChannel::new(crossbeam_channel::bounded(output)),
        metrics: PluginMetricsChannel::new(crossbeam_channel::bounded(64)),
    }
}

/// Starts a source of the numbers below 3 with a marker waiting for it.
fn start(config: PluginStateBackendConfig, channels: &PluginChannels) -> PluginResult {
    let result = source_generator(
        "numbers".into(),
        |_, state, _, _| {
            Ok(Arc::new(Numbers {
                state: state.create(),
                next: AtomicI64::new(0),
                end: 3,
            }) as _)
        },
        PluginOptions::new(HashMap::new()),
        DirectTokioProxy::new().into_async_runtime_obj(),
        config,
        channels.clone(),
    );
    let epoch = PluginCheckpointEpoch(1);
    for message in [PluginMsg::Init, PluginMsg::CheckpointMarker { epoch }] {
        let message = NonExhaustive::new(message);
        channels.input.sender.try_send(message).unwrap();
    }
    result.unwrap()
}

/// Everything the source sends until it completes, in order.
async fn sent(result: PluginResult, channels: &PluginChannels) -> Vec<String> {
    let (ended, sent) = tokio::join!(
        tokio::spawn(result.execution_future),
        received(&channels.output.receiver)
    );
    assert!(matches!(ended.unwrap(), RResult::ROk(())));
    sent
}

async fn received(output: &RReceiver<PluginMsg_NE>) -> Vec<String> {
    let mut sent = Vec::new();
    loop {
        let Ok(message) = output.try_recv() else {
            tokio::time::sleep(Duration::from_millis(1)).await;
            continue;
        };
        sent.push(match message.into_enum().unwrap() {
            PluginMsg::NextBatch { data } => match data.position() {
                Some(position) => format!("position {}", position.unwrap()),
                None => {
                    let batch = RecordBatch::from(data);
                    assert_eq!(batch.schema(), schema());
                    let numbers = batch.column(0).as_any().downcast_ref::<Int64Array>();
                    format!("rows {:?}", numbers.unwrap().values().to_vec())
                }
            },
            PluginMsg::CheckpointMarker { epoch } => format!("marker {}", epoch.0),
            PluginMsg::Terminate => return sent,
            message => panic!("{message:?}"),
        });
    }
}

fn labels(result: &PluginResult) -> Vec<&str> {
    result.labels.iter().map(|l| l.key.as_str()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_reports_its_position_with_each_marker_and_at_its_end() {
    let channels = channels(16);
    let mut result = start(config(Some(json!({}))), &channels);
    assert!(result.take_restorable());
    assert_eq!(labels(&result), ["chain"]);
    assert_eq!(
        sent(result, &channels).await,
        [
            "rows [0]",
            "position 1",
            "marker 1",
            "rows []",
            "rows [1]",
            "rows [2]",
            "position 3"
        ]
    );
}

/// A host that predates positions, or has no durable tables, asks for none: it
/// would take the empty batch for rows, and the label for one of the plugin's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_that_does_not_ask_gets_no_position() {
    let channels = channels(16);
    let mut result = start(config(None), &channels);
    assert_eq!(labels(&result), ["chain"]);
    assert!(!result.take_restorable());
    assert_eq!(
        sent(result, &channels).await,
        ["rows [0]", "marker 1", "rows []", "rows [1]", "rows [2]"]
    );
}

/// An SDK that predates positions reads the state backend's configuration only.
#[test]
fn an_older_sdk_reads_the_config_that_has_positions() {
    let config = config(Some(json!({"numbers": 7})));
    assert!(config.serialized_config.contains("7"));
    let read = |json: &str| {
        let config: StateBackendConfig = serde_json::from_str(json).unwrap();
        serde_json::to_value(config).unwrap()
    };
    assert_eq!(read(&config.serialized_config), read(STATE));
}

/// The host got every row that the last position covers, though its last batch had
/// to wait for room.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_finished_source_waits_for_room_for_its_last_batch() {
    let channels = channels(1);
    let result = start(config(Some(json!({}))), &channels);
    // Fills the only slot with the first batch, and then the source runs out.
    let running = tokio::spawn(result.execution_future);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let sent = received(&channels.output.receiver).await;
    assert_eq!(sent[sent.len() - 2..], ["rows [2]", "position 3"]);
    assert!(matches!(running.await.unwrap(), RResult::ROk(())));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_starts_at_the_position_in_the_tables() {
    let channels = channels(16);
    let result = start(config(Some(json!({"numbers": 2}))), &channels);
    let sent = sent(result, &channels).await;
    assert_eq!(sent, ["rows [2]", "position 3", "marker 1", "position 3"]);
}

/// Until the source writes the key: the state backend has the newer value then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_state_of_an_instance_starts_as_the_tables_have_it() {
    let committed = json!({"numbers": 1, "numbers[1]": 11});
    let context = PluginInstanceContext {
        reference_name: "numbers".into(),
        partition_index: 1,
        partition_count: 2,
    };
    let factory = PluginStateBackendFactory::for_partition(config(Some(committed)), &context);
    assert!(factory.has_durable_tables());
    let own = factory.create::<i64>();
    let shared = factory.create_shared::<i64>();
    assert_eq!(own.get().await.unwrap(), Some(11));
    assert_eq!(shared.get().await.unwrap(), Some(1));
    assert_eq!(own.get_kv("other").await.unwrap(), None);

    own.put(12).await.unwrap();
    assert_eq!(factory.create::<i64>().get().await.unwrap(), Some(12));
    assert_eq!(shared.get().await.unwrap(), Some(1));
    shared.remove().await.unwrap();
    assert_eq!(shared.get().await.unwrap(), None);
}
