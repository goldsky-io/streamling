use crate::app_config::AppConfig;
use crate::error::Result;
use crate::streamling_user_err;
use abi_stable::derive_macro_reexports::NonExhaustive;
use abi_stable::traits::IntoReprC;
use crossbeam::channel::RecvTimeoutError;
use std::collections::HashMap;
use std::time::Duration;
use streamling_config::preprocessors::{Preprocessor, PreprocessorError};
pub use streamling_plugin::PluginMsg;
use streamling_plugin::ffi::PluginMsg_NE;
use streamling_plugin::{PluginChannel, PluginChannels};
use tokio_util::task::AbortOnDropHandle;
use tracing::warn;

use super::{ExecutionFuture, create_preprocessor_plugin, registered_plugin_ids};

/// Preprocessor option that bounds how long the host waits for the plugin's
/// Topology response, in whole seconds.
pub const TOPOLOGY_RESPONSE_TIMEOUT_SECS_OPTION: &str = "topology_response_timeout_secs";

/// Applies when a preprocessor does not set
/// [`TOPOLOGY_RESPONSE_TIMEOUT_SECS_OPTION`]. Generous because dataset
/// preprocessors legitimately make API calls.
const DEFAULT_TOPOLOGY_RESPONSE_TIMEOUT: Duration = Duration::from_secs(120);

/// How long the host waits for a plugin to exit once it should be ending:
/// after it closed its output (to report its exit reason) or after Terminate
/// following its answer. A plugin that keeps running must not park startup.
const EXIT_GRACE: Duration = Duration::from_secs(5);

pub struct PluginPreprocessorAdapter {
    app_config: AppConfig,
    plugin_type: String,
    options: HashMap<String, String>,
    topology_response_timeout: Duration,
}

impl PluginPreprocessorAdapter {
    pub fn new(app_config: AppConfig, plugin_type: String) -> Result<Self> {
        let options = app_config
            .plugin
            .preprocessor_options
            .get(&plugin_type)
            .cloned()
            .unwrap_or_default();
        let topology_response_timeout = topology_response_timeout(&options).map_err(|reason| {
            streamling_user_err!(
                "invalid preprocessor option '{}' for preprocessor '{}': {}",
                TOPOLOGY_RESPONSE_TIMEOUT_SECS_OPTION,
                plugin_type,
                reason
            )
        })?;
        Ok(Self {
            app_config,
            plugin_type,
            options,
            topology_response_timeout,
        })
    }
}

/// Reads [`TOPOLOGY_RESPONSE_TIMEOUT_SECS_OPTION`]; an invalid value is an
/// error so a typo never silently falls back to the default.
fn topology_response_timeout(
    options: &HashMap<String, String>,
) -> std::result::Result<Duration, String> {
    let Some(raw) = options.get(TOPOLOGY_RESPONSE_TIMEOUT_SECS_OPTION) else {
        return Ok(DEFAULT_TOPOLOGY_RESPONSE_TIMEOUT);
    };
    match raw.parse::<u64>() {
        Ok(secs) if secs > 0 => Ok(Duration::from_secs(secs)),
        _ => Err(format!(
            "expected a positive integer number of seconds, got '{raw}'"
        )),
    }
}

#[async_trait::async_trait]
impl Preprocessor for PluginPreprocessorAdapter {
    async fn preprocess_topology(
        &self,
        config: String,
    ) -> std::result::Result<String, PreprocessorError> {
        let reference_name = format!("preprocessor_{}", self.plugin_type);
        let plugin = create_preprocessor_plugin(
            &self.app_config,
            reference_name,
            self.plugin_type.clone(),
            self.options.clone(),
        )
        .map_err(|e| PreprocessorError::PluginError(format!("{}", e)))?;

        exchange_topology(
            &self.plugin_type,
            plugin.execution_future,
            plugin.channels,
            config,
            self.topology_response_timeout,
        )
        .await
    }
}

/// Drives one Topology request/response with a running preprocessor plugin,
/// then terminates it and awaits its execution future.
async fn exchange_topology(
    plugin_type: &str,
    execution_future: ExecutionFuture,
    channels: PluginChannels,
    config: String,
    topology_response_timeout: Duration,
) -> std::result::Result<String, PreprocessorError> {
    // Spawn the execution future so the dispatcher starts running immediately.
    // Sanctioned: structured concurrency — the task is awaited on success and
    // aborted on drop by every early return (runs pre-pipeline, no controller
    // yet).
    #[allow(clippy::disallowed_methods)]
    let execution_handle = AbortOnDropHandle::new(tokio::spawn(execution_future));

    // Drop the channel halves we don't use. The host only sends on input and
    // receives on output. Keeping our copy of output.sender alive would prevent
    // recv() from returning RecvError if the plugin panics, causing a deadlock.
    // Explicit drops: a `_` pattern would keep the field alive in `channels`.
    let PluginChannels {
        input,
        output,
        metrics,
    } = channels;
    let PluginChannel {
        sender: input_sender,
        receiver: input_receiver,
    } = input;
    let PluginChannel {
        sender: output_sender,
        receiver: output_receiver,
    } = output;
    drop((input_receiver, output_sender, metrics));

    // Send Topology config. Bounded: the channel is freshly created, so a
    // refused send means the dispatcher never started consuming — error
    // out instead of parking startup (§1.2).
    input_sender
        .send_timeout(
            NonExhaustive::new(PluginMsg::Topology {
                config: config.into_c(),
            }),
            Duration::from_secs(5),
        )
        .map_err(|e| PreprocessorError::PluginError(format!("Failed to send Topology: {}", e)))?;

    // Wait for the Topology response, bounded: a preprocessor that never
    // responds (bug, wedged API call inside the plugin) used to stall
    // startup forever — and no signal handling exists yet at this point,
    // so SIGTERM was unobservable. Off the async thread: on a current-thread
    // runtime a blocking wait would starve the plugin's execution future.
    let response = tokio::task::spawn_blocking(move || {
        output_receiver.recv_timeout(topology_response_timeout)
    })
    .await
    .map_err(|e| {
        PreprocessorError::PluginError(format!("Topology response wait panicked: {}", e))
    })?;
    let result_config = match response {
        Ok(response) => decode_topology_response(response),
        Err(RecvTimeoutError::Timeout) => Err(PreprocessorError::PluginError(format!(
            "No topology response from preprocessor '{}' within {:?}; raise its preprocessor option '{}' if it needs longer",
            plugin_type, topology_response_timeout, TOPOLOGY_RESPONSE_TIMEOUT_SECS_OPTION
        ))),
        // A plugin normally drops its output sender only when its execution
        // ends, but a buggy one can drop it and keep running.
        Err(RecvTimeoutError::Disconnected) => {
            let outcome = match tokio::time::timeout(EXIT_GRACE, execution_handle).await {
                Ok(Ok(Ok(()))) => "it exited cleanly".to_string(),
                Ok(Ok(Err(e))) => format!("it failed: {}", e),
                Ok(Err(e)) => format!("it panicked: {}", e),
                // Dropping the handle aborts the task; Terminate reaches a
                // plugin blocked in a synchronous wait, which abort cannot.
                Err(_) => {
                    let _ = input_sender.try_send(NonExhaustive::new(PluginMsg::Terminate));
                    format!("it did not exit within {:?}", EXIT_GRACE)
                }
            };
            return Err(PreprocessorError::PluginError(format!(
                "Preprocessor '{}' closed its output without a topology response; {}",
                plugin_type, outcome
            )));
        }
    };
    let result_config = match result_config {
        Ok(config) => config,
        Err(e) => {
            // Abort cannot interrupt a plugin blocked in a synchronous wait for
            // Terminate (e.g. one that answered just after the timeout), and the
            // plugin's own input sender keeps that wait connected.
            let _ = input_sender.try_send(NonExhaustive::new(PluginMsg::Terminate));
            return Err(e);
        }
    };

    // Send Terminate. Bounded: a preprocessor wedged mid-Topology with a
    // full input channel must not park startup forever (§1.2) — the
    // execution-future await below has its own error path.
    let _ = input_sender.send_timeout(
        NonExhaustive::new(PluginMsg::Terminate),
        Duration::from_secs(5),
    );

    // The answer already arrived, so a plugin that ignores Terminate is
    // dropped (aborting its task) rather than failing startup.
    match tokio::time::timeout(EXIT_GRACE, execution_handle).await {
        Ok(joined) => {
            joined
                .map_err(|e| {
                    PreprocessorError::PluginError(format!("Plugin execution panicked: {}", e))
                })?
                .map_err(|e| {
                    PreprocessorError::PluginError(format!("Plugin execution failed: {}", e))
                })?;
        }
        Err(_) => warn!(
            preprocessor_id = %plugin_type,
            "Preprocessor '{}' did not exit within {:?} of Terminate; cancelling it",
            plugin_type,
            EXIT_GRACE
        ),
    }

    Ok(result_config)
}

fn decode_topology_response(
    response: PluginMsg_NE,
) -> std::result::Result<String, PreprocessorError> {
    match response.into_enum() {
        Ok(PluginMsg::Topology { config }) => Ok(config.into_string()),
        Ok(PluginMsg::Error { message }) => {
            Err(PreprocessorError::PluginError(message.into_string()))
        }
        Ok(other) => Err(PreprocessorError::PluginError(format!(
            "Expected Topology response, got: {:?}",
            other
        ))),
        Err(_) => Err(PreprocessorError::PluginError(
            "Malformed message wrapper".to_string(),
        )),
    }
}

/// Builds registered preprocessors in configured order.
///
/// Unknown ids are skipped so shared configuration remains compatible with
/// older plugin bundles. The warning keeps the mismatch visible to callers.
///
/// Fails when a preprocessor's options are invalid, so a bad value surfaces at
/// startup instead of being replaced by a default.
pub fn build_plugin_preprocessors(app_config: &AppConfig) -> Result<Vec<Box<dyn Preprocessor>>> {
    let registered = registered_plugin_ids();
    let (available, skipped) =
        split_available_preprocessor_ids(&app_config.plugin.preprocessor_ids, &registered);

    for id in &skipped {
        warn!(
            preprocessor_id = %id,
            "Preprocessor '{}' is not registered by any loaded plugin; skipping it. Registered plugin ids: [{}]",
            id,
            registered.join(", ")
        );
    }

    available
        .into_iter()
        .map(|id| {
            PluginPreprocessorAdapter::new(app_config.clone(), id)
                .map(|adapter| Box::new(adapter) as Box<dyn Preprocessor>)
        })
        .collect()
}

/// Partitions ids without changing their configured order.
fn split_available_preprocessor_ids(
    configured: &[String],
    registered: &[String],
) -> (Vec<String>, Vec<String>) {
    configured
        .iter()
        .cloned()
        .partition(|id| registered.contains(id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::create_channels_with_caps;

    fn options(value: Option<&str>) -> HashMap<String, String> {
        value
            .map(|v| {
                HashMap::from([(
                    TOPOLOGY_RESPONSE_TIMEOUT_SECS_OPTION.to_string(),
                    v.to_string(),
                )])
            })
            .unwrap_or_default()
    }

    #[test]
    fn topology_response_timeout_defaults_when_absent() {
        assert_eq!(
            topology_response_timeout(&options(None)),
            Ok(Duration::from_secs(120))
        );
    }

    #[test]
    fn topology_response_timeout_reads_configured_seconds() {
        assert_eq!(
            topology_response_timeout(&options(Some("600"))),
            Ok(Duration::from_secs(600))
        );
    }

    #[test]
    fn topology_response_timeout_rejects_invalid_values() {
        for raw in ["0", "-5", "", "10s", "1.5", " 60"] {
            let err = topology_response_timeout(&options(Some(raw)))
                .expect_err(&format!("'{raw}' must be rejected"));
            assert!(
                err.contains(&format!("'{raw}'")),
                "error names the value: {err}"
            );
        }
    }

    #[test]
    fn adapter_with_invalid_timeout_option_is_a_config_error() {
        let mut app_config = AppConfig::load().expect("embedded config must load");
        app_config
            .plugin
            .preprocessor_options
            .insert("some_preprocessor".to_string(), options(Some("ten")));

        let err = PluginPreprocessorAdapter::new(app_config, "some_preprocessor".to_string())
            .err()
            .expect("invalid option must fail construction");
        assert!(
            !err.is_internal(),
            "a bad option is the user's error: {err}"
        );
        let err = err.to_string();
        assert!(err.contains(TOPOLOGY_RESPONSE_TIMEOUT_SECS_OPTION), "{err}");
        assert!(err.contains("some_preprocessor"), "{err}");
        assert!(err.contains("'ten'"), "{err}");
    }

    /// In-process stand-in for a preprocessor plugin: echoes the Topology
    /// config back after `delay`, then waits for Terminate.
    fn fake_preprocessor(delay: Duration) -> (ExecutionFuture, PluginChannels) {
        let channels = create_channels_with_caps(1, 1, 1);
        let input_receiver = channels.input.receiver.clone();
        let output_sender = channels.output.sender.clone();
        let execution_future: ExecutionFuture = Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let msg = input_receiver.recv().map_err(|e| e.to_string())?;
                let Ok(PluginMsg::Topology { config }) = msg.into_enum() else {
                    return Err("expected Topology".to_string());
                };
                std::thread::sleep(delay);
                // The host may already have given up and dropped its receiver.
                let _ = output_sender.send_timeout(
                    NonExhaustive::new(PluginMsg::Topology { config }),
                    Duration::from_secs(5),
                );
                // Returns on Terminate, or once the host drops its sender.
                let _ = input_receiver.recv();
                Ok(())
            })
            .await
            .map_err(|e| e.to_string())?
        });
        (execution_future, channels)
    }

    /// Current-thread runtime: the wait for the response must not block the
    /// only thread the plugin's execution future can run on.
    #[tokio::test]
    async fn preprocessor_faster_than_timeout_succeeds() {
        let (execution_future, channels) = fake_preprocessor(Duration::ZERO);
        let result = exchange_topology(
            "fast_preprocessor",
            execution_future,
            channels,
            "topology".to_string(),
            Duration::from_secs(5),
        )
        .await
        .expect("response arrives within the timeout");
        assert_eq!(result, "topology");
    }

    #[tokio::test]
    async fn preprocessor_slower_than_timeout_fails_naming_it_and_the_timeout() {
        let (execution_future, channels) = fake_preprocessor(Duration::from_millis(500));
        let err = exchange_topology(
            "slow_preprocessor",
            execution_future,
            channels,
            "topology".to_string(),
            Duration::from_millis(50),
        )
        .await
        .expect_err("response arrives after the timeout")
        .to_string();
        assert!(err.contains("'slow_preprocessor'"), "{err}");
        assert!(err.contains("within 50ms"), "{err}");
        assert!(err.contains(TOPOLOGY_RESPONSE_TIMEOUT_SECS_OPTION), "{err}");
    }

    #[tokio::test]
    async fn timed_out_preprocessor_execution_is_cancelled() {
        let channels = create_channels_with_caps(1, 1, 1);
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();
        let execution_future: ExecutionFuture = Box::pin(async move {
            let _dropped_on_cancel = dropped_tx;
            tokio::time::sleep(Duration::from_secs(3600)).await;
            Ok(())
        });

        exchange_topology(
            "wedged_preprocessor",
            execution_future,
            channels,
            "topology".to_string(),
            Duration::from_millis(50),
        )
        .await
        .expect_err("no response arrives");

        tokio::time::timeout(Duration::from_secs(5), dropped_rx)
            .await
            .expect("the execution future is dropped after the timeout")
            .expect_err("the future is cancelled, not completed");
    }

    /// A plugin that blocks its thread (abort cannot interrupt it), answers
    /// after the host gave up, then parks in a blocking wait for Terminate.
    /// Like a real plugin it holds its own input sender, so the host dropping
    /// its sender never disconnects that wait.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn late_responding_preprocessor_is_terminated() {
        let channels = create_channels_with_caps(1, 1, 1);
        let plugin_side = channels.clone();
        let (outcome_tx, outcome_rx) = std::sync::mpsc::channel();
        let execution_future: ExecutionFuture = Box::pin(async move {
            let msg = plugin_side
                .input
                .receiver
                .recv()
                .map_err(|e| e.to_string())?;
            let Ok(PluginMsg::Topology { config }) = msg.into_enum() else {
                return Err("expected Topology".to_string());
            };
            std::thread::sleep(Duration::from_secs(1));
            let _ = plugin_side
                .output
                .sender
                .try_send(NonExhaustive::new(PluginMsg::Topology { config }));
            let next = plugin_side
                .input
                .receiver
                .recv_timeout(Duration::from_secs(5))
                .map(|m| matches!(m.into_enum(), Ok(PluginMsg::Terminate)));
            let _ = outcome_tx.send(next);
            Ok(())
        });

        exchange_topology(
            "late_preprocessor",
            execution_future,
            channels,
            "topology".to_string(),
            Duration::from_millis(250),
        )
        .await
        .expect_err("the response arrives after the timeout");

        let outcome =
            tokio::task::spawn_blocking(move || outcome_rx.recv_timeout(Duration::from_secs(10)))
                .await
                .expect("wait task")
                .expect("the plugin reports what ended its wait");
        assert_eq!(
            outcome,
            Ok(true),
            "the plugin must receive Terminate, not wait out its timeout"
        );
    }

    #[tokio::test]
    async fn preprocessor_exiting_without_response_reports_its_error() {
        let channels = create_channels_with_caps(1, 1, 1);
        let input_receiver = channels.input.receiver.clone();
        let output_sender = channels.output.sender.clone();
        let execution_future: ExecutionFuture = Box::pin(async move {
            let _output_sender = output_sender;
            tokio::task::spawn_blocking(move || input_receiver.recv())
                .await
                .map_err(|e| e.to_string())?
                .map_err(|e| e.to_string())?;
            Err("schema registry unreachable".to_string())
        });

        let err = exchange_topology(
            "failing_preprocessor",
            execution_future,
            channels,
            "topology".to_string(),
            Duration::from_secs(5),
        )
        .await
        .expect_err("the plugin exits without a response")
        .to_string();
        assert!(err.contains("'failing_preprocessor'"), "{err}");
        assert!(err.contains("schema registry unreachable"), "{err}");
    }

    #[tokio::test(start_paused = true)]
    async fn preprocessor_closing_output_without_exiting_is_cancelled() {
        let channels = create_channels_with_caps(1, 1, 1);
        let input_receiver = channels.input.receiver.clone();
        let output_sender = channels.output.sender.clone();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();
        let execution_future: ExecutionFuture = Box::pin(async move {
            let _dropped_on_cancel = dropped_tx;
            let _input_receiver = input_receiver;
            drop(output_sender);
            std::future::pending::<()>().await;
            Ok(())
        });

        let err = tokio::time::timeout(
            Duration::from_secs(60),
            exchange_topology(
                "closed_output_preprocessor",
                execution_future,
                channels,
                "topology".to_string(),
                Duration::from_secs(120),
            ),
        )
        .await
        .expect("the host must not wait unbounded for a plugin that closed its output")
        .expect_err("no response arrives")
        .to_string();
        assert!(err.contains("'closed_output_preprocessor'"), "{err}");
        assert!(
            err.contains("closed its output without a topology response"),
            "{err}"
        );
        assert!(err.contains("did not exit within 5s"), "{err}");

        dropped_rx
            .await
            .expect_err("the execution future is cancelled, not completed");
    }

    #[tokio::test(start_paused = true)]
    async fn preprocessor_ignoring_terminate_after_answering_is_cancelled() {
        let channels = create_channels_with_caps(1, 1, 1);
        let input_receiver = channels.input.receiver.clone();
        let output_sender = channels.output.sender.clone();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();
        let execution_future: ExecutionFuture = Box::pin(async move {
            let _dropped_on_cancel = dropped_tx;
            let _input_receiver = input_receiver.clone();
            let _output_sender = output_sender.clone();
            tokio::task::spawn_blocking(move || {
                let msg = input_receiver.recv().map_err(|e| e.to_string())?;
                let Ok(PluginMsg::Topology { config }) = msg.into_enum() else {
                    return Err("expected Topology".to_string());
                };
                output_sender
                    .try_send(NonExhaustive::new(PluginMsg::Topology { config }))
                    .map_err(|e| e.to_string())
            })
            .await
            .map_err(|e| e.to_string())??;
            std::future::pending::<()>().await;
            Ok(())
        });

        let result = tokio::time::timeout(
            Duration::from_secs(60),
            exchange_topology(
                "deaf_preprocessor",
                execution_future,
                channels,
                "topology".to_string(),
                Duration::from_secs(120),
            ),
        )
        .await
        .expect("the host must not wait unbounded for a plugin that ignores Terminate")
        .expect("the topology already arrived");
        assert_eq!(result, "topology");

        dropped_rx
            .await
            .expect_err("the execution future is cancelled, not completed");
    }

    fn ids(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    #[test]
    fn unregistered_ids_are_skipped_and_resolved_order_is_preserved() {
        let (available, skipped) = split_available_preprocessor_ids(
            &ids(&[
                "first_preprocessor",
                "new_optional_preprocessor",
                "last_preprocessor",
            ]),
            &ids(&["last_preprocessor", "first_preprocessor"]),
        );

        assert_eq!(
            available,
            ids(&["first_preprocessor", "last_preprocessor"]),
            "resolved ids must keep their configured relative order"
        );
        assert_eq!(skipped, ids(&["new_optional_preprocessor"]));
    }

    #[test]
    fn empty_config_builds_nothing() {
        let (available, skipped) = split_available_preprocessor_ids(&[], &ids(&["some_expander"]));
        assert!(available.is_empty());
        assert!(skipped.is_empty());
    }

    /// Regression: an id no loaded plugin provides used to be instantiated
    /// anyway and then fail the whole pipeline at startup.
    #[test]
    fn build_with_no_plugins_loaded_skips_every_configured_id() {
        let mut app_config = AppConfig::load().expect("embedded config must load");
        app_config.plugin.preprocessor_ids = ids(&["new_optional_preprocessor"]);

        assert!(
            build_plugin_preprocessors(&app_config)
                .expect("valid options must build")
                .is_empty()
        );
    }
}
