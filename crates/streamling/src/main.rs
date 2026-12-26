use clap::{CommandFactory, Parser, Subcommand};
use std::fs::read_to_string;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use streamling::Streamling;
use streamling::app_config::AppConfig;
use streamling::error_format::{format_pretty_error, install_global_panic_hook};
use streamling::plugin_manager::{
    PluginSubcommand, resolve_manifest_libraries_for_startup, run_plugin_command,
};
use streamling::topology::PipelineTopology;
use streamling::validate::{CapturedLog, LogCaptureLayer, ValidationOutput};
use streamling_config::preprocessors::TopologyPreprocessor;
use streamling_core::error::{Result, ResultExt, StreamlingError};
use streamling_core::operators::inspect::LiveDataInspect;
use streamling_core::plugin::{
    build_plugin_preprocessors, load_and_initialize_plugins_with_manifest, terminate_all_plugins,
};
use streamling_core::telemetry::startup::{self, ProcessStartup};
use tracing::log::warn;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

mod init;
mod initializations;
use initializations::{initialize_live_data_inspect, start_admin_api_server};
use streamling_common::logging::FlatJsonFormat;

#[derive(Parser)]
#[command(version, about, disable_help_subcommand = true)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,

    /// Pipeline definition file; overrides pipeline_definition_location from config.
    pipeline_file: Option<String>,

    /// Config file base name or path (default: config, .yaml/.yml/.json auto-detected).
    #[arg(long, global = true)]
    config: Option<String>,

    /// Build and validate the pipeline without running it (no data is processed).
    #[arg(long, global = true)]
    dry_run: bool,

    /// Validate the pipeline definition (implies --dry-run). Emits JSON results.
    #[arg(long, global = true)]
    validate: bool,
}

#[derive(Subcommand, Debug, Clone)]
enum Command {
    /// Create a runnable CSV and SQL example in a new or empty directory.
    // Global pipeline flags don't apply to project creation.
    #[command(
        override_usage = "streamling init [DIRECTORY]",
        help_template = "{about-with-newline}\n{usage-heading} {usage}\n\n{positionals}{after-help}",
        after_help = "Try it in a new directory\n  streamling init my-demo\n  cd my-demo\n  streamling pipeline.yaml"
    )]
    Init {
        /// Project directory (defaults to the current directory).
        directory: Option<PathBuf>,
    },
    /// Manage npm-distributed Streamling plugins.
    Plugin {
        #[command(subcommand)]
        action: Option<PluginSubcommand>,
    },
}

impl Cli {
    // --config is shared and may precede the subcommand, so clap's
    // args_conflicts_with_subcommands would reject valid invocations too.
    fn check_args(mut self) -> std::result::Result<Self, clap::Error> {
        // Preserve extensionless pipeline filenames. An explicit destination
        // like `init my-demo` always selects the command.
        if self.pipeline_file.is_none() {
            let filename = match self.command {
                Some(Command::Plugin { action: None }) => Some("plugin"),
                Some(Command::Init { directory: None }) if Path::new("init").is_file() => {
                    Some("init")
                }
                _ => None,
            };
            if let Some(name) = filename {
                self.pipeline_file = Some(name.into());
                self.command = None;
            }
        }
        if matches!(self.command, Some(Command::Init { .. })) && self.config.is_some() {
            return Err(Self::command().error(
                clap::error::ErrorKind::ArgumentConflict,
                "init cannot be combined with --config",
            ));
        }
        if self.command.is_some() && (self.pipeline_file.is_some() || self.is_dry_run()) {
            return Err(Self::command().error(
                clap::error::ErrorKind::ArgumentConflict,
                "subcommands cannot be combined with a pipeline file, --dry-run or --validate",
            ));
        }
        Ok(self)
    }

    fn config_path(&self) -> &str {
        self.config.as_deref().unwrap_or("config")
    }

    fn is_dry_run(&self) -> bool {
        self.dry_run || self.validate
    }
}

fn build_env_filter(default_level: &str) -> EnvFilter {
    let base = match std::env::var("RUST_LOG") {
        Ok(val) if !val.is_empty() => EnvFilter::from_default_env(),
        _ => EnvFilter::new(default_level),
    };
    base.add_directive("cranelift_codegen=off".parse().unwrap())
        .add_directive("wasmtime_cranelift=off".parse().unwrap())
        .add_directive("wasmtime=off".parse().unwrap())
        .add_directive("extism::plugin=off".parse().unwrap())
}

fn init_logging_standard(app_config: &AppConfig, default_level: &str) {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let failed = if app_config.log_format == "json" {
        tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(std::io::stderr)
                    .fmt_fields(tracing_subscriber::fmt::format::JsonFields::new())
                    .event_format(FlatJsonFormat),
            )
            .with(build_env_filter(default_level))
            .try_init()
            .is_err()
    } else {
        tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(std::io::stderr)
                    .with_thread_ids(true)
                    .with_thread_names(true),
            )
            .with(build_env_filter(default_level))
            .try_init()
            .is_err()
    };
    if failed {
        eprintln!("Logger already initialized; skipping logging setup.");
    }
}

fn init_logging_capture(app_config: &AppConfig) -> Arc<Mutex<Vec<CapturedLog>>> {
    use tracing_subscriber::prelude::*;
    let capture_layer = LogCaptureLayer::new();
    let logs = capture_layer.logs();

    let base = tracing_subscriber::registry()
        .with(capture_layer)
        .with(build_env_filter("warn"));

    let init_result = if app_config.log_format == "json" {
        let fmt_layer = tracing_subscriber::fmt::layer()
            .with_writer(std::io::stderr)
            .fmt_fields(tracing_subscriber::fmt::format::JsonFields::new())
            .event_format(FlatJsonFormat);
        base.with(fmt_layer).try_init()
    } else {
        let fmt_layer = tracing_subscriber::fmt::layer()
            .with_writer(std::io::stderr)
            .with_thread_ids(true)
            .with_thread_names(true);
        base.with(fmt_layer).try_init()
    };
    if init_result.is_err() {
        eprintln!("Logger already initialized; skipping logging setup.");
    }

    logs
}

async fn run_pipeline(
    pipeline_file: Option<String>,
    app_config: AppConfig,
    dry_run: bool,
    process_start: Instant,
) -> Result<()> {
    let mut process_startup = ProcessStartup::new(process_start);
    let plugin_load_at = Instant::now();
    let manifest_libraries = match app_config
        .plugin
        .manifest
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(manifest_path) => {
            resolve_manifest_libraries_for_startup(&app_config, Path::new(manifest_path)).await?
        }
        None => Vec::new(),
    };
    load_and_initialize_plugins_with_manifest(&app_config, &manifest_libraries)?;
    process_startup.end_phase(startup::PLUGIN_LOAD, plugin_load_at);

    let pipeline_definition_location =
        pipeline_file.unwrap_or_else(|| app_config.pipeline_definition_location.clone());
    let plugin_preprocessors = build_plugin_preprocessors(&app_config)?;
    let preprocessor = TopologyPreprocessor::new(plugin_preprocessors);
    let config_string = read_to_string(&pipeline_definition_location)
        .streamling_context("failed to read pipeline definition")?;
    streamling_core::topology_validation::validate_no_orphan_nodes(&config_string)?;
    let pipeline_topology = preprocessor
        .preprocess_topology(config_string)
        .await
        .streamling_context("failed to preprocess pipeline topology")?;
    let pipeline_topology = PipelineTopology::load_from_string(&pipeline_topology)?;
    streamling_core::topology_validation::validate_job_mode(
        app_config.job_mode,
        &pipeline_topology,
    )?;

    let telemetry_provider = if !dry_run {
        match streamling_core::telemetry::init_telemetry_provider(
            &app_config.application_id,
            &app_config.open_telemetry_metrics,
        ) {
            Ok(provider) => Some(provider),
            Err(error) => {
                warn!(
                    "Failed to initialize open telemetry metrics. Metrics will not be recorded and exported. Error: {:?}",
                    error
                );
                None
            }
        }
    } else {
        None
    };

    let live_data_inspect_enabled = !dry_run && app_config.live_data_inspect_enabled;
    let live_data_inspect = if live_data_inspect_enabled {
        Some(initialize_live_data_inspect(
            &app_config.application_id,
            app_config.live_data_inspect.clone(),
            &pipeline_topology,
        ))
    } else {
        None
    };

    let admin_api_handle = if let Some(live_data_inspect_instance) = live_data_inspect {
        Some(start_admin_api_server(
            app_config.admin_api_port,
            live_data_inspect_instance,
        ))
    } else {
        None
    };

    let streamling = Streamling::new(app_config, pipeline_topology).with_startup(process_startup);

    let result = streamling.start_with(dry_run).await;

    // Usually a no-op: the run loop already terminated and drained the
    // registry on its way out. Legacy per-plugin bound is fine here. A
    // failure is a real teardown error: it must reach the exit code when
    // the run itself was clean, but never panic the exit path.
    let result = match (result, terminate_all_plugins(None)) {
        (Ok(()), Err(e)) => {
            error!("Plugin teardown failed after a clean run: {e}");
            Err(e)
        }
        (result, Err(e)) => {
            error!("Plugin teardown failed (run already failed): {e}");
            result
        }
        (result, Ok(())) => result,
    };

    if let Some(handle) = admin_api_handle {
        info!("Shutting down Admin API server");
        handle.abort();
    }

    if live_data_inspect_enabled && !dry_run {
        let _ = LiveDataInspect::get_instance().shutdown().await;
    }

    if let Some(provider) = telemetry_provider {
        // Bounded: a dead/black-holed collector must not be able to stall
        // process exit on the final metric flush (
        // §6.1.4). force_flush is bounded per-export by the exporter's own
        // request timeouts; shutdown gets an explicit cap on top.
        let _ = provider.force_flush();
        let _ = provider.shutdown_with_timeout(std::time::Duration::from_secs(5));
    }
    // Independent of the cumulative provider above: flushes billing counts
    // even if a future code path initializes only the delta provider.
    streamling_core::telemetry::shutdown_delta_meter_provider();

    result
}

fn emit_validation_json(run_error: Option<&StreamlingError>, logs: &[CapturedLog]) -> ExitCode {
    let output = ValidationOutput::build(run_error, logs);
    let exit_code = if output.is_valid {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&output).expect("failed to serialize validation output")
    );
    exit_code
}

#[tokio::main]
async fn main() -> ExitCode {
    let process_start = Instant::now();
    install_global_panic_hook();

    let cli = Cli::parse().check_args().unwrap_or_else(|err| err.exit());
    if let Some(Command::Init { directory }) = cli.command {
        let dir = directory.as_deref().unwrap_or_else(|| Path::new("."));
        return match init::create_project(dir) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("Cannot initialize '{}': {error}", dir.display());
                ExitCode::FAILURE
            }
        };
    }

    let validate = cli.validate;
    let dry_run = cli.is_dry_run();

    let app_config = match AppConfig::load_from_path(cli.config_path()) {
        Ok(config) => config,
        Err(e) => {
            if validate {
                let se = StreamlingError::from(e);
                return emit_validation_json(Some(&se), &[]);
            }
            panic!("Failed to load config: {:#}", e);
        }
    };

    if let Some(Command::Plugin {
        action: Some(action),
    }) = cli.command
    {
        init_logging_standard(&app_config, "warn");
        return match run_plugin_command(action, &app_config).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(ref e) => {
                eprintln!("Error: {}", format_pretty_error(e));
                ExitCode::FAILURE
            }
        };
    }

    let captured_logs = if validate {
        Some(init_logging_capture(&app_config))
    } else {
        init_logging_standard(&app_config, "info");
        None
    };

    let result = run_pipeline(cli.pipeline_file, app_config, dry_run, process_start).await;

    if let Err(ref e) = result {
        tracing::error!(
            target = "streamling",
            error.internal = e.is_internal(),
            error.retriable = e.is_retriable(),
            "{}",
            format_pretty_error(e),
        );
        if let Some(bt) = e.backtrace() {
            tracing::error!(target = "streamling", "backtrace:\n{:#}", bt);
        }
    }

    if validate {
        let logs_arc = captured_logs.expect("validate mode guarantees captured_logs is Some");
        let logs = logs_arc.lock().expect("captured logs mutex poisoned");
        let run_error = result.as_ref().err();
        return emit_validation_json(run_error, &logs);
    }

    if result.is_err() {
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::Cli;
    use clap::{CommandFactory, Parser};

    #[test]
    fn cli_definition_is_valid() {
        Cli::command().debug_assert();
    }

    #[test]
    fn defaults_when_no_args() {
        let cli = Cli::try_parse_from(["streamling"]).unwrap();
        assert_eq!(cli.pipeline_file, None);
        assert_eq!(cli.config_path(), "config");
        assert!(!cli.dry_run);
        assert!(!cli.validate);
        assert!(!cli.is_dry_run());
    }

    #[test]
    fn pipeline_file_is_captured_positionally() {
        let cli = Cli::try_parse_from(["streamling", "pipeline.yaml"]).unwrap();
        assert_eq!(cli.pipeline_file.as_deref(), Some("pipeline.yaml"));
    }

    #[test]
    fn config_flag_overrides_default() {
        let cli = Cli::try_parse_from(["streamling", "--config", "custom.yaml"]).unwrap();
        assert_eq!(cli.config_path(), "custom.yaml");
    }

    #[test]
    fn dry_run_flag_enables_dry_run() {
        let cli = Cli::try_parse_from(["streamling", "--dry-run"]).unwrap();
        assert!(cli.dry_run);
        assert!(!cli.validate);
        assert!(cli.is_dry_run());
    }

    #[test]
    fn validate_implies_dry_run() {
        let cli = Cli::try_parse_from(["streamling", "--validate"]).unwrap();
        assert!(cli.validate);
        assert!(!cli.dry_run);
        assert!(cli.is_dry_run());
    }

    #[test]
    fn unknown_flag_is_rejected() {
        assert!(Cli::try_parse_from(["streamling", "--nope"]).is_err());
    }

    #[test]
    fn extra_positional_is_rejected() {
        assert!(Cli::try_parse_from(["streamling", "a.yaml", "b.yaml"]).is_err());
    }

    #[test]
    fn extensionless_pipeline_names_still_work() {
        for path in ["help", "plugin"] {
            let cli = Cli::try_parse_from(["streamling", path, "--validate"])
                .and_then(Cli::check_args)
                .unwrap();
            assert_eq!(cli.pipeline_file.as_deref(), Some(path));
            assert!(cli.command.is_none());
            assert!(cli.validate);
        }
    }

    #[test]
    fn init_is_a_command_with_an_optional_destination() {
        for args in [
            vec!["streamling", "init"],
            vec!["streamling", "init", "demo"],
        ] {
            let cli = Cli::try_parse_from(args).and_then(Cli::check_args).unwrap();
            assert!(cli.command.is_some());
            assert!(cli.pipeline_file.is_none());
        }
    }

    #[test]
    fn init_help_only_advertises_supported_arguments() {
        let help = Cli::try_parse_from(["streamling", "init", "--help"])
            .err()
            .expect("clap should display help")
            .to_string();
        assert!(help.contains("[DIRECTORY]"));
        for flag in ["--config", "--validate", "--dry-run"] {
            assert!(!help.contains(flag), "{help}");
        }
    }

    #[test]
    fn init_rejects_pipeline_flags_before_writing() {
        for args in [
            vec!["streamling", "init", "--validate"],
            vec!["streamling", "--dry-run", "init", "demo"],
            vec!["streamling", "pipeline.yaml", "init"],
            vec!["streamling", "init", "--config", "custom.yaml"],
        ] {
            assert!(Cli::try_parse_from(args).and_then(Cli::check_args).is_err());
        }
    }

    #[test]
    fn plugin_commands_never_override_pipeline_or_validation_arguments() {
        for arg in ["pipeline.yaml", "--dry-run", "--validate"] {
            assert!(
                Cli::try_parse_from(["streamling", arg, "plugin", "install"])
                    .and_then(Cli::check_args)
                    .is_err()
            );
        }
    }

    #[test]
    fn plugin_subcommands_parse_cleanly() {
        use super::Command;
        use streamling::plugin_manager::PluginSubcommand;

        let add = Cli::try_parse_from([
            "streamling",
            "plugin",
            "add",
            "@streamling/plugin-community@^0.3.0",
            "--registry",
            "https://npm.pkg.github.com",
            "--manifest",
            "custom-plugins.yaml",
        ])
        .unwrap();
        assert!(matches!(
            add.command,
            Some(Command::Plugin { action: Some(PluginSubcommand::Add(a)) })
                if a.package == "@streamling/plugin-community@^0.3.0"
                    && a.registry.as_deref() == Some("https://npm.pkg.github.com")
                    && a.manifest == std::path::Path::new("custom-plugins.yaml")
        ));

        let install = Cli::try_parse_from([
            "streamling",
            "--config",
            "prod.yaml",
            "plugin",
            "install",
            "--locked",
            "--target",
            "/opt/streamling/plugins",
        ])
        .unwrap();
        assert_eq!(install.config_path(), "prod.yaml");
        assert!(matches!(
            install.command,
            Some(Command::Plugin { action: Some(PluginSubcommand::Install(i)) })
                if i.locked
                    && i.target.as_deref() == Some(std::path::Path::new("/opt/streamling/plugins"))
        ));

        let remove =
            Cli::try_parse_from(["streamling", "plugin", "remove", "@streamling/plugin-foo"])
                .unwrap();
        assert!(matches!(
            remove.command,
            Some(Command::Plugin { action: Some(PluginSubcommand::Remove(r)) })
                if r.package == "@streamling/plugin-foo"
        ));

        let list = Cli::try_parse_from(["streamling", "plugin", "list"]).unwrap();
        assert!(matches!(
            list.command,
            Some(Command::Plugin {
                action: Some(PluginSubcommand::List(_))
            })
        ));
    }
}
