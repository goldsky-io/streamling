pub mod diagnostics;
pub mod operator;
pub mod partitioned;
mod preprocessor;
pub mod side_output;
pub mod table_provider;
pub(crate) mod telemetry;
#[cfg(test)]
pub(crate) mod test_plugins;
pub mod udf;

pub use preprocessor::build_plugin_preprocessors;

use crate::app_config::AppConfig;
use crate::data::COLUMN_NAME_OP;
use crate::error::{Result, StreamlingError};
use crate::session::SessionManager;
use crate::shutdown::ComponentScope;
use crate::telemetry::provider::metric_key;
use crate::telemetry::recorder::merge_metadata_tags;
use crate::{streamling_err, streamling_user_bail, streamling_user_err};
use abi_stable::StableAbi;
use abi_stable::derive_macro_reexports::{NonExhaustive, TD_Opaque};
use abi_stable::external_types::crossbeam_channel;
use abi_stable::library::{RootModule, lib_header_from_path};
use abi_stable::std_types::{RDuration, RErr, RNone, ROk, RResult, RSome, RVec};
use abi_stable::traits::{IntoReprC, IntoReprRust};
use arrow_schema::SchemaRef;
use async_ffi::{FfiFuture, FutureExt as AsyncFfiFutureExt};
use crossbeam::channel::TrySendError;
use futures::FutureExt;
use lazy_static::lazy_static;
use partitioned::PluginInstance;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use streamling_plugin::r#async::{
    PluginAsyncRuntime, PluginAsyncRuntime_TO, PluginAsyncRuntimeObj,
};
pub(crate) use streamling_plugin::ffi::IDLE_POLL_INTERVAL;
use streamling_plugin::ffi::PluginMetricsChannel;
pub use streamling_plugin::{
    PluginChannel, PluginChannelCaps, PluginChannels, PluginLabel, PluginLogging, PluginModuleRef,
    PluginMsg, PluginOptions, PluginStateBackendConfig,
};
use streamling_plugin::{
    PluginRuntimeConfiguration, PluginSideOutputDescriptor, PluginUdfDescriptor,
    SourcePositionsByKey,
};
use tokio::runtime::Handle;
use tracing::{error, info, warn};

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct PluginId {
    namespace: Option<String>,
    id: String,
}

impl fmt::Display for PluginId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.namespace {
            Some(namespace) => write!(f, "{}.{}", namespace, self.id),
            None => write!(f, "{}", self.id),
        }
    }
}

impl From<String> for PluginId {
    fn from(value: String) -> Self {
        let parts: Vec<&str> = value.split('.').collect();
        if parts.len() == 1 {
            PluginId {
                namespace: None,
                id: parts[0].to_string(),
            }
        } else {
            PluginId {
                namespace: Some(parts[0].to_string()),
                id: parts[1..].join("."),
            }
        }
    }
}

impl From<PluginId> for String {
    fn from(plugin_id: PluginId) -> Self {
        plugin_id.to_string()
    }
}

// Registry to store initialized plugin modules
lazy_static! {
    static ref PLUGIN_MODULE_REGISTRY: RwLock<HashMap<PluginId, Arc<PluginModuleRef>>> =
        RwLock::new(HashMap::new());
    static ref PLUGIN_DEFAULT_CAPS: RwLock<HashMap<PluginId, PluginChannelCaps>> =
        RwLock::new(HashMap::new());
    static ref PLUGIN_INSTANCE_REGISTRY: RwLock<HashMap<String, PluginInstance>> =
        RwLock::new(HashMap::new());
}

fn register_plugin_instance(instance: PluginInstance) {
    // Keep a clone of the metrics receiver for the shutdown watchdog: at
    // watchdog time the async metrics forwarder may be long past its last
    // poll, and the crossbeam receiver clone lets the dump drain the
    // dispatcher's final liveness markers without a runtime.
    diagnostics::register_diag_receiver(&instance.key, instance.channels.metrics.receiver.clone());
    let mut reg = PLUGIN_INSTANCE_REGISTRY.write().unwrap();
    reg.insert(instance.key.clone(), instance);
}

/// See [`terminate_plugins`].
pub async fn terminate_all_plugins(bound: Duration) {
    info!("Terminating all plugins");
    let plugins = {
        let mut reg = PLUGIN_INSTANCE_REGISTRY.write().unwrap();
        reg.drain().map(|(_, instance)| instance).collect()
    };
    terminate_plugins(plugins, bound).await
}

/// Non-blocking, panic-safe variant of [`terminate_all_plugins`] for contexts
/// that must never park — the global panic hook in particular. A panic while a
/// plugin's input channel is full would otherwise block the panicking thread
/// on the bounded send (up to the timeout, per plugin), and a wedged panic
/// hook leaves a process that neither crashes nor exits. Best-effort: a plugin whose channel is
/// full simply doesn't get the Terminate — process death is the backstop.
/// Uses `eprintln!` rather than `tracing`/`Result` so it can run safely inside
/// the hook.
pub fn terminate_all_plugins_nonblocking() {
    let mut reg = match PLUGIN_INSTANCE_REGISTRY.write() {
        Ok(guard) => guard,
        // Poisoned by the very panic we're hooking: take the inner value —
        // unwrapping here would double-panic and abort before any output.
        Err(poisoned) => poisoned.into_inner(),
    };
    if reg.is_empty() {
        return;
    }
    let plugins: Vec<_> = reg.drain().collect();
    drop(reg);
    for (plugin_id, plugin) in plugins {
        if let Err(e) = plugin
            .channels
            .input
            .sender
            .try_send(NonExhaustive::new(PluginMsg::Terminate))
        {
            eprintln!(
                "panic hook: could not signal Terminate to plugin {} (channel full or closed): {:?}",
                plugin_id, e
            );
        }
    }
}

#[repr(transparent)]
#[derive(StableAbi, Clone)]
struct PluginTokioWrapper {
    #[sabi(unsafe_opaque_field)]
    inner: Handle,
}

/// This async runtime is created on the host side and passed to the plugin,
/// allowing it to spawn futures, sleep, and block.
impl PluginAsyncRuntime for PluginTokioWrapper {
    fn spawn(&self, fut: FfiFuture<()>) -> FfiFuture<()> {
        // The sanctioned bridge itself: this IS the spawn surface handed to
        // legacy (shared-runtime) plugin libraries, so it cannot route through
        // a scope without moving plugin tasks onto host drain stages.
        #[allow(clippy::disallowed_methods)]
        let handle = self.inner.spawn(fut);
        async move {
            // This await is the ONLY observer of the task's JoinError. Mapping
            // it away silently turned a panicked plugin task (e.g. a source's
            // generate loop) into an unexplained wedge — the dispatcher keeps
            // looping while the work it awaited never happened.
            if let Err(e) = handle.await {
                error!("Plugin task panicked or was cancelled: {e}");
            }
        }
        .into_ffi()
    }

    fn sleep(&self, dur: RDuration) -> FfiFuture<()> {
        async move { tokio::time::sleep(dur.into_rust()).await }.into_ffi()
    }

    fn timeout(&self, dur: RDuration, fut: FfiFuture<()>) -> FfiFuture<RResult<(), ()>> {
        async move {
            match tokio::time::timeout(dur.into_rust(), fut).await {
                Ok(_) => ROk(()),
                Err(_) => RErr(()),
            }
        }
        .into_ffi()
    }

    fn block_on(&self, fut: FfiFuture<()>) {
        self.inner.block_on(fut);
    }

    fn yield_now(&self) -> FfiFuture<()> {
        async move {
            tokio::task::yield_now().await;
        }
        .into_ffi()
    }
}

/// Origin from which a plugin shared library was discovered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PluginLibraryOrigin {
    /// Loaded from `plugin.path` (`STREAMLING__PLUGIN__PATH`).
    Path,
    /// Loaded from an operator-configured plugin manifest (`plugin.manifest`).
    Manifest {
        /// npm package name from the manifest.
        package: String,
        /// Exact resolved npm package version from the lockfile.
        version: String,
    },
}

impl PluginLibraryOrigin {
    fn is_manifest(&self) -> bool {
        matches!(self, Self::Manifest { .. })
    }
}

impl fmt::Display for PluginLibraryOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Path => f.write_str("plugin.path"),
            Self::Manifest { package, version } => write!(f, "{package}@{version}"),
        }
    }
}

/// A plugin shared library path paired with its discovery origin.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginLibrarySpec {
    /// Filesystem path to the compiled `cdylib` library.
    pub path: PathBuf,
    /// Whether this library comes from `plugin.path` or a manifest entry.
    pub origin: PluginLibraryOrigin,
}

/// Metadata gathered by inspecting a plugin library without registering it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginLibraryInfo {
    /// Filesystem path to the inspected `cdylib` library.
    pub path: PathBuf,
    /// Discovery origin (`plugin.path` or `<package>@<version>`).
    pub origin: PluginLibraryOrigin,
    /// `streamling-plugin` SDK version embedded in the library's `abi_stable` header.
    pub sdk_version: String,
    /// `streamling-plugin` SDK version compiled into the host binary.
    pub host_sdk_version: String,
    /// True if the library loaded through the frozen four-field compat layout.
    pub compat_mode: bool,
    /// Operator plugin IDs exported by the library.
    pub plugin_ids: Vec<String>,
    /// SQL UDF names (and aliases) exported by the library.
    pub udf_names: Vec<String>,
    /// Side output IDs exported by the library.
    pub side_output_ids: Vec<String>,
}

/// Collects every plugin library spec configured under `plugin.path`.
pub fn plugin_path_library_specs(app_config: &AppConfig) -> Result<Vec<PluginLibrarySpec>> {
    let Some(ref path) = app_config.plugin.path else {
        return Ok(Vec::new());
    };
    if path.is_empty() {
        return Ok(Vec::new());
    }
    Ok(plugin_library_paths(Path::new(path))?
        .into_iter()
        .map(|library_path| PluginLibrarySpec {
            path: library_path,
            origin: PluginLibraryOrigin::Path,
        })
        .collect())
}

/// Loads every plugin library under `plugin.path` and registers them in a
/// deterministic order: libraries providing `plugin.preprocessor_ids` first,
/// in that configured order, then the remaining libraries by file name.
pub fn load_and_initialize_plugins(app_config: &AppConfig) -> Result<()> {
    load_and_initialize_plugins_with_manifest(app_config, &[])
}

/// Loads libraries from `plugin.path` followed by verified manifest libraries.
///
/// Manifest libraries enforce strict non-collision across plugin IDs, SQL UDF
/// names/aliases (including built-in DataFusion/Streamling functions), and
/// side output IDs before mutating any global plugin registry.
pub fn load_and_initialize_plugins_with_manifest(
    app_config: &AppConfig,
    manifest_libraries: &[PluginLibrarySpec],
) -> Result<()> {
    let mut specs = plugin_path_library_specs(app_config)?;
    specs.extend(manifest_libraries.iter().cloned());

    if specs.is_empty() {
        if app_config.plugin.path.is_none() {
            info!("No plugin path specified in the configuration, skipping plugin loading.");
        }
        return Ok(());
    }

    let mut libraries = specs
        .iter()
        .map(|spec| initialize_plugin_library(spec, app_config))
        .collect::<Result<Vec<_>>>()?;

    let provided_ids: Vec<Vec<String>> = libraries
        .iter()
        .map(|library| {
            library
                .configuration
                .plugin_ids
                .iter()
                .map(|id| id.to_string())
                .collect()
        })
        .collect();
    let order = registration_order(&provided_ids, &app_config.plugin.preprocessor_ids);

    // Path-only loads keep the original callback order. Only a manifest
    // needs a preview of every library before any registration can occur.
    if !manifest_libraries.is_empty() {
        let candidates = libraries
            .iter_mut()
            .map(RegistrationCandidate::from_initialized)
            .collect::<Result<Vec<_>>>()?;
        let builtins = SessionManager::builtin_sql_function_names()?;
        validate_registration_collisions(&candidates, &builtins)?;
    }

    let mut libraries: Vec<_> = libraries.into_iter().map(Some).collect();
    for index in order {
        let library = libraries[index]
            .take()
            .expect("registration_order yields each library index exactly once");
        register_plugin_library(library)?;
    }

    Ok(())
}

/// Inspects a single plugin library without registering it into global state.
pub fn inspect_plugin_library(
    spec: &PluginLibrarySpec,
    app_config: &AppConfig,
) -> Result<PluginLibraryInfo> {
    let initialized = initialize_plugin_library(spec, app_config)?;
    let plugin_ids = initialized
        .configuration
        .plugin_ids
        .iter()
        .map(|id| id.to_string())
        .collect();
    let udf_names = load_udfs(&initialized.module, &initialized.path)?
        .iter()
        .map(|d| {
            if d.aliases.is_empty() {
                d.name.to_string()
            } else {
                let aliases: Vec<String> = d.aliases.iter().map(|a| a.to_string()).collect();
                format!("{} (aliases: {})", d.name, aliases.join(", "))
            }
        })
        .collect();
    let side_output_ids = load_side_outputs(&initialized.module, &initialized.path)?
        .iter()
        .map(|d| d.id.to_string())
        .collect();

    Ok(PluginLibraryInfo {
        path: initialized.path,
        origin: initialized.origin,
        sdk_version: initialized.sdk_version,
        host_sdk_version: initialized.host_sdk_version,
        compat_mode: initialized.compat_mode,
        plugin_ids,
        udf_names,
        side_output_ids,
    })
}

/// Resolves `path` to plugin library files: the file itself, or every file
/// in the directory sorted by path.
fn plugin_library_paths(path: &Path) -> Result<Vec<PathBuf>> {
    if !path.exists() {
        streamling_user_bail!("Plugin path '{}' does not exist", path.display());
    }
    if path.is_file() {
        return Ok(vec![path.to_path_buf()]);
    }
    if !path.is_dir() {
        streamling_user_bail!(
            "Plugin path '{}' is neither a file nor a directory",
            path.display()
        );
    }

    let mut files = Vec::new();
    for entry in std::fs::read_dir(path)? {
        let entry_path = entry?.path();
        if entry_path.is_file() {
            files.push(entry_path);
        }
    }
    files.sort();
    Ok(files)
}

/// Returns library indices in registration order. For each configured
/// preprocessor id in sequence, the first library that provides it comes
/// next; every other library follows in its original order.
fn registration_order(provided_ids: &[Vec<String>], preprocessor_ids: &[String]) -> Vec<usize> {
    let mut order: Vec<usize> = Vec::with_capacity(provided_ids.len());
    for preprocessor_id in preprocessor_ids {
        if let Some(index) = provided_ids
            .iter()
            .position(|ids| ids.contains(preprocessor_id))
            && !order.contains(&index)
        {
            order.push(index);
        }
    }
    let remaining: Vec<usize> = (0..provided_ids.len())
        .filter(|index| !order.contains(index))
        .collect();
    order.extend(remaining);
    order
}

struct LoadedPluginModule {
    module: PluginModuleRef,
    sdk_version: String,
    host_sdk_version: String,
    compat_mode: bool,
}

/// Load the root module from a plugin library, tolerating libraries built
/// against an older SDK whose `PluginModule` has fewer (suffix) fields.
///
/// abi_stable's layout check is one-directional: a library with MORE module
/// fields than the host expects passes, but one with FEWER is rejected with a
/// `FieldCountMismatch` even when the missing fields sit after
/// `last_prefix_field` — the runtime `Option` accessors never get a chance.
/// So on a primary-check failure, re-validate the library against the frozen
/// four-field twin (`streamling_plugin::compat`); if that passes, the shared
/// prefix is proven intact and loading the primary ref with the layout check
/// skipped is sound — every suffix accessor past the library's own recorded
/// field count returns `None` via abi_stable's runtime field guard, which is
/// exactly the degraded-but-bounded path the call sites already handle.
fn load_plugin_module(
    plugin_path: &Path,
    origin: &PluginLibraryOrigin,
) -> Result<LoadedPluginModule> {
    let host_sdk_version = PluginModuleRef::VERSION_STRINGS
        .version
        .as_str()
        .to_string();
    let header = lib_header_from_path(plugin_path).map_err(|e| {
        if origin.is_manifest() {
            streamling_user_err!(
                "Unable to read manifest plugin '{}' from {:?} (host expects streamling-plugin {}): {}",
                origin,
                plugin_path,
                host_sdk_version,
                e
            )
        } else {
            streamling_err!("Unable to read plugin library {:?}: {}", plugin_path, e)
        }
    })?;
    let sdk_version = header.version_strings().version.as_str().to_string();

    match header.init_root_module::<PluginModuleRef>() {
        Ok(module) => Ok(LoadedPluginModule {
            module,
            sdk_version,
            host_sdk_version,
            compat_mode: false,
        }),
        Err(primary_err) => {
            header
                .init_root_module::<streamling_plugin::compat::PluginModuleRef>()
                .map_err(|compat_err| {
                    if origin.is_manifest() {
                        streamling_user_err!(
                            "Unable to load manifest plugin '{}' from {:?} \
                             (built against streamling-plugin {}, host expects {}): \
                             not a compatible plugin module (current-ABI check: {}; frozen-ABI check: {})",
                            origin,
                            plugin_path,
                            sdk_version,
                            host_sdk_version,
                            primary_err,
                            compat_err
                        )
                    } else {
                        streamling_err!(
                            "Unable to load plugin from {:?}: not a compatible plugin module \
                             (current-ABI check: {}; frozen-ABI check: {})",
                            plugin_path,
                            primary_err,
                            compat_err
                        )
                    }
                })?;

            info!(
                "Plugin library predates the current module ABI; loading in \
                 compatibility mode (newer capabilities report as absent): {:?}",
                plugin_path
            );

            // SAFETY: the compat probe above validated the library's module
            // against the frozen four-field layout, which is a prefix of the
            // primary layout; suffix-field access is guarded at runtime by
            // the library's own recorded field count.
            let module = unsafe {
                header.init_root_module_with_unchecked_layout::<PluginModuleRef>()
            }
            .map_err(|e| {
                if origin.is_manifest() {
                    streamling_user_err!(
                        "Unable to load manifest plugin '{}' from {:?} in compatibility mode \
                             (built against streamling-plugin {}, host expects {}): {}",
                        origin,
                        plugin_path,
                        sdk_version,
                        host_sdk_version,
                        e
                    )
                } else {
                    streamling_err!(
                        "Unable to load plugin from {:?} in compatibility mode: {}",
                        plugin_path,
                        e
                    )
                }
            })?;

            Ok(LoadedPluginModule {
                module,
                sdk_version,
                host_sdk_version,
                compat_mode: true,
            })
        }
    }
}

/// A library after `init`. Only manifest collision checks preload its descriptors.
struct InitializedPluginLibrary {
    origin: PluginLibraryOrigin,
    path: PathBuf,
    sdk_version: String,
    host_sdk_version: String,
    compat_mode: bool,
    module: Arc<PluginModuleRef>,
    configuration: PluginRuntimeConfiguration,
    udf_descriptors: Option<RVec<PluginUdfDescriptor>>,
    side_output_descriptors: Option<RVec<PluginSideOutputDescriptor>>,
}

fn initialize_plugin_library(
    spec: &PluginLibrarySpec,
    app_config: &AppConfig,
) -> Result<InitializedPluginLibrary> {
    match &spec.origin {
        PluginLibraryOrigin::Path => info!("Loading plugin from: {:?}", spec.path),
        origin => info!("Loading plugin ({origin}) from: {:?}", spec.path),
    }
    let loaded = load_plugin_module(&spec.path, &spec.origin)?;
    let mut initialized = initialize_plugin_module(loaded.module, app_config, &spec.path)?;
    initialized.origin = spec.origin.clone();
    initialized.sdk_version = loaded.sdk_version;
    initialized.host_sdk_version = loaded.host_sdk_version;
    initialized.compat_mode = loaded.compat_mode;
    Ok(initialized)
}

/// Registers the plugins of a module that is part of this binary.
pub fn register_plugin_module(module: PluginModuleRef, app_config: &AppConfig) -> Result<()> {
    let path = Path::new("in-process plugins");
    register_plugin_library(initialize_plugin_module(module, app_config, path)?)
}

/// Runs a loaded module's `init`.
fn initialize_plugin_module(
    module: PluginModuleRef,
    app_config: &AppConfig,
    path: &Path,
) -> Result<InitializedPluginLibrary> {
    let module = Arc::new(module);
    let host_sdk_version = PluginModuleRef::VERSION_STRINGS
        .version
        .as_str()
        .to_string();

    let init_fn = module.init();
    let configuration = init_fn(create_logging(app_config))
        .into_rust()
        .map_err(|e| streamling_err!("Plugin initialization failed: {:?}", e))?;

    Ok(InitializedPluginLibrary {
        origin: PluginLibraryOrigin::Path,
        path: path.to_path_buf(),
        sdk_version: host_sdk_version.clone(),
        host_sdk_version,
        compat_mode: false,
        module,
        configuration,
        udf_descriptors: None,
        side_output_descriptors: None,
    })
}

fn load_udfs(module: &PluginModuleRef, path: &Path) -> Result<RVec<PluginUdfDescriptor>> {
    let Some(get) = module.udf_descriptors() else {
        return Ok(RVec::new());
    };
    get().into_rust().map_err(|e| {
        streamling_user_err!("Failed to load UDF descriptors from {:?}: {:?}", path, e)
    })
}

fn load_side_outputs(
    module: &PluginModuleRef,
    path: &Path,
) -> Result<RVec<PluginSideOutputDescriptor>> {
    let Some(get) = module.side_output_descriptors() else {
        return Ok(RVec::new());
    };
    get().into_rust().map_err(|e| {
        streamling_user_err!(
            "Failed to load side output descriptors from {:?}: {:?}",
            path,
            e
        )
    })
}

/// Lightweight summary of a library's exported identifiers for collision checking.
#[derive(Clone, Debug)]
struct RegistrationCandidate {
    origin: PluginLibraryOrigin,
    path: PathBuf,
    plugin_ids: Vec<String>,
    /// Each entry is `(udf_name, aliases)`.
    udfs: Vec<(String, Vec<String>)>,
    side_output_ids: Vec<String>,
}

impl RegistrationCandidate {
    fn from_initialized(lib: &mut InitializedPluginLibrary) -> Result<Self> {
        let udfs = lib
            .udf_descriptors
            .insert(load_udfs(&lib.module, &lib.path)?);
        let side_outputs = lib
            .side_output_descriptors
            .insert(load_side_outputs(&lib.module, &lib.path)?);
        Ok(Self {
            origin: lib.origin.clone(),
            path: lib.path.clone(),
            plugin_ids: lib
                .configuration
                .plugin_ids
                .iter()
                .map(|id| id.to_string())
                .collect(),
            udfs: udfs
                .iter()
                .map(|d| {
                    (
                        d.name.to_string(),
                        d.aliases.iter().map(|a| a.to_string()).collect(),
                    )
                })
                .collect(),
            side_output_ids: side_outputs.iter().map(|d| d.id.to_string()).collect(),
        })
    }
}

fn format_candidate_source(candidate: &RegistrationCandidate) -> String {
    format!("{} ({})", candidate.origin, candidate.path.display())
}

/// Validates that no manifest library collides on plugin IDs, SQL UDF
/// names/aliases (including built-in DataFusion/Streamling SQL functions), or
/// side output IDs. Collisions strictly between `plugin.path` libraries stay
/// last-registered-wins for backward compatibility.
fn validate_registration_collisions(
    candidates: &[RegistrationCandidate],
    builtin_udfs: &HashSet<String>,
) -> Result<()> {
    let mut plugin_owners: HashMap<&str, usize> = HashMap::new();
    let mut side_output_owners: HashMap<&str, usize> = HashMap::new();
    // Maps lowercased UDF name/alias -> (candidate_idx, udf_idx).
    let mut udf_owners: HashMap<String, (usize, usize)> = HashMap::new();

    for (idx, candidate) in candidates.iter().enumerate() {
        for plugin_id in &candidate.plugin_ids {
            if let Some(&prev_idx) = plugin_owners.get(plugin_id.as_str())
                && prev_idx != idx
                && (candidates[prev_idx].origin.is_manifest() || candidate.origin.is_manifest())
            {
                streamling_user_bail!(
                    "Plugin id '{}' collides between {} and {}",
                    plugin_id,
                    format_candidate_source(&candidates[prev_idx]),
                    format_candidate_source(candidate)
                );
            }
            plugin_owners.insert(plugin_id.as_str(), idx);
        }

        for (udf_idx, (udf_name, aliases)) in candidate.udfs.iter().enumerate() {
            let names =
                std::iter::once(udf_name.as_str()).chain(aliases.iter().map(String::as_str));
            for display_name in names {
                let key = display_name.to_ascii_lowercase();
                if candidate.origin.is_manifest() && builtin_udfs.contains(&key) {
                    streamling_user_bail!(
                        "Plugin UDF '{}' from {} collides with a built-in SQL function",
                        display_name,
                        format_candidate_source(candidate)
                    );
                }
                if let Some((prev_idx, prev_udf_idx)) = udf_owners.get(&key) {
                    let is_same_udf = *prev_idx == idx && *prev_udf_idx == udf_idx;
                    if !is_same_udf
                        && (candidates[*prev_idx].origin.is_manifest()
                            || candidate.origin.is_manifest())
                    {
                        streamling_user_bail!(
                            "Plugin UDF '{}' collides between {} and {}",
                            display_name,
                            format_candidate_source(&candidates[*prev_idx]),
                            format_candidate_source(candidate)
                        );
                    }
                }
                udf_owners.insert(key, (idx, udf_idx));
            }
        }

        for side_output_id in &candidate.side_output_ids {
            if let Some(&prev_idx) = side_output_owners.get(side_output_id.as_str())
                && prev_idx != idx
                && (candidates[prev_idx].origin.is_manifest() || candidate.origin.is_manifest())
            {
                streamling_user_bail!(
                    "Side output id '{}' collides between {} and {}",
                    side_output_id,
                    format_candidate_source(&candidates[prev_idx]),
                    format_candidate_source(candidate)
                );
            }
            side_output_owners.insert(side_output_id.as_str(), idx);
        }
    }

    Ok(())
}

fn register_plugin_library(library: InitializedPluginLibrary) -> Result<()> {
    let InitializedPluginLibrary {
        path,
        module: plugin_module,
        configuration: plugin_runtime_configuration,
        udf_descriptors,
        side_output_descriptors,
        ..
    } = library;

    {
        let mut module_registry = PLUGIN_MODULE_REGISTRY
            .write()
            .expect("plugin module registry lock poisoned");
        let mut caps_registry = PLUGIN_DEFAULT_CAPS
            .write()
            .expect("plugin default caps lock poisoned");

        // Register the plugin module for each plugin ID it provides
        for plugin_id in plugin_runtime_configuration.plugin_ids.into_iter() {
            let plugin_id_string = plugin_id.into_rust();
            let plugin_id_key: PluginId = plugin_id_string.clone().into();
            module_registry.insert(plugin_id_key.clone(), plugin_module.clone());

            // If init provided default caps for this id, store them
            if let Some(caps) = plugin_runtime_configuration
                .default_channel_caps
                .get(plugin_id_string.as_str())
            {
                caps_registry.insert(plugin_id_key, *caps);
            }
        }
    }

    // Hand the library an out-of-band shutdown signal. The accessor returns
    // None for libraries built against an older SDK (the field sits after
    // `last_prefix_field`), in which case the SDK falls back to its finite
    // defaults — degraded, never unbounded.
    match plugin_module.set_shutdown_signal() {
        Some(set_signal) => {
            set_signal(create_shutdown_signal());
            info!("Installed shutdown signal for plugin: {:?}", path);
        }
        None => info!(
            "Plugin library predates the shutdown signal; SDK defaults apply: {:?}",
            path
        ),
    }

    let udf_descriptors = match udf_descriptors {
        Some(preloaded) => preloaded,
        None => load_udfs(&plugin_module, &path)?,
    };
    if !udf_descriptors.is_empty() {
        info!(
            "Loaded {} UDF(s) from plugin: {:?}",
            udf_descriptors.len(),
            path
        );
        udf::store_plugin_udfs(udf_descriptors);
    }

    let side_output_descriptors = match side_output_descriptors {
        Some(preloaded) => preloaded,
        None => load_side_outputs(&plugin_module, &path)?,
    };
    if !side_output_descriptors.is_empty() {
        info!(
            "Loaded {} side output(s) from plugin: {:?}",
            side_output_descriptors.len(),
            path
        );
        side_output::store_plugin_side_outputs(side_output_descriptors);
    }

    // Absent for libraries built before table backends, which provide none.
    if let Some(table_backend_descriptors_fn) = plugin_module.table_backend_descriptors() {
        match table_backend_descriptors_fn() {
            ROk(descriptors) => {
                info!(
                    "Loaded {} table backend(s) from plugin: {:?}",
                    descriptors.len(),
                    path
                );
                crate::table::plugin::store_plugin_table_backends(descriptors);
            }
            RErr(e) => {
                streamling_user_bail!(
                    "Failed to load table backend descriptors from {:?}: {:?}",
                    path,
                    e
                );
            }
        }
    }

    Ok(())
}

fn find_plugin(plugin_id: &PluginId) -> Option<Arc<PluginModuleRef>> {
    let module_registry = PLUGIN_MODULE_REGISTRY.read().unwrap();
    module_registry.get(plugin_id).cloned()
}

/// Returns all loaded plugin ids in a stable order.
fn registered_plugin_ids() -> Vec<String> {
    let module_registry = PLUGIN_MODULE_REGISTRY
        .read()
        .expect("plugin module registry lock poisoned");
    let mut ids: Vec<String> = module_registry.keys().map(|id| id.to_string()).collect();
    ids.sort();
    ids
}

/// Resolves a plugin module and includes the loaded ids in any error.
fn require_plugin(plugin_id: &PluginId) -> Result<Arc<PluginModuleRef>> {
    find_plugin(plugin_id).ok_or_else(|| {
        streamling_user_err!(
            "plugin '{}' is not available; check that the plugin type is correct and that the plugin bundle is installed. Registered plugin ids: [{}]",
            plugin_id,
            registered_plugin_ids().join(", ")
        )
    })
}

/// The host's runtime, as plugins take it.
pub(crate) fn host_async_runtime() -> PluginAsyncRuntimeObj {
    create_plugin_async_runtime(Handle::current())
}

fn create_plugin_async_runtime(handle: Handle) -> PluginAsyncRuntimeObj {
    // `TD_Opaque` chooses `RBox<()>` for the erased-pointer parameter
    PluginAsyncRuntime_TO::from_value(PluginTokioWrapper { inner: handle }, TD_Opaque)
}

/// Host-side shutdown signal handed to each plugin library at load time via
/// `PluginModule::set_shutdown_signal`. Bridges the process-global shutdown
/// watch and drain budget across the FFI boundary — the plugin's own copy of
/// those statics can never observe the host's (separate dylib statics), so
/// the handle must be passed explicitly.
#[derive(Clone)]
struct HostShutdownSignal;

impl streamling_plugin::shutdown::ShutdownSignal for HostShutdownSignal {
    fn is_shutting_down(&self) -> bool {
        *crate::shutdown::subscribe().borrow()
    }

    fn cancelled(&self) -> FfiFuture<()> {
        async {
            let mut rx = crate::shutdown::subscribe();
            loop {
                if *rx.borrow_and_update() {
                    return;
                }
                if rx.changed().await.is_err() {
                    // The sender is a process-global static that never drops
                    // in production; park rather than resolve spuriously.
                    std::future::pending::<()>().await;
                }
            }
        }
        .into_ffi()
    }

    fn remaining_budget_ms(&self) -> u64 {
        u64::try_from(crate::shutdown::remaining_budget().as_millis()).unwrap_or(u64::MAX)
    }

    fn request_shutdown(&self) {
        crate::shutdown::request_shutdown();
    }
}

fn create_shutdown_signal() -> streamling_plugin::shutdown::ShutdownSignalObj {
    streamling_plugin::shutdown::ShutdownSignal_TO::from_value(HostShutdownSignal, TD_Opaque)
}

/// With tables on a durable backend, `committed` has the positions of the node in
/// their last commit, none for a transform.
fn create_plugin_state_backend_config(
    app_config: &AppConfig,
    reference_name: &str,
    committed: Option<&SourcePositionsByKey>,
) -> PluginStateBackendConfig {
    let serialized_state_backend_config = serde_json::to_string(&app_config.state_backend)
        .expect("Failed to serialize state backend config");

    let config = PluginStateBackendConfig::new(
        app_config.state_backend_namespace().to_string(),
        reference_name.to_string(),
        serialized_state_backend_config,
    );
    match committed {
        Some(positions) => config
            .with_committed_positions(positions)
            .expect("Failed to serialize the committed source positions"),
        None => config,
    }
}

/// A restart gives a transform just the rows behind the tables' last commit.
fn stateful_transform(reference_name: &str, plugin_type: &PluginId) -> StreamlingError {
    streamling_user_err!(
        "transform '{reference_name}' can't be restored with tables on a durable backend: plugin \
         '{plugin_type}' does not declare that it keeps no state between batches"
    )
}

fn create_channels_with_caps(input: usize, output: usize, metrics: usize) -> PluginChannels {
    PluginChannels {
        input: PluginChannel::new(crossbeam_channel::bounded(input)),
        output: PluginChannel::new(crossbeam_channel::bounded(output)),
        metrics: PluginMetricsChannel::new(crossbeam_channel::bounded(metrics)),
    }
}

/// Default capacity for the plugin→host metrics channel.
/// Distinct from `plugin.channel_capacity` (data-plane backpressure, default 50).
/// Plugins emit with non-blocking `try_send`; a full channel drops the sample
/// (`Encountered error dispatching metrics`) rather than applying backpressure.
/// A `0` metrics cap used to fall back to that 50 and dropped samples on
/// high-rate plugins; this default is the metrics fallback instead.
pub const DEFAULT_PLUGIN_METRICS_CHANNEL_CAPACITY: usize = 4096;

/// Resolve per-plugin channel sizes. A `0` cap means "use the default":
/// input/output fall back to the data-plane default, metrics fall back to
/// the metrics default so a tight output buffer (e.g. Solana's 1) does not
/// also shrink the metrics channel.
fn resolve_channel_caps(
    data_default: usize,
    metrics_default: usize,
    caps: Option<PluginChannelCaps>,
) -> (usize, usize, usize) {
    let Some(caps) = caps else {
        return (data_default, data_default, metrics_default);
    };
    let to_sz = |v: u32, fallback: usize| {
        if v == 0 { fallback } else { v as usize }
    };
    (
        to_sz(caps.input, data_default),
        to_sz(caps.output, data_default),
        to_sz(caps.metrics, metrics_default),
    )
}

fn create_channels_for_plugin(app_config: &AppConfig, plugin_type: &PluginId) -> PluginChannels {
    let default = app_config.plugin.channel_capacity as usize;
    let caps_registry = PLUGIN_DEFAULT_CAPS.read().unwrap();
    let (input, output, metrics) = resolve_channel_caps(
        default,
        DEFAULT_PLUGIN_METRICS_CHANNEL_CAPACITY,
        caps_registry.get(plugin_type).copied(),
    );
    create_channels_with_caps(input, output, metrics)
}

/// Slice for bounded sends into plugin input channels: short enough that a
/// shutdown flip is observed promptly, long enough not to spin.
const PLUGIN_SEND_SLICE: Duration = Duration::from_millis(100);
/// How long a full plugin input channel may keep refusing a message AFTER
/// process shutdown was requested before the host abandons the send.
const PLUGIN_SHUTDOWN_SEND_GRACE: Duration = Duration::from_secs(5);
/// Bound for the sync [`send_to_plugin_blocking`] variant (used for `Init`
/// on a freshly created, near-empty channel — hitting this bound at all
/// means the dispatcher never started consuming).
const PLUGIN_BLOCKING_SEND_BOUND: Duration = Duration::from_secs(5);

/// Shutdown-aware replacement for a blocking crossbeam `send().unwrap()` into
/// a plugin's input channel.
///
/// A full input channel in steady state is ordinary backpressure — a slow
/// plugin is SUPPOSED to slow the pipeline — so before shutdown this waits
/// indefinitely, in short bounded slices instead of one indefinite park. Once
/// shutdown is requested, a plugin that still refuses the message after
/// [`PLUGIN_SHUTDOWN_SEND_GRACE`] is treated as wedged and the send is
/// abandoned with an error, so the caller's drain can wind down instead of
/// holding a runtime worker hostage until the watchdog hard-exits. A
/// disconnected channel (dispatcher already exited) errors immediately — the
/// `.unwrap()`s this replaces panicked the host there. A full channel whose
/// dispatcher exited errors too: the host holds the channel open, so it never
/// disconnects, and nothing would ever drain it.
///
/// On a multi-thread runtime each blocking slice runs under `block_in_place`
/// so sibling tasks migrate off the worker; on a current-thread runtime
/// (unit tests) it blocks directly, bounded by the slice.
pub async fn send_to_plugin<T>(
    sender: &crossbeam_channel::RSender<T>,
    msg: T,
    plugin_id: &str,
    exit: &InstanceExit,
) -> Result<()> {
    let rx = crate::shutdown::subscribe();
    send_to_plugin_with(sender, msg, plugin_id, exit, move || *rx.borrow(), {
        PLUGIN_SHUTDOWN_SEND_GRACE
    })
    .await
}

/// [`send_to_plugin`] with the shutdown signal and grace injected, so tests
/// can exercise the abandon path without flipping the process-wide watch
/// (which would contaminate every later test in the binary).
async fn send_to_plugin_with<T>(
    sender: &crossbeam_channel::RSender<T>,
    msg: T,
    plugin_id: &str,
    exit: &InstanceExit,
    is_shutting_down: impl Fn() -> bool,
    shutdown_grace: Duration,
) -> Result<()> {
    use crossbeam::channel::SendTimeoutError;

    // Fast path: room in the channel (the common case).
    let mut msg = match sender.try_send(msg) {
        Ok(()) => return Ok(()),
        Err(TrySendError::Full(m)) => m,
        Err(TrySendError::Disconnected(_)) => return Err(plugin_channel_closed(plugin_id)),
    };

    let block_in_place_ok = Handle::try_current()
        .map(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
        .unwrap_or(false);
    let mut grace_deadline: Option<std::time::Instant> = None;
    loop {
        let res = if block_in_place_ok {
            tokio::task::block_in_place(|| sender.send_timeout(msg, PLUGIN_SEND_SLICE))
        } else {
            sender.send_timeout(msg, PLUGIN_SEND_SLICE)
        };
        msg = match res {
            Ok(()) => return Ok(()),
            Err(SendTimeoutError::Timeout(m)) => m,
            Err(SendTimeoutError::Disconnected(_)) => {
                return Err(plugin_channel_closed(plugin_id));
            }
        };
        // Only a full channel checks for an exit: a send that fits cannot
        // wedge, and failing it would turn a source forwarder racing its
        // instance's clean completion into a stream error.
        if exit.has_exited() {
            return Err(streamling_err!(
                "plugin '{}' dispatcher exited with its input channel full; cannot deliver message",
                plugin_id
            ));
        }
        if is_shutting_down() {
            let deadline =
                *grace_deadline.get_or_insert_with(|| std::time::Instant::now() + shutdown_grace);
            if std::time::Instant::now() >= deadline {
                return Err(streamling_err!(
                    "plugin '{}' input channel still full {:?} after shutdown was requested; \
                     abandoning the send so the drain can proceed (dispatcher presumed wedged)",
                    plugin_id,
                    shutdown_grace
                ));
            }
        }
        // Yield between slices so a current-thread runtime can run the tasks
        // that would drain this channel.
        tokio::task::yield_now().await;
    }
}

/// Sync-context variant of [`send_to_plugin`] for the two `Init` sends that
/// happen inside DataFusion's non-async `execute()`. `Init` targets a fresh,
/// near-empty channel, so the fixed [`PLUGIN_BLOCKING_SEND_BOUND`] is
/// generous — reaching it means the dispatcher never started consuming, and
/// erroring beats the panic (`unwrap`) and the unbounded park this replaces.
pub fn send_to_plugin_blocking<T>(
    sender: &crossbeam_channel::RSender<T>,
    msg: T,
    plugin_id: &str,
) -> Result<()> {
    use crossbeam::channel::SendTimeoutError;

    match sender.send_timeout(msg, PLUGIN_BLOCKING_SEND_BOUND) {
        Ok(()) => Ok(()),
        Err(SendTimeoutError::Timeout(_)) => Err(streamling_err!(
            "plugin '{}' did not accept a message within {:?} of pipeline start \
             (dispatcher not consuming)",
            plugin_id,
            PLUGIN_BLOCKING_SEND_BOUND
        )),
        Err(SendTimeoutError::Disconnected(_)) => Err(plugin_channel_closed(plugin_id)),
    }
}

/// The stream error a host forwarder raises when a plugin instance reports,
/// through `PluginMsg::Error`, that it failed.
pub(crate) fn plugin_failure(
    instance_key: &str,
    message: &str,
) -> datafusion::error::DataFusionError {
    streamling_err!("plugin {} failed: {}", instance_key, message).into()
}

/// The stream error a host forwarder raises when a plugin instance's
/// dispatcher exits (e.g. a panicking hook) without a `PluginMsg::Error`, so
/// the forwarder would otherwise wait for output that can never arrive.
pub(crate) fn plugin_exited(instance_key: &str) -> datafusion::error::DataFusionError {
    plugin_failure(
        instance_key,
        "its dispatcher exited without reporting a failure",
    )
}

fn plugin_channel_closed(plugin_id: &str) -> crate::error::StreamlingError {
    streamling_err!(
        "plugin '{}' input channel is closed (dispatcher exited); cannot deliver message",
        plugin_id
    )
}

fn create_logging(app_config: &AppConfig) -> PluginLogging {
    if app_config.log_format == "json" {
        PluginLogging::Json
    } else {
        PluginLogging::Plain
    }
}

pub type ExecutionFuture =
    Pin<Box<dyn Future<Output = std::result::Result<(), String>> + Send + 'static>>;

/// Resolves once a plugin instance's dispatcher has exited.
///
/// Observed through its execution future, which the run loop polls; an
/// execution future that is dropped unpolled counts as exited.
#[derive(Clone, Debug)]
pub struct InstanceExit(tokio::sync::watch::Receiver<bool>);

impl InstanceExit {
    pub async fn exited(&mut self) {
        // An error means the execution future was dropped: exited as well.
        let _ = self.0.wait_for(|exited| *exited).await;
    }

    /// Whether the dispatcher has exited. Read it BEFORE draining the
    /// instance's output channel: everything the dispatcher sent precedes its
    /// exit, so an empty channel after an observed exit is final.
    pub fn has_exited(&self) -> bool {
        *self.0.borrow() || self.0.has_changed().is_err()
    }
}

/// Wraps `execution_future` so the returned [`InstanceExit`] resolves when it
/// completes.
pub(crate) fn track_exit(execution_future: ExecutionFuture) -> (ExecutionFuture, InstanceExit) {
    let (exited, exit) = tokio::sync::watch::channel(false);
    let tracked = Box::pin(async move {
        let result = execution_future.await;
        let _ = exited.send(true);
        result
    });
    (tracked, InstanceExit(exit))
}

pub struct InitializedPlugin {
    pub plugin_id: String,
    pub execution_future: ExecutionFuture,
    pub exit: InstanceExit,
    pub channels: PluginChannels,
    /// Expected to be defined for sources and transforms, but not for sinks.
    pub output_schema: Option<SchemaRef>,
    /// See [`partitioned::PluginInstance::restorable`].
    restorable: bool,
}

impl InitializedPlugin {
    pub fn new(
        plugin_id: String,
        execution_future: ExecutionFuture,
        channels: PluginChannels,
        output_schema: Option<SchemaRef>,
    ) -> Result<Self> {
        if let Some(schema) = &output_schema
            && schema.field_with_name(COLUMN_NAME_OP).is_err()
        {
            streamling_user_bail!("Output schema must contain the column '{}'", COLUMN_NAME_OP);
        }

        let (execution_future, exit) = track_exit(execution_future);
        Ok(InitializedPlugin {
            plugin_id,
            execution_future,
            exit,
            channels,
            output_schema,
            restorable: false,
        })
    }

    /// This plugin as the single instance of node `reference_name`.
    pub fn instance(&self, reference_name: String) -> PluginInstance {
        PluginInstance {
            key: reference_name,
            channels: Arc::new(self.channels.clone()),
            exit: self.exit.clone(),
            restorable: self.restorable,
        }
    }
}

/// Convert plugin-returned labels into the `(String, String)` shape expected by
/// `merge_metadata_tags`. The FFI types are `RString`; the registry holds owned `String`s.
fn collect_labels(labels: abi_stable::std_types::RVec<PluginLabel>) -> Vec<(String, String)> {
    labels
        .into_iter()
        .map(|l| (l.key.to_string(), l.value.to_string()))
        .collect()
}

pub fn create_source_plugin(
    app_config: &AppConfig,
    reference_name: String,
    plugin_type: String,
    options: HashMap<String, String>,
    committed: Option<SourcePositionsByKey>,
) -> Result<InitializedPlugin> {
    let plugin_type: PluginId = plugin_type.into();
    let plugin_module = require_plugin(&plugin_type)?;
    let plugin_async_runtime = create_plugin_async_runtime(Handle::current());
    let plugin_state_backend_config =
        create_plugin_state_backend_config(app_config, &reference_name, committed.as_ref());
    let plugin_channels = create_channels_for_plugin(app_config, &plugin_type);

    let create_fn = plugin_module.create();
    let create_result = create_fn(
        plugin_type.to_string().into_c(),
        RNone,
        PluginOptions::new(options),
        plugin_async_runtime,
        plugin_state_backend_config,
        plugin_channels.clone(),
    );

    let mut result = create_result
        .into_rust()
        .map_err(|e| streamling_err!("Plugin creation failed: {:?}", e))?;
    let restorable = result.take_restorable();
    // Validate schema before registering so a missing/invalid output schema does
    // not leave a half-initialized entry in the plugin instance registry.
    let output_schema = result.output_schema.into_option().ok_or_else(|| {
        streamling_err!(
            "source plugin '{}' must provide an output schema (plugin invariant)",
            plugin_type
        )
    })?;
    let labels = collect_labels(result.labels);
    let mapped_future = result
        .execution_future
        .map(|r| r.into_rust().map_err(|msg| msg.into_string()));
    let mut initialized = InitializedPlugin::new(
        plugin_type.to_string(),
        Box::pin(mapped_future),
        plugin_channels.clone(),
        Some(output_schema.into()),
    )?;
    initialized.restorable = restorable;
    register_plugin_instance(initialized.instance(reference_name.clone()));
    merge_metadata_tags(
        &metric_key(&app_config.application_id, &reference_name),
        labels,
    );
    Ok(initialized)
}

pub fn create_transform_plugin(
    app_config: &AppConfig,
    reference_name: String,
    plugin_type: String,
    options: HashMap<String, String>,
    input_schema: SchemaRef,
    durable_tables: bool,
) -> Result<InitializedPlugin> {
    let plugin_type: PluginId = plugin_type.into();
    let plugin_module = require_plugin(&plugin_type)?;
    let plugin_async_runtime = create_plugin_async_runtime(Handle::current());
    let committed = durable_tables.then(SourcePositionsByKey::new);
    let plugin_state_backend_config =
        create_plugin_state_backend_config(app_config, &reference_name, committed.as_ref());
    let plugin_channels = create_channels_for_plugin(app_config, &plugin_type);

    let create_fn = plugin_module.create();
    let create_result = create_fn(
        plugin_type.to_string().into_c(),
        RSome(input_schema.into()),
        PluginOptions::new(options),
        plugin_async_runtime,
        plugin_state_backend_config,
        plugin_channels.clone(),
    );

    let mut result = create_result
        .into_rust()
        .map_err(|e| streamling_err!("Plugin creation failed: {:?}", e))?;
    let restorable = result.take_restorable();
    // Validate schema before registering so a missing/invalid output schema does
    // not leave a half-initialized entry in the plugin instance registry.
    let output_schema = result.output_schema.into_option().ok_or_else(|| {
        streamling_err!(
            "transform plugin '{}' must provide an output schema (plugin invariant)",
            plugin_type
        )
    })?;
    let labels = collect_labels(result.labels);
    let mapped_future = result
        .execution_future
        .map(|r| r.into_rust().map_err(|msg| msg.into_string()));
    let initialized = InitializedPlugin::new(
        plugin_type.to_string(),
        Box::pin(mapped_future),
        plugin_channels.clone(),
        Some(output_schema.into()),
    )?;
    register_plugin_instance(initialized.instance(reference_name.clone()));
    if durable_tables && !restorable {
        return Err(stateful_transform(&reference_name, &plugin_type));
    }
    merge_metadata_tags(
        &metric_key(&app_config.application_id, &reference_name),
        labels,
    );
    Ok(initialized)
}

pub fn create_sink_plugin(
    app_config: &AppConfig,
    reference_name: String,
    plugin_type: String,
    options: HashMap<String, String>,
    input_schema: SchemaRef,
) -> Result<InitializedPlugin> {
    let plugin_type: PluginId = plugin_type.into();
    let plugin_module = require_plugin(&plugin_type)?;
    let plugin_async_runtime = create_plugin_async_runtime(Handle::current());
    let plugin_state_backend_config =
        create_plugin_state_backend_config(app_config, &reference_name, None);
    let plugin_channels = create_channels_for_plugin(app_config, &plugin_type);

    let create_fn = plugin_module.create();
    let create_result = create_fn(
        plugin_type.to_string().into_c(),
        RSome(input_schema.into()),
        PluginOptions::new(options),
        plugin_async_runtime,
        plugin_state_backend_config,
        plugin_channels.clone(),
    );

    let result = create_result
        .into_rust()
        .map_err(|e| streamling_err!("Plugin creation failed: {:?}", e))?;
    // Match source/transform: only register after InitializedPlugin::new succeeds
    // so a future sink-schema invariant cannot leave a half-initialized registry entry.
    let labels = collect_labels(result.labels);
    let mapped_future = result
        .execution_future
        .map(|r| r.into_rust().map_err(|msg| msg.into_string()));
    let initialized = InitializedPlugin::new(
        plugin_type.to_string(),
        Box::pin(mapped_future),
        plugin_channels.clone(),
        None,
    )?;
    register_plugin_instance(initialized.instance(reference_name.clone()));
    merge_metadata_tags(
        &metric_key(&app_config.application_id, &reference_name),
        labels,
    );
    Ok(initialized)
}

pub fn create_preprocessor_plugin(
    app_config: &AppConfig,
    reference_name: String,
    plugin_type: String,
    options: HashMap<String, String>,
) -> Result<InitializedPlugin> {
    let plugin_type: PluginId = plugin_type.into();
    let plugin_module = require_plugin(&plugin_type)?;
    let plugin_async_runtime = create_plugin_async_runtime(Handle::current());
    let plugin_state_backend_config =
        create_plugin_state_backend_config(app_config, &reference_name, None);
    let plugin_channels = create_channels_with_caps(1, 1, 1);

    let create_fn = plugin_module.create();
    let create_result = create_fn(
        plugin_type.to_string().into_c(),
        RNone,
        PluginOptions::new(options),
        plugin_async_runtime,
        plugin_state_backend_config,
        plugin_channels.clone(),
    );

    // Preprocessors are short-lived helpers: they are not registered in
    // PLUGIN_INSTANCE_REGISTRY and do not start the process-wide shutdown watcher
    // (unlike source/transform/sink). FFI create failures are internal/platform.
    // Construct the struct directly (no InitializedPlugin::new): preprocessors have
    // no output schema, so the op-column check in `new` does not apply and init
    // remains infallible after a successful FFI create.
    let result = create_result
        .into_rust()
        .map_err(|e| streamling_err!("Plugin creation failed: {:?}", e))?;
    let mapped_future = result
        .execution_future
        .map(|r| r.into_rust().map_err(|msg| msg.into_string()));
    let (execution_future, exit) = track_exit(Box::pin(mapped_future));
    Ok(InitializedPlugin {
        plugin_id: plugin_type.to_string(),
        execution_future,
        exit,
        channels: plugin_channels,
        output_schema: None,
        restorable: false,
    })
}

/// How long a dispatcher waits before it retries a full channel.
const DISPATCHER_RETRY_INTERVAL: Duration = Duration::from_millis(50);

/// Takes what `plugin` still sends once the returned guard is dropped, which the
/// reader of its output holds. A dispatcher that waits for room in a full channel
/// never gets to its `Terminate`. It takes one message per retry, so that a source
/// does not read on at full speed for nothing.
fn discard_late_output(
    plugin: &PluginInstance,
    scope: &ComponentScope,
) -> tokio::sync::oneshot::Sender<()> {
    let (reader, reader_gone) = tokio::sync::oneshot::channel();
    let output = plugin.channels.output.receiver.clone();
    let exit = plugin.exit.clone();
    let stage = scope.stage_token().clone();
    scope.spawn(stage.run_until_cancelled_owned(async move {
        let _ = reader_gone.await;
        while !exit.has_exited() {
            let _ = output.try_recv();
            tokio::time::sleep(DISPATCHER_RETRY_INTERVAL).await;
        }
    }));
    reader
}

/// Sends `Terminate` to `plugins`, waiting up to `bound` while one's input channel
/// is full. Its dispatcher reads no further message once it exited, so that ends the
/// wait too. Poll the execution futures meanwhile, or the exit goes unnoticed.
pub async fn terminate_plugins(plugins: Vec<PluginInstance>, bound: Duration) {
    futures::future::join_all(plugins.into_iter().map(|plugin| async move {
        info!("Terminating plugin {}", plugin.key);
        let send = async {
            let mut terminate = NonExhaustive::new(PluginMsg::Terminate);
            while let Err(TrySendError::Full(unsent)) =
                plugin.channels.input.sender.try_send(terminate)
            {
                if plugin.exit.has_exited() {
                    return;
                }
                terminate = unsent;
                tokio::time::sleep(IDLE_POLL_INTERVAL).await;
            }
        };
        if tokio::time::timeout(bound, send).await.is_err() {
            warn!(
                "Plugin {} did not take its termination message within {:?}",
                plugin.key, bound
            );
        }
    }))
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn provided(libraries: &[&[&str]]) -> Vec<Vec<String>> {
        libraries
            .iter()
            .map(|ids| ids.iter().map(|id| id.to_string()).collect())
            .collect()
    }

    fn configured(ids: &[&str]) -> Vec<String> {
        ids.iter().map(|id| id.to_string()).collect()
    }

    #[test]
    fn path_plugins_receive_shutdown_signal_before_descriptor_callbacks() {
        use abi_stable::prefix_type::PrefixTypeTrait;
        use std::sync::atomic::{AtomicBool, Ordering};
        use streamling_plugin::{PluginInitializationError, PluginModule};

        static READY: AtomicBool = AtomicBool::new(false);
        static CALLED_AFTER_SIGNAL: AtomicBool = AtomicBool::new(false);
        extern "C" fn init(
            _: PluginLogging,
        ) -> RResult<PluginRuntimeConfiguration, PluginInitializationError> {
            ROk(PluginRuntimeConfiguration {
                plugin_ids: RVec::new(),
                default_channel_caps: Default::default(),
            })
        }
        extern "C" fn signal(_: streamling_plugin::shutdown::ShutdownSignalObj) {
            READY.store(true, Ordering::SeqCst);
        }
        extern "C" fn udfs() -> RResult<RVec<PluginUdfDescriptor>, PluginInitializationError> {
            CALLED_AFTER_SIGNAL.store(READY.load(Ordering::SeqCst), Ordering::SeqCst);
            ROk(RVec::new())
        }
        let base = test_plugins::get_module();
        let module = PluginModule {
            init,
            create: base.create(),
            udf_descriptors: udfs,
            side_output_descriptors: base.side_output_descriptors().unwrap(),
            set_shutdown_signal: signal,
            describe_partitioned: base.describe_partitioned().unwrap(),
            create_partitioned: base.create_partitioned().unwrap(),
            table_backend_descriptors: base.table_backend_descriptors().unwrap(),
        }
        .leak_into_prefix();
        let config = AppConfig::load().unwrap();
        let library = initialize_plugin_module(module, &config, Path::new("legacy")).unwrap();
        assert!(!CALLED_AFTER_SIGNAL.load(Ordering::SeqCst));
        register_plugin_library(library).unwrap();
        assert!(CALLED_AFTER_SIGNAL.load(Ordering::SeqCst));
    }

    #[test]
    fn registration_order_puts_preprocessor_libraries_first_in_configured_order() {
        let order = registration_order(
            &provided(&[&["sink_a"], &["second_pre"], &["source_b"], &["first_pre"]]),
            &configured(&["first_pre", "second_pre"]),
        );
        assert_eq!(order, vec![3, 1, 0, 2]);
    }

    #[test]
    fn registration_order_lists_a_library_providing_several_preprocessors_once() {
        let order = registration_order(
            &provided(&[&["sink_a"], &["pre_x", "pre_y"]]),
            &configured(&["pre_x", "pre_y"]),
        );
        assert_eq!(order, vec![1, 0]);
    }

    #[test]
    fn registration_order_ignores_unprovided_preprocessor_ids() {
        let order = registration_order(
            &provided(&[&["sink_a"], &["source_b"]]),
            &configured(&["missing_pre"]),
        );
        assert_eq!(order, vec![0, 1]);
    }

    #[test]
    fn plugin_library_paths_lists_directory_files_sorted() {
        let dir = tempfile::tempdir().expect("create temp dir");
        for name in ["libc.so", "liba.so", "libb.so"] {
            std::fs::write(dir.path().join(name), b"").expect("write file");
        }
        std::fs::create_dir(dir.path().join("nested")).expect("create nested dir");

        let paths = plugin_library_paths(dir.path()).expect("list plugin paths");
        let names: Vec<_> = paths
            .iter()
            .map(|path| path.file_name().expect("file name").to_owned())
            .collect();
        assert_eq!(names, vec!["liba.so", "libb.so", "libc.so"]);
    }

    /// §1.2 facade: a disconnected input channel (dispatcher exited) must be
    /// a typed error, not the panic the old `send().unwrap()` produced.
    #[tokio::test]
    async fn send_to_plugin_errors_on_disconnected_channel() {
        let (rtx, rrx) = crossbeam_channel::bounded::<u32>(1);
        drop(rrx);
        let (_execution, exit) = track_exit(Box::pin(std::future::pending()));
        let err = send_to_plugin_with(&rtx, 7u32, "p", &exit, || false, Duration::from_secs(1))
            .await
            .expect_err("disconnected channel must error");
        assert!(err.to_string().contains("closed"), "got: {err}");
    }

    /// §1.2 facade: a full channel AFTER shutdown is requested is abandoned
    /// within the grace bound instead of parking forever.
    #[tokio::test]
    async fn send_to_plugin_abandons_full_channel_after_shutdown_grace() {
        let (rtx, _rrx) = crossbeam_channel::bounded::<u32>(1);
        rtx.try_send(1).unwrap(); // fill the single slot; nothing ever drains it

        let (_execution, exit) = track_exit(Box::pin(std::future::pending()));
        let start = std::time::Instant::now();
        let err = send_to_plugin_with(&rtx, 2u32, "p", &exit, || true, Duration::from_millis(300))
            .await
            .expect_err("wedged channel must be abandoned");
        assert!(err.to_string().contains("abandoning"), "got: {err}");
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "must abandon within the grace bound, took {:?}",
            start.elapsed()
        );
    }

    /// §1.2 facade: pre-shutdown a full channel is plain backpressure — the
    /// send must succeed once the dispatcher drains a slot.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_to_plugin_waits_out_backpressure_before_shutdown() {
        let (rtx, rrx) = crossbeam_channel::bounded::<u32>(1);
        rtx.try_send(1).unwrap();

        let drainer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(250));
            let v = rrx.recv().unwrap();
            (v, rrx)
        });
        let (_execution, exit) = track_exit(Box::pin(std::future::pending()));
        send_to_plugin_with(&rtx, 2u32, "p", &exit, || false, Duration::from_millis(100))
            .await
            .expect("send must succeed once a slot frees up");
        let (first, rrx) = drainer.join().unwrap();
        assert_eq!(first, 1);
        assert_eq!(rrx.recv().unwrap(), 2);
    }

    /// A transform or sink whose `is_running()` goes false returns from its
    /// dispatcher cleanly while the host keeps the channel open, so nothing
    /// drains it again: a full channel must fail the send, not wait forever.
    #[tokio::test]
    async fn send_to_plugin_errors_on_full_channel_once_dispatcher_exited() {
        let (rtx, _rrx) = crossbeam_channel::bounded::<u32>(1);
        rtx.try_send(1).unwrap();
        let (execution, exit) = track_exit(Box::pin(async { Ok(()) }));
        execution.await.unwrap();

        let err = tokio::time::timeout(
            Duration::from_secs(5),
            send_to_plugin_with(&rtx, 2u32, "p", &exit, || false, Duration::from_secs(1)),
        )
        .await
        .expect("must not wait on a dispatcher that exited")
        .expect_err("an exited dispatcher must fail the send");
        assert!(err.to_string().contains("exited"), "got: {err}");
    }

    fn instance(key: &str, channels: PluginChannels, exit: InstanceExit) -> PluginInstance {
        PluginInstance {
            key: key.to_string(),
            channels: Arc::new(channels),
            exit,
            restorable: false,
        }
    }

    /// The dispatcher of a source that finished leaves the markers it was sent
    /// meanwhile unread.
    #[tokio::test]
    async fn terminate_does_not_wait_for_a_dispatcher_that_exited() {
        let channels = create_channels_with_caps(1, 1, 1);
        channels
            .input
            .sender
            .try_send(NonExhaustive::new(PluginMsg::Init))
            .expect("fills the single-slot input channel");
        let (execution, exit) = track_exit(Box::pin(std::future::ready(Ok(()))));
        let plugin = instance("finished", channels, exit);
        let terminate = terminate_plugins(vec![plugin], Duration::from_secs(60));
        let (_, finished) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(terminate, execution)
        })
        .await
        .expect("nobody will read the message");
        finished.unwrap();
    }

    /// Regression: the panic hook calls
    /// into plugin termination; with a plugin input channel already full, a
    /// blocking (or even bounded-timeout) send parks the panicking thread and
    /// the process neither crashes nor exits. The non-blocking variant must
    /// return promptly no matter the channel state.
    #[test]
    fn nonblocking_terminate_returns_promptly_with_full_channel() {
        let channels = create_channels_with_caps(1, 1, 1);
        channels
            .input
            .sender
            .try_send(NonExhaustive::new(PluginMsg::Init))
            .expect("fills the single-slot input channel");
        let (_execution, exit) = track_exit(Box::pin(std::future::pending()));
        register_plugin_instance(instance("nonblocking-terminate-test", channels, exit));

        let start = std::time::Instant::now();
        terminate_all_plugins_nonblocking();
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "must not block on a full channel, took {:?}",
            start.elapsed()
        );

        // The registry was drained even though the send could not go through.
        assert!(PLUGIN_INSTANCE_REGISTRY.read().unwrap().is_empty());
    }

    use crate::error::StreamlingError;
    use arrow_schema::Schema;

    /// Unused name that will not be present in the empty default plugin registry.
    const UNKNOWN_PLUGIN: &str = "definitely_not_a_real_plugin";

    fn assert_unknown_plugin_user_error(err: StreamlingError) {
        assert!(
            !err.is_internal(),
            "missing plugin must be a user-facing error"
        );
        let msg = err.to_string();
        assert!(
            msg.contains(UNKNOWN_PLUGIN),
            "error should name the plugin: {msg}"
        );
        assert!(
            msg.contains("is not available"),
            "error should say plugin is not available: {msg}"
        );
        assert!(
            msg.contains(&format!(
                "Registered plugin ids: [{}]",
                registered_plugin_ids().join(", ")
            )),
            "error should name what is actually loaded: {msg}"
        );
    }

    /// Regression: unknown plugins used to `panic!("Plugin {} not found!")`.
    /// They must now return a structured user error (never a panic).
    #[test]
    fn create_source_plugin_unknown_is_user_error_not_panic() {
        let app_config = AppConfig::load().expect("embedded config must load");
        match create_source_plugin(
            &app_config,
            "ref".to_string(),
            UNKNOWN_PLUGIN.to_string(),
            HashMap::new(),
            None,
        ) {
            Ok(_) => panic!("expected Err for unknown plugin"),
            Err(err) => assert_unknown_plugin_user_error(err),
        }
    }

    #[test]
    fn create_transform_plugin_unknown_is_user_error_not_panic() {
        let app_config = AppConfig::load().expect("embedded config must load");
        let empty_schema = Arc::new(Schema::empty());
        match create_transform_plugin(
            &app_config,
            "ref".to_string(),
            UNKNOWN_PLUGIN.to_string(),
            HashMap::new(),
            empty_schema,
            false,
        ) {
            Ok(_) => panic!("expected Err for unknown plugin"),
            Err(err) => assert_unknown_plugin_user_error(err),
        }
    }

    #[test]
    fn create_sink_plugin_unknown_is_user_error_not_panic() {
        let app_config = AppConfig::load().expect("embedded config must load");
        let empty_schema = Arc::new(Schema::empty());
        match create_sink_plugin(
            &app_config,
            "ref".to_string(),
            UNKNOWN_PLUGIN.to_string(),
            HashMap::new(),
            empty_schema,
        ) {
            Ok(_) => panic!("expected Err for unknown plugin"),
            Err(err) => assert_unknown_plugin_user_error(err),
        }
    }

    #[test]
    fn create_preprocessor_plugin_unknown_is_user_error_not_panic() {
        let app_config = AppConfig::load().expect("embedded config must load");
        match create_preprocessor_plugin(
            &app_config,
            "ref".to_string(),
            UNKNOWN_PLUGIN.to_string(),
            HashMap::new(),
        ) {
            Ok(_) => panic!("expected Err for unknown plugin"),
            Err(err) => assert_unknown_plugin_user_error(err),
        }
    }

    /// Regression: a `0` metrics cap (every plugin today) used the data-plane
    /// default of 50, so high-rate plugins overflowed the metrics channel.
    #[test]
    fn resolve_channel_caps_uses_metrics_default_when_unset() {
        assert_eq!(
            resolve_channel_caps(50, 4096, None),
            (50, 50, 4096),
            "no plugin caps: data channels stay at 50, metrics use 4096"
        );
        assert_eq!(
            resolve_channel_caps(
                50,
                4096,
                Some(PluginChannelCaps {
                    input: 0,
                    output: 1,
                    metrics: 0,
                }),
            ),
            (50, 1, 4096),
            "Solana-style output=1 must not shrink the metrics channel to 50"
        );
        assert_eq!(
            resolve_channel_caps(
                50,
                4096,
                Some(PluginChannelCaps {
                    input: 8,
                    output: 8,
                    metrics: 16,
                }),
            ),
            (8, 8, 16),
            "an explicit metrics cap must win"
        );
    }

    fn candidate(
        origin: PluginLibraryOrigin,
        path: &str,
        plugin_ids: &[&str],
        udfs: &[(&str, &[&str])],
        side_output_ids: &[&str],
    ) -> RegistrationCandidate {
        RegistrationCandidate {
            origin,
            path: PathBuf::from(path),
            plugin_ids: plugin_ids.iter().map(|s| (*s).to_string()).collect(),
            udfs: udfs
                .iter()
                .map(|(n, aliases)| {
                    (
                        (*n).to_string(),
                        aliases.iter().map(|a| (*a).to_string()).collect(),
                    )
                })
                .collect(),
            side_output_ids: side_output_ids.iter().map(|s| (*s).to_string()).collect(),
        }
    }

    fn manifest_origin(pkg: &str, ver: &str) -> PluginLibraryOrigin {
        PluginLibraryOrigin::Manifest {
            package: pkg.to_string(),
            version: ver.to_string(),
        }
    }

    #[test]
    fn collision_allows_duplicate_ids_between_path_libraries() {
        let builtins = HashSet::new();
        let candidates = vec![
            candidate(
                PluginLibraryOrigin::Path,
                "/opt/plugins/libbundle.so",
                &["shared.sink"],
                &[("my_udf", &["my_alias"])],
                &["dlq"],
            ),
            candidate(
                PluginLibraryOrigin::Path,
                "/opt/plugins/liboverride.so",
                &["shared.sink"],
                &[("my_udf", &["my_alias"])],
                &["dlq"],
            ),
        ];
        validate_registration_collisions(&candidates, &builtins)
            .expect("path-to-path duplicates must stay last-wins");
    }

    #[test]
    fn collision_rejects_manifest_plugin_id_conflicts_in_all_directions() {
        let builtins = HashSet::new();
        for (a, b) in [
            (
                candidate(
                    PluginLibraryOrigin::Path,
                    "/opt/plugins/liba.so",
                    &["dup.id"],
                    &[],
                    &[],
                ),
                candidate(
                    manifest_origin("@acme/foo", "1.0.0"),
                    "/cache/libb.so",
                    &["dup.id"],
                    &[],
                    &[],
                ),
            ),
            (
                candidate(
                    manifest_origin("@acme/foo", "1.0.0"),
                    "/cache/liba.so",
                    &["dup.id"],
                    &[],
                    &[],
                ),
                candidate(
                    PluginLibraryOrigin::Path,
                    "/opt/plugins/libb.so",
                    &["dup.id"],
                    &[],
                    &[],
                ),
            ),
            (
                candidate(
                    manifest_origin("@acme/foo", "1.0.0"),
                    "/cache/liba.so",
                    &["dup.id"],
                    &[],
                    &[],
                ),
                candidate(
                    manifest_origin("@acme/bar", "2.0.0"),
                    "/cache/libb.so",
                    &["dup.id"],
                    &[],
                    &[],
                ),
            ),
        ] {
            let err = validate_registration_collisions(&[a, b], &builtins)
                .expect_err("manifest plugin id collision must fail");
            assert!(!err.is_internal());
            assert!(err.to_string().contains("dup.id"), "got: {err}");
        }
    }

    #[test]
    fn collision_rejects_manifest_udf_matching_builtin_or_other_plugin() {
        let builtins = &SessionManager::builtin_sql_function_names().unwrap();

        // Collides with DataFusion built-in (case-insensitive) via primary name.
        let builtin_primary = vec![candidate(
            manifest_origin("@acme/udf", "1.0.0"),
            "/cache/libudf.so",
            &[],
            &[("LOWER", &[])],
            &[],
        )];
        let err = validate_registration_collisions(&builtin_primary, builtins)
            .expect_err("built-in UDF override must fail");
        assert!(err.to_string().contains("LOWER"), "got: {err}");

        // Collides with DataFusion built-in via alias (`mean` is alias of `avg`).
        let builtin_alias = vec![candidate(
            manifest_origin("@acme/udf", "1.0.0"),
            "/cache/libudf.so",
            &[],
            &[("custom_avg", &["Mean"])],
            &[],
        )];
        let err = validate_registration_collisions(&builtin_alias, builtins)
            .expect_err("built-in alias override must fail");
        assert!(err.to_string().contains("Mean"), "got: {err}");

        // Collides across two libraries (case-insensitive alias vs primary name).
        let cross_plugin = vec![
            candidate(
                PluginLibraryOrigin::Path,
                "/opt/liba.so",
                &[],
                &[("Eth_Decode", &["decode_log"])],
                &[],
            ),
            candidate(
                manifest_origin("@acme/udf", "1.0.0"),
                "/cache/libb.so",
                &[],
                &[("other_fn", &["DECODE_LOG"])],
                &[],
            ),
        ];
        let err = validate_registration_collisions(&cross_plugin, builtins)
            .expect_err("cross-plugin UDF alias collision must fail");
        assert!(err.to_string().contains("DECODE_LOG"), "got: {err}");
    }

    #[test]
    fn collision_rejects_manifest_side_output_conflict() {
        let builtins = HashSet::new();
        let candidates = vec![
            candidate(
                manifest_origin("@acme/so1", "1.0.0"),
                "/cache/lib1.so",
                &[],
                &[],
                &["audit_sink"],
            ),
            candidate(
                manifest_origin("@acme/so2", "1.0.0"),
                "/cache/lib2.so",
                &[],
                &[],
                &["audit_sink"],
            ),
        ];
        let err = validate_registration_collisions(&candidates, &builtins)
            .expect_err("manifest side output collision must fail");
        assert!(err.to_string().contains("audit_sink"), "got: {err}");
    }

    #[test]
    fn plugin_path_library_specs_returns_empty_when_unset() {
        let app_config = AppConfig::load().expect("embedded config must load");
        assert!(
            plugin_path_library_specs(&app_config)
                .expect("empty path must succeed")
                .is_empty()
        );
    }
}
