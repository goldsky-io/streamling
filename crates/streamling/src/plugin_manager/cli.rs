use super::lockfile::{LockedPlugin, PluginLockfile, lockfile_path_for_manifest};
use super::manifest::{
    ManifestPluginEntry, PackageAllowlist, PluginManifest, VersionMatcher, parse_package_spec,
    validate_npm_package_name,
};
use super::platform::{PlatformKey, host_platform};
use super::registry::{NpmRegistryClient, NpmrcConfig};
use super::store::{
    StoreCheck, copy_store_libraries_to_target, default_cache_dir, install_to_store,
    locked_asset_for_platform, verify_store_libraries,
};
use clap::{Args, Subcommand};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use streamling_config::AppConfig;
use streamling_core::error::Result;
use streamling_core::plugin::{
    PluginLibraryOrigin, PluginLibrarySpec, inspect_plugin_library, plugin_path_library_specs,
};
use streamling_core::{streamling_user_bail, streamling_user_err};
use tracing::info;

const DEFAULT_MANIFEST_FILENAME: &str = "streamling-plugins.yaml";

/// Available `streamling plugin` subcommands.
#[derive(Subcommand, Debug, Clone)]
pub enum PluginSubcommand {
    /// Add or update a plugin package in the manifest and lockfile.
    Add(AddArgs),
    /// Remove a plugin package from the manifest and lockfile.
    Remove(RemoveArgs),
    /// Install manifest plugins for the host platform.
    Install(InstallArgs),
    /// Inspect and list plugins configured in plugin.path and the manifest.
    List(ListArgs),
}

/// Arguments for `streamling plugin add`.
#[derive(Args, Debug, Clone)]
pub struct AddArgs {
    /// Package specifier (`<pkg>` or `<pkg>@<version-or-range>`, e.g. `@streamling/plugin-community@^0.3.0`).
    pub package: String,
    /// Override the npm registry URL for this package.
    #[arg(long)]
    pub registry: Option<String>,
    /// Path to the plugin manifest YAML file.
    #[arg(long, default_value = DEFAULT_MANIFEST_FILENAME)]
    pub manifest: PathBuf,
}

/// Arguments for `streamling plugin remove`.
#[derive(Args, Debug, Clone)]
pub struct RemoveArgs {
    /// npm package name to remove from the manifest and lockfile.
    pub package: String,
    /// Path to the plugin manifest YAML file.
    #[arg(long, default_value = DEFAULT_MANIFEST_FILENAME)]
    pub manifest: PathBuf,
}

/// Arguments for `streamling plugin install`.
#[derive(Args, Debug, Clone)]
pub struct InstallArgs {
    /// Fail if the lockfile is missing or out of sync with the manifest.
    #[arg(long)]
    pub locked: bool,
    /// Copy installed libraries flat into `<dir>` for `plugin.path` deployments.
    #[arg(long)]
    pub target: Option<PathBuf>,
    /// Path to the plugin manifest YAML file.
    #[arg(long, default_value = DEFAULT_MANIFEST_FILENAME)]
    pub manifest: PathBuf,
}

/// Arguments for `streamling plugin list`.
#[derive(Args, Debug, Clone)]
pub struct ListArgs {
    /// Path to the plugin manifest YAML file.
    #[arg(long, default_value = DEFAULT_MANIFEST_FILENAME)]
    pub manifest: PathBuf,
}

/// Resolves, verifies, and (when `plugin.auto_install` is true) downloads
/// manifest plugins for pipeline startup.
pub async fn resolve_manifest_libraries_for_startup(
    app_config: &AppConfig,
    manifest_path: &Path,
) -> Result<Vec<PluginLibrarySpec>> {
    let npmrc = NpmrcConfig::load_default_files();
    resolve_manifest_libraries_for_startup_with_npmrc(app_config, manifest_path, &npmrc).await
}

pub async fn resolve_manifest_libraries_for_startup_with_npmrc(
    app_config: &AppConfig,
    manifest_path: &Path,
    npmrc: &NpmrcConfig,
) -> Result<Vec<PluginLibrarySpec>> {
    resolve_manifest_libraries_inner(
        app_config,
        manifest_path,
        npmrc,
        app_config.plugin.auto_install,
    )
    .await
}

// Explicit registry choices also apply to cached plugins. Build-time .npmrc
// settings are only needed for resolution and downloads.
fn registry_override<'a>(
    entry: &'a ManifestPluginEntry,
    manifest: &'a PluginManifest,
    app_config: &'a AppConfig,
) -> Option<&'a str> {
    [
        entry.registry.as_deref(),
        manifest.registry.as_deref(),
        app_config.plugin.registry.as_deref(),
    ]
    .into_iter()
    .flatten()
    .map(str::trim)
    .find(|url| !url.is_empty())
}

async fn resolve_manifest_libraries_inner(
    app_config: &AppConfig,
    manifest_path: &Path,
    npmrc: &NpmrcConfig,
    allow_auto_install: bool,
) -> Result<Vec<PluginLibrarySpec>> {
    let manifest = PluginManifest::load(manifest_path)?;
    let allowlist = PackageAllowlist::from_config(app_config.plugin.allowed_sources.as_deref())?;
    for entry in &manifest.plugins {
        allowlist.check(&entry.package)?;
    }

    if manifest.plugins.is_empty() {
        return Ok(Vec::new());
    }

    let lockfile_path = lockfile_path_for_manifest(manifest_path);
    if !lockfile_path.exists() {
        streamling_user_bail!(
            "Plugin lockfile '{}' is missing; run `streamling plugin install --manifest {}` first",
            lockfile_path.display(),
            manifest_path.display()
        );
    }
    let lockfile = PluginLockfile::load(&lockfile_path)?;
    let host = host_platform()?;
    let cache_dir = default_cache_dir(app_config.plugin.cache_dir.as_deref())?;

    let mut client: Option<NpmRegistryClient> = None;
    let mut specs = Vec::new();

    for entry in &manifest.plugins {
        let registry = registry_override(entry, &manifest, app_config);
        let locked = lockfile.get(&entry.package).ok_or_else(|| {
            streamling_user_err!(
                "No lockfile entry for '{}' in '{}'; run `streamling plugin install --manifest {}`",
                entry.package,
                lockfile_path.display(),
                manifest_path.display()
            )
        })?;
        locked.satisfies_locked_manifest_entry(entry, registry)?;

        let paths = match verify_store_libraries(&cache_dir, locked, host)? {
            StoreCheck::Present(paths) => paths,
            StoreCheck::Missing => {
                if !allow_auto_install {
                    streamling_user_bail!(
                        "Plugin '{}@{}' is not installed in '{}' for platform '{}'; run `streamling plugin install --manifest {}`{}",
                        locked.package,
                        locked.version,
                        cache_dir.display(),
                        host,
                        manifest_path.display(),
                        if app_config.plugin.auto_install {
                            ""
                        } else {
                            " or set plugin.auto_install=true"
                        }
                    );
                }
                info!(
                    "Auto-installing missing locked plugin '{}@{}' ({})",
                    locked.package, locked.version, host
                );
                let registry_client = match client.as_ref() {
                    Some(c) => c,
                    None => {
                        client = Some(NpmRegistryClient::new(npmrc.clone())?);
                        client.as_ref().expect("client just initialized")
                    }
                };
                let pin = entry.integrity.get(&host).map(String::as_str);
                let tgz = registry_client
                    .download_locked_tarball(locked, host, pin, registry)
                    .await?;
                install_to_store(&cache_dir, locked, host, &tgz)?
            }
        };

        for path in paths {
            specs.push(PluginLibrarySpec {
                path,
                origin: PluginLibraryOrigin::Manifest {
                    package: locked.package.clone(),
                    version: locked.version.clone(),
                },
            });
        }
    }

    Ok(specs)
}

/// Executes a `streamling plugin` subcommand.
pub async fn run_plugin_command(action: PluginSubcommand, app_config: &AppConfig) -> Result<()> {
    let npmrc = NpmrcConfig::load_default_files();
    match action {
        PluginSubcommand::Add(cmd) => run_add(cmd, app_config, &npmrc).await,
        PluginSubcommand::Remove(cmd) => run_remove(cmd),
        PluginSubcommand::Install(cmd) => run_install(cmd, app_config, &npmrc).await,
        PluginSubcommand::List(cmd) => run_list(cmd, app_config, &npmrc).await,
    }
}

async fn run_add(args: AddArgs, app_config: &AppConfig, npmrc: &NpmrcConfig) -> Result<()> {
    let (package, maybe_spec) = parse_package_spec(&args.package)?;
    let allowlist = PackageAllowlist::from_config(app_config.plugin.allowed_sources.as_deref())?;
    allowlist.check(&package)?;

    let mut manifest = if args.manifest.exists() {
        PluginManifest::load(&args.manifest)?
    } else {
        PluginManifest::default()
    };

    let lockfile_path = lockfile_path_for_manifest(&args.manifest);
    let mut lockfile = if lockfile_path.exists() {
        PluginLockfile::load(&lockfile_path)?
    } else {
        PluginLockfile::default()
    };

    // Re-adding a package must not silently clear an explicit trust pin or
    // switch a private package back to the default registry.
    let previous = manifest.plugins.iter().find(|p| p.package == package);
    let mut entry = ManifestPluginEntry {
        package: package.clone(),
        version: maybe_spec.unwrap_or_else(|| "latest".to_string()),
        registry: args
            .registry
            .or_else(|| previous.and_then(|p| p.registry.clone())),
        integrity: previous.map(|p| p.integrity.clone()).unwrap_or_default(),
    };
    let effective_registry =
        npmrc.effective_registry(&package, registry_override(&entry, &manifest, app_config));
    let client = NpmRegistryClient::new(npmrc.clone())?;
    let locked = client.resolve_plugin(&entry, &effective_registry).await?;
    locked.satisfies_locked_manifest_entry(&entry, Some(&effective_registry))?;

    if matches!(
        VersionMatcher::parse(&entry.version)?,
        VersionMatcher::DistTag(_)
    ) {
        entry.version = locked.version.clone();
    }
    if let Some(existing) = manifest.plugins.iter_mut().find(|p| p.package == package) {
        *existing = entry;
    } else {
        manifest.plugins.push(entry);
    }

    let host = host_platform()?;
    let cache_dir = default_cache_dir(app_config.plugin.cache_dir.as_deref())?;
    ensure_host_installed(
        &client,
        &cache_dir,
        &locked,
        None,
        host,
        Some(&effective_registry),
    )
    .await?;

    lockfile.upsert(locked.clone());
    manifest.save(&args.manifest)?;
    lockfile.save(&lockfile_path)?;

    println!(
        "Added {}@{} (platform: {}, manifest: {})",
        locked.package,
        locked.version,
        host,
        args.manifest.display()
    );
    Ok(())
}

fn run_remove(args: RemoveArgs) -> Result<()> {
    validate_npm_package_name(&args.package)?;
    let mut manifest = PluginManifest::load(&args.manifest)?;
    let before = manifest.plugins.len();
    manifest.plugins.retain(|p| p.package != args.package);
    if manifest.plugins.len() == before {
        streamling_user_bail!(
            "Plugin '{}' is not present in '{}'",
            args.package,
            args.manifest.display()
        );
    }
    manifest.save(&args.manifest)?;

    let lockfile_path = lockfile_path_for_manifest(&args.manifest);
    if lockfile_path.exists() {
        let mut lockfile = PluginLockfile::load(&lockfile_path)?;
        if lockfile.remove(&args.package) {
            lockfile.save(&lockfile_path)?;
        }
    }

    println!("Removed {}", args.package);
    Ok(())
}

async fn run_install(args: InstallArgs, app_config: &AppConfig, npmrc: &NpmrcConfig) -> Result<()> {
    let manifest = PluginManifest::load(&args.manifest)?;
    let allowlist = PackageAllowlist::from_config(app_config.plugin.allowed_sources.as_deref())?;
    for entry in &manifest.plugins {
        allowlist.check(&entry.package)?;
    }

    let lockfile_path = lockfile_path_for_manifest(&args.manifest);
    let host = host_platform()?;
    let cache_dir = default_cache_dir(app_config.plugin.cache_dir.as_deref())?;
    let client = NpmRegistryClient::new(npmrc.clone())?;

    let lockfile = if args.locked {
        if !lockfile_path.exists() {
            streamling_user_bail!(
                "Cannot run `plugin install --locked`: lockfile '{}' does not exist",
                lockfile_path.display()
            );
        }
        let lockfile = PluginLockfile::load(&lockfile_path)?;
        for entry in &manifest.plugins {
            let registry = registry_override(entry, &manifest, app_config);
            let locked = lockfile.get(&entry.package).ok_or_else(|| {
                streamling_user_err!(
                    "Lockfile '{}' is missing entry for '{}'",
                    lockfile_path.display(),
                    entry.package
                )
            })?;
            locked.satisfies_locked_manifest_entry(entry, registry)?;
        }
        lockfile
    } else {
        let mut lockfile = if lockfile_path.exists() {
            PluginLockfile::load(&lockfile_path)?
        } else {
            PluginLockfile::default()
        };
        let manifest_packages: HashSet<&str> = manifest
            .plugins
            .iter()
            .map(|e| e.package.as_str())
            .collect();
        let mut changed = !lockfile_path.exists();
        let before_len = lockfile.plugins.len();
        lockfile
            .plugins
            .retain(|p| manifest_packages.contains(p.package.as_str()));
        if lockfile.plugins.len() != before_len {
            changed = true;
        }

        for entry in &manifest.plugins {
            let effective_registry = npmrc.effective_registry(
                &entry.package,
                registry_override(entry, &manifest, app_config),
            );
            let locked = match lockfile.get(&entry.package) {
                Some(existing)
                    if existing.satisfies_manifest_entry(entry, &effective_registry)? =>
                {
                    if existing.platforms.contains_key(&host) {
                        continue;
                    }
                    // Fill just the missing host at the already selected version.
                    // Keep other machines' verified assets even for self-contained packages.
                    let exact = ManifestPluginEntry {
                        version: existing.version.clone(),
                        ..entry.clone()
                    };
                    let mut resolved = client.resolve_plugin(&exact, &effective_registry).await?;
                    resolved.platforms.extend(existing.platforms.clone());
                    resolved
                }
                _ => client.resolve_plugin(entry, &effective_registry).await?,
            };
            locked.satisfies_locked_manifest_entry(entry, Some(&effective_registry))?;
            locked_asset_for_platform(&locked, host)?;
            lockfile.upsert(locked);
            changed = true;
        }
        if changed {
            lockfile.save(&lockfile_path)?;
        }
        lockfile
    };

    let mut installed_count = 0usize;
    for entry in &manifest.plugins {
        let locked = lockfile
            .get(&entry.package)
            .expect("lockfile verified above to contain every manifest plugin");
        let pin = entry.integrity.get(&host).map(String::as_str);
        let registry = registry_override(entry, &manifest, app_config);
        let paths = ensure_host_installed(&client, &cache_dir, locked, pin, host, registry).await?;
        if let Some(ref target_dir) = args.target {
            copy_store_libraries_to_target(target_dir, &locked.package, &paths)?;
        }
        installed_count += 1;
    }

    if let Some(target_dir) = args.target {
        println!(
            "Installed {installed_count} plugin(s) into {}",
            target_dir.display()
        );
    } else {
        println!(
            "Installed {installed_count} plugin(s) into {}",
            cache_dir.display()
        );
    }
    Ok(())
}

async fn run_list(args: ListArgs, app_config: &AppConfig, npmrc: &NpmrcConfig) -> Result<()> {
    let mut specs = plugin_path_library_specs(app_config)?;

    if args.manifest.exists() {
        let manifest_specs =
            resolve_manifest_libraries_inner(app_config, &args.manifest, npmrc, false).await?;
        specs.extend(manifest_specs);
    }

    if specs.is_empty() {
        println!("No plugins configured.");
        return Ok(());
    }

    for spec in &specs {
        let info = inspect_plugin_library(spec, app_config)?;
        println!("{} ({})", info.origin, info.path.display());
        println!(
            "  sdk: {} (host: {}{})",
            info.sdk_version,
            info.host_sdk_version,
            if info.compat_mode {
                ", compat-mode"
            } else {
                ""
            }
        );
        if !info.plugin_ids.is_empty() {
            println!("  plugin_ids: {}", info.plugin_ids.join(", "));
        }
        if !info.udf_names.is_empty() {
            println!("  udfs: {}", info.udf_names.join(", "));
        }
        if !info.side_output_ids.is_empty() {
            println!("  side_outputs: {}", info.side_output_ids.join(", "));
        }
    }

    Ok(())
}

async fn ensure_host_installed(
    client: &NpmRegistryClient,
    cache_dir: &Path,
    locked: &LockedPlugin,
    manifest_pin: Option<&str>,
    host: PlatformKey,
    registry: Option<&str>,
) -> Result<Vec<PathBuf>> {
    match verify_store_libraries(cache_dir, locked, host)? {
        StoreCheck::Present(paths) => Ok(paths),
        StoreCheck::Missing => {
            let tgz = client
                .download_locked_tarball(locked, host, manifest_pin, registry)
                .await?;
            install_to_store(cache_dir, locked, host, &tgz)
        }
    }
}
