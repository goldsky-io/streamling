use super::lockfile::{LockedPlatformAsset, LockedPlugin, sha256_hex, verify_sri_integrity};
use super::manifest::{
    DEFAULT_NPM_REGISTRY, ManifestPluginEntry, VersionMatcher, parse_package_spec,
};
use super::platform::{PlatformKey, host_platform};
use super::store::extract_libraries_from_tgz;
use reqwest::Client;
use reqwest::header::{ACCEPT, AUTHORIZATION};
use semver::Version;
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;
use streamling_core::error::{Result, StreamlingError};
use streamling_core::{streamling_user_bail, streamling_user_err};
use url::Url;

/// Parsed `.npmrc` settings relevant to registry selection and authentication.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NpmrcConfig {
    /// Default `registry=` setting if present.
    pub default_registry: Option<String>,
    /// Scope-specific `@scope:registry=` overrides (key includes `@` prefix).
    pub scoped_registries: HashMap<String, String>,
    /// Host/path prefix (`//host/path` or `//host`) -> bearer token.
    pub auth_tokens: Vec<(String, String)>,
}

impl NpmrcConfig {
    /// Empty `.npmrc` configuration (useful for isolated tests).
    pub fn empty() -> Self {
        Self::default()
    }

    /// Loads user (`~/.npmrc` or `%USERPROFILE%\.npmrc`) and project (`./.npmrc`)
    /// files when present. Missing files are silently ignored.
    pub fn load_default_files() -> Self {
        let mut config = Self::default();
        if let Some(home_npmrc) = user_npmrc_path()
            && let Ok(text) = std::fs::read_to_string(home_npmrc)
        {
            config.merge_str(&text);
        }
        let local_npmrc = Path::new(".npmrc");
        if let Ok(text) = std::fs::read_to_string(local_npmrc) {
            config.merge_str(&text);
        }
        config
    }

    /// Parses `.npmrc` text lines and merges them into `self` (later entries win).
    pub fn merge_str(&mut self, contents: &str) {
        for raw_line in contents.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
                continue;
            }
            let Some((raw_key, raw_val)) = line.split_once('=') else {
                continue;
            };
            let key = raw_key.trim();
            let val = strip_quotes(raw_val.trim());
            let Some(val) = expand_env_vars(&val) else {
                continue;
            };

            if key == "registry" && !val.is_empty() {
                self.default_registry = Some(normalize_registry_url(&val));
            } else if let Some(scope) = key.strip_suffix(":registry")
                && scope.starts_with('@')
                && !val.is_empty()
            {
                self.scoped_registries
                    .insert(scope.to_string(), normalize_registry_url(&val));
            } else if let Some(prefix) = key.strip_suffix(":_authToken")
                && prefix.starts_with("//")
                && !val.is_empty()
            {
                let normalized_prefix = prefix.trim_end_matches('/').to_string();
                if let Some(existing) = self
                    .auth_tokens
                    .iter_mut()
                    .find(|(p, _)| *p == normalized_prefix)
                {
                    existing.1 = val;
                } else {
                    self.auth_tokens.push((normalized_prefix, val));
                }
            }
        }
    }

    /// Selects the effective registry URL for `package`.
    pub fn effective_registry(
        &self,
        package: &str,
        entry_override: Option<&str>,
        manifest_override: Option<&str>,
        config_override: Option<&str>,
    ) -> String {
        if let Some(url) = entry_override.map(str::trim).filter(|s| !s.is_empty()) {
            return normalize_registry_url(url);
        }
        if let Some(url) = manifest_override.map(str::trim).filter(|s| !s.is_empty()) {
            return normalize_registry_url(url);
        }
        if let Some(url) = config_override.map(str::trim).filter(|s| !s.is_empty()) {
            return normalize_registry_url(url);
        }
        if let Some((scope, _)) = package.split_once('/')
            && package.starts_with('@')
            && let Some(scoped_reg) = self.scoped_registries.get(scope)
        {
            return scoped_reg.clone();
        }
        self.default_registry
            .clone()
            .unwrap_or_else(|| DEFAULT_NPM_REGISTRY.to_string())
    }

    /// Sends registry credentials only to the registry's exact origin.
    /// More specific .npmrc path prefixes win over less specific ones.
    pub fn auth_token_for_url(&self, url: &Url, registry_url: Option<&Url>) -> Option<String> {
        if !same_origin(url, registry_url?) {
            return None;
        }
        let key = &url[url::Position::BeforeHost..url::Position::AfterPath];
        let url_key = format!("//{key}");
        if let Some((_, token)) = self
            .auth_tokens
            .iter()
            .filter(|(prefix, _)| {
                url_key
                    .strip_prefix(prefix.as_str())
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
            })
            .max_by_key(|(prefix, _)| prefix.len())
        {
            return Some(token.clone());
        }
        ["STREAMLING_NPM_TOKEN", "NPM_TOKEN"]
            .into_iter()
            .filter_map(|name| std::env::var(name).ok())
            .find(|token| !token.trim().is_empty())
    }
}

fn user_npmrc_path() -> Option<std::path::PathBuf> {
    #[cfg(unix)]
    {
        std::env::var_os("HOME")
            .filter(|v| !v.is_empty())
            .map(|h| std::path::PathBuf::from(h).join(".npmrc"))
    }
    #[cfg(windows)]
    {
        std::env::var_os("USERPROFILE")
            .filter(|v| !v.is_empty())
            .map(|h| std::path::PathBuf::from(h).join(".npmrc"))
    }
}

fn strip_quotes(s: &str) -> String {
    if s.len() >= 2
        && ((s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')))
    {
        s[1..s.len() - 1].to_string()
    } else {
        s.to_string()
    }
}

fn expand_env_vars(input: &str) -> Option<String> {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after_open = &rest[start + 2..];
        let Some(end) = after_open.find('}') else {
            out.push_str(&rest[start..]);
            return Some(out);
        };
        let var_name = &after_open[..end];
        let val = std::env::var(var_name).ok()?;
        if val.is_empty() {
            return None;
        }
        out.push_str(&val);
        rest = &after_open[end + 1..];
    }
    out.push_str(rest);
    Some(out)
}

fn normalize_registry_url(raw: &str) -> String {
    raw.trim().trim_end_matches('/').to_string()
}

fn same_origin(a: &Url, b: &Url) -> bool {
    a.scheme() == b.scheme()
        && a.host_str() == b.host_str()
        && a.port_or_known_default() == b.port_or_known_default()
}

/// Built-in Rust npm registry HTTP client (no Node.js / `npm` CLI required).
pub struct NpmRegistryClient {
    http: Client,
    npmrc: NpmrcConfig,
    packument_cache: Mutex<HashMap<(String, String), Packument>>,
}

#[derive(Debug, Clone, Deserialize)]
struct Packument {
    #[serde(default, rename = "dist-tags")]
    dist_tags: HashMap<String, String>,
    #[serde(default)]
    versions: HashMap<String, PackumentVersion>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PackumentVersion {
    #[serde(default)]
    version: String,
    #[serde(default)]
    dist: Option<PackumentDist>,
    #[serde(default)]
    os: Option<Vec<String>>,
    #[serde(default)]
    cpu: Option<Vec<String>>,
    #[serde(default)]
    libc: Option<Vec<String>>,
    #[serde(default)]
    optional_dependencies: HashMap<String, String>,
    #[serde(default)]
    git_head: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct PackumentDist {
    tarball: String,
    #[serde(default)]
    integrity: Option<String>,
}

impl NpmRegistryClient {
    /// Creates an npm registry client using `npmrc` configuration.
    pub fn new(npmrc: NpmrcConfig) -> Result<Self> {
        let http = Client::builder()
            .timeout(Duration::from_secs(60))
            .connect_timeout(Duration::from_secs(15))
            .user_agent(concat!("streamling/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| StreamlingError::with_cause("Failed to build HTTP client", e))?;
        Ok(Self {
            http,
            npmrc,
            packument_cache: Mutex::new(HashMap::new()),
        })
    }

    /// Resolves a manifest entry against `registry` and downloads every
    /// published platform tarball to record both SRI `integrity` and per-library
    /// SHA-256 hashes in the returned [`LockedPlugin`].
    pub async fn resolve_plugin(
        &self,
        entry: &ManifestPluginEntry,
        registry: &str,
    ) -> Result<LockedPlugin> {
        let packument = self.fetch_packument(registry, &entry.package).await?;
        let meta_ver = select_packument_version(&packument, &entry.version, &entry.package)?;

        let mut platform_candidates: BTreeMap<PlatformKey, (String, PackumentVersion)> =
            BTreeMap::new();

        if !meta_ver.optional_dependencies.is_empty() {
            let mut resolved_deps = Vec::with_capacity(meta_ver.optional_dependencies.len());
            for (dep_key, dep_val) in &meta_ver.optional_dependencies {
                let (target_pkg, target_range) = parse_npm_dependency_target(dep_key, dep_val)?;
                let dep_packument = self.fetch_packument(registry, &target_pkg).await?;
                let dep_ver = select_packument_version(&dep_packument, &target_range, &target_pkg)?;
                resolved_deps.push((target_pkg, dep_ver));
            }

            for &platform in PlatformKey::ALL {
                let matching: Vec<&(String, PackumentVersion)> = resolved_deps
                    .iter()
                    .filter(|(_, ver)| {
                        platform.matches_npm_constraints(
                            ver.os.as_deref(),
                            ver.cpu.as_deref(),
                            ver.libc.as_deref(),
                            true,
                        )
                    })
                    .collect();
                if matching.len() > 1 {
                    let names: Vec<&str> = matching.iter().map(|(p, _)| p.as_str()).collect();
                    streamling_user_bail!(
                        "Ambiguous optionalDependencies for '{}@{}' on platform '{}': {:?}",
                        entry.package,
                        meta_ver.version,
                        platform,
                        names
                    );
                }
                if let Some((pkg, ver)) = matching.into_iter().next() {
                    platform_candidates.insert(platform, (pkg.clone(), ver.clone()));
                }
            }
        }

        // Fall back to treating the package itself as self-contained when no
        // platform-constrained optionalDependencies exist.
        if platform_candidates.is_empty() {
            if !meta_ver.optional_dependencies.is_empty() {
                streamling_user_bail!(
                    "Package '{}@{}' declares optionalDependencies ({:?}) but none match any supported platform",
                    entry.package,
                    meta_ver.version,
                    meta_ver.optional_dependencies.keys().collect::<Vec<_>>()
                );
            }

            let has_explicit_constraints = meta_ver.os.as_ref().is_some_and(|v| !v.is_empty())
                || meta_ver.cpu.as_ref().is_some_and(|v| !v.is_empty())
                || meta_ver.libc.as_ref().is_some_and(|v| !v.is_empty());

            if has_explicit_constraints {
                for &platform in PlatformKey::ALL {
                    if platform.matches_npm_constraints(
                        meta_ver.os.as_deref(),
                        meta_ver.cpu.as_deref(),
                        meta_ver.libc.as_deref(),
                        false,
                    ) {
                        platform_candidates
                            .insert(platform, (entry.package.clone(), meta_ver.clone()));
                    }
                }
            } else {
                let host = host_platform()?;
                platform_candidates.insert(host, (entry.package.clone(), meta_ver.clone()));
            }
        }

        if platform_candidates.is_empty() {
            streamling_user_bail!(
                "No supported platforms found for '{}@{}'",
                entry.package,
                meta_ver.version
            );
        }

        let mut platforms = BTreeMap::new();
        for (platform, (pkg_name, pkg_ver)) in platform_candidates {
            let dist = pkg_ver.dist.as_ref().ok_or_else(|| {
                streamling_user_err!(
                    "Package '{}@{}' is missing 'dist' tarball metadata",
                    pkg_name,
                    pkg_ver.version
                )
            })?;
            let integrity = dist.integrity.clone().ok_or_else(|| {
                streamling_user_err!(
                    "Package '{}@{}' is missing 'dist.integrity' SRI digest",
                    pkg_name,
                    pkg_ver.version
                )
            })?;
            if let Some(pinned) = entry.integrity.get(&platform)
                && *pinned != integrity
            {
                streamling_user_bail!(
                    "Manifest integrity pin mismatch for '{}' ({}): manifest pins '{}', registry has '{}'",
                    entry.package,
                    platform,
                    pinned,
                    integrity
                );
            }

            let tgz_bytes = self.download_tarball(&dist.tarball, registry).await?;
            verify_sri_integrity(&tgz_bytes, &integrity).map_err(|e| {
                streamling_user_err!(
                    "Registry tarball integrity check failed for '{}@{}': {}",
                    pkg_name,
                    pkg_ver.version,
                    e
                )
            })?;

            let extracted = extract_libraries_from_tgz(&tgz_bytes, platform)?;
            let files: BTreeMap<String, String> = extracted
                .iter()
                .map(|(name, bytes)| (name.clone(), sha256_hex(bytes)))
                .collect();

            platforms.insert(
                platform,
                LockedPlatformAsset {
                    package: pkg_name,
                    version: pkg_ver.version,
                    tarball: dist.tarball.clone(),
                    integrity,
                    files,
                },
            );
        }

        Ok(LockedPlugin {
            package: entry.package.clone(),
            version: meta_ver.version,
            registry: normalize_registry_url(registry),
            git_head: meta_ver.git_head,
            platforms,
        })
    }

    /// Downloads and verifies a locked tarball for `asset`.
    pub async fn download_locked_tarball(
        &self,
        asset: &LockedPlatformAsset,
        manifest_pin: Option<&str>,
        registry: &str,
    ) -> Result<Vec<u8>> {
        if let Some(pinned) = manifest_pin
            && pinned != asset.integrity
        {
            streamling_user_bail!(
                "Manifest integrity pin '{}' disagrees with locked integrity '{}' for '{}@{}'",
                pinned,
                asset.integrity,
                asset.package,
                asset.version
            );
        }
        let bytes = self.download_tarball(&asset.tarball, registry).await?;
        verify_sri_integrity(&bytes, &asset.integrity)?;
        Ok(bytes)
    }

    async fn fetch_packument(&self, registry: &str, package: &str) -> Result<Packument> {
        let reg = normalize_registry_url(registry);
        let cache_key = (reg.clone(), package.to_string());
        if let Some(cached) = self
            .packument_cache
            .lock()
            .expect("packument cache mutex poisoned")
            .get(&cache_key)
            .cloned()
        {
            return Ok(cached);
        }

        let reg_url = Url::parse(&reg)
            .map_err(|e| streamling_user_err!("Invalid npm registry URL '{}': {}", registry, e))?;
        // Always request the full packument (`/<encoded-pkg>`, NEVER `/<pkg>/<version>`)
        // because registry.npmjs.org rejects `/<version>` on scoped packages.
        let encoded_pkg = encode_npm_package_for_url(package);
        let endpoint = format!("{reg}/{encoded_pkg}");
        let url = Url::parse(&endpoint)
            .map_err(|e| streamling_user_err!("Invalid npm packument URL '{}': {}", endpoint, e))?;

        let mut req = self
            .http
            .get(url.clone())
            .header(ACCEPT, "application/json");
        if let Some(token) = self.npmrc.auth_token_for_url(&url, Some(&reg_url)) {
            req = req.header(AUTHORIZATION, format!("Bearer {token}"));
        }

        let resp = req.send().await.map_err(|e| {
            StreamlingError::retriable_with_cause(
                format!("Failed to query npm registry for '{package}'"),
                e,
            )
        })?;

        let status = resp.status();
        if status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            return Err(StreamlingError::retriable(format!(
                "npm registry returned HTTP {} for '{}'",
                status, package
            )));
        }
        if !status.is_success() {
            streamling_user_bail!(
                "npm registry returned HTTP {} for package '{}' at '{}'",
                status,
                package,
                url
            );
        }

        let bytes = read_bounded(resp, MAX_METADATA_BYTES, "npm metadata").await?;
        let packument: Packument = serde_json::from_slice(&bytes).map_err(|e| {
            streamling_user_err!("Malformed npm packument JSON for '{}': {}", package, e)
        })?;

        self.packument_cache
            .lock()
            .expect("packument cache mutex poisoned")
            .insert(cache_key, packument.clone());

        Ok(packument)
    }

    async fn download_tarball(&self, tarball_url: &str, registry: &str) -> Result<Vec<u8>> {
        let reg_url = Url::parse(&normalize_registry_url(registry)).ok();
        let url = Url::parse(tarball_url)
            .map_err(|e| streamling_user_err!("Invalid tarball URL '{}': {}", tarball_url, e))?;

        let mut req = self.http.get(url.clone());
        if let Some(token) = self.npmrc.auth_token_for_url(&url, reg_url.as_ref()) {
            req = req.header(AUTHORIZATION, format!("Bearer {token}"));
        }

        let resp = req.send().await.map_err(|e| {
            StreamlingError::retriable_with_cause(
                format!("Failed to download tarball '{tarball_url}'"),
                e,
            )
        })?;

        let status = resp.status();
        if status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            return Err(StreamlingError::retriable(format!(
                "Tarball download returned HTTP {} for '{}'",
                status, tarball_url
            )));
        }
        if !status.is_success() {
            streamling_user_bail!(
                "Tarball download returned HTTP {} for '{}'",
                status,
                tarball_url
            );
        }

        read_bounded(resp, MAX_TARBALL_BYTES, "plugin tarball").await
    }
}

const MAX_METADATA_BYTES: usize = 16 * 1024 * 1024;
const MAX_TARBALL_BYTES: usize = 256 * 1024 * 1024;

// Check actual bytes as well as Content-Length for chunked or decoded bodies.
async fn read_bounded(
    mut response: reqwest::Response,
    limit: usize,
    kind: &str,
) -> Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|len| len > limit as u64)
    {
        streamling_user_bail!("{kind} exceeds the size limit of {limit} bytes");
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| StreamlingError::retriable_with_cause(format!("Failed to read {kind}"), e))?
    {
        if chunk.len() > limit - bytes.len() {
            streamling_user_bail!("{kind} exceeds the size limit of {limit} bytes");
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// Encodes an npm package name for a packument URL (`@scope/pkg` -> `@scope%2Fpkg`).
pub fn encode_npm_package_for_url(package: &str) -> String {
    package.replace('/', "%2F")
}

/// Resolves an `optionalDependencies` entry value, supporting both direct
/// version/range strings (`"0.3.1"`) and Codex-style `npm:<pkg>@<ver>` aliases.
pub fn parse_npm_dependency_target(dep_key: &str, dep_val: &str) -> Result<(String, String)> {
    let trimmed = dep_val.trim();
    if let Some(aliased) = trimmed.strip_prefix("npm:") {
        let (pkg, maybe_ver) = parse_package_spec(aliased)?;
        Ok((pkg, maybe_ver.unwrap_or_else(|| "latest".to_string())))
    } else {
        super::manifest::validate_npm_package_name(dep_key)?;
        Ok((dep_key.to_string(), trimmed.to_string()))
    }
}

fn select_packument_version(
    packument: &Packument,
    spec: &str,
    package_name: &str,
) -> Result<PackumentVersion> {
    let matcher = VersionMatcher::parse(spec)?;
    match matcher {
        VersionMatcher::DistTag(ref tag) => {
            let Some(resolved) = packument.dist_tags.get(tag) else {
                streamling_user_bail!(
                    "Package '{}' does not define dist-tag '{}'",
                    package_name,
                    tag
                );
            };
            packument.versions.get(resolved).cloned().ok_or_else(|| {
                streamling_user_err!(
                    "Package '{}' dist-tag '{}' points to missing version '{}'",
                    package_name,
                    tag,
                    resolved
                )
            })
        }
        _ => {
            let mut best: Option<(Version, &PackumentVersion)> = None;
            for (ver_str, meta) in &packument.versions {
                let Ok(parsed) = Version::parse(ver_str) else {
                    continue;
                };
                if matcher.matches_version(&parsed)
                    && best.as_ref().is_none_or(|(best_v, _)| parsed > *best_v)
                {
                    best = Some((parsed, meta));
                }
            }
            best.map(|(_, v)| v.clone()).ok_or_else(|| {
                streamling_user_err!(
                    "No published version of '{}' matches specifier '{}'",
                    package_name,
                    spec
                )
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn registry_reads_enforce_body_limits() {
        let response = || reqwest::Response::from(axum::http::Response::new("data"));
        assert_eq!(read_bounded(response(), 4, "test").await.unwrap(), b"data");
        assert!(read_bounded(response(), 3, "test").await.is_err());
    }

    #[test]
    fn encodes_scoped_package_names_with_percent2f() {
        assert_eq!(
            encode_npm_package_for_url("@streamling/plugin-community"),
            "@streamling%2Fplugin-community"
        );
        assert_eq!(encode_npm_package_for_url("my-plugin"), "my-plugin");
    }

    #[test]
    fn parses_direct_and_npm_aliased_optional_dependencies() {
        assert_eq!(
            parse_npm_dependency_target("@streamling/p-linux-x64", "^0.3.0").unwrap(),
            ("@streamling/p-linux-x64".to_string(), "^0.3.0".to_string())
        );
        assert_eq!(
            parse_npm_dependency_target(
                "@openai/codex-linux-x64",
                "npm:@openai/codex@0.1.2-linux-x64"
            )
            .unwrap(),
            ("@openai/codex".to_string(), "0.1.2-linux-x64".to_string())
        );
    }

    #[test]
    fn registry_credentials_stay_on_the_configured_origin() {
        let mut config = NpmrcConfig::empty();
        config.merge_str("//npm.example.org/:_authToken=secret");
        let registry = Url::parse("https://npm.example.org/").unwrap();
        for base in ["https://npm.example.org:8443", "http://npm.example.org"] {
            let url = Url::parse(base).unwrap();
            assert_eq!(config.auth_token_for_url(&url, Some(&registry)), None);
        }
    }

    #[test]
    fn npmrc_resolves_scoped_registries_and_host_scoped_auth() {
        let mut cfg = NpmrcConfig::empty();
        cfg.merge_str(
            r#"
# comment
registry=https://registry.example.org/
@acme:registry=https://npm.pkg.github.com
//npm.pkg.github.com/:_authToken=ghp_secret
//registry.example.org/:_authToken="reg_secret"
"#,
        );
        assert_eq!(
            cfg.effective_registry("@acme/plugin-foo", None, None, None),
            "https://npm.pkg.github.com"
        );
        assert_eq!(
            cfg.effective_registry("@other/plugin-bar", None, None, None),
            "https://registry.example.org"
        );

        let gh_url = Url::parse("https://npm.pkg.github.com/@acme%2Fplugin-foo").unwrap();
        assert_eq!(
            cfg.auth_token_for_url(&gh_url, Some(&gh_url)),
            Some("ghp_secret".to_string())
        );

        // Redirected CDN download on a different host must NOT receive the registry token.
        let cdn_url = Url::parse("https://cdn.example.net/tarball.tgz").unwrap();
        assert_eq!(cfg.auth_token_for_url(&cdn_url, Some(&gh_url)), None);
    }

    #[tokio::test]
    async fn resolves_scoped_packument_semver_and_aliases_over_http() {
        use axum::Router;
        use axum::extract::Path as AxumPath;
        use axum::http::StatusCode;
        use axum::response::IntoResponse;
        use axum::routing::get;
        use base64::Engine as _;
        use flate2::{Compression, write::GzEncoder};
        use sha2::{Digest, Sha512};
        use std::sync::Arc;

        fn make_tgz(lib_name: &str, bytes: &[u8]) -> Vec<u8> {
            let mut gz = GzEncoder::new(Vec::new(), Compression::default());
            {
                let mut builder = tar::Builder::new(&mut gz);
                let mut header = tar::Header::new_gnu();
                header.set_size(bytes.len() as u64);
                header.set_mode(0o755);
                header.set_cksum();
                builder
                    .append_data(&mut header, format!("package/{lib_name}"), bytes)
                    .unwrap();
                builder.finish().unwrap();
            }
            gz.finish().unwrap()
        }

        fn sri(bytes: &[u8]) -> String {
            format!(
                "sha512-{}",
                base64::engine::general_purpose::STANDARD.encode(Sha512::digest(bytes))
            )
        }

        let linux_bytes = b"linux-cdylib-bytes";
        let darwin_bytes = b"darwin-cdylib-bytes";
        let linux_tgz = Arc::new(make_tgz("libplug.so", linux_bytes));
        let darwin_tgz = Arc::new(make_tgz("libplug.dylib", darwin_bytes));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");

        let linux_tgz_c = linux_tgz.clone();
        let darwin_tgz_c = darwin_tgz.clone();
        let base_for_meta = base_url.clone();

        let app = Router::new()
            .route(
                "/tarballs/linux.tgz",
                get(move || {
                    let bytes = linux_tgz_c.clone();
                    async move { (*bytes).clone() }
                }),
            )
            .route(
                "/tarballs/darwin.tgz",
                get(move || {
                    let bytes = darwin_tgz_c.clone();
                    async move { (*bytes).clone() }
                }),
            )
            .route(
                "/{pkg}",
                get(move |AxumPath(pkg): AxumPath<String>| {
                    let base = base_for_meta.clone();
                    let l_sri = sri(&linux_tgz);
                    let d_sri = sri(&darwin_tgz);
                    async move {
                        let json = match pkg.as_str() {
                            "@streamling/plugin-demo" => serde_json::json!({
                                "name": "@streamling/plugin-demo",
                                "dist-tags": { "latest": "0.2.0" },
                                "versions": {
                                    "0.1.0": {
                                        "version": "0.1.0",
                                        "optionalDependencies": {}
                                    },
                                    "0.1.5": {
                                        "version": "0.1.5",
                                        "gitHead": "abc123",
                                        "optionalDependencies": {
                                            "@streamling/plugin-demo-linux-x64": "0.1.5",
                                            "@streamling/plugin-demo-darwin-arm64": "npm:@streamling/plugin-demo-aliases@0.1.5-darwin-arm64"
                                        }
                                    },
                                    "0.1.6-alpha.1": {
                                        "version": "0.1.6-alpha.1",
                                        "optionalDependencies": {}
                                    },
                                    "0.2.0": {
                                        "version": "0.2.0",
                                        "optionalDependencies": {}
                                    }
                                }
                            }),
                            "@streamling/plugin-demo-linux-x64" => serde_json::json!({
                                "name": "@streamling/plugin-demo-linux-x64",
                                "versions": {
                                    "0.1.5": {
                                        "version": "0.1.5",
                                        "os": ["linux"],
                                        "cpu": ["x64"],
                                        "libc": ["glibc"],
                                        "dist": {
                                            "tarball": format!("{base}/tarballs/linux.tgz"),
                                            "integrity": l_sri
                                        }
                                    }
                                }
                            }),
                            "@streamling/plugin-demo-aliases" => serde_json::json!({
                                "name": "@streamling/plugin-demo-aliases",
                                "versions": {
                                    "0.1.5-darwin-arm64": {
                                        "version": "0.1.5-darwin-arm64",
                                        "os": ["darwin"],
                                        "cpu": ["arm64"],
                                        "dist": {
                                            "tarball": format!("{base}/tarballs/darwin.tgz"),
                                            "integrity": d_sri
                                        }
                                    }
                                }
                            }),
                            other => {
                                return (StatusCode::NOT_FOUND, format!("unknown {other}"))
                                    .into_response();
                            }
                        };
                        axum::Json(json).into_response()
                    }
                }),
            );

        // Test mock server task; not part of any pipeline drain.
        #[allow(clippy::disallowed_methods)]
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let client = NpmRegistryClient::new(NpmrcConfig::empty()).unwrap();
        let entry = ManifestPluginEntry {
            package: "@streamling/plugin-demo".to_string(),
            version: "^0.1.0".to_string(),
            registry: None,
            integrity: BTreeMap::new(),
        };

        let locked = client.resolve_plugin(&entry, &base_url).await.unwrap();
        assert_eq!(locked.version, "0.1.5");
        assert_eq!(locked.git_head.as_deref(), Some("abc123"));
        assert!(locked.platforms.contains_key(&PlatformKey::LinuxX64Glibc));
        assert!(locked.platforms.contains_key(&PlatformKey::DarwinArm64));
        assert!(!locked.platforms.contains_key(&PlatformKey::LinuxX64Musl));
        assert_eq!(
            locked.platforms[&PlatformKey::LinuxX64Glibc].files["libplug.so"],
            sha256_hex(linux_bytes)
        );
        assert_eq!(
            locked.platforms[&PlatformKey::DarwinArm64].files["libplug.dylib"],
            sha256_hex(darwin_bytes)
        );

        // Explicit manifest integrity pin mismatch must be rejected during lock resolution.
        let mut pinned_bad = entry.clone();
        pinned_bad.integrity.insert(
            PlatformKey::LinuxX64Glibc,
            "sha512-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=="
                .to_string(),
        );
        let err = client
            .resolve_plugin(&pinned_bad, &base_url)
            .await
            .expect_err("manifest pin mismatch must fail");
        assert!(
            err.to_string().contains("integrity pin mismatch"),
            "got: {err}"
        );
    }
}
