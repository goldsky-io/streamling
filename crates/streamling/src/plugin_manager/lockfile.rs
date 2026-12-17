use super::manifest::{VersionMatcher, write_atomic};
use super::platform::PlatformKey;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256, Sha512};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use streamling_core::error::Result;
use streamling_core::{streamling_user_bail, streamling_user_err};

/// Supported lockfile schema version.
pub const LOCKFILE_VERSION: u32 = 1;

/// Contents of `streamling-plugins.lock`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PluginLockfile {
    /// Lockfile format version (currently `1`).
    pub version: u32,
    /// Locked plugin entries sorted deterministically by package name.
    #[serde(default)]
    pub plugins: Vec<LockedPlugin>,
}

impl Default for PluginLockfile {
    fn default() -> Self {
        Self {
            version: LOCKFILE_VERSION,
            plugins: Vec::new(),
        }
    }
}

/// Locked npm resolution for a single manifest plugin entry.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LockedPlugin {
    /// Manifest package name.
    pub package: String,
    /// Exact resolved npm version.
    pub version: String,
    /// Registry base URL from which the package was resolved.
    pub registry: String,
    /// Optional git commit recorded in npm's `gitHead` metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_head: Option<String>,
    /// Locked platform assets keyed by canonical [`PlatformKey`].
    pub platforms: BTreeMap<PlatformKey, LockedPlatformAsset>,
}

/// Locked tarball and extracted library file hashes for one platform.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LockedPlatformAsset {
    /// Resolved platform package name (may equal parent package if self-contained).
    pub package: String,
    /// Resolved platform package version.
    pub version: String,
    /// Tarball download URL.
    pub tarball: String,
    /// npm Subresource Integrity digest (`sha512-...` or `sha256-...`).
    pub integrity: String,
    /// Extracted shared library filenames mapped to lowercase hex `sha256`.
    pub files: BTreeMap<String, String>,
}

impl PluginLockfile {
    /// Reads and validates a lockfile at `path`.
    pub fn load(path: &Path) -> Result<Self> {
        let contents = std::fs::read_to_string(path).map_err(|e| {
            streamling_user_err!("Failed to read plugin lockfile '{}': {}", path.display(), e)
        })?;
        let lockfile: Self = serde_yaml::from_str(&contents).map_err(|e| {
            streamling_user_err!(
                "Failed to parse plugin lockfile '{}': {}",
                path.display(),
                e
            )
        })?;
        if lockfile.version != LOCKFILE_VERSION {
            streamling_user_bail!(
                "Unsupported plugin lockfile version {} in '{}' (expected {})",
                lockfile.version,
                path.display(),
                LOCKFILE_VERSION
            );
        }
        Ok(lockfile)
    }

    /// Writes the lockfile deterministically (sorted by package name) to `path`.
    pub fn save(&self, path: &Path) -> Result<()> {
        let mut normalized = self.clone();
        normalized.version = LOCKFILE_VERSION;
        normalized.plugins.sort_by(|a, b| a.package.cmp(&b.package));
        let yaml = serde_yaml::to_string(&normalized)
            .map_err(|e| streamling_user_err!("Failed to serialize plugin lockfile: {}", e))?;
        write_atomic(path, yaml.as_bytes())
    }

    /// Finds the locked entry for `package`.
    pub fn get(&self, package: &str) -> Option<&LockedPlugin> {
        self.plugins.iter().find(|p| p.package == package)
    }

    /// Inserts or replaces a locked entry for `entry.package`.
    pub fn upsert(&mut self, entry: LockedPlugin) {
        if let Some(existing) = self.plugins.iter_mut().find(|p| p.package == entry.package) {
            *existing = entry;
        } else {
            self.plugins.push(entry);
        }
        self.plugins.sort_by(|a, b| a.package.cmp(&b.package));
    }

    /// Removes `package` from the lockfile if present.
    pub fn remove(&mut self, package: &str) -> bool {
        let before = self.plugins.len();
        self.plugins.retain(|p| p.package != package);
        self.plugins.len() != before
    }
}

impl LockedPlugin {
    /// Checks whether this locked entry satisfies a manifest entry's version
    /// specifier, registry, and explicit integrity pins.
    pub fn satisfies_manifest_entry(
        &self,
        entry: &super::manifest::ManifestPluginEntry,
        effective_registry: &str,
    ) -> Result<bool> {
        if self.package != entry.package {
            return Ok(false);
        }
        if self.registry.trim_end_matches('/') != effective_registry.trim_end_matches('/') {
            return Ok(false);
        }

        let matcher = VersionMatcher::parse(&entry.version)?;
        let locked_semver = semver::Version::parse(&self.version).map_err(|e| {
            streamling_user_err!(
                "Invalid version '{}' in lockfile for '{}': {}",
                self.version,
                self.package,
                e
            )
        })?;
        let version_matches = match matcher {
            // Dist-tags in unlocked mode require checking/refreshing unless `--locked` is set,
            // though `--locked` accepts whatever exact version was locked for that package.
            VersionMatcher::DistTag(_) => false,
            _ => matcher.matches_version(&locked_semver),
        };
        if !version_matches {
            return Ok(false);
        }

        for (platform, expected_pin) in &entry.integrity {
            if self
                .platforms
                .get(platform)
                .is_none_or(|asset| asset.integrity != *expected_pin)
            {
                return Ok(false);
            }
        }

        Ok(true)
    }

    pub(super) fn check_registry(&self, registry: &str) -> Result<()> {
        if self.registry.trim_end_matches('/') != registry.trim_end_matches('/') {
            streamling_user_bail!(
                "Lockfile registry mismatch for '{}': configured '{}', lockfile has '{}'",
                self.package,
                registry,
                self.registry
            );
        }
        Ok(())
    }

    /// Checks whether a locked entry is valid under `--locked` mode (also
    /// allows manifest dist-tags such as `latest` as long as a lock exists and
    /// integrity pins match).
    pub fn satisfies_locked_manifest_entry(
        &self,
        entry: &super::manifest::ManifestPluginEntry,
        registry_override: Option<&str>,
    ) -> Result<()> {
        if let Some(registry) = registry_override {
            self.check_registry(registry)?;
        }

        let matcher = VersionMatcher::parse(&entry.version)?;
        let locked_semver = semver::Version::parse(&self.version).map_err(|e| {
            streamling_user_err!(
                "Invalid version '{}' in lockfile for '{}': {}",
                self.version,
                self.package,
                e
            )
        })?;
        match matcher {
            VersionMatcher::DistTag(_) => {}
            _ if !matcher.matches_version(&locked_semver) => {
                streamling_user_bail!(
                    "Locked version '{}' for '{}' does not satisfy manifest specifier '{}'",
                    self.version,
                    entry.package,
                    entry.version
                );
            }
            _ => {}
        }

        for (platform, expected_pin) in &entry.integrity {
            let Some(asset) = self.platforms.get(platform) else {
                streamling_user_bail!(
                    "Manifest specifies integrity pin for '{}' ({}), but platform is absent from lockfile",
                    entry.package,
                    platform
                );
            };
            if asset.integrity != *expected_pin {
                streamling_user_bail!(
                    "Manifest integrity pin mismatch for '{}' ({}): manifest pins '{}', lockfile has '{}'",
                    entry.package,
                    platform,
                    expected_pin,
                    asset.integrity
                );
            }
        }

        Ok(())
    }
}

/// Derives the lockfile path paired with `manifest_path` (e.g.
/// `streamling-plugins.yaml` -> `streamling-plugins.lock`).
pub fn lockfile_path_for_manifest(manifest_path: &Path) -> PathBuf {
    manifest_path.with_extension("lock")
}

/// Computes the lowercase hex SHA-256 digest of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    hex::encode(digest)
}

/// Computes the lowercase hex SHA-256 digest of a file on disk using streaming I/O.
pub fn hash_file_sha256(path: &Path) -> Result<String> {
    let file = File::open(path).map_err(|e| {
        streamling_user_err!("Failed to open '{}' for hashing: {}", path.display(), e)
    })?;
    let mut reader = BufReader::new(file);
    let mut hasher = Sha256::new();
    let mut buf = [0_u8; 64 * 1024];
    loop {
        let n = reader.read(&mut buf).map_err(|e| {
            streamling_user_err!("Failed to read '{}' for hashing: {}", path.display(), e)
        })?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Verifies `bytes` against an npm W3C Subresource Integrity string (`sha512-...`
/// or `sha256-...`), selecting the strongest supported algorithm when multiple
/// tokens are listed.
pub fn verify_sri_integrity(bytes: &[u8], integrity: &str) -> Result<()> {
    let mut best_sha512: Option<Vec<u8>> = None;
    let mut best_sha256: Option<Vec<u8>> = None;

    for token in integrity.split_ascii_whitespace() {
        let Some((algo, b64)) = token.split_once('-') else {
            streamling_user_bail!("Malformed SRI token '{token}'");
        };
        match algo {
            "sha512" => {
                let decoded = base64::engine::general_purpose::STANDARD
                    .decode(b64)
                    .map_err(|e| streamling_user_err!("Invalid base64 in sha512 SRI: {e}"))?;
                if decoded.len() != 64 {
                    streamling_user_bail!(
                        "Invalid sha512 digest length {} (expected 64)",
                        decoded.len()
                    );
                }
                best_sha512 = Some(decoded);
            }
            "sha256" => {
                let decoded = base64::engine::general_purpose::STANDARD
                    .decode(b64)
                    .map_err(|e| streamling_user_err!("Invalid base64 in sha256 SRI: {e}"))?;
                if decoded.len() != 32 {
                    streamling_user_bail!(
                        "Invalid sha256 digest length {} (expected 32)",
                        decoded.len()
                    );
                }
                best_sha256 = Some(decoded);
            }
            _ => {}
        }
    }

    if let Some(expected) = best_sha512 {
        let actual = Sha512::digest(bytes);
        if actual.as_slice() != expected.as_slice() {
            let actual_b64 = base64::engine::general_purpose::STANDARD.encode(actual);
            streamling_user_bail!(
                "SRI sha512 mismatch: expected '{integrity}', got 'sha512-{actual_b64}'"
            );
        }
        return Ok(());
    }

    if let Some(expected) = best_sha256 {
        let actual = Sha256::digest(bytes);
        if actual.as_slice() != expected.as_slice() {
            let actual_b64 = base64::engine::general_purpose::STANDARD.encode(actual);
            streamling_user_bail!(
                "SRI sha256 mismatch: expected '{integrity}', got 'sha256-{actual_b64}'"
            );
        }
        return Ok(());
    }

    streamling_user_bail!("No supported SRI algorithm (sha512 or sha256) found in '{integrity}'");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sri_integrity_verifies_sha512_and_sha256_and_rejects_mismatch() {
        let payload = b"streamling-plugin-tarball-bytes";
        let sha512_sri = format!(
            "sha512-{}",
            base64::engine::general_purpose::STANDARD.encode(Sha512::digest(payload))
        );
        let sha256_sri = format!(
            "sha256-{}",
            base64::engine::general_purpose::STANDARD.encode(Sha256::digest(payload))
        );

        assert!(verify_sri_integrity(payload, &sha512_sri).is_ok());
        assert!(verify_sri_integrity(payload, &sha256_sri).is_ok());
        assert!(verify_sri_integrity(b"tampered", &sha512_sri).is_err());
        assert!(verify_sri_integrity(payload, "sha1-AAAA").is_err());
    }

    #[test]
    fn missing_pinned_asset_prevents_lock_reuse() {
        let locked = LockedPlugin {
            package: "example".into(),
            version: "1.0.0".into(),
            registry: "https://registry.npmjs.org".into(),
            git_head: None,
            platforms: BTreeMap::new(),
        };
        let entry = super::super::manifest::ManifestPluginEntry {
            package: locked.package.clone(),
            version: locked.version.clone(),
            registry: None,
            integrity: BTreeMap::from([(PlatformKey::LinuxX64Glibc, "sha512-abc".into())]),
        };
        assert!(
            !locked
                .satisfies_manifest_entry(&entry, &locked.registry)
                .unwrap()
        );
    }

    #[test]
    fn lockfile_serializes_sorted_deterministically() {
        let mut lock = PluginLockfile::default();
        let mut files = BTreeMap::new();
        files.insert("libb.so".to_string(), "bb".to_string());
        let mut platforms = BTreeMap::new();
        platforms.insert(
            PlatformKey::LinuxX64Glibc,
            LockedPlatformAsset {
                package: "@acme/b-linux-x64".to_string(),
                version: "1.0.0".to_string(),
                tarball: "https://registry.npmjs.org/@acme/b-linux-x64/-/b.tgz".to_string(),
                integrity: "sha512-abc".to_string(),
                files,
            },
        );

        lock.upsert(LockedPlugin {
            package: "@acme/zeta".to_string(),
            version: "1.0.0".to_string(),
            registry: "https://registry.npmjs.org".to_string(),
            git_head: None,
            platforms: platforms.clone(),
        });
        lock.upsert(LockedPlugin {
            package: "@acme/alpha".to_string(),
            version: "2.0.0".to_string(),
            registry: "https://registry.npmjs.org".to_string(),
            git_head: Some("deadbeef".to_string()),
            platforms,
        });

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("streamling-plugins.lock");
        lock.save(&path).unwrap();
        let loaded = PluginLockfile::load(&path).unwrap();
        assert_eq!(loaded.plugins[0].package, "@acme/alpha");
        assert_eq!(loaded.plugins[1].package, "@acme/zeta");
    }
}
