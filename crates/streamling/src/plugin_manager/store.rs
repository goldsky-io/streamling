use super::lockfile::{
    LockedPlatformAsset, LockedPlugin, hash_file_sha256, sha256_hex, verify_sri_integrity,
};
use super::manifest::validate_npm_package_name;
use super::platform::PlatformKey;
use flate2::read::GzDecoder;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use streamling_core::error::Result;
use streamling_core::{streamling_user_bail, streamling_user_err};
use tar::{Archive, EntryType};

/// Result of checking whether a locked plugin's host libraries are present and
/// verified in the local store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreCheck {
    /// All expected library files exist on disk and match their locked SHA-256 digests.
    Present(Vec<PathBuf>),
    /// One or more library files are not yet cached in the store (none tampered).
    Missing,
}

/// Resolves the local plugin cache directory from `plugin.cache_dir` or the
/// platform default (`$XDG_CACHE_HOME/streamling/plugins` /
/// `~/.cache/streamling/plugins` on Unix; `%LOCALAPPDATA%\streamling\plugins`
/// on Windows).
pub fn default_cache_dir(configured: Option<&str>) -> Result<PathBuf> {
    if let Some(dir) = configured.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(PathBuf::from(dir));
    }

    #[cfg(unix)]
    {
        if let Some(xdg) = std::env::var_os("XDG_CACHE_HOME").filter(|v| !v.is_empty()) {
            return Ok(PathBuf::from(xdg).join("streamling").join("plugins"));
        }
        if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
            return Ok(PathBuf::from(home)
                .join(".cache")
                .join("streamling")
                .join("plugins"));
        }
    }

    #[cfg(windows)]
    {
        if let Some(local) = std::env::var_os("LOCALAPPDATA").filter(|v| !v.is_empty()) {
            return Ok(PathBuf::from(local).join("streamling").join("plugins"));
        }
        if let Some(profile) = std::env::var_os("USERPROFILE").filter(|v| !v.is_empty()) {
            return Ok(PathBuf::from(profile)
                .join(".cache")
                .join("streamling")
                .join("plugins"));
        }
    }

    streamling_user_bail!(
        "Cannot determine default plugin cache directory; set plugin.cache_dir or STREAMLING__PLUGIN__CACHE_DIR"
    )
}

/// Computes the cache directory for a locked platform tarball.
pub fn package_store_dir(
    cache_dir: &Path,
    locked: &LockedPlugin,
    platform: PlatformKey,
) -> Result<PathBuf> {
    let package = &locked.package;
    let version = &locked.version;
    let asset = locked_asset_for_platform(locked, platform)?;
    validate_npm_package_name(package)?;
    if version.is_empty()
        || version.contains('/')
        || version.contains('\\')
        || version.contains("..")
        || version.chars().any(char::is_whitespace)
    {
        streamling_user_bail!("Invalid version '{version}' for store path");
    }

    let mut dir = cache_dir.to_path_buf();
    if let Some((scope, name)) = package.split_once('/') {
        dir.push(scope);
        dir.push(name);
    } else {
        dir.push(package);
    }
    dir.push(version);
    dir.push(platform.as_str());
    // SRI uses base64, which can contain path separators.
    dir.push(sha256_hex(asset.integrity.as_bytes()));
    Ok(dir)
}

/// Formats a package name into a flat filename prefix for `--target` installs
/// (e.g. `@streamling/plugin-community` -> `streamling__plugin-community`).
pub fn sanitized_target_prefix(package: &str) -> String {
    package.trim_start_matches('@').replace('/', "__")
}

/// Extracts every shared library regular file (`.so` / `.dylib` / `.dll` for
/// `platform`) from an npm `.tgz` archive in memory.
///
/// Rejects path traversal (`..`, absolute paths), non-regular library entries
/// (e.g., symlinks), duplicate library basenames, and archives with zero
/// matching libraries.
pub fn extract_libraries_from_tgz(
    tgz_bytes: &[u8],
    platform: PlatformKey,
) -> Result<BTreeMap<String, Vec<u8>>> {
    let ext = platform.library_extension();
    const MAX_UNPACKED_BYTES: u64 = 512 * 1024 * 1024;
    let gz = GzDecoder::new(tgz_bytes).take(MAX_UNPACKED_BYTES);
    let mut archive = Archive::new(gz);
    let mut remaining = MAX_UNPACKED_BYTES;

    let mut libraries: BTreeMap<String, Vec<u8>> = BTreeMap::new();

    let entries = archive
        .entries()
        .map_err(|e| streamling_user_err!("Failed to read plugin tarball entries: {}", e))?;

    for entry_res in entries {
        let mut entry = entry_res
            .map_err(|e| streamling_user_err!("Failed to parse plugin tarball entry: {}", e))?;
        remaining = remaining.checked_sub(entry.size()).ok_or_else(|| {
            streamling_user_err!(
                "Unpacked plugin tarball exceeds the size limit of {MAX_UNPACKED_BYTES} bytes"
            )
        })?;
        let entry_path = entry
            .path()
            .map_err(|e| streamling_user_err!("Invalid path in plugin tarball: {}", e))?;

        for component in entry_path.components() {
            match component {
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    streamling_user_bail!(
                        "Unsafe path '{}' in plugin tarball",
                        entry_path.display()
                    );
                }
                Component::CurDir | Component::Normal(_) => {}
            }
        }

        let Some(basename) = entry_path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };

        let is_library = basename.to_ascii_lowercase().ends_with(ext);
        if !is_library {
            continue;
        }

        let entry_display = entry_path.display().to_string();
        let entry_type = entry.header().entry_type();
        if entry_type != EntryType::Regular {
            streamling_user_bail!(
                "Refusing non-regular library entry '{}' in plugin tarball",
                entry_display
            );
        }

        let filename = basename.to_string();
        if libraries.contains_key(&filename) {
            streamling_user_bail!(
                "Duplicate library filename '{}' inside plugin tarball",
                filename
            );
        }

        let mut buf = Vec::new();
        std::io::Read::read_to_end(&mut entry, &mut buf).map_err(|e| {
            streamling_user_err!(
                "Failed to read '{}' from plugin tarball: {}",
                entry_display,
                e
            )
        })?;
        if buf.len() as u64 != entry.size() {
            streamling_user_bail!("Truncated library '{filename}' in plugin tarball");
        }
        libraries.insert(filename, buf);
    }

    if archive.into_inner().limit() == 0 {
        streamling_user_bail!(
            "Unpacked plugin tarball reached the size limit of {MAX_UNPACKED_BYTES} bytes"
        );
    }

    if libraries.is_empty() {
        streamling_user_bail!(
            "Plugin tarball contains no '{}' shared libraries for platform '{}'",
            ext,
            platform
        );
    }

    Ok(libraries)
}

/// Verifies cached library files for `locked` on `platform` against the
/// lockfile's per-file SHA-256 hashes.
///
/// Any existing file whose hash mismatches fails immediately (never silently
/// overwritten or skipped).
pub fn verify_store_libraries(
    cache_dir: &Path,
    locked: &LockedPlugin,
    platform: PlatformKey,
) -> Result<StoreCheck> {
    let asset = locked_asset_for_platform(locked, platform)?;
    if asset.files.is_empty() {
        streamling_user_bail!(
            "Lockfile entry for '{}' ({}) lists no library files for '{}'",
            locked.package,
            locked.version,
            platform
        );
    }

    let dir = package_store_dir(cache_dir, locked, platform)?;
    let mut paths = Vec::with_capacity(asset.files.len());
    let mut any_missing = false;

    for (filename, expected_sha256) in &asset.files {
        validate_safe_filename(filename)?;
        let file_path = dir.join(filename);
        if !file_path.exists() {
            any_missing = true;
            continue;
        }
        let actual = hash_file_sha256(&file_path)?;
        if actual != *expected_sha256 {
            streamling_user_bail!(
                "Integrity verification failed for cached plugin library '{}' ({}@{}): expected sha256 {}, got {}",
                file_path.display(),
                locked.package,
                locked.version,
                expected_sha256,
                actual
            );
        }
        paths.push(file_path);
    }

    if any_missing {
        Ok(StoreCheck::Missing)
    } else {
        Ok(StoreCheck::Present(paths))
    }
}

/// Verifies `tgz_bytes` against `LockedPlugin`'s asset SRI and per-file SHA-256
/// hashes, then atomically installs the extracted libraries into the local store.
pub fn install_to_store(
    cache_dir: &Path,
    locked: &LockedPlugin,
    platform: PlatformKey,
    tgz_bytes: &[u8],
) -> Result<Vec<PathBuf>> {
    let asset = locked_asset_for_platform(locked, platform)?;
    let libraries = verify_and_extract_locked_libraries(locked, platform, asset, tgz_bytes)?;

    let dest_dir = package_store_dir(cache_dir, locked, platform)?;
    let dest_parent = dest_dir
        .parent()
        .ok_or_else(|| streamling_user_err!("Invalid store path '{}'", dest_dir.display()))?;
    std::fs::create_dir_all(dest_parent).map_err(|e| {
        streamling_user_err!(
            "Failed to create plugin store directory '{}': {}",
            dest_parent.display(),
            e
        )
    })?;

    if !dest_dir.exists() {
        let temp_dir = tempfile::tempdir_in(dest_parent).map_err(|e| {
            streamling_user_err!(
                "Failed to create temporary staging directory in '{}': {}",
                dest_parent.display(),
                e
            )
        })?;
        for (filename, bytes) in &libraries {
            write_library_file(&temp_dir.path().join(filename), bytes)?;
        }
        let staged_path = temp_dir.keep();
        match std::fs::rename(&staged_path, &dest_dir) {
            Ok(()) => {}
            Err(rename_err) => {
                // Another process may have created dest_dir concurrently, or
                // partial repair on Windows/Unix requires atomic per-file rename.
                if dest_dir.exists() {
                    let _ = std::fs::remove_dir_all(&staged_path);
                    write_libraries_atomically_into_existing(&dest_dir, &libraries)?;
                } else {
                    let _ = std::fs::remove_dir_all(&staged_path);
                    streamling_user_bail!(
                        "Failed to install plugin into '{}': {}",
                        dest_dir.display(),
                        rename_err
                    );
                }
            }
        }
    } else {
        write_libraries_atomically_into_existing(&dest_dir, &libraries)?;
    }

    Ok(libraries
        .keys()
        .map(|filename| dest_dir.join(filename))
        .collect())
}

/// Copies already-verified store libraries into a flat `--target` directory
/// named `<sanitized_pkg>__<filename>`.
pub fn copy_store_libraries_to_target(
    target_dir: &Path,
    package: &str,
    store_paths: &[PathBuf],
) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(target_dir).map_err(|e| {
        streamling_user_err!(
            "Failed to create target plugin directory '{}': {}",
            target_dir.display(),
            e
        )
    })?;
    let prefix = sanitized_target_prefix(package);
    let mut out = Vec::with_capacity(store_paths.len());
    for src in store_paths {
        let filename = src
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| streamling_user_err!("Invalid library path '{}'", src.display()))?;
        let bytes = std::fs::read(src).map_err(|e| {
            streamling_user_err!("Failed to read cached plugin '{}': {}", src.display(), e)
        })?;
        let dest = target_dir.join(format!("{prefix}__{filename}"));
        write_library_file_atomic(&dest, &bytes)?;
        out.push(dest);
    }
    Ok(out)
}

/// Verifies `tgz_bytes` against `locked` and returns `(filename, bytes)` after
/// checking both SRI tarball integrity and every per-file SHA-256 digest.
pub(crate) fn verify_and_extract_locked_libraries(
    locked: &LockedPlugin,
    platform: PlatformKey,
    asset: &LockedPlatformAsset,
    tgz_bytes: &[u8],
) -> Result<BTreeMap<String, Vec<u8>>> {
    verify_sri_integrity(tgz_bytes, &asset.integrity).map_err(|e| {
        streamling_user_err!(
            "Tarball integrity verification failed for '{}@{}' ({}): {}",
            locked.package,
            locked.version,
            platform,
            e
        )
    })?;

    let libraries = extract_libraries_from_tgz(tgz_bytes, platform)?;

    if libraries.len() != asset.files.len() {
        streamling_user_bail!(
            "Extracted library list mismatch for '{}@{}' ({}): expected {:?}, found {:?}",
            locked.package,
            locked.version,
            platform,
            asset.files.keys().collect::<Vec<_>>(),
            libraries.keys().collect::<Vec<_>>()
        );
    }

    for (filename, bytes) in &libraries {
        validate_safe_filename(filename)?;
        let Some(expected_sha) = asset.files.get(filename) else {
            streamling_user_bail!(
                "Unexpected library '{}' in tarball for '{}@{}' ({})",
                filename,
                locked.package,
                locked.version,
                platform
            );
        };
        let actual_sha = sha256_hex(bytes);
        if actual_sha != *expected_sha {
            streamling_user_bail!(
                "Extracted library '{}' sha256 mismatch for '{}@{}' ({}): expected {}, got {}",
                filename,
                locked.package,
                locked.version,
                platform,
                expected_sha,
                actual_sha
            );
        }
    }

    Ok(libraries)
}

pub(crate) fn locked_asset_for_platform(
    locked: &LockedPlugin,
    platform: PlatformKey,
) -> Result<&LockedPlatformAsset> {
    locked.platforms.get(&platform).ok_or_else(|| {
        let available: Vec<&str> = locked.platforms.keys().map(|k| k.as_str()).collect();
        streamling_user_err!(
            "Plugin '{}@{}' has no locked package for platform '{}' (locked platforms: [{}])",
            locked.package,
            locked.version,
            platform,
            available.join(", ")
        )
    })
}

fn validate_safe_filename(filename: &str) -> Result<()> {
    if filename.is_empty()
        || filename.contains('/')
        || filename.contains('\\')
        || filename == "."
        || filename == ".."
    {
        streamling_user_bail!("Unsafe library filename '{filename}'");
    }
    Ok(())
}

fn write_libraries_atomically_into_existing(
    dest_dir: &Path,
    libraries: &BTreeMap<String, Vec<u8>>,
) -> Result<()> {
    for (filename, bytes) in libraries {
        validate_safe_filename(filename)?;
        write_library_file_atomic(&dest_dir.join(filename), bytes)?;
    }
    Ok(())
}

fn write_library_file(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    let mut file = opts
        .open(path)
        .map_err(|e| streamling_user_err!("Failed to create '{}': {}", path.display(), e))?;
    file.write_all(bytes)
        .and_then(|()| file.flush())
        .map_err(|e| streamling_user_err!("Failed to write '{}': {}", path.display(), e))?;
    set_executable_permissions(&file, path)?;
    Ok(())
}

fn write_library_file_atomic(dest: &Path, bytes: &[u8]) -> Result<()> {
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| streamling_user_err!("Invalid destination '{}'", dest.display()))?;
    let mut temp = tempfile::NamedTempFile::new_in(parent).map_err(|e| {
        streamling_user_err!(
            "Failed to create temporary file in '{}': {}",
            parent.display(),
            e
        )
    })?;
    temp.write_all(bytes)
        .and_then(|()| temp.flush())
        .map_err(|e| streamling_user_err!("Failed to write '{}': {}", dest.display(), e))?;
    set_executable_permissions(temp.as_file(), dest)?;
    temp.persist(dest)
        .map_err(|e| streamling_user_err!("Failed to persist '{}': {}", dest.display(), e.error))?;
    Ok(())
}

#[cfg(unix)]
fn set_executable_permissions(file: &File, path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mut perms = file
        .metadata()
        .map_err(|e| {
            streamling_user_err!("Failed to read metadata for '{}': {}", path.display(), e)
        })?
        .permissions();
    perms.set_mode(0o755);
    file.set_permissions(perms).map_err(|e| {
        streamling_user_err!("Failed to set permissions on '{}': {}", path.display(), e)
    })
}

#[cfg(not(unix))]
fn set_executable_permissions(_file: &File, _path: &Path) -> Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;
    use flate2::{Compression, write::GzEncoder};
    use sha2::{Digest, Sha512};

    pub(crate) fn build_tgz(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        {
            let mut builder = tar::Builder::new(&mut gz);
            for (path, bytes) in entries {
                let mut header = tar::Header::new_gnu();
                header.set_size(bytes.len() as u64);
                header.set_mode(0o755);
                header.set_cksum();
                builder.append_data(&mut header, path, *bytes).unwrap();
            }
            builder.finish().unwrap();
        }
        gz.finish().unwrap()
    }

    #[test]
    fn extract_rejects_oversized_libraries_before_reading_payloads() {
        let mut header = tar::Header::new_gnu();
        header.set_path("package/large.so").unwrap();
        header.set_size(1024 * 1024 * 1024);
        header.set_cksum();
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(header.as_bytes()).unwrap();
        let tgz = gz.finish().unwrap();
        let err = extract_libraries_from_tgz(&tgz, PlatformKey::LinuxX64Glibc).unwrap_err();
        assert!(err.to_string().contains("size limit"), "{err}");
    }

    #[test]
    fn extract_rejects_symlinks_and_path_traversal() {
        // Path traversal attempt using manual ustar header bytes inside tar builder.
        let mut raw = Vec::new();
        {
            let mut gz = GzEncoder::new(&mut raw, Compression::default());
            {
                let mut builder = tar::Builder::new(&mut gz);
                let mut header = tar::Header::new_gnu();
                header.set_entry_type(EntryType::Symlink);
                header.set_size(0);
                header.set_mode(0o777);
                header.set_link_name("/etc/passwd").unwrap();
                header.set_cksum();
                builder
                    .append_data(&mut header, "package/libevil.so", std::io::empty())
                    .unwrap();
                builder.finish().unwrap();
            }
            gz.finish().unwrap();
        }
        let err = extract_libraries_from_tgz(&raw, PlatformKey::LinuxX64Glibc)
            .expect_err("symlink library entry must be rejected");
        assert!(err.to_string().contains("non-regular"), "got: {err}");
    }

    #[test]
    fn store_install_and_verify_detects_tampering() {
        let cache = tempfile::tempdir().unwrap();
        let lib_bytes = b"fake-so-binary-content";
        let tgz = build_tgz(&[
            ("package/package.json", br#"{"name":"@streamling/p"}"#),
            ("package/lib/libfoo.so", lib_bytes),
        ]);
        let integrity = format!(
            "sha512-{}",
            base64::engine::general_purpose::STANDARD.encode(Sha512::digest(&tgz))
        );
        let mut files = BTreeMap::new();
        files.insert("libfoo.so".to_string(), sha256_hex(lib_bytes));
        let mut platforms = BTreeMap::new();
        platforms.insert(
            PlatformKey::LinuxX64Glibc,
            LockedPlatformAsset {
                package: "@streamling/p-linux-x64".to_string(),
                version: "1.0.0".to_string(),
                tarball: "http://example.invalid/p.tgz".to_string(),
                integrity,
                files,
            },
        );
        let locked = LockedPlugin {
            package: "@streamling/p".to_string(),
            version: "1.0.0".to_string(),
            registry: "http://example.invalid".to_string(),
            git_head: None,
            platforms,
        };

        assert_eq!(
            verify_store_libraries(cache.path(), &locked, PlatformKey::LinuxX64Glibc).unwrap(),
            StoreCheck::Missing
        );

        let installed =
            install_to_store(cache.path(), &locked, PlatformKey::LinuxX64Glibc, &tgz).unwrap();
        assert_eq!(installed.len(), 1);
        assert_eq!(
            verify_store_libraries(cache.path(), &locked, PlatformKey::LinuxX64Glibc).unwrap(),
            StoreCheck::Present(installed.clone())
        );

        // A different tarball with the same package name and version is a cache miss.
        let mut other = locked.clone();
        let platform = PlatformKey::LinuxX64Glibc;
        let asset = other.platforms.get_mut(&platform).unwrap();
        let other_tgz = build_tgz(&[("package/lib/libfoo.so", b"another build")]);
        asset.integrity = format!(
            "sha512-{}",
            base64::engine::general_purpose::STANDARD.encode(Sha512::digest(&other_tgz))
        );
        asset
            .files
            .insert("libfoo.so".to_string(), sha256_hex(b"another build"));
        assert_eq!(
            verify_store_libraries(cache.path(), &other, platform).unwrap(),
            StoreCheck::Missing
        );
        install_to_store(cache.path(), &other, platform, &other_tgz).unwrap();
        assert_eq!(std::fs::read(&installed[0]).unwrap(), lib_bytes);

        // Tamper with installed file -> must error, NOT return Missing!
        std::fs::write(&installed[0], b"corrupted").unwrap();
        let err = verify_store_libraries(cache.path(), &locked, PlatformKey::LinuxX64Glibc)
            .expect_err("tampered library must fail verification");
        assert!(
            err.to_string().contains("Integrity verification failed"),
            "got: {err}"
        );
    }

    #[test]
    fn sanitized_target_prefix_formats_scoped_and_unscoped() {
        assert_eq!(
            sanitized_target_prefix("@streamling/plugin-community"),
            "streamling__plugin-community"
        );
        assert_eq!(sanitized_target_prefix("my-plugin"), "my-plugin");
    }
}
