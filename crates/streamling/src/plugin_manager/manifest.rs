use super::lockfile::verify_sri_integrity;
use super::platform::PlatformKey;
use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use semver::{Version, VersionReq};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use streamling_core::error::Result;
use streamling_core::{streamling_user_bail, streamling_user_err};

/// Default public npm registry URL.
pub const DEFAULT_NPM_REGISTRY: &str = "https://registry.npmjs.org";

/// Contents of `streamling-plugins.yaml`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PluginManifest {
    /// Optional default npm registry URL for entries in this manifest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry: Option<String>,
    /// Declared plugin packages.
    #[serde(default)]
    pub plugins: Vec<ManifestPluginEntry>,
}

/// A single plugin package declaration in `streamling-plugins.yaml`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ManifestPluginEntry {
    /// npm package name (scoped or unscoped).
    pub package: String,
    /// Exact version, npm semver range (`^`, `~`, `>`, `>=`, `<`, `<=`, `||`), or dist-tag.
    pub version: String,
    /// Optional per-plugin npm registry override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry: Option<String>,
    /// Optional explicit per-platform SRI digest pin (`sha512-...` or `sha256-...`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub integrity: BTreeMap<PlatformKey, String>,
}

impl PluginManifest {
    /// Reads and validates a manifest from `path`.
    pub fn load(path: &Path) -> Result<Self> {
        let contents = std::fs::read_to_string(path).map_err(|e| {
            streamling_user_err!("Failed to read plugin manifest '{}': {}", path.display(), e)
        })?;
        let manifest: Self = serde_yaml::from_str(&contents).map_err(|e| {
            streamling_user_err!(
                "Failed to parse plugin manifest '{}': {}",
                path.display(),
                e
            )
        })?;
        manifest.validate()?;
        Ok(manifest)
    }

    /// Validates every entry in the manifest (package names, non-empty versions,
    /// duplicate package checks, and explicit integrity token format).
    pub fn validate(&self) -> Result<()> {
        let mut seen = HashSet::new();
        for entry in &self.plugins {
            validate_npm_package_name(&entry.package)?;
            if !seen.insert(entry.package.as_str()) {
                streamling_user_bail!(
                    "Duplicate plugin package '{}' in streamling-plugins.yaml",
                    entry.package
                );
            }
            if entry.version.trim().is_empty() {
                streamling_user_bail!("Plugin '{}' has an empty version specifier", entry.package);
            }
            // Validate semver/dist-tag syntax eagerly.
            let _ = VersionMatcher::parse(&entry.version)?;
            for (platform, sri) in &entry.integrity {
                if verify_sri_integrity(b"", sri).is_err() {
                    // Verify syntax separately from digest bytes: only reject unsupported/malformed SRI.
                    validate_sri_syntax(sri).map_err(|e| {
                        streamling_user_err!(
                            "Invalid manifest integrity pin for '{}' ({}): {}",
                            entry.package,
                            platform,
                            e
                        )
                    })?;
                }
            }
        }
        Ok(())
    }

    /// Writes the manifest atomically to `path`.
    pub fn save(&self, path: &Path) -> Result<()> {
        self.validate()?;
        let yaml = serde_yaml::to_string(self)
            .map_err(|e| streamling_user_err!("Failed to serialize plugin manifest: {}", e))?;
        write_atomic(path, yaml.as_bytes())
    }
}

pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent).map_err(|e| {
        streamling_user_err!("Failed to create directory '{}': {}", parent.display(), e)
    })?;
    let mut temp = tempfile::NamedTempFile::new_in(parent).map_err(|e| {
        streamling_user_err!(
            "Failed to create temporary file in '{}': {}",
            parent.display(),
            e
        )
    })?;
    use std::io::Write;
    temp.write_all(bytes)
        .and_then(|()| temp.flush())
        .map_err(|e| streamling_user_err!("Failed to write '{}': {}", path.display(), e))?;
    temp.persist(path)
        .map_err(|e| streamling_user_err!("Failed to persist '{}': {}", path.display(), e.error))?;
    Ok(())
}

pub(crate) fn validate_sri_syntax(sri: &str) -> Result<()> {
    let mut found = false;
    for token in sri.split_ascii_whitespace() {
        let Some((algo, b64)) = token.split_once('-') else {
            streamling_user_bail!("Malformed SRI token '{token}' (expected '<algo>-<base64>')");
        };
        if !matches!(algo, "sha256" | "sha512") {
            streamling_user_bail!(
                "Unsupported SRI hash algorithm '{algo}' (expected sha256 or sha512)"
            );
        }
        use base64::Engine as _;
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .map_err(|e| streamling_user_err!("Invalid base64 in SRI token: {e}"))?;
        let expected_len = if algo == "sha512" { 64 } else { 32 };
        if decoded.len() != expected_len {
            streamling_user_bail!(
                "Invalid {algo} digest length in SRI token (got {} bytes, expected {expected_len})",
                decoded.len()
            );
        }
        found = true;
    }
    if !found {
        streamling_user_bail!("Empty SRI integrity string");
    }
    Ok(())
}

/// Validates an npm package name against the npm naming specification
/// (lowercase URL-safe characters, optional `@scope/`, length `<= 214`).
pub fn validate_npm_package_name(name: &str) -> Result<()> {
    if name.is_empty() {
        streamling_user_bail!("npm package name cannot be empty");
    }
    if name.len() > 214 {
        streamling_user_bail!("npm package name '{name}' exceeds 214 characters");
    }
    if name.contains("..") || name.contains('\\') || name.chars().any(char::is_whitespace) {
        streamling_user_bail!("Invalid npm package name '{name}'");
    }

    if let Some(rest) = name.strip_prefix('@') {
        let Some((scope, pkg)) = rest.split_once('/') else {
            streamling_user_bail!(
                "Scoped npm package '{name}' must have the form '@<scope>/<name>'"
            );
        };
        if pkg.contains('/') {
            streamling_user_bail!("Invalid npm package name '{name}': unexpected extra '/'");
        }
        validate_name_segment(scope, name)?;
        validate_name_segment(pkg, name)?;
    } else {
        if name.contains('/') {
            streamling_user_bail!("Unscoped npm package '{name}' cannot contain '/'");
        }
        validate_name_segment(name, name)?;
    }

    Ok(())
}

fn validate_name_segment(segment: &str, full_name: &str) -> Result<()> {
    if segment.is_empty() {
        streamling_user_bail!("Invalid npm package name '{full_name}': empty segment");
    }
    if segment.starts_with('.') || segment.starts_with('_') {
        streamling_user_bail!(
            "Invalid npm package name '{full_name}': segment '{segment}' cannot start with '.' or '_'"
        );
    }
    if !segment
        .bytes()
        .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~'))
    {
        streamling_user_bail!(
            "Invalid npm package name '{full_name}': must be lowercase [a-z0-9._~-]"
        );
    }
    Ok(())
}

/// Parses `<package>` or `<package>@<version-or-range>` (handling scoped
/// `@scope/name@spec` without splitting on the leading `@`).
pub fn parse_package_spec(spec: &str) -> Result<(String, Option<String>)> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        streamling_user_bail!("Package specifier cannot be empty");
    }

    let search_start = usize::from(trimmed.starts_with('@'));
    let (package, version) = match trimmed[search_start..].find('@') {
        Some(rel_idx) => {
            let split_idx = search_start + rel_idx;
            let pkg = &trimmed[..split_idx];
            let ver = trimmed[split_idx + 1..].trim();
            if ver.is_empty() {
                streamling_user_bail!("Missing version specifier after '@' in '{trimmed}'");
            }
            (pkg.to_string(), Some(ver.to_string()))
        }
        None => (trimmed.to_string(), None),
    };

    validate_npm_package_name(&package)?;
    Ok((package, version))
}

/// Compiled npm version matcher supporting exact versions, standard semver
/// ranges (`^`, `~`, `>`, `>=`, `<`, `<=`, `=`, `*`, `1.x`, `||`), and dist-tags.
#[derive(Debug, Clone)]
pub enum VersionMatcher {
    /// Explicit dist-tag (e.g., `latest`, `next`).
    DistTag(String),
    /// Exact version (`1.2.3` or `=1.2.3`).
    Exact(Version),
    /// One or more OR-separated semver requirements (`^1.0.0 || ^2.0.0`).
    SemverOr(Vec<VersionReq>),
}

impl VersionMatcher {
    /// Parses a manifest or CLI version specifier.
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            streamling_user_bail!("Version specifier cannot be empty");
        }

        // Exact bare version in npm (`1.2.3` or `v1.2.3`) means `=1.2.3`,
        // unlike Rust `semver::VersionReq::parse("1.2.3")` which means `^1.2.3`.
        let exact_candidate = trimmed.strip_prefix('v').unwrap_or(trimmed);
        if let Ok(exact) = Version::parse(exact_candidate) {
            return Ok(Self::Exact(exact));
        }

        if !looks_like_semver_range(trimmed) {
            return Ok(Self::DistTag(trimmed.to_string()));
        }

        let mut branches = Vec::new();
        for branch_raw in trimmed.split("||") {
            let branch = branch_raw.trim();
            if branch.is_empty() {
                streamling_user_bail!("Invalid semver range '{trimmed}': empty '||' branch");
            }
            let normalized = normalize_npm_and_branch(branch)?;
            let req = VersionReq::parse(&normalized)
                .map_err(|e| streamling_user_err!("Invalid semver range '{trimmed}': {e}"))?;
            branches.push(req);
        }

        Ok(Self::SemverOr(branches))
    }

    /// Returns `true` if `version` satisfies this matcher (for ranges / exact versions).
    pub fn matches_version(&self, version: &Version) -> bool {
        match self {
            Self::DistTag(_) => false,
            Self::Exact(exact) => version == exact,
            Self::SemverOr(branches) => branches.iter().any(|req| req.matches(version)),
        }
    }
}

fn looks_like_semver_range(s: &str) -> bool {
    let first = s.as_bytes()[0];
    if matches!(first, b'0'..=b'9' | b'^' | b'~' | b'>' | b'<' | b'=' | b'*') {
        return true;
    }
    if s.eq_ignore_ascii_case("x") {
        return true;
    }
    if let Some(rest) = s.strip_prefix('v') {
        return rest.as_bytes().first().is_some_and(u8::is_ascii_digit);
    }
    false
}

/// Converts npm whitespace-separated comparator clauses (`>= 1.2.0 < 2.0.0`,
/// `1.0.0 - 2.0.0`, `1.x`) into comma-separated `semver::VersionReq` syntax.
fn normalize_npm_and_branch(branch: &str) -> Result<String> {
    if let Some((lo, hi)) = branch.split_once(" - ") {
        let lo = lo.trim().strip_prefix('v').unwrap_or(lo.trim());
        let hi = hi.trim().strip_prefix('v').unwrap_or(hi.trim());
        return Ok(format!(">={lo}, <={hi}"));
    }

    // First split explicit commas, then collapse spaces after comparator prefixes
    // (`>= 1.0` -> `>=1.0`) and join remaining space-separated tokens with `, `.
    let raw_tokens: Vec<&str> = branch
        .split(|c: char| c.is_ascii_whitespace() || c == ',')
        .filter(|t| !t.is_empty())
        .collect();

    if raw_tokens.is_empty() {
        streamling_user_bail!("Empty semver comparator branch");
    }

    let mut merged: Vec<String> = Vec::new();
    let mut i = 0;
    while i < raw_tokens.len() {
        let tok = raw_tokens[i];
        let is_bare_op = matches!(tok, ">" | ">=" | "<" | "<=" | "=" | "~" | "^");
        let combined = if is_bare_op && i + 1 < raw_tokens.len() {
            i += 1;
            let rhs = raw_tokens[i];
            let rhs = rhs.strip_prefix('v').unwrap_or(rhs);
            format!("{tok}{rhs}")
        } else {
            tok.strip_prefix('v').unwrap_or(tok).to_string()
        };
        // npm treats bare versions as exact for the components given. Rust's
        // default caret would also let `1.2` match `1.3.0`.
        let mut part = normalize_x_wildcards(&combined);
        if part.as_bytes().first().is_some_and(u8::is_ascii_digit) && !part.contains('*') {
            part.insert(0, '=');
        }
        merged.push(part);
        i += 1;
    }

    Ok(merged.join(", "))
}

fn normalize_x_wildcards(token: &str) -> String {
    if token == "x" || token == "X" {
        return "*".to_string();
    }
    let mut out = String::with_capacity(token.len());
    for (idx, part) in token.split('.').enumerate() {
        if idx > 0 {
            out.push('.');
        }
        if part == "x" || part == "X" {
            out.push('*');
        } else {
            out.push_str(part);
        }
    }
    out
}

/// Compiled glob allowlist derived from `plugin.allowed_sources`.
#[derive(Debug, Clone)]
pub enum PackageAllowlist {
    /// `plugin.allowed_sources` was omitted / `None`: all packages permitted.
    Unrestricted,
    /// `plugin.allowed_sources` was set to `[]` / `""`: deny every manifest plugin.
    DenyAll,
    /// Only packages matching at least one glob pattern are permitted.
    Patterns(GlobSet),
}

impl PackageAllowlist {
    /// Compiles `plugin.allowed_sources` into a matcher.
    pub fn from_config(allowed: Option<&[String]>) -> Result<Self> {
        let Some(patterns) = allowed else {
            return Ok(Self::Unrestricted);
        };
        if patterns.is_empty() {
            return Ok(Self::DenyAll);
        }
        let mut builder = GlobSetBuilder::new();
        for pattern in patterns {
            let trimmed = pattern.trim();
            if trimmed.is_empty() {
                continue;
            }
            let glob = GlobBuilder::new(trimmed)
                .literal_separator(false)
                .build()
                .map_err(|e| {
                    streamling_user_err!(
                        "Invalid glob pattern '{}' in plugin.allowed_sources: {}",
                        pattern,
                        e
                    )
                })?;
            builder.add(glob);
        }
        let set = builder.build().map_err(|e| {
            streamling_user_err!("Failed to compile plugin.allowed_sources globs: {}", e)
        })?;
        if set.is_empty() {
            Ok(Self::DenyAll)
        } else {
            Ok(Self::Patterns(set))
        }
    }

    /// Checks whether `package` is allowed, returning a descriptive user error
    /// if denied.
    pub fn check(&self, package: &str) -> Result<()> {
        match self {
            Self::Unrestricted => Ok(()),
            Self::DenyAll => streamling_user_bail!(
                "Manifest plugin '{}' is blocked because plugin.allowed_sources is empty (deny-all)",
                package
            ),
            Self::Patterns(set) => {
                if set.is_match(package) {
                    Ok(())
                } else {
                    streamling_user_bail!(
                        "Plugin package '{}' is not permitted by plugin.allowed_sources",
                        package
                    )
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_npm_package_names() {
        for valid in [
            "@streamling/plugin-community",
            "@acme/foo_bar.baz-1",
            "streamling-plugin-foo",
            "a",
        ] {
            validate_npm_package_name(valid)
                .unwrap_or_else(|e| panic!("expected '{valid}' to be valid: {e}"));
        }

        for invalid in [
            "",
            "@Streamling/plugin",
            "UpperCase",
            "@scope-only",
            "@scope/a/b",
            "a/b",
            ".hidden",
            "@scope/.hidden",
            "_internal",
            "has space",
            "foo/../bar",
        ] {
            assert!(
                validate_npm_package_name(invalid).is_err(),
                "expected '{invalid}' to be rejected"
            );
        }
    }

    #[test]
    fn parses_scoped_and_unscoped_package_specs() {
        assert_eq!(
            parse_package_spec("@streamling/plugin-community").unwrap(),
            ("@streamling/plugin-community".to_string(), None)
        );
        assert_eq!(
            parse_package_spec("@streamling/plugin-community@^0.3.0").unwrap(),
            (
                "@streamling/plugin-community".to_string(),
                Some("^0.3.0".to_string())
            )
        );
        assert_eq!(
            parse_package_spec("my-plugin@>=1.0.0 <2.0.0").unwrap(),
            ("my-plugin".to_string(), Some(">=1.0.0 <2.0.0".to_string()))
        );
        assert!(parse_package_spec("@streamling/plugin-community@").is_err());
        assert!(parse_package_spec("foo@").is_err());
    }

    #[test]
    fn version_matcher_limits_bare_partial_versions_to_the_specified_components() {
        for spec in ["1.2", "v1.2", "1.2 || 2.0"] {
            let matcher = VersionMatcher::parse(spec).unwrap();
            assert!(matcher.matches_version(&Version::new(1, 2, 9)), "{spec}");
            assert!(!matcher.matches_version(&Version::new(1, 3, 0)), "{spec}");
        }
        for spec in ["1", "^1.2"] {
            let matcher = VersionMatcher::parse(spec).unwrap();
            assert!(matcher.matches_version(&Version::new(1, 3, 0)), "{spec}");
            assert!(!matcher.matches_version(&Version::new(2, 0, 0)), "{spec}");
        }
    }

    #[test]
    fn version_matcher_handles_exact_ranges_operators_and_dist_tags() {
        // Exact version in npm must NOT act as ^1.2.0.
        let exact = VersionMatcher::parse("1.2.0").unwrap();
        assert!(exact.matches_version(&Version::new(1, 2, 0)));
        assert!(!exact.matches_version(&Version::new(1, 2, 1)));

        let caret = VersionMatcher::parse("^1.2.0").unwrap();
        assert!(caret.matches_version(&Version::new(1, 9, 0)));
        assert!(!caret.matches_version(&Version::new(2, 0, 0)));

        let tilde = VersionMatcher::parse("~1.2.0").unwrap();
        assert!(tilde.matches_version(&Version::new(1, 2, 9)));
        assert!(!tilde.matches_version(&Version::new(1, 3, 0)));

        let gt_lt = VersionMatcher::parse(">1.0.0 <=1.5.0").unwrap();
        assert!(!gt_lt.matches_version(&Version::new(1, 0, 0)));
        assert!(gt_lt.matches_version(&Version::new(1, 5, 0)));
        assert!(!gt_lt.matches_version(&Version::new(1, 5, 1)));

        let or_range = VersionMatcher::parse("1.0.0 || ^2.1.0").unwrap();
        assert!(or_range.matches_version(&Version::new(1, 0, 0)));
        assert!(!or_range.matches_version(&Version::new(1, 0, 1)));
        assert!(or_range.matches_version(&Version::new(2, 5, 0)));

        let x_range = VersionMatcher::parse("1.x").unwrap();
        assert!(x_range.matches_version(&Version::new(1, 4, 2)));
        assert!(!x_range.matches_version(&Version::new(2, 0, 0)));

        assert!(matches!(
            VersionMatcher::parse("latest").unwrap(),
            VersionMatcher::DistTag(tag) if tag == "latest"
        ));
    }

    #[test]
    fn allowlist_handles_unrestricted_empty_deny_all_and_globs() {
        let unrestricted = PackageAllowlist::from_config(None).unwrap();
        assert!(unrestricted.check("@anything/goes").is_ok());

        let deny_all = PackageAllowlist::from_config(Some(&[])).unwrap();
        assert!(deny_all.check("@streamling/plugin-community").is_err());

        let patterns = vec!["@streamling/*".to_string(), "exact-pkg".to_string()];
        let globs = PackageAllowlist::from_config(Some(&patterns)).unwrap();
        assert!(globs.check("@streamling/plugin-community").is_ok());
        assert!(globs.check("exact-pkg").is_ok());
        assert!(globs.check("@evil/pkg").is_err());
    }
}
