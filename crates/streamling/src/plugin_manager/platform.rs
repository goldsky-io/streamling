use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;
use streamling_core::error::Result;
use streamling_core::streamling_user_bail;

/// Canonical platform identifiers used in `streamling-plugins.lock` and
/// optional manifest `integrity` maps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PlatformKey {
    LinuxX64Glibc,
    LinuxArm64Glibc,
    LinuxX64Musl,
    LinuxArm64Musl,
    DarwinX64,
    DarwinArm64,
    Win32X64,
}

impl PlatformKey {
    /// All platforms checked when locking an npm plugin package's
    /// `optionalDependencies`.
    pub const ALL: &'static [PlatformKey] = &[
        Self::LinuxX64Glibc,
        Self::LinuxArm64Glibc,
        Self::LinuxX64Musl,
        Self::LinuxArm64Musl,
        Self::DarwinX64,
        Self::DarwinArm64,
        Self::Win32X64,
    ];

    /// Canonical string representation of this platform key.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LinuxX64Glibc => "linux-x64-glibc",
            Self::LinuxArm64Glibc => "linux-arm64-glibc",
            Self::LinuxX64Musl => "linux-x64-musl",
            Self::LinuxArm64Musl => "linux-arm64-musl",
            Self::DarwinX64 => "darwin-x64",
            Self::DarwinArm64 => "darwin-arm64",
            Self::Win32X64 => "win32-x64",
        }
    }

    /// Expected npm `os` value for this platform.
    pub const fn npm_os(self) -> &'static str {
        match self {
            Self::LinuxX64Glibc
            | Self::LinuxArm64Glibc
            | Self::LinuxX64Musl
            | Self::LinuxArm64Musl => "linux",
            Self::DarwinX64 | Self::DarwinArm64 => "darwin",
            Self::Win32X64 => "win32",
        }
    }

    /// Expected npm `cpu` value for this platform.
    pub const fn npm_cpu(self) -> &'static str {
        match self {
            Self::LinuxX64Glibc | Self::LinuxX64Musl | Self::DarwinX64 | Self::Win32X64 => "x64",
            Self::LinuxArm64Glibc | Self::LinuxArm64Musl | Self::DarwinArm64 => "arm64",
        }
    }

    /// Expected npm `libc` value on Linux, or `None` on non-Linux platforms.
    pub const fn npm_libc(self) -> Option<&'static str> {
        match self {
            Self::LinuxX64Glibc | Self::LinuxArm64Glibc => Some("glibc"),
            Self::LinuxX64Musl | Self::LinuxArm64Musl => Some("musl"),
            Self::DarwinX64 | Self::DarwinArm64 | Self::Win32X64 => None,
        }
    }

    /// Shared library filename extension for this platform (including leading dot).
    pub const fn library_extension(self) -> &'static str {
        match self {
            Self::LinuxX64Glibc
            | Self::LinuxArm64Glibc
            | Self::LinuxX64Musl
            | Self::LinuxArm64Musl => ".so",
            Self::DarwinX64 | Self::DarwinArm64 => ".dylib",
            Self::Win32X64 => ".dll",
        }
    }

    /// Returns `true` if a package metadata block (`os`, `cpu`, `libc`) matches
    /// this platform under npm's constraint semantics (including `!` negations).
    ///
    /// When `require_platform_fields` is `true` (used for `optionalDependencies`
    /// resolution), a package with none of `os`, `cpu`, or `libc` declared does
    /// not match, preventing pure-JS optional dependencies from matching binary
    /// platforms.
    pub fn matches_npm_constraints(
        self,
        os: Option<&[String]>,
        cpu: Option<&[String]>,
        libc: Option<&[String]>,
        require_platform_fields: bool,
    ) -> bool {
        let has_any = os.is_some_and(|v| !v.is_empty())
            || cpu.is_some_and(|v| !v.is_empty())
            || libc.is_some_and(|v| !v.is_empty());
        if require_platform_fields && !has_any {
            return false;
        }

        if !match_constraint_list(self.npm_os(), os) {
            return false;
        }
        if !match_constraint_list(self.npm_cpu(), cpu) {
            return false;
        }

        match self.npm_libc() {
            // Standard npm convention: Linux packages that omit `libc` target glibc,
            // never musl, so we don't generate bogus musl lock entries for glibc builds.
            Some("glibc") => match libc {
                None | Some([]) => true,
                Some(list) => match_constraint_list("glibc", Some(list)),
            },
            Some("musl") => match libc {
                None | Some([]) => false,
                Some(list) => match_constraint_list("musl", Some(list)),
            },
            Some(other) => match_constraint_list(other, libc),
            None => match libc {
                None | Some([]) => true,
                Some(list) => match_constraint_list("", Some(list)),
            },
        }
    }
}

impl fmt::Display for PlatformKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for PlatformKey {
    type Err = streamling_core::error::StreamlingError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "linux-x64-glibc" => Ok(Self::LinuxX64Glibc),
            "linux-arm64-glibc" => Ok(Self::LinuxArm64Glibc),
            "linux-x64-musl" => Ok(Self::LinuxX64Musl),
            "linux-arm64-musl" => Ok(Self::LinuxArm64Musl),
            "darwin-x64" => Ok(Self::DarwinX64),
            "darwin-arm64" => Ok(Self::DarwinArm64),
            "win32-x64" => Ok(Self::Win32X64),
            _ => streamling_user_bail!("Unsupported platform key '{s}'"),
        }
    }
}

impl Serialize for PlatformKey {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for PlatformKey {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        PlatformKey::from_str(&s).map_err(serde::de::Error::custom)
    }
}

/// Detects the current host's canonical [`PlatformKey`].
pub fn host_platform() -> Result<PlatformKey> {
    platform_from_parts(
        std::env::consts::OS,
        std::env::consts::ARCH,
        cfg!(target_env = "musl"),
    )
}

fn platform_from_parts(os: &str, arch: &str, is_musl: bool) -> Result<PlatformKey> {
    match (os, arch, is_musl) {
        ("linux", "x86_64", false) => Ok(PlatformKey::LinuxX64Glibc),
        ("linux", "x86_64", true) => Ok(PlatformKey::LinuxX64Musl),
        ("linux", "aarch64", false) => Ok(PlatformKey::LinuxArm64Glibc),
        ("linux", "aarch64", true) => Ok(PlatformKey::LinuxArm64Musl),
        ("macos", "x86_64", _) => Ok(PlatformKey::DarwinX64),
        ("macos", "aarch64", _) => Ok(PlatformKey::DarwinArm64),
        ("windows", "x86_64", _) => Ok(PlatformKey::Win32X64),
        _ => streamling_user_bail!(
            "Unsupported host platform '{}-{}' for npm plugin packages",
            os,
            arch
        ),
    }
}

/// Implements npm's `os` / `cpu` / `libc` constraint array matching:
/// - `None` or `[]` matches anything.
/// - `!foo` excludes `foo`.
/// - If any positive entry is present, `value` must match one of them (or `*`).
/// - If only `!` negations are present, anything not excluded matches.
fn match_constraint_list(value: &str, list: Option<&[String]>) -> bool {
    let Some(items) = list else {
        return true;
    };
    if items.is_empty() {
        return true;
    }

    let mut has_positive = false;
    let mut matched_positive = false;

    for raw in items {
        let item = raw.trim();
        if let Some(negated) = item.strip_prefix('!') {
            if negated == value {
                return false;
            }
        } else {
            has_positive = true;
            if item == "*" || item == value {
                matched_positive = true;
            }
        }
    }

    if has_positive { matched_positive } else { true }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_platform_resolves_current_machine() {
        let current = host_platform().expect("current CI/dev host must be supported");
        assert!(!current.as_str().is_empty());
    }

    #[test]
    fn platform_mapping_covers_supported_targets() {
        assert_eq!(
            platform_from_parts("linux", "x86_64", false).unwrap(),
            PlatformKey::LinuxX64Glibc
        );
        assert_eq!(
            platform_from_parts("linux", "x86_64", true).unwrap(),
            PlatformKey::LinuxX64Musl
        );
        assert_eq!(
            platform_from_parts("linux", "aarch64", false).unwrap(),
            PlatformKey::LinuxArm64Glibc
        );
        assert_eq!(
            platform_from_parts("macos", "x86_64", false).unwrap(),
            PlatformKey::DarwinX64
        );
        assert_eq!(
            platform_from_parts("macos", "aarch64", false).unwrap(),
            PlatformKey::DarwinArm64
        );
        assert_eq!(
            platform_from_parts("windows", "x86_64", false).unwrap(),
            PlatformKey::Win32X64
        );
        assert!(platform_from_parts("freebsd", "x86_64", false).is_err());
    }

    #[test]
    fn npm_constraints_handle_libc_defaults_and_negations() {
        let linux = Some(vec!["linux".to_string()]);
        let x64 = Some(vec!["x64".to_string()]);
        let glibc = Some(vec!["glibc".to_string()]);
        let musl = Some(vec!["musl".to_string()]);
        let not_musl = Some(vec!["!musl".to_string()]);

        // Omitted libc matches glibc only, not musl.
        assert!(PlatformKey::LinuxX64Glibc.matches_npm_constraints(
            linux.as_deref(),
            x64.as_deref(),
            None,
            true
        ));
        assert!(!PlatformKey::LinuxX64Musl.matches_npm_constraints(
            linux.as_deref(),
            x64.as_deref(),
            None,
            true
        ));

        // Explicit glibc / !musl matches glibc only.
        assert!(PlatformKey::LinuxX64Glibc.matches_npm_constraints(
            linux.as_deref(),
            x64.as_deref(),
            glibc.as_deref(),
            true
        ));
        assert!(PlatformKey::LinuxX64Glibc.matches_npm_constraints(
            linux.as_deref(),
            x64.as_deref(),
            not_musl.as_deref(),
            true
        ));
        assert!(!PlatformKey::LinuxX64Musl.matches_npm_constraints(
            linux.as_deref(),
            x64.as_deref(),
            not_musl.as_deref(),
            true
        ));

        // Explicit musl matches musl only.
        assert!(PlatformKey::LinuxX64Musl.matches_npm_constraints(
            linux.as_deref(),
            x64.as_deref(),
            musl.as_deref(),
            true
        ));
        assert!(!PlatformKey::LinuxX64Glibc.matches_npm_constraints(
            linux.as_deref(),
            x64.as_deref(),
            musl.as_deref(),
            true
        ));

        // Negation on OS excludes win32 while matching darwin/linux.
        let not_win = Some(vec!["!win32".to_string()]);
        assert!(PlatformKey::DarwinX64.matches_npm_constraints(
            not_win.as_deref(),
            x64.as_deref(),
            None,
            true
        ));
        assert!(!PlatformKey::Win32X64.matches_npm_constraints(
            not_win.as_deref(),
            x64.as_deref(),
            None,
            true
        ));

        // Pure-JS optionalDependency without platform fields does not match when required.
        assert!(!PlatformKey::LinuxX64Glibc.matches_npm_constraints(None, None, None, true));
        assert!(PlatformKey::LinuxX64Glibc.matches_npm_constraints(None, None, None, false));
    }
}
