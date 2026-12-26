Plugin Management
=================

Status: Accepted

Authors:

* [Jeff Ling](https://github.com/jeffling)

References:

* `crates/streamling-core/src/plugin.rs`: the current loader
* `crates/streamling/src/plugin_manager/`: manifest, lockfile, npm registry client, and local store
* `streamling-community-plugins` community plugin bundle

## Current Design

Streamling loads plugins from one setting, `plugin.path`
(`STREAMLING__PLUGIN__PATH`). `load_and_initialize_plugins` handles it:

1. If the path is a file, that file is the only library.
2. If the path is a directory, every top-level file in it is a library, sorted
   by path.
3. Each library is opened through `abi_stable` and its `init` runs.
4. Each plugin id the library reports is inserted into a process-wide registry.
   Libraries that provide one of `plugin.preprocessor_ids` register first, in
   the configured order. The rest follow in file order.

The loader has two properties that any extension has to respect:

* **Every file in the directory is treated as a library.** A checksum or
  metadata file placed in `plugin.path` fails the load.
* **Duplicate ids, UDFs, and side outputs are last-registered-wins, silently.**
  When two `plugin.path` libraries register the same plugin id, the one
  registered last (after `plugin.preprocessor_ids` ordering, then path order)
  wins. Existing deployments use this to replace a plugin from one bundle with
  their own.

ABI compatibility is checked at load time by `abi_stable`'s layout check in
`load_plugin_module`, which also has a compatibility mode for libraries built
against an older SDK.

### Distribution

Plugin authors publish in one of two ways today:

* **A GitHub release.** The community bundle publishes
  `community-plugins-<os>-<arch>.tar.gz` (`.zip` on Windows), with the library
  flat at the archive root. Users download it, extract it, and set
  `STREAMLING__PLUGIN__PATH`.
* **A container image.** The libraries are copied into an image and mounted
  into the `streamling` pod at a directory that `STREAMLING__PLUGIN__PATH`
  names.

In both cases the plugin SDK comes from the `streamling-plugin` crate, and the
last step is the same: a file or directory on `plugin.path`.

## Problem

1. **There is no way to name a plugin.** A user who wants a third-party plugin
   has to find a release, pick the right archive for their platform, extract
   it, and point `plugin.path` at the result.
2. **Nothing pins what was loaded.** A deployment records a path, not a version
   or a digest. Two machines with the same configuration can load different
   bytes.
3. **Every consumer writes its own download step.** Fetching a bundle in CI or
   in an installer means a hand-written script, each with its own platform
   detection and checksum handling.
4. **A plugin can silently take over another plugin's ids or SQL functions.**
   Last-wins registration is acceptable between libraries one operator chose.
   It is not acceptable once third-party libraries can be added by name —
   whether by overriding a plugin id, a side output id, or a DataFusion/Streamling
   SQL UDF.

## Solution

### Goals

* Declare plugins by npm package name and version/range in a manifest, and
  distribute prebuilt platform binaries via the npm registry (matching the
  `@streamling/*` CLI distribution model in RFC 0005).
* Load the exact same bytes everywhere a lockfile is shared, verifying every
  library file on disk before `dlopen`.
* Keep `plugin.path` working exactly as it does now. Runtime manifest loading
  must be explicitly opted into by the operator (`plugin.manifest`).
* Need neither a Rust toolchain nor Node.js/npm installed to install or run a
  plugin (Streamling includes a built-in Rust npm registry HTTP client).
* Let an operator restrict which packages may be loaded, and prevent manifest
  plugins from silently overriding plugin ids, UDFs, or side outputs.

Non-goals:

* Third-party plugins on hosted pipelines. Hosted deployments keep `plugin.manifest`
  unset (and may set `plugin.allowed_sources: []`) so only the operator-built
  plugin image on `plugin.path` loads.
* Sandboxing. A plugin is native code in the `streamling` process.
* Dependency resolution between plugins. Plugins do not depend on other plugins.

### Proposal

Plugins are declared in a manifest, `streamling-plugins.yaml`:

```yaml
registry: https://registry.npmjs.org   # optional default registry
plugins:
  - package: "@streamling/plugin-community"
    version: "^0.3.0"
  - package: "@acme/streamling-foo"
    version: "1.2.0"
    registry: https://npm.pkg.github.com # optional per-plugin override
    integrity:                           # optional explicit SHA/SRI pin per platform
      linux-x64-glibc: "sha512-..."
```

A generated lockfile, `streamling-plugins.lock`, pins the resolved version, npm
tarball SRI `integrity`, and per-library `sha256` digest of every platform
package. A built-in Rust npm registry client powers the `streamling plugin`
subcommands with zero Node.js dependency:

```bash
streamling plugin add @streamling/plugin-community@^0.3.0
streamling plugin install              # download and verify host platform libraries
STREAMLING__PLUGIN__MANIFEST=./streamling-plugins.yaml streamling pipeline.yaml
```

At startup (only when `plugin.manifest` is configured), manifest libraries are
appended to the libraries found under `plugin.path`, verified against the
lockfile's per-file `sha256` before `dlopen`, checked for collisions across
plugin ids, UDFs, and side outputs, and registered through the existing loader.

### Packages, Naming, and Versions

#### Package Layout

Official plugins use the `@streamling/*` scope (for example,
`@streamling/plugin-community`). Third-party plugins use any valid npm package
name (scoped `@<org>/<name>` or unscoped `<name>`). Package names must conform
to the npm lowercase naming rules (`@scope/name`, `<= 214` characters, no
uppercase, no whitespace, no path traversal segments).

A plugin package follows the standard native-binary npm layout:

1. **Meta-package + platform packages in `optionalDependencies` (recommended):**
   The meta-package (e.g., `@streamling/plugin-community`) declares one platform
   package per target under `optionalDependencies`, either as separate scoped
   packages (`"@streamling/plugin-community-linux-x64": "0.3.1"`) or as
   Codex-style package aliases (`"@streamling/plugin-community-linux-x64": "npm:@streamling/plugin-community@0.3.1-linux-x64"`).
   Each platform package declares standard npm `os`, `cpu`, and (on Linux)
   `libc` fields in `package.json`:

   | Platform key | `os` | `cpu` | `libc` | Library extension |
   |---|---|---|---|---|
   | `linux-x64-glibc` | `["linux"]` | `["x64"]` | `["glibc"]` (or omitted) | `.so` |
   | `linux-arm64-glibc` | `["linux"]` | `["arm64"]` | `["glibc"]` (or omitted) | `.so` |
   | `linux-x64-musl` | `["linux"]` | `["x64"]` | `["musl"]` | `.so` |
   | `linux-arm64-musl` | `["linux"]` | `["arm64"]` | `["musl"]` | `.so` |
   | `darwin-x64` | `["darwin"]` | `["x64"]` | — | `.dylib` |
   | `darwin-arm64` | `["darwin"]` | `["arm64"]` | — | `.dylib` |
   | `win32-x64` | `["win32"]` | `["x64"]` | — | `.dll` |

   Standard npm negation constraints (`!win32`, `!musl`, etc.) are supported.
   On Linux, a package that omits `libc` matches `glibc` by default (matching
   standard npm behavior). If multiple `optionalDependencies` match the same
   platform key, resolution fails as ambiguous.

2. **Self-contained single-package plugins:** If a package version has no
   `optionalDependencies` (or none that constrain `os`/`cpu`), the resolver
   treats the package tarball itself as the artifact for the platform(s)
   compatible with its `os`/`cpu`/`libc` metadata (or host platform if omitted).

Every `.so`, `.dylib`, or `.dll` regular file inside the package tarball is
extracted by filename into the store. Non-library files (`package.json`,
`README.md`, `LICENSE`) are ignored. Symlinks matching library extensions or
tar entries containing `..` / absolute paths are rejected.

#### Version Specifiers and Explicit SHA Pinning

Manifest `version` accepts:

* **Exact versions:** `1.2.3`, `=1.2.3`
* **Semver operators and ranges:** `^1.2.0`, `~1.2.0`, `>1.0.0`, `>=1.0.0 <2.0.0`,
  `^1.0.0 || ^2.0.0`, `1.x`, `*`
* **Dist-tags:** `latest`, `next`, etc.

When resolving a semver range, the resolver selects the highest published
non-prerelease version matching the range (unless the specifier explicitly names
a prerelease).

Authors or security-conscious operators can additionally pin explicit platform
digests in the manifest using `integrity` (W3C Subresource Integrity strings,
`sha512-...` or `sha256-...`). When set for a platform, resolution and lock
verification fail if the tarball digest does not match the pinned manifest
digest.

#### npm Registry Client and Authentication

Streamling embeds a pure-Rust HTTP client (`reqwest` + `serde_json` + `flate2` +
`tar`) so `Node.js` and `npm` are never required at runtime or in container
builds:

* Fetches full package metadata (the packument) via `GET <registry>/<encoded-package>`,
  encoding scoped names as `@scope%2Fname`. It never calls `/<pkg>/<version>`
  because `registry.npmjs.org` rejects that endpoint on scoped packages.
* Rejects registry metadata over 16 MiB, compressed packages over 256 MiB,
  and unpacked archives over 512 MiB. These limits apply to manifest installs.
* Reads `./.npmrc` and `~/.npmrc` (when present) for default `registry`,
  per-scope `@scope:registry`, and host-scoped `//<host>/<path>:_authToken`
  with `${ENV_VAR}` expansion, plus `STREAMLING_NPM_TOKEN` / `NPM_TOKEN` as
  fallbacks.
* Auth tokens are sent only to the configured registry origin and stripped on
  cross-host redirects.
* Transport, timeout, 429, and 5xx HTTP errors return retriable
  `StreamlingError`s; 401/403/404 and malformed metadata return user errors.

### Plugin Authors

An author publishes a standard npm package (or meta-package + platform packages)
built against `streamling-plugin`.

What an author must do:

1. **Build a `cdylib` against a published `streamling-plugin` version.**
2. **Publish platform packages and the meta-package to npm** with `os`, `cpu`,
   and (on Linux) `libc: ["glibc"]` metadata in `package.json`, containing the
   `.so` / `.dylib` / `.dll` library in the tarball.
3. **Publish platform packages before the meta-package** so installers never
   observe a meta-package version whose `optionalDependencies` do not yet exist
   in the registry.

What an author should do:

* **Use plugin ids and UDF names that are unlikely to collide**, for example
  prefixed with the plugin namespace (`my_plugin.sink`, `my_plugin_udf`). A
  manifest plugin that shares an id, side output, or UDF name/alias with another
  library or built-in SQL function fails the load.
* **Build Linux libraries on an older glibc baseline** (such as Ubuntu 22.04 /
  glibc 2.35) so binaries run across distributions.
* **Include `streamling.sdkVersion` metadata or release notes** stating which
  `streamling-plugin` version the package was built against.

Everything else is read from the npm packument or from the library:

| Fact | Where it comes from |
|---|---|
| Version | The npm version in the packument. |
| Git commit | The optional `gitHead` field recorded by npm on publish. |
| Tarball checksums | `dist.integrity` (SRI `sha512-...`) in the packument, plus optional manifest `integrity`. |
| Library checksums | Computed by hashing extracted `.so`/`.dylib`/`.dll` bytes when locking. |
| Platforms | `os`, `cpu`, and `libc` fields of `optionalDependencies` packages. |
| Plugin ids / UDFs / Side outputs | The library's `init` and descriptor exports, at load/inspect time. |
| SDK version | The `abi_stable` header (`LibHeader::version_strings`) in the library. |

_NOTE: Because plugin ids, UDFs, side outputs, and the SDK version are read from
the compiled library, `streamling plugin install` cannot reject an id/UDF
collision or an incompatible SDK without opening the library. Both surface at
startup or via `streamling plugin list`, which opens the installed libraries._

### Author Tooling

The repository ships a template crate, local packaging recipe, and reusable
GitHub Actions release workflow.

#### Template

`plugin_examples/template/` is a minimal plugin crate that an author copies to
start a repository:

```
Cargo.toml                      # cdylib, streamling-plugin from crates.io
rust-toolchain.toml
justfile
src/lib.rs                      # one registered sink + unit test
.github/workflows/release.yml   # calls the reusable workflow
README.md
```

The `plugin-examples` CI workflow triggers on changes to `plugin_examples/**`,
`crates/streamling-plugin/**`, `crates/streamling-plugin-derive/**`, and the
workflow file itself. It builds `plugin_examples/template` against the in-repo
SDK via a CI-only Cargo `[patch.crates-io]` override (without `--locked`) and
exercises `just package`, ensuring SDK changes cannot silently drift from the
template.

#### justfile

The template's `justfile` covers the local loop:

| Recipe | Effect |
|---|---|
| `just build` | Build the library. |
| `just test` | Run unit tests. |
| `just lint` | `cargo fmt --check` and clippy. |
| `just run <pipeline>` | Build, then run `streamling <pipeline>` with `STREAMLING__PLUGIN__PATH` set to the built library. |
| `just package` | Build in release mode and stage/pack npm tarballs under `dist/` for the host platform. |
| `just release` | Check the tree is clean and `v<Cargo version>` tag is unused, then create and push that tag. |

#### Release Workflow

`.github/workflows/plugin-release.yml` is a reusable workflow. An author's
release workflow must replace `OWNER` and `RELEASE_TAG` with the upstream
repository owner and a published release containing both this workflow and
`streamling plugin list`. Commit the plugin's `Cargo.lock` before tagging.

```yaml
# .github/workflows/release.yml
name: release
on:
  push:
    tags: ["v*"]
permissions:
  contents: read
  id-token: write   # for npm Trusted Publishing (OIDC)
jobs:
  release:
    uses: OWNER/streamling/.github/workflows/plugin-release.yml@RELEASE_TAG
    with:
      streamling-repository: OWNER/streamling
      streamling-version: RELEASE_TAG
      npm-package: "@acme/streamling-foo"
```

The workflow executes in safe pre-publish order:

1. Check that the tag equals `v<Cargo version>` and read locked Cargo metadata.
2. Build `cargo build --release --locked` on each target runner (`ubuntu-22.04`
   for Linux x64/arm64 glibc compatibility, macOS arm64/x64, Windows x64).
3. Stage each platform npm package (`<npm-package>-<platform>`) with `os`,
   `cpu`, `libc` (Linux), and the compiled library, plus the meta-package
   (`<npm-package>`) with pinned `optionalDependencies`.
4. **Pre-publish verification (before publishing anything to npm):** run `npm pack`
   to verify tarball contents and load the Linux library with `streamling`
   before any package is published, preventing broken versions from ever
   becoming installable.
5. Publish all platform packages first (`npm publish --access public --provenance`
   via OIDC, or `NPM_TOKEN` fallback), poll the registry until every platform
   package version resolves, and publish the meta-package last. Retries skip
   versions only when their registry integrity matches the packed tarball.

Inputs:

| Input | Required / Default | Meaning |
|---|---|---|
| `npm-package` | required | Meta-package name (e.g., `@acme/streamling-foo`). |
| `package` | auto-detected `cdylib` | Cargo package name to build. |
| `platforms` | `linux-x64,linux-arm64,darwin-arm64,win32-x64` | Comma-separated platforms (`darwin-x64` opt-in). |
| `system-packages` | none | Extra apt packages for Linux builds (e.g., `protobuf-compiler`). |
| `streamling-repository` | required | Repository hosting Streamling releases. |
| `streamling-version` | required | Streamling CLI release tag used for the pre-publish load check. |
| `registry-url` | `https://registry.npmjs.org` | Target npm registry. |

### File Structure

The manifest and lockfile sit side by side:

```
streamling-plugins.yaml
streamling-plugins.lock
```

Installed libraries live in a per-user store:

```
~/.cache/streamling/plugins/
  @streamling/
    plugin-community/
      0.3.1/
        linux-x64-glibc/
          <sha256-of-integrity-string>/
            libcommunity_plugins.so
```

The final directory is the lowercase SHA-256 hex digest of the locked tarball's
SRI string. Two registries serving different builds of the same version can
share a cache without overwriting each other's libraries.

`plugin.cache_dir` (`STREAMLING__PLUGIN__CACHE_DIR`) moves the store. On Unix,
it defaults to `$XDG_CACHE_HOME/streamling/plugins` or `$HOME/.cache/streamling/plugins`;
on Windows, `%LOCALAPPDATA%\streamling\plugins`.

#### streamling-plugins.lock

##### Structure

```yaml
version: 1
plugins:
  - package: "@streamling/plugin-community"
    version: 0.3.1
    registry: https://registry.npmjs.org
    git_head: 4f0c1e9a8d2c...
    platforms:
      linux-x64-glibc:
        package: "@streamling/plugin-community-linux-x64"
        version: 0.3.1
        tarball: https://registry.npmjs.org/@streamling/plugin-community-linux-x64/-/plugin-community-linux-x64-0.3.1.tgz
        integrity: sha512-...
        files:
          libcommunity_plugins.so: 9f6c35ca...
      linux-arm64-glibc:
        package: "@streamling/plugin-community-linux-arm64"
        version: 0.3.1
        tarball: https://registry.npmjs.org/@streamling/plugin-community-linux-arm64/-/plugin-community-linux-arm64-0.3.1.tgz
        integrity: sha512-...
        files:
          libcommunity_plugins.so: 1b2d77e0...
      darwin-arm64:
        package: "@streamling/plugin-community-darwin-arm64"
        version: 0.3.1
        tarball: https://registry.npmjs.org/@streamling/plugin-community-darwin-arm64/-/plugin-community-darwin-arm64-0.3.1.tgz
        integrity: sha512-...
        files:
          libcommunity_plugins.dylib: c41a09bd...
```

The lockfile records every platform published by the resolved version, so a
lockfile generated on macOS installs cleanly on Linux in CI or container builds.

Because locking downloads every platform tarball to inspect its extracted
libraries, the lockfile stores **both**:

1. The tarball's SRI `integrity` (`sha512-...` / `sha256-...`).
2. Every extracted library file's lowercase hex `sha256` (`files`).

##### Immutability

Even though npm versions are normally immutable, a private registry or local
store can mutate or be tampered with. Recording both tarball SRI digests and
extracted per-library `sha256` hashes means:

* Installing verifies the downloaded tarball against `integrity` (and any
  manifest `integrity` pin), then verifies every extracted library against `files`.
* Cache-hit checks and runtime startup hash every library file on disk against
  `files` **before `dlopen`**. Any mismatch is a hard error, never a warning.

### CLI

`Cli` gains an optional `plugin` subcommand. `streamling <pipeline_file>` and
all existing flags parse as before.

| Command | Effect |
|---|---|
| `streamling plugin add <package>[@<version-or-range>] [--registry <url>]` | Validate package name and allowlist, resolve `<version-or-range>` (default `latest`, recording exact resolved version for `latest`/omitted or preserving explicit semver ranges), write/update manifest and lockfile, and install host platform libraries into the store. |
| `streamling plugin remove <package>` | Remove `<package>` from the manifest and lockfile. |
| `streamling plugin install` | Verify allowlist, resolve any manifest entry missing or no longer matching the lockfile, update the lockfile, and install/verify host platform libraries into the store. |
| `streamling plugin install --locked` | Verify allowlist, fail if the lockfile is missing or out of sync with the manifest, and install/verify host platform libraries into the store. |
| `streamling plugin install --target <dir>` | Same lock/allowlist resolution, writing extracted libraries flat into `<dir>` named `<sanitized_pkg>__<filename>` (e.g., `streamling__plugin-community__libcommunity_plugins.so`). Nothing else is written there. |
| `streamling plugin list` | Inspect every library that would load (from `plugin.path` and, if present, the manifest), printing origin, path, SDK version, compatibility-mode flag, plugin ids, UDFs, and side outputs. |

All commands accept `--manifest <path>`, which defaults to
`./streamling-plugins.yaml` for CLI subcommands.

_NOTE: A pipeline file literally named `plugin` must now be written
`./plugin`._

`--target` supports image builds that want a manifest-free `plugin.path`:

```bash
streamling plugin install --locked --target /opt/streamling/plugins
```

Note that once libraries are placed into a `--target` directory and loaded via
`plugin.path`, runtime loading enforces `abi_stable` compatibility as usual,
but runtime manifest checks (startup `files` sha256 verification,
`allowed_sources`, and manifest collision errors) do not run because the files
are plain `plugin.path` libraries.

### Install Protocol

1. Read the manifest. Validate every package name and check against
   `plugin.allowed_sources`.
2. For each manifest entry:
   * If `--locked`: require an existing lockfile entry whose `version` matches
     the manifest `version` specifier (and whose `registry` / `integrity` pins
     agree). Otherwise fail.
   * If unlocked: reuse an existing compatible lockfile entry (whose `version`
     matches the manifest specifier and satisfies any manifest `integrity` pins),
     or resolve via the npm registry client (downloading all published platform
     tarballs, verifying `dist.integrity`, extracting libraries in memory, and
     recording per-library `sha256`).
3. Select the `LockedPlatformAsset` for the host platform.
4. Check the store: if all files in `asset.files` exist on disk and match their
   recorded `sha256` hashes, skip download (for `--target`, still copy verified
   files to the target directory).
5. Otherwise, fetch the platform tarball and verify its bytes against
   `asset.integrity` (and any manifest `integrity` pin).
6. Extract `.so`/`.dylib`/`.dll` regular files, verify exact filenames and per-file
   `sha256` against `asset.files`, write them into a temporary directory on the
   same filesystem as the store, set executable permissions on Unix, and atomically
   rename into the store (or temp-file + rename into `--target`).

Startup and `install --locked` can use verified cached libraries without the
build machine's `.npmrc`. Explicit registry settings in the manifest or
`plugin.registry` still have to match the lockfile. A download also requires
the effective registry (including `.npmrc` or the npm default) to match the
locked registry before any credentials are sent.

### Loading

`load_and_initialize_plugins_with_manifest` builds one list of libraries:

1. The libraries under `plugin.path`, as today (`PluginLibraryOrigin::Path`).
2. The libraries from `plugin.manifest`, in manifest order
   (`PluginLibraryOrigin::Manifest { package, version }`).

Runtime startup **only** loads a manifest when `plugin.manifest`
(`STREAMLING__PLUGIN__MANIFEST`) is explicitly configured and non-empty. Startup
never auto-discovers `./streamling-plugins.yaml` from the current working
directory. Deployments that do not set `plugin.manifest` behave identically to
before.

For each manifest entry when `plugin.manifest` is configured:

* **Allowed check.** Verify `package` against `plugin.allowed_sources` before
  touching the store or network.
* **Lockfile presence.** Read `<manifest>.lock` (e.g. `streamling-plugins.lock`).
  Missing lockfile or missing/incompatible lock entry is an error (startup never
  writes the lockfile).
* **Store present.** Hash every expected library file on disk against
  `asset.files` before `dlopen`. A missing file or sha256 mismatch is handled as
  below (hash mismatch is always an error, never re-downloaded or ignored).
* **Library missing, `plugin.auto_install` off.** Error telling the user to run
  `streamling plugin install`. This is the default.
* **Library missing, `plugin.auto_install` on.** Download and verify the locked
  tarball and extracted library `sha256` into the store, then continue. Network
  errors are retriable.

The `abi_stable` layout check remains the ABI gate. Because `LibHeader` exposes
the plugin crate's `version_strings`, any load failure on a manifest library
reports `<package>@<version>`, the plugin's `streamling-plugin` version, and the
host's `streamling-plugin` version.

### Collision Rules (Plugin Ids, UDFs, and Side Outputs)

Registration order stays: libraries providing `plugin.preprocessor_ids` first
(in configured order), then remaining libraries in list order (`plugin.path`
first, then manifest libraries).

Before mutating any global plugin, UDF, or side-output registry, Streamling
validates the ordered libraries against three collision rules:

1. **Plugin ids.** A manifest library fails the load if it registers a plugin
   id already registered by an earlier library, or if a later library registers
   one of its ids. The error names the colliding id and both library origins.
2. **UDFs (names and aliases).** A manifest library fails the load if any UDF
   name or alias it exports (case-insensitive) matches:
   * Any DataFusion built-in or Streamling built-in SQL scalar/aggregate/window
     function name or alias, or
   * Any UDF name or alias registered by an earlier library (or registered later
     by another manifest library).
   The error names the UDF/alias and both sources.
3. **Side outputs.** A manifest library fails the load if it registers a side
   output id shared with another library (same rule as plugin ids).

Collisions purely between two `plugin.path` libraries stay last-registered-wins
across all three registries so existing operator-managed overrides continue to
work.

### Allowlist

`plugin.allowed_sources` (`STREAMLING__PLUGIN__ALLOWED_SOURCES`) is a list of
glob patterns (or comma-separated string in env vars) matched against the npm
package name:

```yaml
plugin:
  manifest: ./streamling-plugins.yaml
  allowed_sources:
    - "@streamling/*"
    - "@acme/streamling-*"
```

* **Unset (`None`):** Unrestricted when `plugin.manifest` is explicitly set.
* **Explicit empty list (`[]` or `""`):** Deny all manifest plugins. Hosted
  deployments can leave `plugin.manifest` unset and set `allowed_sources: []`
  for defense in depth.
* **Non-empty list:** Every manifest entry must match at least one glob pattern.
  Checked in `plugin add`, `plugin install`, and at startup (stopping a cached
  library in the store from bypassing the allowlist).

The allowlist does not apply to `plugin.path`, which the operator already
controls.

### Configuration

All new keys are optional and sit under the existing `plugin` block:

| Key | Default | Meaning |
|---|---|---|
| `manifest` | unset | Manifest path for runtime loading (opt-in only). |
| `cache_dir` | `$XDG_CACHE_HOME/streamling/plugins` / `~/.cache/streamling/plugins` | Local store directory. |
| `auto_install` | `false` | Download missing locked plugins at startup. |
| `allowed_sources` | unset | Optional glob allowlist for manifest package names (`[]` denies all). |
| `registry` | `https://registry.npmjs.org` | Default npm registry override. |

### Compatibility

| Deployment | Effect |
|---|---|
| `plugin.path` set to a directory, such as a mounted plugin image | None (`plugin.manifest` is unset by default). |
| `plugin.path` set to a single library | None. |
| Community bundle users | May install via `@streamling/plugin-community` in `streamling-plugins.yaml` instead of manual archive downloads. |
| Hosted deployments | Keep `plugin.manifest` unset (and optionally set `plugin.allowed_sources: []`). |

### Security

A plugin is native code inside the `streamling` process and can read any
credential the process holds. This design provides four guarantees:

* **Opt-in runtime loading.** Deployments that do not configure
  `plugin.manifest` never load manifest plugins, even if a
  `streamling-plugins.yaml` sits in the working directory.
* **Integrity.** Both tarball SRI `integrity` and extracted per-file `sha256`
  hashes are pinned in `streamling-plugins.lock` and verified before `dlopen`.
* **Operator control.** `plugin.allowed_sources` bounds which npm packages a
  manifest may reference.
* **No silent override.** Manifest plugins cannot silently take over plugin ids,
  side outputs, or built-in/plugin SQL UDF names and aliases.

Trusting `@acme/streamling-foo` still means trusting whoever publishes that
package on the configured npm registry (mitigated by npm Trusted Publishing /
OIDC provenance on first-party packages).

### Testing

* **Unit.** Package name validation, scoped `@scope/pkg@range` parsing, semver
  range operators (`^`, `~`, `>`, `>=`, `<`, `<=`, `||`, exact, dist-tag),
  npm `os`/`cpu`/`libc` + `!` negation matching, `npm:` alias parsing, `.npmrc`
  parsing & host-scoped auth, SRI `sha512`/`sha256` verification, tar-slip/symlink
  rejection, allowlist globs (including empty `[]` deny-all), lockfile roundtrip
  & determinism, `SessionManager` built-in SQL function lookup, and pure
  collision checks across plugin ids, UDFs/aliases, and side outputs.
* **CLI Integration.** Mock `axum` npm registry server exercised by the
  `streamling` binary for `plugin add`, `plugin remove`, `plugin install`,
  `plugin install --locked`, `plugin install --target`, manifest `integrity` pin
  checks, and allowlist enforcement.
* **E2E.** Build `plugin_examples/basic`, pack it into an npm tarball +
  meta-package served by a local `axum` mock npm registry, run `streamling plugin add`,
  `install --locked`, `list`, execute a pipeline (`partitioned_source ->
  partitioned_file_sink`) with `STREAMLING__PLUGIN__MANIFEST`, verify tampering
  is rejected before `dlopen`, verify `allowed_sources=""` blocks startup, and
  verify `auto_install=true` re-populates a cleared store.

## Rejected Solutions

### GitHub Releases (Earlier RFC Draft)

An earlier draft proposed resolving plugins from `github.com/<owner>/<repo>`
release tags and naming conventions (`-<os>-<arch>.tar.gz`). While zero-setup
for existing GitHub releases, it lacked a standard platform/libc constraint
model (`os`/`cpu`/`libc`), lacked semver range resolution (`^`, `~`, `>=`,
`||`), required custom release-asset heuristics, and split plugin distribution
from the `@streamling/*` npm distribution channel adopted for the Streamling CLI
(RFC 0005). Standardizing both runtime and plugins on npm gives one registry
protocol, private enterprise proxy/mirror support (`.npmrc`), OIDC provenance,
and unified tooling.

### Shelling Out to `npm` CLI

Delegating `plugin install` to `npm install` would require Node.js and `npm`
everywhere plugins are installed — including CI containers, distroless Docker
images, and minimal production VMs — and would bring node_modules layout quirks
and Node startup overhead into a pure-Rust runtime. Speaking the npm HTTP
registry JSON + `.tgz` tarball protocol directly in Rust keeps Streamling
self-contained with zero runtime dependency on Node.js.

### Build from Source

Cloning and compiling Rust plugin crates on install requires a Rust toolchain
and native build tools (`protoc`, `libclang`, C compilers), takes minutes, and
cannot run in distroless containers. Prebuilt `cdylib` binaries solve this.

### Declaring Plugins in the Pipeline YAML

A top-level `plugins:` block in pipeline YAML changes the pipeline schema shared
with external tools and hands native code selection to pipeline authors without
operator separation. A dedicated `streamling-plugins.yaml` + opt-in
`plugin.manifest` + `plugin.allowed_sources` preserves clean separation.

### Declaring Plugins in config.yaml

`config.yaml` is merged from defaults, files, and `STREAMLING__*` env vars,
leaving no clean way to commit a pinned lockfile alongside declarations.

### OCI Registry

Container images work well inside Kubernetes clusters but add registry auth and
tooling friction for local CLI workflows and non-containerized deployments.

### Fetch Only at Startup

Downloading automatically on every `streamling pipeline.yaml` invocation puts
network access into cold starts and gives container image builds nothing to
run offline. Keeping runtime auto-install opt-in (`plugin.auto_install`) gives
both predictable production startups and ergonomic local workflows when desired.

### Author-Side Manifest

A custom `streamling-plugin.yaml` inside plugin repositories duplicates facts
already present in `package.json` (`name`, `version`, `os`, `cpu`, `libc`,
`dist.integrity`) and inside the compiled `cdylib` (`abi_stable` header and
`init` registration). Relying solely on standard `package.json` + compiled
binary inspection avoids drift and extra authoring boilerplate.

### Separate Template Repository

Living outside this repository means SDK changes can break the template silently.
Keeping `plugin_examples/template/` in-repo and building it in CI on SDK changes
prevents drift.

### Failing on Every Id Collision

Rejecting duplicate ids between two `plugin.path` libraries would break existing
deployments that intentionally layer an override library on top of a bundle.
Only manifest plugins enforce strict non-collision.

## Addendum

Two things are left out of this RFC and need no decision now:

* Selecting a subset of plugin ids from a bundle library (one package loads all
  ids in its libraries).
* Store garbage collection (`streamling plugin clean` to prune unused cached
  versions).
