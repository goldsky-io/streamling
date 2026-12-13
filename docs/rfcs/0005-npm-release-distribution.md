# RFC 0005: npm Distribution for Streamling Releases

Status: Accepted

## Summary

Streamling releases will be published to the npm registry as `@streamling/cli` using the platform-specific `optionalDependencies` pattern (the same architecture used by `@openai/codex`, `esbuild`, and `@biomejs/biome`):

- One lightweight, zero-dependency launcher package: **`@streamling/cli`**
- Five platform binary packages matching the release build matrix:
  - **`@streamling/cli-linux-x64`** (`linux`, `x64`, `glibc`)
  - **`@streamling/cli-linux-arm64`** (`linux`, `arm64`, `glibc`)
  - **`@streamling/cli-darwin-x64`** (`darwin`, `x64`)
  - **`@streamling/cli-darwin-arm64`** (`darwin`, `arm64`)
  - **`@streamling/cli-win32-x64`** (`win32`, `x64`)

**Availability depends on registry setup.** Until a release announces verified npm packages, use GitHub Releases or Cargo. After that announcement, users can install or run Streamling via `npm install -g @streamling/cli`, `npx @streamling/cli`, `pnpm dlx @streamling/cli`, or `bunx @streamling/cli`, and npm downloads only the binary matching their OS, CPU architecture, and C library. No `postinstall` scripts run.

## Motivation

### Problems with the current release channels

Streamling currently distributes releases via GitHub Release archives, `crates.io` (`cargo install`), and container images. Each has friction for CLI users and CI automation:

1. **GitHub Releases**: Users must discover the right `<os>-<arch>` archive, extract it manually, update `PATH`, and handle macOS/Linux executable permissions.
2. **`crates.io`**: Building from source requires the Rust toolchain plus native C/system dependencies (`cmake`, OpenSSL, etc.) and takes minutes.
3. **Containers**: Docker images remain ideal for production deployments (`gcr.io/distroless/cc`), but are inconvenient for local CLI invocation, developer tooling, or npx-style CI invocations.

### Goals

- Single-command install and ephemeral execution (`npm install -g @streamling/cli`, `npx @streamling/cli`).
- Zero runtime Node dependencies and zero `postinstall` lifecycle scripts (fully compatible with `--ignore-scripts`).
- Additive distribution: GitHub Releases, `crates.io`, and Docker images remain unchanged.
- Exact version lockstep between `@streamling/cli` and every `@streamling/cli-<os>-<arch>` optional dependency.
- Reproducible CI publishing with npm Trusted Publishing (OIDC `--provenance`) and `NPM_TOKEN` fallback, pre-publish smoke testing, idempotent retries, and registry propagation guards.

### Non-Goals

- Replacing GitHub Releases, `crates.io`, or container images.
- Shipping `linux-musl` binaries in this initial release (see [glibc vs musl](#glibc-vs-musl)).
- Shipping Node.js N-API bindings; `@streamling/cli` wraps the compiled `streamling` CLI binary.

## Design

### 1. Package Matrix

Each npm-enabled release version `<V>` produces six npm packages under the `@streamling` scope:

| Package | `os` | `cpu` | `libc` | GitHub artifact source | Packaged binary path |
|---|---|---|---|---|---|
| `@streamling/cli` | — | — | — | — (pure JS wrapper) | `bin/streamling.js` |
| `@streamling/cli-linux-x64` | `["linux"]` | `["x64"]` | `["glibc"]` | `release-binary-linux-x86_64/streamling` | `bin/streamling` |
| `@streamling/cli-linux-arm64` | `["linux"]` | `["arm64"]` | `["glibc"]` | `release-binary-linux-aarch64/streamling` | `bin/streamling` |
| `@streamling/cli-darwin-x64` | `["darwin"]` | `["x64"]` | — | `release-binary-darwin-x86_64/streamling` | `bin/streamling` |
| `@streamling/cli-darwin-arm64` | `["darwin"]` | `["arm64"]` | — | `release-binary-darwin-aarch64/streamling` | `bin/streamling` |
| `@streamling/cli-win32-x64` | `["win32"]` | `["x64"]` | — | `release-binary-windows-x86_64/streamling.exe` | `bin/streamling.exe` |

All six packages carry:
- `"license": "FSL-1.1-ALv2"` alongside the root `LICENSE.txt` file.
- `"publishConfig": { "access": "public" }`.
- Repository and homepage metadata from the publishing workflow’s `GITHUB_REPOSITORY`.
- `"engines": { "node": ">=18" }` on `@streamling/cli`.

`@streamling/cli` declares exact version pins in `"optionalDependencies"`:

```json
{
  "name": "@streamling/cli",
  "version": "<V>",
  "bin": {
    "streamling": "bin/streamling.js"
  },
  "optionalDependencies": {
    "@streamling/cli-linux-x64": "<V>",
    "@streamling/cli-linux-arm64": "<V>",
    "@streamling/cli-darwin-x64": "<V>",
    "@streamling/cli-darwin-arm64": "<V>",
    "@streamling/cli-win32-x64": "<V>"
  }
}
```

### 2. CLI Launcher (`npm/cli/bin/streamling.js`)

`npm/cli/bin/streamling.js` is an executable zero-dependency CommonJS entrypoint (`#!/usr/bin/env node`):

1. **Explicit override (`STREAMLING_BINARY_PATH`)**: If set and non-empty, the launcher resolves that binary path directly (failing clearly if it does not exist), supporting custom builds, airgapped environments, and smoke testing.
2. **Platform resolution**: Maps `(process.platform, process.arch)` to the corresponding `@streamling/cli-<os>-<arch>` package and locates `bin/streamling` (`bin/streamling.exe` on `win32`) via `require.resolve("<pkg>/package.json")`.
3. **Clear diagnostics on unsupported / missing binaries**:
   - **musl Linux check**: On `linux` when the optional package is missing or the loader fails with `ENOENT`, `detectIsMusl()` inspects `process.report?.getReport()?.header?.glibcVersionRuntime` and `/lib/ld-musl-*.so*` and reports an explicit message explaining that npm Linux binaries require `glibc` (recommending a glibc environment, container image, or building from source).
   - **Missing optional package**: Explains why the platform package could not be resolved (e.g., `--no-optional` or an unsupported `(platform, arch)`), lists supported npm targets, and points users to GitHub Releases or `STREAMLING_BINARY_PATH`.
4. **Signal forwarding & process semantics**:
   - Spawns the native binary with `stdio: "inherit"` and `windowsHide: false`.
   - Forwards `SIGINT`, `SIGTERM`, and `SIGHUP` from the Node wrapper to the Streamling child process so checkpoint drain deadlines and graceful shutdown behave identically to running the binary directly.
   - Propagates child exit status (`process.exit(code)`) or re-raises termination signals when killed by a signal (`SIGTERM`/`SIGINT`), falling back to conventional `128 + signo` semantics if re-raising fails.
   - Surfaces actionable `EACCES` permission remediation hints if an archive extraction tool stripped the executable bit.

### 3. Staging & Publishing Automation (`npm/scripts/`)

Two dependency-free Node ESM scripts (`>=18`) manage packaging and registry publication:

- **`npm/scripts/stage-packages.mjs`**:
  - Inputs: `--version <semver>`, `--artifacts-dir <dir>`, `--out-dir <dir>`, optional `--allow-partial` (for testing partial build subsets).
  - Validates semantic version format (`X.Y.Z` / prerelease), ensures required native binaries exist and are non-empty, copies `LICENSE.txt` into every package and `npm/cli/README.md` into `@streamling/cli`, sets executable `0755` permissions on Unix binaries, generates all `package.json` files, and writes a machine-readable `manifest.json` index listing platform packages first and `@streamling/cli` last.

- **`npm/scripts/publish-packages.mjs`**:
  - Inputs: `--staged-dir <dir>`, `--registry <url>`, `--tag <dist-tag>`, `--provenance`, `--dry-run`, `--wait-timeout-secs <n>`, `--poll-interval-ms <ms>`.
  - **Idempotent checks**: Before publishing any package, checks `<registry>/<encoded-pkg>` (or `<registry>/<encoded-pkg>/<version>`) and compares an existing version’s `dist.integrity` with `npm pack --dry-run --json`. A retry skips identical packages and fails on a mismatch.
  - **Platform-first ordering**: Publishes all `@streamling/cli-<os>-<arch>` packages first.
  - **Registry propagation wait**: Polls the registry metadata for every published platform package until `<version>` appears in `versions` (bounded by `--wait-timeout-secs`) before publishing `@streamling/cli`. This prevents the race window where a user resolves `@streamling/cli@<V>` before its `optionalDependencies` are visible on registry mirrors.
  - **Meta-package last**: Publishes `@streamling/cli` only after all platform packages are verified present.

### 4. CI & Release Workflow Integration

Publishing is off by default. The existing release, crates and container jobs have no dependency on npm. To enable publishing, a repository administrator must first complete the following steps.

1. Verify ownership of the `@streamling` npm organization and permission to publish all six packages. Check the names in the package matrix before announcing availability.
2. For the first publication, configure a short-lived, narrowly scoped `NPM_TOKEN` repository secret with publish access. Select `publish_npm` on the manual release or include `-f publish_npm=true` in the dispatch command.
3. After the first publication, configure npm Trusted Publishing for **each** package with the GitHub repository and `streamling-release.yml`. Remove the token to use OIDC on subsequent runs.
4. Each release requires a fresh opt-in. Omit `publish_npm` to skip publishing. For a partial failure, retry the failed job while the original artifacts are available.

- **`.github/workflows/streamling-release.yml`**:
  - Adds a `publish-npm` job after `version`, `build-release-linux`, `build-release-macos`, `build-release-windows`, and `publish-release` succeed (`needs: [version, build-release-linux, build-release-macos, build-release-windows, publish-release]`).
  - Grants `permissions: { contents: read, id-token: write }`.
  - Uses Node 22 via `actions/setup-node@v4`.
  - Downloads `release-binary-*-*` artifacts produced by the existing platform build jobs.
  - Derives npm `--tag`: `"latest"` for stable versions, `"next"` for semver prereleases (containing `-`, e.g., `0.5.0-rc.1`).
  - Runs `stage-packages.mjs` across all 5 binaries.
  - **Pre-publish smoke test**: Sets `NODE_PATH` to the staged `packages` directory and executes `node .../cli/bin/streamling.js --version` before any package is pushed to npm.
  - **Authentication**: Supports npm Trusted Publishing (OIDC) without long-lived secrets by upgrading `npm` to `^11.5.1` and passing `--provenance` when `NPM_TOKEN` is unset, while automatically falling back to `NODE_AUTH_TOKEN: ${{ secrets.NPM_TOKEN }}` when configured.

- **`.github/workflows/npm-packaging.yml`**
  - Runs independently on npm and release workflow changes.
  - Adds `test-npm-packaging` running `node --test npm/test/*.test.mjs`, exercising staging, `npm pack --dry-run` validation, launcher execution/signal forwarding/error paths, and publish ordering/idempotency against a local mock npm registry.

### Publishing a release that skipped npm

The release workflow refuses to replace an existing GitHub release. If npm was skipped, a maintainer with npm publish access can use the existing release assets on a Linux x64 host.

1. Check out the release tag in a clean directory. Set `GITHUB_REPOSITORY` to the upstream `owner/repo` for package metadata and set `VERSION` to the version without the leading `v`.
2. Download the five archives with `gh release download "v$VERSION" --pattern 'streamling-*'`. Verify the release and extract each archive into `artifacts/release-binary-<os>-<arch>/` using the artifact names in the package matrix. Each directory should contain only `streamling` or `streamling.exe`.
3. Run `node npm/scripts/stage-packages.mjs --version "$VERSION" --artifacts-dir artifacts --out-dir stage`. Check that `env -u STREAMLING_BINARY_PATH NODE_PATH="$PWD/stage/packages" node stage/packages/@streamling/cli/bin/streamling.js --version` prints the exact release version.
4. Authenticate with npm using an authorized publisher account. Run `node npm/scripts/publish-packages.mjs --staged-dir stage --tag "$TAG" --dry-run` with `TAG` set to `latest` for the newest stable release or `next` for the newest prerelease. Use a separate tag for older versions to avoid moving an active tag backwards. After verifying the plan, repeat without `--dry-run`. GitHub Actions OIDC credentials are unavailable in a local shell.

## Operational Notes & Tradeoffs

### Binary size

Streamling release binaries are stripped ELF/Mach-O/PE executables (`profile.release` with `strip = true`), generally tens of megabytes uncompressed (roughly half compressed as `.tgz`). This stays well within npm's per-package tarball ceiling, and because platform packages are split into `optionalDependencies`, each end user downloads only a single binary package matching their machine.

### glibc vs musl

Linux release builds link against `glibc` and enable mimalloc symbol interposition (`crates/streamling/build.rs` passes `-Wl,-E` on Linux) alongside dynamic loading (`libloading` / `dlopen`) for native FFI plugins. Accordingly, `@streamling/cli-linux-x64` and `@streamling/cli-linux-arm64` declare `"libc": ["glibc"]`. npm automatically declines to install incompatible `libc` packages on Alpine/musl systems, and the launcher catches that case explicitly with a clear diagnostic rather than failing later with an opaque loader error.

### Containers vs npm

For production container deployments, the official minimal `gcr.io/distroless/cc` image (`Dockerfile`) remains the recommended artifact rather than installing Node.js and `@streamling/cli` inside a container. `@streamling/cli` targets developer workstations, scripting environments, and CI runners where Node.js / npm is already present.

## Alternatives Considered

1. **Single fat npm package containing all 5 binaries**: Rejected because every user would download binaries for 4 unused OS/architecture targets (hundreds of megabytes wasted per install).
2. **`postinstall` download from GitHub Releases**: Rejected because `--ignore-scripts` breaks installation, corporate proxies/registries lose npm mirror/cache benefits, tar/zip/permission logic must be maintained inside end-user installs, and package contents lack native npm tarball integrity and provenance.
3. **Publishing each platform from its own build matrix job**: Rejected because independent jobs race against each other and against `@streamling/cli`, creating partial-release and `ETARGET` hazards. Consolidating artifact download, cross-platform staging, smoke verification, and ordered publication into a single `publish-npm` job keeps publication atomic from the caller's perspective.
4. **Omitting `"libc": ["glibc"]` on Linux platform packages**: Rejected because musl systems would download an unrunnable ELF binary and fail with confusing dynamic-linker errors instead of skipping installation cleanly for our launcher diagnostic.
