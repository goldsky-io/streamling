Plugin Management
=================

Status: Draft

Authors:

* [Jeff Ling](https://github.com/jeffling)

References:

* `crates/streamling-core/src/plugin.rs`: the current loader
* [streamling-community-plugins](https://github.com/goldsky-io/streamling-community-plugins): release workflow and asset layout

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
* **A repeated plugin id is last-wins, silently.** When two libraries register
  the same id, the one that sorts later by path wins. Existing deployments use
  this to replace a plugin from one bundle with their own.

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
4. **A plugin can take over another plugin's id.** Last-wins registration is
   acceptable between libraries one operator chose. It is not acceptable once
   third-party libraries can be added by name.

## Solution

### Goals

* Declare a plugin by git repository and version, in the style of Go modules.
* Load the same bytes everywhere a lockfile is shared.
* Keep `plugin.path` working exactly as it does now. A deployment with no
  manifest must behave identically.
* Need no Rust toolchain to install a plugin.
* Let an operator restrict which sources may be loaded.

Non-goals:

* Third-party plugins on hosted pipelines. A hosted deployment keeps loading
  only the plugin image its operator built.
* Sandboxing. A plugin is native code in the `streamling` process.
* Dependency resolution. Plugins do not depend on other plugins.

### Proposal

Plugins are declared in a manifest, `streamling-plugins.yaml`:

```yaml
plugins:
  - source: github.com/goldsky-io/streamling-community-plugins
    version: v0.3.1
  - source: github.com/acme/streamling-foo
    version: v1.2.0
```

A generated lockfile, `streamling-plugins.lock`, pins the sha256 of every
release asset. A new `streamling plugin` subcommand resolves each entry to a
GitHub release, downloads the prebuilt library for the host platform, and
verifies it against the lock.

```bash
streamling plugin install      # download into the local store
streamling pipeline.yaml       # loads plugin.path libraries, then manifest libraries
```

At startup, manifest libraries are appended to the libraries found under
`plugin.path`. The combined list goes through the existing init and
registration code.

### Sources and Versions

A source is `github.com/<owner>/<repo>`. A version is an exact release tag such
as `v1.2.0`. The manifest is a flat list.

On the command line, `<owner>/<repo>` is shorthand for
`github.com/<owner>/<repo>`:

```bash
streamling plugin add acme/streamling-foo@v1.2.0
```

The shorthand is accepted only by `streamling plugin add`. The manifest and
lockfile always hold the full source, so the allowlist and the store path have
one form to match.

Only GitHub releases are supported. Private repositories are read with
`GH_TOKEN` or `GITHUB_TOKEN`. The token is sent only to `github.com` and
`api.github.com`.

_NOTE: GitLab and self-hosted forges each need their own release API client. A
manifest entry with a direct `url` and `sha256` would cover all of them with
less code, but has no `@latest` and no tag-to-commit record. This is left for a
later RFC._

### Release Assets

For a `source@version`, the resolver lists the release's assets and picks one
for the host platform:

1. The asset name ends in `-<os>-<arch>.tar.gz` or `-<os>-<arch>.zip`. `<os>`
   is `linux`, `darwin` (alias `macos`), or `windows`. `<arch>` is `x86_64` or
   `aarch64`.
2. Exactly one asset must match. Zero matches, or more than one, is an error
   that lists the release's asset names.
3. Every `.so`, `.dylib`, or `.dll` in the archive is a plugin library. Other
   files are ignored.

A repository whose assets do not follow rule 1 sets `asset` in its manifest
entry, with `{os}` and `{arch}` placeholders:

```yaml
  - source: github.com/acme/streamling-foo
    version: v1.2.0
    asset: foo-{os}-{arch}-plugin.tar.gz
```

The community bundle's releases follow these rules as published. An archive
may hold other files, such as a CLI binary, which rule 3 ignores.

_NOTE: The platform key is OS and arch only. A library built against a newer
glibc than the host's fails at `dlopen` with the linker's message. A `libc`
component can be added to the key if musl builds appear._

### Plugin Authors

An author provides a GitHub release. No manifest or metadata file is needed in
the repository or in the archive.

What an author must do:

1. **Build a `cdylib` against a published `streamling-plugin` version.** This
   is what plugin crates already do.
2. **Tag a release.** The tag is the version users write in their manifest.
3. **Attach one archive per platform**, named so that it ends in
   `-<os>-<arch>.tar.gz` (`.zip` on Windows), with the library inside. For
   example:

   ```
   streamling-foo-linux-x86_64.tar.gz      -> libfoo.so
   streamling-foo-linux-aarch64.tar.gz     -> libfoo.so
   streamling-foo-darwin-aarch64.tar.gz    -> libfoo.dylib
   streamling-foo-windows-x86_64.zip       -> foo.dll
   ```

   A platform with no archive cannot install the plugin.

What an author should do:

* **Never move or re-upload a published tag.** Every user who locked the old
  assets gets a checksum error on their next install.
* **Use plugin ids that are unlikely to collide**, for example prefixed with
  the project name. A manifest plugin that shares an id with another library
  fails the load.
* **State the `streamling-plugin` version each release was built against** in
  the release notes, so users can match it to their `streamling` version before
  installing.

The release workflow in [Author Tooling](#author-tooling) does all of the
release steps and the first and third of these.

Everything else is read from the release or from the library:

| Fact | Where it comes from |
|---|---|
| Version | The release tag. |
| Commit | The tag, resolved when the entry is locked. |
| Checksums | The `digest` GitHub computes for each asset. An author publishes no checksum file. |
| Platforms | The asset names. |
| Plugin ids | The library's `init`, at load time. |
| SDK version | The `abi_stable` header in the library. |

_NOTE: Because plugin ids and the SDK version are read from the library,
`streamling plugin install` cannot report an id collision or an incompatible
SDK. Both surface at load time, or earlier through `streamling plugin list`,
which opens the installed libraries._

### Author Tooling

The steps above are mechanical, so this repository ships them. Authors can use
all three pieces, or only the workflow.

#### Template

`plugin_examples/template/` is a minimal plugin crate that an author copies to
start a repository:

```
Cargo.toml                      # cdylib, streamling-plugin from crates.io
rust-toolchain.toml
justfile
src/lib.rs                      # one registered sink
.github/workflows/release.yml   # calls the reusable workflow
README.md
```

The `plugin-examples` CI job builds it against the in-repo SDK, so the
template cannot fall behind the SDK without CI failing.

#### justfile

The template's `justfile` covers the local loop:

| Recipe | Effect |
|---|---|
| `just build` | Build the library. |
| `just test` | Run unit tests. |
| `just lint` | `cargo fmt --check` and clippy. |
| `just run <pipeline>` | Build, then run `streamling <pipeline>` with `STREAMLING__PLUGIN__PATH` set to the built library. |
| `just package` | Build in release mode and write `dist/<name>-<os>-<arch>.tar.gz` (`.zip` on Windows) for the host platform. |
| `just release` | Check the tree is clean and `v<Cargo version>` is unused, then create and push that tag. The workflow does the rest. |

#### Release Workflow

`.github/workflows/plugin-release.yml` in this repository is a reusable
workflow. An author's whole release pipeline is:

```yaml
# .github/workflows/release.yml
name: release
on:
  push:
    tags: ["v*"]
permissions:
  contents: write
jobs:
  release:
    uses: goldsky-io/streamling/.github/workflows/plugin-release.yml@<streamling tag>
```

The workflow does the following:

1. Check that the tag equals `v<Cargo version>`, and fail if a release for it
   already exists. A release is never overwritten.
2. Build `cargo build --release --locked` once per platform, on GitHub-hosted
   runners. Linux builds use the oldest supported Ubuntu image, so the library
   links against an old glibc.
3. Package each library as `<name>-<os>-<arch>.tar.gz` or `.zip`.
4. Create the release and attach the archives. The release notes get the
   `streamling-plugin` version from `Cargo.lock`.
5. Install the new release with `streamling plugin add` and open it with
   `streamling plugin list`, using the `streamling` release that matches the
   SDK version. A release that does not install fails the workflow.

Inputs, all optional:

| Input | Default | Meaning |
|---|---|---|
| `package` | the only `cdylib` in the workspace | Cargo package to build. |
| `platforms` | `linux-x86_64`, `linux-aarch64`, `darwin-aarch64`, `windows-x86_64` | Platforms to build. `darwin-x86_64` is opt-in. |
| `system-packages` | none | Extra apt packages for Linux builds, such as `protobuf-compiler`. |

The workflow packages the archives itself and does not call `just`, so it works
for a repository that did not start from the template. Step 5 is what keeps the
workflow, the `just package` recipe, and the resolver's naming rules in
agreement.

_NOTE: The template, the `justfile`, and steps 1 to 4 of the workflow depend on
nothing else in this RFC. They produce archives that are useful today with a
manual download._

### File Structure

The manifest and lockfile sit side by side, next to the pipeline:

```
streamling-plugins.yaml
streamling-plugins.lock
```

Installed libraries live in a per-user store:

```
~/.cache/streamling/plugins/
  github.com/
    acme/
      streamling-foo/
        v1.2.0/
          linux-x86_64/
            libfoo.so
```

`plugin.cache_dir` (`STREAMLING__PLUGIN__CACHE_DIR`) moves the store.

#### streamling-plugins.lock

##### Structure

```yaml
version: 1
plugins:
  - source: github.com/acme/streamling-foo
    version: v1.2.0
    commit: 4f0c1e9a...           # what the tag pointed at when locked
    assets:
      linux-x86_64:   { name: foo-linux-x86_64.tar.gz,   sha256: 9f6c35ca... }
      linux-aarch64:  { name: foo-linux-aarch64.tar.gz,  sha256: 1b2d77e0... }
      darwin-aarch64: { name: foo-darwin-aarch64.tar.gz, sha256: c41a09bd... }
```

The lock records every platform the release publishes, so a lockfile written
on a Mac works in a Linux image build.

Digests come from the `digest` field of the GitHub releases API. An asset
without one is downloaded and hashed.

##### Immutability

A git tag can be moved. The lockfile is what makes a version immutable. A
download whose sha256 differs from the lock is an error, never a warning.

### CLI

`Cli` gains an optional `plugin` subcommand. `streamling <pipeline_file>` and
all existing flags parse as before.

| Command | Effect |
|---|---|
| `streamling plugin add <source>[@<version>]` | Add or bump a manifest entry and lock it. `<source>` is a full source or the `<owner>/<repo>` shorthand. `@latest`, or no version, resolves to the newest non-prerelease release and writes the exact tag. |
| `streamling plugin install` | Lock any manifest entry missing from the lockfile, then download and verify the host platform's libraries into the store. |
| `streamling plugin install --locked` | The same, but fail if the lockfile would change. For CI and image builds. |
| `streamling plugin install --target <dir>` | Write the libraries flat into `<dir>` instead of the store, named `<owner>__<repo>__<library>`. Nothing else is written there. |
| `streamling plugin list` | Print every library that would load, from both the path and the manifest, with the plugin ids each provides and the SDK version it was built against. |

All commands take `--manifest <path>`, which defaults to
`./streamling-plugins.yaml`.

_NOTE: A pipeline file literally named `plugin` must now be written
`./plugin`._

`--target` exists for existing deployments. An image build runs:

```bash
streamling plugin install --locked --target /opt/streamling/plugins
```

The resulting directory is a valid `plugin.path` for any `streamling` version.
The runtime needs no manifest and no network.

### Install Protocol

1. Read the manifest. Check every source against the allowlist.
2. For each entry with no lockfile entry, resolve the tag to a commit, list the
   release's assets, and record their digests. With `--locked`, fail instead.
3. For each entry, select the host platform's asset.
4. If the library is already in the store and matches the lock, skip it.
5. Download the asset to a temporary directory on the same filesystem as the
   store.
6. Verify the archive's sha256 against the lock.
7. Extract the libraries and rename them into place.

Step 7 is a rename, so a crashed install never leaves a partial library in the
store.

### Loading

`load_and_initialize_plugins` builds one list of library paths:

1. The libraries under `plugin.path`, as today.
2. The manifest's libraries, in manifest order.

The manifest is `plugin.manifest` (`STREAMLING__PLUGIN__MANIFEST`), or
`./streamling-plugins.yaml` if that file exists. With neither, step 2
contributes nothing.

For each manifest entry at startup:

* **No lockfile entry.** Error. Startup never writes the lockfile.
* **Library missing, `plugin.auto_install` off.** Error telling the user to run
  `streamling plugin install`. This is the default.
* **Library missing, `plugin.auto_install` on.** Download and verify it, then
  continue. A failed download is a retriable error.
* **Library present.** Hash it against the lock before `dlopen`. A mismatch is
  an error.

The `abi_stable` layout check stays the only ABI gate. The library header
carries the `streamling-plugin` version the plugin was built against, so a
failed load of a manifest plugin reports `source@version`, that SDK version,
and the host's.

### Plugin Id Collisions

A manifest library fails the load if it registers an id that another library
has registered, or if a later library registers one of its ids. The error names
the id and both libraries.

A collision between two `plugin.path` libraries stays last-wins. Existing
deployments depend on it.

### Allowlist

`plugin.allowed_sources` (`STREAMLING__PLUGIN__ALLOWED_SOURCES`, comma
separated) is a list of glob patterns matched against the full source:

```yaml
plugin:
  allowed_sources:
    - github.com/goldsky-io/*
    - github.com/acme/streamling-foo
```

Unset means no restriction. When set, a manifest entry outside the list is an
error in `plugin add`, in `plugin install`, and at startup. The startup check
stops a library that is already in the store from bypassing the list.

The allowlist is in the app config, which the operator controls. The manifest
is controlled by the pipeline author. The allowlist does not apply to
`plugin.path`, which the operator already controls.

### Configuration

All new keys are optional and sit under the existing `plugin` block.

| Key | Default | Meaning |
|---|---|---|
| `manifest` | `./streamling-plugins.yaml` if present | Manifest path. |
| `cache_dir` | `~/.cache/streamling/plugins` | Local store. |
| `auto_install` | `false` | Download missing locked plugins at startup. |
| `allowed_sources` | unset | Glob allowlist for manifest sources. |

### Compatibility

| Deployment | Effect |
|---|---|
| `plugin.path` set to a directory, such as a mounted plugin image | None, as long as no manifest is configured and the working directory holds no `streamling-plugins.yaml`. |
| `plugin.path` set to a single library | None. |
| Community bundle users | None. They may replace a manual download with a manifest entry. |
| Plugin authors | None for authors who already publish `-<os>-<arch>` archives. Others add a release workflow, or tell users to set `asset`. |

### Security

A plugin can read every credential the `streamling` process holds. This design
does not change that. It provides three things:

* **Integrity.** The bytes loaded are the bytes that were locked.
* **Operator control.** The allowlist bounds what a manifest can pull.
* **No silent override.** A manifest plugin cannot take over an existing id.

It does not establish who published a plugin. Trusting
`github.com/acme/streamling-foo` means trusting whoever controls that
repository when the entry is locked.

### Rollout

Each phase can ship alone.

1. **Resolver and CLI.** Manifest and lockfile types, GitHub release
   resolution, asset selection, download and verify, the store, and
   `plugin add`, `install`, and `list`, including `--target`. No runtime
   change. This code lives in the `streamling` binary crate, so
   `streamling-core` gains no download code.
2. **Runtime loading.** `load_and_initialize_plugins` accepts the resolved
   manifest libraries. This phase adds lock verification at startup, the
   allowlist, and the collision rule.
3. **Auto-install.** `plugin.auto_install`.
4. **Author tooling.** The template, its `justfile`, and the reusable release
   workflow. Only the workflow's install check needs phase 1, so the rest can
   ship first.

Testing:

* **Unit.** Asset selection (the `macos` alias, zero and multiple matches, the
  `asset` override), lock verification, allowlist globs, the collision rule,
  and a test that a config with no manifest yields the same library list as
  today.
* **E2E.** Build `plugin_examples/basic`, serve it as a release from a local
  HTTP fixture, then install it and run a pipeline that uses it. The resolver
  takes its API base URL as a constructor argument so the test needs no real
  network. It is not a user-facing setting.

## Rejected Solutions

### Build from Source

Go fetches source and compiles it. Doing the same here means cloning the
repository and running `cargo build` on the machine that installs the plugin.
That needs a Rust toolchain, plus build dependencies such as `protoc` and
`libclang` for some plugins, and takes minutes. It cannot run in the distroless
runtime image. Every current publisher already ships prebuilt libraries.

### Declaring Plugins in the Pipeline YAML

A top-level `plugins:` block would make a pipeline self-describing. It also
changes the pipeline schema, which tools outside this repository also parse,
and it gives the pipeline author the choice of native code to load. A separate
manifest leaves the schema alone.

### Declaring Plugins in config.yaml

A `plugin.sources` list beside `plugin.path` needs no new file. It has no
natural place for a lockfile, and app config is merged from files and
environment variables, which makes a pinned, committed record hard to keep.

### npm

Tools such as esbuild and Biome distribute native binaries through npm, with
one package per platform. npm would provide immutable versions, platform
selection that includes libc, and publisher provenance.

It was rejected for these reasons:

* Either `npm` must be installed wherever plugins are installed, or streamling
  must implement a registry client. Nothing in streamling uses npm today.
* Plugin authors would need an npm account, a scope, and one package per
  platform, in place of archives attached to a GitHub release.
* An npm package name is a separate namespace from the repository that built
  it. The source would no longer say whose code is trusted, and the allowlist
  would match npm scopes.

The lockfile already gives immutability.

### OCI Registry

Some deployments already ship plugins as a container image. OCI registries
have multi-arch manifests, content-addressed digests, and signing. This is the
closest fit if a registry is ever needed.

It was rejected for this RFC because the community bundle publishes GitHub
releases, not images, and because self-hosted users would need registry
credentials to install a public plugin. The `source` field is a host-prefixed
string, so a registry host can be added later without changing the manifest's
shape.

### Version Ranges

Semver ranges need a resolver and make the lockfile the only record of what
runs. Plugins do not depend on each other, so a range would only save the user
from editing one line. `plugin add <source>@latest` covers that.

### Fetch Only at Startup

Having `streamling pipeline.yaml` download whatever is missing, with no install
command, is the smoothest path for local use. It also puts network access and a
new failure mode into every pod start, and gives image builds nothing to run.
The proposal keeps it as an opt-in (`plugin.auto_install`).

### Signature Verification

Verifying a publisher signature would establish who built a plugin, which the
sha256 pin does not. No current publisher signs releases, and there is no
requirement yet. GitHub artifact attestations can be verified against release
assets later without changing where plugins are hosted.

### Author-Side Manifest

A metadata file in the plugin repository, such as `streamling-plugin.yaml`,
could declare the plugin ids, the supported `streamling` versions, and the
asset names. That would let `plugin install` reject a collision or an
incompatible SDK before downloading anything, and would move the `asset`
override from every user's manifest into the repository.

It was rejected because each of those facts already has an authoritative source
in the release or the library. A second copy can disagree with the bytes that
are loaded, and the loader would have to check the library anyway. It also
raises the cost of publishing: releases that exist today work without it.

### Separate Template Repository

A GitHub template repository gives authors a "Use this template" button. It
would live outside this repository's CI, so an SDK change could break it
without anyone noticing. A directory here is built on every SDK change.

### Failing on Every Id Collision

Rejecting any repeated plugin id, including between two `plugin.path`
libraries, is the simpler rule. It would break existing deployments that
replace a bundled plugin on purpose.

## Addendum

Two things are left out of this RFC and need no decision now.

One source installs every plugin id in its libraries. Selecting a subset of ids
from a bundle is not supported.

Old versions accumulate in the store. A `plugin clean` command can be added
when that becomes a problem.
