# Publishing Streamling on npm

Streamling ships one public launcher, `@streamling/cli`, and five native packages for Linux x64 and ARM64 (glibc), macOS x64 and ARM64, and Windows x64. All six use the CLI crate version. See the [package matrix](rfcs/0005-npm-release-distribution.md#1-package-matrix).

| Situation | Procedure |
| --- | --- |
| First publication, skipped npm, or expired workflow artifacts | Use the [approved GitHub release](#first-publication-or-recovery). |
| Subsequent release with trusted publishing configured | Use the [manual release workflow](#subsequent-releases). |
| Failed npm job | [Retry the original job](#recovery-and-rollback). |

## Before the first release

- Review the `@streamling` organization's owners, recovery plan and 2FA policy. Verify the publishing account's email and 2FA separately. A backup owner is recommended for recovery.
- Confirm the publisher's scope access and rights to create or update **all six public packages**. Check for existing private packages, team restrictions and inherited write access through the default `developers` team. An anonymous 404 cannot establish availability or ownership.
- Review and merge the candidate through the normal process. The approved commit must include the updated versions, lockfiles, `npm/scripts/smoke-test.mjs` and the archive recovery scripts. Uncommitted changes on another machine will be absent from a fresh clone. Check the version with `cargo metadata --locked --no-deps --format-version 1 | jq -r '.packages[] | select(.name=="streamling") | .version'`. Check the tag, GitHub release, proposed crate versions and all six npm versions for conflicts. Record existing distribution tags.
- Run `node --test npm/test/*.test.mjs`. Tests use temporary packages and a local registry. The Linux and macOS archive fixture uses Python 3, tar and unzip.

### Release side effects

**A full release is a public operation even when npm is off.** The manual [release workflow](../.github/workflows/streamling-release.yml) requires `main`, builds five binaries, creates a GitHub release with assets and publishes 11 workspace crates to crates.io. It sets `prerelease: false` and `make_latest: true` even for an npm prerelease. Confirm crates.io authorization and approval for both release channels. Check the tag points to the approved run SHA. The existing-release check does not protect against a pre-existing tag alone.

- For the first approved full release, leave `publish_npm` **unchecked**. Obtain the first six packages through the interactive procedure below. A missing Actions token alone cannot authorize a new package on npm.
- The crates and optional npm jobs both depend on the GitHub release. They can succeed or fail independently. Published versions can remain live after a failed job. Never dispatch the full release as an npm rehearsal or to repeat an existing release.
- A push containing the Cargo version changes separately triggers [regular CI](../.github/workflows/streamling.yml). Successful Linux builds can publish ECR images and manifests on `main`, including the moving `main-latest` tag. The image condition checks build success even when other tests fail. Other refs use the `branch-image` environment. The npm checkbox does not gate these jobs. Review downstream consumers before merging.

## First publication or recovery

**Use the maintainer's Mac Terminal.** Apple Silicon and Intel Macs can stage all five archives and the launcher. A Linux x64 host is optional. The smoke test runs only the binary selected by the local Node process, so use native arm64 Node on Apple Silicon. Linux hosts need glibc. Keep GitHub and npm sessions on the publishing machine. Do not copy tokens, npm configuration or keychain data to a remote checkout.

Use a clean **Bash** session for the following blocks (start `bash` if Terminal opens zsh). Check Git, GitHub CLI, Node 22.14+, npm 11.5.1+, tar and unzip locally. Staging from release assets needs no Rust build or npm dependency installation. GitHub and npm authenticate independently. Public asset downloads, checksum checks, the local smoke test and a dry run using public metadata can all precede npm sign-in.

Start only after an approved release containing these scripts exists. The old `v0.5.0` tag predates them. Get the version without `v` and the full SHA from the approved release run. This creates a fresh checkout on the Mac, independent of any remote worktree.

```bash
set -euo pipefail
for tool in git gh node npm tar unzip; do command -v "$tool"; done
node -p 'process.version + " " + process.platform + "/" + process.arch'
npm --version
export GITHUB_REPOSITORY=goldsky-io/streamling
read -rp 'Approved version: ' VERSION
read -rp 'Approved full commit SHA: ' SHA
WORK=$(mktemp -d "${TMPDIR:-/tmp}/streamling-npm.XXXXXXXX")
echo "$WORK"
unset NODE_AUTH_TOKEN NPM_TOKEN NODE_PATH STREAMLING_BINARY_PATH
export NPM_CONFIG_USERCONFIG="$WORK/npmrc"
export NPM_CONFIG_REGISTRY=https://registry.npmjs.org

git clone --depth 1 --branch "v$VERSION" \
  "https://github.com/$GITHUB_REPOSITORY.git" "$WORK/src"
cd "$WORK"
test "$(git -C src rev-parse HEAD)" = "$SHA"
gh api "repos/$GITHUB_REPOSITORY/releases/tags/v$VERSION" > "$WORK/release.json"
gh release download "v$VERSION" --repo "$GITHUB_REPOSITORY" \
  --pattern 'streamling-*' --dir "$WORK"
```

Confirm the repository is the upstream project and the assets belong to the approved release. Keep this shell open. The staging command checks the repository, tag and GitHub SHA-256 digests of all five archives before extracting the expected executable from each. A missing digest is a hard failure. Use a new staging directory on every rebuild.

```bash
STAGE="$WORK/stage"
SCRIPTS="$WORK/src/npm/scripts"
node "$SCRIPTS/stage-packages.mjs" --version "$VERSION" \
  --release-dir "$WORK" --out-dir "$STAGE"
node "$SCRIPTS/smoke-test.mjs" "$STAGE" "$VERSION"

args=(--staged-dir "$STAGE" --registry "$NPM_CONFIG_REGISTRY")
# For a historical version only, choose an inactive tag before the dry run.
# args+=(--tag backfill)
node "$SCRIPTS/publish-packages.mjs" "${args[@]}" --dry-run
```

The default tag is `latest` for stable versions and `next` for prereleases. Review all six names, versions, tags, file lists, license, repository and public access. Never use a partial stage. The dry run reads registry metadata and checks packaging. It cannot prove write access.

### Interactive publication after approval only

Stay in `$WORK`, outside the source checkout. The temporary `NPM_CONFIG_USERCONFIG` isolates this session from your normal user configuration. Once explicitly authorized, sign in locally on the Mac through the browser, complete 2FA and check the account and scope. Stop on 401, 403, an unexpected username or unclear package rights. The first public package versions are immutable. This interactive path does not supply GitHub Actions OIDC provenance.

```bash
npm login --auth-type=web --registry="$NPM_CONFIG_REGISTRY"
npm whoami --registry="$NPM_CONFIG_REGISTRY"
npm org ls streamling --registry="$NPM_CONFIG_REGISTRY"
```

**Live write** — Only after confirming the identity, approvals, package list and tag in this same shell, run the following block. Complete any further 2FA prompts.

```bash
read -rp "Type $VERSION to publish: " confirm
test "$confirm" = "$VERSION"
node "$SCRIPTS/publish-packages.mjs" "${args[@]}"
npm logout
```

If you exit before logout, use the printed workspace path with `NPM_CONFIG_USERCONFIG=/path/to/workspace/npmrc npm logout --registry=https://registry.npmjs.org`. Keep credentials out of logs, commits and release artifacts.

## Subsequent releases

After bootstrap, configure [Trusted Publishing](https://docs.npmjs.com/trusted-publishers/) in the npm settings of **each of the six packages** just before the next approved release. Each new connection must complete its first successful publication within two days. Recreate expired connections. Skipping an existing version does not validate a new connection.

| npm setting | Value |
| --- | --- |
| Provider | GitHub Actions |
| GitHub organization or user | `goldsky-io` |
| Repository | `streamling` |
| Workflow filename | `streamling-release.yml` (filename only, case-sensitive) |
| Environment | Leave blank |
| Allowed actions | Direct `npm publish` required. Separate tag management is unnecessary. |

The `publish-npm` job runs on GitHub-hosted `ubuntu-latest` with `contents: read`, `id-token: write` and no environment. The job permission lets Actions request an identity token. npm separately authorizes the exact repository and workflow for each package. The staged repository URL must match `git+https://github.com/goldsky-io/streamling.git`.

For OIDC, confirm that neither repository nor inherited organization secrets supplies `NPM_TOKEN`. GitHub resolves a missing secret to an empty string. With an empty value, the job uses Node 22, upgrades npm to `^11.5.1` in CI and invokes the publisher with `--provenance`. A nonempty value selects the legacy token branch. This workflow requires direct publishing and cannot use a stage-only grant. See the [npm token policy](https://docs.npmjs.com/about-access-tokens/).

For an approved full release on `main`, select **Actions → streamling-release → Run workflow → Publish CLI packages to npm**. The equivalent command is `gh workflow run streamling-release.yml --repo goldsky-io/streamling --ref main -f publish_npm=true`. Use one method. The input defaults to off on each run. Check the run SHA and the GitHub, crates.io and npm jobs separately. The last two can finish independently.

## Verify before announcing

The publisher checks the complete stage and any existing package versions before it writes. It publishes the five binaries, waits for the expected tag and matching tarball integrity on each, then publishes and verifies the launcher and its exact dependency pins. To repeat the registry checks without publishing, use the original stage and arguments from above.

```bash
node "$SCRIPTS/publish-packages.mjs" "${args[@]}" --verify-only
```

For a CI release, recreate the stage from that release if you need to repeat this check locally. For CI, inspect the job results and check each package's provenance points to the expected workflow, commit and run. After successful OIDC publication, review **Publishing access → Require two-factor authentication and disallow tokens** on all six packages and revoke any dedicated bootstrap token.

From an empty directory on a supported host, with `VERSION` set and binary overrides unset, test an installation with optional dependencies enabled and lifecycle scripts disabled.

```bash
cd "$(mktemp -d)"
unset STREAMLING_BINARY_PATH NODE_PATH
printf '{"private":true}\n' > package.json
npm install --ignore-scripts --include=optional --registry=https://registry.npmjs.org \
  "@streamling/cli@$VERSION"
CLI="$PWD/node_modules/.bin/streamling"
"$CLI" --version
"$CLI" plugin --help
"$CLI" init demo
(cd demo && "$CLI" pipeline.yaml --validate && "$CLI" pipeline.yaml)
```

Check the exact version and the two amounts **1500** and **2500**. Repeat on each supported platform. Confirm `npx @streamling/cli --help` for stable releases or `npx @streamling/cli@next --help` for prereleases. Record the release URL, SHA, version, tags, integrity results and tested platforms. Announce availability only after verification.

## Recovery and rollback

- **Partial failure** — Pause announcements. Keep the original files. Retry only the failed npm job while the artifacts are available (one day), or repeat the first-publication steps using the original tag and SHA. Identical versions are skipped. A retry cannot move a missing or incorrect tag.
- **Authentication failure** — Check account, scope, package grants, workflow filename, caller identity, token inheritance and OIDC expiry. Stage-only access produces `E_STAGE_REQUIRED`.
- **Integrity mismatch** — Stop and investigate the original release, archives, metadata and npm version. Never force a replacement. Use a corrected new version if necessary.
- **Bad default version** — With approval, check the previous release and all its native dependencies, then restore the recorded tags with `npm dist-tag add "@streamling/cli@$GOOD" "$TAG"` for the launcher and the corresponding command for each platform. Verify again. Existing installations and lockfiles keep their versions. Publish a fix and notify affected users. Preserve release assets and published versions.
- **Suspected compromise** — Suspend publication, investigate and revoke affected credentials before retrying.

## Plugins

Plugin packages are released separately from their own repository using the [plugin template](../plugin_examples/template/README.md). Verify ownership of the plugin name and every target suffix. Use a published Streamling tag containing the reusable workflow and the plugin command. Configure OIDC for the **calling** repository and its workflow filename. Each new plugin needs its own initial publication plan.
