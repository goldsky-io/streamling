# Streamling Plugin Template

Minimal template for building a Rust `cdylib` Streamling plugin and publishing prebuilt platform binaries to npm.

## Quick start

1. Copy this directory into a new repository.
2. Update `name` in `Cargo.toml` and `npm-package` in `.github/workflows/release.yml` (and `NPM_PACKAGE` in `justfile`).
3. In `.github/workflows/release.yml`, replace `OWNER` and `RELEASE_TAG` with the upstream repository owner and a published Streamling tag that includes both `plugin-release.yml` and `streamling plugin list`. Verify the tag before enabling publication.
4. Build and test locally
   ```bash
   just build
   just test
   just run pipeline.yaml
   ```
5. Commit the generated `Cargo.lock` for the locked release build and test packaging locally
   ```bash
   just package
   ```
6. Publish via GitHub Actions by tagging a release with `just release`.
   - Before tagging, confirm the main package and its `-linux-x64`, `-linux-arm64`, `-darwin-arm64` and `-win32-x64` names belong to the intended scope. Intel Mac (`-darwin-x64`) is optional.
   - For existing packages, configure [npm Trusted Publishing](https://docs.npmjs.com/trusted-publishers) for **each package** using this plugin repository and the calling workflow filename `release.yml`. Allow direct publishing, leave the environment blank, retain `id-token: write` on both workflows and omit `NPM_TOKEN`. Complete the first publish within two days of creating a connection.
   - For brand-new packages, arrange an approved bootstrap before tagging. The reusable workflow publishes directly. A temporary scope-limited `NPM_TOKEN` works only where direct token publishing is still permitted. Revoke it after bootstrap. A stage-only token will fail. If direct publication is unavailable, hold the release until an approved bootstrap path exists.
   - Users install with:
     ```bash
     streamling plugin add @acme/streamling-plugin-template
     ```
