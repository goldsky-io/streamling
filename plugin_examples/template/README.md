# Streamling Plugin Template

Minimal template for building a Rust `cdylib` Streamling plugin and publishing prebuilt platform binaries to npm.

## Quick start

1. Copy this directory into a new repository.
2. Update `name` in `Cargo.toml` and `npm-package` in `.github/workflows/release.yml` (and `NPM_PACKAGE` in `justfile`).
3. Build and test locally:
   ```bash
   just build
   just test
   just run pipeline.yaml
   ```
4. Test packaging locally:
   ```bash
   just package
   ```
5. Publish via GitHub Actions by tagging a release (`just release`):
   - Configure [npm Trusted Publishing](https://docs.npmjs.com/trusted-publishers) for your workflow, or add an `NPM_TOKEN` repository secret.
   - Users install with:
     ```bash
     streamling plugin add @acme/streamling-plugin-template
     ```
