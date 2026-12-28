# @streamling/cli

Run the Streamling CLI with Node.js 18+ and npm. The launcher uses an optional dependency to install the native binary for your platform.

## Availability

[`@streamling/cli`](https://www.npmjs.com/package/@streamling/cli) is available starting with [v0.6.0](https://github.com/goldsky-io/streamling/releases/tag/v0.6.0). Keep optional dependencies enabled when installing.

## Usage

Run directly without a global installation.

```bash
npx @streamling/cli --help
```

Or install globally.

```bash
npm install -g @streamling/cli
streamling --help
```

Create and run a local example after installing the CLI.

```bash
streamling init my-demo
cd my-demo
streamling pipeline.yaml --validate
streamling pipeline.yaml
```

The example prints two transactions with amounts 1500 and 2500. No plugins or external services are required. Use `streamling plugin --help` to explore optional plugins.

## Supported Platforms

| OS | Architecture | C Library | Platform Package |
|---|---|---|---|
| Linux | x64 | glibc | `@streamling/cli-linux-x64` |
| Linux | arm64 | glibc | `@streamling/cli-linux-arm64` |
| macOS | x64 | — | `@streamling/cli-darwin-x64` |
| macOS | arm64 | — | `@streamling/cli-darwin-arm64` |
| Windows | x64 | — | `@streamling/cli-win32-x64` |

> **Linux note:** Prebuilt Linux packages require `glibc` (Alpine / `musl` environments are not supported by prebuilt packages; use a `glibc` image, build from source with `cargo install streamling`, or override via `STREAMLING_BINARY_PATH`).

## Environment Variables

- `STREAMLING_BINARY_PATH`: Override the native `streamling` executable path launched by this wrapper.

## License

`FSL-1.1-ALv2` — see `LICENSE.txt`.
