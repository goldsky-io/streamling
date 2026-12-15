# @streamling/cli

Streamling CLI distributed via npm using platform-specific optional dependencies.

## Availability

Use GitHub Releases or Cargo until the release notes confirm that the npm packages are available.

## Usage

Run directly without global installation:

```bash
npx @streamling/cli --help
```

Or install globally:

```bash
npm install -g @streamling/cli
streamling --help
```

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
