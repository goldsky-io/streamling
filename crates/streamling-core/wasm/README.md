# JavaScript Runtime

This runtime uses Extism's [js-pdk](https://github.com/extism/js-pdk) and [flechette](https://idl.uw.edu/flechette/) for Arrow IPC support. Current implementation relies on the
JavaScript's `eval` function. This approach was mentioned
[here](https://extism.org/blog/sandboxing-llm-generated-code/).

## Building

The runtime uses Arrow IPC as the transport layer. `runtime.wasm` is built with
[extism-js](https://github.com/extism/js-pdk/releases) v1.7.0, which needs `wasm-merge` and `wasm-opt` of
[binaryen](https://github.com/WebAssembly/binaryen/releases) version 133 on the `PATH`. To build:

1. Install dependencies and bundle flechette:

```bash
npm install
npm run bundle
```

2. Compile bundled JavaScript to WASM:

```bash
npm run compile
```

Or run both steps at once:

```bash
npm run build
```

The build process:

- Bundles `runtime.js` and `rows.js` (the input rows of a script) with flechette using esbuild
- Compiles the bundled JavaScript to `runtime.wasm` using extism-js
