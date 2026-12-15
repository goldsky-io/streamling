#!/usr/bin/env node
"use strict";

const { spawn } = require("child_process");
const fs = require("fs");
const os = require("os");
const path = require("path");

const PLATFORM_TARGETS = Object.freeze({
  "linux:x64": Object.freeze({
    packageName: "@streamling/cli-linux-x64",
    binaryRelPath: path.join("bin", "streamling"),
  }),
  "linux:arm64": Object.freeze({
    packageName: "@streamling/cli-linux-arm64",
    binaryRelPath: path.join("bin", "streamling"),
  }),
  "darwin:x64": Object.freeze({
    packageName: "@streamling/cli-darwin-x64",
    binaryRelPath: path.join("bin", "streamling"),
  }),
  "darwin:arm64": Object.freeze({
    packageName: "@streamling/cli-darwin-arm64",
    binaryRelPath: path.join("bin", "streamling"),
  }),
  "win32:x64": Object.freeze({
    packageName: "@streamling/cli-win32-x64",
    binaryRelPath: path.join("bin", "streamling.exe"),
  }),
});

const SUPPORTED_TARGETS_LABEL =
  "linux/x64 (glibc), linux/arm64 (glibc), darwin/x64, darwin/arm64, win32/x64";

function resolvePlatformPackage(platform = process.platform, arch = process.arch) {
  return PLATFORM_TARGETS[`${platform}:${arch}`] || null;
}

function detectIsMusl(options = {}) {
  const {
    platform = process.platform,
    report,
    readdirSync = fs.readdirSync,
  } = options;

  if (platform !== "linux") {
    return false;
  }

  let procReport = report;
  if (procReport === undefined) {
    try {
      procReport =
        typeof process.report?.getReport === "function"
          ? process.report.getReport()
          : null;
    } catch {
      procReport = null;
    }
  }

  const header = procReport && procReport.header;
  if (header && typeof header === "object") {
    if (
      typeof header.glibcVersionRuntime === "string" &&
      header.glibcVersionRuntime.length > 0
    ) {
      return false;
    }
    return true;
  }

  if (Array.isArray(procReport?.sharedObjects)) {
    const hasMuslSharedObj = procReport.sharedObjects.some(
      (entry) =>
        typeof entry === "string" &&
        (entry.includes("libc.musl-") || entry.includes("ld-musl-"))
    );
    if (hasMuslSharedObj) {
      return true;
    }
  }

  try {
    const entries = readdirSync("/lib");
    return entries.some(
      (name) => typeof name === "string" && name.startsWith("ld-musl-")
    );
  } catch {
    return false;
  }
}

const GLIBC_REQUIRED =
  "@streamling/cli prebuilt Linux binaries require glibc (musl/Alpine is unsupported). " +
  "Use a glibc-based Linux environment, the official container image, build from source (cargo install streamling), or set STREAMLING_BINARY_PATH.";

function resolveBinaryPath(options = {}) {
  const {
    env = process.env,
    platform = process.platform,
    arch = process.arch,
    resolve = require.resolve,
    existsSync = fs.existsSync,
    muslDetector = () => detectIsMusl({ platform }),
  } = options;

  const override =
    typeof env.STREAMLING_BINARY_PATH === "string"
      ? env.STREAMLING_BINARY_PATH.trim()
      : "";
  if (override.length > 0) {
    if (!existsSync(override)) {
      throw new Error(
        `STREAMLING_BINARY_PATH points to a non-existent binary: ${override}`
      );
    }
    return {
      binaryPath: override,
      packageName: null,
      target: null,
    };
  }

  const target = resolvePlatformPackage(platform, arch);
  if (!target) {
    throw new Error(
      `Unsupported platform ${platform}/${arch} for @streamling/cli. ` +
        `Supported npm targets: ${SUPPORTED_TARGETS_LABEL}. ` +
        `Download a binary from GitHub Releases or set STREAMLING_BINARY_PATH.`
    );
  }

  let pkgJsonPath;
  try {
    pkgJsonPath = resolve(`${target.packageName}/package.json`);
  } catch (err) {
    if (muslDetector()) {
      throw new Error(
        `Unable to locate ${target.packageName}: ${GLIBC_REQUIRED}`,
        { cause: err }
      );
    }
    throw new Error(
      `Optional platform package ${target.packageName} is not installed. ` +
        `This commonly happens when installing with --no-optional or across architectures. ` +
        `Reinstall without --no-optional, download from GitHub Releases, or set STREAMLING_BINARY_PATH.`,
      { cause: err }
    );
  }

  const binaryPath = path.join(path.dirname(pkgJsonPath), target.binaryRelPath);
  if (!existsSync(binaryPath)) {
    throw new Error(
      `Resolved ${target.packageName}, but expected binary is missing at ${binaryPath}. ` +
        `Try reinstalling @streamling/cli or set STREAMLING_BINARY_PATH.`
    );
  }

  return {
    binaryPath,
    packageName: target.packageName,
    target,
  };
}

function runCli(argv = process.argv.slice(2), options = {}) {
  const {
    spawnFn = spawn,
    resolveBinary = resolveBinaryPath,
    stderr = process.stderr,
    proc = process,
    muslDetector = () => detectIsMusl({ platform: options.platform }),
  } = options;

  let resolved;
  try {
    resolved = resolveBinary(options);
  } catch (err) {
    stderr.write(`streamling: ${err.message}\n`);
    return Promise.resolve({ code: 1, signal: null });
  }

  return new Promise((resolvePromise) => {
    const child = spawnFn(resolved.binaryPath, argv, {
      stdio: "inherit",
      windowsHide: false,
    });

    const signalHandlers = new Map();
    const cleanupSignals = () => {
      for (const [sig, handler] of signalHandlers.entries()) {
        proc.removeListener(sig, handler);
      }
      signalHandlers.clear();
    };

    for (const sig of ["SIGINT", "SIGTERM", "SIGHUP"]) {
      const handler = () => {
        try {
          child.kill(sig);
        } catch {
          // Child may have already exited.
        }
      };
      signalHandlers.set(sig, handler);
      proc.on(sig, handler);
    }

    child.once("error", (err) => {
      cleanupSignals();
      if (err.code === "ENOENT" && resolved.target && muslDetector()) {
        stderr.write(`streamling: ${GLIBC_REQUIRED}\n`);
      } else if (err.code === "EACCES") {
        stderr.write(
          `streamling: permission denied executing ${resolved.binaryPath}. ` +
            `Ensure the binary is executable (chmod +x "${resolved.binaryPath}").\n`
        );
      } else {
        stderr.write(
          `streamling: failed to launch ${resolved.binaryPath}: ${err.message}\n`
        );
      }
      resolvePromise({ code: 1, signal: null });
    });

    child.once("exit", (code, signal) => {
      cleanupSignals();
      resolvePromise({ code, signal });
    });
  });
}

if (require.main === module) {
  runCli().then(({ code, signal }) => {
    if (signal) {
      try {
        process.kill(process.pid, signal);
      } catch {
        const sigNum = os.constants?.signals?.[signal] ?? 1;
        process.exit(128 + sigNum);
      }
      setTimeout(() => {
        const sigNum = os.constants?.signals?.[signal] ?? 1;
        process.exit(128 + sigNum);
      }, 50).unref();
      return;
    }
    process.exit(typeof code === "number" ? code : 1);
  });
} else {
  module.exports = {
    PLATFORM_TARGETS,
    detectIsMusl,
    resolveBinaryPath,
    resolvePlatformPackage,
    runCli,
  };
}
