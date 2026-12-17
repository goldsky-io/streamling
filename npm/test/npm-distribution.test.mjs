import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { EventEmitter } from "node:events";
import fs from "node:fs";
import http from "node:http";
import { createRequire } from "node:module";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  parseArgs as parsePublishArgs,
  publishPackages,
  waitForPackages,
} from "../scripts/publish-packages.mjs";
import { stagePackages } from "../scripts/stage-packages.mjs";

const require = createRequire(import.meta.url);
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const REPO_ROOT = path.resolve(__dirname, "..", "..");
const LAUNCHER_PATH = path.join(REPO_ROOT, "npm", "cli", "bin", "streamling.js");
const STAGE_SCRIPT = path.join(REPO_ROOT, "npm", "scripts", "stage-packages.mjs");
const PUBLISH_SCRIPT = path.join(
  REPO_ROOT,
  "npm",
  "scripts",
  "publish-packages.mjs"
);

const {
  detectIsMusl,
  runCli,
  resolveBinaryPath,
  resolvePlatformPackage,
} = require("../cli/bin/streamling.js");

const ALL_ARTIFACT_TARGETS = [
  { key: "linux-x86_64", bin: "streamling", shortName: "cli-linux-x64" },
  { key: "linux-aarch64", bin: "streamling", shortName: "cli-linux-arm64" },
  { key: "darwin-x86_64", bin: "streamling", shortName: "cli-darwin-x64" },
  { key: "darwin-aarch64", bin: "streamling", shortName: "cli-darwin-arm64" },
  { key: "windows-x86_64", bin: "streamling.exe", shortName: "cli-win32-x64" },
];

function withTempDir(fn) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "streamling-npm-test-"));
  const cleanup = () => fs.rmSync(dir, { recursive: true, force: true });
  try {
    const res = fn(dir);
    if (res && typeof res.then === "function") {
      return res.finally(cleanup);
    }
    cleanup();
    return res;
  } catch (err) {
    cleanup();
    throw err;
  }
}

function createMockArtifacts(artifactsDir, keys = ALL_ARTIFACT_TARGETS) {
  for (const target of keys) {
    const dir = path.join(artifactsDir, `release-binary-${target.key}`);
    fs.mkdirSync(dir, { recursive: true });
    const content =
      target.key === "windows-x86_64"
        ? "@echo off\r\necho mock-win-binary %*\r\n"
        : `#!/usr/bin/env sh\necho "mock:${target.key}:$*"\n`;
    fs.writeFileSync(path.join(dir, target.bin), content);
  }
}

test("staging refuses to erase existing output", () =>
  withTempDir((tmpDir) => {
    const artifactsDir = path.join(tmpDir, "artifacts");
    const outDir = path.join(tmpDir, "staged");
    createMockArtifacts(artifactsDir);
    fs.mkdirSync(outDir);
    const keep = path.join(outDir, "keep");
    fs.writeFileSync(keep, "existing data");
    assert.throws(() => stagePackages({ version: "0.5.0", artifactsDir, outDir }), /not empty/);
    assert.equal(fs.readFileSync(keep, "utf8"), "existing data");
  }));

test("launcher explains a missing glibc loader even when the package was installed", async () => {
  for (const override of [false, true]) {
    let message = "";
    const result = await runCli([], {
      env: override ? { STREAMLING_BINARY_PATH: "/custom" } : {},
      platform: "linux",
      arch: "x64",
      resolve: () => "/cli-linux-x64/package.json",
      existsSync: () => true,
      muslDetector: () => true,
      stderr: { write: (text) => { message += text; } },
      spawnFn: () => {
        const child = new EventEmitter();
        queueMicrotask(() => child.emit("error", { code: "ENOENT", message: "ENOENT" }));
        return child;
      },
    });
    assert.equal(result.code, 1);
    assert.match(message, override ? /failed to launch .*custom/ : /require glibc/);
  }
});

test("stage-packages stages all 5 platforms, metadata, permissions, and passes npm pack --dry-run", () =>
  withTempDir((tmpDir) => {
    const artifactsDir = path.join(tmpDir, "artifacts");
    const outDir = path.join(tmpDir, "staged");
    createMockArtifacts(artifactsDir);

    const manifest = stagePackages({
      version: "0.5.0-rc.1",
      artifactsDir,
      outDir,
      licenseFile: path.join(REPO_ROOT, "LICENSE.txt"),
      cliSourceDir: path.join(REPO_ROOT, "npm", "cli"),
    });

    assert.equal(manifest.version, "0.5.0-rc.1");
    assert.equal(manifest.platformPackages.length, 5);
    assert.equal(manifest.metaPackage.name, "@streamling/cli");

    const cliPkgJson = JSON.parse(
      fs.readFileSync(path.join(manifest.metaPackage.dir, "package.json"), "utf8")
    );
    assert.equal(cliPkgJson.license, "FSL-1.1-ALv2");
    assert.equal(cliPkgJson.version, "0.5.0-rc.1");
    assert.equal(cliPkgJson.bin.streamling, "bin/streamling.js");
    assert.deepEqual(cliPkgJson.optionalDependencies, {
      "@streamling/cli-linux-x64": "0.5.0-rc.1",
      "@streamling/cli-linux-arm64": "0.5.0-rc.1",
      "@streamling/cli-darwin-x64": "0.5.0-rc.1",
      "@streamling/cli-darwin-arm64": "0.5.0-rc.1",
      "@streamling/cli-win32-x64": "0.5.0-rc.1",
    });

    const linuxPkgDir = path.join(
      manifest.packagesRoot,
      "@streamling",
      "cli-linux-x64"
    );
    const linuxPkgJson = JSON.parse(
      fs.readFileSync(path.join(linuxPkgDir, "package.json"), "utf8")
    );
    assert.deepEqual(linuxPkgJson.os, ["linux"]);
    assert.deepEqual(linuxPkgJson.cpu, ["x64"]);
    assert.deepEqual(linuxPkgJson.libc, ["glibc"]);
    assert.equal(linuxPkgJson.license, "FSL-1.1-ALv2");

    const darwinPkgJson = JSON.parse(
      fs.readFileSync(
        path.join(manifest.packagesRoot, "@streamling", "cli-darwin-arm64", "package.json"),
        "utf8"
      )
    );
    assert.equal(darwinPkgJson.libc, undefined);

    if (process.platform !== "win32") {
      const binMode = fs.statSync(path.join(linuxPkgDir, "bin", "streamling")).mode & 0o777;
      assert.equal(binMode & 0o111, 0o111);
      const launcherMode =
        fs.statSync(path.join(manifest.metaPackage.dir, "bin", "streamling.js")).mode & 0o777;
      assert.equal(launcherMode & 0o111, 0o111);
    }

    assert.ok(fs.existsSync(path.join(linuxPkgDir, "LICENSE.txt")));
    assert.ok(fs.existsSync(path.join(manifest.metaPackage.dir, "LICENSE.txt")));
    assert.ok(fs.existsSync(path.join(manifest.metaPackage.dir, "README.md")));

    const npmBin = process.platform === "win32" ? "npm.cmd" : "npm";
    const cliPackOut = execFileSync(npmBin, ["pack", "--dry-run", "--json"], {
      cwd: manifest.metaPackage.dir,
      encoding: "utf8",
    });
    const cliPackInfo = JSON.parse(cliPackOut);
    const cliFiles = new Set(cliPackInfo[0].files.map((f) => f.path));
    assert.ok(cliFiles.has("bin/streamling.js"));
    assert.ok(cliFiles.has("LICENSE.txt"));
    assert.ok(cliFiles.has("README.md"));
    assert.ok(cliFiles.has("package.json"));

    const platPackOut = execFileSync(npmBin, ["pack", "--dry-run", "--json"], {
      cwd: linuxPkgDir,
      encoding: "utf8",
    });
    const platPackInfo = JSON.parse(platPackOut);
    const platFiles = new Set(platPackInfo[0].files.map((f) => f.path));
    assert.ok(platFiles.has("bin/streamling"));
    assert.ok(platFiles.has("LICENSE.txt"));
    assert.ok(platFiles.has("README.md"));
  }));

test("stage-packages rejects invalid semver, missing artifacts unless --allow-partial, and empty binaries", () =>
  withTempDir((tmpDir) => {
    const artifactsDir = path.join(tmpDir, "artifacts");
    const outDir = path.join(tmpDir, "staged");
    createMockArtifacts(artifactsDir, [ALL_ARTIFACT_TARGETS[0]]);

    assert.throws(
      () =>
        execFileSync(
          process.execPath,
          [
            STAGE_SCRIPT,
            "--version",
            "v0.5.0",
            "--artifacts-dir",
            artifactsDir,
            "--out-dir",
            outDir,
            "--allow-partial",
          ],
          { stdio: "pipe" }
        ),
      /Invalid npm package version/
    );

    assert.throws(
      () =>
        execFileSync(
          process.execPath,
          [
            STAGE_SCRIPT,
            "--version",
            "0.5.0",
            "--artifacts-dir",
            artifactsDir,
            "--out-dir",
            outDir,
          ],
          { stdio: "pipe" }
        ),
      /Missing release artifacts/
    );

    const outPartial = path.join(tmpDir, "staged-partial");
    execFileSync(
      process.execPath,
      [
        STAGE_SCRIPT,
        "--version",
        "0.5.0",
        "--artifacts-dir",
        artifactsDir,
        "--out-dir",
        outPartial,
        "--allow-partial",
      ],
      { stdio: "pipe" }
    );
    const partialManifest = JSON.parse(
      fs.readFileSync(path.join(outPartial, "manifest.json"), "utf8")
    );
    assert.equal(partialManifest.platformPackages.length, 1);

    fs.writeFileSync(
      path.join(artifactsDir, "release-binary-linux-x86_64", "streamling"),
      ""
    );
    assert.throws(
      () =>
        stagePackages({
          version: "0.5.0",
          artifactsDir,
          outDir: path.join(tmpDir, "staged-empty"),
          allowPartial: true,
        }),
      /empty or not a regular file/
    );
  }));

test("an empty partial build identifies the missing artifact directory", () =>
  withTempDir((dir) => {
    const artifactsDir = path.join(dir, "missing");
    assert.throws(
      () => stagePackages({
        version: "0.6.0", artifactsDir, outDir: path.join(dir, "stage"), allowPartial: true,
      }),
      (error) => error.message.includes(`No release artifacts found under ${artifactsDir}`)
    );
  }));

test("release recovery requires the selected tag and all five matching archive digests",
  { skip: !["linux", "darwin"].includes(process.platform) }, () =>
  withTempDir((dir) => {
    const version = "0.6.0";
    const repo = "example/streamling";
    const out = path.join(dir, "stage");
    const assets = ALL_ARTIFACT_TARGETS.map(({ key, bin }) => {
      const windows = bin.endsWith(".exe");
      const name = `streamling-${key}.${windows ? "zip" : "tar.gz"}`;
      fs.writeFileSync(path.join(dir, bin), key);
      if (windows) {
        execFileSync("python3", ["-m", "zipfile", "-c", name, bin], { cwd: dir });
      } else {
        execFileSync("tar", ["-czf", name, bin], { cwd: dir });
      }
      const hash = createHash("sha256").update(fs.readFileSync(path.join(dir, name)));
      return { name, digest: "sha256:" + hash.digest("hex") };
    });
    const stage = (tag, files) => {
      fs.writeFileSync(path.join(dir, "release.json"), JSON.stringify({
        tag_name: tag, html_url: `https://github.com/${repo}/releases/tag/${tag}`, assets: files,
      }));
      execFileSync(process.execPath, [
        STAGE_SCRIPT, "--version", version, "--release-dir", dir, "--out-dir", out,
      ], { env: { ...process.env, GITHUB_REPOSITORY: repo }, stdio: "pipe" });
    };
    assert.throws(() => stage("v0.5.0", assets), /release tag/i);
    assert.throws(() => stage("v0.6.0", assets.slice(0, 4)), /digest/i);
    const first = assets[0];
    assert.throws(
      () => stage("v0.6.0", [{ ...first, digest: assets[1].digest }, ...assets.slice(1)]),
      /digest/i
    );
    assert.ok(!fs.existsSync(out));
    stage("v0.6.0", assets);
    const packages = path.join(out, "packages");
    for (const { key, bin, shortName } of ALL_ARTIFACT_TARGETS) {
      const file = path.join(packages, "@streamling", shortName, "bin", bin);
      assert.equal(fs.readFileSync(file, "utf8"), key);
    }
    for (const name of ["cli", ...ALL_ARTIFACT_TARGETS.map(t => t.shortName)]) {
      const file = path.join(packages, "@streamling", name, "package.json");
      const metadata = JSON.parse(fs.readFileSync(file, "utf8"));
      assert.equal(metadata.repository.url, `git+https://github.com/${repo}.git`);
    }
    for (const arch of ["arm64", "x64"]) {
      const { binaryPath } = resolveBinaryPath({
        env: {}, platform: "darwin", arch, resolve: file => path.join(packages, file),
      });
      assert.equal(binaryPath, path.join(packages, "@streamling", `cli-darwin-${arch}`, "bin", "streamling"));
      fs.accessSync(binaryPath, fs.constants.X_OK);
    }
  }));

test("launcher unit helpers cover musl detection, overrides, and platform error diagnostics", () =>
  withTempDir((tmpDir) => {
    assert.equal(
      resolvePlatformPackage("linux", "x64")?.packageName,
      "@streamling/cli-linux-x64"
    );
    assert.equal(
      resolvePlatformPackage("darwin", "arm64")?.packageName,
      "@streamling/cli-darwin-arm64"
    );
    assert.equal(resolvePlatformPackage("freebsd", "x64"), null);

    assert.equal(
      detectIsMusl({
        platform: "linux",
        report: { header: { glibcVersionRuntime: "2.39" } },
      }),
      false
    );
    assert.equal(
      detectIsMusl({
        platform: "linux",
        report: { header: {} },
      }),
      true
    );
    assert.equal(
      detectIsMusl({
        platform: "darwin",
        report: { header: {} },
      }),
      false
    );

    const fakeBin = path.join(tmpDir, "custom-streamling");
    fs.writeFileSync(fakeBin, "#!/bin/sh\necho hi\n");
    assert.equal(
      resolveBinaryPath({
        env: { STREAMLING_BINARY_PATH: fakeBin },
      }).binaryPath,
      fakeBin
    );
    assert.throws(
      () =>
        resolveBinaryPath({
          env: { STREAMLING_BINARY_PATH: path.join(tmpDir, "missing") },
        }),
      /non-existent binary/
    );

    const missingErr = new Error("Cannot find module");
    assert.throws(
      () =>
        resolveBinaryPath({
          env: {},
          platform: "linux",
          arch: "x64",
          resolve: () => {
            throw missingErr;
          },
          muslDetector: () => true,
        }),
      /require glibc \(musl\/Alpine is unsupported\)/
    );

    assert.throws(
      () =>
        resolveBinaryPath({
          env: {},
          platform: "darwin",
          arch: "arm64",
          resolve: () => {
            throw missingErr;
          },
          muslDetector: () => false,
        }),
      /Optional platform package @streamling\/cli-darwin-arm64 is not installed.*--no-optional/
    );

    assert.throws(
      () =>
        resolveBinaryPath({
          env: {},
          platform: "freebsd",
          arch: "x64",
        }),
      /Unsupported platform freebsd\/x64/
    );
  }));

test("launcher executes resolved staged package, passes args/exit code, honors STREAMLING_BINARY_PATH, and forwards SIGTERM", async () => {
  if (process.platform === "win32") {
    return;
  }

  await withTempDir(async (tmpDir) => {
    const hostTarget = resolvePlatformPackage(process.platform, process.arch);
    assert.ok(hostTarget, `Host platform ${process.platform}/${process.arch} must be supported`);

    const hostKeyMap = {
      "@streamling/cli-linux-x64": "linux-x86_64",
      "@streamling/cli-linux-arm64": "linux-aarch64",
      "@streamling/cli-darwin-x64": "darwin-x86_64",
      "@streamling/cli-darwin-arm64": "darwin-aarch64",
    };
    const artifactKey = hostKeyMap[hostTarget.packageName];
    const artifactsDir = path.join(tmpDir, "artifacts");
    const artifactDir = path.join(artifactsDir, `release-binary-${artifactKey}`);
    fs.mkdirSync(artifactDir, { recursive: true });
    const mockBin = path.join(artifactDir, "streamling");
    fs.writeFileSync(
      mockBin,
      [
        "#!/usr/bin/env node",
        'if (process.argv.includes("--wait-sigterm")) {',
        '  process.on("SIGTERM", () => {',
        '    process.stdout.write("DRAINED\\n");',
        "    process.exit(0);",
        "  });",
        '  process.stdout.write("READY\\n");',
        "  setInterval(() => {}, 1000);",
        "} else {",
        '  process.stdout.write(`ARGS:${process.argv.slice(2).join(",")}\\n`);',
        '  process.exit(process.argv.includes("--fail") ? 42 : 0);',
        "}",
        "",
      ].join("\n")
    );
    fs.chmodSync(mockBin, 0o755);

    const outDir = path.join(tmpDir, "staged");
    const manifest = stagePackages({
      version: "0.5.0",
      artifactsDir,
      outDir,
      allowPartial: true,
    });
    const stagedLauncher = path.join(
      manifest.metaPackage.dir,
      "bin",
      "streamling.js"
    );

    const envWithStaged = {
      ...process.env,
      NODE_PATH: manifest.packagesRoot,
    };
    delete envWithStaged.STREAMLING_BINARY_PATH;

    const stdout = execFileSync(
      process.execPath,
      [stagedLauncher, "--version", "extra-arg"],
      { env: envWithStaged, encoding: "utf8" }
    );
    assert.equal(stdout.trim(), "ARGS:--version,extra-arg");

    assert.throws(
      () =>
        execFileSync(process.execPath, [stagedLauncher, "--fail"], {
          env: envWithStaged,
          stdio: "pipe",
        }),
      (err) => err.status === 42
    );

    const overrideScript = path.join(tmpDir, "override-bin");
    fs.writeFileSync(
      overrideScript,
      '#!/usr/bin/env sh\necho "FROM_OVERRIDE:$*"\n'
    );
    fs.chmodSync(overrideScript, 0o755);
    const overrideOut = execFileSync(
      process.execPath,
      [LAUNCHER_PATH, "hello"],
      {
        env: { ...process.env, STREAMLING_BINARY_PATH: overrideScript },
        encoding: "utf8",
      }
    );
    assert.equal(overrideOut.trim(), "FROM_OVERRIDE:hello");

    const sigResult = await new Promise((resolve, reject) => {
      const child = spawn(
        process.execPath,
        [stagedLauncher, "--wait-sigterm"],
        { env: envWithStaged, stdio: ["ignore", "pipe", "pipe"] }
      );
      let out = "";
      let errOut = "";
      let signaled = false;
      child.stdout.on("data", (chunk) => {
        out += chunk.toString();
        if (!signaled && out.includes("READY")) {
          signaled = true;
          child.kill("SIGTERM");
        }
      });
      child.stderr.on("data", (chunk) => {
        errOut += chunk.toString();
      });
      child.once("error", reject);
      child.once("exit", (code, signal) => {
        resolve({ code, signal, out, errOut });
      });
    });
    assert.equal(sigResult.code, 0, sigResult.errOut);
    assert.equal(sigResult.signal, null);
    assert.ok(sigResult.out.includes("DRAINED"));

    // Verify child killed by signal causes wrapper to propagate signal termination.
    const selfSigChildScript = path.join(tmpDir, "self-sig-bin");
    fs.writeFileSync(
      selfSigChildScript,
      '#!/usr/bin/env node\nprocess.kill(process.pid, "SIGTERM");\nsetInterval(() => {}, 1000);\n'
    );
    fs.chmodSync(selfSigChildScript, 0o755);
    const sigChildRes = await new Promise((resolve, reject) => {
      const child = spawn(process.execPath, [LAUNCHER_PATH], {
        env: { ...process.env, STREAMLING_BINARY_PATH: selfSigChildScript },
        stdio: "ignore",
      });
      child.once("error", reject);
      child.once("exit", (code, signal) => resolve({ code, signal }));
    });
    assert.equal(sigChildRes.signal, "SIGTERM");
  });
});

test("missing option values cannot consume dry-run or verification flags", () => {
  for (const flag of ["--dry-run", "--verify-only"]) {
    for (const option of ["--tag", "--registry", "--staged-dir"]) {
      assert.throws(() => parsePublishArgs(["--staged-dir", "stage", option, flag]), /argument|value/i);
    }
  }
  const opts = parsePublishArgs(["--staged-dir", "stage", "--tag", "next", "--verify-only"]);
  assert.equal(opts.tag, "next");
  assert.equal(opts.verifyOnly, true);
});

test("verification reports registry authorization errors instead of a propagation timeout", async () => {
  for (const status of [401, 403]) {
    await assert.rejects(waitForPackages({
      registry: "https://registry.example",
      packages: [{ name: "@streamling/cli", version: "0.6.0" }],
      tag: "latest",
      timeoutMs: 0,
      fetchImpl: async () => new Response(null, { status }),
    }), new RegExp(`HTTP ${status}`));
  }
});

test("publishing rejects an incomplete or inconsistent stage before registry access", () =>
  withTempDir(async (dir) => {
    const artifactsDir = path.join(dir, "artifacts");
    const stagedDir = path.join(dir, "staged");
    const version = "0.6.0";
    const deps = {
      checkExists: () => assert.fail("unexpected registry access"),
      publishOne: () => assert.fail("unexpected publication"),
    };
    createMockArtifacts(artifactsDir, [ALL_ARTIFACT_TARGETS[0]]);
    stagePackages({ version, artifactsDir, outDir: stagedDir, allowPartial: true });
    await assert.rejects(publishPackages({ stagedDir }, deps), /incomplete/i);

    createMockArtifacts(artifactsDir);
    const full = path.join(dir, "full");
    const { metaPackage, platformPackages } = stagePackages({ version, artifactsDir, outDir: full });
    const filename = path.join(metaPackage.dir, "package.json");
    const launcher = JSON.parse(fs.readFileSync(filename, "utf8"));
    const name = platformPackages[4].name;
    launcher.optionalDependencies[name] = "^0.6.0";
    fs.writeFileSync(filename, JSON.stringify(launcher));
    await assert.rejects(publishPackages({ stagedDir: full }, deps), /optionalDependencies/);
    launcher.optionalDependencies[name] = version;
    fs.writeFileSync(filename, JSON.stringify(launcher));
    fs.truncateSync(path.join(platformPackages[4].dir, "bin", "streamling.exe"));
    await assert.rejects(publishPackages({ stagedDir: full }, deps), /streamling.exe/);
  }));

test("a conflicting launcher stops a retry before it publishes any binaries", () =>
  withTempDir(async (dir) => {
    const artifactsDir = path.join(dir, "artifacts");
    const stagedDir = path.join(dir, "staged");
    createMockArtifacts(artifactsDir);
    stagePackages({ version: "0.6.0", artifactsDir, outDir: stagedDir });
    const writes = [];
    await assert.rejects(publishPackages({ stagedDir }, {
      checkExists: async (_, pkg) => {
        if (pkg.name === "@streamling/cli") throw new Error("registry conflict");
        return false;
      },
      publishOne: (pkg) => writes.push(pkg.name),
      waitForAll: async () => {},
    }), /registry conflict/);
    assert.deepEqual(writes, []);
  }));

test("a prerelease defaults to next and never silently updates latest", () =>
  withTempDir(async (dir) => {
    const artifactsDir = path.join(dir, "artifacts");
    const stagedDir = path.join(dir, "staged");
    createMockArtifacts(artifactsDir);
    stagePackages({ version: "0.6.0-rc.1", artifactsDir, outDir: stagedDir });
    const tags = [];
    const deps = {
      checkExists: async () => false,
      publishOne: (_, opts) => tags.push(opts.tag),
    };
    await publishPackages({ stagedDir, dryRun: true }, deps);
    assert.deepEqual(tags, Array(6).fill("next"));
    await assert.rejects(
      publishPackages({ stagedDir, dryRun: true, tag: "latest" }, deps),
      /prerelease/i
    );
  }));

test("publish-packages publishes platforms first, polls registry propagation, skips existing versions, and respects --dry-run", async () => {
  if (process.platform === "win32") {
    return;
  }

  await withTempDir(async (tmpDir) => {
    const artifactsDir = path.join(tmpDir, "artifacts");
    const stagedDir = path.join(tmpDir, "staged");
    createMockArtifacts(artifactsDir);
    stagePackages({ version: "0.5.0", artifactsDir, outDir: stagedDir });

    let integrity = "sha512-mock";
    let tag = "next";
    let pins = Object.fromEntries(ALL_ARTIFACT_TARGETS.map(t => ["@streamling/" + t.shortName, "0.5.0"]));
    const publishedVersions = new Map();
    const pendingVisibilityPolls = new Map();
    const npmCallsFile = path.join(tmpDir, "npm-calls.log");
    const stateFile = path.join(tmpDir, "published-state.log");

    const shimNpmDir = path.join(tmpDir, "shim-bin");
    fs.mkdirSync(shimNpmDir, { recursive: true });
    const shimNpm = path.join(shimNpmDir, "npm");
    fs.writeFileSync(
      shimNpm,
      [
        "#!/usr/bin/env node",
        'const fs = require("node:fs");',
        'const path = require("node:path");',
        "const args = process.argv.slice(2);",
        'if (args[0] === "pack") { console.log(JSON.stringify([{integrity: "sha512-mock"}])); process.exit(0); }',
        'const pkg = JSON.parse(fs.readFileSync(path.join(process.cwd(), "package.json"), "utf8"));',
        `fs.appendFileSync(${JSON.stringify(
          npmCallsFile
        )}, JSON.stringify({ name: pkg.name, version: pkg.version, args }) + "\\n");`,
        'if (!args.includes("--dry-run")) {',
        `  fs.appendFileSync(${JSON.stringify(
          stateFile
        )}, pkg.name + "@" + pkg.version + "\\n");`,
        "}",
        "",
      ].join("\n")
    );
    fs.chmodSync(shimNpm, 0o755);

    const server = http.createServer((req, res) => {
      if (fs.existsSync(stateFile)) {
        for (const line of fs
          .readFileSync(stateFile, "utf8")
          .split("\n")
          .filter(Boolean)) {
          const atIdx = line.lastIndexOf("@");
          const name = line.slice(0, atIdx);
          const ver = line.slice(atIdx + 1);
          if (!publishedVersions.has(name)) {
            publishedVersions.set(name, new Set());
          }
          if (!publishedVersions.get(name).has(ver)) {
            publishedVersions.get(name).add(ver);
            if (name !== "@streamling/cli") {
              pendingVisibilityPolls.set(name, 1);
            }
          }
        }
      }

      const urlPath = (req.url || "/").split("?")[0];
      const pkgName = decodeURIComponent(urlPath.replace(/^\/+/, ""));
      const delay = pendingVisibilityPolls.get(pkgName) ?? 0;
      if (delay > 0) {
        pendingVisibilityPolls.set(pkgName, delay - 1);
        res.statusCode = 404;
        res.end("propagating");
        return;
      }
      const vers = publishedVersions.get(pkgName);
      if (!vers || vers.size === 0) {
        res.statusCode = 404;
        res.end("not found");
        return;
      }
      const versionsObj = {};
      for (const v of vers) {
        versionsObj[v] = { name: pkgName, version: v, dist: { integrity } };
      }
      if (pkgName === "@streamling/cli") {
        versionsObj["0.5.0"].optionalDependencies = pins;
      }
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ name: pkgName, "dist-tags": { [tag]: "0.5.0" }, versions: versionsObj }));
    });

    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = server.address().port;
    const registryUrl = `http://127.0.0.1:${port}`;

    const runScriptAsync = (args, env) =>
      new Promise((resolve, reject) => {
        const child = spawn(process.execPath, args, {
          env,
          stdio: ["ignore", "pipe", "pipe"],
        });
        let stdout = "";
        let stderr = "";
        child.stdout.on("data", (d) => {
          stdout += d.toString();
        });
        child.stderr.on("data", (d) => {
          stderr += d.toString();
        });
        child.once("error", reject);
        child.once("exit", (code) => {
          if (code === 0) {
            resolve({ stdout, stderr });
          } else {
            reject(
              new Error(`Script exited ${code}:\nstdout: ${stdout}\nstderr: ${stderr}`)
            );
          }
        });
      });

    try {
      const shimEnv = {
        ...process.env,
        PATH: `${shimNpmDir}${path.delimiter}${process.env.PATH}`,
      };

      await runScriptAsync(
        [
          PUBLISH_SCRIPT,
          "--staged-dir",
          stagedDir,
          "--registry",
          registryUrl,
          "--tag",
          "next",
          "--provenance",
          "--wait-timeout-secs",
          "10",
          "--poll-interval-ms",
          "25",
        ],
        shimEnv
      );

      const firstCalls = fs
        .readFileSync(npmCallsFile, "utf8")
        .trim()
        .split("\n")
        .map((l) => JSON.parse(l));
      assert.equal(firstCalls.length, 6);
      assert.equal(firstCalls[5].name, "@streamling/cli");
      assert.ok(firstCalls[0].args.includes("--provenance"));
      assert.ok(firstCalls[0].args.includes("--tag"));
      assert.equal(
        firstCalls[0].args[firstCalls[0].args.indexOf("--tag") + 1],
        "next"
      );

      // Re-run after all packages are published: should be an idempotent no-op.
      fs.writeFileSync(npmCallsFile, "");
      pendingVisibilityPolls.clear();
      const verify = [
        PUBLISH_SCRIPT, "--staged-dir", stagedDir, "--registry", registryUrl,
        "--verify-only", "--tag", "next", "--wait-timeout-secs", "0",
      ];
      await runScriptAsync(verify, shimEnv);
      tag = "latest";
      await assert.rejects(runScriptAsync(verify, shimEnv), /next.*@streamling/);
      const savedPins = pins;
      pins = {};
      await assert.rejects(
        runScriptAsync(verify.map(arg => arg === "next" ? "latest" : arg), shimEnv),
        /optionalDependencies/
      );
      pins = savedPins;
      assert.equal(fs.readFileSync(npmCallsFile, "utf8"), "");
      await runScriptAsync(
        [
          PUBLISH_SCRIPT,
          "--staged-dir",
          stagedDir,
          "--registry",
          registryUrl,
          "--wait-timeout-secs",
          "5",
          "--poll-interval-ms",
          "25",
        ],
        shimEnv
      );
      assert.equal(fs.readFileSync(npmCallsFile, "utf8").trim(), "");

      integrity = "sha512-unexpected";
      await assert.rejects(
        runScriptAsync([PUBLISH_SCRIPT, "--staged-dir", stagedDir, "--registry", registryUrl], shimEnv),
        /integrity mismatch/
      );
      assert.equal(fs.readFileSync(npmCallsFile, "utf8").trim(), "");
      integrity = "sha512-mock";

      // Partial retry: reset state cleanly and pre-publish two platform packages.
      publishedVersions.clear();
      pendingVisibilityPolls.clear();
      fs.writeFileSync(stateFile, "");
      publishedVersions.set("@streamling/cli-linux-x64", new Set(["0.5.0"]));
      publishedVersions.set("@streamling/cli-darwin-x64", new Set(["0.5.0"]));
      fs.writeFileSync(npmCallsFile, "");
      await runScriptAsync(
        [
          PUBLISH_SCRIPT,
          "--staged-dir",
          stagedDir,
          "--registry",
          registryUrl,
          "--dry-run",
        ],
        shimEnv
      );
      await assert.rejects(runScriptAsync(verify, shimEnv), /@streamling/);
      const dryRunCalls = fs
        .readFileSync(npmCallsFile, "utf8")
        .trim()
        .split("\n")
        .map((l) => JSON.parse(l));
      assert.equal(dryRunCalls.length, 4);
      assert.equal(dryRunCalls[3].name, "@streamling/cli");
      assert.ok(dryRunCalls.every((c) => c.args.includes("--dry-run")));
    } finally {
      server.closeAllConnections?.();
      await new Promise((resolve) => server.close(resolve));
    }
  });
});
